use actix_web::{web, App, HttpResponse, HttpServer, Responder};
use actix_cors::Cors;
use redis::{Client, AsyncCommands};
use shared::{Task, TaskSubmission, TaskResponse, WorkerStatus, RedisKeys, TaskQueueError, TaskStatus, TaskPriority, QueueStatus};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tracing::{info, error, debug, warn};
use uuid::Uuid;

struct AppState {
    redis_client: Client,
}

async fn submit_task(
    task_submission: web::Json<TaskSubmission>,
    data: web::Data<Arc<Mutex<AppState>>>,
) -> impl Responder {
    let state = data.lock().await;
    let mut conn = match state.redis_client.get_async_connection().await {
        Ok(c) => c,
        Err(e) => {
            error!("Redis connection error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to connect to Redis"
            }));
        }
    };

    let priority = task_submission.priority.unwrap_or_default();
    let task = Task::new(
        task_submission.task_type.clone(),
        task_submission.payload.clone(),
        priority,
        task_submission.timeout_seconds,
        task_submission.max_retries,
        task_submission.retry_delay_seconds,
    );

    let task_id = task.id;
    let task_json = match serde_json::to_string(&task) {
        Ok(j) => j,
        Err(e) => {
            error!("Serialization error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to serialize task"
            }));
        }
    };

    let queue_key = priority.queue_key();
    let result: Result<(), redis::RedisError> = async {
        conn.set(&RedisKeys::task(&task_id.to_string()), &task_json).await?;
        conn.lpush(queue_key, task_id.to_string()).await?;
        Ok(())
    }.await;

    match result {
        Ok(_) => {
            info!("Task submitted: {} (priority: {}, max_retries: {})", task_id, priority, task.max_retries);
            HttpResponse::Ok().json(TaskResponse {
                task_id,
                status: TaskStatus::Pending,
            })
        }
        Err(e) => {
            error!("Redis error: {}", e);
            HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to store task"
            }))
        }
    }
}

async fn get_queue_status(
    data: web::Data<Arc<Mutex<AppState>>>,
) -> impl Responder {
    let state = data.lock().await;
    let mut conn = match state.redis_client.get_async_connection().await {
        Ok(c) => c,
        Err(e) => {
            error!("Redis connection error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to connect to Redis"
            }));
        }
    };

    let result: Result<QueueStatus, redis::RedisError> = async {
        let high: usize = conn.llen(RedisKeys::TASK_QUEUE_HIGH).await?;
        let medium: usize = conn.llen(RedisKeys::TASK_QUEUE_MEDIUM).await?;
        let low: usize = conn.llen(RedisKeys::TASK_QUEUE_LOW).await?;
        let delayed: usize = conn.zcard(RedisKeys::DELAYED_SET).await?;
        let dead_letter: usize = conn.llen(RedisKeys::DEAD_LETTER_QUEUE).await?;
        
        Ok(QueueStatus {
            high_priority: high,
            medium_priority: medium,
            low_priority: low,
            delayed,
            dead_letter,
        })
    }.await;

    match result {
        Ok(status) => HttpResponse::Ok().json(status),
        Err(e) => {
            error!("Redis error: {}", e);
            HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to get queue status"
            }))
        }
    }
}

async fn requeue_task_for_retry(
    redis_client: &Client,
    mut task: Task,
) -> Result<(), TaskQueueError> {
    let mut conn = redis_client.get_async_connection().await?;
    
    task.increment_retry();
    task.status = TaskStatus::Pending;
    task.worker_id = None;
    task.started_at = None;
    task.error = None;
    
    let delay_seconds = task.retry_delay_seconds * task.retry_count as u64;
    let execute_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_secs() + delay_seconds;
    
    let task_json = serde_json::to_string(&task)?;
    
    conn.set(&RedisKeys::task(&task.id.to_string()), &task_json).await?;
    conn.zadd(RedisKeys::DELAYED_SET, task.id.to_string(), execute_at as f64).await?;
    
    info!(
        "Task {} scheduled for retry {}/{} at {} (delay: {}s, priority: {})",
        task.id, task.retry_count, task.max_retries, execute_at, delay_seconds, task.priority
    );
    
    Ok(())
}

async fn move_to_dead_letter_queue(
    redis_client: &Client,
    task: &Task,
) -> Result<(), TaskQueueError> {
    let mut conn = redis_client.get_async_connection().await?;
    let task_json = serde_json::to_string(task)?;
    
    conn.lpush(RedisKeys::DEAD_LETTER_QUEUE, &task_json).await?;
    warn!("Task {} moved to dead letter queue after {} retries", task.id, task.retry_count);
    
    Ok(())
}

async fn delayed_task_scheduler(redis_client: Client) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    
    loop {
        interval.tick().await;
        
        let mut conn = match redis_client.get_async_connection().await {
            Ok(c) => c,
            Err(e) => {
                error!("Scheduler Redis connection error: {}", e);
                continue;
            }
        };
        
        let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs() as f64,
            Err(_) => continue,
        };
        
        let due_tasks: Vec<String> = match conn.zrangebyscore(RedisKeys::DELAYED_SET, 0.0, now).await {
            Ok(tasks) => tasks,
            Err(e) => {
                error!("Failed to get delayed tasks: {}", e);
                continue;
            }
        };
        
        for task_id in &due_tasks {
            let task_json: Option<String> = match conn.get(&RedisKeys::task(task_id)).await {
                Ok(t) => t,
                Err(e) => {
                    error!("Failed to get task {}: {}", task_id, e);
                    continue;
                }
            };
            
            let priority = if let Some(json) = task_json {
                match serde_json::from_str::<Task>(&json) {
                    Ok(task) => task.priority,
                    Err(_) => TaskPriority::Medium,
                }
            } else {
                TaskPriority::Medium
            };
            
            let queue_key = priority.queue_key();
            let result: Result<(), redis::RedisError> = async {
                conn.zrem(RedisKeys::DELAYED_SET, task_id).await?;
                conn.lpush(queue_key, task_id).await?;
                Ok(())
            }.await;
            
            match result {
                Ok(_) => info!("Delayed task {} moved to {} queue", task_id, priority),
                Err(e) => error!("Failed to move delayed task {}: {}", task_id, e),
            }
        }
    }
}

async fn get_task_status(
    task_id: web::Path<String>,
    data: web::Data<Arc<Mutex<AppState>>>,
) -> impl Responder {
    let state = data.lock().await;
    let mut conn = match state.redis_client.get_async_connection().await {
        Ok(c) => c,
        Err(e) => {
            error!("Redis connection error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to connect to Redis"
            }));
        }
    };

    let task_json: Option<String> = match conn.get(&RedisKeys::task(&task_id)).await {
        Ok(t) => t,
        Err(e) => {
            error!("Redis error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to get task"
            }));
        }
    };

    match task_json {
        Some(json) => match serde_json::from_str::<Task>(&json) {
            Ok(task) => HttpResponse::Ok().json(task),
            Err(e) => {
                error!("Deserialization error: {}", e);
                HttpResponse::InternalServerError().json(serde_json::json!({
                    "error": "Failed to deserialize task"
                }))
            }
        },
        None => HttpResponse::NotFound().json(serde_json::json!({
            "error": "Task not found"
        })),
    }
}

async fn get_workers(
    data: web::Data<Arc<Mutex<AppState>>>,
) -> impl Responder {
    let state = data.lock().await;
    let mut conn = match state.redis_client.get_async_connection().await {
        Ok(c) => c,
        Err(e) => {
            error!("Redis connection error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to connect to Redis"
            }));
        }
    };

    let worker_ids: Vec<String> = match conn.smembers(RedisKeys::WORKERS_SET).await {
        Ok(ids) => ids,
        Err(e) => {
            error!("Redis error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to get workers"
            }));
        }
    };

    let mut workers = Vec::new();
    for worker_id in worker_ids {
        let worker_json: Option<String> = match conn.get(&RedisKeys::worker(&worker_id)).await {
            Ok(w) => w,
            Err(_) => continue,
        };
        if let Some(json) = worker_json {
            if let Ok(worker) = serde_json::from_str::<WorkerStatus>(&json) {
                workers.push(worker);
            }
        }
    }

    HttpResponse::Ok().json(workers)
}

async fn health_check() -> impl Responder {
    HttpResponse::Ok().json(serde_json::json!({ "status": "healthy" }))
}

async fn get_dead_letter_queue(
    data: web::Data<Arc<Mutex<AppState>>>,
) -> impl Responder {
    let state = data.lock().await;
    let mut conn = match state.redis_client.get_async_connection().await {
        Ok(c) => c,
        Err(e) => {
            error!("Redis connection error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to connect to Redis"
            }));
        }
    };

    let tasks: Vec<String> = match conn.lrange(RedisKeys::DEAD_LETTER_QUEUE, 0, -1).await {
        Ok(t) => t,
        Err(e) => {
            error!("Redis error: {}", e);
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": "Failed to get dead letter queue"
            }));
        }
    };

    let mut dead_tasks = Vec::new();
    for task_json in tasks {
        if let Ok(task) = serde_json::from_str::<Task>(&task_json) {
            dead_tasks.push(task);
        }
    }

    HttpResponse::Ok().json(dead_tasks)
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt::init();

    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let host = std::env::var("BROKER_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = std::env::var("BROKER_PORT")
        .unwrap_or_else(|_| "8080".to_string())
        .parse()
        .unwrap_or(8080);

    info!("Connecting to Redis: {}", redis_url);
    let redis_client = Client::open(redis_url.clone()).expect("Failed to create Redis client");
    let scheduler_client = Client::open(redis_url).expect("Failed to create scheduler Redis client");

    tokio::spawn(async move {
        info!("Starting delayed task scheduler");
        delayed_task_scheduler(scheduler_client).await;
    });

    let app_state = Arc::new(Mutex::new(AppState { redis_client }));

    info!("Starting Broker server on {}:{}", host, port);

    HttpServer::new(move || {
        let cors = Cors::permissive();
        App::new()
            .wrap(cors)
            .app_data(web::Data::new(app_state.clone()))
            .route("/health", web::get().to(health_check))
            .route("/tasks", web::post().to(submit_task))
            .route("/tasks/{task_id}", web::get().to(get_task_status))
            .route("/workers", web::get().to(get_workers))
            .route("/dead-letter-queue", web::get().to(get_dead_letter_queue))
            .route("/queue-status", web::get().to(get_queue_status))
    })
    .bind((host, port))?
    .run()
    .await
}
