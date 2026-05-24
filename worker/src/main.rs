use redis::{Client, AsyncCommands};
use shared::{Task, WorkerStatus, RedisKeys, TaskStatus, WorkerState, PythonTaskPayload, TaskQueueError};
use std::process::Stdio;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::time::{self, Duration};
use tracing::{info, error, debug, warn};
use uuid::Uuid;
use chrono::Utc;

struct Worker {
    id: String,
    name: String,
    redis_client: Client,
    capabilities: Vec<String>,
    status: WorkerStatus,
}

impl Worker {
    async fn new(redis_url: &str, name: Option<String>, capabilities: Vec<String>) -> Result<Self, TaskQueueError> {
        let id = Uuid::new_v4().to_string();
        let hostname = hostname::get()
            .map(|h| h.to_string_lossy().to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        let worker_name = name.unwrap_or_else(|| format!("worker-{}-{}", hostname, &id[..8]));

        let redis_client = Client::open(redis_url)?;
        let status = WorkerStatus::new(id.clone(), worker_name.clone(), capabilities.clone());

        Ok(Self {
            id,
            name: worker_name,
            redis_client,
            capabilities,
            status,
        })
    }

    async fn register(&mut self) -> Result<(), TaskQueueError> {
        let mut conn = self.redis_client.get_async_connection().await?;
        let status_json = serde_json::to_string(&self.status)?;
        
        conn.set(&RedisKeys::worker(&self.id), &status_json).await?;
        conn.sadd(RedisKeys::WORKERS_SET, &self.id).await?;
        
        info!("Worker registered: {} ({})", self.name, self.id);
        Ok(())
    }

    async fn heartbeat(&mut self) -> Result<(), TaskQueueError> {
        let mut conn = self.redis_client.get_async_connection().await?;
        self.status.last_seen = Utc::now();
        let status_json = serde_json::to_string(&self.status)?;
        conn.set(&RedisKeys::worker(&self.id), &status_json).await?;
        Ok(())
    }

    async fn fetch_task(&mut self) -> Result<Option<Task>, TaskQueueError> {
        let mut conn = self.redis_client.get_async_connection().await?;
        
        let queues = [
            RedisKeys::TASK_QUEUE_HIGH,
            RedisKeys::TASK_QUEUE_MEDIUM,
            RedisKeys::TASK_QUEUE_LOW,
        ];
        
        for queue in queues {
            let result: Option<(String, String)> = conn.brpop(queue, 1).await?;
            
            if let Some((_, task_id)) = result {
                let task_json: Option<String> = conn.get(&RedisKeys::task(&task_id)).await?;
                if let Some(json) = task_json {
                    let mut task: Task = serde_json::from_str(&json)?;
                    task.status = TaskStatus::Running;
                    task.worker_id = Some(self.id.clone());
                    task.started_at = Some(Utc::now());
                    
                    let task_json = serde_json::to_string(&task)?;
                    conn.set(&RedisKeys::task(&task.id.to_string()), &task_json).await?;
                    
                    self.status.status = WorkerState::Busy;
                    self.status.current_task = Some(task.id);
                    self.heartbeat().await?;
                    
                    info!("Worker {} acquired {} priority task: {}", self.name, task.priority, task.id);
                    return Ok(Some(task));
                }
            }
        }
        
        Ok(None)
    }

    async fn execute_task(&mut self, task: &Task) -> Result<serde_json::Value, TaskQueueError> {
        info!("Executing task {} of type: {}", task.id, task.task_type);
        
        match task.task_type.as_str() {
            "python" => self.execute_python_task(task).await,
            "echo" => Ok(task.payload.clone()),
            _ => Err(TaskQueueError::Other(format!("Unknown task type: {}", task.task_type))),
        }
    }

    async fn execute_python_task(&mut self, task: &Task) -> Result<serde_json::Value, TaskQueueError> {
        let payload: PythonTaskPayload = serde_json::from_value(task.payload.clone())
            .map_err(|e| TaskQueueError::Other(format!("Invalid Python payload: {}", e)))?;

        info!("Executing Python script: {}", payload.script_path);

        let mut command = Command::new("python");
        command.arg(&payload.script_path)
            .args(&payload.args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if let Some(env) = &payload.env {
            command.envs(env);
        }

        let timeout = task.timeout_seconds
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(300));

        let result = time::timeout(timeout, command.output()).await;

        match result {
            Ok(Ok(output)) => {
                if output.status.success() {
                    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
                    debug!("Python stdout: {}", stdout);
                    Ok(serde_json::json!({
                        "success": true,
                        "stdout": stdout,
                        "stderr": String::from_utf8_lossy(&output.stderr).to_string()
                    }))
                } else {
                    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
                    error!("Python script failed: {}", stderr);
                    Err(TaskQueueError::PythonExecution(format!(
                        "Script failed with code {:?}: {}",
                        output.status.code(),
                        stderr
                    )))
                }
            }
            Ok(Err(e)) => {
                error!("Failed to execute Python: {}", e);
                Err(TaskQueueError::PythonExecution(format!("Execution error: {}", e)))
            }
            Err(_) => {
                error!("Python task timed out");
                Err(TaskQueueError::TaskTimeout)
            }
        }
    }

    async fn handle_task_failure(&mut self, task: &Task, error: &TaskQueueError) -> Result<(), TaskQueueError> {
        let mut updated_task = task.clone();
        updated_task.error = Some(error.to_string());
        
        if updated_task.should_retry() {
            info!(
                "Task {} failed, scheduling retry {}/{}",
                task.id, updated_task.retry_count + 1, updated_task.max_retries
            );
            
            self.requeue_task_for_retry(&mut updated_task).await?;
        } else {
            error!(
                "Task {} failed after {} retries, moving to dead letter queue",
                task.id, updated_task.max_retries
            );
            
            updated_task.status = TaskStatus::Failed;
            updated_task.completed_at = Some(Utc::now());
            self.move_to_dead_letter_queue(&updated_task).await?;
            self.status.tasks_failed += 1;
        }
        
        self.status.status = WorkerState::Idle;
        self.status.current_task = None;
        self.heartbeat().await?;
        
        Ok(())
    }

    async fn requeue_task_for_retry(&mut self, task: &mut Task) -> Result<(), TaskQueueError> {
        let mut conn = self.redis_client.get_async_connection().await?;
        
        task.increment_retry();
        task.status = TaskStatus::Pending;
        task.worker_id = None;
        task.started_at = None;
        
        let delay_seconds = task.retry_delay_seconds * task.retry_count as u64;
        let execute_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_secs() + delay_seconds;
        
        let task_json = serde_json::to_string(&task)?;
        
        conn.set(&RedisKeys::task(&task.id.to_string()), &task_json).await?;
        conn.zadd(RedisKeys::DELAYED_SET, task.id.to_string(), execute_at as f64).await?;
        
        info!(
            "Task {} scheduled for retry {}/{} with {}s delay",
            task.id, task.retry_count, task.max_retries, delay_seconds
        );
        
        Ok(())
    }

    async fn move_to_dead_letter_queue(&mut self, task: &Task) -> Result<(), TaskQueueError> {
        let mut conn = self.redis_client.get_async_connection().await?;
        let task_json = serde_json::to_string(task)?;
        
        conn.lpush(RedisKeys::DEAD_LETTER_QUEUE, &task_json).await?;
        conn.set(&RedisKeys::task(&task.id.to_string()), &task_json).await?;
        
        Ok(())
    }

    async fn complete_task(&mut self, task: &Task, result: Result<serde_json::Value, TaskQueueError>) -> Result<(), TaskQueueError> {
        match result {
            Ok(data) => {
                let mut conn = self.redis_client.get_async_connection().await?;
                let mut updated_task = task.clone();
                
                updated_task.status = TaskStatus::Completed;
                updated_task.result = Some(data);
                updated_task.completed_at = Some(Utc::now());
                
                self.status.tasks_completed += 1;
                self.status.status = WorkerState::Idle;
                self.status.current_task = None;
                
                let task_json = serde_json::to_string(&updated_task)?;
                conn.set(&RedisKeys::task(&task.id.to_string()), &task_json).await?;
                
                info!("Task {} completed successfully", task.id);
                self.heartbeat().await?;
            }
            Err(e) => {
                self.handle_task_failure(task, &e).await?;
            }
        }
        
        Ok(())
    }

    async fn run(&mut self) -> Result<(), TaskQueueError> {
        self.register().await?;
        
        let heartbeat_interval = Duration::from_secs(10);
        let mut heartbeat_tick = time::interval(heartbeat_interval);
        
        info!("Worker {} started. Capabilities: {:?}", self.name, self.capabilities);
        
        loop {
            tokio::select! {
                _ = heartbeat_tick.tick() => {
                    if let Err(e) = self.heartbeat().await {
                        warn!("Heartbeat failed: {}", e);
                    }
                }
                task_result = self.fetch_task() => {
                    match task_result {
                        Ok(Some(task)) => {
                            let result = self.execute_task(&task).await;
                            if let Err(e) = self.complete_task(&task, result).await {
                                error!("Failed to complete task: {}", e);
                            }
                        }
                        Ok(None) => {}
                        Err(e) => {
                            error!("Error fetching task: {}", e);
                            time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), TaskQueueError> {
    tracing_subscriber::fmt::init();

    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let worker_name = std::env::var("WORKER_NAME").ok();
    let capabilities_str = std::env::var("WORKER_CAPABILITIES")
        .unwrap_or_else(|_| "python,echo".to_string());
    let capabilities: Vec<String> = capabilities_str
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    let mut worker = Worker::new(&redis_url, worker_name, capabilities).await?;
    worker.run().await?;

    Ok(())
}
