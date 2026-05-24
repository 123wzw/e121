use clap::{Parser, Subcommand};
use colored::*;
use reqwest::Client;
use shared::{Task, TaskSubmission, TaskResponse, WorkerStatus, PythonTaskPayload, QueueStatus, TaskPriority};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "tq")]
#[command(about = "分布式任务队列 CLI", long_about = None)]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    broker_url: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Submit {
        #[arg(long)]
        task_type: String,

        #[arg(long)]
        payload: Option<String>,

        #[arg(long)]
        python_script: Option<PathBuf>,

        #[arg(long, num_args = 0..)]
        python_args: Vec<String>,

        #[arg(long)]
        timeout: Option<u64>,

        #[arg(long, default_value_t = 3)]
        max_retries: u32,

        #[arg(long, default_value_t = 5)]
        retry_delay: u64,

        #[arg(long, default_value = "medium")]
        priority: String,
    },
    Status {
        task_id: String,
    },
    Workers,
    Health,
    DeadLetterQueue,
    QueueStatus,
}

struct TaskQueueClient {
    client: Client,
    base_url: String,
}

impl TaskQueueClient {
    fn new(base_url: String) -> Self {
        Self {
            client: Client::new(),
            base_url,
        }
    }

    async fn submit_task(&self, submission: TaskSubmission) -> Result<TaskResponse, reqwest::Error> {
        let url = format!("{}/tasks", self.base_url);
        let response = self.client.post(&url).json(&submission).send().await?;
        response.json::<TaskResponse>().await
    }

    async fn get_task_status(&self, task_id: &str) -> Result<Task, reqwest::Error> {
        let url = format!("{}/tasks/{}", self.base_url, task_id);
        let response = self.client.get(&url).send().await?;
        response.json::<Task>().await
    }

    async fn get_workers(&self) -> Result<Vec<WorkerStatus>, reqwest::Error> {
        let url = format!("{}/workers", self.base_url);
        let response = self.client.get(&url).send().await?;
        response.json::<Vec<WorkerStatus>>().await
    }

    async fn health_check(&self) -> Result<bool, reqwest::Error> {
        let url = format!("{}/health", self.base_url);
        let response = self.client.get(&url).send().await?;
        Ok(response.status().is_success())
    }

    async fn get_dead_letter_queue(&self) -> Result<Vec<Task>, reqwest::Error> {
        let url = format!("{}/dead-letter-queue", self.base_url);
        let response = self.client.get(&url).send().await?;
        response.json::<Vec<Task>>().await
    }

    async fn get_queue_status(&self) -> Result<QueueStatus, reqwest::Error> {
        let url = format!("{}/queue-status", self.base_url);
        let response = self.client.get(&url).send().await?;
        response.json::<QueueStatus>().await
    }
}

fn format_status(status: &shared::TaskStatus) -> ColoredString {
    match status {
        shared::TaskStatus::Pending => "Pending".yellow(),
        shared::TaskStatus::Running => "Running".cyan(),
        shared::TaskStatus::Completed => "Completed".green(),
        shared::TaskStatus::Failed => "Failed".red(),
        shared::TaskStatus::Timeout => "Timeout".magenta(),
    }
}

fn format_worker_state(state: &shared::WorkerState) -> ColoredString {
    match state {
        shared::WorkerState::Idle => "Idle".green(),
        shared::WorkerState::Busy => "Busy".yellow(),
        shared::WorkerState::Offline => "Offline".red(),
    }
}

fn format_priority(priority: &shared::TaskPriority) -> ColoredString {
    match priority {
        shared::TaskPriority::High => "High".red().bold(),
        shared::TaskPriority::Medium => "Medium".yellow(),
        shared::TaskPriority::Low => "Low".blue(),
    }
}

async fn handle_submit(
    client: &TaskQueueClient,
    task_type: String,
    payload: Option<String>,
    python_script: Option<PathBuf>,
    python_args: Vec<String>,
    timeout: Option<u64>,
    max_retries: u32,
    retry_delay: u64,
    priority_str: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let priority = TaskPriority::from_str(&priority_str).unwrap_or_default();
    
    let payload_value = if task_type == "python" {
        if let Some(script_path) = python_script {
            let script_str = script_path.to_string_lossy().to_string();
            let python_payload = PythonTaskPayload::new(script_str, python_args);
            serde_json::to_value(python_payload)?
        } else {
            return Err("Python task requires --python_script".into());
        }
    } else if let Some(payload_str) = payload {
        serde_json::from_str(&payload_str)?
    } else {
        return Err("Non-python task requires --payload".into());
    };

    let submission = TaskSubmission {
        task_type,
        payload: payload_value,
        priority: Some(priority),
        timeout_seconds: timeout,
        max_retries: Some(max_retries),
        retry_delay_seconds: Some(retry_delay),
    };

    let response = client.submit_task(submission).await?;
    println!("{}", "任务提交成功!".green().bold());
    println!("任务ID: {}", response.task_id.to_string().cyan());
    println!("优先级: {}", format_priority(&priority));
    println!("状态: {}", format_status(&response.status));
    println!("最大重试: {} 次", max_retries.to_string().yellow());
    println!("重试延迟: {} 秒", retry_delay.to_string().yellow());

    Ok(())
}

async fn handle_status(client: &TaskQueueClient, task_id: String) -> Result<(), Box<dyn std::error::Error>> {
    let task = client.get_task_status(&task_id).await?;

    println!("\n{}", "=== 任务详情 ===".bold());
    println!("任务ID:   {}", task.id.to_string().cyan());
    println!("类型:     {}", task.task_type);
    println!("优先级:   {}", format_priority(&task.priority));
    println!("状态:     {}", format_status(&task.status));
    println!("重试:     {}/{}", task.retry_count.to_string().yellow(), task.max_retries.to_string().yellow());
    
    if let Some(worker_id) = &task.worker_id {
        println!("Worker:   {}", worker_id);
    }
    
    println!("创建时间: {}", task.created_at);
    
    if let Some(started) = &task.started_at {
        println!("开始时间: {}", started);
    }
    
    if let Some(completed) = &task.completed_at {
        println!("完成时间: {}", completed);
    }

    if let Some(result) = &task.result {
        println!("\n{}", "=== 执行结果 ===".bold());
        println!("{}", serde_json::to_string_pretty(result)?);
    }

    if let Some(error) = &task.error {
        println!("\n{}", "=== 错误信息 ===".bold());
        println!("{}", error.red());
    }

    Ok(())
}

async fn handle_queue_status(client: &TaskQueueClient) -> Result<(), Box<dyn std::error::Error>> {
    let status = client.get_queue_status().await?;

    println!("\n{}", "=== 队列状态 ===".bold());
    println!();
    println!("{}  高优先级: {}", "High".red().bold(), status.high_priority.to_string().cyan());
    println!("{}  中优先级: {}", "Medium".yellow(), status.medium_priority.to_string().cyan());
    println!("{}   低优先级: {}", "Low".blue(), status.low_priority.to_string().cyan());
    println!();
    println!("延迟队列:   {}", status.delayed.to_string().cyan());
    println!("死信队列:   {}", status.dead_letter.to_string().red());
    println!();

    let total = status.high_priority + status.medium_priority + status.low_priority + status.delayed;
    println!("待处理总数: {}", total.to_string().cyan());

    Ok(())
}

async fn handle_dead_letter_queue(client: &TaskQueueClient) -> Result<(), Box<dyn std::error::Error>> {
    let tasks = client.get_dead_letter_queue().await?;

    println!("\n{}", "=== 死信队列 ===".bold());
    println!("共 {} 个失败任务\n", tasks.len().to_string().red());

    for task in tasks {
        println!("{} ({})", task.id.to_string().cyan(), task.task_type);
        println!("  重试次数: {}/{}", task.retry_count, task.max_retries);
        if let Some(error) = &task.error {
            println!("  错误: {}", error.red());
        }
        println!();
    }

    Ok(())
}

async fn handle_workers(client: &TaskQueueClient) -> Result<(), Box<dyn std::error::Error>> {
    let workers = client.get_workers().await?;

    println!("\n{}", "=== Worker 列表 ===".bold());
    println!("共找到 {} 个 Worker\n", workers.len().to_string().cyan());

    for worker in workers {
        println!("{} ({})", worker.name.bold(), worker.id[..8].cyan());
        println!("  状态:       {}", format_worker_state(&worker.status));
        println!("  能力:       {}", worker.capabilities.join(", "));
        println!("  已完成:     {}", worker.tasks_completed.to_string().green());
        println!("  失败:       {}", worker.tasks_failed.to_string().red());
        println!("  最后活跃:   {}", worker.last_seen);
        println!("  注册时间:   {}", worker.registered_at);
        
        if let Some(current_task) = &worker.current_task {
            println!("  当前任务:   {}", current_task);
        }
        println!();
    }

    Ok(())
}

async fn handle_health(client: &TaskQueueClient) -> Result<(), Box<dyn std::error::Error>> {
    let healthy = client.health_check().await?;
    
    if healthy {
        println!("{}", "Broker 状态: 健康".green().bold());
    } else {
        println!("{}", "Broker 状态: 不健康".red().bold());
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let client = TaskQueueClient::new(cli.broker_url);

    match cli.command {
        Commands::Submit {
            task_type,
            payload,
            python_script,
            python_args,
            timeout,
            max_retries,
            retry_delay,
            priority,
        } => {
            handle_submit(&client, task_type, payload, python_script, python_args, timeout, max_retries, retry_delay, priority).await?;
        }
        Commands::Status { task_id } => {
            handle_status(&client, task_id).await?;
        }
        Commands::Workers => {
            handle_workers(&client).await?;
        }
        Commands::Health => {
            handle_health(&client).await?;
        }
        Commands::DeadLetterQueue => {
            handle_dead_letter_queue(&client).await?;
        }
        Commands::QueueStatus => {
            handle_queue_status(&client).await?;
        }
    }

    Ok(())
}
