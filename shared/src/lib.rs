use serde::{Deserialize, Serialize};
use uuid::Uuid;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::fmt;

pub mod error;
pub mod redis_keys;

pub use error::TaskQueueError;
pub use redis_keys::RedisKeys;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Timeout,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, PartialOrd, Ord, Eq, Hash)]
pub enum TaskPriority {
    Low = 0,
    Medium = 1,
    High = 2,
}

impl fmt::Display for TaskPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaskPriority::High => write!(f, "High"),
            TaskPriority::Medium => write!(f, "Medium"),
            TaskPriority::Low => write!(f, "Low"),
        }
    }
}

impl Default for TaskPriority {
    fn default() -> Self {
        TaskPriority::Medium
    }
}

impl TaskPriority {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "high" | "h" => Some(TaskPriority::High),
            "medium" | "m" | "mid" => Some(TaskPriority::Medium),
            "low" | "l" => Some(TaskPriority::Low),
            _ => None,
        }
    }

    pub fn queue_key(&self) -> &'static str {
        match self {
            TaskPriority::High => RedisKeys::TASK_QUEUE_HIGH,
            TaskPriority::Medium => RedisKeys::TASK_QUEUE_MEDIUM,
            TaskPriority::Low => RedisKeys::TASK_QUEUE_LOW,
        }
    }

    pub fn all() -> [TaskPriority; 3] {
        [TaskPriority::High, TaskPriority::Medium, TaskPriority::Low]
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: Uuid,
    pub task_type: String,
    pub payload: serde_json::Value,
    pub status: TaskStatus,
    pub priority: TaskPriority,
    pub worker_id: Option<String>,
    pub result: Option<serde_json::Value>,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub timeout_seconds: Option<u64>,
    pub max_retries: u32,
    pub retry_count: u32,
    pub retry_delay_seconds: u64,
}

impl Task {
    pub fn new(
        task_type: String,
        payload: serde_json::Value,
        priority: TaskPriority,
        timeout_seconds: Option<u64>,
        max_retries: Option<u32>,
        retry_delay_seconds: Option<u64>,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            task_type,
            payload,
            status: TaskStatus::Pending,
            priority,
            worker_id: None,
            result: None,
            error: None,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
            timeout_seconds,
            max_retries: max_retries.unwrap_or(3),
            retry_count: 0,
            retry_delay_seconds: retry_delay_seconds.unwrap_or(5),
        }
    }

    pub fn should_retry(&self) -> bool {
        self.retry_count < self.max_retries
    }

    pub fn increment_retry(&mut self) {
        self.retry_count += 1;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub id: String,
    pub name: String,
    pub status: WorkerState,
    pub current_task: Option<Uuid>,
    pub tasks_completed: u64,
    pub tasks_failed: u64,
    pub last_seen: DateTime<Utc>,
    pub registered_at: DateTime<Utc>,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WorkerState {
    Idle,
    Busy,
    Offline,
}

impl WorkerStatus {
    pub fn new(id: String, name: String, capabilities: Vec<String>) -> Self {
        Self {
            id,
            name,
            status: WorkerState::Idle,
            current_task: None,
            tasks_completed: 0,
            tasks_failed: 0,
            last_seen: Utc::now(),
            registered_at: Utc::now(),
            capabilities,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskSubmission {
    pub task_type: String,
    pub payload: serde_json::Value,
    pub priority: Option<TaskPriority>,
    pub timeout_seconds: Option<u64>,
    pub max_retries: Option<u32>,
    pub retry_delay_seconds: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStatus {
    pub high_priority: usize,
    pub medium_priority: usize,
    pub low_priority: usize,
    pub delayed: usize,
    pub dead_letter: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskResponse {
    pub task_id: Uuid,
    pub status: TaskStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PythonTaskPayload {
    pub script_path: String,
    pub args: Vec<String>,
    pub env: Option<HashMap<String, String>>,
}

impl PythonTaskPayload {
    pub fn new(script_path: String, args: Vec<String>) -> Self {
        Self {
            script_path,
            args,
            env: None,
        }
    }
}
