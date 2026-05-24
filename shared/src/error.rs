use thiserror::Error;

#[derive(Error, Debug)]
pub enum TaskQueueError {
    #[error("Redis error: {0}")]
    Redis(#[from] redis::RedisError),
    
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    
    #[error("Task not found: {0}")]
    TaskNotFound(String),
    
    #[error("Worker not found: {0}")]
    WorkerNotFound(String),
    
    #[error("Invalid task status transition")]
    InvalidStatusTransition,
    
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    
    #[error("Task timeout")]
    TaskTimeout,
    
    #[error("Python execution error: {0}")]
    PythonExecution(String),
    
    #[error("Other error: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, TaskQueueError>;
