pub struct RedisKeys;

impl RedisKeys {
    pub const TASK_QUEUE: &'static str = "task_queue";
    pub const TASK_QUEUE_HIGH: &'static str = "task_queue:high";
    pub const TASK_QUEUE_MEDIUM: &'static str = "task_queue:medium";
    pub const TASK_QUEUE_LOW: &'static str = "task_queue:low";
    pub const TASK_PREFIX: &'static str = "task:";
    pub const WORKER_PREFIX: &'static str = "worker:";
    pub const WORKERS_SET: &'static str = "workers:active";
    pub const TASK_RESULT_PREFIX: &'static str = "task_result:";
    pub const DEAD_LETTER_QUEUE: &'static str = "dead_letter_queue";
    pub const DELAYED_SET: &'static str = "delayed_tasks";

    pub fn task(task_id: &str) -> String {
        format!("{}{}", Self::TASK_PREFIX, task_id)
    }

    pub fn worker(worker_id: &str) -> String {
        format!("{}{}", Self::WORKER_PREFIX, worker_id)
    }

    pub fn task_result(task_id: &str) -> String {
        format!("{}{}", Self::TASK_RESULT_PREFIX, task_id)
    }
}
