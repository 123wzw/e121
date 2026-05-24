# 分布式任务队列系统

基于 Rust + Redis 的分布式任务队列系统，包含 Broker、Worker 和 CLI 三个组件。

## 架构

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  CLI 工具   │────▶│  Broker     │────▶│   Redis     │
└─────────────┘     └─────────────┘     └─────────────┘
                           │                   ▲
                           │                   │
                           ▼                   │
                     ┌─────────────┐          │
                     │   Worker    │──────────┘
                     └─────────────┘
```

## 组件说明

### 1. Broker (服务端)
- 基于 Actix Web 提供 HTTP API
- 接收任务并存储到 Redis
- 提供任务状态查询和 Worker 状态查询接口

### 2. Worker (消费者)
- 从 Redis 队列消费任务
- 支持执行 Python 脚本（通过子进程调用）
- 支持 `echo` 和 `python` 两种任务类型
- 心跳机制和状态上报

### 3. CLI (命令行工具)
- 提交任务
- 查询任务状态
- 查看 Worker 列表和状态
- 健康检查

## 快速开始

### 前置要求
- Rust 1.70+
- Redis 6.0+
- Python 3.7+

### 1. 启动 Redis
```bash
# Windows (使用 Chocolatey)
choco install redis
redis-server

# 或使用 Docker
docker run -p 6379:6379 redis
```

### 2. 编译项目
```bash
cargo build --release
```

### 3. 启动 Broker
```bash
# 设置环境变量
set REDIS_URL=redis://127.0.0.1/
set BROKER_HOST=127.0.0.1
set BROKER_PORT=8080

# 启动
cargo run --bin broker
```

### 4. 启动 Worker
```bash
# 设置环境变量
set REDIS_URL=redis://127.0.0.1/
set WORKER_NAME=worker-1
set WORKER_CAPABILITIES=python,echo

# 启动
cargo run --bin worker
```

### 5. 使用 CLI 提交任务

#### 提交 echo 任务
```bash
cargo run --bin cli -- submit --task-type echo --payload '{"message": "Hello World"}'
```

#### 提交 Python 任务
```bash
cargo run --bin cli -- submit --task-type python --python_script examples/scripts/hello.py --python_args Rust
```

#### 提交 Python 计算任务
```bash
cargo run --bin cli -- submit --task-type python --python_script examples/scripts/calc.py --python_args add 10 20
```

#### 查询任务状态
```bash
cargo run --bin cli -- status <task-id>
```

#### 查看 Worker 列表
```bash
cargo run --bin cli -- workers
```

#### 查看各队列状态
```bash
cargo run --bin cli -- queue-status
```

#### 健康检查
```bash
cargo run --bin cli -- health
```

## API 接口

### POST /tasks
提交新任务

**请求体:**
```json
{
  "task_type": "python",
  "payload": {
    "script_path": "examples/scripts/hello.py",
    "args": ["World"]
  },
  "timeout_seconds": 300
}
```

**响应:**
```json
{
  "task_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "Pending"
}
```

### GET /tasks/{task_id}
查询任务状态

**响应:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "task_type": "python",
  "payload": {...},
  "status": "Completed",
  "worker_id": "worker-1",
  "result": {...},
  "created_at": "2024-01-01T00:00:00Z",
  "started_at": "2024-01-01T00:00:01Z",
  "completed_at": "2024-01-01T00:00:02Z"
}
```

### GET /workers
获取所有 Worker 状态

### GET /dead-letter-queue
获取死信队列中的任务（所有重试次数用尽的失败任务）

### GET /health
健康检查

## 任务重试机制

### 工作原理

```
任务失败
    ↓
检查重试次数 < 最大重试次数?
    ├─ 是 → 加入延迟队列 (ZSET) → 等待延时 → 重新入队执行
    └─ 否 → 移入死信队列 → 任务标记为 Failed
```

### 特性

1. **指数退避延迟**：每次重试延迟 = 基础延迟 × 重试次数
   - 第1次重试：延迟 5s
   - 第2次重试：延迟 10s
   - 第3次重试：延迟 15s
   - ...

2. **死信队列**：重试次数用尽后，任务移入死信队列，不会丢失

3. **可配置参数**：
   - `max_retries`：最大重试次数（默认3次）
   - `retry_delay_seconds`：重试基础延迟（默认5秒）

### Redis 数据结构

| Key | 类型 | 用途 |
|-----|------|------|
| `task_queue` | LIST | 待执行任务队列 |
| `delayed_tasks` | ZSET | 延迟重试任务（score=执行时间戳） |
| `dead_letter_queue` | LIST | 死信队列 |
| `task:<id>` | STRING | 任务详情 |

## 项目结构

```
.
├── Cargo.toml              # Workspace 配置
├── shared/                 # 共享库
│   ├── src/
│   │   ├── lib.rs          # 数据结构定义
│   │   ├── error.rs        # 错误类型
│   │   └── redis_keys.rs   # Redis 键管理
│   └── Cargo.toml
├── broker/                 # Broker 服务端
│   ├── src/main.rs
│   └── Cargo.toml
├── worker/                 # Worker 消费者
│   ├── src/main.rs
│   └── Cargo.toml
├── cli/                    # 命令行工具
│   ├── src/main.rs
│   └── Cargo.toml
└── examples/
    └── scripts/            # 示例 Python 脚本
        ├── hello.py
        └── calc.py
```

## 扩展任务类型

在 `worker/src/main.rs` 的 `execute_task` 方法中添加新的 match 分支即可扩展新的任务类型：

```rust
match task.task_type.as_str() {
    "python" => self.execute_python_task(task).await,
    "echo" => Ok(task.payload.clone()),
    "your_type" => self.execute_your_task(task).await,
    _ => Err(...),
}
```

## 环境变量

| 变量名 | 默认值 | 说明 |
|--------|--------|------|
| REDIS_URL | redis://127.0.0.1/ | Redis 连接地址 |
| BROKER_HOST | 127.0.0.1 | Broker 监听地址 |
| BROKER_PORT | 8080 | Broker 监听端口 |
| WORKER_NAME | 自动生成 | Worker 名称 |
| WORKER_CAPABILITIES | python,echo | Worker 能力列表 |
