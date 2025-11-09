# QueueCTL System Architecture Design

## Tech Stack Selection

**Chosen Stack: Python**
- **Rationale**: Python offers excellent CLI development capabilities with libraries like Click or argparse, strong concurrency support with asyncio/multiprocessing, and rich ecosystem for data persistence (SQLite, JSON). It's well-suited for rapid prototyping while being production-ready. The choice balances development speed, maintainability, and performance requirements.

**Key Libraries**:
- `click` - CLI framework
- `sqlite3` - Embedded database for persistence
- `asyncio` - Concurrent worker management
- `psutil` - Process management
- `schedule` - For scheduled jobs (bonus)
- `flask` - Minimal web dashboard (bonus)

## High-Level Architecture Overview

QueueCTL is a distributed job queue system designed for background task processing with the following core components:

### Core Components

1. **CLI Interface** - User interaction layer
2. **Job Storage** - Persistent data layer
3. **Worker Manager** - Process orchestration
4. **Job Processor** - Execution engine
5. **Dead Letter Queue** - Failure handling
6. **Configuration Manager** - System settings

### Architecture Diagram

```mermaid
graph TB
    CLI[CLI Interface] --> JM[Job Manager]
    CLI --> WM[Worker Manager]
    CLI --> SM[Status Monitor]
    CLI --> CM[Config Manager]

    JM --> JS[Job Storage<br/>SQLite]
    WM --> WP[Worker Pool<br/>Async Processes]
    WP --> JP[Job Processor]

    JP --> JS
    JP --> DLQ[Dead Letter Queue]

    JP -.-> Metrics[Metrics Collector<br/>Bonus]
    JP -.-> Logger[Output Logger<br/>Bonus]

    Dashboard[Web Dashboard<br/>Bonus] --> JS
    Dashboard --> Metrics

    Scheduler[Job Scheduler<br/>Bonus] --> JM
```

### Component Interactions

- **CLI Interface**: Entry point for all user operations (enqueue, start workers, status, etc.)
- **Job Manager**: Handles job CRUD operations and state transitions
- **Worker Manager**: Spawns and manages worker processes
- **Job Processor**: Executes jobs within worker processes with retry logic
- **Job Storage**: SQLite database for persistent job data
- **DLQ**: Separate storage for permanently failed jobs

## Data Models

### Job Model

```python
@dataclass
class Job:
    id: str
    command: str
    state: JobState  # pending, processing, completed, failed, dead
    attempts: int = 0
    max_retries: int = 3
    priority: int = 1  # Bonus: 1=low, 5=high
    timeout: int = 300  # Bonus: seconds
    run_at: Optional[datetime] = None  # Bonus: scheduled jobs
    created_at: datetime
    updated_at: datetime
    scheduled_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    output: Optional[str] = None  # Bonus: execution output
    error: Optional[str] = None
```

### Worker Model

```python
@dataclass
class Worker:
    id: str
    pid: int
    status: WorkerStatus  # idle, busy, stopping
    current_job_id: Optional[str] = None
    started_at: datetime
    last_heartbeat: datetime
```

### Configuration Model

```python
@dataclass
class Config:
    max_retries: int = 3
    backoff_base: int = 2  # seconds
    worker_count: int = 1
    job_timeout: int = 300  # seconds
    db_path: str = "queuectl.db"
    log_level: str = "INFO"
```

## Component Specifications

### Job Storage Component

**Technology**: SQLite with SQLAlchemy ORM
**Rationale**: ACID compliance, embedded (no server), good performance for read-heavy workloads

**Schema**:
- `jobs` table: Core job data
- `dlq_jobs` table: Dead letter queue
- `workers` table: Active worker tracking
- `job_logs` table: Execution logs (bonus)
- `metrics` table: Performance metrics (bonus)

**Key Features**:
- Atomic transactions for state changes
- Indexes on state, priority, run_at for efficient queries
- Connection pooling for concurrent access

### Worker Management System

**Architecture**: Master-worker pattern with async coordination

**Key Features**:
- Process-based isolation (multiprocessing)
- Heartbeat monitoring for health checks
- Graceful shutdown handling
- Load balancing across workers
- Prevention of duplicate job processing via atomic updates

**Concurrency Handling**:
- Optimistic locking for job assignment
- Database-level row locking for critical sections
- Async coordination between master and workers

### Retry Logic with Exponential Backoff

**Algorithm**:
```python
def calculate_backoff_delay(attempt: int, base: int = 2) -> int:
    return base ** attempt  # 2^1=2s, 2^2=4s, 2^3=8s, etc.
```

**Implementation**:
- Failed jobs marked as `failed` state
- Delay calculated based on attempt count
- Job rescheduled after delay expires
- Max retries exceeded → move to DLQ

### Dead Letter Queue (DLQ)

**Design**:
- Separate table/collection for dead jobs
- Manual inspection and retry capabilities
- Retention policy (configurable)
- Analytics on failure patterns

**Operations**:
- `dlq list` - View dead jobs
- `dlq retry <job_id>` - Re-enqueue dead job
- `dlq purge` - Clean up old dead jobs

### CLI Interface Architecture

**Framework**: Click library
**Structure**:
```
queuectl/
├── __init__.py
├── cli.py          # Main CLI entry point
├── commands/
│   ├── enqueue.py
│   ├── worker.py
│   ├── status.py
│   ├── list.py
│   └── dlq.py
└── core/
    ├── job_manager.py
    ├── worker_manager.py
    ├── storage.py
    └── config.py
```

**Command Groups**:
- `queuectl enqueue <json>` - Add job
- `queuectl worker start/stop/status` - Worker management
- `queuectl status` - System overview
- `queuectl list --state <state>` - Job listing
- `queuectl dlq list/retry/purge` - DLQ operations
- `queuectl config get/set` - Configuration

## Bonus Features Implementation

### Job Timeout Handling
- Per-job configurable timeout
- SIGTERM sent on timeout, SIGKILL after grace period
- Job marked as failed on timeout

### Priority Queues
- Priority levels 1-5 (1=lowest, 5=highest)
- FIFO within same priority
- Higher priority jobs processed first

### Scheduled Jobs
- `run_at` field for delayed execution
- Background scheduler thread
- Cron-like syntax support (optional)

### Output Logging
- Capture stdout/stderr from job execution
- Store in database with job record
- CLI commands to view job output

### Metrics and Monitoring
- Execution time tracking
- Success/failure rates
- Queue depth monitoring
- Worker utilization stats

### Minimal Web Dashboard
- Flask-based simple web app
- Real-time job status
- Metrics visualization
- Basic DLQ management

## Production Considerations

### Performance Optimizations
- Connection pooling for database
- Batch job processing
- Memory-efficient job storage
- Async I/O for non-blocking operations

### Monitoring & Observability
- Structured logging with levels
- Metrics collection (Prometheus-compatible)
- Health check endpoints
- Alerting on queue depth/failure rates

### Scalability
- Horizontal scaling via multiple QueueCTL instances
- Shared storage backend (PostgreSQL upgrade path)
- Load balancer for web dashboard

### Reliability
- Graceful degradation on storage failures
- Circuit breaker for external dependencies
- Idempotent operations
- Data consistency checks

## Trade-offs and Assumptions

### Trade-offs
1. **SQLite vs PostgreSQL**: SQLite chosen for simplicity/simplicity, but limits horizontal scaling
2. **Process-based workers**: Better isolation but higher memory overhead vs threads
3. **File-based config**: Simple but requires restart for changes vs runtime config
4. **In-memory scheduling**: Fast but loses scheduled jobs on restart vs persistent scheduler

### Assumptions
1. Single-node deployment (no distributed requirements)
2. Jobs are short-running (< 5 minutes typical)
3. Storage I/O is not bottleneck
4. CLI usage primary interface (web dashboard bonus)
5. English-only command output
6. Unix-like environment for job execution

### Security Considerations
- Input validation for job commands
- No arbitrary code execution (shell commands only)
- File system permissions for database/logs
- Network isolation for web dashboard

This architecture provides a solid foundation for a production-grade job queue system while maintaining simplicity for the internship scope.