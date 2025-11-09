# QueueCTL - Background Job Queue System

[![Python](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A production-grade CLI-based background job queue system built in Python. QueueCTL manages background jobs with worker processes, implements exponential backoff for retries, and maintains a Dead Letter Queue (DLQ) for permanently failed jobs.

## 🎯 Overview

QueueCTL is designed for reliable background task processing with the following key features:

- **Job Management**: Enqueue, process, and monitor background jobs
- **Worker Processes**: Multiple concurrent workers with graceful shutdown
- **Retry Logic**: Automatic retries with exponential backoff
- **Dead Letter Queue**: Handles permanently failed jobs
- **Persistence**: SQLite-based storage survives restarts
- **Monitoring**: Real-time metrics and web dashboard
- **Priority Queues**: Job prioritization (1-5, higher is better)
- **Scheduled Jobs**: Delayed execution with `run_at` timestamps
- **Job Output Logging**: Capture and store execution results

## 📦 Installation

### Prerequisites

- Python 3.8 or higher
- pip package manager

### Setup

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd queuectl
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Verify installation:**
   ```bash
   python -m queuectl.cli --help
   ```

## 🚀 Quick Start

### 1. Enqueue a Job

```bash
# Simple job
python -m queuectl.cli enqueue "echo 'Hello, World!'"

# Job with custom settings
python -m queuectl.cli enqueue --priority 3 --timeout 60 --max-retries 5 "python script.py"
```

### 2. Start Workers

```bash
# Start a single worker
python -m queuectl.cli worker start

# Start multiple workers
python -m queuectl.cli worker start --count 3
```

### 3. Check System Status

```bash
python -m queuectl.cli status
```

**Example Output:**
```
System Status
========================================

Job Statistics:
   Pending: 1
   Processing: 0
   Completed: 2
   Failed: 0
   Dead: 0

Active Workers: 1

Worker Details:
   Alive worker_12345 (idle) - Job: none
```

## 📋 CLI Commands

### Job Management

#### Enqueue Jobs
```bash
# Basic job
python -m queuectl.cli enqueue "sleep 5"

# With options
python -m queuectl.cli enqueue --priority 5 --timeout 300 --max-retries 3 "curl http://api.example.com"

# Scheduled job
python -m queuectl.cli enqueue --run-at "2025-11-09T15:30:00" "echo 'Scheduled task'"
```

#### List Jobs
```bash
# All jobs
python -m queuectl.cli list

# Filter by state
python -m queuectl.cli list --state pending
python -m queuectl.cli list --state completed --limit 10
```

#### View Job Logs
```bash
python -m queuectl.cli logs job_1762668191242393
```

**Example Output:**
```
Job Logs: job_1762668191242393
==============================
Command: echo 'Hello World'
State: completed
Priority: 1
Attempts: 0/3
Created: 2025-11-09 06:03:11
Started: 2025-11-09 06:03:15
Completed: 2025-11-09 06:03:16

Output:
------------------------------
Hello World

Error:
------------------------------
(No output)
```

### Worker Management

#### Start Workers
```bash
# Start default number of workers (from config)
python -m queuectl.cli worker start

# Start specific count
python -m queuectl.cli worker start --count 5
```

#### Stop Workers
```bash
# Gracefully stop all workers
python -m queuectl.cli worker stop
```

### Dead Letter Queue (DLQ)

#### List Dead Jobs
```bash
python -m queuectl.cli dlq list
python -m queuectl.cli dlq list --limit 20
```

#### Retry Dead Jobs
```bash
python -m queuectl.cli dlq retry job_1762668191242393
```

#### Purge Old Dead Jobs
```bash
# Purge jobs older than 24 hours
python -m queuectl.cli dlq purge

# Purge jobs older than 48 hours
python -m queuectl.cli dlq purge --max-age-hours 48
```

### Configuration Management

#### View Configuration
```bash
# All settings
python -m queuectl.cli config get

# Specific setting
python -m queuectl.cli config get max-retries
```

**Example Output:**
```
Configuration Settings:
------------------------------
max_retries: 3
backoff_base: 2
worker_count: 1
job_timeout: 300
db_path: queuectl.db
log_level: INFO
```

#### Update Configuration
```bash
python -m queuectl.cli config set max-retries 5
python -m queuectl.cli config set worker-count 3
python -m queuectl.cli config set log-level DEBUG
```

### Monitoring & Observability

#### Start Monitoring Server
```bash
# Default (localhost:9090)
python -m queuectl.cli monitor server

# Custom host/port
python -m queuectl.cli monitor server --host 0.0.0.0 --port 8080
```

#### View Alerts
```bash
python -m queuectl.cli monitor alerts
```

#### Performance Statistics
```bash
python -m queuectl.cli monitor performance
```

## 🏗️ Architecture Overview

### System Components

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   CLI Interface │───▶│  Job Manager    │───▶│   Database      │
│                 │    │                 │    │  (SQLite)       │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ Worker Manager  │───▶│ Job Processor   │───▶│ Dead Letter Q   │
│                 │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Monitoring    │    │   Metrics       │    │  Web Dashboard  │
│   Manager       │    │   Collector     │    │    (Flask)      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

### Job Lifecycle

1. **Pending**: Job is created and waiting for worker assignment
2. **Processing**: Job is being executed by a worker
3. **Completed**: Job finished successfully
4. **Failed**: Job failed but can be retried
5. **Dead**: Job permanently failed and moved to DLQ

### Retry Logic

Failed jobs are retried with exponential backoff:
- **Delay Formula**: `delay = backoff_base ^ attempt`
- **Example**: Base=2, Attempt 1: 2s, Attempt 2: 4s, Attempt 3: 8s
- **Max Retries**: Configurable (default: 3)
- **DLQ**: Jobs exceeding max retries move to Dead Letter Queue

### Data Persistence

- **Database**: SQLite with SQLAlchemy ORM
- **Tables**: jobs, dlq_jobs, workers, job_logs, metrics
- **Atomic Operations**: Database transactions ensure consistency
- **Connection Pooling**: Optimized for concurrent access

## ⚙️ Configuration

### Configuration Options

| Setting | Default | Description |
|---------|---------|-------------|
| `max-retries` | 3 | Maximum retry attempts per job |
| `backoff-base` | 2 | Base for exponential backoff calculation |
| `worker-count` | 1 | Default number of workers to start |
| `job-timeout` | 300 | Job execution timeout in seconds |
| `db-path` | queuectl.db | Path to SQLite database file |
| `log-level` | INFO | Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL) |

### Runtime Configuration

```bash
# Set retry limit
python -m queuectl.cli config set max-retries 5

# Set backoff base
python -m queuectl.cli config set backoff-base 3

# Change log level
python -m queuectl.cli config set log-level DEBUG
```

## 🧪 Testing

### Prerequisites

```bash
pip install pytest pytest-cov pytest-mock
```

### Run Tests

```bash
# Run all tests
python -m pytest tests/

# Run with coverage
python -m pytest tests/ --cov=queuectl --cov-report=html --cov-report=term-missing -v

# Run specific test file
python -m pytest tests/test_cli.py -v

# Run specific test
python -m pytest tests/test_job_manager.py::test_create_job -v
```

### Test Scenarios Covered

1. **Basic Job Completion**: Jobs execute successfully
2. **Retry & Backoff**: Failed jobs retry with exponential backoff
3. **DLQ Handling**: Permanently failed jobs move to DLQ
4. **Worker Concurrency**: Multiple workers process jobs without conflicts
5. **Invalid Commands**: Malformed commands fail gracefully
6. **Persistence**: Jobs survive system restarts
7. **Priority Queues**: Higher priority jobs processed first
8. **Scheduled Jobs**: Delayed execution works correctly
9. **Timeout Handling**: Jobs timeout appropriately
10. **Output Logging**: Job output captured and stored

### Integration Testing

```bash
# Test end-to-end job processing
python -c "
import subprocess
import time

# Enqueue a job
subprocess.run(['python', '-m', 'queuectl.cli', 'enqueue', 'echo test'])
time.sleep(1)

# Start worker
worker = subprocess.Popen(['python', '-m', 'queuectl.cli', 'worker', 'start', '--count', '1'])

# Wait for processing
time.sleep(5)

# Check status
subprocess.run(['python', '-m', 'queuectl.cli', 'status'])

# Stop worker
worker.terminate()
"
```

## 🌟 Bonus Features

### Job Priority Queues

Jobs can be assigned priorities from 1-5 (1=lowest, 5=highest):

```bash
# High priority job
python -m queuectl.cli enqueue --priority 5 "urgent-task.sh"

# Low priority job
python -m queuectl.cli enqueue --priority 1 "background-cleanup.sh"
```

### Scheduled Jobs

Schedule jobs for future execution:

```bash
# Schedule for specific time
python -m queuectl.cli enqueue --run-at "2025-11-09T15:30:00" "daily-backup.sh"

# Alternative syntax
python -m queuectl.cli schedule "monthly-report.py" "2025-12-01T09:00:00"
```

### Job Output Logging

All job execution output is captured and stored:

```bash
# View job output
python -m queuectl.cli logs job_1762668191242393
```

### Job Timeout Handling

Configure per-job timeouts:

```bash
# 60 second timeout
python -m queuectl.cli enqueue --timeout 60 "long-running-task.sh"
```

### Web Dashboard

Monitor jobs through a web interface:

```bash
python -m queuectl.cli monitor server --host 0.0.0.0 --port 9090
```

Then visit `http://localhost:9090` in your browser.

### Metrics & Monitoring

Real-time performance metrics and alerting:

```bash
# View current alerts
python -m queuectl.cli monitor alerts

# Performance statistics
python -m queuectl.cli monitor performance
```

## 🤔 Assumptions & Trade-offs

### Assumptions

1. **Single-Node Deployment**: Designed for single-machine operation
2. **Short-Running Jobs**: Typical jobs complete within 5 minutes
3. **Shell Command Jobs**: Jobs are executable shell commands
4. **Unix-like Environment**: Commands use Unix-style paths and executables
5. **SQLite Performance**: I/O operations are not the primary bottleneck
6. **CLI Primary Interface**: Command-line usage is the main interaction method

### Trade-offs

1. **SQLite vs PostgreSQL**
   - **Chosen**: SQLite for simplicity and zero-configuration
   - **Trade-off**: Limits horizontal scaling capabilities
   - **Mitigation**: Shared storage backend upgrade path available

2. **Process-based Workers**
   - **Chosen**: Better isolation and fault tolerance
   - **Trade-off**: Higher memory overhead than threads
   - **Benefit**: Prevents worker crashes from affecting others

3. **File-based Configuration**
   - **Chosen**: Simple and restart-independent
   - **Trade-off**: Requires restart for config changes
   - **Benefit**: No runtime config consistency issues

4. **In-Memory Scheduling**
   - **Chosen**: Fast and simple for current scope
   - **Trade-off**: Scheduled jobs lost on restart
   - **Mitigation**: Persistent scheduler can be added

## 🔧 Troubleshooting

### Common Issues

#### Workers Won't Start
```bash
# Check Python version compatibility
python --version

# Ensure dependencies are installed
pip install -r requirements.txt

# Check database permissions
ls -la queuectl.db
```

#### Jobs Not Processing
```bash
# Check worker status
python -m queuectl.cli status

# Verify workers are running
python -m queuectl.cli worker start --count 1

# Check job state
python -m queuectl.cli list --state pending
```

#### Database Errors
```bash
# Reset database (WARNING: destroys all data)
rm queuectl.db
python -m queuectl.cli status  # Recreates database
```

#### Permission Issues
```bash
# Ensure write permissions for database file
chmod 664 queuectl.db

# Check directory permissions
ls -ld .
```

### Debug Mode

Enable detailed logging:

```bash
python -m queuectl.cli --log-level DEBUG enqueue "echo test"
```

### Performance Tuning

For high-throughput scenarios:

```bash
# Increase worker count
python -m queuectl.cli config set worker-count 10

# Adjust retry settings
python -m queuectl.cli config set max-retries 5
python -m queuectl.cli config set backoff-base 3

# Increase timeout for long jobs
python -m queuectl.cli config set job-timeout 1800
```

## 📊 Performance Characteristics

### Benchmarks (Approximate)

- **Job Throughput**: 50-100 jobs/minute (depending on job complexity)
- **Memory Usage**: ~50MB base + 10MB per worker
- **Database Size**: ~1KB per job record
- **Startup Time**: < 2 seconds
- **Query Latency**: < 100ms for typical operations

### Scaling Considerations

- **Vertical Scaling**: Increase worker count and system resources
- **Database Optimization**: Add indexes for high-volume deployments
- **Monitoring**: Implement alerting for queue depth and failure rates

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Development Setup

```bash
# Install development dependencies
pip install -r requirements.txt
pip install pytest pytest-cov pytest-mock

# Run tests
python -m pytest tests/ --cov=queuectl -v

# Format code
black queuectl/
isort queuectl/
```

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Built with [Click](https://click.palletsprojects.com/) for CLI
- Database layer powered by [SQLAlchemy](https://www.sqlalchemy.org/)
- Monitoring with [Prometheus](https://prometheus.io/) client
- Web dashboard using [Flask](https://flask.palletsprojects.com/)

---

**QueueCTL** - Reliable background job processing for Python applications.