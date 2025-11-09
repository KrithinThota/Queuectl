from dataclasses import dataclass
from datetime import datetime
from typing import Optional
from .enums import JobState, WorkerStatus


@dataclass
class Job:
    id: str
    command: str
    state: JobState
    created_at: datetime
    updated_at: datetime
    attempts: int = 0
    max_retries: int = 3
    priority: int = 1  # 1=low, 5=high
    timeout: int = 300  # seconds
    run_at: Optional[datetime] = None
    scheduled_at: Optional[datetime] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    output: Optional[str] = None
    error: Optional[str] = None


@dataclass
class Worker:
    id: str
    pid: int
    status: WorkerStatus
    started_at: datetime
    last_heartbeat: datetime
    current_job_id: Optional[str] = None


@dataclass
class Config:
    max_retries: int = 3
    backoff_base: int = 2  # seconds
    worker_count: int = 1
    job_timeout: int = 300  # seconds
    db_path: str = "queuectl.db"
    log_level: str = "INFO"