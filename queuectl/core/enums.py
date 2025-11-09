from enum import Enum


class JobState(Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"


class WorkerStatus(Enum):
    IDLE = "idle"
    BUSY = "busy"
    STOPPING = "stopping"