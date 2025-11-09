import logging
import threading
import time
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from dataclasses import dataclass
from heapq import heappush, heappop
import gc
from weakref import WeakValueDictionary
from .database import DatabaseManager
from .models import Job, Worker
from .enums import JobState, WorkerStatus
from .monitoring import get_structured_logger, log_job_event, MonitoringManager

logger = get_structured_logger(__name__)


@dataclass
class JobPriorityItem:
    """Priority queue item for jobs"""
    priority: int
    created_at: datetime
    job_id: str

    def __lt__(self, other):
        # Higher priority first, then earlier creation time
        if self.priority != other.priority:
            return self.priority > other.priority
        return self.created_at < other.created_at


class JobManager:
    """
    Manages job lifecycle including state transitions, locking, and scheduling.
    """

    def __init__(self, db_manager: DatabaseManager, config_manager, monitoring_manager: Optional[MonitoringManager] = None):
        self.db = db_manager
        self.config_manager = config_manager
        self.monitoring = monitoring_manager
        self._lock = threading.RLock()

        # Use WeakValueDictionary for memory-efficient caching
        self._job_cache = WeakValueDictionary()
        self._cache_ttl = 30  # seconds
        self._cache_timestamps: Dict[str, datetime] = {}

        # Memory management
        self._memory_cleanup_threshold = 1000  # Clean up after 1000 operations
        self._operation_count = 0

    def _get_cached_job(self, job_id: str) -> Optional[Job]:
        """Get job from cache if valid"""
        if job_id in self._job_cache:
            if datetime.utcnow() - self._cache_timestamps[job_id] < timedelta(seconds=self._cache_ttl):
                return self._job_cache[job_id]
            else:
                # Cache expired
                del self._job_cache[job_id]
                del self._cache_timestamps[job_id]
        return None

    def _set_cached_job(self, job: Job):
        """Cache a job"""
        self._job_cache[job.id] = job
        self._cache_timestamps[job.id] = datetime.utcnow()

    def _invalidate_cache(self, job_id: str):
        """Invalidate cache for a job"""
        if job_id in self._job_cache:
            del self._job_cache[job_id]
        if job_id in self._cache_timestamps:
            del self._cache_timestamps[job_id]

    def _cleanup_memory(self):
        """Periodic memory cleanup"""
        self._operation_count += 1
        if self._operation_count >= self._memory_cleanup_threshold:
            # Clean up expired cache entries
            now = datetime.utcnow()
            expired_keys = [
                job_id for job_id, timestamp in self._cache_timestamps.items()
                if (now - timestamp).total_seconds() > self._cache_ttl
            ]
            for job_id in expired_keys:
                self._invalidate_cache(job_id)

            # Force garbage collection
            gc.collect()

            self._operation_count = 0
            logger.debug("Performed memory cleanup")

    def create_job(self, command: str, priority: int = 1, timeout: int = 300,
                   run_at: Optional[datetime] = None, max_retries: int = 3) -> Job:
        """
        Create a new job with the specified parameters.

        Args:
            command: The command to execute
            priority: Job priority (1-5, higher is better)
            timeout: Job timeout in seconds
            run_at: When to run the job (for scheduled jobs)
            max_retries: Maximum number of retry attempts

        Returns:
            The created Job instance
        """
        with self._lock:
            job_id = f"job_{int(time.time() * 1000000)}"
            now = datetime.utcnow()

            job = Job(
                id=job_id,
                command=command,
                state=JobState.PENDING,
                created_at=now,
                updated_at=now,
                priority=priority,
                timeout=timeout,
                run_at=run_at,
                max_retries=max_retries
            )

            try:
                self.db.create_job(job)
                self._set_cached_job(job)

                # Metrics and logging
                if self.monitoring and hasattr(self.monitoring, 'job_created_total'):
                    self.monitoring.job_created_total.labels(priority=str(priority)).inc()
                log_job_event(logger, "job_created", job_id, priority=priority, command=command[:50])

                # Periodic memory cleanup
                self._cleanup_memory()

                return job
            except Exception as e:
                log_job_event(logger, "job_creation_failed", job_id, error=str(e), priority=priority)
                raise

    def get_job(self, job_id: str) -> Optional[Job]:
        """
        Get a job by ID, using cache when possible.

        Args:
            job_id: The job ID to retrieve

        Returns:
            Job instance or None if not found
        """
        with self._lock:
            # Check cache first
            cached_job = self._get_cached_job(job_id)
            if cached_job:
                return cached_job

            # Fetch from database
            job = self.db.get_job(job_id)
            if job:
                self._set_cached_job(job)
            return job

    def get_next_pending_job(self) -> Optional[Job]:
        """
        Get the next pending job to process, considering priority and scheduling.

        Returns:
            The next job to process or None if no jobs available
        """
        with self._lock:
            try:
                pending_jobs = self.db.get_pending_jobs(limit=50)  # Get more for priority sorting

                if not pending_jobs:
                    return None

                # Use priority queue to find the highest priority job
                priority_queue = []
                now = datetime.utcnow()

                for job in pending_jobs:
                    # Skip scheduled jobs that aren't ready yet
                    if job.run_at and job.run_at > now:
                        continue

                    heappush(priority_queue, JobPriorityItem(
                        priority=job.priority,
                        created_at=job.created_at,
                        job_id=job.id
                    ))

                if not priority_queue:
                    return None

                # Get the highest priority job
                next_item = heappop(priority_queue)
                job = self.get_job(next_item.job_id)

                if job:
                    self._set_cached_job(job)

                return job

            except Exception as e:
                logger.error(f"Failed to get next pending job: {e}")
                return None

    def start_job(self, job_id: str, worker_id: str) -> bool:
        """
        Start processing a job by a worker. This includes locking the job.

        Args:
            job_id: The job to start
            worker_id: The worker starting the job

        Returns:
            True if job was successfully started, False otherwise
        """
        with self._lock:
            try:
                # Use database-level locking
                success = self.db.assign_job_to_worker(job_id, worker_id)

                if success:
                    # Update cache
                    job = self.get_job(job_id)
                    if job:
                        job.state = JobState.PROCESSING
                        job.started_at = datetime.utcnow()
                        job.updated_at = datetime.utcnow()
                        job.attempts += 1
                        self._set_cached_job(job)

                        # Metrics and logging
                        if self.monitoring:
                            self.monitoring.job_retry_total.labels(priority=str(job.priority)).inc()
                        log_job_event(logger, "job_started", job_id, worker_id=worker_id, priority=job.priority, attempts=job.attempts)

                    return True
                else:
                    log_job_event(logger, "job_start_failed", job_id, worker_id=worker_id, reason="locked_or_unavailable")
                    return False

            except Exception as e:
                log_job_event(logger, "job_start_error", job_id, worker_id=worker_id, error=str(e))
                return False

    def complete_job(self, job_id: str, output: Optional[str] = None) -> bool:
        """
        Mark a job as completed successfully.

        Args:
            job_id: The job to complete
            output: Optional output from the job execution

        Returns:
            True if job was completed successfully
        """
        with self._lock:
            try:
                job = self.get_job(job_id)
                if not job:
                    logger.error(f"Job {job_id} not found for completion")
                    return False

                if job.state != JobState.PROCESSING:
                    logger.warning(f"Job {job_id} is not in processing state (current: {job.state})")
                    return False

                now = datetime.utcnow()
                job.state = JobState.COMPLETED
                job.completed_at = now
                job.updated_at = now
                job.output = output

                self.db.update_job(job)
                self._set_cached_job(job)

                # Calculate execution time and record metrics
                execution_time = (now - job.started_at).total_seconds() if job.started_at else 0
                if self.monitoring:
                    self.monitoring.record_job_execution_time(job_id, execution_time, job.priority)
                    self.monitoring.job_completed_total.labels(priority=str(job.priority)).inc()

                log_job_event(logger, "job_completed", job_id, execution_time=execution_time, priority=job.priority, output_length=len(output) if output else 0)
                return True

            except Exception as e:
                log_job_event(logger, "job_completion_failed", job_id, error=str(e))
                return False

    def fail_job(self, job_id: str, error: str, should_retry: bool = True) -> bool:
        """
        Mark a job as failed. May retry with exponential backoff if attempts remaining.

        Args:
            job_id: The job that failed
            error: Error message
            should_retry: Whether to retry the job

        Returns:
            True if job was handled successfully
        """
        with self._lock:
            try:
                job = self.get_job(job_id)
                if not job:
                    logger.error(f"Job {job_id} not found for failure")
                    return False

                if job.state != JobState.PROCESSING:
                    logger.warning(f"Job {job_id} is not in processing state (current: {job.state})")
                    return False

                now = datetime.utcnow()
                job.updated_at = now
                job.error = error

                if should_retry and job.attempts < job.max_retries:
                    # Retry the job with exponential backoff
                    job.state = JobState.PENDING
                    job.attempts += 1
                    # Exponential backoff: base^attempts seconds
                    backoff_seconds = self.config_manager.get_backoff_base() ** job.attempts
                    job.run_at = now + timedelta(seconds=backoff_seconds)

                    # Metrics and logging
                    if self.monitoring:
                        self.monitoring.job_retry_total.labels(priority=str(job.priority)).inc()
                    log_job_event(logger, "job_retry_scheduled", job_id, attempts=job.attempts, max_retries=job.max_retries, backoff_seconds=backoff_seconds, error=error)
                else:
                    # Move to DLQ (DEAD state) after max retries
                    if job.attempts >= job.max_retries:
                        job.state = JobState.DEAD
                        if self.monitoring:
                            self.monitoring.job_failed_total.labels(priority=str(job.priority), reason="max_retries_exceeded").inc()
                        log_job_event(logger, "job_moved_to_dlq", job_id, attempts=job.attempts, max_retries=job.max_retries, error=error)
                    else:
                        job.state = JobState.FAILED
                        if self.monitoring:
                            self.monitoring.job_failed_total.labels(priority=str(job.priority), reason="no_retry").inc()
                        log_job_event(logger, "job_failed", job_id, attempts=job.attempts, max_retries=job.max_retries, error=error)

                self.db.update_job(job)
                self._set_cached_job(job)

                return True

            except Exception as e:
                log_job_event(logger, "job_fail_operation_error", job_id, error=str(e))
                return False

    def retry_job(self, job_id: str) -> bool:
        """
        Manually retry a failed job.

        Args:
            job_id: The job to retry

        Returns:
            True if retry was initiated
        """
        with self._lock:
            try:
                job = self.get_job(job_id)
                if not job:
                    logger.error(f"Job {job_id} not found for retry")
                    return False

                if job.state not in [JobState.FAILED, JobState.DEAD]:
                    logger.warning(f"Job {job_id} is not in failed/dead state (current: {job.state})")
                    return False

                now = datetime.utcnow()
                job.state = JobState.PENDING
                job.updated_at = now
                job.error = None  # Clear previous error
                job.run_at = None  # Clear any scheduling
                # Reset attempts for manual retry
                job.attempts = 0

                self.db.update_job(job)
                self._set_cached_job(job)

                logger.info(f"Manually retrying job {job_id}")
                return True

            except Exception as e:
                logger.error(f"Failed to retry job {job_id}: {e}")
                return False

    def cancel_job(self, job_id: str) -> bool:
        """
        Cancel a pending job.

        Args:
            job_id: The job to cancel

        Returns:
            True if job was cancelled
        """
        with self._lock:
            try:
                job = self.get_job(job_id)
                if not job:
                    logger.error(f"Job {job_id} not found for cancellation")
                    return False

                if job.state not in [JobState.PENDING, JobState.PROCESSING]:
                    logger.warning(f"Job {job_id} cannot be cancelled (current state: {job.state})")
                    return False

                now = datetime.utcnow()
                job.state = JobState.FAILED
                job.updated_at = now
                job.error = "Job cancelled by user"

                self.db.update_job(job)
                self._set_cached_job(job)

                logger.info(f"Cancelled job {job_id}")
                return True

            except Exception as e:
                logger.error(f"Failed to cancel job {job_id}: {e}")
                return False

    def get_job_stats(self) -> Dict[str, int]:
        """
        Get statistics about jobs in different states.

        Returns:
            Dictionary with counts for each job state
        """
        with self._lock:
            try:
                stats = {}
                for state in JobState:
                    jobs = self.db.list_jobs(state=state)
                    stats[state.value] = len(jobs)
                return stats
            except Exception as e:
                logger.error(f"Failed to get job stats: {e}")
                return {}

    def get_dead_letter_queue(self, limit: int = 100) -> List[Job]:
        """
        Get jobs in the dead letter queue (DEAD state).

        Args:
            limit: Maximum number of jobs to return

        Returns:
            List of dead jobs
        """
        with self._lock:
            try:
                return self.db.list_jobs(state=JobState.DEAD, limit=limit)
            except Exception as e:
                logger.error(f"Failed to get dead letter queue: {e}")
                return []

    def purge_dead_letter_queue(self, max_age_hours: int = 24) -> int:
        """
        Purge old jobs from the dead letter queue.

        Args:
            max_age_hours: Maximum age in hours for jobs to keep

        Returns:
            Number of jobs purged
        """
        with self._lock:
            try:
                cutoff_time = datetime.utcnow() - timedelta(hours=max_age_hours)
                dead_jobs = self.db.list_jobs(state=JobState.DEAD, limit=1000)
                purged_count = 0

                for job in dead_jobs:
                    if job.updated_at < cutoff_time:
                        self.db.delete_job(job.id)
                        self._invalidate_cache(job.id)
                        purged_count += 1

                if purged_count > 0:
                    logger.info(f"Purged {purged_count} jobs from dead letter queue")

                return purged_count

            except Exception as e:
                logger.error(f"Failed to purge dead letter queue: {e}")
                return 0

    def cleanup_expired_jobs(self, max_age_hours: int = 24) -> int:
        """
        Clean up old completed/failed jobs.

        Args:
            max_age_hours: Maximum age in hours for jobs to keep

        Returns:
            Number of jobs cleaned up
        """
        with self._lock:
            try:
                cutoff_time = datetime.utcnow() - timedelta(hours=max_age_hours)
                cleaned_count = 0

                # Get old jobs
                old_jobs = []
                for state in [JobState.COMPLETED, JobState.FAILED, JobState.DEAD]:
                    jobs = self.db.list_jobs(state=state, limit=1000)
                    old_jobs.extend([j for j in jobs if j.updated_at < cutoff_time])

                # Delete them
                for job in old_jobs:
                    self.db.delete_job(job.id)
                    self._invalidate_cache(job.id)
                    cleaned_count += 1

                if cleaned_count > 0:
                    logger.info(f"Cleaned up {cleaned_count} old jobs")

                return cleaned_count

            except Exception as e:
                logger.error(f"Failed to cleanup expired jobs: {e}")
                return 0

    def release_worker_lock(self, worker_id: str) -> bool:
        """
        Release a worker from its current job (used when job times out).

        Args:
            worker_id: The worker to release

        Returns:
            True if worker was released
        """
        with self._lock:
            try:
                worker = self.db.get_worker(worker_id)
                if not worker or worker.status != WorkerStatus.BUSY:
                    return False

                # Mark worker as idle
                worker.status = WorkerStatus.IDLE
                worker.current_job_id = None
                worker.last_heartbeat = datetime.utcnow()

                self.db.update_worker(worker)

                # If there was a job, mark it as failed with retry logic
                if worker.current_job_id:
                    self.fail_job(worker.current_job_id, "Job timed out", should_retry=True)

                logger.info(f"Released worker {worker_id} from job")
                return True

            except Exception as e:
                logger.error(f"Failed to release worker {worker_id}: {e}")
                return False

    def process_retry_queue(self) -> int:
        """
        Process jobs that are ready for retry (past their backoff time).

        Returns:
            Number of jobs moved back to pending state
        """
        with self._lock:
            try:
                now = datetime.utcnow()
                processed_count = 0

                # Get jobs that are pending but have a run_at time in the past
                retry_jobs = self.db.list_jobs(state=JobState.PENDING, limit=100)
                retry_jobs = [job for job in retry_jobs if job.run_at and job.run_at <= now]

                for job in retry_jobs:
                    job.state = JobState.PENDING
                    job.run_at = None  # Clear the scheduling
                    job.updated_at = now

                    self.db.update_job(job)
                    self._set_cached_job(job)

                    logger.info(f"Job {job.id} is now ready for retry (attempt {job.attempts})")
                    processed_count += 1

                return processed_count

            except Exception as e:
                logger.error(f"Failed to process retry queue: {e}")
                return 0