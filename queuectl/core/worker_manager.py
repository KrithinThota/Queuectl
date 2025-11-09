import logging
import multiprocessing
import os
import signal
import subprocess
import threading
import time
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import psutil

from .database import DatabaseManager
from .job_manager import JobManager
from .models import Worker
from .enums import WorkerStatus
from .monitoring import get_structured_logger, log_worker_event, MonitoringManager

logger = get_structured_logger(__name__)


class WorkerProcess:
    """Represents a worker process that executes jobs"""

    def __init__(self, worker_id: str, db_manager: DatabaseManager, job_manager: JobManager, monitoring_manager: Optional[MonitoringManager] = None):
        self.worker_id = worker_id
        self.db = db_manager
        self.job_manager = job_manager
        self.monitoring = monitoring_manager
        self.process: Optional[multiprocessing.Process] = None
        self.stop_event = multiprocessing.Event()
        self.heartbeat_thread: Optional[threading.Thread] = None

    def start(self):
        """Start the worker process"""
        if self.process and self.process.is_alive():
            logger.warning(f"Worker {self.worker_id} is already running")
            return

        self.stop_event.clear()
        self.process = multiprocessing.Process(
            target=self._worker_loop,
            args=(self.worker_id, self.stop_event),
            daemon=True
        )
        self.process.start()

        # Start heartbeat thread
        self.heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            daemon=True
        )
        self.heartbeat_thread.start()

        log_worker_event(logger, "worker_started", self.worker_id, pid=self.process.pid)

    def stop(self):
        """Stop the worker process gracefully"""
        if not self.process or not self.process.is_alive():
            return

        logger.info(f"Stopping worker {self.worker_id}")
        self.stop_event.set()

        # Wait for graceful shutdown
        self.process.join(timeout=10)

        if self.process.is_alive():
            log_worker_event(logger, "worker_force_terminate", self.worker_id, reason="graceful_shutdown_failed")
            self.process.terminate()
            self.process.join(timeout=5)

            if self.process.is_alive():
                log_worker_event(logger, "worker_force_kill", self.worker_id, reason="terminate_failed")
                self.process.kill()
                self.process.join()

        # Stop heartbeat thread
        if self.heartbeat_thread and self.heartbeat_thread.is_alive():
            self.heartbeat_thread.join(timeout=1)

        log_worker_event(logger, "worker_stopped", self.worker_id)

    def is_alive(self) -> bool:
        """Check if worker process is alive"""
        return self.process is not None and self.process.is_alive()

    def _worker_loop(self, worker_id: str, stop_event: multiprocessing.Event):
        """Main worker loop that processes jobs"""
        try:
            # Register worker in database
            worker = Worker(
                id=worker_id,
                pid=os.getpid(),
                status=WorkerStatus.IDLE,
                started_at=datetime.utcnow(),
                last_heartbeat=datetime.utcnow()
            )
            self.db.create_worker(worker)

            log_worker_event(logger, "worker_process_started", worker_id, pid=os.getpid())

            while not stop_event.is_set():
                try:
                    # Update heartbeat
                    worker.last_heartbeat = datetime.utcnow()
                    self.db.update_worker(worker)

                    # Try to get next job
                    job = self.job_manager.get_next_pending_job()

                    if job:
                        # Start processing job
                        if self.job_manager.start_job(job.id, worker_id):
                            worker.status = WorkerStatus.BUSY
                            worker.current_job_id = job.id
                            self.db.update_worker(worker)

                            log_worker_event(logger, "worker_job_processing", worker_id, job_id=job.id, priority=job.priority)

                            # Execute the job with timing
                            start_time = time.time()
                            success, output = self._execute_job(job.command, job.timeout)
                            execution_time = time.time() - start_time

                            if success:
                                self.job_manager.complete_job(job.id, output)
                                log_worker_event(logger, "worker_job_completed", worker_id, job_id=job.id, execution_time=execution_time)

                                # Record performance metrics
                                if self.monitoring:
                                    self.monitoring.record_worker_performance(worker_id, job.id, execution_time)

                            else:
                                self.job_manager.fail_job(job.id, output or "Job execution failed")
                                log_worker_event(logger, "worker_job_failed", worker_id, job_id=job.id, execution_time=execution_time, error=output)

                            # Mark worker as idle
                            worker.status = WorkerStatus.IDLE
                            worker.current_job_id = None
                            self.db.update_worker(worker)
                        else:
                            log_worker_event(logger, "worker_job_start_failed", worker_id, job_id=job.id, reason="could_not_acquire_lock")
                    else:
                        # No jobs available, sleep briefly
                        time.sleep(1)

                except Exception as e:
                    log_worker_event(logger, "worker_loop_error", worker_id, error=str(e))
                    time.sleep(1)

        except Exception as e:
            log_worker_event(logger, "worker_fatal_error", worker_id, error=str(e))
        finally:
            # Cleanup
            try:
                if worker.current_job_id:
                    self.job_manager.fail_job(worker.current_job_id, "Worker crashed")
                    log_worker_event(logger, "worker_cleanup_failed_job", worker_id, job_id=worker.current_job_id)
                self.db.delete_worker(worker_id)
                log_worker_event(logger, "worker_cleanup_completed", worker_id)
            except Exception as e:
                log_worker_event(logger, "worker_cleanup_error", worker_id, error=str(e))

    async def _execute_job_async(self, command: str, timeout: int) -> tuple[bool, Optional[str]]:
        """Execute a job command asynchronously"""
        try:
            logger.debug(f"Executing command asynchronously: {command}")

            # Run subprocess in thread pool to avoid blocking
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(
                self._executor,
                self._execute_job_sync,
                command,
                timeout
            )
            return result

        except Exception as e:
            return False, f"Async command execution error: {str(e)}"

    def _execute_job_sync(self, command: str, timeout: int) -> tuple[bool, Optional[str]]:
        """Execute a job command synchronously"""
        try:
            logger.debug(f"Executing command: {command}")

            # Use subprocess with optimized settings
            result = subprocess.run(
                command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=timeout,
                # Optimize subprocess performance
                bufsize=0,  # Unbuffered
                preexec_fn=os.setsid if os.name != 'nt' else None  # Create new process group
            )

            output = result.stdout.strip() if result.stdout else None
            error = result.stderr.strip() if result.stderr else None

            if result.returncode == 0:
                return True, output
            else:
                error_msg = error or f"Command failed with return code {result.returncode}"
                return False, error_msg

        except subprocess.TimeoutExpired:
            return False, f"Command timed out after {timeout} seconds"
        except Exception as e:
            return False, f"Command execution error: {str(e)}"

    def _execute_job(self, command: str, timeout: int) -> tuple[bool, Optional[str]]:
        """Execute a job command with async support"""
        if self._async_loop and not self._async_loop.is_closed():
            # Use async execution if available
            try:
                return self._async_loop.run_until_complete(
                    self._execute_job_async(command, timeout)
                )
            except Exception as e:
                logger.warning(f"Async execution failed, falling back to sync: {e}")
                return self._execute_job_sync(command, timeout)
        else:
            # Fallback to sync execution
            return self._execute_job_sync(command, timeout)

    def _heartbeat_loop(self):
        """Send periodic heartbeats to indicate worker is alive"""
        while not self.stop_event.is_set():
            try:
                time.sleep(5)  # Heartbeat every 5 seconds
                if not self.stop_event.is_set():
                    # Update heartbeat in database
                    worker = self.db.get_worker(self.worker_id)
                    if worker:
                        worker.last_heartbeat = datetime.utcnow()
                        self.db.update_worker(worker)
            except Exception as e:
                logger.error(f"Error sending heartbeat for worker {self.worker_id}: {e}")


class WorkerManager:
    """
    Manages worker processes including starting, stopping, and monitoring.
    """

    def __init__(self, db_manager: DatabaseManager, job_manager: JobManager, monitoring_manager: Optional[MonitoringManager] = None):
        self.db = db_manager
        self.job_manager = job_manager
        self.monitoring = monitoring_manager
        self.workers: Dict[str, WorkerProcess] = {}
        self._lock = threading.RLock()
        self._retry_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # Async execution pool for better concurrency
        self._executor = ThreadPoolExecutor(max_workers=20, thread_name_prefix="worker-exec")
        self._async_loop: Optional[asyncio.AbstractEventLoop] = None

    def start_workers(self, count: int = 1) -> List[str]:
        """
        Start the specified number of worker processes with optimized initialization.

        Args:
            count: Number of workers to start

        Returns:
            List of worker IDs that were started
        """
        with self._lock:
            started_workers = []

            # Initialize async loop if not already done
            if not self._async_loop or self._async_loop.is_closed():
                try:
                    self._async_loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(self._async_loop)
                except Exception as e:
                    logger.warning(f"Failed to initialize async loop: {e}")

            for i in range(count):
                worker_id = f"worker_{int(time.time() * 1000000)}_{i}"

                if worker_id in self.workers:
                    logger.warning(f"Worker {worker_id} already exists")
                    continue

                worker_process = WorkerProcess(worker_id, self.db, self.job_manager, self.monitoring)
                worker_process.start()

                self.workers[worker_id] = worker_process
                started_workers.append(worker_id)

                # Reduced delay for faster startup
                time.sleep(0.05)

            # Start retry processing thread if not already running
            if not self._retry_thread or not self._retry_thread.is_alive():
                self._start_retry_processor()

            logger.info(f"Started {len(started_workers)} workers")
            return started_workers

    def stop_workers(self, worker_ids: Optional[List[str]] = None) -> int:
        """
        Stop worker processes.

        Args:
            worker_ids: Specific workers to stop, or None to stop all

        Returns:
            Number of workers stopped
        """
        with self._lock:
            if worker_ids is None:
                worker_ids = list(self.workers.keys())

            stopped_count = 0

            for worker_id in worker_ids:
                if worker_id in self.workers:
                    self.workers[worker_id].stop()
                    del self.workers[worker_id]
                    stopped_count += 1
                else:
                    logger.warning(f"Worker {worker_id} not found")

            logger.info(f"Stopped {stopped_count} workers")
            return stopped_count

    def stop_all_workers(self) -> int:
        """
        Stop all worker processes and cleanup resources.

        Returns:
            Number of workers stopped
        """
        with self._lock:
            # Stop retry processor
            self._stop_retry_processor()

            # Stop all workers
            worker_count = self.stop_workers()

            # Cleanup async resources
            if self._executor:
                self._executor.shutdown(wait=True)
                self._executor = None

            if self._async_loop and not self._async_loop.is_closed():
                self._async_loop.close()
                self._async_loop = None

            return worker_count

    def get_worker_status(self) -> Dict[str, Dict[str, Any]]:
        """
        Get status of all workers.

        Returns:
            Dictionary mapping worker IDs to their status info
        """
        with self._lock:
            status = {}

            # Check managed workers
            for worker_id, worker_process in self.workers.items():
                status[worker_id] = {
                    "managed": True,
                    "alive": worker_process.is_alive(),
                    "pid": worker_process.process.pid if worker_process.process else None
                }

            # Also check database for any workers we might not be managing
            db_workers = self.db.list_workers()
            for worker in db_workers:
                if worker.id not in status:
                    # Check if process is actually running
                    try:
                        process = psutil.Process(worker.pid)
                        is_alive = process.is_running()
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        is_alive = False

                    status[worker.id] = {
                        "managed": False,
                        "alive": is_alive,
                        "pid": worker.pid,
                        "status": worker.status.value,
                        "current_job": worker.current_job_id,
                        "last_heartbeat": worker.last_heartbeat.isoformat() if worker.last_heartbeat else None
                    }
                else:
                    # Update with database info
                    status[worker_id].update({
                        "status": worker.status.value,
                        "current_job": worker.current_job_id,
                        "last_heartbeat": worker.last_heartbeat.isoformat() if worker.last_heartbeat else None
                    })

            return status

    def cleanup_dead_workers(self) -> int:
        """
        Clean up workers that are no longer running.

        Returns:
            Number of workers cleaned up
        """
        with self._lock:
            cleaned_count = 0
            current_time = datetime.utcnow()

            # Check database workers
            db_workers = self.db.list_workers()

            for worker in db_workers:
                try:
                    process = psutil.Process(worker.pid)
                    is_alive = process.is_running()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    is_alive = False

                # If process is dead or heartbeat is too old (>30 seconds)
                if not is_alive or (current_time - worker.last_heartbeat) > timedelta(seconds=30):
                    log_worker_event(logger, "worker_dead_detected", worker.id, last_heartbeat=worker.last_heartbeat.isoformat(), current_job=worker.current_job_id)

                    # Release any job it was working on
                    if worker.current_job_id:
                        self.job_manager.fail_job(worker.current_job_id, "Worker died")
                        log_worker_event(logger, "worker_dead_job_failed", worker.id, job_id=worker.current_job_id)

                    # Remove from database
                    self.db.delete_worker(worker.id)

                    # Remove from managed workers if present
                    if worker.id in self.workers:
                        del self.workers[worker.id]

                    cleaned_count += 1

            return cleaned_count

    def get_active_worker_count(self) -> int:
        """
        Get the number of currently active workers.

        Returns:
            Number of active workers
        """
        status = self.get_worker_status()
        return sum(1 for worker_info in status.values() if worker_info.get("alive", False))

    def _start_retry_processor(self):
        """Start the retry queue processor thread"""
        if self._retry_thread and self._retry_thread.is_alive():
            return

        self._stop_event.clear()
        self._retry_thread = threading.Thread(
            target=self._retry_processor_loop,
            daemon=True
        )
        self._retry_thread.start()
        logger.info("Started retry queue processor")

    def _stop_retry_processor(self):
        """Stop the retry queue processor thread"""
        if self._retry_thread and self._retry_thread.is_alive():
            self._stop_event.set()
            self._retry_thread.join(timeout=5)
            logger.info("Stopped retry queue processor")

    def _retry_processor_loop(self):
        """Process jobs that are ready for retry"""
        while not self._stop_event.is_set():
            try:
                # Process retry queue every 10 seconds
                time.sleep(10)

                if not self._stop_event.is_set():
                    processed = self.job_manager.process_retry_queue()
                    if processed > 0:
                        logger.info(f"Processed {processed} jobs ready for retry")

            except Exception as e:
                logger.error(f"Error in retry processor loop: {e}")
                time.sleep(5)  # Brief pause on error