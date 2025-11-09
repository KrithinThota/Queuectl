import pytest
import time
import threading
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock, call

from queuectl.core.worker_manager import WorkerManager, WorkerProcess
from queuectl.core.models import Worker
from queuectl.core.enums import WorkerStatus, JobState


class TestWorkerProcess:
    def test_worker_process_init(self, temp_db, job_manager):
        """Test WorkerProcess initialization"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        assert worker_process.worker_id == "test_worker"
        assert worker_process.db == temp_db
        assert worker_process.job_manager == job_manager
        assert worker_process.process is None
        assert worker_process.heartbeat_thread is None

    def test_worker_process_start_stop(self, temp_db, job_manager):
        """Test starting and stopping a worker process"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        # Start worker
        worker_process.start()
        assert worker_process.is_alive()

        # Give it a moment to register
        time.sleep(0.1)

        # Check worker is in database
        worker = temp_db.get_worker("test_worker")
        assert worker is not None
        assert worker.status == WorkerStatus.IDLE

        # Stop worker
        worker_process.stop()
        assert not worker_process.is_alive()

        # Worker should be cleaned up from database
        worker = temp_db.get_worker("test_worker")
        assert worker is None

    def test_worker_process_double_start(self, temp_db, job_manager, caplog):
        """Test starting a worker that's already running"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        worker_process.start()
        assert worker_process.is_alive()

        # Try to start again
        worker_process.start()
        assert "already running" in caplog.text

        worker_process.stop()

    def test_worker_process_execute_job_success(self, temp_db, job_manager):
        """Test successful job execution"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        # Test the _execute_job method directly
        success, output = worker_process._execute_job("echo hello", 30)
        assert success is True
        assert output == "hello"

    def test_worker_process_execute_job_failure(self, temp_db, job_manager):
        """Test failed job execution"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        # Test with a failing command
        success, output = worker_process._execute_job("false", 30)
        assert success is False
        assert "failed" in output.lower()

    def test_worker_process_execute_job_timeout(self, temp_db, job_manager):
        """Test job execution timeout"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        # Test with a command that sleeps longer than timeout
        success, output = worker_process._execute_job("timeout 5", 1)
        assert success is False
        assert "timed out" in output.lower()

    @patch('psutil.Process')
    def test_worker_process_heartbeat(self, mock_psutil, temp_db, job_manager):
        """Test heartbeat functionality"""
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)

        # Mock psutil process
        mock_process = MagicMock()
        mock_psutil.return_value = mock_process

        worker_process.start()
        time.sleep(0.1)  # Let it start

        # Wait for a heartbeat (should happen within 6 seconds)
        time.sleep(6)

        # Check that heartbeat was updated
        worker = temp_db.get_worker("test_worker")
        assert worker is not None
        initial_heartbeat = worker.last_heartbeat

        # Wait for another heartbeat
        time.sleep(6)
        worker = temp_db.get_worker("test_worker")
        assert worker.last_heartbeat > initial_heartbeat

        worker_process.stop()


class TestWorkerManager:
    def test_worker_manager_init(self, temp_db, job_manager):
        """Test WorkerManager initialization"""
        worker_manager = WorkerManager(temp_db, job_manager)

        assert worker_manager.db == temp_db
        assert worker_manager.job_manager == job_manager
        assert worker_manager.workers == {}

    def test_start_workers(self, temp_db, job_manager):
        """Test starting multiple workers"""
        worker_manager = WorkerManager(temp_db, job_manager)

        worker_ids = worker_manager.start_workers(2)
        assert len(worker_ids) == 2

        # Check workers are managed
        assert len(worker_manager.workers) == 2
        for worker_id in worker_ids:
            assert worker_id in worker_manager.workers
            assert worker_manager.workers[worker_id].is_alive()

        # Cleanup
        worker_manager.stop_all_workers()

    def test_stop_workers_specific(self, temp_db, job_manager):
        """Test stopping specific workers"""
        worker_manager = WorkerManager(temp_db, job_manager)

        worker_ids = worker_manager.start_workers(3)
        assert len(worker_manager.workers) == 3

        # Stop 2 workers
        stopped_count = worker_manager.stop_workers(worker_ids[:2])
        assert stopped_count == 2
        assert len(worker_manager.workers) == 1

        # Stop remaining worker
        worker_manager.stop_all_workers()
        assert len(worker_manager.workers) == 0

    def test_stop_all_workers(self, temp_db, job_manager):
        """Test stopping all workers"""
        worker_manager = WorkerManager(temp_db, job_manager)

        worker_manager.start_workers(2)
        assert len(worker_manager.workers) == 2

        stopped_count = worker_manager.stop_all_workers()
        assert stopped_count == 2
        assert len(worker_manager.workers) == 0

    def test_get_worker_status(self, temp_db, job_manager):
        """Test getting worker status"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # Start some workers
        worker_ids = worker_manager.start_workers(2)

        status = worker_manager.get_worker_status()
        assert len(status) == 2

        for worker_id in worker_ids:
            assert worker_id in status
            assert status[worker_id]["managed"] is True
            assert status[worker_id]["alive"] is True
            assert status[worker_id]["pid"] is not None

        worker_manager.stop_all_workers()

    def test_get_worker_status_unmanaged(self, temp_db, job_manager):
        """Test getting status of unmanaged workers"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # Create a worker directly in database (unmanaged)
        worker = Worker(
            id="unmanaged_worker",
            pid=99999,
            status=WorkerStatus.IDLE,
            started_at=datetime.utcnow(),
            last_heartbeat=datetime.utcnow()
        )
        temp_db.create_worker(worker)

        status = worker_manager.get_worker_status()
        assert "unmanaged_worker" in status
        assert status["unmanaged_worker"]["managed"] is False

    @patch('psutil.Process')
    def test_cleanup_dead_workers(self, mock_psutil, temp_db, job_manager):
        """Test cleanup of dead workers"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # Mock psutil to simulate dead process
        mock_process = MagicMock()
        mock_process.is_running.return_value = False
        mock_psutil.return_value = mock_process

        # Create a worker in database
        worker = Worker(
            id="dead_worker",
            pid=12345,
            status=WorkerStatus.BUSY,
            current_job_id="job123",
            started_at=datetime.utcnow(),
            last_heartbeat=datetime.utcnow() - timedelta(seconds=60)  # Old heartbeat
        )
        temp_db.create_worker(worker)

        # Create a job that the worker was working on
        job = job_manager.create_job("test job")
        job_manager.start_job(job.id, "dead_worker")

        cleaned_count = worker_manager.cleanup_dead_workers()
        assert cleaned_count == 1

        # Worker should be removed
        assert temp_db.get_worker("dead_worker") is None

        # Job should be failed
        updated_job = job_manager.get_job(job.id)
        assert updated_job.state == JobState.FAILED
        assert "Worker died" in updated_job.error

    def test_get_active_worker_count(self, temp_db, job_manager):
        """Test getting active worker count"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # No workers initially
        assert worker_manager.get_active_worker_count() == 0

        # Start workers
        worker_manager.start_workers(2)
        assert worker_manager.get_active_worker_count() == 2

        # Stop one worker
        workers = list(worker_manager.workers.keys())
        worker_manager.stop_workers([workers[0]])
        assert worker_manager.get_active_worker_count() == 1

        worker_manager.stop_all_workers()

    @patch('time.sleep')
    def test_retry_processor_loop(self, mock_sleep, temp_db, job_manager):
        """Test retry processor loop"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # Start retry processor
        worker_manager._start_retry_processor()
        assert worker_manager._retry_thread.is_alive()

        # Let it run briefly
        time.sleep(0.1)

        # Stop it
        worker_manager._stop_retry_processor()
        assert not worker_manager._retry_thread.is_alive()

    def test_start_workers_duplicate_id(self, temp_db, job_manager, caplog):
        """Test starting worker with duplicate ID"""
        worker_manager = WorkerManager(temp_db, job_manager)

        # Manually add a worker to the workers dict
        worker_process = WorkerProcess("test_worker", temp_db, job_manager)
        worker_manager.workers["test_worker"] = worker_process

        # Try to start workers - should skip the duplicate
        worker_ids = worker_manager.start_workers(1)
        assert len(worker_ids) == 0  # No new workers started
        assert "already exists" in caplog.text