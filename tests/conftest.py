import pytest
import tempfile
import os
from datetime import datetime
from unittest.mock import MagicMock

from queuectl.core.database import DatabaseManager
from queuectl.core.config_manager import ConfigManager
from queuectl.core.job_manager import JobManager
from queuectl.core.worker_manager import WorkerManager
from queuectl.core.monitoring import MonitoringManager
from queuectl.core.models import Job, Worker
from queuectl.core.enums import JobState, WorkerStatus


@pytest.fixture
def temp_db():
    """Create a temporary database for testing"""
    db_fd, db_path = tempfile.mkstemp()
    db_manager = DatabaseManager(db_path)
    db_manager.init_db()
    yield db_manager

    # Cleanup
    if hasattr(db_manager, 'Session'):
        db_manager.Session.close_all()
    if hasattr(db_manager, 'engine'):
        db_manager.engine.dispose()
    try:
        os.close(db_fd)
        os.unlink(db_path)
    except OSError:
        pass


@pytest.fixture
def config_manager(temp_db):
    """Create a config manager with temporary database"""
    return ConfigManager(temp_db)


@pytest.fixture
def job_manager(temp_db, config_manager):
    """Create a job manager with temporary database and config"""
    return JobManager(temp_db, config_manager, None)


@pytest.fixture
def worker_manager(temp_db, config_manager):
    """Create a worker manager with temporary database and config"""
    return WorkerManager(temp_db, config_manager)


@pytest.fixture
def monitoring_manager(temp_db, job_manager, worker_manager):
    """Create a monitoring manager with temporary database"""
    return MonitoringManager(temp_db, job_manager, worker_manager)


@pytest.fixture
def sample_job(job_manager):
    """Create a sample job for testing"""
    return job_manager.create_job("echo hello", priority=3, timeout=60)


@pytest.fixture
def sample_worker(temp_db):
    """Create a sample worker for testing"""
    worker = Worker(
        id="test_worker_1",
        pid=12345,
        status=WorkerStatus.IDLE,
        started_at=datetime.utcnow(),
        last_heartbeat=datetime.utcnow()
    )
    temp_db.create_worker(worker)
    return worker


@pytest.fixture
def processing_job(job_manager, sample_worker):
    """Create a job in processing state"""
    job = job_manager.create_job("processing job")
    job_manager.start_job(job.id, sample_worker.id)
    return job_manager.get_job(job.id)


@pytest.fixture
def completed_job(job_manager, sample_worker):
    """Create a completed job"""
    job = job_manager.create_job("completed job")
    job_manager.start_job(job.id, sample_worker.id)
    job_manager.complete_job(job.id, "Job completed successfully")
    return job_manager.get_job(job.id)


@pytest.fixture
def failed_job(job_manager, sample_worker):
    """Create a failed job"""
    job = job_manager.create_job("failed job")
    job_manager.start_job(job.id, sample_worker.id)
    job_manager.fail_job(job.id, "Job failed", should_retry=False)
    return job_manager.get_job(job.id)


@pytest.fixture
def mock_subprocess():
    """Mock subprocess for testing command execution"""
    with pytest.mock.patch('subprocess.Popen') as mock_popen:
        mock_process = MagicMock()
        mock_process.communicate.return_value = (b'output', b'')
        mock_process.returncode = 0
        mock_process.poll.return_value = 0
        mock_popen.return_value = mock_process
        yield mock_popen


@pytest.fixture
def mock_psutil():
    """Mock psutil for testing process management"""
    with pytest.mock.patch('psutil.Process') as mock_process:
        mock_proc = MagicMock()
        mock_proc.is_running.return_value = True
        mock_proc.memory_info.return_value = MagicMock(rss=1024 * 1024)
        mock_proc.cpu_percent.return_value = 5.0
        mock_process.return_value = mock_proc
        yield mock_process