import pytest
import tempfile
import os
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

from queuectl.core.database import DatabaseManager, JobModel, WorkerModel, ConfigModel
from queuectl.core.models import Job, Worker, Config
from queuectl.core.enums import JobState, WorkerStatus


class TestDatabaseManager:
    def test_singleton_pattern(self):
        """Test that DatabaseManager follows singleton pattern"""
        db1 = DatabaseManager("test1.db")
        db2 = DatabaseManager("test2.db")

        # Should be the same instance
        assert db1 is db2
        assert db1.db_path == "test1.db"  # First initialization wins

    def test_init_db(self, temp_db):
        """Test database initialization"""
        # Should not raise any exceptions
        temp_db.init_db()

        # Check that tables were created
        with temp_db.session_scope() as session:
            # Should be able to query tables
            assert session.query(JobModel).count() == 0
            assert session.query(WorkerModel).count() == 0
            assert session.query(ConfigModel).count() == 0

    def test_session_scope_commit(self, temp_db):
        """Test session scope commits successfully"""
        with temp_db.session_scope() as session:
            config = ConfigModel(max_retries=5)
            session.add(config)

        # Should be committed
        with temp_db.session_scope() as session:
            configs = session.query(ConfigModel).all()
            assert len(configs) == 1
            assert configs[0].max_retries == 5

    def test_session_scope_rollback(self, temp_db):
        """Test session scope rolls back on exception"""
        with pytest.raises(ValueError):
            with temp_db.session_scope() as session:
                config = ConfigModel(max_retries=5)
                session.add(config)
                raise ValueError("Test error")

        # Should be rolled back
        with temp_db.session_scope() as session:
            configs = session.query(ConfigModel).all()
            assert len(configs) == 0

    def test_get_config_creates_default(self, temp_db):
        """Test get_config creates default config if none exists"""
        config = temp_db.get_config()

        assert isinstance(config, Config)
        assert config.max_retries == 3  # Default value
        assert config.backoff_base == 2
        assert config.worker_count == 1
        assert config.job_timeout == 300
        assert config.db_path == "queuectl.db"
        assert config.log_level == "INFO"

    def test_update_config(self, temp_db):
        """Test updating configuration"""
        config = Config(max_retries=10, backoff_base=3, worker_count=5)
        temp_db.update_config(config)

        retrieved = temp_db.get_config()
        assert retrieved.max_retries == 10
        assert retrieved.backoff_base == 3
        assert retrieved.worker_count == 5

    def test_create_job(self, temp_db):
        """Test creating a job"""
        job = Job(
            id="test_job_1",
            command="echo hello",
            state=JobState.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow(),
            priority=2,
            timeout=60
        )

        created = temp_db.create_job(job)
        assert created.id == "test_job_1"
        assert created.command == "echo hello"

    def test_get_job_exists(self, temp_db):
        """Test getting an existing job"""
        job = Job(id="test_job", command="test", created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job)

        retrieved = temp_db.get_job("test_job")
        assert retrieved is not None
        assert retrieved.id == "test_job"
        assert retrieved.command == "test"

    def test_get_job_not_exists(self, temp_db):
        """Test getting a non-existent job"""
        retrieved = temp_db.get_job("nonexistent")
        assert retrieved is None

    def test_update_job(self, temp_db):
        """Test updating a job"""
        job = Job(id="test_job", command="test", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job)

        job.state = JobState.PROCESSING
        job.attempts = 1
        temp_db.update_job(job)

        retrieved = temp_db.get_job("test_job")
        assert retrieved.state == JobState.PROCESSING
        assert retrieved.attempts == 1

    def test_delete_job(self, temp_db):
        """Test deleting a job"""
        job = Job(id="test_job", command="test", created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job)

        temp_db.delete_job("test_job")

        retrieved = temp_db.get_job("test_job")
        assert retrieved is None

    def test_list_jobs_all(self, temp_db):
        """Test listing all jobs"""
        job1 = Job(id="job1", command="cmd1", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job2 = Job(id="job2", command="cmd2", state=JobState.COMPLETED, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job1)
        temp_db.create_job(job2)

        jobs = temp_db.list_jobs()
        assert len(jobs) == 2
        job_ids = [j.id for j in jobs]
        assert "job1" in job_ids
        assert "job2" in job_ids

    def test_list_jobs_filtered(self, temp_db):
        """Test listing jobs filtered by state"""
        job1 = Job(id="job1", command="cmd1", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job2 = Job(id="job2", command="cmd2", state=JobState.COMPLETED, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job1)
        temp_db.create_job(job2)

        pending_jobs = temp_db.list_jobs(state=JobState.PENDING)
        assert len(pending_jobs) == 1
        assert pending_jobs[0].id == "job1"

    def test_list_jobs_limit(self, temp_db):
        """Test listing jobs with limit"""
        for i in range(5):
            job = Job(id=f"job{i}", command=f"cmd{i}", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
            temp_db.create_job(job)

        jobs = temp_db.list_jobs(limit=3)
        assert len(jobs) == 3

    def test_create_worker(self, temp_db):
        """Test creating a worker"""
        worker = Worker(
            id="test_worker",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=datetime.utcnow(),
            last_heartbeat=datetime.utcnow()
        )

        created = temp_db.create_worker(worker)
        assert created.id == "test_worker"
        assert created.pid == 12345
        assert created.status == WorkerStatus.IDLE

    def test_get_worker_exists(self, temp_db):
        """Test getting an existing worker"""
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_worker(worker)

        retrieved = temp_db.get_worker("test_worker")
        assert retrieved is not None
        assert retrieved.pid == 12345

    def test_get_worker_not_exists(self, temp_db):
        """Test getting a non-existent worker"""
        retrieved = temp_db.get_worker("nonexistent")
        assert retrieved is None

    def test_update_worker(self, temp_db):
        """Test updating a worker"""
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_worker(worker)

        worker.status = WorkerStatus.BUSY
        worker.current_job_id = "job123"
        temp_db.update_worker(worker)

        retrieved = temp_db.get_worker("test_worker")
        assert retrieved.status == WorkerStatus.BUSY
        assert retrieved.current_job_id == "job123"

    def test_delete_worker(self, temp_db):
        """Test deleting a worker"""
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_worker(worker)

        temp_db.delete_worker("test_worker")

        retrieved = temp_db.get_worker("test_worker")
        assert retrieved is None

    def test_list_workers(self, temp_db):
        """Test listing all workers"""
        worker1 = Worker(id="worker1", pid=111, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        worker2 = Worker(id="worker2", pid=222, status=WorkerStatus.BUSY, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_worker(worker1)
        temp_db.create_worker(worker2)

        workers = temp_db.list_workers()
        assert len(workers) == 2
        worker_ids = [w.id for w in workers]
        assert "worker1" in worker_ids
        assert "worker2" in worker_ids

    def test_get_pending_jobs(self, temp_db):
        """Test getting pending jobs ordered by priority"""
        # Create jobs with different priorities
        job1 = Job(id="job1", command="cmd1", state=JobState.PENDING, priority=1, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job2 = Job(id="job2", command="cmd2", state=JobState.PENDING, priority=3, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job3 = Job(id="job3", command="cmd3", state=JobState.PROCESSING, priority=2, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job1)
        temp_db.create_job(job2)
        temp_db.create_job(job3)

        pending_jobs = temp_db.get_pending_jobs(limit=10)
        assert len(pending_jobs) == 2
        # Should be ordered by priority desc
        assert pending_jobs[0].id == "job2"  # Higher priority
        assert pending_jobs[1].id == "job1"  # Lower priority

    def test_get_pending_jobs_scheduled_future(self, temp_db):
        """Test that scheduled jobs in the future are not returned"""
        future_time = datetime.utcnow() + timedelta(hours=1)

        job1 = Job(id="job1", command="cmd1", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job2 = Job(id="job2", command="cmd2", state=JobState.PENDING, run_at=future_time, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job1)
        temp_db.create_job(job2)

        pending_jobs = temp_db.get_pending_jobs()
        assert len(pending_jobs) == 1
        assert pending_jobs[0].id == "job1"

    def test_get_pending_jobs_scheduled_past(self, temp_db):
        """Test that scheduled jobs in the past are returned"""
        past_time = datetime.utcnow() - timedelta(hours=1)

        job1 = Job(id="job1", command="cmd1", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        job2 = Job(id="job2", command="cmd2", state=JobState.PENDING, run_at=past_time, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job1)
        temp_db.create_job(job2)

        pending_jobs = temp_db.get_pending_jobs()
        assert len(pending_jobs) == 2  # Both should be returned

    def test_assign_job_to_worker_success(self, temp_db):
        """Test successful job assignment to worker"""
        # Create job and worker
        job = Job(id="test_job", command="test", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_job(job)
        temp_db.create_worker(worker)

        success = temp_db.assign_job_to_worker("test_job", "test_worker")
        assert success is True

        # Check job state
        updated_job = temp_db.get_job("test_job")
        assert updated_job.state == JobState.PROCESSING
        assert updated_job.started_at is not None

        # Check worker state
        updated_worker = temp_db.get_worker("test_worker")
        assert updated_worker.status == WorkerStatus.BUSY
        assert updated_worker.current_job_id == "test_job"

    def test_assign_job_to_worker_job_not_pending(self, temp_db):
        """Test assignment fails when job is not pending"""
        # Create processing job and idle worker
        job = Job(id="test_job", command="test", state=JobState.PROCESSING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_job(job)
        temp_db.create_worker(worker)

        success = temp_db.assign_job_to_worker("test_job", "test_worker")
        assert success is False

    def test_assign_job_to_worker_worker_not_idle(self, temp_db):
        """Test assignment fails when worker is not idle"""
        # Create pending job and busy worker
        job = Job(id="test_job", command="test", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.BUSY, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_job(job)
        temp_db.create_worker(worker)

        success = temp_db.assign_job_to_worker("test_job", "test_worker")
        assert success is False

    def test_assign_job_to_worker_job_not_exists(self, temp_db):
        """Test assignment fails when job doesn't exist"""
        worker = Worker(id="test_worker", pid=12345, status=WorkerStatus.IDLE, started_at=datetime.utcnow(), last_heartbeat=datetime.utcnow())
        temp_db.create_worker(worker)

        success = temp_db.assign_job_to_worker("nonexistent_job", "test_worker")
        assert success is False

    def test_assign_job_to_worker_worker_not_exists(self, temp_db):
        """Test assignment fails when worker doesn't exist"""
        job = Job(id="test_job", command="test", state=JobState.PENDING, created_at=datetime.utcnow(), updated_at=datetime.utcnow())
        temp_db.create_job(job)

        success = temp_db.assign_job_to_worker("test_job", "nonexistent_worker")
        assert success is False