import pytest
from datetime import datetime, timedelta
from dataclasses import asdict

from queuectl.core.models import Job, Worker, Config
from queuectl.core.enums import JobState, WorkerStatus


class TestJobModel:
    def test_job_creation_minimal(self):
        """Test creating a job with minimal required fields"""
        job = Job(
            id="test_job_1",
            command="echo hello",
            state=JobState.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow()
        )

        assert job.id == "test_job_1"
        assert job.command == "echo hello"
        assert job.state == JobState.PENDING
        assert job.attempts == 0
        assert job.max_retries == 3
        assert job.priority == 1
        assert job.timeout == 300
        assert job.run_at is None
        assert job.output is None
        assert job.error is None

    def test_job_creation_full(self):
        """Test creating a job with all fields"""
        created_at = datetime.utcnow()
        run_at = created_at + timedelta(hours=1)

        job = Job(
            id="test_job_2",
            command="python script.py",
            state=JobState.PROCESSING,
            created_at=created_at,
            updated_at=created_at,
            attempts=2,
            max_retries=5,
            priority=3,
            timeout=600,
            run_at=run_at,
            scheduled_at=created_at,
            started_at=created_at + timedelta(minutes=5),
            completed_at=created_at + timedelta(minutes=10),
            output="Job completed successfully",
            error=None
        )

        assert job.id == "test_job_2"
        assert job.command == "python script.py"
        assert job.state == JobState.PROCESSING
        assert job.attempts == 2
        assert job.max_retries == 5
        assert job.priority == 3
        assert job.timeout == 600
        assert job.run_at == run_at
        assert job.scheduled_at == created_at
        assert job.started_at == created_at + timedelta(minutes=5)
        assert job.completed_at == created_at + timedelta(minutes=10)
        assert job.output == "Job completed successfully"
        assert job.error is None

    def test_job_equality(self):
        """Test job equality comparison"""
        created_at = datetime.utcnow()

        job1 = Job(
            id="test_job",
            command="echo test",
            state=JobState.PENDING,
            created_at=created_at,
            updated_at=created_at
        )

        job2 = Job(
            id="test_job",
            command="echo test",
            state=JobState.PENDING,
            created_at=created_at,
            updated_at=created_at
        )

        job3 = Job(
            id="different_job",
            command="echo test",
            state=JobState.PENDING,
            created_at=created_at,
            updated_at=created_at
        )

        assert job1 == job2
        assert job1 != job3

    def test_job_to_dict(self):
        """Test converting job to dictionary"""
        created_at = datetime.utcnow()
        job = Job(
            id="test_job",
            command="echo hello",
            state=JobState.PENDING,
            created_at=created_at,
            updated_at=created_at,
            priority=2
        )

        job_dict = asdict(job)

        assert job_dict["id"] == "test_job"
        assert job_dict["command"] == "echo hello"
        assert job_dict["state"] == JobState.PENDING
        assert job_dict["priority"] == 2
        assert isinstance(job_dict["created_at"], datetime)


class TestWorkerModel:
    def test_worker_creation_minimal(self):
        """Test creating a worker with minimal required fields"""
        started_at = datetime.utcnow()

        worker = Worker(
            id="test_worker_1",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=started_at,
            last_heartbeat=started_at
        )

        assert worker.id == "test_worker_1"
        assert worker.pid == 12345
        assert worker.status == WorkerStatus.IDLE
        assert worker.started_at == started_at
        assert worker.last_heartbeat == started_at
        assert worker.current_job_id is None

    def test_worker_creation_full(self):
        """Test creating a worker with all fields"""
        started_at = datetime.utcnow()
        heartbeat = started_at + timedelta(seconds=30)

        worker = Worker(
            id="test_worker_2",
            pid=67890,
            status=WorkerStatus.BUSY,
            started_at=started_at,
            last_heartbeat=heartbeat,
            current_job_id="job_123"
        )

        assert worker.id == "test_worker_2"
        assert worker.pid == 67890
        assert worker.status == WorkerStatus.BUSY
        assert worker.started_at == started_at
        assert worker.last_heartbeat == heartbeat
        assert worker.current_job_id == "job_123"

    def test_worker_equality(self):
        """Test worker equality comparison"""
        started_at = datetime.utcnow()

        worker1 = Worker(
            id="test_worker",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=started_at,
            last_heartbeat=started_at
        )

        worker2 = Worker(
            id="test_worker",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=started_at,
            last_heartbeat=started_at
        )

        worker3 = Worker(
            id="different_worker",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=started_at,
            last_heartbeat=started_at
        )

        assert worker1 == worker2
        assert worker1 != worker3

    def test_worker_to_dict(self):
        """Test converting worker to dictionary"""
        started_at = datetime.utcnow()

        worker = Worker(
            id="test_worker",
            pid=12345,
            status=WorkerStatus.BUSY,
            started_at=started_at,
            last_heartbeat=started_at,
            current_job_id="job_456"
        )

        worker_dict = asdict(worker)

        assert worker_dict["id"] == "test_worker"
        assert worker_dict["pid"] == 12345
        assert worker_dict["status"] == WorkerStatus.BUSY
        assert worker_dict["current_job_id"] == "job_456"
        assert isinstance(worker_dict["started_at"], datetime)


class TestConfigModel:
    def test_config_creation_default(self):
        """Test creating config with default values"""
        config = Config()

        assert config.max_retries == 3
        assert config.backoff_base == 2
        assert config.worker_count == 1
        assert config.job_timeout == 300
        assert config.db_path == "queuectl.db"
        assert config.log_level == "INFO"

    def test_config_creation_custom(self):
        """Test creating config with custom values"""
        config = Config(
            max_retries=5,
            backoff_base=3,
            worker_count=4,
            job_timeout=600,
            db_path="/custom/path/db.sqlite",
            log_level="DEBUG"
        )

        assert config.max_retries == 5
        assert config.backoff_base == 3
        assert config.worker_count == 4
        assert config.job_timeout == 600
        assert config.db_path == "/custom/path/db.sqlite"
        assert config.log_level == "DEBUG"

    def test_config_equality(self):
        """Test config equality comparison"""
        config1 = Config(max_retries=5, worker_count=2)
        config2 = Config(max_retries=5, worker_count=2)
        config3 = Config(max_retries=3, worker_count=2)

        assert config1 == config2
        assert config1 != config3

    def test_config_to_dict(self):
        """Test converting config to dictionary"""
        config = Config(max_retries=10, log_level="WARNING")

        config_dict = asdict(config)

        assert config_dict["max_retries"] == 10
        assert config_dict["log_level"] == "WARNING"
        assert config_dict["worker_count"] == 1  # default value


class TestModelValidation:
    def test_job_state_enum_values(self):
        """Test that job uses valid state enum values"""
        job = Job(
            id="test",
            command="test",
            state=JobState.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow()
        )

        # Should accept all valid states
        for state in JobState:
            job.state = state
            assert job.state == state

    def test_worker_status_enum_values(self):
        """Test that worker uses valid status enum values"""
        worker = Worker(
            id="test",
            pid=12345,
            status=WorkerStatus.IDLE,
            started_at=datetime.utcnow(),
            last_heartbeat=datetime.utcnow()
        )

        # Should accept all valid statuses
        for status in WorkerStatus:
            worker.status = status
            assert worker.status == status

    def test_job_priority_range(self):
        """Test job priority values (though not enforced in model)"""
        job = Job(
            id="test",
            command="test",
            state=JobState.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow(),
            priority=1
        )

        # Test various priority values
        for priority in [1, 2, 3, 4, 5, 10, 100]:
            job.priority = priority
            assert job.priority == priority

    def test_job_timeout_positive(self):
        """Test job timeout values (though not enforced in model)"""
        job = Job(
            id="test",
            command="test",
            state=JobState.PENDING,
            created_at=datetime.utcnow(),
            updated_at=datetime.utcnow(),
            timeout=300
        )

        # Test various timeout values
        for timeout in [1, 60, 300, 3600, 86400]:
            job.timeout = timeout
            assert job.timeout == timeout