import logging
import threading
from contextlib import contextmanager
from sqlalchemy import create_engine, Column, String, Integer, DateTime, Text, Enum as SQLEnum, Boolean
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, scoped_session
from sqlalchemy.pool import QueuePool
from datetime import datetime
from typing import Optional, List, Any, Dict
from functools import lru_cache
import time
from .enums import JobState, WorkerStatus
from .models import Job, Worker, Config
from .monitoring import get_structured_logger, log_system_event

logger = get_structured_logger(__name__)

Base = declarative_base()

class JobModel(Base):
    __tablename__ = 'jobs'

    id = Column(String, primary_key=True)
    command = Column(Text, nullable=False)
    state = Column(SQLEnum(JobState), nullable=False, default=JobState.PENDING)
    attempts = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    priority = Column(Integer, default=1)
    timeout = Column(Integer, default=300)
    run_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    scheduled_at = Column(DateTime, nullable=True)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)
    output = Column(Text, nullable=True)
    error = Column(Text, nullable=True)

class WorkerModel(Base):
    __tablename__ = 'workers'

    id = Column(String, primary_key=True)
    pid = Column(Integer, nullable=False)
    status = Column(SQLEnum(WorkerStatus), nullable=False, default=WorkerStatus.IDLE)
    current_job_id = Column(String, nullable=True)
    started_at = Column(DateTime, default=datetime.utcnow)
    last_heartbeat = Column(DateTime, default=datetime.utcnow)

class ConfigModel(Base):
    __tablename__ = 'config'

    id = Column(Integer, primary_key=True, default=1)
    max_retries = Column(Integer, default=3)
    backoff_base = Column(Integer, default=2)
    worker_count = Column(Integer, default=1)
    job_timeout = Column(Integer, default=300)
    db_path = Column(String, default="queuectl.db")
    log_level = Column(String, default="INFO")

class DatabaseManager:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls, db_path: str = "queuectl.db"):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self, db_path: str = "queuectl.db"):
        if self._initialized:
            return

        self.db_path = db_path
        # Use QueuePool for better concurrency and connection reuse
        self.engine = create_engine(
            f'sqlite:///{db_path}',
            connect_args={'check_same_thread': False},
            poolclass=QueuePool,
            pool_size=10,  # Allow up to 10 concurrent connections
            max_overflow=20,  # Allow additional connections when pool is full
            pool_timeout=30,  # Timeout for getting connection from pool
            pool_recycle=3600,  # Recycle connections after 1 hour
            echo=False
        )
        self.session_factory = sessionmaker(bind=self.engine)
        self.Session = scoped_session(self.session_factory)

        # Query result caching
        self._query_cache: Dict[str, Dict] = {}
        self._cache_lock = threading.RLock()
        self._cache_ttl = 60  # Cache TTL in seconds

        self._initialized = True
        log_system_event(logger, "database_manager_initialized", db_path=db_path)

    def init_db(self):
        """Initialize database tables"""
        try:
            Base.metadata.create_all(self.engine)
            log_system_event(logger, "database_initialized", db_path=self.db_path)
        except Exception as e:
            log_system_event(logger, "database_init_failed", error=str(e), db_path=self.db_path)
            raise

    @contextmanager
    def session_scope(self):
        """Provide a transactional scope around a series of operations with performance monitoring."""
        start_time = time.time()
        session = self.Session()
        try:
            yield session
            session.commit()
            # Record successful transaction time
            duration = time.time() - start_time
            if hasattr(self, '_monitoring') and self._monitoring:
                self._monitoring.record_db_query('transaction_commit', duration)
        except Exception as e:
            session.rollback()
            duration = time.time() - start_time
            if hasattr(self, '_monitoring') and self._monitoring:
                self._monitoring.record_db_query('transaction_rollback', duration)
            log_system_event(logger, "database_transaction_failed", error=str(e))
            raise
        finally:
            session.close()

    def _get_cache_key(self, method_name: str, *args, **kwargs) -> str:
        """Generate a cache key for query results"""
        key_parts = [method_name]
        key_parts.extend(str(arg) for arg in args)
        key_parts.extend(f"{k}:{v}" for k, v in sorted(kwargs.items()))
        return "|".join(key_parts)

    def _get_cached_result(self, cache_key: str):
        """Get result from cache if valid"""
        with self._cache_lock:
            if cache_key in self._query_cache:
                cached_data = self._query_cache[cache_key]
                if time.time() - cached_data['timestamp'] < self._cache_ttl:
                    # Record cache hit for monitoring
                    if hasattr(self, '_monitoring') and self._monitoring:
                        self._monitoring.record_cache_hit()
                    return cached_data['result']
                else:
                    del self._query_cache[cache_key]
        # Record cache miss for monitoring
        if hasattr(self, '_monitoring') and self._monitoring:
            self._monitoring.record_cache_miss()
        return None

    def _set_cached_result(self, cache_key: str, result):
        """Cache a query result"""
        with self._cache_lock:
            self._query_cache[cache_key] = {
                'result': result,
                'timestamp': time.time()
            }

    def _invalidate_cache_pattern(self, pattern: str):
        """Invalidate cache entries matching a pattern"""
        with self._cache_lock:
            keys_to_remove = [k for k in self._query_cache.keys() if pattern in k]
            for key in keys_to_remove:
                del self._query_cache[key]

    @lru_cache(maxsize=1)
    def get_config(self) -> Config:
        """Get configuration from database (cached)"""
        with self.session_scope() as session:
            config_model = session.query(ConfigModel).first()
            if not config_model:
                config_model = ConfigModel()
                session.add(config_model)
                session.commit()
            return Config(
                max_retries=config_model.max_retries,
                backoff_base=config_model.backoff_base,
                worker_count=config_model.worker_count,
                job_timeout=config_model.job_timeout,
                db_path=config_model.db_path,
                log_level=config_model.log_level
            )

    def update_config(self, config: Config):
        """Update configuration in database"""
        with self.session_scope() as session:
            config_model = session.query(ConfigModel).first()
            if not config_model:
                config_model = ConfigModel()
                session.add(config_model)

            config_model.max_retries = config.max_retries
            config_model.backoff_base = config.backoff_base
            config_model.worker_count = config.worker_count
            config_model.job_timeout = config.job_timeout
            config_model.db_path = config.db_path
            config_model.log_level = config.log_level

        # Invalidate config cache
        self.get_config.cache_clear()

    # Job CRUD operations
    def create_job(self, job: Job) -> Job:
        """Create a new job"""
        with self.session_scope() as session:
            job_model = JobModel(
                id=job.id,
                command=job.command,
                state=job.state,
                attempts=job.attempts,
                max_retries=job.max_retries,
                priority=job.priority,
                timeout=job.timeout,
                run_at=job.run_at,
                created_at=job.created_at,
                updated_at=job.updated_at,
                scheduled_at=job.scheduled_at,
                started_at=job.started_at,
                completed_at=job.completed_at,
                output=job.output,
                error=job.error
            )
            session.add(job_model)
            logger.info(f"Created job {job.id}")
            return job

    def get_job(self, job_id: str) -> Optional[Job]:
        """Get a job by ID with caching"""
        cache_key = self._get_cache_key('get_job', job_id)
        cached_result = self._get_cached_result(cache_key)
        if cached_result is not None:
            return cached_result

        with self.session_scope() as session:
            job_model = session.query(JobModel).filter(JobModel.id == job_id).first()
            if job_model:
                job = Job(
                    id=job_model.id,
                    command=job_model.command,
                    state=job_model.state,
                    attempts=job_model.attempts,
                    max_retries=job_model.max_retries,
                    priority=job_model.priority,
                    timeout=job_model.timeout,
                    run_at=job_model.run_at,
                    created_at=job_model.created_at,
                    updated_at=job_model.updated_at,
                    scheduled_at=job_model.scheduled_at,
                    started_at=job_model.started_at,
                    completed_at=job_model.completed_at,
                    output=job_model.output,
                    error=job_model.error
                )
                self._set_cached_result(cache_key, job)
                return job
            return None

    def update_job(self, job: Job):
        """Update an existing job"""
        with self.session_scope() as session:
            job_model = session.query(JobModel).filter(JobModel.id == job.id).first()
            if job_model:
                job_model.state = job.state
                job_model.attempts = job.attempts
                job_model.updated_at = job.updated_at
                job_model.scheduled_at = job.scheduled_at
                job_model.started_at = job.started_at
                job_model.completed_at = job.completed_at
                job_model.output = job.output
                job_model.error = job.error
                logger.info(f"Updated job {job.id}")

        # Invalidate job cache
        self._invalidate_cache_pattern(f"get_job|{job.id}")

    def delete_job(self, job_id: str):
        """Delete a job"""
        with self.session_scope() as session:
            job_model = session.query(JobModel).filter(JobModel.id == job_id).first()
            if job_model:
                session.delete(job_model)
                logger.info(f"Deleted job {job_id}")

        # Invalidate job cache
        self._invalidate_cache_pattern(f"get_job|{job_id}")

    def list_jobs(self, state: Optional[JobState] = None, limit: int = 100) -> List[Job]:
        """List jobs, optionally filtered by state"""
        with self.session_scope() as session:
            query = session.query(JobModel)
            if state:
                query = query.filter(JobModel.state == state)
            query = query.order_by(JobModel.priority.desc(), JobModel.created_at).limit(limit)
            job_models = query.all()

            return [
                Job(
                    id=jm.id,
                    command=jm.command,
                    state=jm.state,
                    attempts=jm.attempts,
                    max_retries=jm.max_retries,
                    priority=jm.priority,
                    timeout=jm.timeout,
                    run_at=jm.run_at,
                    created_at=jm.created_at,
                    updated_at=jm.updated_at,
                    scheduled_at=jm.scheduled_at,
                    started_at=jm.started_at,
                    completed_at=jm.completed_at,
                    output=jm.output,
                    error=jm.error
                )
                for jm in job_models
            ]

    # Worker CRUD operations
    def create_worker(self, worker: Worker) -> Worker:
        """Create a new worker"""
        with self.session_scope() as session:
            worker_model = WorkerModel(
                id=worker.id,
                pid=worker.pid,
                status=worker.status,
                current_job_id=worker.current_job_id,
                started_at=worker.started_at,
                last_heartbeat=worker.last_heartbeat
            )
            session.add(worker_model)
            logger.info(f"Created worker {worker.id}")
            return worker

    def get_worker(self, worker_id: str) -> Optional[Worker]:
        """Get a worker by ID"""
        with self.session_scope() as session:
            worker_model = session.query(WorkerModel).filter(WorkerModel.id == worker_id).first()
            if worker_model:
                return Worker(
                    id=worker_model.id,
                    pid=worker_model.pid,
                    status=worker_model.status,
                    current_job_id=worker_model.current_job_id,
                    started_at=worker_model.started_at,
                    last_heartbeat=worker_model.last_heartbeat
                )
            return None

    def update_worker(self, worker: Worker):
        """Update an existing worker"""
        with self.session_scope() as session:
            worker_model = session.query(WorkerModel).filter(WorkerModel.id == worker.id).first()
            if worker_model:
                worker_model.status = worker.status
                worker_model.current_job_id = worker.current_job_id
                worker_model.last_heartbeat = worker.last_heartbeat
                logger.info(f"Updated worker {worker.id}")

    def delete_worker(self, worker_id: str):
        """Delete a worker"""
        with self.session_scope() as session:
            worker_model = session.query(WorkerModel).filter(WorkerModel.id == worker_id).first()
            if worker_model:
                session.delete(worker_model)
                logger.info(f"Deleted worker {worker_id}")

    def list_workers(self) -> List[Worker]:
        """List all workers"""
        with self.session_scope() as session:
            worker_models = session.query(WorkerModel).all()
            return [
                Worker(
                    id=wm.id,
                    pid=wm.pid,
                    status=wm.status,
                    current_job_id=wm.current_job_id,
                    started_at=wm.started_at,
                    last_heartbeat=wm.last_heartbeat
                )
                for wm in worker_models
            ]

    def get_pending_jobs(self, limit: int = 10) -> List[Job]:
        """Get pending jobs ordered by priority with optimized query"""
        cache_key = self._get_cache_key('get_pending_jobs', limit)
        cached_result = self._get_cached_result(cache_key)
        if cached_result is not None:
            return cached_result

        with self.session_scope() as session:
            # Use more efficient query with explicit column selection
            job_models = session.query(
                JobModel.id, JobModel.command, JobModel.state, JobModel.attempts,
                JobModel.max_retries, JobModel.priority, JobModel.timeout,
                JobModel.run_at, JobModel.created_at, JobModel.updated_at,
                JobModel.scheduled_at, JobModel.started_at, JobModel.completed_at,
                JobModel.output, JobModel.error
            )\
            .filter(JobModel.state == JobState.PENDING)\
            .filter((JobModel.run_at.is_(None)) | (JobModel.run_at <= datetime.utcnow()))\
            .order_by(JobModel.priority.desc(), JobModel.created_at)\
            .limit(limit)\
            .all()

            jobs = [
                Job(
                    id=jm.id,
                    command=jm.command,
                    state=jm.state,
                    attempts=jm.attempts,
                    max_retries=jm.max_retries,
                    priority=jm.priority,
                    timeout=jm.timeout,
                    run_at=jm.run_at,
                    created_at=jm.created_at,
                    updated_at=jm.updated_at,
                    scheduled_at=jm.scheduled_at,
                    started_at=jm.started_at,
                    completed_at=jm.completed_at,
                    output=jm.output,
                    error=jm.error
                )
                for jm in job_models
            ]

            # Cache for shorter time since pending jobs change frequently
            self._query_cache[cache_key] = {
                'result': jobs,
                'timestamp': time.time()
            }

            return jobs

    def assign_job_to_worker(self, job_id: str, worker_id: str) -> bool:
        """Atomically assign a job to a worker with optimized locking"""
        with self.session_scope() as session:
            # Use SELECT FOR UPDATE with NOWAIT for better performance
            try:
                job_model = session.query(JobModel)\
                    .filter(JobModel.id == job_id)\
                    .filter(JobModel.state == JobState.PENDING)\
                    .with_for_update(nowait=True)\
                    .first()

                if not job_model:
                    return False

                worker_model = session.query(WorkerModel)\
                    .filter(WorkerModel.id == worker_id)\
                    .filter(WorkerModel.status == WorkerStatus.IDLE)\
                    .with_for_update(nowait=True)\
                    .first()

                if not worker_model:
                    return False

                # Update both in the same transaction
                now = datetime.utcnow()
                job_model.state = JobState.PROCESSING
                job_model.started_at = now
                job_model.updated_at = now

                worker_model.status = WorkerStatus.BUSY
                worker_model.current_job_id = job_id

                logger.info(f"Assigned job {job_id} to worker {worker_id}")

                # Invalidate relevant caches
                self._invalidate_cache_pattern(f"get_job|{job_id}")
                self._invalidate_cache_pattern("get_pending_jobs")

                return True

            except Exception as e:
                # Handle lock contention gracefully
                logger.debug(f"Lock contention assigning job {job_id} to worker {worker_id}: {e}")
                return False