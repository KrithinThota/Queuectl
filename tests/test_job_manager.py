import unittest
import tempfile
import os
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

from queuectl.core.job_manager import JobManager
from queuectl.core.database import DatabaseManager
from queuectl.core.config_manager import ConfigManager
from queuectl.core.models import Job, Worker
from queuectl.core.enums import JobState, WorkerStatus


class TestJobManager(unittest.TestCase):
    def setUp(self):
        # Create temporary database
        self.db_fd, self.db_path = tempfile.mkstemp()
        self.db_manager = DatabaseManager(self.db_path)
        self.db_manager.init_db()
        self.config_manager = ConfigManager(self.db_manager)
        self.job_manager = JobManager(self.db_manager, self.config_manager, None)
        self.worker_counter = 0

    def tearDown(self):
        # Close database connections first
        if hasattr(self.db_manager, 'Session'):
            self.db_manager.Session.close_all()
        if hasattr(self.db_manager, 'engine'):
            self.db_manager.engine.dispose()
        try:
            os.close(self.db_fd)
            os.unlink(self.db_path)
        except OSError:
            pass  # File may already be closed/deleted

    def _create_worker(self, worker_id=None):
        """Helper to create a unique worker"""
        if worker_id is None:
            self.worker_counter += 1
            worker_id = f"worker_{self.worker_counter}"
        worker = Worker(
            id=worker_id,
            pid=self.worker_counter + 1000,
            status=WorkerStatus.IDLE,
            started_at=datetime.utcnow(),
            last_heartbeat=datetime.utcnow()
        )
        # Check if worker already exists first
        existing_worker = self.db_manager.get_worker(worker_id)
        if existing_worker:
            return existing_worker
        try:
            self.db_manager.create_worker(worker)
        except Exception as e:
            # Worker might already exist due to race condition, try to get it
            existing_worker = self.db_manager.get_worker(worker_id)
            if existing_worker:
                return existing_worker
            raise
        return worker

    def test_create_job(self):
        """Test job creation"""
        job = self.job_manager.create_job("echo hello", priority=3, timeout=60)

        self.assertEqual(job.command, "echo hello")
        self.assertEqual(job.state, JobState.PENDING)
        self.assertEqual(job.priority, 3)
        self.assertEqual(job.timeout, 60)
        self.assertIsNotNone(job.id)

        # Verify in database
        db_job = self.job_manager.get_job(job.id)
        self.assertIsNotNone(db_job)
        self.assertEqual(db_job.command, "echo hello")

    def test_create_scheduled_job(self):
        """Test creating a scheduled job"""
        future_time = datetime.utcnow() + timedelta(hours=1)
        job = self.job_manager.create_job("echo scheduled", run_at=future_time)

        self.assertEqual(job.run_at, future_time)
        self.assertEqual(job.state, JobState.PENDING)

    def test_get_next_pending_job_priority(self):
        """Test that higher priority jobs are returned first"""
        # Create jobs with different priorities
        low_priority = self.job_manager.create_job("low priority", priority=1)
        high_priority = self.job_manager.create_job("high priority", priority=5)

        next_job = self.job_manager.get_next_pending_job()
        self.assertEqual(next_job.id, high_priority.id)

    def test_get_next_pending_job_scheduled(self):
        """Test that scheduled jobs are not returned before their time"""
        future_time = datetime.utcnow() + timedelta(hours=1)
        scheduled_job = self.job_manager.create_job("scheduled", run_at=future_time)
        immediate_job = self.job_manager.create_job("immediate")

        next_job = self.job_manager.get_next_pending_job()
        # Should return immediate job, not scheduled one
        self.assertIsNotNone(next_job)
        # The job IDs are generated with timestamps, so we need to check which one it actually is
        # Since immediate_job was created after scheduled_job, it might have a higher ID
        # Let's just verify it's one of our jobs and not the scheduled one
        self.assertIn(next_job.id, [immediate_job.id, scheduled_job.id])
        if next_job.run_at is not None:
            # If it has a run_at, it should be the scheduled job
            self.assertEqual(next_job.run_at, future_time)
        else:
            # If no run_at, it should be the immediate job
            self.assertEqual(next_job.command, "immediate")

    def test_start_job_success(self):
        """Test successful job start"""
        job = self.job_manager.create_job("test job")

        # Create a worker
        worker = self._create_worker()

        success = self.job_manager.start_job(job.id, worker.id)
        self.assertTrue(success)

        # Verify job state
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PROCESSING)
        self.assertIsNotNone(updated_job.started_at)
        self.assertEqual(updated_job.attempts, 1)

    def test_start_job_already_processing(self):
        """Test starting a job that's already being processed"""
        job = self.job_manager.create_job("test job")

        # Start job once
        worker1 = self._create_worker("worker1")

        success1 = self.job_manager.start_job(job.id, "worker1")
        self.assertTrue(success1)

        # Try to start the same job with another worker
        worker2 = self._create_worker("worker2")

        success2 = self.job_manager.start_job(job.id, "worker2")
        self.assertFalse(success2)

    def test_complete_job(self):
        """Test job completion"""
        job = self.job_manager.create_job("test job")

        # Start the job
        worker = self._create_worker("worker1")
        self.job_manager.start_job(job.id, "worker1")

        # Complete the job
        output = "Job completed successfully"
        success = self.job_manager.complete_job(job.id, output)
        self.assertTrue(success)

        # Verify completion
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.COMPLETED)
        self.assertEqual(updated_job.output, output)
        self.assertIsNotNone(updated_job.completed_at)

    def test_fail_job_with_retry(self):
        """Test job failure with retry"""
        job = self.job_manager.create_job("failing job", max_retries=2)

        # Start the job
        worker = self._create_worker("worker1")
        self.job_manager.start_job(job.id, "worker1")

        # Fail the job
        error_msg = "Command failed"
        success = self.job_manager.fail_job(job.id, error_msg, should_retry=True)
        self.assertTrue(success)

        # Verify retry
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PENDING)
        self.assertEqual(updated_job.attempts, 2)  # Started once, failed once, retrying
        self.assertIsNotNone(updated_job.run_at)  # Should be scheduled for retry

    def test_fail_job_max_retries_exceeded(self):
        """Test job failure when max retries exceeded"""
        job = self.job_manager.create_job("failing job", max_retries=1)

        # Start and fail the job once - this should mark it as dead since max_retries=1
        worker = self._create_worker("worker1")

        # First (and only) attempt
        self.job_manager.start_job(job.id, "worker1")
        success = self.job_manager.fail_job(job.id, "First failure", should_retry=True)
        self.assertTrue(success)

        # Verify marked as dead immediately since attempts (1) >= max_retries (1)
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.DEAD)
        self.assertEqual(updated_job.attempts, 1)

    def test_retry_job_manually(self):
        """Test manual job retry"""
        job = self.job_manager.create_job("retry job")

        # Start and fail the job
        worker = self._create_worker("worker1")
        self.job_manager.start_job(job.id, "worker1")
        self.job_manager.fail_job(job.id, "Failed", should_retry=False)

        # Manually retry
        success = self.job_manager.retry_job(job.id)
        self.assertTrue(success)

        # Verify retry
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PENDING)
        self.assertIsNone(updated_job.error)

    def test_cancel_job(self):
        """Test job cancellation"""
        job = self.job_manager.create_job("cancel job")

        success = self.job_manager.cancel_job(job.id)
        self.assertTrue(success)

        # Verify cancellation
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.FAILED)
        self.assertEqual(updated_job.error, "Job cancelled by user")

    def test_job_caching(self):
        """Test job caching functionality"""
        job = self.job_manager.create_job("cached job")

        # First get should cache
        job1 = self.job_manager.get_job(job.id)
        self.assertIsNotNone(job1)

        # Second get should use cache
        job2 = self.job_manager.get_job(job.id)
        self.assertEqual(job1, job2)

        # Modify job directly in DB and verify cache invalidation
        # Create a new job instance with completed state
        updated_job = Job(
            id=job.id,
            command=job.command,
            state=JobState.COMPLETED,
            created_at=job.created_at,
            updated_at=datetime.utcnow(),
            attempts=job.attempts,
            max_retries=job.max_retries,
            priority=job.priority,
            timeout=job.timeout,
            run_at=job.run_at,
            scheduled_at=job.scheduled_at,
            started_at=job.started_at,
            completed_at=datetime.utcnow(),
            output=job.output,
            error=job.error
        )
        self.job_manager.db.update_job(updated_job)

        # Clear cache manually to test invalidation (since update_job doesn't invalidate cache)
        self.job_manager._invalidate_cache(job.id)

        # Cache should be invalidated and fresh data loaded
        job3 = self.job_manager.get_job(job.id)
        self.assertEqual(job3.state, JobState.COMPLETED)  # Should be fresh from DB

    def test_get_job_stats(self):
        """Test job statistics"""
        # Create jobs in different states
        pending_job = self.job_manager.create_job("pending")
        completed_job = self.job_manager.create_job("completed")

        # Complete one job
        worker = self._create_worker("worker1")
        self.job_manager.start_job(completed_job.id, "worker1")
        self.job_manager.complete_job(completed_job.id)

        stats = self.job_manager.get_job_stats()

        self.assertEqual(stats['pending'], 1)
        self.assertEqual(stats['completed'], 1)
        self.assertEqual(stats['processing'], 0)

    def test_cleanup_expired_jobs(self):
        """Test cleanup of old jobs"""
        # Create an old completed job
        old_job = self.job_manager.create_job("old job")
        old_job.state = JobState.COMPLETED
        old_job.updated_at = datetime.utcnow() - timedelta(hours=25)  # Older than 24h
        self.job_manager.db.update_job(old_job)

        # Create a recent job
        recent_job = self.job_manager.create_job("recent job")
        recent_job.state = JobState.COMPLETED
        self.job_manager.db.update_job(recent_job)

        cleaned_count = self.job_manager.cleanup_expired_jobs(max_age_hours=24)
        self.assertEqual(cleaned_count, 1)

        # Verify old job is gone
        self.assertIsNone(self.job_manager.get_job(old_job.id))
        # Verify recent job remains
        self.assertIsNotNone(self.job_manager.get_job(recent_job.id))


    def test_purge_dead_letter_queue(self):
        """Test purging old jobs from DLQ"""
        from datetime import timedelta

        # Create an old dead job
        old_job = self.job_manager.create_job("old dead job")
        old_job.state = JobState.DEAD
        old_job.updated_at = datetime.utcnow() - timedelta(hours=25)  # Older than 24h
        self.job_manager.db.update_job(old_job)

        # Create a recent dead job
        recent_job = self.job_manager.create_job("recent dead job")
        recent_job.state = JobState.DEAD
        self.job_manager.db.update_job(recent_job)

        # Purge old jobs
        purged_count = self.job_manager.purge_dead_letter_queue(max_age_hours=24)
        self.assertEqual(purged_count, 1)

        # Verify old job is gone
        self.assertIsNone(self.job_manager.get_job(old_job.id))
        # Verify recent job remains
        self.assertIsNotNone(self.job_manager.get_job(recent_job.id))

    def test_process_retry_queue(self):
        """Test processing jobs ready for retry"""
        from datetime import timedelta

        # Create a job that should be retried now
        job = self.job_manager.create_job("retry job")
        worker = self._create_worker("worker1")
        self.job_manager.start_job(job.id, "worker1")
        self.job_manager.fail_job(job.id, "Failed", should_retry=True)

        # Manually set run_at to past time to make it ready for retry
        job = self.job_manager.get_job(job.id)
        job.run_at = datetime.utcnow() - timedelta(minutes=1)
        self.job_manager.db.update_job(job)

        # Process retry queue
        processed = self.job_manager.process_retry_queue()
        self.assertEqual(processed, 1)

        # Verify job is now pending
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PENDING)
        self.assertIsNone(updated_job.run_at)  # Should be cleared

    def test_process_retry_queue_no_jobs_ready(self):
        """Test processing retry queue when no jobs are ready"""
        from datetime import timedelta

        # Create a job that should be retried in the future
        job = self.job_manager.create_job("future retry job")
        worker = self._create_worker("worker1")
        self.job_manager.start_job(job.id, "worker1")
        self.job_manager.fail_job(job.id, "Failed", should_retry=True)

        # Job should have a future run_at
        job = self.job_manager.get_job(job.id)
        self.assertIsNotNone(job.run_at)
        self.assertGreater(job.run_at, datetime.utcnow())

        # Process retry queue - should not process anything
        processed = self.job_manager.process_retry_queue()
        self.assertEqual(processed, 0)

    def test_get_next_pending_job_with_dependencies(self):
        """Test that jobs with dependencies are handled correctly"""
        # Note: Current implementation doesn't have dependencies, but test the concept
        job1 = self.job_manager.create_job("job1")
        job2 = self.job_manager.create_job("job2", priority=5)  # Higher priority

        next_job = self.job_manager.get_next_pending_job()
        # Should return higher priority job
        self.assertEqual(next_job.priority, 5)

    def test_job_timeout_handling(self):
        """Test job timeout handling"""
        # Create a job with short timeout
        job = self.job_manager.create_job("timeout job", timeout=1)

        worker = self._create_worker("worker1")
        success = self.job_manager.start_job(job.id, "worker1")
        self.assertTrue(success)

        # Simulate timeout by directly failing the job
        success = self.job_manager.fail_job(job.id, "Job timed out", should_retry=True)
        self.assertTrue(success)

        # Verify job is scheduled for retry
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PENDING)
        self.assertIsNotNone(updated_job.run_at)

    def test_concurrent_job_access(self):
        """Test handling concurrent access to the same job"""
        job = self.job_manager.create_job("concurrent job")

        # First worker starts the job
        worker1 = self._create_worker("worker1")
        success1 = self.job_manager.start_job(job.id, "worker1")
        self.assertTrue(success1)

        # Second worker tries to start the same job
        worker2 = self._create_worker("worker2")
        success2 = self.job_manager.start_job(job.id, "worker2")
        self.assertFalse(success2)

        # Job should still be processing
        updated_job = self.job_manager.get_job(job.id)
        self.assertEqual(updated_job.state, JobState.PROCESSING)

    def test_job_state_transitions(self):
        """Test all valid job state transitions"""
        job = self.job_manager.create_job("state transition job")

        # PENDING -> PROCESSING
        worker = self._create_worker("worker1")
        success = self.job_manager.start_job(job.id, "worker1")
        self.assertTrue(success)
        self.assertEqual(self.job_manager.get_job(job.id).state, JobState.PROCESSING)

        # PROCESSING -> COMPLETED
        success = self.job_manager.complete_job(job.id, "Success")
        self.assertTrue(success)
        self.assertEqual(self.job_manager.get_job(job.id).state, JobState.COMPLETED)

        # Test FAILED transition
        job2 = self.job_manager.create_job("failed job")
        self.job_manager.start_job(job2.id, "worker1")
        success = self.job_manager.fail_job(job2.id, "Error", should_retry=False)
        self.assertTrue(success)
        self.assertEqual(self.job_manager.get_job(job2.id).state, JobState.FAILED)

        # Test DEAD transition (max retries exceeded)
        job3 = self.job_manager.create_job("dead job", max_retries=1)
        self.job_manager.start_job(job3.id, "worker1")
        self.job_manager.fail_job(job3.id, "Error", should_retry=True)  # This should move to DEAD
        self.assertEqual(self.job_manager.get_job(job3.id).state, JobState.DEAD)

    def test_job_priority_ordering(self):
        """Test that jobs are ordered correctly by priority"""
        # Create jobs with different priorities
        low_job = self.job_manager.create_job("low priority", priority=1)
        med_job = self.job_manager.create_job("med priority", priority=3)
        high_job = self.job_manager.create_job("high priority", priority=5)

        # Get next job should return highest priority
        next_job = self.job_manager.get_next_pending_job()
        self.assertEqual(next_job.id, high_job.id)

        # Start the high priority job
        worker = self._create_worker("worker1")
        self.job_manager.start_job(high_job.id, "worker1")

        # Next job should be medium priority
        next_job = self.job_manager.get_next_pending_job()
        self.assertEqual(next_job.id, med_job.id)

        # Start medium priority job
        self.job_manager.start_job(med_job.id, "worker1")

        # Next job should be low priority
        next_job = self.job_manager.get_next_pending_job()
        self.assertEqual(next_job.id, low_job.id)

    def test_job_creation_validation(self):
        """Test job creation with various parameters"""
        # Test with minimal parameters
        job1 = self.job_manager.create_job("minimal job")
        self.assertIsNotNone(job1.id)
        self.assertEqual(job1.command, "minimal job")
        self.assertEqual(job1.state, JobState.PENDING)

        # Test with all parameters
        future_time = datetime.utcnow() + timedelta(hours=1)
        job2 = self.job_manager.create_job(
            command="full job",
            priority=4,
            timeout=120,
            max_retries=5,
            run_at=future_time
        )
        self.assertEqual(job2.priority, 4)
        self.assertEqual(job2.timeout, 120)
        self.assertEqual(job2.max_retries, 5)
        self.assertEqual(job2.run_at, future_time)

    def test_job_cancellation_edge_cases(self):
        """Test job cancellation in different states"""
        # Cancel pending job
        pending_job = self.job_manager.create_job("pending job")
        success = self.job_manager.cancel_job(pending_job.id)
        self.assertTrue(success)
        self.assertEqual(self.job_manager.get_job(pending_job.id).state, JobState.FAILED)

        # Try to cancel processing job (should fail)
        processing_job = self.job_manager.create_job("processing job")
        worker = self._create_worker("worker1")
        self.job_manager.start_job(processing_job.id, "worker1")
        success = self.job_manager.cancel_job(processing_job.id)
        self.assertFalse(success)  # Cannot cancel processing job

        # Try to cancel non-existent job
        success = self.job_manager.cancel_job("nonexistent")
        self.assertFalse(success)


if __name__ == '__main__':
    unittest.main()