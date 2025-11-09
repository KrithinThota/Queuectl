import pytest
import time
import threading
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

from queuectl.core.job_manager import JobManager
from queuectl.core.worker_manager import WorkerManager
from queuectl.core.models import Job, Worker
from queuectl.core.enums import JobState, WorkerStatus


class TestJobProcessingIntegration:
    """Integration tests for full job processing lifecycle"""

    def test_complete_job_lifecycle(self, temp_db, job_manager, worker_manager):
        """Test complete job lifecycle from creation to completion"""
        # Create a job
        job = job_manager.create_job("echo 'Hello World'", priority=3, timeout=30)

        # Start a worker
        worker_ids = worker_manager.start_workers(1)
        assert len(worker_ids) == 1
        worker_id = worker_ids[0]

        # Wait for worker to be ready
        time.sleep(0.5)

        # Job should eventually be picked up and completed
        max_wait = 10
        start_time = time.time()

        while time.time() - start_time < max_wait:
            updated_job = job_manager.get_job(job.id)
            if updated_job.state == JobState.COMPLETED:
                break
            time.sleep(0.1)

        # Verify job completed successfully
        final_job = job_manager.get_job(job.id)
        assert final_job.state == JobState.COMPLETED
        assert final_job.output is not None
        assert "Hello World" in final_job.output
        assert final_job.started_at is not None
        assert final_job.completed_at is not None
        assert final_job.attempts == 1

        # Clean up
        worker_manager.stop_all_workers()

    def test_job_failure_and_retry(self, temp_db, job_manager, worker_manager):
        """Test job failure and automatic retry"""
        # Create a job that will fail
        job = job_manager.create_job("false", priority=2, max_retries=2)

        # Start a worker
        worker_ids = worker_manager.start_workers(1)
        worker_id = worker_ids[0]

        # Wait for job to be processed and fail
        max_wait = 15
        start_time = time.time()

        while time.time() - start_time < max_wait:
            updated_job = job_manager.get_job(job.id)
            if updated_job.state in [JobState.DEAD, JobState.FAILED]:
                break
            time.sleep(0.1)

        # Job should eventually be marked as dead after exhausting retries
        final_job = job_manager.get_job(job.id)
        assert final_job.state == JobState.DEAD
        assert final_job.attempts == 3  # Initial + 2 retries
        assert final_job.error is not None

        # Clean up
        worker_manager.stop_all_workers()

    def test_multiple_workers_processing_jobs(self, temp_db, job_manager, worker_manager):
        """Test multiple workers processing jobs concurrently"""
        # Create multiple jobs
        jobs = []
        for i in range(5):
            job = job_manager.create_job(f"echo 'Job {i}'", priority=2)
            jobs.append(job)

        # Start multiple workers
        worker_ids = worker_manager.start_workers(3)
        assert len(worker_ids) == 3

        # Wait for all jobs to complete
        max_wait = 20
        start_time = time.time()

        completed_jobs = 0
        while time.time() - start_time < max_wait and completed_jobs < len(jobs):
            completed_jobs = sum(1 for job in jobs
                               if job_manager.get_job(job.id).state == JobState.COMPLETED)
            time.sleep(0.2)

        # All jobs should be completed
        assert completed_jobs == len(jobs)

        for job in jobs:
            final_job = job_manager.get_job(job.id)
            assert final_job.state == JobState.COMPLETED
            assert final_job.output is not None

        # Clean up
        worker_manager.stop_all_workers()

    def test_worker_failure_recovery(self, temp_db, job_manager, worker_manager):
        """Test that jobs are recovered when worker fails"""
        # Create a job
        job = job_manager.create_job("sleep 30", timeout=60)  # Long running job

        # Start a worker
        worker_ids = worker_manager.start_workers(1)
        worker_id = worker_ids[0]

        # Wait for job to start processing
        max_wait = 5
        start_time = time.time()

        while time.time() - start_time < max_wait:
            updated_job = job_manager.get_job(job.id)
            if updated_job.state == JobState.PROCESSING:
                break
            time.sleep(0.1)

        # Verify job is being processed
        processing_job = job_manager.get_job(job.id)
        assert processing_job.state == JobState.PROCESSING

        # Simulate worker failure by cleaning up dead workers
        worker_manager.cleanup_dead_workers()

        # The job should be failed and marked for retry
        failed_job = job_manager.get_job(job.id)
        assert failed_job.state == JobState.PENDING  # Should be retried
        assert failed_job.attempts == 2  # Started once, failed once

        # Clean up
        worker_manager.stop_all_workers()

    def test_priority_queue_processing(self, temp_db, job_manager, worker_manager):
        """Test that higher priority jobs are processed first"""
        # Create jobs with different priorities
        low_job = job_manager.create_job("echo 'Low Priority'", priority=1)
        high_job = job_manager.create_job("echo 'High Priority'", priority=5)

        # Start one worker
        worker_ids = worker_manager.start_workers(1)

        # Wait for first job to complete
        max_wait = 10
        start_time = time.time()

        first_completed_job = None
        while time.time() - start_time < max_wait:
            high_job_status = job_manager.get_job(high_job.id)
            low_job_status = job_manager.get_job(low_job.id)

            if high_job_status.state == JobState.COMPLETED:
                first_completed_job = high_job
                break
            elif low_job_status.state == JobState.COMPLETED:
                first_completed_job = low_job
                break
            time.sleep(0.1)

        # High priority job should complete first
        assert first_completed_job is not None
        assert first_completed_job.id == high_job.id

        # Wait for second job to complete
        start_time = time.time()
        while time.time() - start_time < max_wait:
            low_job_status = job_manager.get_job(low_job.id)
            if low_job_status.state == JobState.COMPLETED:
                break
            time.sleep(0.1)

        # Both jobs should be completed
        final_high = job_manager.get_job(high_job.id)
        final_low = job_manager.get_job(low_job.id)
        assert final_high.state == JobState.COMPLETED
        assert final_low.state == JobState.COMPLETED

        # Clean up
        worker_manager.stop_all_workers()

    def test_scheduled_job_processing(self, temp_db, job_manager, worker_manager):
        """Test that scheduled jobs are processed at the right time"""
        # Create a job scheduled for 2 seconds in the future
        future_time = datetime.utcnow() + timedelta(seconds=2)
        job = job_manager.create_job("echo 'Scheduled'", run_at=future_time)

        # Start a worker
        worker_ids = worker_manager.start_workers(1)

        # Job should not be processed immediately
        time.sleep(1)
        early_check = job_manager.get_job(job.id)
        assert early_check.state == JobState.PENDING

        # Wait for scheduled time and processing
        time.sleep(3)

        # Job should now be completed
        final_job = job_manager.get_job(job.id)
        assert final_job.state == JobState.COMPLETED
        assert final_job.output is not None
        assert "Scheduled" in final_job.output

        # Clean up
        worker_manager.stop_all_workers()

    def test_job_timeout_handling_integration(self, temp_db, job_manager, worker_manager):
        """Test job timeout handling in integration"""
        # Create a job that will timeout
        job = job_manager.create_job("sleep 30", timeout=2, max_retries=1)

        # Start a worker
        worker_ids = worker_manager.start_workers(1)

        # Wait for job to timeout and be retried
        max_wait = 10
        start_time = time.time()

        while time.time() - start_time < max_wait:
            updated_job = job_manager.get_job(job.id)
            if updated_job.state == JobState.DEAD:  # Should be dead after timeout and retry
                break
            time.sleep(0.2)

        # Job should be dead after exhausting retries
        final_job = job_manager.get_job(job.id)
        assert final_job.state == JobState.DEAD
        assert final_job.attempts == 2  # Initial attempt + 1 retry
        assert "timed out" in (final_job.error or "").lower()

        # Clean up
        worker_manager.stop_all_workers()

    def test_worker_restart_after_failure(self, temp_db, job_manager, worker_manager):
        """Test that new workers can pick up jobs after old workers fail"""
        # Create several jobs
        jobs = []
        for i in range(3):
            job = job_manager.create_job(f"echo 'Job {i}'", priority=2)
            jobs.append(job)

        # Start workers
        worker_ids = worker_manager.start_workers(2)

        # Wait for some jobs to be processed
        time.sleep(2)

        # Stop all workers (simulating failure)
        worker_manager.stop_all_workers()

        # Start new workers
        new_worker_ids = worker_manager.start_workers(2)

        # Remaining jobs should be picked up by new workers
        max_wait = 10
        start_time = time.time()

        completed_count = 0
        while time.time() - start_time < max_wait and completed_count < len(jobs):
            completed_count = sum(1 for job in jobs
                                if job_manager.get_job(job.id).state == JobState.COMPLETED)
            time.sleep(0.2)

        # All jobs should eventually complete
        assert completed_count == len(jobs)

        # Clean up
        worker_manager.stop_all_workers()

    def test_concurrent_job_submission_and_processing(self, temp_db, job_manager, worker_manager):
        """Test submitting jobs while workers are processing"""
        # Start workers first
        worker_ids = worker_manager.start_workers(2)

        # Submit jobs in a separate thread while workers are running
        def submit_jobs():
            for i in range(5):
                job_manager.create_job(f"echo 'Concurrent {i}'")
                time.sleep(0.1)  # Small delay between submissions

        submit_thread = threading.Thread(target=submit_jobs)
        submit_thread.start()

        # Wait for submission to complete
        submit_thread.join()

        # Wait for all jobs to be processed
        max_wait = 15
        start_time = time.time()

        while time.time() - start_time < max_wait:
            stats = job_manager.get_job_stats()
            if stats.get('completed', 0) == 5:
                break
            time.sleep(0.2)

        # All jobs should be completed
        final_stats = job_manager.get_job_stats()
        assert final_stats.get('completed', 0) == 5
        assert final_stats.get('pending', 0) == 0

        # Clean up
        worker_manager.stop_all_workers()

    def test_dead_letter_queue_processing(self, temp_db, job_manager, worker_manager):
        """Test DLQ functionality in integration"""
        # Create jobs that will fail repeatedly
        jobs = []
        for i in range(2):
            job = job_manager.create_job("false", max_retries=1)  # Will fail immediately
            jobs.append(job)

        # Start workers
        worker_ids = worker_manager.start_workers(1)

        # Wait for jobs to be processed and moved to DLQ
        max_wait = 10
        start_time = time.time()

        while time.time() - start_time < max_wait:
            dlq_jobs = job_manager.db.list_jobs(state=JobState.DEAD)
            if len(dlq_jobs) == len(jobs):
                break
            time.sleep(0.2)

        # All jobs should be in DLQ
        dlq_jobs = job_manager.db.list_jobs(state=JobState.DEAD)
        assert len(dlq_jobs) == len(jobs)

        for dlq_job in dlq_jobs:
            assert dlq_job.state == JobState.DEAD
            assert dlq_job.attempts == 2  # Initial + 1 retry

        # Test purging DLQ
        purged = job_manager.purge_dead_letter_queue(max_age_hours=0)  # Purge all
        assert purged == len(jobs)

        # DLQ should be empty
        dlq_jobs = job_manager.db.list_jobs(state=JobState.DEAD)
        assert len(dlq_jobs) == 0

        # Clean up
        worker_manager.stop_all_workers()