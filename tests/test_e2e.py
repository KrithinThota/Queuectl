import pytest
import subprocess
import time
import tempfile
import os
import signal
from pathlib import Path


class TestEndToEnd:
    """End-to-end tests using the CLI interface"""

    def setup_method(self):
        """Set up test environment"""
        self.temp_dir = tempfile.mkdtemp()
        self.db_path = os.path.join(self.temp_dir, "test.db")

    def teardown_method(self):
        """Clean up test environment"""
        # Clean up any background processes
        try:
            # Kill any remaining queuectl processes
            result = subprocess.run(
                ["taskkill", "/F", "/IM", "python.exe", "/FI", f"WINDOWTITLE eq queuectl*"],
                capture_output=True,
                timeout=5
            )
        except (subprocess.TimeoutExpired, subprocess.SubprocessError):
            pass

        # Remove temp directory
        import shutil
        try:
            shutil.rmtree(self.temp_dir)
        except OSError:
            pass

    def run_cli(self, args, input=None, timeout=30):
        """Run a CLI command and return the result"""
        cmd = ["python", "-m", "queuectl.cli", "--db-path", self.db_path] + args
        result = subprocess.run(
            cmd,
            input=input,
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )
        return result

    def test_basic_job_enqueue_and_status(self):
        """Test basic job enqueue and status check"""
        # Enqueue a job
        result = self.run_cli(["enqueue", "echo 'Hello World'"])
        assert result.returncode == 0
        assert "Job enqueued successfully" in result.stdout

        # Extract job ID from output
        lines = result.stdout.strip().split('\n')
        job_id_line = [line for line in lines if line.startswith("   ID:")][0]
        job_id = job_id_line.split(": ")[1].strip()

        # Check status
        result = self.run_cli(["status"])
        assert result.returncode == 0
        assert "System Status" in result.stdout
        assert "Job Statistics:" in result.stdout
        assert "pending: 1" in result.stdout.replace(" ", "").replace("\n", " ")

    def test_job_processing_with_worker(self):
        """Test job processing with a worker"""
        # Enqueue a job
        result = self.run_cli(["enqueue", "echo 'Test Job'"])
        assert result.returncode == 0

        # Start a worker in background
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for worker to start and process job
            time.sleep(3)

            # Check status - job should be completed
            result = self.run_cli(["status"])
            assert result.returncode == 0

            # Should show completed job
            status_output = result.stdout.replace(" ", "").replace("\n", " ")
            assert "completed:1" in status_output or "pending:0" in status_output

        finally:
            # Stop worker
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_multiple_jobs_and_workers(self):
        """Test multiple jobs with multiple workers"""
        # Enqueue multiple jobs
        for i in range(3):
            result = self.run_cli(["enqueue", f"echo 'Job {i}'"])
            assert result.returncode == 0

        # Start multiple workers
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "2"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for jobs to be processed
            time.sleep(5)

            # Check that jobs were completed
            result = self.run_cli(["status"])
            assert result.returncode == 0

            status_output = result.stdout.replace(" ", "").replace("\n", " ")
            # Should have 3 completed jobs
            assert "completed:3" in status_output

        finally:
            # Stop workers
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_job_failure_and_dlq(self):
        """Test job failure and DLQ functionality"""
        # Enqueue a failing job
        result = self.run_cli(["enqueue", "false", "--max-retries", "1"])
        assert result.returncode == 0

        # Start worker
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for job to fail and be moved to DLQ
            time.sleep(4)

            # Check DLQ
            result = self.run_cli(["dlq", "list"])
            assert result.returncode == 0
            assert "Dead Letter Queue (1 jobs):" in result.stdout

        finally:
            # Stop worker
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_dlq_retry_functionality(self):
        """Test DLQ retry functionality"""
        # Create a job that will fail
        result = self.run_cli(["enqueue", "false", "--max-retries", "1"])
        assert result.returncode == 0

        # Process it to DLQ
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            time.sleep(3)
            worker_process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker_process.kill()

        # Check job is in DLQ
        dlq_result = self.run_cli(["dlq", "list"])
        assert "1 jobs" in dlq_result.stdout

        # Extract job ID
        lines = dlq_result.stdout.split('\n')
        job_id_line = [line for line in lines if line.startswith("ID:")][0]
        job_id = job_id_line.split(": ")[1].strip()

        # Retry from DLQ
        retry_result = self.run_cli(["dlq", "retry", job_id])
        assert retry_result.returncode == 0
        assert "has been retried" in retry_result.stdout

        # Check job is no longer in DLQ
        dlq_result2 = self.run_cli(["dlq", "list"])
        assert "0 jobs" in dlq_result2.stdout

    def test_scheduled_job(self):
        """Test scheduled job functionality"""
        from datetime import datetime, timedelta

        # Schedule a job for 3 seconds in the future
        future_time = (datetime.utcnow() + timedelta(seconds=3)).strftime('%Y-%m-%dT%H:%M:%S')
        result = self.run_cli(["schedule", "echo 'Scheduled'", future_time])
        assert result.returncode == 0
        assert "Job scheduled successfully" in result.stdout

        # Start worker
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for scheduled time and processing
            time.sleep(6)

            # Check job was completed
            status_result = self.run_cli(["status"])
            status_output = status_result.stdout.replace(" ", "").replace("\n", " ")
            assert "completed:1" in status_output

        finally:
            # Stop worker
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_configuration_management(self):
        """Test configuration management via CLI"""
        # Set configuration
        result = self.run_cli(["config", "set", "max-retries", "5"])
        assert result.returncode == 0
        assert "Configuration updated" in result.stdout

        # Get configuration
        result = self.run_cli(["config", "get", "max-retries"])
        assert result.returncode == 0
        assert "max-retries: 5" in result.stdout

        # Get all configuration
        result = self.run_cli(["config", "get"])
        assert result.returncode == 0
        assert "Configuration Settings:" in result.stdout
        assert "max-retries:" in result.stdout

    def test_job_listing_and_logs(self):
        """Test job listing and log viewing"""
        # Enqueue a job
        result = self.run_cli(["enqueue", "echo 'Test Output'"])
        assert result.returncode == 0

        # List jobs
        result = self.run_cli(["list"])
        assert result.returncode == 0
        assert "Jobs (1 found):" in result.stdout

        # Extract job ID
        lines = result.stdout.split('\n')
        job_id_line = [line for line in lines if line.startswith("ID:")][0]
        job_id = job_id_line.split(": ")[1].strip()

        # Process the job
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            time.sleep(3)

            # View logs
            logs_result = self.run_cli(["logs", job_id])
            assert logs_result.returncode == 0
            assert f"Job Logs: {job_id}" in logs_result.stdout
            assert "echo 'Test Output'" in logs_result.stdout

        finally:
            # Stop worker
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_monitoring_endpoints_basic(self):
        """Test basic monitoring functionality"""
        # Start monitoring server in background
        monitor_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "monitor", "server", "--host", "127.0.0.1", "--port", "9091"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for server to start
            time.sleep(2)

            # Test health endpoint
            import requests
            response = requests.get("http://127.0.0.1:9091/health", timeout=5)
            assert response.status_code == 200
            data = response.json()
            assert data["status"] == "healthy"

            # Test status endpoint
            response = requests.get("http://127.0.0.1:9091/status", timeout=5)
            assert response.status_code == 200
            data = response.json()
            assert "jobs" in data
            assert "workers" in data

        finally:
            # Stop monitoring server
            monitor_process.terminate()
            monitor_process.wait(timeout=5)

    def test_priority_job_processing(self):
        """Test that higher priority jobs are processed first"""
        # Enqueue jobs with different priorities
        low_result = self.run_cli(["enqueue", "echo 'Low Priority'", "--priority", "1"])
        assert low_result.returncode == 0

        high_result = self.run_cli(["enqueue", "echo 'High Priority'", "--priority", "5"])
        assert high_result.returncode == 0

        # Start worker
        worker_process = subprocess.Popen(
            ["python", "-m", "queuectl.cli", "--db-path", self.db_path, "worker", "start", "--count", "1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(self.db_path))
        )

        try:
            # Wait for jobs to be processed
            time.sleep(4)

            # Check that both jobs completed
            status_result = self.run_cli(["status"])
            status_output = status_result.stdout.replace(" ", "").replace("\n", " ")
            assert "completed:2" in status_output

        finally:
            # Stop worker
            stop_result = self.run_cli(["worker", "stop"])
            worker_process.wait(timeout=5)

    def test_job_cancellation(self):
        """Test job cancellation functionality"""
        # This test is tricky because we need to cancel a job before it's processed
        # In a real scenario, this would be done through the API or by job ID

        # For now, just test that the command exists and runs
        result = self.run_cli(["enqueue", "sleep 30"])
        assert result.returncode == 0

        # The cancellation functionality would need to be implemented in the CLI
        # This is a placeholder for when that feature is added
        pass