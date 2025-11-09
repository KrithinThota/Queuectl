import pytest
from click.testing import CliRunner
from unittest.mock import patch, MagicMock

from queuectl.cli import cli, init_managers
from queuectl.core.models import Job, Worker
from queuectl.core.enums import JobState, WorkerStatus


class TestCLI:
    def setup_method(self):
        """Set up test environment"""
        self.runner = CliRunner()

    def teardown_method(self):
        """Clean up after each test"""
        # Reset global managers
        import queuectl.cli
        queuectl.cli.db_manager = None
        queuectl.cli.job_manager = None
        queuectl.cli.worker_manager = None
        queuectl.cli.config_manager = None
        queuectl.cli.monitoring_manager = None

    @patch('queuectl.cli.DatabaseManager')
    @patch('queuectl.cli.ConfigManager')
    @patch('queuectl.cli.MonitoringManager')
    @patch('queuectl.cli.JobManager')
    @patch('queuectl.cli.WorkerManager')
    @patch('queuectl.cli.configure_structured_logging')
    def test_cli_initialization(self, mock_configure_logging, mock_worker_manager,
                               mock_job_manager, mock_monitoring_manager,
                               mock_config_manager, mock_db_manager):
        """Test CLI initialization"""
        # Mock the managers
        mock_db_instance = MagicMock()
        mock_config_instance = MagicMock()
        mock_monitoring_instance = MagicMock()
        mock_job_instance = MagicMock()
        mock_worker_instance = MagicMock()

        mock_db_manager.return_value = mock_db_instance
        mock_config_manager.return_value = mock_config_instance
        mock_monitoring_manager.return_value = mock_monitoring_instance
        mock_job_manager.return_value = mock_job_instance
        mock_worker_manager.return_value = mock_worker_instance

        # Test enqueue command
        result = self.runner.invoke(cli, ['enqueue', 'echo hello'])

        # Should not fail during initialization
        assert result.exit_code != 2  # Not a usage error

    def test_enqueue_command(self, temp_db, job_manager, config_manager):
        """Test enqueue command"""
        with patch('queuectl.cli.init_managers') as mock_init:
            # Mock the managers to use our test fixtures
            mock_init.return_value = None

            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.config_manager', config_manager), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()):

                result = self.runner.invoke(cli, ['enqueue', 'echo hello'])

                assert result.exit_code == 0
                assert "Job enqueued successfully" in result.output
                assert "echo hello" in result.output

    def test_enqueue_command_with_options(self, temp_db, job_manager, config_manager):
        """Test enqueue command with various options"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.config_manager', config_manager), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()):

                result = self.runner.invoke(cli, [
                    'enqueue', 'python script.py',
                    '--priority', '3',
                    '--timeout', '120',
                    '--max-retries', '2'
                ])

                assert result.exit_code == 0
                assert "Job enqueued successfully" in result.output
                assert "python script.py" in result.output
                assert "Priority: 3" in result.output
                assert "Timeout: 120s" in result.output
                assert "Max Retries: 2" in result.output

    def test_status_command(self, temp_db, job_manager, worker_manager, monitoring_manager):
        """Test status command"""
        # Create some test data
        job_manager.create_job("test job")
        job_manager.create_job("another job")

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', worker_manager), \
                 patch('queuectl.cli.monitoring_manager', monitoring_manager), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['status'])

                assert result.exit_code == 0
                assert "System Status" in result.output
                assert "Job Statistics:" in result.output
                assert "Active Workers:" in result.output

    def test_list_command(self, temp_db, job_manager):
        """Test list command"""
        # Create test jobs
        job1 = job_manager.create_job("job 1")
        job2 = job_manager.create_job("job 2")

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['list'])

                assert result.exit_code == 0
                # The test database might have existing jobs, so just check that our jobs are present
                assert job1.id in result.output
                assert job2.id in result.output

    def test_list_command_with_state_filter(self, temp_db, job_manager, sample_worker):
        """Test list command with state filtering"""
        # Create jobs in different states
        pending_job = job_manager.create_job("pending job")
        completed_job = job_manager.create_job("completed job")
        job_manager.start_job(completed_job.id, sample_worker.id)
        job_manager.complete_job(completed_job.id)

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['list', '--state', 'completed'])

                assert result.exit_code == 0
                assert "Jobs (1 found):" in result.output
                assert completed_job.id in result.output
                assert pending_job.id not in result.output

    def test_logs_command(self, temp_db, job_manager, sample_worker):
        """Test logs command"""
        # Create and complete a job
        job = job_manager.create_job("test job")
        job_manager.start_job(job.id, sample_worker.id)
        job_manager.complete_job(job.id, "Job output here")

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['logs', job.id])

                assert result.exit_code == 0
                assert f"Job Logs: {job.id}" in result.output
                assert "test job" in result.output
                assert "Job output here" in result.output

    def test_logs_command_job_not_found(self, temp_db, job_manager):
        """Test logs command with non-existent job"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['logs', 'nonexistent_job'])

                assert result.exit_code == 1
                assert "Job nonexistent_job not found" in result.output

    def test_worker_start_command(self, temp_db, worker_manager, config_manager):
        """Test worker start command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', worker_manager), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', config_manager):

                result = self.runner.invoke(cli, ['worker', 'start', '--count', '2'])

                assert result.exit_code == 0
                assert "Started 2 worker(s):" in result.output

    def test_worker_stop_command(self, temp_db, worker_manager):
        """Test worker stop command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', worker_manager), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['worker', 'stop'])

                assert result.exit_code == 0
                assert "Stopped" in result.output

    def test_dlq_list_command(self, temp_db, job_manager, sample_worker):
        """Test DLQ list command"""
        # Create a dead job
        job = job_manager.create_job("dead job")
        job_manager.start_job(job.id, sample_worker.id)
        job_manager.fail_job(job.id, "Failed", should_retry=False)

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['dlq', 'list'])

                assert result.exit_code == 0
                assert "Dead Letter Queue (1 jobs):" in result.output
                assert job.id in result.output

    def test_dlq_retry_command(self, temp_db, job_manager, sample_worker):
        """Test DLQ retry command"""
        # Create a dead job
        job = job_manager.create_job("dead job")
        job_manager.start_job(job.id, sample_worker.id)
        job_manager.fail_job(job.id, "Failed", should_retry=False)

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['dlq', 'retry', job.id])

                assert result.exit_code == 0
                assert f"Job {job.id} has been retried" in result.output

    def test_config_set_command(self, temp_db, config_manager):
        """Test config set command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', config_manager):

                result = self.runner.invoke(cli, ['config', 'set', 'max-retries', '5'])

                assert result.exit_code == 0
                assert "Configuration updated: max-retries = 5" in result.output

    def test_config_get_command(self, temp_db, config_manager):
        """Test config get command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', config_manager):

                result = self.runner.invoke(cli, ['config', 'get', 'max-retries'])

                assert result.exit_code == 0
                assert "max-retries:" in result.output

    def test_config_get_all_command(self, temp_db, config_manager):
        """Test config get all command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', config_manager):

                result = self.runner.invoke(cli, ['config', 'get'])

                assert result.exit_code == 0
                assert "Configuration Settings:" in result.output
                assert "max-retries:" in result.output
                assert "worker-count:" in result.output

    def test_schedule_command(self, temp_db, job_manager, config_manager):
        """Test schedule command"""
        from datetime import datetime, timedelta

        future_time = (datetime.utcnow() + timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%S')

        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', job_manager), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', MagicMock()), \
                 patch('queuectl.cli.config_manager', config_manager):

                result = self.runner.invoke(cli, ['schedule', 'echo scheduled', future_time])

                assert result.exit_code == 0
                assert "Job scheduled successfully" in result.output
                assert "echo scheduled" in result.output

    def test_monitor_alerts_command(self, temp_db, monitoring_manager):
        """Test monitor alerts command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', monitoring_manager), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['monitor', 'alerts'])

                assert result.exit_code == 0
                assert "No active alerts" in result.output

    def test_monitor_performance_command(self, temp_db, monitoring_manager):
        """Test monitor performance command"""
        with patch('queuectl.cli.init_managers'):
            with patch('queuectl.cli.db_manager', temp_db), \
                 patch('queuectl.cli.job_manager', MagicMock()), \
                 patch('queuectl.cli.worker_manager', MagicMock()), \
                 patch('queuectl.cli.monitoring_manager', monitoring_manager), \
                 patch('queuectl.cli.config_manager', MagicMock()):

                result = self.runner.invoke(cli, ['monitor', 'performance'])

                assert result.exit_code == 0
                assert "Performance Statistics" in result.output
                assert "System Uptime:" in result.output