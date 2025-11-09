import pytest
import time
from datetime import datetime, timedelta
from unittest.mock import patch, MagicMock

from queuectl.core.monitoring import (
    MonitoringManager, AlertRule, Alert, ObservabilityHook,
    create_monitoring_app, get_structured_logger, log_job_event, log_worker_event, log_system_event
)


class TestMonitoringManager:
    def test_init(self, temp_db, job_manager, worker_manager):
        """Test MonitoringManager initialization"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        assert monitoring.db == temp_db
        assert monitoring.job_manager == job_manager
        assert monitoring.worker_manager == worker_manager
        assert len(monitoring.alert_rules) == 3  # Default rules
        assert monitoring.start_time is not None

    def test_default_alert_rules(self, temp_db, job_manager, worker_manager):
        """Test default alert rules are set up"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        assert "high_failure_rate" in monitoring.alert_rules
        assert "no_active_workers" in monitoring.alert_rules
        assert "queue_backlog" in monitoring.alert_rules

        rule = monitoring.alert_rules["high_failure_rate"]
        assert rule.severity == "warning"
        assert rule.threshold == 0.1

    def test_start_stop_monitoring(self, temp_db, job_manager, worker_manager):
        """Test starting and stopping monitoring thread"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        # Start monitoring
        monitoring.start_monitoring()
        assert monitoring.monitoring_thread is not None
        assert monitoring.monitoring_thread.is_alive()

        # Stop monitoring
        monitoring.stop_monitoring()
        assert not monitoring.monitoring_thread.is_alive()

    def test_add_remove_alert_rule(self, temp_db, job_manager, worker_manager):
        """Test adding and removing alert rules"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        rule = AlertRule(
            name="test_rule",
            condition="total_jobs > 10",
            threshold=10,
            severity="info",
            description="Test rule"
        )

        # Add rule
        monitoring.add_alert_rule(rule)
        assert "test_rule" in monitoring.alert_rules

        # Remove rule
        monitoring.remove_alert_rule("test_rule")
        assert "test_rule" not in monitoring.alert_rules

    def test_get_alerts_empty(self, temp_db, job_manager, worker_manager):
        """Test getting alerts when none are active"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        alerts = monitoring.get_alerts()
        assert alerts["active"] == {}
        assert len(alerts["history"]) == 0

    def test_add_remove_observability_hook(self, temp_db, job_manager, worker_manager):
        """Test adding and removing observability hooks"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        def test_callback(data):
            pass

        hook = ObservabilityHook(
            name="test_hook",
            event_type="alert_triggered",
            callback=test_callback
        )

        # Add hook
        monitoring.add_observability_hook(hook)
        assert len(monitoring.hooks["alert_triggered"]) == 1

        # Remove hook
        monitoring.remove_observability_hook("test_hook", "alert_triggered")
        assert len(monitoring.hooks["alert_triggered"]) == 0

    def test_record_job_execution_time(self, temp_db, job_manager, worker_manager):
        """Test recording job execution time"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        monitoring.record_job_execution_time("job123", 5.5, 2)

        assert "job123" in monitoring.job_execution_times
        assert monitoring.job_execution_times["job123"] == 5.5

    def test_record_worker_performance(self, temp_db, job_manager, worker_manager):
        """Test recording worker performance"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        # Record first job
        monitoring.record_worker_performance("worker1", "job1", 2.5)
        perf = monitoring.worker_performance["worker1"]
        assert perf["total_jobs"] == 1
        assert perf["total_time"] == 2.5
        assert perf["avg_time"] == 2.5

        # Record second job
        monitoring.record_worker_performance("worker1", "job2", 3.5)
        perf = monitoring.worker_performance["worker1"]
        assert perf["total_jobs"] == 2
        assert perf["total_time"] == 6.0
        assert perf["avg_time"] == 3.0

    def test_get_performance_stats(self, temp_db, job_manager, worker_manager):
        """Test getting performance statistics"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        # Add some data
        monitoring.record_job_execution_time("job1", 1.5, 1)
        monitoring.record_worker_performance("worker1", "job1", 1.5)

        stats = monitoring.get_performance_stats()

        assert "job1" in stats["job_execution_times"]
        assert "worker1" in stats["worker_performance"]
        assert "system_uptime" in stats

    def test_trigger_resolve_alert(self, temp_db, job_manager, worker_manager):
        """Test triggering and resolving alerts"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        rule = AlertRule(
            name="test_alert",
            condition="total_jobs > 0",
            threshold=0,
            severity="warning",
            description="Test alert"
        )
        monitoring.add_alert_rule(rule)

        # Create a job to trigger alert
        job_manager.create_job("test job")

        # Manually trigger alert evaluation
        monitoring._evaluate_alerts()

        # Check alert was triggered
        assert "test_alert" in monitoring.active_alerts
        alert = monitoring.active_alerts["test_alert"]
        assert alert.severity == "warning"
        assert not alert.resolved

        # Manually resolve by removing the condition
        monitoring.remove_alert_rule("test_alert")
        monitoring._evaluate_alerts()

        # Alert should be resolved
        assert "test_alert" not in monitoring.active_alerts

    def test_alert_context_calculation(self, temp_db, job_manager, worker_manager, sample_worker):
        """Test alert context calculation"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        # Create some jobs
        job_manager.create_job("job1")
        job_manager.create_job("job2")
        failed_job = job_manager.create_job("job3")
        job_manager.start_job(failed_job.id, sample_worker.id)
        job_manager.fail_job(failed_job.id, "error")

        context = monitoring._get_alert_context()

        assert context["total_jobs"] == 3
        assert context["failed_jobs"] == 1
        assert context["pending_jobs"] == 2
        assert context["active_workers"] == 1  # sample_worker is idle but alive
        assert context["job_failure_rate"] == 1/3

    def test_monitoring_loop_error_handling(self, temp_db, job_manager, worker_manager):
        """Test monitoring loop handles errors gracefully"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)

        # Mock _collect_metrics to raise an exception
        with patch.object(monitoring, '_collect_metrics', side_effect=Exception("Test error")):
            # This should not raise an exception
            monitoring._monitoring_loop()


class TestMonitoringApp:
    def test_create_monitoring_app(self, temp_db, job_manager, worker_manager):
        """Test creating monitoring Flask app"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)
        app = create_monitoring_app(monitoring)

        assert app is not None

        # Test health endpoint
        with app.test_client() as client:
            response = client.get('/health')
            assert response.status_code == 200
            data = response.get_json()
            assert data['status'] == 'healthy'
            assert 'uptime_seconds' in data

    def test_metrics_endpoint(self, temp_db, job_manager, worker_manager):
        """Test metrics endpoint"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)
        app = create_monitoring_app(monitoring)

        with app.test_client() as client:
            response = client.get('/metrics')
            assert response.status_code == 200
            assert 'text/plain' in response.content_type
            # Should contain some prometheus metrics
            content = response.get_data(as_text=True)
            assert 'queuectl_' in content

    def test_status_endpoint(self, temp_db, job_manager, worker_manager):
        """Test status endpoint"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)
        app = create_monitoring_app(monitoring)

        with app.test_client() as client:
            response = client.get('/status')
            assert response.status_code == 200
            data = response.get_json()
            assert 'jobs' in data
            assert 'workers' in data
            assert 'alerts' in data
            assert 'performance' in data

    def test_alerts_endpoint(self, temp_db, job_manager, worker_manager):
        """Test alerts endpoint"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)
        app = create_monitoring_app(monitoring)

        with app.test_client() as client:
            response = client.get('/alerts')
            assert response.status_code == 200
            data = response.get_json()
            assert 'active' in data
            assert 'history' in data

    def test_dashboard_endpoint(self, temp_db, job_manager, worker_manager):
        """Test dashboard HTML endpoint"""
        monitoring = MonitoringManager(temp_db, job_manager, worker_manager)
        app = create_monitoring_app(monitoring)

        with app.test_client() as client:
            response = client.get('/')
            assert response.status_code == 200
            assert 'text/html' in response.content_type
            content = response.get_data(as_text=True)
            assert 'QueueCTL Dashboard' in content
            assert 'System Overview' in content


class TestLoggingFunctions:
    def test_get_structured_logger(self):
        """Test getting structured logger"""
        logger = get_structured_logger("test")
        assert logger is not None

    def test_log_job_event(self):
        """Test logging job events"""
        logger = get_structured_logger("test")
        # Should not raise exception
        log_job_event(logger, "job_created", "job123", priority=1)

    def test_log_worker_event(self):
        """Test logging worker events"""
        logger = get_structured_logger("test")
        # Should not raise exception
        log_worker_event(logger, "worker_started", "worker1", pid=12345)

    def test_log_system_event(self):
        """Test logging system events"""
        logger = get_structured_logger("test")
        # Should not raise exception
        log_system_event(logger, "system_started", version="1.0.0")