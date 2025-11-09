"""
Monitoring and observability module for QueueCTL.
Provides structured logging, metrics collection, and monitoring endpoints.
"""

import logging
import time
import threading
import psutil
import os
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, field
from collections import defaultdict, deque

import structlog
from prometheus_client import Counter, Gauge, Histogram, CollectorRegistry, generate_latest
from flask import Flask, Response, jsonify

from .enums import JobState, WorkerStatus


# Configure structured logging
def configure_structured_logging(log_level: str = "INFO"):
    """Configure structlog for structured logging"""
    shared_processors = [
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
    ]

    if log_level.upper() == "DEBUG":
        shared_processors.append(structlog.processors.JSONRenderer())
    else:
        shared_processors.append(structlog.processors.KeyValueRenderer())

    structlog.configure(
        processors=shared_processors,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    # Set standard logging level
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(message)s"
    )


# Metrics registry
registry = CollectorRegistry()

# Job metrics
job_created_total = Counter(
    'queuectl_jobs_created_total',
    'Total number of jobs created',
    ['priority'],
    registry=registry
)

job_completed_total = Counter(
    'queuectl_jobs_completed_total',
    'Total number of jobs completed successfully',
    ['priority'],
    registry=registry
)

job_failed_total = Counter(
    'queuectl_jobs_failed_total',
    'Total number of jobs failed',
    ['priority', 'reason'],
    registry=registry
)

job_retry_total = Counter(
    'queuectl_jobs_retry_total',
    'Total number of job retries',
    ['priority'],
    registry=registry
)

job_duration_seconds = Histogram(
    'queuectl_job_duration_seconds',
    'Time spent processing jobs',
    ['priority'],
    buckets=(1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600),
    registry=registry
)

job_queue_size = Gauge(
    'queuectl_job_queue_size',
    'Current number of jobs in queue',
    ['state'],
    registry=registry
)

# Worker metrics
worker_active_total = Gauge(
    'queuectl_workers_active',
    'Number of active workers',
    registry=registry
)

worker_job_processing_time = Histogram(
    'queuectl_worker_job_processing_seconds',
    'Time workers spend processing individual jobs',
    ['worker_id'],
    buckets=(0.1, 0.5, 1, 5, 10, 30, 60, 120, 300),
    registry=registry
)

# System metrics
system_uptime_seconds = Gauge(
    'queuectl_system_uptime_seconds',
    'System uptime in seconds',
    registry=registry
)

system_memory_usage_bytes = Gauge(
    'queuectl_system_memory_usage_bytes',
    'Current memory usage in bytes',
    registry=registry
)

# Performance metrics
db_query_duration_seconds = Histogram(
    'queuectl_db_query_duration_seconds',
    'Database query execution time',
    ['operation'],
    buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0),
    registry=registry
)

cache_hit_ratio = Gauge(
    'queuectl_cache_hit_ratio',
    'Cache hit ratio (0.0 to 1.0)',
    registry=registry
)

worker_cpu_usage_percent = Gauge(
    'queuectl_worker_cpu_usage_percent',
    'Worker CPU usage percentage',
    ['worker_id'],
    registry=registry
)


@dataclass
class AlertRule:
    """Alert rule configuration"""
    name: str
    condition: str  # Python expression to evaluate
    threshold: float
    severity: str  # 'info', 'warning', 'error', 'critical'
    description: str
    enabled: bool = True


@dataclass
class Alert:
    """Alert instance"""
    rule_name: str
    severity: str
    message: str
    timestamp: datetime
    resolved: bool = False
    resolved_at: Optional[datetime] = None


@dataclass
class ObservabilityHook:
    """Hook for external observability systems"""
    name: str
    event_type: str
    callback: callable
    enabled: bool = True


class MonitoringManager:
    """
    Central monitoring and observability manager.
    Handles metrics collection, alerting, and external integrations.
    """

    def __init__(self, db_manager, job_manager, worker_manager):
        self.db = db_manager
        self.job_manager = job_manager
        self.worker_manager = worker_manager

        self.logger = structlog.get_logger(__name__)

        # Alerting
        self.alert_rules: Dict[str, AlertRule] = {}
        self.active_alerts: Dict[str, Alert] = {}
        self.alert_history: deque = deque(maxlen=1000)

        # Observability hooks
        self.hooks: Dict[str, List[ObservabilityHook]] = defaultdict(list)

        # Performance tracking
        self.job_execution_times: Dict[str, float] = {}
        self.worker_performance: Dict[str, Dict[str, Any]] = {}

        # Performance profiling
        self.db_query_count = 0
        self.cache_hits = 0
        self.cache_misses = 0
        self._perf_lock = threading.RLock()

        # System resource monitoring
        self.process = psutil.Process(os.getpid())

        # Monitoring thread
        self.monitoring_thread: Optional[threading.Thread] = None
        self.stop_event = threading.Event()
        self.start_time = datetime.utcnow()

        # Initialize default alert rules
        self._setup_default_alert_rules()

        self.logger.info("Monitoring manager initialized")

    def _setup_default_alert_rules(self):
        """Set up default alerting rules"""
        self.add_alert_rule(AlertRule(
            name="high_failure_rate",
            condition="job_failure_rate > 0.1",
            threshold=0.1,
            severity="warning",
            description="Job failure rate exceeds 10%"
        ))

        self.add_alert_rule(AlertRule(
            name="no_active_workers",
            condition="active_workers == 0",
            threshold=0,
            severity="error",
            description="No active workers available"
        ))

        self.add_alert_rule(AlertRule(
            name="queue_backlog",
            condition="pending_jobs > 100",
            threshold=100,
            severity="warning",
            description="Job queue backlog exceeds 100 jobs"
        ))

    def start_monitoring(self):
        """Start the monitoring thread"""
        if self.monitoring_thread and self.monitoring_thread.is_alive():
            return

        self.stop_event.clear()
        self.monitoring_thread = threading.Thread(
            target=self._monitoring_loop,
            daemon=True
        )
        self.monitoring_thread.start()
        self.logger.info("Monitoring thread started")

    def stop_monitoring(self):
        """Stop the monitoring thread"""
        if self.monitoring_thread and self.monitoring_thread.is_alive():
            self.stop_event.set()
            self.monitoring_thread.join(timeout=5)
            self.logger.info("Monitoring thread stopped")

    def _monitoring_loop(self):
        """Main monitoring loop"""
        while not self.stop_event.is_set():
            try:
                self._collect_metrics()
                self._evaluate_alerts()
                self._cleanup_expired_alerts()

                # Update system metrics
                uptime = (datetime.utcnow() - self.start_time).total_seconds()
                system_uptime_seconds.set(uptime)

                # Sleep for monitoring interval
                time.sleep(30)  # Check every 30 seconds

            except Exception as e:
                self.logger.error("Error in monitoring loop", error=str(e))
                time.sleep(5)

    def _collect_metrics(self):
        """Collect current metrics with performance profiling"""
        try:
            # Job metrics
            job_stats = self.job_manager.get_job_stats()
            for state, count in job_stats.items():
                job_queue_size.labels(state=state).set(count)

            # Worker metrics
            worker_status = self.worker_manager.get_worker_status()
            active_count = sum(1 for w in worker_status.values() if w.get('alive', False))
            worker_active_total.set(active_count)

            # System resource metrics
            memory_info = self.process.memory_info()
            system_memory_usage_bytes.set(memory_info.rss)

            # Performance metrics
            with self._perf_lock:
                total_cache_requests = self.cache_hits + self.cache_misses
                if total_cache_requests > 0:
                    hit_ratio = self.cache_hits / total_cache_requests
                    cache_hit_ratio.set(hit_ratio)

            # Worker CPU usage
            for worker_id, info in worker_status.items():
                if info.get('alive', False) and 'pid' in info:
                    try:
                        worker_process = psutil.Process(info['pid'])
                        cpu_percent = worker_process.cpu_percent(interval=0.1)
                        worker_cpu_usage_percent.labels(worker_id=worker_id).set(cpu_percent)
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        pass

        except Exception as e:
            self.logger.error("Failed to collect metrics", error=str(e))

    def _evaluate_alerts(self):
        """Evaluate alert rules and trigger alerts"""
        try:
            # Get current metrics for evaluation
            context = self._get_alert_context()

            for rule in self.alert_rules.values():
                if not rule.enabled:
                    continue

                try:
                    # Evaluate condition
                    if eval(rule.condition, {"__builtins__": {}}, context):
                        self._trigger_alert(rule, context)
                    else:
                        # Check if alert should be resolved
                        if rule.name in self.active_alerts:
                            self._resolve_alert(rule.name)
                except Exception as e:
                    self.logger.error("Error evaluating alert rule", rule=rule.name, error=str(e))

        except Exception as e:
            self.logger.error("Failed to evaluate alerts", error=str(e))

    def _get_alert_context(self) -> Dict[str, Any]:
        """Get context variables for alert evaluation"""
        job_stats = self.job_manager.get_job_stats()
        worker_status = self.worker_manager.get_worker_status()

        total_jobs = sum(job_stats.values())
        failed_jobs = job_stats.get('failed', 0) + job_stats.get('dead', 0)
        pending_jobs = job_stats.get('pending', 0)
        active_workers = sum(1 for w in worker_status.values() if w.get('alive', False))

        return {
            'total_jobs': total_jobs,
            'failed_jobs': failed_jobs,
            'pending_jobs': pending_jobs,
            'active_workers': active_workers,
            'job_failure_rate': failed_jobs / max(total_jobs, 1),
            'worker_utilization': active_workers / max(len(worker_status), 1)
        }

    def _trigger_alert(self, rule: AlertRule, context: Dict[str, Any]):
        """Trigger an alert"""
        if rule.name in self.active_alerts:
            return  # Alert already active

        alert = Alert(
            rule_name=rule.name,
            severity=rule.severity,
            message=f"{rule.description} (threshold: {rule.threshold})",
            timestamp=datetime.utcnow()
        )

        self.active_alerts[rule.name] = alert
        self.alert_history.append(alert)

        self.logger.warning("Alert triggered", alert=rule.name, severity=rule.severity, message=alert.message)

        # Trigger hooks
        self._trigger_hooks('alert_triggered', {
            'alert': alert,
            'rule': rule,
            'context': context
        })

    def _resolve_alert(self, alert_name: str):
        """Resolve an alert"""
        if alert_name not in self.active_alerts:
            return

        alert = self.active_alerts[alert_name]
        alert.resolved = True
        alert.resolved_at = datetime.utcnow()

        self.logger.info("Alert resolved", alert=alert_name, duration=(alert.resolved_at - alert.timestamp).total_seconds())

        # Trigger hooks
        self._trigger_hooks('alert_resolved', {'alert': alert})

        del self.active_alerts[alert_name]

    def _cleanup_expired_alerts(self):
        """Clean up old resolved alerts from history"""
        cutoff = datetime.utcnow() - timedelta(hours=24)
        self.alert_history = deque(
            [alert for alert in self.alert_history if not alert.resolved or alert.resolved_at > cutoff],
            maxlen=1000
        )

    def add_alert_rule(self, rule: AlertRule):
        """Add an alert rule"""
        self.alert_rules[rule.name] = rule
        self.logger.info("Alert rule added", rule=rule.name)

    def remove_alert_rule(self, rule_name: str):
        """Remove an alert rule"""
        if rule_name in self.alert_rules:
            del self.alert_rules[rule_name]
            if rule_name in self.active_alerts:
                del self.active_alerts[rule_name]
            self.logger.info("Alert rule removed", rule=rule_name)

    def get_alerts(self) -> Dict[str, Any]:
        """Get current alerts and history"""
        return {
            'active': {name: {
                'severity': alert.severity,
                'message': alert.message,
                'timestamp': alert.timestamp.isoformat(),
                'duration_seconds': (datetime.utcnow() - alert.timestamp).total_seconds()
            } for name, alert in self.active_alerts.items()},
            'history': [{
                'rule_name': alert.rule_name,
                'severity': alert.severity,
                'message': alert.message,
                'timestamp': alert.timestamp.isoformat(),
                'resolved': alert.resolved,
                'resolved_at': alert.resolved_at.isoformat() if alert.resolved_at else None
            } for alert in self.alert_history]
        }

    def add_observability_hook(self, hook: ObservabilityHook):
        """Add an observability hook"""
        self.hooks[hook.event_type].append(hook)
        self.logger.info("Observability hook added", hook=hook.name, event_type=hook.event_type)

    def remove_observability_hook(self, hook_name: str, event_type: str):
        """Remove an observability hook"""
        if event_type in self.hooks:
            self.hooks[event_type] = [h for h in self.hooks[event_type] if h.name != hook_name]
            self.logger.info("Observability hook removed", hook=hook_name, event_type=event_type)

    def _trigger_hooks(self, event_type: str, data: Dict[str, Any]):
        """Trigger observability hooks for an event"""
        if event_type not in self.hooks:
            return

        for hook in self.hooks[event_type]:
            if not hook.enabled:
                continue

            try:
                hook.callback(data)
            except Exception as e:
                self.logger.error("Error in observability hook", hook=hook.name, error=str(e))

    def record_job_execution_time(self, job_id: str, duration: float, priority: int):
        """Record job execution time"""
        self.job_execution_times[job_id] = duration
        job_duration_seconds.labels(priority=str(priority)).observe(duration)

    def record_worker_performance(self, worker_id: str, job_id: str, duration: float):
        """Record worker performance metrics"""
        if worker_id not in self.worker_performance:
            self.worker_performance[worker_id] = {
                'total_jobs': 0,
                'total_time': 0.0,
                'avg_time': 0.0,
                'last_job_time': None
            }

        perf = self.worker_performance[worker_id]
        perf['total_jobs'] += 1
        perf['total_time'] += duration
        perf['avg_time'] = perf['total_time'] / perf['total_jobs']
        perf['last_job_time'] = datetime.utcnow()

        worker_job_processing_time.labels(worker_id=worker_id).observe(duration)

    def record_db_query(self, operation: str, duration: float):
        """Record database query performance"""
        with self._perf_lock:
            self.db_query_count += 1
        db_query_duration_seconds.labels(operation=operation).observe(duration)

    def record_cache_hit(self):
        """Record cache hit"""
        with self._perf_lock:
            self.cache_hits += 1

    def record_cache_miss(self):
        """Record cache miss"""
        with self._perf_lock:
            self.cache_misses += 1

    def get_performance_stats(self) -> Dict[str, Any]:
        """Get comprehensive performance statistics"""
        with self._perf_lock:
            total_cache_requests = self.cache_hits + self.cache_misses
            cache_hit_ratio_val = self.cache_hits / total_cache_requests if total_cache_requests > 0 else 0.0

        return {
            'job_execution_times': self.job_execution_times.copy(),
            'worker_performance': self.worker_performance.copy(),
            'system_uptime': (datetime.utcnow() - self.start_time).total_seconds(),
            'db_query_count': self.db_query_count,
            'cache_stats': {
                'hits': self.cache_hits,
                'misses': self.cache_misses,
                'hit_ratio': cache_hit_ratio_val,
                'total_requests': total_cache_requests
            },
            'memory_usage': self.process.memory_info().rss,
            'cpu_percent': self.process.cpu_percent(interval=0.1)
        }


# Flask monitoring app
def create_monitoring_app(monitoring_manager: MonitoringManager) -> Flask:
    """Create Flask app for monitoring endpoints"""
    app = Flask(__name__)

    @app.route('/')
    def dashboard():
        """Basic HTML dashboard"""
        job_stats = monitoring_manager.job_manager.get_job_stats()
        worker_status = monitoring_manager.worker_manager.get_worker_status()
        alerts = monitoring_manager.get_alerts()
        performance = monitoring_manager.get_performance_stats()

        html = f"""
<!DOCTYPE html>
<html>
<head>
    <title>QueueCTL Dashboard</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; }}
        .metric {{ background: #f0f0f0; padding: 10px; margin: 10px 0; border-radius: 5px; }}
        .alert {{ background: #ffebee; border-left: 5px solid #f44336; padding: 10px; margin: 10px 0; }}
        .success {{ background: #e8f5e8; border-left: 5px solid #4caf50; padding: 10px; margin: 10px 0; }}
        table {{ border-collapse: collapse; width: 100%; }}
        th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
        th {{ background-color: #f2f2f2; }}
        .refresh {{ position: fixed; top: 10px; right: 10px; }}
    </style>
    <meta http-equiv="refresh" content="30">
</head>
<body>
    <h1>QueueCTL Dashboard</h1>
    <div class="refresh">
        <button onclick="location.reload()">Refresh</button>
        <small>Last updated: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}</small>
    </div>

    <h2>System Overview</h2>
    <div class="metric">
        <strong>Uptime:</strong> {performance.get('system_uptime', 0):.1f} seconds<br>
        <strong>Active Workers:</strong> {sum(1 for w in worker_status.values() if w.get('alive', False))}
    </div>

    <h2>Job Statistics</h2>
    <table>
        <tr><th>State</th><th>Count</th></tr>
"""
        for state, count in job_stats.items():
            html += f"<tr><td>{state.capitalize()}</td><td>{count}</td></tr>"
        html += "</table>"

        # Active alerts
        active_alerts = alerts.get('active', {})
        if active_alerts:
            html += "<h2>Active Alerts</h2>"
            for alert_name, alert_info in active_alerts.items():
                html += f'<div class="alert"><strong>{alert_name}</strong>: {alert_info["message"]} ({alert_info["severity"]})</div>'

        # Worker status
        html += "<h2>Worker Status</h2><table><tr><th>Worker ID</th><th>Status</th><th>Alive</th><th>Current Job</th></tr>"
        for worker_id, info in worker_status.items():
            status = info.get('status', 'unknown')
            alive = "Yes" if info.get('alive', False) else "No"
            current_job = info.get('current_job', 'none')
            html += f"<tr><td>{worker_id}</td><td>{status}</td><td>{alive}</td><td>{current_job}</td></tr>"
        html += "</table>"

        # Recent jobs
        html += "<h2>Recent Jobs</h2><table><tr><th>ID</th><th>Command</th><th>State</th><th>Priority</th><th>Created</th></tr>"
        recent_jobs = monitoring_manager.job_manager.db.list_jobs(limit=10)
        for job in recent_jobs:
            created = job.created_at.strftime('%H:%M:%S')
            html += f"<tr><td>{job.id}</td><td>{job.command[:50]}</td><td>{job.state.value}</td><td>{job.priority}</td><td>{created}</td></tr>"
        html += "</table>"

        html += """
    <br><br>
    <small>API Endpoints: <a href="/metrics">Metrics</a> | <a href="/status">Status JSON</a> | <a href="/health">Health</a> | <a href="/alerts">Alerts</a></small>
</body>
</html>
"""
        return html

    @app.route('/metrics')
    def metrics():
        """Prometheus metrics endpoint"""
        return Response(generate_latest(registry), mimetype='text/plain')

    @app.route('/health')
    def health():
        """Health check endpoint"""
        return jsonify({
            'status': 'healthy',
            'timestamp': datetime.utcnow().isoformat(),
            'uptime_seconds': (datetime.utcnow() - monitoring_manager.start_time).total_seconds()
        })

    @app.route('/status')
    def status():
        """Detailed status endpoint"""
        job_stats = monitoring_manager.job_manager.get_job_stats()
        worker_status = monitoring_manager.worker_manager.get_worker_status()
        alerts = monitoring_manager.get_alerts()
        performance = monitoring_manager.get_performance_stats()

        return jsonify({
            'timestamp': datetime.utcnow().isoformat(),
            'jobs': job_stats,
            'workers': worker_status,
            'alerts': alerts,
            'performance': performance
        })

    @app.route('/alerts')
    def alerts_endpoint():
        """Alerts endpoint"""
        return jsonify(monitoring_manager.get_alerts())

    return app


# Convenience functions for logging
def get_structured_logger(name: str) -> structlog.BoundLogger:
    """Get a structured logger instance"""
    return structlog.get_logger(name)


def log_job_event(logger: structlog.BoundLogger, event: str, job_id: str, **kwargs):
    """Log a job-related event"""
    logger.info(event, job_id=job_id, **kwargs)


def log_worker_event(logger: structlog.BoundLogger, event: str, worker_id: str, **kwargs):
    """Log a worker-related event"""
    logger.info(event, worker_id=worker_id, **kwargs)


def log_system_event(logger: structlog.BoundLogger, event: str, **kwargs):
    """Log a system-related event"""
    logger.info(event, **kwargs)