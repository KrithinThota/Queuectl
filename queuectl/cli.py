#!/usr/bin/env python3
"""
QueueCTL - CLI interface for the background job queue system.
"""

import json
import logging
import sys
from datetime import datetime
from typing import Optional

import click

from .core.database import DatabaseManager
from .core.job_manager import JobManager
from .core.worker_manager import WorkerManager
from .core.config_manager import ConfigManager
from .core.monitoring import MonitoringManager, configure_structured_logging, create_monitoring_app
from .core.enums import JobState


# Global managers
db_manager: Optional[DatabaseManager] = None
job_manager: Optional[JobManager] = None
worker_manager: Optional[WorkerManager] = None
config_manager: Optional[ConfigManager] = None
monitoring_manager: Optional[MonitoringManager] = None


def init_managers(db_path: str = "queuectl.db"):
    """Initialize all managers with the given database path."""
    global db_manager, job_manager, worker_manager, config_manager, monitoring_manager

    if db_manager is None:
        db_manager = DatabaseManager(db_path)
        db_manager.init_db()

    if config_manager is None:
        config_manager = ConfigManager(db_manager)

    if monitoring_manager is None:
        monitoring_manager = MonitoringManager(db_manager, None, None)  # Will be updated after job_manager and worker_manager are created

    if job_manager is None:
        job_manager = JobManager(db_manager, config_manager, monitoring_manager)

    if worker_manager is None:
        worker_manager = WorkerManager(db_manager, job_manager, monitoring_manager)

    # Update monitoring manager with the created managers
    monitoring_manager.job_manager = job_manager
    monitoring_manager.worker_manager = worker_manager


@click.group()
@click.option('--db-path', default='queuectl.db', help='Path to the database file')
@click.option('--log-level', default='INFO', help='Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)')
@click.pass_context
def cli(ctx, db_path, log_level):
    """QueueCTL - Background job queue system CLI"""
    # Configure structured logging
    configure_structured_logging(log_level)

    # Initialize managers
    init_managers(db_path)

    # Start monitoring
    monitoring_manager.start_monitoring()

    # Store in context for subcommands
    ctx.ensure_object(dict)
    ctx.obj['db_manager'] = db_manager
    ctx.obj['job_manager'] = job_manager
    ctx.obj['worker_manager'] = worker_manager
    ctx.obj['config_manager'] = config_manager
    ctx.obj['monitoring_manager'] = monitoring_manager


@cli.command()
@click.argument('command')
@click.option('--priority', default=1, type=click.IntRange(1, 5), help='Job priority (1-5, higher is better)')
@click.option('--timeout', default=None, type=int, help='Job timeout in seconds')
@click.option('--max-retries', default=None, type=int, help='Maximum retry attempts')
@click.option('--run-at', default=None, type=click.DateTime(), help='Schedule job to run at specific time (ISO format)')
@click.pass_context
def enqueue(ctx, command, priority, timeout, max_retries, run_at):
    """Enqueue a new job to be processed by workers.

    COMMAND: The command to execute (e.g., 'echo "Hello World"', 'sleep 5')

    Examples:
        queuectl enqueue 'echo "Hello World"'
        queuectl enqueue --priority 3 --timeout 60 'python script.py'
        queuectl enqueue --max-retries 5 'curl http://example.com'
        queuectl enqueue --run-at '2025-11-08T15:30:00' 'echo "Scheduled job"'
    """
    job_manager = ctx.obj['job_manager']
    config_manager = ctx.obj['config_manager']

    # Use config defaults if not specified
    if timeout is None:
        timeout = config_manager.get_job_timeout()
    if max_retries is None:
        max_retries = config_manager.get_max_retries()

    try:
        job = job_manager.create_job(
            command=command,
            priority=priority,
            timeout=timeout,
            max_retries=max_retries,
            run_at=run_at
        )

        click.echo("Job enqueued successfully!")
        click.echo(f"   ID: {job.id}")
        click.echo(f"   Command: {job.command}")
        click.echo(f"   Priority: {job.priority}")
        click.echo(f"   Timeout: {job.timeout}s")
        click.echo(f"   Max Retries: {job.max_retries}")
        if run_at:
            click.echo(f"   Scheduled: {run_at.strftime('%Y-%m-%d %H:%M:%S')}")

    except Exception as e:
        click.echo(f"Failed to enqueue job: {e}", err=True)
        sys.exit(1)


@cli.group()
def worker():
    """Manage worker processes"""
    pass


@worker.command('start')
@click.option('--count', default=None, type=click.IntRange(1, 100), help='Number of workers to start')
@click.pass_context
def worker_start(ctx, count):
    """Start worker processes to process jobs.

    Examples:
        queuectl worker start
        queuectl worker start --count 3
    """
    worker_manager = ctx.obj['worker_manager']
    config_manager = ctx.obj['config_manager']

    if count is None:
        count = config_manager.get_worker_count()
        if count == 0:
            count = 1  # Default to 1 if config is 0

    try:
        started_workers = worker_manager.start_workers(count)

        if started_workers:
            click.echo(f"Started {len(started_workers)} worker(s):")
            for worker_id in started_workers:
                click.echo(f"   - {worker_id}")
        else:
            click.echo("No workers were started")

    except Exception as e:
        click.echo(f"Failed to start workers: {e}", err=True)
        sys.exit(1)


@worker.command('stop')
@click.pass_context
def worker_stop(ctx):
    """Stop all running worker processes gracefully.

    Examples:
        queuectl worker stop
    """
    worker_manager = ctx.obj['worker_manager']

    try:
        stopped_count = worker_manager.stop_all_workers()
        click.echo(f"Stopped {stopped_count} worker(s)")

    except Exception as e:
        click.echo(f"Failed to stop workers: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.pass_context
def status(ctx):
    """Show system status including job counts and active workers.

    Examples:
        queuectl status
    """
    job_manager = ctx.obj['job_manager']
    worker_manager = ctx.obj['worker_manager']
    monitoring_manager = ctx.obj['monitoring_manager']

    try:
        # Get job statistics
        job_stats = job_manager.get_job_stats()

        # Get worker status
        worker_status = worker_manager.get_worker_status()
        active_workers = sum(1 for w in worker_status.values() if w.get('alive', False))

        # Get alerts
        alerts = monitoring_manager.get_alerts()

        click.echo("System Status")
        click.echo("=" * 40)

        click.echo("\nJob Statistics:")
        for state, count in job_stats.items():
            click.echo(f"   {state.capitalize()}: {count}")

        click.echo(f"\nActive Workers: {active_workers}")

        if worker_status:
            click.echo("\nWorker Details:")
            for worker_id, info in worker_status.items():
                status_icon = "Alive" if info.get('alive', False) else "Dead"
                status_text = info.get('status', 'unknown')
                current_job = info.get('current_job', 'none')
                click.echo(f"   {status_icon} {worker_id} ({status_text}) - Job: {current_job}")
        else:
            click.echo("   No workers found")

        # Show active alerts
        active_alerts = alerts.get('active', {})
        if active_alerts:
            click.echo(f"\nActive Alerts: {len(active_alerts)}")
            for alert_name, alert_info in active_alerts.items():
                click.echo(f"   {alert_name}: {alert_info['message']} ({alert_info['severity']})")

    except Exception as e:
        click.echo(f"Failed to get status: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.option('--state', type=click.Choice([s.value for s in JobState]), help='Filter jobs by state')
@click.option('--limit', default=50, type=click.IntRange(1, 1000), help='Maximum number of jobs to show')
@click.pass_context
def list(ctx, state, limit):
    """List jobs with optional state filtering.

    Examples:
        queuectl list
        queuectl list --state pending
        queuectl list --state completed --limit 10
    """
    job_manager = ctx.obj['job_manager']

    try:
        state_filter = None
        if state:
            state_filter = JobState(state)

        jobs = job_manager.db.list_jobs(state=state_filter, limit=limit)

        if not jobs:
            click.echo("No jobs found")
            return

        click.echo(f"Jobs ({len(jobs)} found):")
        click.echo("-" * 80)

        for job in jobs:
            click.echo(f"ID: {job.id}")
            click.echo(f"State: {job.state.value}")
            click.echo(f"Command: {job.command}")
            click.echo(f"Priority: {job.priority}")
            click.echo(f"Attempts: {job.attempts}/{job.max_retries}")
            click.echo(f"Created: {job.created_at.strftime('%Y-%m-%d %H:%M:%S')}")

            if job.run_at:
                click.echo(f"Scheduled: {job.run_at.strftime('%Y-%m-%d %H:%M:%S')}")
            if job.started_at:
                click.echo(f"Started: {job.started_at.strftime('%Y-%m-%d %H:%M:%S')}")
            if job.completed_at:
                click.echo(f"Completed: {job.completed_at.strftime('%Y-%m-%d %H:%M:%S')}")

            if job.error:
                click.echo(f"Error: {job.error}")
            if job.output:
                click.echo(f"Output: {job.output}")

            click.echo("-" * 80)

    except Exception as e:
        click.echo(f"Failed to list jobs: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.argument('job_id')
@click.pass_context
def logs(ctx, job_id):
    """View output and logs for a specific job.

    JOB_ID: The ID of the job to view logs for

    Examples:
        queuectl logs job_1234567890123456_0
    """
    job_manager = ctx.obj['job_manager']

    try:
        job = job_manager.get_job(job_id)

        if not job:
            click.echo(f"Job {job_id} not found", err=True)
            sys.exit(1)

        click.echo(f"Job Logs: {job_id}")
        click.echo("=" * 50)
        click.echo(f"Command: {job.command}")
        click.echo(f"State: {job.state.value}")
        click.echo(f"Priority: {job.priority}")
        click.echo(f"Attempts: {job.attempts}/{job.max_retries}")
        click.echo(f"Created: {job.created_at.strftime('%Y-%m-%d %H:%M:%S')}")

        if job.run_at:
            click.echo(f"Scheduled: {job.run_at.strftime('%Y-%m-%d %H:%M:%S')}")
        if job.started_at:
            click.echo(f"Started: {job.started_at.strftime('%Y-%m-%d %H:%M:%S')}")
        if job.completed_at:
            click.echo(f"Completed: {job.completed_at.strftime('%Y-%m-%d %H:%M:%S')}")

        click.echo()
        click.echo("Output:")
        click.echo("-" * 30)
        if job.output:
            click.echo(job.output)
        else:
            click.echo("(No output)")

        if job.error:
            click.echo()
            click.echo("Error:")
            click.echo("-" * 30)
            click.echo(job.error)

    except Exception as e:
        click.echo(f"Failed to get job logs: {e}", err=True)
        sys.exit(1)


@cli.group()
def dlq():
    """Manage Dead Letter Queue (DLQ) jobs"""
    pass


@dlq.command('list')
@click.option('--limit', default=50, type=click.IntRange(1, 1000), help='Maximum number of DLQ jobs to show')
@click.pass_context
def dlq_list(ctx, limit):
    """List jobs in the Dead Letter Queue.

    Examples:
        queuectl dlq list
        queuectl dlq list --limit 20
    """
    job_manager = ctx.obj['job_manager']

    try:
        dlq_jobs = job_manager.db.list_jobs(state=JobState.DEAD, limit=limit)

        if not dlq_jobs:
            click.echo("No jobs in Dead Letter Queue")
            return

        click.echo(f"Dead Letter Queue ({len(dlq_jobs)} jobs):")
        click.echo("-" * 80)

        for job in dlq_jobs:
            click.echo(f"ID: {job.id}")
            click.echo(f"Command: {job.command}")
            click.echo(f"Attempts: {job.attempts}/{job.max_retries}")
            click.echo(f"Created: {job.created_at.strftime('%Y-%m-%d %H:%M:%S')}")

            if job.error:
                click.echo(f"Last Error: {job.error}")

            click.echo("-" * 80)

    except Exception as e:
        click.echo(f"Failed to list DLQ jobs: {e}", err=True)
        sys.exit(1)


@dlq.command('retry')
@click.argument('job_id')
@click.pass_context
def dlq_retry(ctx, job_id):
    """Retry a job from the Dead Letter Queue.

    JOB_ID: The ID of the job to retry

    Examples:
        queuectl dlq retry job_1234567890123456_0
    """
    job_manager = ctx.obj['job_manager']

    try:
        success = job_manager.retry_job(job_id)

        if success:
            click.echo(f"Job {job_id} has been retried and is now pending")
        else:
            click.echo(f"Failed to retry job {job_id}. It may not exist or not be in DLQ.", err=True)
            sys.exit(1)

    except Exception as e:
        click.echo(f"Failed to retry job: {e}", err=True)
        sys.exit(1)


@dlq.command('purge')
@click.option('--max-age-hours', default=24, type=click.IntRange(1, 8760), help='Maximum age in hours for jobs to keep (default: 24)')
@click.pass_context
def dlq_purge(ctx, max_age_hours):
    """Purge old jobs from the Dead Letter Queue.

    Examples:
        queuectl dlq purge
        queuectl dlq purge --max-age-hours 48
    """
    job_manager = ctx.obj['job_manager']

    try:
        purged_count = job_manager.purge_dead_letter_queue(max_age_hours)

        if purged_count > 0:
            click.echo(f"Successfully purged {purged_count} job(s) from Dead Letter Queue")
        else:
            click.echo("No jobs were purged from Dead Letter Queue")

    except Exception as e:
        click.echo(f"Failed to purge DLQ jobs: {e}", err=True)
        sys.exit(1)


@cli.group()
def monitor():
    """Monitoring and observability commands"""
    pass


@monitor.command('server')
@click.option('--host', default='0.0.0.0', help='Host to bind the monitoring server')
@click.option('--port', default=9090, type=int, help='Port for the monitoring server')
@click.pass_context
def monitor_server(ctx, host, port):
    """Start the monitoring web server with metrics and health endpoints.

    Examples:
        queuectl monitor server
        queuectl monitor server --host 127.0.0.1 --port 8080
    """
    monitoring_manager = ctx.obj['monitoring_manager']

    try:
        app = create_monitoring_app(monitoring_manager)
        click.echo(f"Starting monitoring server on {host}:{port}")
        click.echo(f"Metrics endpoint: http://{host}:{port}/metrics")
        click.echo(f"Health endpoint: http://{host}:{port}/health")
        click.echo(f"Status endpoint: http://{host}:{port}/status")
        click.echo(f"Alerts endpoint: http://{host}:{port}/alerts")
        click.echo("Press Ctrl+C to stop")

        app.run(host=host, port=port, debug=False)

    except Exception as e:
        click.echo(f"Failed to start monitoring server: {e}", err=True)
        sys.exit(1)


@monitor.command('alerts')
@click.pass_context
def monitor_alerts(ctx):
    """Show current alerts and alert history.

    Examples:
        queuectl monitor alerts
    """
    monitoring_manager = ctx.obj['monitoring_manager']

    try:
        alerts = monitoring_manager.get_alerts()

        active_alerts = alerts.get('active', {})
        alert_history = alerts.get('history', [])

        if active_alerts:
            click.echo(f"Active Alerts ({len(active_alerts)}):")
            click.echo("-" * 50)
            for alert_name, alert_info in active_alerts.items():
                click.echo(f"Name: {alert_name}")
                click.echo(f"Severity: {alert_info['severity']}")
                click.echo(f"Message: {alert_info['message']}")
                click.echo(f"Triggered: {alert_info['timestamp']}")
                click.echo(f"Duration: {alert_info['duration_seconds']:.1f}s")
                click.echo("-" * 50)
        else:
            click.echo("No active alerts")

        if alert_history:
            click.echo(f"\nRecent Alert History ({len(alert_history)}):")
            click.echo("-" * 50)
            for alert in alert_history[-10:]:  # Show last 10
                status = "Resolved" if alert['resolved'] else "Active"
                click.echo(f"{alert['rule_name']} ({alert['severity']}) - {status}")
                click.echo(f"  {alert['message']}")
                click.echo(f"  {alert['timestamp']}")
                if alert['resolved_at']:
                    click.echo(f"  Resolved: {alert['resolved_at']}")
                click.echo("-" * 50)

    except Exception as e:
        click.echo(f"Failed to get alerts: {e}", err=True)
        sys.exit(1)


@monitor.command('performance')
@click.pass_context
def monitor_performance(ctx):
    """Show performance statistics and metrics.

    Examples:
        queuectl monitor performance
    """
    monitoring_manager = ctx.obj['monitoring_manager']

    try:
        performance = monitoring_manager.get_performance_stats()

        click.echo("Performance Statistics")
        click.echo("=" * 40)

        # System uptime
        uptime = performance.get('system_uptime', 0)
        click.echo(f"System Uptime: {uptime:.1f} seconds ({uptime/3600:.1f} hours)")

        # Job execution times
        job_times = performance.get('job_execution_times', {})
        if job_times:
            click.echo(f"\nRecent Job Execution Times ({len(job_times)} jobs):")
            for job_id, duration in list(job_times.items())[-10:]:  # Show last 10
                click.echo(f"  {job_id}: {duration:.2f}s")

        # Worker performance
        worker_perf = performance.get('worker_performance', {})
        if worker_perf:
            click.echo(f"\nWorker Performance ({len(worker_perf)} workers):")
            for worker_id, stats in worker_perf.items():
                click.echo(f"  {worker_id}:")
                click.echo(f"    Jobs processed: {stats['total_jobs']}")
                click.echo(f"    Average time: {stats['avg_time']:.2f}s")
                click.echo(f"    Total time: {stats['total_time']:.2f}s")
                if stats['last_job_time']:
                    click.echo(f"    Last job: {stats['last_job_time']}")

    except Exception as e:
        click.echo(f"Failed to get performance stats: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.argument('command')
@click.argument('run_at', type=click.DateTime())
@click.option('--priority', default=1, type=click.IntRange(1, 5), help='Job priority (1-5, higher is better)')
@click.option('--timeout', default=None, type=int, help='Job timeout in seconds')
@click.option('--max-retries', default=None, type=int, help='Maximum retry attempts')
@click.pass_context
def schedule(ctx, command, run_at, priority, timeout, max_retries):
    """Schedule a job to run at a specific time.

    COMMAND: The command to execute
    RUN_AT: When to run the job (ISO datetime format)

    Examples:
        queuectl schedule 'echo "Daily backup"' '2025-11-09T02:00:00'
        queuectl schedule --priority 5 'important-task.sh' '2025-11-08T15:30:00'
    """
    job_manager = ctx.obj['job_manager']
    config_manager = ctx.obj['config_manager']

    # Use config defaults if not specified
    if timeout is None:
        timeout = config_manager.get_job_timeout()
    if max_retries is None:
        max_retries = config_manager.get_max_retries()

    try:
        job = job_manager.create_job(
            command=command,
            priority=priority,
            timeout=timeout,
            max_retries=max_retries,
            run_at=run_at
        )

        click.echo("Job scheduled successfully!")
        click.echo(f"   ID: {job.id}")
        click.echo(f"   Command: {job.command}")
        click.echo(f"   Priority: {job.priority}")
        click.echo(f"   Scheduled: {run_at.strftime('%Y-%m-%d %H:%M:%S')}")
        click.echo(f"   Timeout: {job.timeout}s")
        click.echo(f"   Max Retries: {job.max_retries}")

    except Exception as e:
        click.echo(f"Failed to schedule job: {e}", err=True)
        sys.exit(1)


@cli.group()
def config():
    """Manage configuration settings"""
    pass


@config.command('set')
@click.argument('key')
@click.argument('value')
@click.pass_context
def config_set(ctx, key, value):
    """Set a configuration value.

    KEY: Configuration key (max-retries, backoff-base, worker-count, job-timeout, db-path, log-level)

    VALUE: New value for the configuration key

    Examples:
        queuectl config set max-retries 5
        queuectl config set worker-count 3
        queuectl config set log-level DEBUG
    """
    config_manager = ctx.obj['config_manager']

    try:
        # Parse value based on key
        if key in ['max-retries', 'backoff-base', 'worker-count', 'job-timeout']:
            value = int(value)
        elif key == 'log-level':
            value = str(value).upper()

        # Update configuration
        if key == 'max-retries':
            config_manager.set_max_retries(value)
        elif key == 'backoff-base':
            config_manager.set_backoff_base(value)
        elif key == 'worker-count':
            config_manager.set_worker_count(value)
        elif key == 'job-timeout':
            config_manager.set_job_timeout(value)
        elif key == 'db-path':
            config_manager.set_db_path(value)
        elif key == 'log-level':
            config_manager.set_log_level(value)
        else:
            click.echo(f"Unknown configuration key: {key}", err=True)
            click.echo("Available keys: max-retries, backoff-base, worker-count, job-timeout, db-path, log-level")
            sys.exit(1)

        click.echo(f"Configuration updated: {key} = {value}")

    except ValueError as e:
        click.echo(f"Invalid value for {key}: {e}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Failed to update configuration: {e}", err=True)
        sys.exit(1)


@config.command('get')
@click.argument('key', required=False)
@click.pass_context
def config_get(ctx, key):
    """Get configuration values.

    KEY: Specific configuration key to get (optional - shows all if not specified)

    Examples:
        queuectl config get
        queuectl config get max-retries
    """
    config_manager = ctx.obj['config_manager']

    try:
        if key:
            # Get specific key
            if key == 'max-retries':
                value = config_manager.get_max_retries()
            elif key == 'backoff-base':
                value = config_manager.get_backoff_base()
            elif key == 'worker-count':
                value = config_manager.get_worker_count()
            elif key == 'job-timeout':
                value = config_manager.get_job_timeout()
            elif key == 'db-path':
                value = config_manager.get_db_path()
            elif key == 'log-level':
                value = config_manager.get_log_level()
            else:
                click.echo(f"Unknown configuration key: {key}", err=True)
                sys.exit(1)

            click.echo(f"{key}: {value}")
        else:
            # Get all settings
            settings = config_manager.get_all_settings()
            click.echo("Configuration Settings:")
            click.echo("-" * 30)
            for k, v in settings.items():
                click.echo(f"{k}: {v}")

    except Exception as e:
        click.echo(f"Failed to get configuration: {e}", err=True)
        sys.exit(1)


if __name__ == '__main__':
    cli()