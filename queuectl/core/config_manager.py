import logging
import os
from typing import Optional, Dict, Any

from .database import DatabaseManager
from .models import Config

logger = logging.getLogger(__name__)


class ConfigManager:
    """
    Manages configuration settings for the queue system.
    """

    def __init__(self, db_manager: DatabaseManager):
        self.db = db_manager
        self._config_cache: Optional[Config] = None

    def get_config(self) -> Config:
        """
        Get the current configuration, using cache when possible.

        Returns:
            Current configuration
        """
        if self._config_cache is None:
            self._config_cache = self.db.get_config()
        return self._config_cache

    def update_config(self, updates: Dict[str, Any]) -> Config:
        """
        Update configuration with the provided values.

        Args:
            updates: Dictionary of configuration updates

        Returns:
            Updated configuration
        """
        config = self.get_config()

        # Update fields
        for key, value in updates.items():
            if hasattr(config, key):
                setattr(config, key, value)
                logger.info(f"Updated config {key} = {value}")
            else:
                logger.warning(f"Unknown config key: {key}")

        # Save to database
        self.db.update_config(config)

        # Update cache
        self._config_cache = config

        return config

    def set_max_retries(self, max_retries: int) -> Config:
        """
        Set the maximum number of retries for jobs.

        Args:
            max_retries: Maximum retry attempts

        Returns:
            Updated configuration
        """
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")

        return self.update_config({"max_retries": max_retries})

    def set_backoff_base(self, backoff_base: int) -> Config:
        """
        Set the base for exponential backoff calculation.

        Args:
            backoff_base: Base value for backoff calculation

        Returns:
            Updated configuration
        """
        if backoff_base <= 0:
            raise ValueError("backoff_base must be positive")

        return self.update_config({"backoff_base": backoff_base})

    def set_worker_count(self, worker_count: int) -> Config:
        """
        Set the default number of workers to start.

        Args:
            worker_count: Default worker count

        Returns:
            Updated configuration
        """
        if worker_count < 0:
            raise ValueError("worker_count must be non-negative")

        return self.update_config({"worker_count": worker_count})

    def set_job_timeout(self, job_timeout: int) -> Config:
        """
        Set the default job timeout in seconds.

        Args:
            job_timeout: Job timeout in seconds

        Returns:
            Updated configuration
        """
        if job_timeout <= 0:
            raise ValueError("job_timeout must be positive")

        return self.update_config({"job_timeout": job_timeout})

    def set_db_path(self, db_path: str) -> Config:
        """
        Set the database file path.

        Args:
            db_path: Path to the database file

        Returns:
            Updated configuration
        """
        # Validate path
        try:
            # Check if directory exists or can be created
            db_dir = os.path.dirname(os.path.abspath(db_path))
            os.makedirs(db_dir, exist_ok=True)
        except Exception as e:
            raise ValueError(f"Invalid database path: {e}")

        return self.update_config({"db_path": db_path})

    def set_log_level(self, log_level: str) -> Config:
        """
        Set the logging level.

        Args:
            log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)

        Returns:
            Updated configuration
        """
        valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if log_level.upper() not in valid_levels:
            raise ValueError(f"Invalid log level. Must be one of: {', '.join(valid_levels)}")

        return self.update_config({"log_level": log_level.upper()})

    def get_max_retries(self) -> int:
        """Get the current max retries setting."""
        return self.get_config().max_retries

    def get_backoff_base(self) -> int:
        """Get the current backoff base setting."""
        return self.get_config().backoff_base

    def get_worker_count(self) -> int:
        """Get the current default worker count."""
        return self.get_config().worker_count

    def get_job_timeout(self) -> int:
        """Get the current job timeout setting."""
        return self.get_config().job_timeout

    def get_db_path(self) -> str:
        """Get the current database path."""
        return self.get_config().db_path

    def get_log_level(self) -> str:
        """Get the current log level."""
        return self.get_config().log_level

    def reset_to_defaults(self) -> Config:
        """
        Reset configuration to default values.

        Returns:
            Reset configuration
        """
        default_config = Config()
        self.db.update_config(default_config)
        self._config_cache = default_config
        logger.info("Configuration reset to defaults")
        return default_config

    def get_all_settings(self) -> Dict[str, Any]:
        """
        Get all configuration settings as a dictionary.

        Returns:
            Dictionary of all settings
        """
        config = self.get_config()
        return {
            "max_retries": config.max_retries,
            "backoff_base": config.backoff_base,
            "worker_count": config.worker_count,
            "job_timeout": config.job_timeout,
            "db_path": config.db_path,
            "log_level": config.log_level
        }

    def validate_config(self) -> bool:
        """
        Validate the current configuration.

        Returns:
            True if configuration is valid
        """
        try:
            config = self.get_config()

            # Validate ranges
            if config.max_retries < 0:
                return False
            if config.backoff_base <= 0:
                return False
            if config.worker_count < 0:
                return False
            if config.job_timeout <= 0:
                return False

            # Validate log level
            valid_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
            if config.log_level.upper() not in valid_levels:
                return False

            # Validate database path
            db_dir = os.path.dirname(os.path.abspath(config.db_path))
            if not os.access(db_dir, os.W_OK):
                return False

            return True

        except Exception:
            return False