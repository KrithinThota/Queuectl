import pytest
import tempfile
import os
from unittest.mock import patch

from queuectl.core.config_manager import ConfigManager
from queuectl.core.models import Config


class TestConfigManager:
    def test_get_config_caching(self, temp_db, config_manager):
        """Test that config is cached properly"""
        config1 = config_manager.get_config()
        config2 = config_manager.get_config()

        # Should return the same object (cached)
        assert config1 is config2

    def test_update_config(self, temp_db, config_manager):
        """Test updating configuration"""
        updates = {"max_retries": 5, "worker_count": 10}
        updated_config = config_manager.update_config(updates)

        assert updated_config.max_retries == 5
        assert updated_config.worker_count == 10

        # Verify cache is updated
        cached_config = config_manager.get_config()
        assert cached_config.max_retries == 5
        assert cached_config.worker_count == 10

    def test_update_config_unknown_key(self, temp_db, config_manager, caplog):
        """Test updating with unknown configuration key"""
        updates = {"unknown_key": "value"}
        config_manager.update_config(updates)

        # Should log warning but not fail
        assert "Unknown config key: unknown_key" in caplog.text

    def test_set_max_retries(self, temp_db, config_manager):
        """Test setting max retries"""
        config = config_manager.set_max_retries(3)
        assert config.max_retries == 3
        assert config_manager.get_max_retries() == 3

    def test_set_max_retries_negative(self, temp_db, config_manager):
        """Test setting negative max retries raises error"""
        with pytest.raises(ValueError, match="max_retries must be non-negative"):
            config_manager.set_max_retries(-1)

    def test_set_backoff_base(self, temp_db, config_manager):
        """Test setting backoff base"""
        config = config_manager.set_backoff_base(3)
        assert config.backoff_base == 3
        assert config_manager.get_backoff_base() == 3

    def test_set_backoff_base_zero(self, temp_db, config_manager):
        """Test setting backoff base to zero raises error"""
        with pytest.raises(ValueError, match="backoff_base must be positive"):
            config_manager.set_backoff_base(0)

    def test_set_worker_count(self, temp_db, config_manager):
        """Test setting worker count"""
        config = config_manager.set_worker_count(5)
        assert config.worker_count == 5
        assert config_manager.get_worker_count() == 5

    def test_set_worker_count_negative(self, temp_db, config_manager):
        """Test setting negative worker count raises error"""
        with pytest.raises(ValueError, match="worker_count must be non-negative"):
            config_manager.set_worker_count(-1)

    def test_set_job_timeout(self, temp_db, config_manager):
        """Test setting job timeout"""
        config = config_manager.set_job_timeout(300)
        assert config.job_timeout == 300
        assert config_manager.get_job_timeout() == 300

    def test_set_job_timeout_zero(self, temp_db, config_manager):
        """Test setting job timeout to zero raises error"""
        with pytest.raises(ValueError, match="job_timeout must be positive"):
            config_manager.set_job_timeout(0)

    def test_set_db_path(self, temp_db, config_manager):
        """Test setting database path"""
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = os.path.join(temp_dir, "test.db")
            config = config_manager.set_db_path(db_path)
            assert config.db_path == db_path
            assert config_manager.get_db_path() == db_path

    def test_set_db_path_invalid(self, temp_db, config_manager):
        """Test setting invalid database path raises error"""
        with patch('os.makedirs', side_effect=OSError("Permission denied")):
            with pytest.raises(ValueError, match="Invalid database path"):
                config_manager.set_db_path("/invalid/path/test.db")

    def test_set_log_level(self, temp_db, config_manager):
        """Test setting log level"""
        config = config_manager.set_log_level("DEBUG")
        assert config.log_level == "DEBUG"
        assert config_manager.get_log_level() == "DEBUG"

    def test_set_log_level_invalid(self, temp_db, config_manager):
        """Test setting invalid log level raises error"""
        with pytest.raises(ValueError, match="Invalid log level"):
            config_manager.set_log_level("INVALID")

    def test_set_log_level_case_insensitive(self, temp_db, config_manager):
        """Test log level setting is case insensitive"""
        config = config_manager.set_log_level("debug")
        assert config.log_level == "DEBUG"

    def test_reset_to_defaults(self, temp_db, config_manager):
        """Test resetting configuration to defaults"""
        # First modify some settings
        config_manager.set_max_retries(10)
        config_manager.set_worker_count(20)

        # Reset to defaults
        default_config = config_manager.reset_to_defaults()

        # Should be default values
        assert default_config.max_retries == 3  # Default value
        assert default_config.worker_count == 4  # Default value

        # Cache should be updated
        cached_config = config_manager.get_config()
        assert cached_config.max_retries == 3

    def test_get_all_settings(self, temp_db, config_manager):
        """Test getting all settings as dictionary"""
        # Set some custom values
        config_manager.set_max_retries(5)
        config_manager.set_worker_count(8)

        settings = config_manager.get_all_settings()

        assert isinstance(settings, dict)
        assert settings["max_retries"] == 5
        assert settings["worker_count"] == 8
        assert "backoff_base" in settings
        assert "job_timeout" in settings
        assert "db_path" in settings
        assert "log_level" in settings

    def test_validate_config_valid(self, temp_db, config_manager):
        """Test validating a valid configuration"""
        # Default config should be valid
        assert config_manager.validate_config() is True

    def test_validate_config_invalid_max_retries(self, temp_db, config_manager):
        """Test validating config with invalid max retries"""
        config_manager.set_max_retries(-1)
        assert config_manager.validate_config() is False

    def test_validate_config_invalid_backoff_base(self, temp_db, config_manager):
        """Test validating config with invalid backoff base"""
        config_manager.set_backoff_base(0)
        assert config_manager.validate_config() is False

    def test_validate_config_invalid_worker_count(self, temp_db, config_manager):
        """Test validating config with invalid worker count"""
        config_manager.set_worker_count(-1)
        assert config_manager.validate_config() is False

    def test_validate_config_invalid_job_timeout(self, temp_db, config_manager):
        """Test validating config with invalid job timeout"""
        config_manager.set_job_timeout(0)
        assert config_manager.validate_config() is False

    def test_validate_config_invalid_log_level(self, temp_db, config_manager):
        """Test validating config with invalid log level"""
        config_manager.set_log_level("INVALID")
        assert config_manager.validate_config() is False

    def test_validate_config_invalid_db_path(self, temp_db, config_manager):
        """Test validating config with invalid database path"""
        with patch('os.access', return_value=False):
            assert config_manager.validate_config() is False

    def test_validate_config_exception_handling(self, temp_db, config_manager):
        """Test that validate_config handles exceptions gracefully"""
        # Force an exception in get_config
        with patch.object(config_manager, 'get_config', side_effect=Exception("Test error")):
            assert config_manager.validate_config() is False