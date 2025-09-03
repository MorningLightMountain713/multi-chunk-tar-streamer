"""Unit tests for MemoryMonitor configuration validation."""

import pytest
from memory_monitor import MemoryMonitor


class TestMemoryMonitorValidation:
    """Test MemoryMonitor parameter validation."""

    def test_valid_configuration(self):
        """Test that valid configurations work correctly."""
        # Normal case
        monitor = MemoryMonitor(
            max_memory_bytes=1000,
            safety_margin_bytes=200
        )
        assert monitor.max_memory_bytes == 1000
        assert monitor.safety_margin_bytes == 200
        assert monitor.effective_limit == 800

        # Edge case - minimal valid configuration
        monitor = MemoryMonitor(
            max_memory_bytes=2,
            safety_margin_bytes=1
        )
        assert monitor.effective_limit == 1

    def test_negative_max_memory_raises_error(self):
        """Test that negative max memory raises ValueError."""
        with pytest.raises(ValueError, match="max_memory_bytes must be positive, got -1000"):
            MemoryMonitor(max_memory_bytes=-1000, safety_margin_bytes=100)

    def test_zero_max_memory_raises_error(self):
        """Test that zero max memory raises ValueError."""
        with pytest.raises(ValueError, match="max_memory_bytes must be positive, got 0"):
            MemoryMonitor(max_memory_bytes=0, safety_margin_bytes=100)

    def test_negative_safety_margin_raises_error(self):
        """Test that negative safety margin raises ValueError."""
        with pytest.raises(ValueError, match="safety_margin_bytes must be non-negative, got -100"):
            MemoryMonitor(max_memory_bytes=1000, safety_margin_bytes=-100)

    def test_safety_margin_equal_to_max_memory_raises_error(self):
        """Test that safety margin equal to max memory raises ValueError."""
        with pytest.raises(ValueError, match="max_memory_bytes.*must be greater than.*safety_margin_bytes"):
            MemoryMonitor(max_memory_bytes=1000, safety_margin_bytes=1000)

    def test_safety_margin_greater_than_max_memory_raises_error(self):
        """Test that safety margin greater than max memory raises ValueError."""
        with pytest.raises(ValueError, match="Effective limit would be -100 bytes"):
            MemoryMonitor(max_memory_bytes=100, safety_margin_bytes=200)

    def test_error_message_includes_effective_limit(self):
        """Test that error messages include the calculated effective limit."""
        try:
            MemoryMonitor(max_memory_bytes=500, safety_margin_bytes=600)
            assert False, "Should have raised ValueError"
        except ValueError as e:
            assert "Effective limit would be -100 bytes" in str(e)

    def test_default_parameters_are_valid(self):
        """Test that default parameters create a valid configuration."""
        monitor = MemoryMonitor()  # Use all defaults
        assert monitor.max_memory_bytes > 0
        assert monitor.safety_margin_bytes >= 0
        assert monitor.effective_limit > 0
        assert monitor.max_memory_bytes > monitor.safety_margin_bytes