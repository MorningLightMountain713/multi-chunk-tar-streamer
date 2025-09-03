"""Tests for memory_monitor module - enforcing 4GB memory limit."""

import pytest
import multiprocessing as mp
from unittest.mock import MagicMock, patch, PropertyMock
from enum import Enum
import threading
import time


# This will fail initially - following TDD
from memory_monitor import MemoryMonitor, MemoryPressureLevel


class TestMemoryMonitor:
    """Test suite for MemoryMonitor class."""

    @pytest.mark.unit
    def test_initialization(self, memory_limits):
        """Test MemoryMonitor initialization with default and custom limits."""
        # Test default initialization (4GB)
        monitor = MemoryMonitor()
        assert monitor.max_memory_bytes == 4 * 1024**3
        assert monitor.get_usage_percent() == 0.0
        
        # Test custom initialization
        custom_limit = 2 * 1024**3  # 2GB
        monitor = MemoryMonitor(max_memory_bytes=custom_limit)
        assert monitor.max_memory_bytes == custom_limit

    @pytest.mark.unit
    def test_track_allocation_success(self, memory_limits):
        """Test successful memory allocation tracking."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Allocate 100MB
        allocation_size = 100 * 1024**2
        result = monitor.track_allocation(allocation_size)
        
        assert result is True
        assert monitor.get_current_usage() == allocation_size
        assert monitor.get_usage_percent() == pytest.approx(
            (allocation_size / memory_limits["max_memory_bytes"]) * 100, 0.1
        )

    @pytest.mark.unit
    def test_track_allocation_failure_exceeds_limit(self, memory_limits):
        """Test allocation failure when exceeding memory limit."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Try to allocate more than the limit
        allocation_size = memory_limits["max_memory_bytes"] + 1
        result = monitor.track_allocation(allocation_size)
        
        assert result is False
        assert monitor.get_current_usage() == 0

    @pytest.mark.unit
    def test_track_allocation_with_safety_margin(self, memory_limits):
        """Test allocation respects safety margin."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=memory_limits["safety_margin_bytes"]
        )
        
        # Calculate effective limit (4GB - 200MB)
        effective_limit = (
            memory_limits["max_memory_bytes"] - 
            memory_limits["safety_margin_bytes"]
        )
        
        # Try to allocate exactly at effective limit
        result = monitor.track_allocation(effective_limit)
        assert result is True
        
        # Try to allocate 1 byte more - should fail
        result = monitor.track_allocation(1)
        assert result is False

    @pytest.mark.unit
    def test_release_allocation(self, memory_limits):
        """Test memory release functionality."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Allocate and then release
        allocation_size = 100 * 1024**2
        monitor.track_allocation(allocation_size)
        assert monitor.get_current_usage() == allocation_size
        
        monitor.release_allocation(allocation_size)
        assert monitor.get_current_usage() == 0
        
        # Test partial release
        monitor.track_allocation(allocation_size)
        monitor.release_allocation(allocation_size // 2)
        assert monitor.get_current_usage() == allocation_size // 2

    @pytest.mark.unit
    def test_release_allocation_underflow_protection(self):
        """Test that release doesn't go below zero."""
        monitor = MemoryMonitor()
        
        # Try to release without allocation
        monitor.release_allocation(100)
        assert monitor.get_current_usage() == 0
        
        # Allocate less than we release
        monitor.track_allocation(50)
        monitor.release_allocation(100)
        assert monitor.get_current_usage() == 0

    @pytest.mark.unit
    def test_get_pressure_level_normal(self, memory_limits):
        """Test pressure level detection - NORMAL."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Use 50% of memory - should be NORMAL
        allocation = int(memory_limits["max_memory_bytes"] * 0.5)
        monitor.track_allocation(allocation)
        
        assert monitor.get_pressure_level() == MemoryPressureLevel.NORMAL

    @pytest.mark.unit
    def test_get_pressure_level_warning(self, memory_limits):
        """Test pressure level detection - WARNING (80%)."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Use 82% of memory - should be WARNING
        allocation = int(memory_limits["max_memory_bytes"] * 0.82)
        monitor.track_allocation(allocation)
        
        assert monitor.get_pressure_level() == MemoryPressureLevel.WARNING

    @pytest.mark.unit
    def test_get_pressure_level_critical(self, memory_limits):
        """Test pressure level detection - CRITICAL (90%)."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Use 92% of memory - should be CRITICAL
        allocation = int(memory_limits["max_memory_bytes"] * 0.92)
        monitor.track_allocation(allocation)
        
        assert monitor.get_pressure_level() == MemoryPressureLevel.CRITICAL

    @pytest.mark.unit
    def test_get_pressure_level_emergency(self, memory_limits):
        """Test pressure level detection - EMERGENCY (95%)."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=0  # No safety margin for this test
        )
        
        # Use 96% of memory - should be EMERGENCY
        allocation = int(memory_limits["max_memory_bytes"] * 0.96)
        result = monitor.track_allocation(allocation)
        assert result is True  # Should succeed without safety margin
        
        assert monitor.get_pressure_level() == MemoryPressureLevel.EMERGENCY

    @pytest.mark.unit
    def test_atomic_operations_thread_safety(self, memory_limits):
        """Test thread-safe atomic operations."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Simulate concurrent allocations
        allocation_size = 1024**2  # 1MB
        num_threads = 10
        
        def allocate_memory():
            for _ in range(100):
                if monitor.track_allocation(allocation_size):
                    time.sleep(0.0001)  # Small delay
                    monitor.release_allocation(allocation_size)
        
        threads = []
        for _ in range(num_threads):
            thread = threading.Thread(target=allocate_memory)
            threads.append(thread)
            thread.start()
        
        for thread in threads:
            thread.join()
        
        # After all threads complete, usage should be 0
        assert monitor.get_current_usage() == 0

    @pytest.mark.unit
    def test_get_available_memory(self, memory_limits):
        """Test available memory calculation."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=memory_limits["safety_margin_bytes"]
        )
        
        # Initially available memory should be max minus safety margin
        expected_initial = (
            memory_limits["max_memory_bytes"] - 
            memory_limits["safety_margin_bytes"]
        )
        assert monitor.get_available_memory() == expected_initial
        
        # After allocation, available should decrease further
        allocation = 100 * 1024**2
        monitor.track_allocation(allocation)
        assert monitor.get_available_memory() == (expected_initial - allocation)

    @pytest.mark.unit
    def test_get_available_memory_with_safety_margin(self, memory_limits):
        """Test available memory calculation with safety margin."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=memory_limits["safety_margin_bytes"]
        )
        
        # Available should be reduced by safety margin
        expected_available = (
            memory_limits["max_memory_bytes"] - 
            memory_limits["safety_margin_bytes"]
        )
        assert monitor.get_available_memory() == expected_available

    @pytest.mark.unit
    def test_emergency_cleanup_trigger(self, memory_limits):
        """Test emergency cleanup trigger at 95% usage."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=0  # No safety margin for this test
        )
        
        # Allocate to 94% - no emergency
        allocation = int(memory_limits["max_memory_bytes"] * 0.94)
        result = monitor.track_allocation(allocation)
        assert result is True
        assert not monitor.should_trigger_emergency_cleanup()
        
        # Allocate 2% more to reach 96% - should trigger emergency
        result = monitor.track_allocation(int(memory_limits["max_memory_bytes"] * 0.02))
        assert result is True
        assert monitor.should_trigger_emergency_cleanup()

    @pytest.mark.unit
    def test_can_allocate_check(self, memory_limits):
        """Test pre-allocation check without actually allocating."""
        monitor = MemoryMonitor(max_memory_bytes=memory_limits["max_memory_bytes"])
        
        # Check if we can allocate 100MB
        size = 100 * 1024**2
        assert monitor.can_allocate(size) is True
        
        # Actually allocate most of the memory
        monitor.track_allocation(int(memory_limits["max_memory_bytes"] * 0.95))
        
        # Now check if we can allocate more - should fail
        assert monitor.can_allocate(size) is False

    @pytest.mark.unit
    def test_reset_memory_tracking(self):
        """Test resetting memory tracking."""
        monitor = MemoryMonitor()
        
        # Allocate some memory
        monitor.track_allocation(100 * 1024**2)
        assert monitor.get_current_usage() > 0
        
        # Reset
        monitor.reset()
        assert monitor.get_current_usage() == 0
        assert monitor.get_pressure_level() == MemoryPressureLevel.NORMAL

    @pytest.mark.unit
    def test_memory_stats(self, memory_limits):
        """Test comprehensive memory statistics."""
        monitor = MemoryMonitor(
            max_memory_bytes=memory_limits["max_memory_bytes"],
            safety_margin_bytes=memory_limits["safety_margin_bytes"]
        )
        
        # Allocate some memory
        allocation = 2 * 1024**3  # 2GB
        monitor.track_allocation(allocation)
        
        stats = monitor.get_memory_stats()
        
        assert stats["current_usage_bytes"] == allocation
        assert stats["max_memory_bytes"] == memory_limits["max_memory_bytes"]
        assert stats["safety_margin_bytes"] == memory_limits["safety_margin_bytes"]
        assert stats["available_bytes"] == (
            memory_limits["max_memory_bytes"] - 
            memory_limits["safety_margin_bytes"] - 
            allocation
        )
        assert stats["usage_percent"] == pytest.approx(50.0, 0.1)
        assert stats["pressure_level"] == MemoryPressureLevel.NORMAL.value

    @pytest.mark.unit
    def test_allocation_history_tracking(self):
        """Test tracking allocation history for debugging."""
        monitor = MemoryMonitor(track_history=True)
        
        # Make several allocations
        monitor.track_allocation(100, tag="chunk_1")
        monitor.track_allocation(200, tag="chunk_2")
        monitor.release_allocation(100, tag="chunk_1")
        
        history = monitor.get_allocation_history()
        assert len(history) == 3
        assert history[0]["action"] == "allocate"
        assert history[0]["size"] == 100
        assert history[0]["tag"] == "chunk_1"
        assert history[2]["action"] == "release"

    @pytest.mark.unit
    def test_concurrent_multiprocess_safety(self):
        """Test memory tracking across multiple processes."""
        # This test uses actual multiprocessing - need to patch the context
        with patch('multiprocessing.get_context') as mock_get_context:
            # Create mock multiprocessing context
            mock_context = MagicMock()
            mock_get_context.return_value = mock_context
            
            # Create shared memory value
            shared_value = MagicMock()
            shared_value.value = 0
            mock_context.Value.return_value = shared_value
            
            # Create lock that supports context manager protocol
            lock = MagicMock()
            lock.__enter__.return_value = lock  # Context manager returns itself
            lock.__exit__.return_value = None   # Context manager exit returns None
            mock_context.Lock.return_value = lock
            
            monitor = MemoryMonitor()
            
            # Simulate multiprocess allocation
            monitor.track_allocation(1000)
            
            # Verify lock was acquired and released
            lock.__enter__.assert_called()
            lock.__exit__.assert_called()

    @pytest.mark.unit
    def test_memory_threshold_callbacks(self):
        """Test callbacks triggered at different memory thresholds."""
        callbacks_triggered = []
        
        def on_warning():
            callbacks_triggered.append("warning")
        
        def on_critical():
            callbacks_triggered.append("critical")
        
        def on_emergency():
            callbacks_triggered.append("emergency")
        
        monitor = MemoryMonitor(
            max_memory_bytes=1024**3,  # 1GB for easier testing
            safety_margin_bytes=0,  # No safety margin for this test
            on_warning=on_warning,
            on_critical=on_critical,
            on_emergency=on_emergency
        )
        
        # Allocate to trigger warning (80%)
        result = monitor.track_allocation(int(1024**3 * 0.81))
        assert result is True
        assert "warning" in callbacks_triggered
        
        # Allocate more to trigger critical (90%)
        result = monitor.track_allocation(int(1024**3 * 0.10))
        assert result is True
        assert "critical" in callbacks_triggered
        
        # Allocate more to trigger emergency (95%)
        result = monitor.track_allocation(int(1024**3 * 0.05))
        assert result is True
        assert "emergency" in callbacks_triggered