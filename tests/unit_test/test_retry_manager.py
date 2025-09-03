"""Tests for retry_manager module - handling failures and exponential backoff."""

import pytest
import asyncio
import time
from unittest.mock import MagicMock, patch
from typing import Dict, Any

# This will fail initially - following TDD
from retry_manager import (
    RetryManager,
    RetryDecision,
    FailureInfo,
    FailureType,
    BackoffStrategy,
    RetryPolicy
)


class TestRetryManager:
    """Test suite for RetryManager class."""

    @pytest.fixture
    def retry_config(self):
        """Standard retry configuration for testing."""
        return {
            "max_retries": 3,
            "base_delay": 1.0,
            "max_delay": 60.0,
            "backoff_factor": 2.0,
            "jitter": True
        }

    @pytest.fixture
    def retry_manager(self, retry_config):
        """Create RetryManager instance."""
        return RetryManager(**retry_config)

    @pytest.mark.unit
    def test_initialization_default(self):
        """Test RetryManager initialization with default parameters."""
        manager = RetryManager()
        
        assert manager.max_retries == 3
        assert manager.base_delay == 1.0
        assert manager.max_delay == 60.0
        assert manager.backoff_factor == 2.0
        assert manager.jitter is True
        assert isinstance(manager.backoff_strategy, BackoffStrategy)

    @pytest.mark.unit
    def test_initialization_custom(self, retry_config):
        """Test RetryManager initialization with custom parameters."""
        manager = RetryManager(**retry_config)
        
        assert manager.max_retries == retry_config["max_retries"]
        assert manager.base_delay == retry_config["base_delay"]
        assert manager.max_delay == retry_config["max_delay"]
        assert manager.backoff_factor == retry_config["backoff_factor"]
        assert manager.jitter == retry_config["jitter"]

    @pytest.mark.unit
    def test_initialization_validation(self):
        """Test initialization parameter validation."""
        # Invalid max_retries
        with pytest.raises(ValueError, match="max_retries must be >= 0"):
            RetryManager(max_retries=-1)
        
        # Invalid base_delay
        with pytest.raises(ValueError, match="base_delay must be > 0"):
            RetryManager(base_delay=0)
        
        # Invalid max_delay
        with pytest.raises(ValueError, match="max_delay must be > 0"):
            RetryManager(max_delay=0)
        
        # Invalid backoff_factor
        with pytest.raises(ValueError, match="backoff_factor must be >= 1.0"):
            RetryManager(backoff_factor=0.5)

    @pytest.mark.unit
    def test_failure_info_creation(self):
        """Test FailureInfo data class."""
        failure_info = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.NETWORK_ERROR,
            error_message="Connection timeout",
            timestamp=time.time(),
            retry_count=0
        )
        
        assert failure_info.chunk_id == "chunk_0"
        assert failure_info.failure_type == FailureType.NETWORK_ERROR
        assert failure_info.error_message == "Connection timeout"
        assert failure_info.retry_count == 0

    @pytest.mark.unit
    def test_retry_decision_creation(self):
        """Test RetryDecision data class."""
        decision = RetryDecision(
            should_retry=True,
            delay_seconds=2.5,
            reason="Network error - retry with backoff",
            new_retry_count=1
        )
        
        assert decision.should_retry is True
        assert decision.delay_seconds == 2.5
        assert decision.reason == "Network error - retry with backoff"
        assert decision.new_retry_count == 1

    @pytest.mark.unit
    def test_should_retry_basic(self, retry_manager):
        """Test basic retry decision logic."""
        # First failure - should retry
        failure = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.NETWORK_ERROR,
            error_message="Connection failed",
            retry_count=0
        )
        
        decision = retry_manager.should_retry(failure)
        
        assert decision.should_retry is True
        assert decision.new_retry_count == 1
        assert decision.delay_seconds > 0

    @pytest.mark.unit
    def test_should_retry_max_retries_exceeded(self, retry_manager):
        """Test retry decision when max retries exceeded."""
        # Already at max retries
        failure = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.NETWORK_ERROR,
            error_message="Connection failed",
            retry_count=3  # At max retries
        )
        
        decision = retry_manager.should_retry(failure)
        
        assert decision.should_retry is False
        assert "maximum retries" in decision.reason.lower()

    @pytest.mark.unit
    def test_should_retry_permanent_failure(self, retry_manager):
        """Test retry decision for permanent failures."""
        # Permanent failure - should not retry
        failure = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.PERMANENT_ERROR,
            error_message="404 Not Found",
            retry_count=0
        )
        
        decision = retry_manager.should_retry(failure)
        
        assert decision.should_retry is False
        assert "permanent" in decision.reason.lower()

    @pytest.mark.unit
    def test_should_retry_authentication_failure(self, retry_manager):
        """Test retry decision for authentication failures."""
        # Authentication failure - should not retry
        failure = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.AUTHENTICATION_ERROR,
            error_message="401 Unauthorized",
            retry_count=0
        )
        
        decision = retry_manager.should_retry(failure)
        
        assert decision.should_retry is False
        assert "authentication" in decision.reason.lower()

    @pytest.mark.unit
    def test_calculate_backoff_delay_exponential(self):
        """Test exponential backoff delay calculation."""
        # Create manager without jitter for predictable results
        retry_manager = RetryManager(jitter=False)
        
        # Test different retry counts
        delay_0 = retry_manager.calculate_backoff_delay(0)
        delay_1 = retry_manager.calculate_backoff_delay(1)
        delay_2 = retry_manager.calculate_backoff_delay(2)
        
        # Should be exponentially increasing
        assert delay_0 == retry_manager.base_delay  # 1.0
        assert delay_1 == retry_manager.base_delay * retry_manager.backoff_factor  # 2.0
        assert delay_2 == retry_manager.base_delay * (retry_manager.backoff_factor ** 2)  # 4.0

    @pytest.mark.unit
    def test_calculate_backoff_delay_max_limit(self):
        """Test backoff delay respects maximum limit."""
        # Create manager without jitter for predictable results
        retry_manager = RetryManager(jitter=False)
        
        # High retry count should be capped at max_delay
        high_retry_count = 10
        delay = retry_manager.calculate_backoff_delay(high_retry_count)
        
        assert delay <= retry_manager.max_delay

    @pytest.mark.unit
    def test_calculate_backoff_delay_with_jitter(self, retry_manager):
        """Test backoff delay with jitter."""
        retry_manager.jitter = True
        
        # Multiple calculations should give different results due to jitter
        delays = [retry_manager.calculate_backoff_delay(1) for _ in range(10)]
        
        # Should have some variation (not all identical)
        assert len(set(delays)) > 1
        
        # All delays should be reasonable (within bounds)
        expected_base = retry_manager.base_delay * retry_manager.backoff_factor
        for delay in delays:
            assert delay > 0
            assert delay <= expected_base * 1.1  # Jitter adds up to 10%

    @pytest.mark.unit
    def test_calculate_backoff_delay_without_jitter(self, retry_manager):
        """Test backoff delay without jitter."""
        retry_manager.jitter = False
        
        # Multiple calculations should give identical results
        delays = [retry_manager.calculate_backoff_delay(1) for _ in range(5)]
        
        # All delays should be identical
        assert all(d == delays[0] for d in delays)

    @pytest.mark.unit
    def test_record_failure(self, retry_manager):
        """Test recording failures."""
        chunk_id = "chunk_0"
        error = Exception("Network timeout")
        
        retry_manager.record_failure(chunk_id, FailureType.NETWORK_ERROR, str(error))
        
        # Should have recorded the failure
        assert chunk_id in retry_manager.failure_history
        failures = retry_manager.failure_history[chunk_id]
        assert len(failures) == 1
        assert failures[0].failure_type == FailureType.NETWORK_ERROR
        assert failures[0].error_message == "Network timeout"

    @pytest.mark.unit
    def test_record_multiple_failures(self, retry_manager):
        """Test recording multiple failures for same chunk."""
        chunk_id = "chunk_0"
        
        # Record multiple failures
        retry_manager.record_failure(chunk_id, FailureType.NETWORK_ERROR, "First failure")
        retry_manager.record_failure(chunk_id, FailureType.TIMEOUT_ERROR, "Second failure")
        
        failures = retry_manager.failure_history[chunk_id]
        assert len(failures) == 2
        assert failures[0].failure_type == FailureType.NETWORK_ERROR
        assert failures[1].failure_type == FailureType.TIMEOUT_ERROR

    @pytest.mark.unit
    def test_get_current_retry_count(self, retry_manager):
        """Test getting current retry count for chunk."""
        chunk_id = "chunk_0"
        
        # Initially should be 0
        assert retry_manager.get_current_retry_count(chunk_id) == 0
        
        # After recording failures
        retry_manager.record_failure(chunk_id, FailureType.NETWORK_ERROR, "Error 1")
        assert retry_manager.get_current_retry_count(chunk_id) == 1
        
        retry_manager.record_failure(chunk_id, FailureType.TIMEOUT_ERROR, "Error 2")
        assert retry_manager.get_current_retry_count(chunk_id) == 2

    @pytest.mark.unit
    def test_get_failure_history(self, retry_manager):
        """Test getting failure history for chunk."""
        chunk_id = "chunk_0"
        
        # Initially should be empty
        history = retry_manager.get_failure_history(chunk_id)
        assert history == []
        
        # After recording failures
        retry_manager.record_failure(chunk_id, FailureType.NETWORK_ERROR, "Error 1")
        history = retry_manager.get_failure_history(chunk_id)
        assert len(history) == 1
        assert history[0].error_message == "Error 1"

    @pytest.mark.unit
    def test_mark_success(self, retry_manager):
        """Test marking chunk as successful."""
        chunk_id = "chunk_0"
        
        # Record some failures first
        retry_manager.record_failure(chunk_id, FailureType.NETWORK_ERROR, "Error")
        assert retry_manager.get_current_retry_count(chunk_id) == 1
        
        # Mark as successful
        retry_manager.mark_success(chunk_id)
        
        # Should be in successful chunks
        assert chunk_id in retry_manager.successful_chunks
        # Failure history should be preserved for statistics
        assert chunk_id in retry_manager.failure_history

    @pytest.mark.unit
    def test_mark_permanent_failure(self, retry_manager):
        """Test marking chunk as permanently failed."""
        chunk_id = "chunk_0"
        reason = "Corrupted data"
        
        retry_manager.mark_permanent_failure(chunk_id, reason)
        
        # Should be in permanent failures
        assert chunk_id in retry_manager.permanent_failures
        assert retry_manager.permanent_failures[chunk_id] == reason
        
        # Future retry attempts should be denied
        failure = FailureInfo(
            chunk_id=chunk_id,
            failure_type=FailureType.NETWORK_ERROR,
            error_message="Some error",
            retry_count=0
        )
        decision = retry_manager.should_retry(failure)
        assert decision.should_retry is False

    @pytest.mark.unit
    def test_is_permanently_failed(self, retry_manager):
        """Test checking if chunk is permanently failed."""
        chunk_id = "chunk_0"
        
        # Initially should not be permanently failed
        assert not retry_manager.is_permanently_failed(chunk_id)
        
        # After marking as permanent failure
        retry_manager.mark_permanent_failure(chunk_id, "Bad data")
        assert retry_manager.is_permanently_failed(chunk_id)

    @pytest.mark.unit
    def test_get_retry_statistics(self, retry_manager):
        """Test getting retry statistics."""
        # Record various outcomes
        retry_manager.record_failure("chunk_0", FailureType.NETWORK_ERROR, "Error")
        retry_manager.record_failure("chunk_1", FailureType.TIMEOUT_ERROR, "Timeout")
        retry_manager.record_failure("chunk_1", FailureType.NETWORK_ERROR, "Error 2")
        retry_manager.mark_success("chunk_0")
        retry_manager.mark_permanent_failure("chunk_2", "Corrupted")
        
        stats = retry_manager.get_retry_statistics()
        
        assert stats["total_chunks"] == 3
        assert stats["successful_chunks"] == 1
        assert stats["failed_chunks"] == 1  # chunk_1 still failing
        assert stats["permanent_failures"] == 1
        assert stats["total_failures"] == 3
        assert "failure_types" in stats
        assert stats["failure_types"][FailureType.NETWORK_ERROR.value] == 2
        assert stats["failure_types"][FailureType.TIMEOUT_ERROR.value] == 1

    @pytest.mark.unit
    def test_reset_statistics(self, retry_manager):
        """Test resetting retry statistics."""
        # Record some data
        retry_manager.record_failure("chunk_0", FailureType.NETWORK_ERROR, "Error")
        retry_manager.mark_success("chunk_0")
        
        # Verify data exists
        stats = retry_manager.get_retry_statistics()
        assert stats["total_chunks"] > 0
        
        # Reset and verify cleanup
        retry_manager.reset_statistics()
        stats = retry_manager.get_retry_statistics()
        assert stats["total_chunks"] == 0
        assert stats["successful_chunks"] == 0
        assert stats["failed_chunks"] == 0

    @pytest.mark.unit
    def test_retry_policy_integration(self):
        """Test integration with custom retry policies."""
        # Custom policy that only allows 1 retry for network errors
        custom_policy = RetryPolicy(
            max_retries_by_type={
                FailureType.NETWORK_ERROR: 1,
                FailureType.TIMEOUT_ERROR: 3
            },
            permanent_failure_types={FailureType.AUTHENTICATION_ERROR}
        )
        
        manager = RetryManager(max_retries=3, retry_policy=custom_policy)
        
        # Network error should be limited to 1 retry
        failure = FailureInfo(
            chunk_id="chunk_0",
            failure_type=FailureType.NETWORK_ERROR,
            error_message="Connection failed",
            retry_count=1  # Already at max for this type
        )
        
        decision = manager.should_retry(failure)
        assert decision.should_retry is False
        
        # Timeout error should still allow retries
        failure = FailureInfo(
            chunk_id="chunk_1",
            failure_type=FailureType.TIMEOUT_ERROR,
            error_message="Request timeout",
            retry_count=1
        )
        
        decision = manager.should_retry(failure)
        assert decision.should_retry is True

    @pytest.mark.unit
    @pytest.mark.real_timing
    async def test_wait_for_retry(self, retry_manager):
        """Test asynchronous retry waiting."""
        start_time = time.time()
        
        # Wait for a short delay
        await retry_manager.wait_for_retry(0.1)
        
        elapsed = time.time() - start_time
        assert elapsed >= 0.1
        assert elapsed < 0.2  # Should not be too much longer

    @pytest.mark.unit
    async def test_wait_for_retry_with_cancellation(self, retry_manager):
        """Test retry waiting with cancellation."""
        # Create a task that waits longer
        task = asyncio.create_task(retry_manager.wait_for_retry(5.0))
        
        # Cancel it quickly
        await asyncio.sleep(0.01)
        task.cancel()
        
        # Should raise CancelledError
        with pytest.raises(asyncio.CancelledError):
            await task

    @pytest.mark.unit
    def test_backoff_strategy_linear(self):
        """Test linear backoff strategy."""
        strategy = BackoffStrategy.LINEAR
        manager = RetryManager(backoff_strategy=strategy, jitter=False)
        
        # Linear should increase by base_delay each time
        assert manager.calculate_backoff_delay(0) == 1.0
        assert manager.calculate_backoff_delay(1) == 2.0
        assert manager.calculate_backoff_delay(2) == 3.0

    @pytest.mark.unit
    def test_backoff_strategy_exponential(self):
        """Test exponential backoff strategy."""
        strategy = BackoffStrategy.EXPONENTIAL
        manager = RetryManager(backoff_strategy=strategy, backoff_factor=2.0, jitter=False)
        
        # Exponential should multiply by factor each time
        assert manager.calculate_backoff_delay(0) == 1.0
        assert manager.calculate_backoff_delay(1) == 2.0
        assert manager.calculate_backoff_delay(2) == 4.0

    @pytest.mark.unit
    def test_backoff_strategy_fixed(self):
        """Test fixed backoff strategy."""
        strategy = BackoffStrategy.FIXED
        manager = RetryManager(backoff_strategy=strategy, jitter=False)
        
        # Fixed should always return base_delay
        assert manager.calculate_backoff_delay(0) == 1.0
        assert manager.calculate_backoff_delay(1) == 1.0
        assert manager.calculate_backoff_delay(5) == 1.0

    @pytest.mark.unit
    def test_failure_type_classification(self, retry_manager):
        """Test automatic failure type classification."""
        # Test different error types
        test_cases = [
            ("Connection timeout", FailureType.TIMEOUT_ERROR),
            ("404 Not Found", FailureType.NOT_FOUND_ERROR),
            ("401 Unauthorized", FailureType.AUTHENTICATION_ERROR),
            ("500 Internal Server Error", FailureType.SERVER_ERROR),
            ("Connection refused", FailureType.NETWORK_ERROR),
            ("Hash mismatch", FailureType.VALIDATION_ERROR),
        ]
        
        for error_message, expected_type in test_cases:
            classified_type = retry_manager.classify_failure_type(error_message)
            assert classified_type == expected_type

    @pytest.mark.unit
    def test_chunk_timeout_tracking(self, retry_manager):
        """Test tracking of chunk-specific timeouts."""
        chunk_id = "slow_chunk"
        
        # Record timeout failures
        retry_manager.record_failure(chunk_id, FailureType.TIMEOUT_ERROR, "Read timeout")
        retry_manager.record_failure(chunk_id, FailureType.TIMEOUT_ERROR, "Connect timeout")
        
        # Should suggest longer timeout
        suggested_timeout = retry_manager.get_suggested_timeout(chunk_id)
        default_timeout = retry_manager.get_suggested_timeout("new_chunk")
        
        assert suggested_timeout > default_timeout

    @pytest.mark.unit
    def test_memory_pressure_backoff(self, retry_manager):
        """Test backoff adjustment under memory pressure."""
        from retry_manager import FailureInfo, FailureType
        
        # Create test failure
        failure = FailureInfo(
            chunk_id="test_chunk",
            failure_type=FailureType.NETWORK_ERROR,
            retry_count=1,
            timestamp=time.time(),
            error_message="Network error"
        )
        
        # Disable jitter for deterministic testing
        original_jitter = retry_manager.jitter
        retry_manager.jitter = False
        
        try:
            # Test normal conditions
            retry_manager.set_memory_pressure(False)
            decision_normal = retry_manager.should_retry(failure)
            
            # Test under memory pressure
            retry_manager.set_memory_pressure(True)
            decision_pressure = retry_manager.should_retry(failure)
            
            # Under pressure, delay should be increased (1.5x multiplier in implementation)
            assert decision_pressure.delay_seconds > decision_normal.delay_seconds
            
        finally:
            # Restore original jitter setting
            retry_manager.jitter = original_jitter

    @pytest.mark.unit
    def test_concurrent_chunk_failure_tracking(self, retry_manager):
        """Test thread-safe failure tracking."""
        import threading
        import concurrent.futures
        
        def record_failures(chunk_prefix):
            for i in range(10):
                chunk_id = f"{chunk_prefix}_{i}"
                retry_manager.record_failure(
                    chunk_id, 
                    FailureType.NETWORK_ERROR, 
                    f"Error for {chunk_id}"
                )
        
        # Run concurrent failure recording
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
            futures = [
                executor.submit(record_failures, f"thread_{i}") 
                for i in range(3)
            ]
            concurrent.futures.wait(futures)
        
        # Should have recorded all failures without corruption
        stats = retry_manager.get_retry_statistics()
        assert stats["total_failures"] == 30  # 3 threads * 10 failures each
        assert stats["total_chunks"] == 30