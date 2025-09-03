"""Tests for sha_verifier module - SHA256 verification in separate processes."""

import pytest
import asyncio
import multiprocessing as mp
from unittest.mock import MagicMock, patch, AsyncMock
from typing import List, Dict, Any
import hashlib
import time

# This will fail initially - following TDD
from sha_verifier import (
    SHA256Verifier,
    VerificationRequest,
    VerificationResult,
    VerificationStatus,
    ChunkVerificationError
)
from memory_monitor import MemoryMonitor


class TestSHA256Verifier:
    """Test suite for SHA256Verifier class."""

    @pytest.fixture
    def mock_memory_monitor(self):
        """Create a mock memory monitor."""
        monitor = MagicMock(spec=MemoryMonitor)
        monitor.can_allocate.return_value = True
        monitor.track_allocation.return_value = True
        monitor.release_allocation.return_value = None
        monitor.get_available_memory.return_value = 2 * 1024**3  # 2GB available
        return monitor

    @pytest.fixture
    def sample_chunk_data(self):
        """Generate sample chunk data with known SHA256."""
        data = b"This is test data for SHA256 verification" * 1000
        expected_hash = hashlib.sha256(data).hexdigest()
        return data, expected_hash

    @pytest.fixture
    def verifier(self, mock_memory_monitor):
        """Create SHA256Verifier instance."""
        return SHA256Verifier(
            memory_monitor=mock_memory_monitor,
            process_count=2
        )

    @pytest.mark.unit
    def test_initialization(self, mock_memory_monitor):
        """Test SHA256Verifier initialization."""
        verifier = SHA256Verifier(memory_monitor=mock_memory_monitor)
        
        assert verifier.memory_monitor is mock_memory_monitor
        assert verifier.process_count > 0
        assert hasattr(verifier, 'verification_queue')
        assert hasattr(verifier, 'result_queue')
        assert verifier.process_pool is None  # Not started yet

    @pytest.mark.unit
    def test_initialization_with_custom_process_count(self, mock_memory_monitor):
        """Test initialization with custom process count."""
        verifier = SHA256Verifier(
            memory_monitor=mock_memory_monitor,
            process_count=4
        )
        
        assert verifier.process_count == 4

    @pytest.mark.unit
    def test_initialization_validation(self, mock_memory_monitor):
        """Test initialization parameter validation."""
        # Invalid process count
        with pytest.raises(ValueError, match="process_count must be > 0"):
            SHA256Verifier(
                memory_monitor=mock_memory_monitor,
                process_count=0
            )
        
        # Negative process count
        with pytest.raises(ValueError, match="process_count must be > 0"):
            SHA256Verifier(
                memory_monitor=mock_memory_monitor,
                process_count=-1
            )

    @pytest.mark.unit
    def test_verification_request_creation(self):
        """Test VerificationRequest data class."""
        chunk_data = b"test data"
        expected_hash = "abc123"
        chunk_id = "chunk_0"
        
        request = VerificationRequest(
            chunk_data=chunk_data,
            expected_hash=expected_hash,
            chunk_id=chunk_id,
            sequence_number=0
        )
        
        assert request.chunk_data == chunk_data
        assert request.expected_hash == expected_hash
        assert request.chunk_id == chunk_id
        assert request.sequence_number == 0

    @pytest.mark.unit
    def test_verification_result_creation(self):
        """Test VerificationResult data class."""
        result = VerificationResult(
            chunk_id="chunk_0",
            sequence_number=0,
            status=VerificationStatus.SUCCESS,
            actual_hash="def456",
            expected_hash="def456",
            chunk_data=b"verified data",
            verification_time=0.5
        )
        
        assert result.chunk_id == "chunk_0"
        assert result.status == VerificationStatus.SUCCESS
        assert result.is_success() is True
        assert result.verification_time == 0.5

    @pytest.mark.unit
    def test_verification_result_success_check(self):
        """Test verification result success checking."""
        # Success case
        success_result = VerificationResult(
            chunk_id="chunk_0",
            sequence_number=0,
            status=VerificationStatus.SUCCESS,
            actual_hash="abc123",
            expected_hash="abc123",
            chunk_data=b"data"
        )
        assert success_result.is_success() is True
        
        # Failure case
        failure_result = VerificationResult(
            chunk_id="chunk_0",
            sequence_number=0,
            status=VerificationStatus.HASH_MISMATCH,
            actual_hash="abc123",
            expected_hash="def456",
            chunk_data=b"data"
        )
        assert failure_result.is_success() is False

    @pytest.mark.unit
    async def test_start_verification_workers(self, verifier):
        """Test starting verification worker processes."""
        verifier.start_verification_workers()
        
        assert verifier.process_pool is not None
        assert verifier.is_running() is True
        
        # Cleanup
        await verifier.stop_verification_workers()

    @pytest.mark.unit
    async def test_stop_verification_workers(self, verifier):
        """Test stopping verification worker processes."""
        verifier.start_verification_workers()
        assert verifier.is_running() is True
        
        await verifier.stop_verification_workers()
        assert verifier.is_running() is False
        assert verifier.process_pool is None

    @pytest.mark.unit
    async def test_context_manager(self, verifier):
        """Test verifier as context manager."""
        async with verifier:
            assert verifier.is_running() is True
        
        # Should be stopped after context
        assert verifier.is_running() is False

    @pytest.mark.unit
    async def test_verify_chunk_success(self, verifier, sample_chunk_data):
        """Test successful chunk verification."""
        chunk_data, expected_hash = sample_chunk_data
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="test_chunk"
            )
            
            assert isinstance(result, VerificationResult)
            assert result.status == VerificationStatus.SUCCESS
            assert result.actual_hash == expected_hash
            assert result.chunk_data == chunk_data
            assert result.verification_time > 0

    @pytest.mark.unit
    async def test_verify_chunk_hash_mismatch(self, verifier):
        """Test chunk verification with hash mismatch."""
        chunk_data = b"test data"
        # Calculate actual hash first, then use a different one
        actual_hash = hashlib.sha256(chunk_data).hexdigest()
        wrong_hash = "f" * 64  # Definitely wrong hash
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=wrong_hash,
                chunk_id="test_chunk"
            )
            
            assert result.status == VerificationStatus.HASH_MISMATCH
            assert result.actual_hash != result.expected_hash
            assert result.is_success() is False

    @pytest.mark.unit
    async def test_verify_chunk_invalid_hash_format(self, verifier):
        """Test chunk verification with invalid hash format."""
        chunk_data = b"test data"
        invalid_hash = "not_a_hash"
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=invalid_hash,
                chunk_id="test_chunk"
            )
            
            assert result.status == VerificationStatus.INVALID_HASH_FORMAT
            assert result.is_success() is False

    @pytest.mark.unit
    async def test_verify_chunk_empty_data(self, verifier):
        """Test chunk verification with empty data."""
        chunk_data = b""
        # SHA256 of empty string
        expected_hash = hashlib.sha256(b"").hexdigest()
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="empty_chunk"
            )
            
            assert result.status == VerificationStatus.SUCCESS
            assert result.chunk_data == chunk_data

    @pytest.mark.unit
    async def test_verify_chunk_large_data(self, verifier, mock_memory_monitor):
        """Test chunk verification with large data."""
        # Create 10MB of test data
        chunk_data = b"X" * (10 * 1024 * 1024)
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        
        # Mock memory allocation
        mock_memory_monitor.track_allocation.return_value = True
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="large_chunk"
            )
            
            assert result.status == VerificationStatus.SUCCESS
            # Should have tracked memory allocation
            mock_memory_monitor.track_allocation.assert_called()

    @pytest.mark.unit
    async def test_verify_chunk_memory_allocation_failure(self, verifier, mock_memory_monitor):
        """Test chunk verification when memory allocation fails."""
        chunk_data = b"test data"
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        
        # Mock memory allocation failure
        mock_memory_monitor.track_allocation.return_value = False
        
        async with verifier:
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="test_chunk"
            )
            
            assert result.status == VerificationStatus.MEMORY_ERROR
            assert result.is_success() is False

    @pytest.mark.unit
    async def test_verify_chunk_timeout(self, verifier):
        """Test chunk verification with timeout."""
        chunk_data = b"test data"
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        
        async with verifier:
            # Set very short timeout
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="test_chunk",
                timeout=0.001  # 1ms timeout
            )
            
            # Might succeed or timeout depending on system speed
            assert result.status in [VerificationStatus.SUCCESS, VerificationStatus.TIMEOUT]

    @pytest.mark.unit
    async def test_verify_multiple_chunks_concurrent(self, verifier):
        """Test concurrent verification of multiple chunks."""
        chunks = []
        for i in range(5):
            data = f"chunk_{i}_data".encode() * 100
            hash_val = hashlib.sha256(data).hexdigest()
            chunks.append((data, hash_val, f"chunk_{i}"))
        
        async with verifier:
            # Start all verifications concurrently
            tasks = []
            for data, hash_val, chunk_id in chunks:
                task = verifier.verify_chunk_async(data, hash_val, chunk_id)
                tasks.append(task)
            
            results = await asyncio.gather(*tasks)
            
            assert len(results) == 5
            for result in results:
                assert result.status == VerificationStatus.SUCCESS

    @pytest.mark.unit
    async def test_verify_batch_chunks(self, verifier):
        """Test batch verification of chunks."""
        requests = []
        for i in range(3):
            data = f"batch_chunk_{i}".encode() * 50
            hash_val = hashlib.sha256(data).hexdigest()
            request = VerificationRequest(
                chunk_data=data,
                expected_hash=hash_val,
                chunk_id=f"batch_{i}",
                sequence_number=i
            )
            requests.append(request)
        
        async with verifier:
            results = await verifier.verify_batch_async(requests)
            
            assert len(results) == 3
            for result in results:
                assert result.status == VerificationStatus.SUCCESS

    @pytest.mark.unit
    async def test_verify_batch_mixed_results(self, verifier):
        """Test batch verification with mixed success/failure."""
        requests = []
        
        # Good chunk
        data1 = b"good_chunk"
        hash1 = hashlib.sha256(data1).hexdigest()
        requests.append(VerificationRequest(data1, hash1, "good", 0))
        
        # Bad chunk
        data2 = b"bad_chunk"
        hash2 = "f" * 64  # Wrong hash
        requests.append(VerificationRequest(data2, hash2, "bad", 1))
        
        async with verifier:
            results = await verifier.verify_batch_async(requests)
            
            assert len(results) == 2
            assert results[0].status == VerificationStatus.SUCCESS
            assert results[1].status == VerificationStatus.HASH_MISMATCH

    @pytest.mark.unit
    async def test_get_verification_stats(self, verifier, sample_chunk_data):
        """Test getting verification statistics."""
        chunk_data, expected_hash = sample_chunk_data
        
        async with verifier:
            # Perform some verifications
            await verifier.verify_chunk_async(chunk_data, expected_hash, "chunk_1")
            await verifier.verify_chunk_async(chunk_data, "wrong_hash", "chunk_2")
            
            stats = verifier.get_verification_stats()
            
            assert stats["total_verifications"] >= 2
            assert stats["successful_verifications"] >= 1
            assert stats["failed_verifications"] >= 1
            assert "average_verification_time" in stats
            assert "total_bytes_verified" in stats

    @pytest.mark.unit
    def test_calculate_hash_stream(self, verifier):
        """Test streaming hash calculation."""
        data = b"test data for streaming hash"
        expected = hashlib.sha256(data).hexdigest()
        
        # Test streaming calculation
        calculated = verifier._calculate_hash_streaming(data)
        assert calculated == expected

    @pytest.mark.unit
    def test_calculate_hash_stream_large_data(self, verifier):
        """Test streaming hash calculation with large data."""
        # 5MB data
        data = b"X" * (5 * 1024 * 1024)
        expected = hashlib.sha256(data).hexdigest()
        
        calculated = verifier._calculate_hash_streaming(data)
        assert calculated == expected

    @pytest.mark.unit
    def test_validate_hash_format(self, verifier):
        """Test hash format validation."""
        # Valid hashes
        assert verifier._validate_hash_format("a" * 64) is True
        assert verifier._validate_hash_format("0123456789abcdef" * 4) is True
        assert verifier._validate_hash_format("0" * 64) is True  # All zeros valid
        
        # Invalid hashes
        assert verifier._validate_hash_format("short") is False
        assert verifier._validate_hash_format("g" * 64) is False  # Invalid hex
        assert verifier._validate_hash_format("0" * 63) is False  # Too short
        assert verifier._validate_hash_format("0" * 65) is False  # Too long

    @pytest.mark.unit
    async def test_queue_management(self, verifier):
        """Test queue management and cleanup."""
        async with verifier:
            # Queues should exist
            assert verifier.verification_queue is not None
            assert verifier.result_queue is not None
        
        # Should be cleaned up after context

    @pytest.mark.unit
    async def test_process_pool_scaling(self, mock_memory_monitor):
        """Test process pool scaling based on CPU count."""
        # Test with default (CPU count)
        verifier = SHA256Verifier(memory_monitor=mock_memory_monitor)
        assert verifier.process_count == mp.cpu_count()
        
        # Test with explicit count
        verifier2 = SHA256Verifier(
            memory_monitor=mock_memory_monitor,
            process_count=2
        )
        assert verifier2.process_count == 2

    @pytest.mark.unit
    async def test_error_handling_corrupt_data(self, verifier):
        """Test error handling with potentially corrupt data."""
        async with verifier:
            # Test with None data and valid hash format
            result = await verifier.verify_chunk_async(
                chunk_data=None,
                expected_hash="a" * 64,  # Valid hash format
                chunk_id="null_chunk"
            )
            assert result.status == VerificationStatus.PROCESSING_ERROR

    @pytest.mark.unit
    async def test_memory_tracking_integration(self, verifier, mock_memory_monitor):
        """Test integration with memory monitoring."""
        chunk_data = b"test data" * 1000  # Moderate size
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        
        async with verifier:
            await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="tracked_chunk"
            )
            
            # Should have called memory tracking methods
            mock_memory_monitor.track_allocation.assert_called()
            mock_memory_monitor.release_allocation.assert_called()

    @pytest.mark.unit
    async def test_cleanup_on_error(self, verifier):
        """Test cleanup when errors occur during verification."""
        async with verifier:
            # This should handle errors gracefully
            result = await verifier.verify_chunk_async(
                chunk_data=b"test",
                expected_hash="invalid_format",
                chunk_id="error_chunk"
            )
            
            assert result.status == VerificationStatus.INVALID_HASH_FORMAT
        
        # Verifier should be properly cleaned up

    @pytest.mark.unit
    async def test_verification_worker_function(self, sample_chunk_data):
        """Test the verification worker function directly."""
        chunk_data, expected_hash = sample_chunk_data
        
        request = VerificationRequest(
            chunk_data=chunk_data,
            expected_hash=expected_hash,
            chunk_id="worker_test",
            sequence_number=0
        )
        
        # Import the worker function
        from sha_verifier import _verification_worker
        
        result = _verification_worker(request)
        
        assert isinstance(result, VerificationResult)
        assert result.status == VerificationStatus.SUCCESS
        assert result.actual_hash == expected_hash

    @pytest.mark.unit
    async def test_performance_monitoring(self, verifier):
        """Test performance monitoring and timing."""
        chunk_data = b"performance_test" * 1000
        expected_hash = hashlib.sha256(chunk_data).hexdigest()
        
        async with verifier:
            start_time = time.time()
            result = await verifier.verify_chunk_async(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id="perf_test"
            )
            end_time = time.time()
            
            assert result.verification_time > 0
            assert result.verification_time <= (end_time - start_time)

    @pytest.mark.unit
    async def test_concurrent_safety(self, verifier):
        """Test thread/process safety with concurrent operations."""
        async with verifier:
            # Create multiple concurrent verification tasks
            tasks = []
            for i in range(10):
                data = f"concurrent_test_{i}".encode()
                hash_val = hashlib.sha256(data).hexdigest()
                task = verifier.verify_chunk_async(data, hash_val, f"concurrent_{i}")
                tasks.append(task)
            
            # Wait for all to complete
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # All should succeed
            for result in results:
                assert isinstance(result, VerificationResult)
                assert result.status == VerificationStatus.SUCCESS