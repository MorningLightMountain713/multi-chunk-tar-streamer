"""
Comprehensive tests for ChunkAssemblyQueue component.

Tests sequential chunk ordering, out-of-order buffering, memory integration,
and tar processor coordination following TDD methodology.
"""

import asyncio
import pytest
from unittest.mock import Mock, MagicMock, AsyncMock, call
from dataclasses import dataclass
from enum import Enum
from typing import Optional, Dict, List, Callable, Any
import time

# Import components that will be used by ChunkAssemblyQueue
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from chunk_assembly_queue import (
    ChunkAssemblyQueue, 
    ChunkData, 
    ChunkStatus, 
    AssemblyQueueConfig, 
    QueueStats
)


# Test fixtures
@pytest.fixture
def memory_monitor():
    """Create a mock memory monitor for testing.""" 
    monitor = Mock(spec=MemoryMonitor)
    monitor.track_allocation.return_value = True
    monitor.release_allocation.return_value = None
    monitor.get_usage_percent.return_value = 50.0
    monitor.get_pressure_level.return_value = MemoryPressureLevel.NORMAL
    return monitor


@pytest.fixture
def basic_config():
    """Create basic configuration for testing."""
    return AssemblyQueueConfig(
        max_buffer_size=5,
        memory_warning_threshold=0.7,
        memory_critical_threshold=0.85,
        processing_timeout_seconds=10.0,
        max_out_of_order_chunks=3
    )


@pytest.fixture
def tar_processor_callback():
    """Create mock tar processor callback."""
    callback = AsyncMock()
    callback.return_value = True
    return callback


@pytest.fixture
async def assembly_queue(basic_config, memory_monitor, tar_processor_callback):
    """Create assembly queue instance for testing."""
    queue = ChunkAssemblyQueue(basic_config, memory_monitor, tar_processor_callback)
    await queue.initialize(10)  # 10 total chunks
    return queue


# Configuration Tests
class TestAssemblyQueueConfig:
    """Test assembly queue configuration validation."""
    
    def test_valid_config_creation(self):
        """Test creating valid configuration."""
        config = AssemblyQueueConfig(
            max_buffer_size=10,
            memory_warning_threshold=0.8,
            memory_critical_threshold=0.9,
            processing_timeout_seconds=30.0,
            max_out_of_order_chunks=5
        )
        
        assert config.max_buffer_size == 10
        assert config.memory_warning_threshold == 0.8
        assert config.memory_critical_threshold == 0.9
        assert config.processing_timeout_seconds == 30.0
        assert config.max_out_of_order_chunks == 5
    
    def test_invalid_buffer_size(self):
        """Test validation of invalid buffer size."""
        with pytest.raises(ValueError, match="max_buffer_size must be positive"):
            AssemblyQueueConfig(max_buffer_size=0)
    
    def test_invalid_memory_thresholds(self):
        """Test validation of memory threshold ranges."""
        with pytest.raises(ValueError, match="memory_warning_threshold must be between 0 and 1"):
            AssemblyQueueConfig(memory_warning_threshold=1.5)
            
        with pytest.raises(ValueError, match="memory_critical_threshold must be between 0 and 1"):
            AssemblyQueueConfig(memory_critical_threshold=-0.1)
    
    def test_threshold_ordering(self):
        """Test that warning threshold is less than critical threshold."""
        with pytest.raises(ValueError, match="memory_warning_threshold must be less than memory_critical_threshold"):
            AssemblyQueueConfig(
                memory_warning_threshold=0.9,
                memory_critical_threshold=0.8
            )
    
    def test_invalid_timeout(self):
        """Test validation of processing timeout."""
        with pytest.raises(ValueError, match="processing_timeout_seconds must be positive"):
            AssemblyQueueConfig(processing_timeout_seconds=-1.0)
    
    def test_invalid_out_of_order_limit(self):
        """Test validation of out-of-order chunk limit."""
        with pytest.raises(ValueError, match="max_out_of_order_chunks must be non-negative"):
            AssemblyQueueConfig(max_out_of_order_chunks=-1)


# Chunk Data Tests  
class TestChunkData:
    """Test chunk data container."""
    
    def test_chunk_data_creation(self):
        """Test creating chunk data."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"test data",
            sha256_hash="abc123",
            size_bytes=9
        )
        
        assert chunk.chunk_id == 0
        assert chunk.data == b"test data"
        assert chunk.sha256_hash == "abc123"
        assert chunk.size_bytes == 9
        assert chunk.is_verified is False
    
    def test_chunk_data_verification(self):
        """Test chunk verification flag."""
        chunk = ChunkData(
            chunk_id=1,
            data=b"verified data", 
            sha256_hash="def456",
            size_bytes=13,
            is_verified=True
        )
        
        assert chunk.is_verified is True


# Queue Statistics Tests
class TestQueueStats:
    """Test queue statistics calculation."""
    
    def test_progress_calculation(self):
        """Test progress percentage calculation."""
        stats = QueueStats(
            total_chunks=10,
            pending_chunks=2,
            ready_chunks=3,
            processing_chunks=1,
            completed_chunks=4,
            failed_chunks=0,
            out_of_order_chunks=1,
            memory_usage_bytes=1024,
            next_expected_chunk=4
        )
        
        assert stats.progress_percent == 40.0
    
    def test_progress_with_zero_chunks(self):
        """Test progress calculation with zero total chunks."""
        stats = QueueStats(
            total_chunks=0,
            pending_chunks=0,
            ready_chunks=0,
            processing_chunks=0,
            completed_chunks=0,
            failed_chunks=0,
            out_of_order_chunks=0,
            memory_usage_bytes=0,
            next_expected_chunk=0
        )
        
        assert stats.progress_percent == 0.0
    
    def test_completion_detection(self):
        """Test completion detection."""
        complete_stats = QueueStats(
            total_chunks=5,
            pending_chunks=0,
            ready_chunks=0,
            processing_chunks=0,
            completed_chunks=5,
            failed_chunks=0,
            out_of_order_chunks=0,
            memory_usage_bytes=0,
            next_expected_chunk=5
        )
        
        incomplete_stats = QueueStats(
            total_chunks=5,
            pending_chunks=1,
            ready_chunks=0,
            processing_chunks=0,
            completed_chunks=4,
            failed_chunks=0,
            out_of_order_chunks=0,
            memory_usage_bytes=1024,
            next_expected_chunk=4
        )
        
        failed_stats = QueueStats(
            total_chunks=5,
            pending_chunks=0,
            ready_chunks=0,
            processing_chunks=0,
            completed_chunks=4,
            failed_chunks=1,
            out_of_order_chunks=0,
            memory_usage_bytes=512,
            next_expected_chunk=4
        )
        
        assert complete_stats.is_complete is True
        assert incomplete_stats.is_complete is False
        assert failed_stats.is_complete is False


# Initialization Tests
class TestAssemblyQueueInitialization:
    """Test assembly queue initialization."""
    
    @pytest.mark.asyncio
    async def test_queue_initialization(self, basic_config, memory_monitor):
        """Test basic queue initialization."""
        queue = ChunkAssemblyQueue(basic_config, memory_monitor)
        
        result = await queue.initialize(10)
        
        assert result is True
        stats = queue.get_stats()
        assert stats.total_chunks == 10
        assert stats.next_expected_chunk == 0
    
    @pytest.mark.asyncio
    async def test_initialization_with_zero_chunks(self, basic_config, memory_monitor):
        """Test initialization with zero chunks."""
        queue = ChunkAssemblyQueue(basic_config, memory_monitor)
        
        result = await queue.initialize(0)
        
        assert result is True
        stats = queue.get_stats()
        assert stats.total_chunks == 0
        assert stats.is_complete is True
    
    @pytest.mark.asyncio
    async def test_multiple_initialization_calls(self, basic_config, memory_monitor):
        """Test multiple initialization calls."""
        queue = ChunkAssemblyQueue(basic_config, memory_monitor)
        
        await queue.initialize(5)
        result = await queue.initialize(10)  # Should update
        
        assert result is True
        stats = queue.get_stats()
        assert stats.total_chunks == 10


# Chunk Addition Tests
class TestChunkAddition:
    """Test adding chunks to the assembly queue."""
    
    @pytest.mark.asyncio
    async def test_add_sequential_chunk(self, assembly_queue, memory_monitor):
        """Test adding the next expected sequential chunk."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"first chunk data",
            sha256_hash="hash0",
            size_bytes=16,
            is_verified=True
        )
        
        result = await assembly_queue.add_chunk(chunk)
        
        assert result is True
        # Memory is now tracked by download manager, not assembly queue
        memory_monitor.track_allocation.assert_not_called()
        
        stats = assembly_queue.get_stats()
        assert stats.ready_chunks == 1
        assert stats.next_expected_chunk == 0  # Still expecting chunk 0 to be processed
    
    @pytest.mark.asyncio
    async def test_add_out_of_order_chunk(self, assembly_queue, memory_monitor):
        """Test adding chunk out of sequence order."""
        chunk = ChunkData(
            chunk_id=2,  # Skip chunk 1
            data=b"third chunk data",
            sha256_hash="hash2", 
            size_bytes=16,
            is_verified=True
        )
        
        result = await assembly_queue.add_chunk(chunk)
        
        assert result is True
        # Memory is now tracked by download manager, not assembly queue
        memory_monitor.track_allocation.assert_not_called()
        
        stats = assembly_queue.get_stats()
        assert stats.out_of_order_chunks == 1
        assert stats.ready_chunks == 0  # Not ready since chunk 0,1 missing
        assert stats.next_expected_chunk == 0
    
    @pytest.mark.asyncio
    async def test_add_unverified_chunk(self, assembly_queue):
        """Test adding unverified chunk."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"unverified data",
            sha256_hash="hash0",
            size_bytes=15,
            is_verified=False  # Not verified
        )
        
        result = await assembly_queue.add_chunk(chunk)
        
        assert result is False  # Should reject unverified chunks
        
        stats = assembly_queue.get_stats()
        assert stats.ready_chunks == 0
    
    @pytest.mark.asyncio
    async def test_add_duplicate_chunk(self, assembly_queue):
        """Test adding duplicate chunk ID."""
        chunk1 = ChunkData(
            chunk_id=0,
            data=b"first data",
            sha256_hash="hash0",
            size_bytes=10,
            is_verified=True
        )
        
        chunk2 = ChunkData(
            chunk_id=0,  # Duplicate ID
            data=b"second data",
            sha256_hash="hash0_v2",
            size_bytes=11,
            is_verified=True
        )
        
        result1 = await assembly_queue.add_chunk(chunk1)
        result2 = await assembly_queue.add_chunk(chunk2)
        
        assert result1 is True
        assert result2 is False  # Should reject duplicate
    
    @pytest.mark.asyncio
    async def test_shutdown_constraint_failure(self, assembly_queue, memory_monitor):
        """Test handling constraint failure when queue is shutdown."""
        # Shutdown the queue to trigger constraint failure
        assembly_queue._shutdown_event.set()
        
        chunk = ChunkData(
            chunk_id=0,
            data=b"chunk data",
            sha256_hash="hash0",
            size_bytes=1024,
            is_verified=True
        )
        
        result = await assembly_queue.add_chunk(chunk)
        
        assert result is False
        
        stats = assembly_queue.get_stats()
        assert stats.ready_chunks == 0
    
    @pytest.mark.asyncio
    async def test_exceed_out_of_order_limit(self, assembly_queue):
        """Test exceeding maximum out-of-order chunks."""
        # Add chunks beyond the out-of-order limit (config has max_out_of_order_chunks=3)
        for i in range(4, 8):  # Skip chunks 0,1,2,3 and add 4,5,6,7
            chunk = ChunkData(
                chunk_id=i,
                data=f"chunk {i} data".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=10,
                is_verified=True
            )
            
            result = await assembly_queue.add_chunk(chunk)
            
            if i < 7:  # First 3 should succeed
                assert result is True
            else:  # 4th should fail (exceed limit)
                assert result is False


# Chunk Retrieval Tests
class TestChunkRetrieval:
    """Test getting next chunks for processing."""
    
    @pytest.mark.asyncio
    async def test_get_next_sequential_chunk(self, assembly_queue):
        """Test getting next chunk in sequence."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"first chunk",
            sha256_hash="hash0", 
            size_bytes=11,
            is_verified=True
        )
        
        await assembly_queue.add_chunk(chunk)
        
        next_chunk = await assembly_queue.get_next_chunk()
        
        assert next_chunk is not None
        assert next_chunk.chunk_id == 0
        assert next_chunk.data == b"first chunk"
    
    @pytest.mark.asyncio
    async def test_get_next_chunk_when_none_ready(self, assembly_queue):
        """Test getting next chunk when none are ready."""
        # Add out-of-order chunk (chunk 2, but expecting chunk 0)
        chunk = ChunkData(
            chunk_id=2,
            data=b"third chunk",
            sha256_hash="hash2",
            size_bytes=11,
            is_verified=True
        )
        
        await assembly_queue.add_chunk(chunk)
        
        next_chunk = await assembly_queue.get_next_chunk()
        
        assert next_chunk is None  # No sequential chunk available
    
    @pytest.mark.asyncio
    async def test_sequential_chunk_retrieval(self, assembly_queue):
        """Test retrieving multiple chunks in order."""
        # Add chunks 0, 1, 2
        for i in range(3):
            chunk = ChunkData(
                chunk_id=i,
                data=f"chunk {i} data".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=12,
                is_verified=True
            )
            await assembly_queue.add_chunk(chunk)
        
        # Retrieve chunks sequentially
        for expected_id in range(3):
            chunk = await assembly_queue.get_next_chunk()
            assert chunk is not None
            assert chunk.chunk_id == expected_id


# Chunk Status Management Tests
class TestChunkStatusManagement:
    """Test chunk status tracking and management."""
    
    @pytest.mark.asyncio
    async def test_mark_chunk_processing(self, assembly_queue):
        """Test marking chunk as processing."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"processing chunk",
            sha256_hash="hash0",
            size_bytes=16,
            is_verified=True
        )
        
        await assembly_queue.add_chunk(chunk)
        
        result = await assembly_queue.mark_chunk_processing(0)
        
        assert result is True
        
        stats = assembly_queue.get_stats()
        assert stats.processing_chunks == 1
        assert stats.ready_chunks == 0
    
    @pytest.mark.asyncio
    async def test_mark_nonexistent_chunk_processing(self, assembly_queue):
        """Test marking non-existent chunk as processing."""
        result = await assembly_queue.mark_chunk_processing(99)
        
        assert result is False
    
    @pytest.mark.asyncio
    async def test_mark_chunk_completed(self, assembly_queue, memory_monitor):
        """Test marking chunk as completed."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"completed chunk",
            sha256_hash="hash0",
            size_bytes=15,
            is_verified=True
        )
        
        await assembly_queue.add_chunk(chunk)
        await assembly_queue.mark_chunk_processing(0)
        
        result = await assembly_queue.mark_chunk_completed(0)
        
        assert result is True
        # Memory release is no longer handled by assembly queue
        memory_monitor.release_allocation.assert_not_called()
        
        stats = assembly_queue.get_stats()
        assert stats.completed_chunks == 1
        assert stats.processing_chunks == 0
        assert stats.next_expected_chunk == 1  # Advance to next
    
    @pytest.mark.asyncio
    async def test_mark_chunk_failed(self, assembly_queue):
        """Test marking chunk as failed."""
        chunk = ChunkData(
            chunk_id=0,
            data=b"failed chunk", 
            sha256_hash="hash0",
            size_bytes=12,
            is_verified=True
        )
        
        await assembly_queue.add_chunk(chunk)
        await assembly_queue.mark_chunk_processing(0)
        
        result = await assembly_queue.mark_chunk_failed(0, "Processing error")
        
        assert result is True
        
        stats = assembly_queue.get_stats()
        assert stats.failed_chunks == 1
        assert stats.processing_chunks == 0


# Batch Processing Tests
class TestBatchProcessing:
    """Test processing multiple ready chunks."""
    
    @pytest.mark.asyncio
    async def test_process_ready_chunks(self, assembly_queue, tar_processor_callback):
        """Test processing all ready chunks in sequence.""" 
        # Add chunks 0, 1, 2
        for i in range(3):
            chunk = ChunkData(
                chunk_id=i,
                data=f"chunk {i}".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=7,
                is_verified=True
            )
            await assembly_queue.add_chunk(chunk)
        
        processed_count = await assembly_queue.process_ready_chunks()
        
        assert processed_count == 3
        assert tar_processor_callback.call_count == 3
        
        stats = assembly_queue.get_stats()
        assert stats.completed_chunks == 3
        assert stats.next_expected_chunk == 3
    
    @pytest.mark.asyncio
    async def test_process_with_gaps(self, assembly_queue, tar_processor_callback):
        """Test processing stops at gaps in sequence."""
        # Add chunks 0 and 2 (skip 1)
        for chunk_id in [0, 2]:
            chunk = ChunkData(
                chunk_id=chunk_id,
                data=f"chunk {chunk_id}".encode(),
                sha256_hash=f"hash{chunk_id}",
                size_bytes=7,
                is_verified=True
            )
            await assembly_queue.add_chunk(chunk)
        
        processed_count = await assembly_queue.process_ready_chunks()
        
        assert processed_count == 1  # Only chunk 0 processed
        assert tar_processor_callback.call_count == 1
        
        stats = assembly_queue.get_stats()
        assert stats.completed_chunks == 1
        assert stats.out_of_order_chunks == 1  # Chunk 2 still out of order
    
    @pytest.mark.asyncio
    async def test_process_with_tar_processor_failure(self, assembly_queue, tar_processor_callback):
        """Test handling tar processor failure."""
        tar_processor_callback.return_value = False  # Simulate failure
        
        chunk = ChunkData(
            chunk_id=0,
            data=b"failing chunk",
            sha256_hash="hash0",
            size_bytes=13,
            is_verified=True
        )
        await assembly_queue.add_chunk(chunk)
        
        processed_count = await assembly_queue.process_ready_chunks()
        
        assert processed_count == 0  # No successful processing
        
        stats = assembly_queue.get_stats()
        assert stats.failed_chunks == 1
        assert stats.completed_chunks == 0


# Memory Management Tests
class TestMemoryManagement:
    """Test memory constraint handling."""
    
    @pytest.mark.asyncio
    async def test_memory_pressure_response(self, basic_config, memory_monitor):
        """Test response to memory pressure."""
        memory_monitor.get_usage_percent.return_value = 85.0  # Critical level
        memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.CRITICAL
        
        queue = ChunkAssemblyQueue(basic_config, memory_monitor)
        await queue.initialize(10)
        
        # Should reject new chunks under critical memory pressure
        chunk = ChunkData(
            chunk_id=0,
            data=b"large chunk",
            sha256_hash="hash0",
            size_bytes=1024 * 1024,  # 1MB
            is_verified=True
        )
        
        can_accept = queue.can_accept_chunk(0, 1024 * 1024)
        
        assert can_accept is False
    
    @pytest.mark.asyncio
    async def test_memory_usage_tracking(self, assembly_queue, memory_monitor):
        """Test memory usage is properly tracked."""
        chunks = []
        total_size = 0
        
        for i in range(3):
            size = 100 + i * 50  # Variable sizes
            chunk = ChunkData(
                chunk_id=i,
                data=b"x" * size,
                sha256_hash=f"hash{i}",
                size_bytes=size,
                is_verified=True
            )
            chunks.append(chunk)
            total_size += size
            await assembly_queue.add_chunk(chunk)
        
        stats = assembly_queue.get_stats()
        # Assembly queue no longer allocates memory (done by download manager)
        assert stats.memory_usage_bytes == 0
        
        # Process and complete chunks
        await assembly_queue.process_ready_chunks()
        
        # Memory release is no longer handled by assembly queue
        memory_monitor.release_allocation.assert_not_called()


# Capacity and Limits Tests  
class TestCapacityAndLimits:
    """Test queue capacity and limit enforcement."""
    
    def test_can_accept_chunk_normal_conditions(self, assembly_queue):
        """Test accepting chunks under normal conditions."""
        can_accept = assembly_queue.can_accept_chunk(0, 1024)
        
        assert can_accept is True
    
    def test_can_accept_chunk_buffer_full(self, assembly_queue, memory_monitor):
        """Test rejecting chunks when buffer is full."""
        # Fill buffer to capacity (config.max_buffer_size = 5)
        for i in range(5):
            chunk = ChunkData(
                chunk_id=i + 10,  # Out of order to fill buffer
                data=f"chunk {i}".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=8,
                is_verified=True
            )
            # Use private method to bypass normal checks
            assembly_queue._chunks[i + 10] = chunk
            assembly_queue._chunk_status[i + 10] = ChunkStatus.READY
        
        can_accept = assembly_queue.can_accept_chunk(20, 1024)
        
        assert can_accept is False
    
    def test_can_accept_chunk_memory_pressure(self, basic_config, memory_monitor):
        """Test rejecting chunks under memory pressure.""" 
        memory_monitor.get_usage_percent.return_value = 95.0  # Emergency level
        memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.EMERGENCY
        
        queue = ChunkAssemblyQueue(basic_config, memory_monitor)
        
        can_accept = queue.can_accept_chunk(0, 1024)
        
        assert can_accept is False


# Shutdown and Cleanup Tests
class TestShutdownAndCleanup:
    """Test graceful shutdown and resource cleanup."""
    
    @pytest.mark.asyncio
    async def test_graceful_shutdown(self, assembly_queue, memory_monitor):
        """Test graceful shutdown releases resources."""
        # Add some chunks
        chunk = ChunkData(
            chunk_id=0,
            data=b"shutdown test",
            sha256_hash="hash0",
            size_bytes=13,
            is_verified=True
        )
        await assembly_queue.add_chunk(chunk)
        
        await assembly_queue.shutdown()
        
        # Memory should be released
        # Memory release is no longer handled by assembly queue
        memory_monitor.release_allocation.assert_not_called()
        
        # Shutdown event should be set
        assert assembly_queue._shutdown_event.is_set()
    
    @pytest.mark.asyncio
    async def test_shutdown_with_processing_tasks(self, assembly_queue):
        """Test shutdown cancels processing tasks."""
        # Create a mock processing task
        mock_task = Mock()
        mock_task.done.return_value = False
        mock_task.cancel.return_value = None
        assembly_queue._processing_tasks[0] = mock_task
        
        await assembly_queue.shutdown()
        
        mock_task.cancel.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_operations_after_shutdown(self, assembly_queue):
        """Test operations are rejected after shutdown."""
        await assembly_queue.shutdown()
        
        chunk = ChunkData(
            chunk_id=0,
            data=b"post shutdown",
            sha256_hash="hash0",
            size_bytes=13,
            is_verified=True
        )
        
        result = await assembly_queue.add_chunk(chunk)
        
        assert result is False  # Should reject after shutdown


# Integration Tests
class TestIntegration:
    """Integration tests for complete workflows."""
    
    @pytest.mark.asyncio
    async def test_complete_sequential_workflow(self, basic_config, memory_monitor, tar_processor_callback):
        """Test complete workflow with sequential chunk processing."""
        queue = ChunkAssemblyQueue(basic_config, memory_monitor, tar_processor_callback)
        await queue.initialize(3)
        
        # Add all chunks
        for i in range(3):
            chunk = ChunkData(
                chunk_id=i,
                data=f"chunk {i} data".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=12,
                is_verified=True
            )
            result = await queue.add_chunk(chunk)
            assert result is True
        
        # Process all chunks
        processed_count = await queue.process_ready_chunks()
        assert processed_count == 3
        
        # Verify completion
        stats = queue.get_stats()
        assert stats.is_complete is True
        assert stats.completed_chunks == 3
        assert stats.failed_chunks == 0
    
    @pytest.mark.asyncio
    async def test_out_of_order_with_filling_gaps(self, basic_config, memory_monitor, tar_processor_callback):
        """Test out-of-order chunks with gap filling."""
        queue = ChunkAssemblyQueue(basic_config, memory_monitor, tar_processor_callback)
        await queue.initialize(4)
        
        # Add chunks out of order: 0, 2, 3, then 1
        order = [0, 2, 3, 1]
        for chunk_id in order:
            chunk = ChunkData(
                chunk_id=chunk_id,
                data=f"chunk {chunk_id} data".encode(),
                sha256_hash=f"hash{chunk_id}",
                size_bytes=14,
                is_verified=True
            )
            await queue.add_chunk(chunk)
        
        # Process - should handle all chunks once gap is filled
        processed_count = await queue.process_ready_chunks()
        assert processed_count == 4
        
        stats = queue.get_stats()
        assert stats.is_complete is True
    
    @pytest.mark.asyncio
    async def test_mixed_success_and_failure_workflow(self, basic_config, memory_monitor, tar_processor_callback):
        """Test workflow with both successful and failed chunk processing."""
        # Configure tar processor to fail on chunk 1
        def tar_processor_side_effect(chunk_data):
            if chunk_data.chunk_id == 1:
                return False  # Fail
            else:
                return True   # Success
        
        tar_processor_callback.side_effect = tar_processor_side_effect
        
        queue = ChunkAssemblyQueue(basic_config, memory_monitor, tar_processor_callback)
        await queue.initialize(3)
        
        # Add chunks
        for i in range(3):
            chunk = ChunkData(
                chunk_id=i,
                data=f"chunk {i} data".encode(),
                sha256_hash=f"hash{i}",
                size_bytes=12,
                is_verified=True
            )
            await queue.add_chunk(chunk)
        
        # Process chunks
        processed_count = await queue.process_ready_chunks()
        assert processed_count == 1  # Only chunk 0 succeeds, chunk 1 fails, chunk 2 blocked
        
        stats = queue.get_stats()
        assert stats.completed_chunks == 1
        assert stats.failed_chunks == 1
        assert stats.is_complete is False


if __name__ == "__main__":
    pytest.main([__file__, "-v"])