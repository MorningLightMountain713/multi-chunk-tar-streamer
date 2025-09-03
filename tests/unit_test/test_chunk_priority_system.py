"""Tests for chunk priority system."""

from __future__ import annotations

import asyncio
import pytest
from unittest.mock import Mock, AsyncMock, patch
from dataclasses import dataclass
from typing import List, Dict, Optional
import time
from concurrent.futures import Future

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from metadata_parser import ChunkMetadata, DownloadPlan
from range_header_manager import RangeHeaderManager, HttpRange, RangeCalculationResult
from chunk_priority_system import (
    ChunkPrioritySystem,
    PriorityChunkRequest,
    SubChunkPiece,
    SubChunkDownloadStatus,
    PrioritySystemConfig,
    PriorityCoordinationError
)


@pytest.fixture
def memory_monitor():
    """Mock memory monitor."""
    monitor = Mock(spec=MemoryMonitor)
    monitor.get_pressure_level.return_value = MemoryPressureLevel.NORMAL
    monitor.track_allocation.return_value = True
    monitor.release_allocation.return_value = True
    monitor.get_available_memory.return_value = 1024 * 1024 * 1024  # 1GB
    return monitor


@pytest.fixture
def range_manager():
    """Mock range header manager."""
    manager = Mock(spec=RangeHeaderManager)
    return manager


@pytest.fixture
def priority_config():
    """Default priority system configuration."""
    return PrioritySystemConfig(
        first_chunk_sub_piece_size_kb=512,
        max_first_chunk_sub_pieces=8,
        sub_chunk_timeout_seconds=30.0,
        max_concurrent_sub_chunks=4,
        priority_completion_timeout_seconds=120.0
    )


@pytest.fixture
def sample_first_chunk():
    """Sample first chunk metadata."""
    return ChunkMetadata(
        sequence_number=0,
        path="/chunks/chunk_000.tar.gz",
        expected_sha256="a" * 64,
        size=4 * 1024 * 1024,  # 4MB
        is_first_chunk=True,
        priority_level=1
    )


@pytest.fixture
def sample_regular_chunk():
    """Sample regular chunk metadata."""
    return ChunkMetadata(
        sequence_number=1,
        path="/chunks/chunk_001.tar.gz",
        expected_sha256="b" * 64,
        size=2 * 1024 * 1024,  # 2MB
        is_first_chunk=False,
        priority_level=5
    )


@pytest.fixture
def priority_system(memory_monitor, range_manager, priority_config):
    """Chunk priority system instance."""
    return ChunkPrioritySystem(
        memory_monitor=memory_monitor,
        range_manager=range_manager,
        config=priority_config
    )


class TestPrioritySystemConfig:
    """Test priority system configuration."""

    def test_default_config(self):
        """Test default configuration values."""
        config = PrioritySystemConfig()
        assert config.first_chunk_sub_piece_size_kb == 1024
        assert config.max_first_chunk_sub_pieces == 6
        assert config.sub_chunk_timeout_seconds == 60.0
        assert config.max_concurrent_sub_chunks == 3
        assert config.priority_completion_timeout_seconds == 300.0

    def test_custom_config(self):
        """Test custom configuration values."""
        config = PrioritySystemConfig(
            first_chunk_sub_piece_size_kb=512,
            max_first_chunk_sub_pieces=8,
            sub_chunk_timeout_seconds=30.0,
            max_concurrent_sub_chunks=4,
            priority_completion_timeout_seconds=120.0
        )
        assert config.first_chunk_sub_piece_size_kb == 512
        assert config.max_first_chunk_sub_pieces == 8
        assert config.sub_chunk_timeout_seconds == 30.0
        assert config.max_concurrent_sub_chunks == 4
        assert config.priority_completion_timeout_seconds == 120.0

    def test_config_validation(self):
        """Test configuration validation."""
        with pytest.raises(ValueError, match="sub_piece_size_kb must be > 0"):
            PrioritySystemConfig(first_chunk_sub_piece_size_kb=0)

        with pytest.raises(ValueError, match="max_first_chunk_sub_pieces must be > 0"):
            PrioritySystemConfig(max_first_chunk_sub_pieces=0)

        with pytest.raises(ValueError, match="sub_chunk_timeout_seconds must be > 0"):
            PrioritySystemConfig(sub_chunk_timeout_seconds=0.0)

        with pytest.raises(ValueError, match="max_concurrent_sub_chunks must be > 0"):
            PrioritySystemConfig(max_concurrent_sub_chunks=0)

        with pytest.raises(ValueError, match="priority_completion_timeout_seconds must be > 0"):
            PrioritySystemConfig(priority_completion_timeout_seconds=0.0)


class TestSubChunkPiece:
    """Test sub-chunk piece data structure."""

    def test_sub_chunk_piece_creation(self):
        """Test sub-chunk piece creation."""
        http_range = HttpRange(
            start_byte=0,
            end_byte=1023,
            size=1024,
            sequence_number=0
        )
        
        piece = SubChunkPiece(
            piece_id="chunk_0_piece_0",
            chunk_id="chunk_0",
            http_range=http_range,
            priority_level=1
        )
        
        assert piece.piece_id == "chunk_0_piece_0"
        assert piece.chunk_id == "chunk_0"
        assert piece.http_range == http_range
        assert piece.priority_level == 1
        assert piece.status == SubChunkDownloadStatus.PENDING
        assert piece.download_data is None
        assert piece.error_message is None
        assert piece.retry_count == 0
        assert piece.last_attempt_time is None

    def test_sub_chunk_piece_status_updates(self):
        """Test sub-chunk piece status updates."""
        piece = SubChunkPiece(
            piece_id="test_piece",
            chunk_id="test_chunk", 
            http_range=Mock(),
            priority_level=1
        )
        
        piece.mark_downloading()
        assert piece.status == SubChunkDownloadStatus.DOWNLOADING
        assert piece.last_attempt_time is not None
        
        test_data = b"test data"
        piece.mark_completed(test_data)
        assert piece.status == SubChunkDownloadStatus.COMPLETED
        assert piece.download_data == test_data
        
        piece.mark_failed("Network error", increment_retry=True)
        assert piece.status == SubChunkDownloadStatus.FAILED
        assert piece.error_message == "Network error"
        assert piece.retry_count == 1

    def test_sub_chunk_piece_needs_retry(self):
        """Test sub-chunk piece retry logic."""
        piece = SubChunkPiece(
            piece_id="test_piece",
            chunk_id="test_chunk",
            http_range=Mock(),
            priority_level=1
        )
        
        # New piece doesn't need retry
        assert not piece.needs_retry(max_retries=3)
        
        # Failed piece with retries available
        piece.mark_failed("Error", increment_retry=True)
        assert piece.needs_retry(max_retries=3)
        
        # Failed piece with no retries left
        piece.retry_count = 3
        assert not piece.needs_retry(max_retries=3)


class TestPriorityChunkRequest:
    """Test priority chunk request data structure."""

    def test_priority_request_creation(self, sample_first_chunk):
        """Test priority request creation."""
        sub_pieces = [
            SubChunkPiece("piece_0", "chunk_0", Mock(), 1),
            SubChunkPiece("piece_1", "chunk_0", Mock(), 1)
        ]
        
        request = PriorityChunkRequest(
            chunk_metadata=sample_first_chunk,
            sub_pieces=sub_pieces,
            download_url="http://example.com/chunk_000.tar.gz"
        )
        
        assert request.chunk_metadata == sample_first_chunk
        assert request.sub_pieces == sub_pieces
        assert request.download_url == "http://example.com/chunk_000.tar.gz"
        assert request.start_time is not None
        assert request.completion_time is None
        assert not request.is_completed()

    def test_priority_request_completion(self, sample_first_chunk):
        """Test priority request completion tracking."""
        sub_pieces = [
            SubChunkPiece("piece_0", "chunk_0", Mock(), 1),
            SubChunkPiece("piece_1", "chunk_0", Mock(), 1)
        ]
        
        request = PriorityChunkRequest(
            chunk_metadata=sample_first_chunk,
            sub_pieces=sub_pieces,
            download_url="http://example.com/test"
        )
        
        # Not completed initially
        assert not request.is_completed()
        
        # Mark first piece complete
        sub_pieces[0].mark_completed(b"data1")
        assert not request.is_completed()
        
        # Mark second piece complete
        sub_pieces[1].mark_completed(b"data2")
        assert request.is_completed()
        
        # Completion time should be set
        request.mark_completed()
        assert request.completion_time is not None

    def test_priority_request_get_assembled_data(self, sample_first_chunk):
        """Test priority request data assembly."""
        http_range_1 = HttpRange(0, 1023, 1024, 0)
        http_range_2 = HttpRange(1024, 2047, 1024, 1)
        
        sub_pieces = [
            SubChunkPiece("piece_0", "chunk_0", http_range_1, 1),
            SubChunkPiece("piece_1", "chunk_0", http_range_2, 1)
        ]
        
        request = PriorityChunkRequest(
            chunk_metadata=sample_first_chunk,
            sub_pieces=sub_pieces,
            download_url="http://example.com/test"
        )
        
        # No data initially
        assert request.get_assembled_data() == b""
        
        # Add data to pieces
        sub_pieces[0].mark_completed(b"A" * 1024)
        sub_pieces[1].mark_completed(b"B" * 1024)
        
        # Should assemble in order
        assembled = request.get_assembled_data()
        assert len(assembled) == 2048
        assert assembled[:1024] == b"A" * 1024
        assert assembled[1024:] == b"B" * 1024


class TestChunkPrioritySystem:
    """Test chunk priority system functionality."""

    def test_initialization(self, memory_monitor, range_manager, priority_config):
        """Test system initialization."""
        system = ChunkPrioritySystem(memory_monitor, range_manager, priority_config)
        
        assert system.memory_monitor == memory_monitor
        assert system.range_manager == range_manager
        assert system.config == priority_config
        assert system.active_requests == {}
        assert system.completed_requests == {}
        assert not system.is_running()

    def test_start_stop(self, priority_system):
        """Test system start and stop."""
        assert not priority_system.is_running()
        
        priority_system.start()
        assert priority_system.is_running()
        
        priority_system.stop()
        assert not priority_system.is_running()

    @pytest.mark.asyncio
    async def test_create_first_chunk_sub_pieces(self, priority_system, sample_first_chunk):
        """Test first chunk sub-piece creation."""
        # Mock range manager to return sub-pieces
        mock_ranges = [
            HttpRange(0, 524287, 524288, 0),  # 512KB
            HttpRange(524288, 1048575, 524288, 1),  # 512KB
            HttpRange(1048576, 1572863, 524288, 2),  # 512KB
            HttpRange(1572864, 2097151, 524288, 3),  # 512KB
            HttpRange(2097152, 2621439, 524288, 4),  # 512KB
            HttpRange(2621440, 3145727, 524288, 5),  # 512KB
            HttpRange(3145728, 3670015, 524288, 6),  # 512KB  
            HttpRange(3670016, 4194303, 524288, 7)   # 512KB
        ]
        
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=sample_first_chunk.size,
            optimal_concurrency=4,
            estimated_memory_usage=sample_first_chunk.size
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        sub_pieces = priority_system._create_first_chunk_sub_pieces(sample_first_chunk)
        
        assert len(sub_pieces) == 8  # max_first_chunk_sub_pieces
        assert all(piece.chunk_id == "chunk_0" for piece in sub_pieces)
        assert all(piece.priority_level == 1 for piece in sub_pieces)
        assert all(piece.status == SubChunkDownloadStatus.PENDING for piece in sub_pieces)

    @pytest.mark.asyncio
    async def test_submit_priority_chunk(self, priority_system, sample_first_chunk):
        """Test priority chunk submission."""
        download_url = "http://example.com/chunk_000.tar.gz"
        
        # Mock range manager
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=sample_first_chunk.size,
            optimal_concurrency=1,
            estimated_memory_usage=sample_first_chunk.size
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url=download_url
        )
        
        assert request_id == "priority_chunk_0"
        assert request_id in priority_system.active_requests
        
        request = priority_system.active_requests[request_id]
        assert request.chunk_metadata == sample_first_chunk
        assert request.download_url == download_url
        assert len(request.sub_pieces) > 0

    @pytest.mark.asyncio
    async def test_submit_priority_chunk_memory_error(self, priority_system, sample_first_chunk):
        """Test priority chunk submission with memory error."""
        # Mock memory allocation failure
        priority_system.memory_monitor.track_allocation.return_value = False
        
        # Mock range manager (even though we won't get there)
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        with pytest.raises(PriorityCoordinationError, match="Unable to allocate memory for priority chunk"):
            await priority_system.submit_priority_chunk(
                chunk_metadata=sample_first_chunk,
                download_url="http://example.com/test"
            )

    @pytest.mark.asyncio
    async def test_submit_priority_chunk_not_first_chunk(self, priority_system, sample_regular_chunk):
        """Test priority chunk submission with non-first chunk."""
        with pytest.raises(PriorityCoordinationError, match="Priority system only handles first chunks"):
            await priority_system.submit_priority_chunk(
                chunk_metadata=sample_regular_chunk,
                download_url="http://example.com/test"
            )

    @pytest.mark.asyncio
    async def test_get_next_sub_piece(self, priority_system, sample_first_chunk):
        """Test getting next sub-piece for download."""
        # Start the system first
        priority_system.start()
        
        # Submit priority chunk first
        mock_ranges = [
            HttpRange(0, 1023, 1024, 0),
            HttpRange(1024, 2047, 1024, 1)
        ]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=2048,
            optimal_concurrency=2,
            estimated_memory_usage=2048
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        # Get first sub-piece
        sub_piece = await priority_system.get_next_sub_piece()
        assert sub_piece is not None
        assert sub_piece.status == SubChunkDownloadStatus.DOWNLOADING
        
        # Get second sub-piece
        sub_piece_2 = await priority_system.get_next_sub_piece()
        assert sub_piece_2 is not None
        assert sub_piece_2 != sub_piece

    @pytest.mark.asyncio
    async def test_get_next_sub_piece_no_available(self, priority_system):
        """Test getting next sub-piece when none available."""
        sub_piece = await priority_system.get_next_sub_piece()
        assert sub_piece is None

    @pytest.mark.asyncio
    async def test_complete_sub_piece(self, priority_system, sample_first_chunk):
        """Test completing a sub-piece."""
        # Start the system first
        priority_system.start()
        
        # Submit priority chunk and get sub-piece
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        sub_piece = await priority_system.get_next_sub_piece()
        assert sub_piece is not None
        
        # Complete the sub-piece
        test_data = b"A" * 1024
        await priority_system.complete_sub_piece(sub_piece.piece_id, test_data)
        
        # Check status
        assert sub_piece.status == SubChunkDownloadStatus.COMPLETED
        assert sub_piece.download_data == test_data

    @pytest.mark.asyncio
    async def test_complete_sub_piece_invalid_id(self, priority_system):
        """Test completing sub-piece with invalid ID."""
        with pytest.raises(PriorityCoordinationError, match="Sub-piece not found: invalid_id"):
            await priority_system.complete_sub_piece("invalid_id", b"data")

    @pytest.mark.asyncio
    async def test_fail_sub_piece(self, priority_system, sample_first_chunk):
        """Test failing a sub-piece."""
        # Start the system first
        priority_system.start()
        
        # Submit priority chunk and get sub-piece
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        sub_piece = await priority_system.get_next_sub_piece()
        
        # Fail the sub-piece
        await priority_system.fail_sub_piece(sub_piece.piece_id, "Network error")
        
        # Check status
        assert sub_piece.status == SubChunkDownloadStatus.FAILED
        assert sub_piece.error_message == "Network error"
        assert sub_piece.retry_count == 1

    @pytest.mark.asyncio
    async def test_wait_for_priority_completion(self, priority_system, sample_first_chunk):
        """Test waiting for priority chunk completion."""
        # Start the system first
        priority_system.start()
        
        # Submit priority chunk
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        # Complete sub-piece in background
        async def complete_in_background():
            await asyncio.sleep(0.1)
            sub_piece = await priority_system.get_next_sub_piece()
            await priority_system.complete_sub_piece(sub_piece.piece_id, b"A" * 1024)
        
        # Start background completion
        asyncio.create_task(complete_in_background())
        
        # Wait for completion
        result = await priority_system.wait_for_priority_completion(request_id, timeout=1.0)
        assert result is not None
        assert result.is_completed()
        assert len(result.get_assembled_data()) == 1024

    @pytest.mark.asyncio
    async def test_wait_for_priority_completion_timeout(self, priority_system, sample_first_chunk):
        """Test waiting for priority completion with timeout."""
        # Submit priority chunk but don't complete it
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        # Wait should timeout
        result = await priority_system.wait_for_priority_completion(request_id, timeout=0.1)
        assert result is None

    @pytest.mark.asyncio
    async def test_wait_for_priority_completion_invalid_id(self, priority_system):
        """Test waiting for completion with invalid request ID."""
        with pytest.raises(PriorityCoordinationError, match="Priority request not found: invalid_id"):
            await priority_system.wait_for_priority_completion("invalid_id")

    def test_get_priority_status(self, priority_system):
        """Test getting priority system status."""
        status = priority_system.get_priority_status()
        
        assert "active_requests" in status
        assert "completed_requests" in status
        assert "total_sub_pieces" in status
        assert "completed_sub_pieces" in status
        assert "failed_sub_pieces" in status
        assert "pending_sub_pieces" in status
        assert "downloading_sub_pieces" in status
        assert "completion_rate" in status
        assert "failure_rate" in status
        assert "is_running" in status

    @pytest.mark.asyncio
    async def test_cleanup_completed_requests(self, priority_system, sample_first_chunk):
        """Test cleanup of completed requests."""
        # Start the system first
        priority_system.start()
        
        # Submit and complete a priority chunk
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        sub_piece = await priority_system.get_next_sub_piece()
        await priority_system.complete_sub_piece(sub_piece.piece_id, b"data")
        
        # Should move to completed
        assert request_id not in priority_system.active_requests
        assert request_id in priority_system.completed_requests
        
        # Cleanup
        initial_count = len(priority_system.completed_requests)
        priority_system.cleanup_completed_requests(max_age_seconds=0)
        assert len(priority_system.completed_requests) < initial_count

    @pytest.mark.asyncio
    async def test_memory_pressure_handling(self, priority_system, sample_first_chunk):
        """Test handling of memory pressure."""
        # Set high memory pressure
        priority_system.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.CRITICAL
        
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        # Should still allow priority chunk submission
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        assert request_id in priority_system.active_requests

    @pytest.mark.asyncio
    async def test_concurrent_sub_piece_limiting(self, priority_system, sample_first_chunk):
        """Test concurrent sub-piece download limiting."""
        # Create multiple sub-pieces
        mock_ranges = [
            HttpRange(0, 1023, 1024, i) for i in range(10)
        ]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        # Get multiple sub-pieces (should be limited by max_concurrent_sub_chunks)
        downloading_pieces = []
        for _ in range(priority_system.config.max_concurrent_sub_chunks + 2):
            piece = await priority_system.get_next_sub_piece()
            if piece:
                downloading_pieces.append(piece)
        
        # Should not exceed max concurrent
        assert len(downloading_pieces) <= priority_system.config.max_concurrent_sub_chunks

    @pytest.mark.asyncio
    async def test_retry_failed_sub_pieces(self, priority_system, sample_first_chunk):
        """Test retry of failed sub-pieces."""
        # Start the system first
        priority_system.start()
        
        mock_ranges = [HttpRange(0, 1023, 1024, 0)]
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=1024,
            optimal_concurrency=1,
            estimated_memory_usage=1024
        )
        priority_system.range_manager.calculate_ranges.return_value = mock_result
        
        await priority_system.submit_priority_chunk(
            chunk_metadata=sample_first_chunk,
            download_url="http://example.com/test"
        )
        
        # Get and fail a sub-piece
        sub_piece = await priority_system.get_next_sub_piece()
        await priority_system.fail_sub_piece(sub_piece.piece_id, "Network error")
        
        # Should be available for retry
        retry_piece = await priority_system.get_next_sub_piece()
        assert retry_piece == sub_piece
        assert retry_piece.status == SubChunkDownloadStatus.DOWNLOADING
        assert retry_piece.retry_count == 1

    def test_context_manager(self, priority_system):
        """Test context manager functionality."""
        assert not priority_system.is_running()
        
        with priority_system:
            assert priority_system.is_running()
        
        assert not priority_system.is_running()

    def test_str_repr(self, priority_system):
        """Test string representation."""
        str_repr = str(priority_system)
        assert "ChunkPrioritySystem" in str_repr
        assert "stopped" in str_repr
        
        priority_system.start()
        str_repr = str(priority_system)
        assert "running" in str_repr
        priority_system.stop()