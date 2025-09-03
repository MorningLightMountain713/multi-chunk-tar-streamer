"""
Unit tests for ChunkPrioritySystem multi-piece download behavior.

Tests the specific bug where get_next_sub_piece() stops returning pieces
after the first one is completed, instead of continuing until all pieces are done.
"""

import pytest
from unittest.mock import Mock
import time

from chunk_priority_system import (
    ChunkPrioritySystem, 
    PrioritySystemConfig, 
    SubChunkDownloadStatus,
    SubChunkPiece,
    PriorityChunkRequest
)
from memory_monitor import MemoryMonitor
from range_header_manager import RangeHeaderManager, HttpRange
from metadata_parser import ChunkMetadata


class TestChunkPrioritySystemMultiPiece:
    """Test that priority system handles multiple pieces correctly."""

    @pytest.fixture
    def memory_monitor(self):
        """Create real memory monitor for testing."""
        return MemoryMonitor(max_memory_bytes=1024*1024*1024)  # 1GB

    @pytest.fixture
    def range_manager(self, memory_monitor):
        """Create real range manager for testing.""" 
        # Use small range sizes for testing - 1KB default so 4KB file gets split
        return RangeHeaderManager(
            memory_monitor,
            default_range_size=1024,  # 1KB default 
            first_chunk_range_size=1024,  # 1KB for first chunk
            max_ranges_per_chunk=10
        )

    @pytest.fixture
    def priority_config(self):
        """Create priority system config for testing."""
        return PrioritySystemConfig(
            max_concurrent_sub_chunks=2,  # Allow 2 concurrent downloads
            max_first_chunk_sub_pieces=4,  # Create 4 pieces
            first_chunk_sub_piece_size_kb=1024  # 1MB pieces
        )

    @pytest.fixture
    def priority_system(self, priority_config, memory_monitor, range_manager):
        """Create priority system for testing."""
        system = ChunkPrioritySystem(memory_monitor, range_manager, priority_config)
        system.start()
        return system

    @pytest.fixture
    def test_chunk_metadata(self):
        """Create test chunk metadata for first chunk."""
        return ChunkMetadata(
            sequence_number=0,
            path="test_chunk_0.part",
            expected_sha256="a" * 64,
            size=4096,  # 4KB total - makes each piece 1KB for testing
            is_first_chunk=True,
            priority_level=10  # High priority for first chunk
        )

    @pytest.mark.asyncio
    async def test_get_next_sub_piece_returns_all_pieces_sequentially(
        self, priority_system, test_chunk_metadata
    ):
        """
        Unit test: get_next_sub_piece() should return all pieces, not just the first one.
        
        This test captures the production bug where only 1 piece was downloaded.
        """
        # Submit priority chunk
        request_id = await priority_system.submit_priority_chunk(test_chunk_metadata, "https://test.com/chunk")
        
        # Verify 4 pieces were created
        request = priority_system.active_requests[request_id]
        assert len(request.sub_pieces) == 4
        assert all(piece.status == SubChunkDownloadStatus.PENDING for piece in request.sub_pieces)
        
        # get_next_sub_piece() should return pieces sequentially
        piece1 = await priority_system.get_next_sub_piece()
        assert piece1 is not None
        assert piece1.status == SubChunkDownloadStatus.DOWNLOADING
        
        piece2 = await priority_system.get_next_sub_piece()
        assert piece2 is not None
        assert piece2.status == SubChunkDownloadStatus.DOWNLOADING
        assert piece2.piece_id != piece1.piece_id
        
        # Should respect concurrent limit (2) - third call should return None
        piece3 = await priority_system.get_next_sub_piece()
        assert piece3 is None
        
        # Complete first piece - should now be able to get third piece
        await priority_system.complete_sub_piece(piece1.piece_id, b"test data 1")
        assert piece1.status == SubChunkDownloadStatus.COMPLETED
        
        # Now get_next_sub_piece() should return third piece
        piece3 = await priority_system.get_next_sub_piece()
        assert piece3 is not None
        assert piece3.status == SubChunkDownloadStatus.DOWNLOADING
        assert piece3.piece_id not in [piece1.piece_id, piece2.piece_id]
        
        # Complete second piece - should be able to get fourth piece
        await priority_system.complete_sub_piece(piece2.piece_id, b"test data 2")
        
        piece4 = await priority_system.get_next_sub_piece()
        assert piece4 is not None
        assert piece4.status == SubChunkDownloadStatus.DOWNLOADING
        
        # Complete remaining pieces
        await priority_system.complete_sub_piece(piece3.piece_id, b"test data 3")
        await priority_system.complete_sub_piece(piece4.piece_id, b"test data 4")
        
        # Now get_next_sub_piece() should return None (no more pieces)
        no_more_pieces = await priority_system.get_next_sub_piece()
        assert no_more_pieces is None
        
        # All pieces should be completed
        assert all(piece.status == SubChunkDownloadStatus.COMPLETED for piece in request.sub_pieces)
        
        # Request should be completed
        assert request.is_completed()

    @pytest.mark.asyncio
    async def test_get_next_sub_piece_handles_failed_pieces_with_retry(
        self, priority_system, test_chunk_metadata
    ):
        """
        Unit test: get_next_sub_piece() should retry failed pieces.
        """
        # Submit chunk
        request_id = await priority_system.submit_priority_chunk(test_chunk_metadata, "https://test.com/chunk")
        
        # Get first piece
        piece1 = await priority_system.get_next_sub_piece()
        assert piece1 is not None
        
        # Fail the piece
        await priority_system.fail_sub_piece(piece1.piece_id, "Network error")
        assert piece1.status == SubChunkDownloadStatus.FAILED
        assert piece1.retry_count == 1
        
        # get_next_sub_piece() should return the failed piece for retry
        retry_piece = await priority_system.get_next_sub_piece()
        assert retry_piece is not None
        assert retry_piece.piece_id == piece1.piece_id
        assert retry_piece.status == SubChunkDownloadStatus.DOWNLOADING
        
        # Should still be able to get other pieces
        piece2 = await priority_system.get_next_sub_piece()
        assert piece2 is not None
        assert piece2.piece_id != piece1.piece_id

    @pytest.mark.asyncio
    async def test_get_next_sub_piece_respects_concurrent_limit(
        self, priority_system, test_chunk_metadata
    ):
        """
        Unit test: get_next_sub_piece() should respect max_concurrent_sub_chunks limit.
        """
        # Submit chunk
        await priority_system.submit_priority_chunk(test_chunk_metadata, "https://test.com/chunk")
        
        # Get pieces up to concurrent limit (2)
        piece1 = await priority_system.get_next_sub_piece()
        piece2 = await priority_system.get_next_sub_piece()
        
        assert piece1 is not None
        assert piece2 is not None
        assert piece1.status == SubChunkDownloadStatus.DOWNLOADING
        assert piece2.status == SubChunkDownloadStatus.DOWNLOADING
        
        # Third call should return None (hit limit)
        piece3 = await priority_system.get_next_sub_piece()
        assert piece3 is None
        
        # Complete one piece - should allow getting another
        await priority_system.complete_sub_piece(piece1.piece_id, b"data")
        
        piece3 = await priority_system.get_next_sub_piece()
        assert piece3 is not None
        assert piece3.status == SubChunkDownloadStatus.DOWNLOADING

    @pytest.mark.asyncio
    async def test_request_moves_to_completed_when_all_pieces_done(
        self, priority_system, test_chunk_metadata
    ):
        """
        Unit test: Priority request should move to completed when all pieces are done.
        """
        # Submit chunk
        request_id = await priority_system.submit_priority_chunk(test_chunk_metadata, "https://test.com/chunk")
        
        # Initially should be in active requests
        assert request_id in priority_system.active_requests
        assert len(priority_system.completed_requests) == 0
        
        # Get all pieces and complete them
        request = priority_system.active_requests[request_id]
        pieces_to_complete = []
        
        # Get pieces (respecting concurrent limit)
        while len(pieces_to_complete) < 4:
            piece = await priority_system.get_next_sub_piece()
            if piece is not None:
                pieces_to_complete.append(piece)
                # Complete immediately to avoid hitting concurrent limit
                await priority_system.complete_sub_piece(piece.piece_id, f"data_{len(pieces_to_complete)}".encode())
        
        # All pieces should be completed
        assert all(piece.status == SubChunkDownloadStatus.COMPLETED for piece in request.sub_pieces)
        
        # Request should have moved to completed
        assert request_id not in priority_system.active_requests
        assert request_id in priority_system.completed_requests
        assert len(priority_system.completed_requests) == 1
        
        # get_next_sub_piece() should now return None
        no_pieces = await priority_system.get_next_sub_piece()
        assert no_pieces is None

    @pytest.mark.asyncio
    async def test_assembled_data_correct_order(self, priority_system, test_chunk_metadata):
        """
        Unit test: Assembled data should be in correct byte order regardless of completion order.
        """
        # Submit chunk
        request_id = await priority_system.submit_priority_chunk(test_chunk_metadata, "https://test.com/chunk")
        
        # Get all pieces
        pieces = []
        for i in range(4):
            piece = await priority_system.get_next_sub_piece()
            if piece is None:
                # Complete a piece to free up concurrent slot
                if pieces:
                    completed_piece = pieces[0]
                    piece_header = f"piece_{completed_piece.http_range.start_byte}".encode()
                    padding_size = completed_piece.http_range.size - len(piece_header)
                    padding = bytes([(completed_piece.http_range.start_byte + j) % 256 for j in range(padding_size)])
                    test_data = piece_header + padding
                    await priority_system.complete_sub_piece(completed_piece.piece_id, test_data)
                    pieces.remove(completed_piece)
                piece = await priority_system.get_next_sub_piece()
            
            if piece:
                pieces.append(piece)
        
        # Complete pieces in reverse order (to test sorting)
        for i, piece in enumerate(reversed(pieces)):
            # Create test data that matches the piece size exactly
            piece_header = f"piece_{piece.http_range.start_byte}".encode()
            # Pad with predictable data instead of null bytes
            padding_size = piece.http_range.size - len(piece_header)
            padding = bytes([(piece.http_range.start_byte + j) % 256 for j in range(padding_size)])
            test_data = piece_header + padding
            await priority_system.complete_sub_piece(piece.piece_id, test_data)
        
        # Get assembled data
        request = priority_system.completed_requests[request_id]
        assembled_data = request.get_assembled_data()
        
        # Should be correct total size
        expected_size = test_chunk_metadata.size
        assert len(assembled_data) == expected_size
        
        # Should contain pieces in correct order (by byte position, not completion order)
        assert assembled_data.startswith(b"piece_0")
        
        # Find boundaries between pieces to verify order
        piece_size = expected_size // 4
        piece1_data = assembled_data[:piece_size]
        piece2_data = assembled_data[piece_size:2*piece_size]
        piece3_data = assembled_data[2*piece_size:3*piece_size]
        piece4_data = assembled_data[3*piece_size:]
        
        assert piece1_data.startswith(b"piece_0")
        assert piece2_data.startswith(f"piece_{piece_size}".encode())
        assert piece3_data.startswith(f"piece_{2*piece_size}".encode())
        assert piece4_data.startswith(f"piece_{3*piece_size}".encode())


