"""
Integration tests for priority system multi-piece downloads.

Tests that verify the priority system correctly downloads all pieces
of the first chunk, not just the first piece.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, Mock, patch
from pathlib import Path
import time

from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig, SubChunkDownloadStatus
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig, DownloadResult, DownloadStatus
from memory_monitor import MemoryMonitor
from range_header_manager import RangeHeaderManager, HttpRange
from metadata_parser import ChunkMetadata


@pytest.fixture
def memory_monitor():
    """Create a memory monitor for testing."""
    return MemoryMonitor(max_memory_bytes=1024*1024*1024)  # 1GB


@pytest.fixture
def range_manager(memory_monitor):
    """Create a range header manager for testing."""
    return RangeHeaderManager(memory_monitor)


@pytest.fixture
def priority_config():
    """Create priority system config for testing."""
    return PrioritySystemConfig(
        max_concurrent_sub_chunks=2,               # Allow 2 concurrent downloads
        first_chunk_sub_piece_size_kb=100*1024,   # 100MB pieces
        max_first_chunk_sub_pieces=4               # Split first chunk into 4 pieces
    )


@pytest.fixture
def download_config():
    """Create download manager config for testing."""
    return DownloadManagerConfig(
        max_concurrent_downloads=3,
        read_timeout_seconds=30
    )


@pytest.fixture
async def priority_system(priority_config, memory_monitor, range_manager):
    """Create and start a priority system."""
    system = ChunkPrioritySystem(memory_monitor, range_manager, priority_config)
    system.start()
    yield system
    system.stop()


@pytest.fixture
def retry_manager():
    """Create a retry manager for testing."""
    from retry_manager import RetryManager
    return RetryManager(max_retries=3, base_delay=1.0, max_delay=10.0)


@pytest.fixture 
async def download_manager(download_config, memory_monitor, retry_manager, priority_system):
    """Create and start a download manager."""
    manager = ChunkDownloadManager(memory_monitor, retry_manager, priority_system, download_config)
    manager.start()
    yield manager
    manager.stop()


@pytest.mark.asyncio
async def test_priority_system_downloads_all_pieces(priority_system, download_manager):
    """
    Test that priority system downloads ALL pieces of first chunk, not just one.
    
    This test captures the production bug where only the first piece was downloaded.
    """
    # Create test chunk metadata (first chunk)
    chunk_metadata = ChunkMetadata(
        sequence_number=0,
        path="test_chunk_0.part", 
        expected_sha256="a" * 64,
        size=400 * 1024 * 1024,  # 400MB total
        is_first_chunk=True,
        priority_level=10  # High priority for first chunk
    )
    
    download_url = "https://test-server.com/chunk_0.part"
    
    # Submit priority chunk - should create 4 pieces of ~100MB each
    request_id = await priority_system.submit_priority_chunk(chunk_metadata, download_url)
    
    # Verify pieces were created
    assert len(priority_system.active_requests) == 1
    request = priority_system.active_requests[request_id]
    assert len(request.sub_pieces) == 4
    
    # Connect download manager to priority system
    download_manager.priority_system = priority_system
    download_manager._file_server_url = "https://test-server.com"
    
    # Mock successful HTTP downloads - each piece gets different data
    test_data_pieces = [
        b"A" * (100 * 1024 * 1024),  # Piece 0: 100MB of 'A'
        b"B" * (100 * 1024 * 1024),  # Piece 1: 100MB of 'B' 
        b"C" * (100 * 1024 * 1024),  # Piece 2: 100MB of 'C'
        b"D" * (100 * 1024 * 1024),  # Piece 3: 100MB of 'D'
    ]
    
    download_call_count = 0
    
    async def mock_download_chunk(request):
        """Mock download that returns test data for each piece."""
        nonlocal download_call_count
        if download_call_count < len(test_data_pieces):
            data = test_data_pieces[download_call_count]
            download_call_count += 1
            return DownloadResult(
                request=request,
                status=DownloadStatus.SUCCESS,
                data=data,
                download_time=0.1
            )
        else:
            # No more data
            return DownloadResult(
                request=request,
                status=DownloadStatus.NETWORK_ERROR,
                error_message="No more test data"
            )
    
    # Patch the actual HTTP download method
    download_manager._download_chunk = mock_download_chunk
    
    # Process downloads - should download ALL 4 pieces
    downloaded_pieces = []
    completed_requests = 0
    
    for i in range(10):  # Try up to 10 downloads to get all pieces
        result = await download_manager.process_next_download()
        if result is None:
            break
            
        downloaded_pieces.append(result)
        
        # Check if priority request is complete
        if result.is_success():
            active_requests = len(priority_system.active_requests)
            completed_requests = len(priority_system.completed_requests)
            
            # If all pieces downloaded, request should move to completed
            if completed_requests > 0:
                break
    
    # Verify ALL 4 pieces were downloaded
    assert len(downloaded_pieces) == 4, f"Expected 4 pieces, got {len(downloaded_pieces)}"
    
    # Verify all downloads succeeded
    successful_downloads = [p for p in downloaded_pieces if p.is_success()]
    assert len(successful_downloads) == 4, f"Expected 4 successful downloads, got {len(successful_downloads)}"
    
    # Verify the priority request moved to completed
    assert len(priority_system.completed_requests) == 1, "Priority request should be completed"
    assert len(priority_system.active_requests) == 0, "No active requests should remain"
    
    # Verify assembled data is correct
    completed_request = list(priority_system.completed_requests.values())[0]
    assembled_data = completed_request.get_assembled_data()
    
    # Should be 400MB total (100MB * 4 pieces)
    assert len(assembled_data) == 400 * 1024 * 1024, f"Expected 400MB assembled data, got {len(assembled_data)}"


@pytest.mark.asyncio
async def test_priority_system_concurrent_downloads(priority_system, download_manager):
    """Test that priority system respects concurrent download limits."""
    # Create test chunk
    chunk_metadata = ChunkMetadata(
        sequence_number=0,
        path="test_chunk_0.part",
        expected_sha256="b" * 64,
        size=200 * 1024 * 1024,  # 200MB
        is_first_chunk=True,
        priority_level=10
    )
    
    # Submit priority chunk
    await priority_system.submit_priority_chunk(chunk_metadata, "https://test.com/chunk")
    
    # Get first piece
    piece1 = await priority_system.get_next_sub_piece()
    assert piece1 is not None
    assert piece1.status == SubChunkDownloadStatus.DOWNLOADING
    
    # Get second piece (should work - limit is 2)
    piece2 = await priority_system.get_next_sub_piece()
    assert piece2 is not None  
    assert piece2.status == SubChunkDownloadStatus.DOWNLOADING
    
    # Try to get third piece - should fail due to concurrent limit (2)
    piece3 = await priority_system.get_next_sub_piece()
    assert piece3 is None, "Should hit concurrent download limit"
    
    # Complete first piece - should allow getting the third piece
    await priority_system.complete_sub_piece(piece1.piece_id, b"test data 1")
    
    piece3 = await priority_system.get_next_sub_piece()
    assert piece3 is not None, "Should be able to get third piece after completing first"


@pytest.mark.asyncio
async def test_download_manager_continues_until_all_pieces_done(priority_system, download_manager):
    """
    Test that download manager continues calling process_priority_downloads 
    until ALL pieces are complete, not just one.
    """
    # Create test chunk with 3 pieces
    chunk_metadata = ChunkMetadata(
        sequence_number=0,
        path="test_chunk.part",
        expected_sha256="c" * 64, 
        size=300 * 1024 * 1024,  # 300MB -> 3 pieces of 100MB each
        is_first_chunk=True,
        priority_level=10
    )
    
    # Submit to priority system
    request_id = await priority_system.submit_priority_chunk(chunk_metadata, "https://test.com/chunk")
    
    # Connect systems
    download_manager.priority_system = priority_system
    download_manager._file_server_url = "https://test.com"
    
    # Mock downloads - return success for first 4 calls, then None
    download_count = 0
    
    async def mock_download(request):
        nonlocal download_count
        download_count += 1
        
        if download_count <= 4:
            return DownloadResult(
                request=request,
                status=DownloadStatus.SUCCESS,
                data=b"X" * (100 * 1024 * 1024),  # 100MB of data
                download_time=0.1
            )
        else:
            return None
    
    download_manager._download_chunk = mock_download
    
    # Simulate the download loop - keep calling process_next_download
    results = []
    for i in range(6):  # Max 6 attempts to get 4 pieces
        result = await download_manager.process_next_download() 
        if result is None:
            break
        results.append(result)
    
    # Should have processed exactly 4 downloads (all pieces)
    assert len(results) == 4, f"Expected 4 downloads, got {len(results)}"
    
    # All should be successful
    assert all(r.is_success() for r in results), "All downloads should succeed"
    
    # Priority request should be completed
    assert len(priority_system.completed_requests) == 1, "Priority request should be completed"
    assert request_id in priority_system.completed_requests, "Specific request should be completed"


@pytest.mark.asyncio  
async def test_priority_pieces_status_progression(priority_system):
    """Test that priority pieces progress through correct status states."""
    chunk_metadata = ChunkMetadata(
        sequence_number=0,
        path="test.part",
        expected_sha256="d" * 64,
        size=200 * 1024 * 1024,
        is_first_chunk=True,
        priority_level=10
    )
    
    # Submit chunk
    request_id = await priority_system.submit_priority_chunk(chunk_metadata, "https://test.com/chunk")
    request = priority_system.active_requests[request_id]
    
    # All pieces should start as PENDING
    assert all(piece.status == SubChunkDownloadStatus.PENDING for piece in request.sub_pieces)
    
    # Get first piece - should become DOWNLOADING
    piece = await priority_system.get_next_sub_piece()
    assert piece.status == SubChunkDownloadStatus.DOWNLOADING
    
    # Complete the piece - should become COMPLETED
    test_data = b"test" * (50 * 1024 * 1024)  # 200MB of test data
    await priority_system.complete_sub_piece(piece.piece_id, test_data)
    assert piece.status == SubChunkDownloadStatus.COMPLETED
    assert piece.download_data == test_data
    
    # Fail a piece - should be FAILED but retryable
    piece2 = await priority_system.get_next_sub_piece()
    await priority_system.fail_sub_piece(piece2.piece_id, "Test failure")
    assert piece2.status == SubChunkDownloadStatus.FAILED
    assert piece2.error_message == "Test failure"
    
    # Should be able to retry failed piece
    assert piece2.needs_retry(max_retries=3)
    retry_piece = await priority_system.get_next_sub_piece()
    assert retry_piece.piece_id == piece2.piece_id  # Same piece, retried