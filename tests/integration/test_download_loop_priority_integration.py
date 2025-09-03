#!/usr/bin/env python3
"""
Integration test to capture the download loop + priority system integration issue.

Tests that the main download loop continues processing all priority pieces
instead of stopping after the first one.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, Mock, patch
from pathlib import Path
import sys
import os

# Add the root directory to Python path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from memory_monitor import MemoryMonitor
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig
from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig
from range_header_manager import RangeHeaderManager, HttpRange, RangeCalculationResult
from metadata_parser import ChunkMetadata
from chunked_streamer import ChunkedStreamer, StreamerConfig
from retry_manager import RetryManager


@pytest.mark.asyncio
async def test_download_loop_processes_all_priority_pieces_integration():
    """
    Integration test: Main download loop should process ALL priority pieces,
    not just the first one.
    
    This captures the production bug where only 1 out of 8 pieces downloads.
    """
    
    # Create real components (not mocked)
    memory_monitor = MemoryMonitor(max_memory_bytes=1024*1024*1024)
    range_manager = RangeHeaderManager(memory_monitor)
    retry_manager = RetryManager(max_retries=3, base_delay=1.0, max_delay=10.0)
    
    # Priority system config for 4 pieces (easier to test than 8)
    priority_config = PrioritySystemConfig(
        max_concurrent_sub_chunks=2,
        first_chunk_sub_piece_size_kb=1024,  # 1MB pieces
        max_first_chunk_sub_pieces=4
    )
    
    priority_system = ChunkPrioritySystem(memory_monitor, range_manager, priority_config)
    
    download_config = DownloadManagerConfig(
        max_concurrent_downloads=3,
        read_timeout_seconds=30
    )
    
    download_manager = ChunkDownloadManager(memory_monitor, retry_manager, priority_system, download_config)
    
    # Streamer config
    streamer_config = StreamerConfig(first_chunk_pieces=4)
    streamer = ChunkedStreamer(streamer_config)
    streamer.memory_monitor = memory_monitor
    streamer.download_manager = download_manager
    streamer.priority_system = priority_system
    streamer.sha_verifier = None  # Disable SHA verification for this test
    
    # Start all components
    priority_system.start()
    download_manager.start()
    download_manager._file_server_url = "https://test.com"
    
    try:
        # Create test chunk metadata for first chunk
        chunk_metadata = ChunkMetadata(
            sequence_number=0,
            path="test_chunk.part",
            expected_sha256="a" * 64,
            size=4 * 1024 * 1024,  # 4MB total -> 4 pieces of 1MB each
            is_first_chunk=True,
            priority_level=10
        )
        
        # Mock the range manager to return 4 pieces
        mock_ranges = []
        for i in range(4):
            start = i * 1024 * 1024  # 1MB per piece
            end = start + (1024 * 1024) - 1
            mock_ranges.append(HttpRange(start, end, 1024*1024, i))
        
        mock_result = RangeCalculationResult(
            ranges=mock_ranges,
            total_size=4 * 1024 * 1024,
            optimal_concurrency=2,
            estimated_memory_usage=4 * 1024 * 1024
        )
        
        range_manager.calculate_ranges = Mock(return_value=mock_result)
        
        # Submit the priority chunk to the priority system
        print("DEBUG: Submitting priority chunk to priority system")
        request_id = await priority_system.submit_priority_chunk(
            chunk_metadata, "https://test.com/chunk.part"
        )
        
        print(f"DEBUG: Priority chunk submitted: {request_id}")
        print(f"DEBUG: Active requests: {len(priority_system.active_requests)}")
        
        # Mock the actual HTTP downloads to return test data
        downloaded_pieces = []
        
        original_download_chunk = download_manager._download_chunk
        
        async def mock_download_chunk(request):
            """Mock download that returns test data for each piece."""
            print(f"DEBUG: Mock download called for: {request.request_id}")
            
            # Track downloaded pieces
            downloaded_pieces.append(request.request_id)
            
            # Return success with test data
            from chunk_download_manager import DownloadResult, DownloadStatus
            return DownloadResult(
                request=request,
                status=DownloadStatus.SUCCESS,
                data=b"X" * 1024 * 1024,  # 1MB test data
                download_time=0.1,
                bytes_downloaded=1024 * 1024
            )
        
        download_manager._download_chunk = mock_download_chunk
        
        # Set up minimal state for the download loop (simulate what _setup_download_pipeline does)
        streamer._chunk_data = {}
        streamer._submitted_ranges = {}
        streamer._chunk_urls = {}
        streamer._chunk_metadata = {}
        streamer._shutdown_event = asyncio.Event()
        streamer._bootstrap_info = Mock()
        streamer._bootstrap_info.bootstrap_parts = [Mock()]  # Trigger first chunk processing
        
        # Simulate what happens after submitting priority chunk - populate _chunk_ranges
        priority_request = priority_system.active_requests.get(request_id)
        if priority_request:
            priority_ranges = [piece.http_range for piece in priority_request.sub_pieces]
            chunk_seq = chunk_metadata.sequence_number
            streamer._chunk_ranges = {chunk_seq: priority_ranges}
            streamer._chunk_urls[chunk_seq] = "https://test.com/chunk.part"
            streamer._chunk_metadata[chunk_seq] = chunk_metadata
            streamer._submitted_ranges[chunk_seq] = 0
        
        # Create mock assembly queue
        streamer.assembly_queue = Mock()
        streamer.assembly_queue.add_chunk = AsyncMock()
        
        # THE KEY TEST: Run the actual _process_downloads method
        print("DEBUG: Starting _process_downloads integration test")
        
        # This should process all 4 priority pieces
        result = await streamer._process_downloads()
        
        print(f"DEBUG: _process_downloads completed with result: {result}")
        print(f"DEBUG: Downloaded pieces: {downloaded_pieces}")
        print(f"DEBUG: Number of pieces downloaded: {len(downloaded_pieces)}")
        
        # Verify ALL 4 pieces were downloaded
        assert len(downloaded_pieces) == 4, f"Expected 4 pieces downloaded, got {len(downloaded_pieces)}"
        
        # Verify the priority request is completed
        assert len(priority_system.active_requests) == 0, "All priority requests should be completed"
        assert len(priority_system.completed_requests) == 1, "Should have 1 completed priority request"
        
        print("SUCCESS: All 4 priority pieces were processed by the download loop")
        
    finally:
        # Cleanup
        download_manager.stop()
        priority_system.stop()
        memory_monitor.cleanup()


if __name__ == "__main__":
    asyncio.run(test_download_loop_processes_all_priority_pieces_integration())