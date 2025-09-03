#!/usr/bin/env python3
"""
Unit test to capture the download loop priority processing behavior.
"""

import asyncio
import pytest
from unittest.mock import AsyncMock, Mock, MagicMock
import sys
import os

# Add the current directory to Python path
sys.path.insert(0, os.path.dirname(__file__))

from memory_monitor import MemoryMonitor
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig, DownloadResult, DownloadStatus
from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig
from range_header_manager import RangeHeaderManager, HttpRange
from metadata_parser import ChunkMetadata
from chunked_streamer import ChunkedStreamer, StreamerConfig

@pytest.mark.asyncio
async def test_download_loop_processes_multiple_priority_pieces():
    """
    Test that the download loop continues calling process_next_download 
    until ALL priority pieces are processed.
    
    This captures the bug where only 1 piece downloads instead of all 8.
    """
    
    # Setup basic components
    memory_monitor = MemoryMonitor(max_memory_bytes=1024*1024*1024)
    config = StreamerConfig(first_chunk_pieces=3)  # 3 pieces for easier testing
    
    streamer = ChunkedStreamer(config)
    streamer.memory_monitor = memory_monitor
    
    # Mock all the components we don't need for this test
    streamer.backpressure_coordinator = Mock()
    streamer.backpressure_coordinator.start = Mock()
    streamer.backpressure_coordinator.stop = Mock()
    
    streamer.priority_system = Mock()
    streamer.priority_system.start = Mock()
    streamer.priority_system.stop = Mock()
    
    streamer.sha_verifier = None  # Disable SHA verification for this test
    streamer.assembly_queue = Mock()
    
    # Mock the download manager with controlled behavior
    download_manager = Mock()
    download_manager.start = Mock()
    download_manager.stop = Mock()
    download_manager.submit_download_request = AsyncMock(return_value="mock_request_id")
    
    # Create shared chunk metadata that all priority pieces reference
    # Use MagicMock and configure sequence_number as a property
    shared_chunk_metadata = MagicMock()
    shared_chunk_metadata.sequence_number = 0  # All priority pieces belong to chunk 0
    shared_chunk_metadata.expected_sha256 = ""  # Empty hash for priority pieces
    
    # Create mock results for 3 priority pieces
    mock_results = []
    for i in range(3):
        result = Mock()
        result.request_id = f"priority_piece_{i}"
        result.status = DownloadStatus.SUCCESS  # Use actual enum value instead of mock
        result.data = b"X" * 1024  # 1KB test data
        
        # All results reference the same chunk metadata object
        result.chunk_metadata = shared_chunk_metadata
        
        # Create proper request mock
        request = Mock()
        request.http_range = None  # Priority pieces don't have ranges
        request.chunk_metadata = shared_chunk_metadata  # Reference the same metadata
        result.request = request
        mock_results.append(result)
    
    # Track how many times process_next_download is called
    call_count = 0
    
    async def mock_process_next_download():
        nonlocal call_count
        if call_count < len(mock_results):
            result = mock_results[call_count]
            call_count += 1
            print(f"Mock returning result {call_count}: {result.request_id}")
            return result
        else:
            print(f"Mock returning None after {call_count} calls")
            return None
    
    download_manager.process_next_download = mock_process_next_download
    streamer.download_manager = download_manager
    
    # Setup minimal state for the download loop
    streamer._chunk_data = {}
    streamer._chunk_ranges = {0: [Mock(), Mock(), Mock()]}  # 3 ranges for chunk 0 to match priority pieces
    streamer._submitted_ranges = {0: 0}  # Track submitted ranges for chunk 0
    streamer._chunk_urls = {0: "http://test.com/chunk0"}
    streamer._chunk_metadata = {0: shared_chunk_metadata}
    streamer._shutdown_event = asyncio.Event()
    
    # Mock bootstrap info to set expected range count
    streamer._bootstrap_info = Mock()
    streamer._bootstrap_info.bootstrap_parts = [Mock()]  # 1 part to trigger first_chunk_pieces
    
    # The key test: run the download processing loop
    print("Starting download processing loop test...")
    
    # This should process all 3 priority pieces
    result = await streamer._process_downloads()
    
    # Verify all 3 pieces were processed
    assert call_count == 3, f"Expected 3 calls to process_next_download, got {call_count}"
    assert result == True, "Download processing should succeed"
    
    # Verify all pieces were stored
    assert len(streamer._chunk_data) == 1, "Should have data for chunk 0"
    assert 'complete' in streamer._chunk_data[0], "Should have complete data stored"
    
    print(f"SUCCESS: Processed {call_count} priority pieces")

if __name__ == "__main__":
    asyncio.run(test_download_loop_processes_multiple_priority_pieces())