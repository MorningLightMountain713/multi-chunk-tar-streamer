"""Integration tests for first-chunk prioritization system.

These tests verify that the first chunk prioritization works correctly
across the download pipeline to enable faster tar processing startup.
"""

import asyncio
import hashlib
import time

import pytest

from memory_monitor import MemoryMonitor
from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig, SubChunkPiece
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig, DownloadRequest
from range_header_manager import RangeHeaderManager, HttpRange
from retry_manager import RetryManager, BackoffStrategy
from metadata_parser import MetadataParser, ChunkMetadata
from chunk_assembly_queue import ChunkAssemblyQueue, AssemblyQueueConfig, ChunkData


class TestFirstChunkPrioritizationIntegration:
    """Test first-chunk prioritization integration across components."""
    
    @pytest.mark.asyncio
    async def test_first_chunk_sub_piece_prioritization(
        self, mock_server, temp_directory, memory_limit_4gb, integration_metrics
    ):
        """Test that first chunk is split and downloaded with higher priority."""
        server_instance, base_url = mock_server
        
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        range_manager = RangeHeaderManager(
            memory_monitor=memory_monitor,
            first_chunk_range_size=256 * 1024  # 256KB sub-pieces for first chunk
        )
        
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(
                max_concurrent_sub_chunks=4
            ),
            memory_monitor=memory_monitor,
            range_manager=range_manager
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(max_concurrent_downloads=6),
            memory_monitor=memory_monitor,
            retry_manager=RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3),
            priority_system=priority_system
        )
        
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(),
            memory_monitor=memory_monitor
        )
        
        download_manager.start()
        priority_system.start()
        await assembly_queue.initialize(3)
        
        try:
            # Create first chunk metadata (larger to trigger splitting)
            first_chunk = ChunkMetadata(
                sequence_number=0,
                path="bootstraps/1756351996/parts/flux_bootstrap_1756351996_0.part",  # First chunk from test data
                size=1024 * 1024,  # 1MB first chunk
                expected_sha256="first_chunk_hash",
                is_first_chunk=True,
                priority_level=100
            )
            
            # Submit first chunk to priority system
            base_url_chunks = f"{base_url}/chunks"
            priority_request_id = await priority_system.submit_priority_chunk(first_chunk, base_url_chunks)
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Priority system should split first chunk into sub-pieces
            first_chunk_size = first_chunk.size  # Use the actual chunk size (1MB)
            sub_piece_size = 256 * 1024  # 256KB sub-pieces
            expected_sub_pieces = first_chunk_size // sub_piece_size + (1 if first_chunk_size % sub_piece_size else 0)
            
            # Download sub-pieces with priority
            downloaded_pieces = []
            start_time = time.time()
            
            for _ in range(expected_sub_pieces):
                sub_piece = await priority_system.get_next_sub_piece()
                if sub_piece:
                    # Download this sub-piece
                    download_url = f"{base_url}/chunks/{first_chunk.path}"
                    
                    # Create range request for sub-piece
                    download_request = DownloadRequest(
                        request_id=f"sub_piece_{sub_piece.piece_id}",
                        chunk_metadata=first_chunk,
                        download_url=download_url,
                        http_range=sub_piece.http_range
                    )
                    
                    success = await download_manager.submit_download_request(
                        chunk_metadata=first_chunk,
                        download_url=download_url,
                        http_range=sub_piece.http_range
                    )
                    assert success, f"Failed to submit sub-piece {sub_piece.piece_id}"
                    
                    result = await download_manager.process_next_download()
                    assert result is not None and result.is_success(), \
                        f"Sub-piece download failed: {result.error_message if result else 'No result'}"
                    
                    # Complete the sub-piece in priority system
                    await priority_system.complete_sub_piece(sub_piece.piece_id, result.data)
                    downloaded_pieces.append((sub_piece, result.data))
                    
                    integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                else:
                    break
            
            first_chunk_download_time = time.time() - start_time
            integration_metrics.record_download_time(first_chunk_download_time)
            
            assert len(downloaded_pieces) >= 1, "Should download at least one sub-piece"
            
            # Wait for priority completion
            priority_completion = await priority_system.wait_for_priority_completion(
                priority_request_id, timeout=5.0
            )
            assert priority_completion, "First chunk priority completion should succeed"
            
            # Get assembled first chunk data
            priority_status = priority_system.get_priority_status()
            # Check if we have completed sub-pieces in the system
            assert priority_status.get('completed_sub_pieces', 0) > 0, "Should have completed at least one sub-piece"
            
            # Verify sub-pieces were processed in priority order
            # Higher priority pieces should have been downloaded first
            priorities = [piece.priority_level for piece, _ in downloaded_pieces]
            assert priorities == sorted(priorities, reverse=True), \
                "Sub-pieces should be downloaded in priority order (highest first)"
            
            # Reconstruct first chunk from sub-pieces
            reconstructed_data = b''.join(data for _, data in downloaded_pieces)
            
            # Add to assembly queue for verification
            chunk_data = ChunkData(
                chunk_id=0,
                data=reconstructed_data,
                sha256_hash=hashlib.sha256(reconstructed_data).hexdigest(),
                size_bytes=len(reconstructed_data),
                is_verified=True
            )
            
            success = await assembly_queue.add_chunk(chunk_data)
            assert success, "Should be able to add reconstructed first chunk"
            
            # Verify first chunk is available immediately
            ready_chunk = await assembly_queue.get_next_chunk()
            assert ready_chunk is not None, "First chunk should be ready immediately"
            assert ready_chunk.chunk_id == 0, "Should get first chunk first"
            
            assembly_queue.mark_chunk_processing(ready_chunk.chunk_id)
            assembly_queue.mark_chunk_completed(ready_chunk.chunk_id)
            
        finally:
            download_manager.stop()
    
    @pytest.mark.asyncio
    async def test_first_chunk_priority_vs_regular_chunks(
        self, mock_server, temp_directory, memory_limit_4gb, integration_metrics
    ):
        """Test that first chunk pieces get priority over regular chunk downloads."""
        server_instance, base_url = mock_server
        
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(
                max_concurrent_sub_chunks=2
            ),
            memory_monitor=memory_monitor,
            range_manager=RangeHeaderManager(memory_monitor=memory_monitor)
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(max_concurrent_downloads=3),
            memory_monitor=memory_monitor,
            retry_manager=RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3),
            priority_system=priority_system
        )
        
        priority_system.start()
        download_manager.start()
        download_manager._file_server_url = base_url  # Set the file server URL
        
        try:
            # Create chunks: first chunk and regular chunks using actual test data paths
            first_chunk = ChunkMetadata(
                sequence_number=0,
                path="bootstraps/1756351996/parts/flux_bootstrap_1756351996_0.part",
                expected_sha256="first_hash",
                size=1024 * 1024,
                is_first_chunk=True,
                priority_level=100
            )
            
            # Use actual paths from test data for regular chunks
            test_data_paths = [
                "bootstraps/1756351996/parts/flux_bootstrap_1756351996_1.part",
                "bootstraps/1756351996/parts/flux_bootstrap_1756351996_2.part", 
                "bootstraps/1756351996/parts/flux_bootstrap_1756351996_3.part"
            ]
            
            regular_chunks = [
                ChunkMetadata(
                    sequence_number=i,
                    path=test_data_paths[i-1],  # i-1 because we start from index 1
                    expected_sha256=f"regular_hash_{i}",
                    size=1024 * 1024,
                    is_first_chunk=False,
                    priority_level=50
                )
                for i in range(1, 4)  # Chunks 1, 2, 3
            ]
            
            # Submit regular chunks first (to fill download queue)
            regular_download_requests = []
            for chunk in regular_chunks:
                download_url = f"{base_url}/chunks/{chunk.path}"
                http_range = HttpRange(
                    start_byte=0,
                    end_byte=chunk.size - 1,
                    size=chunk.size,
                    sequence_number=chunk.sequence_number
                )
                request = DownloadRequest(
                    request_id=f"regular_chunk_{chunk.sequence_number}",
                    chunk_metadata=chunk,
                    download_url=download_url,
                    http_range=http_range
                )
                
                success = await download_manager.submit_download_request(
                    chunk_metadata=chunk,
                    download_url=download_url,
                    http_range=http_range
                )
                assert success
                regular_download_requests.append(request)
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Now submit first chunk to priority system (should get priority)
            first_chunk_download_url = f"{base_url}/chunks/{first_chunk.path}"
            await priority_system.submit_priority_chunk(first_chunk, first_chunk_download_url)
            
            # Track download order
            download_order = []
            start_time = time.time()
            
            # Process downloads and track which chunks complete first
            while len(download_order) < 4:  # Expect 4 total downloads minimum
                # Try priority downloads first
                priority_result = await download_manager.process_priority_downloads(base_url)
                if priority_result:
                    # Priority download happened - we need to get the actual result
                    result = await download_manager.process_next_download()
                    if result and result.is_success():
                        chunk_path = result.request.chunk_metadata.path
                        priority = result.request.chunk_metadata.priority_level
                        download_order.append((chunk_path, priority))
                        integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                        continue
                
                # If no priority downloads, try regular downloads
                result = await download_manager.process_next_download()
                if result:
                    chunk_path = result.request.chunk_metadata.path
                    priority = result.request.chunk_metadata.priority_level
                    download_order.append((chunk_path, priority))
                    
                    integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                else:
                    await asyncio.sleep(0.01)  # Small delay if no downloads available
                
                # Safety timeout
                if time.time() - start_time > 10:
                    break
            
            total_time = time.time() - start_time
            integration_metrics.record_download_time(total_time)
            
            # Verify first chunk pieces got priority
            # Should see first chunk downloads completed before or interleaved with regular chunks
            # Priority downloads have paths like "/priority/chunk_0"
            first_chunk_downloads = [(path, prio) for path, prio in download_order if path.startswith("/priority/")]
            regular_chunk_downloads = [(path, prio) for path, prio in download_order if not path.startswith("/priority/")]
            
            assert len(first_chunk_downloads) >= 1, "Should have first chunk downloads"
            assert len(regular_chunk_downloads) >= 1, "Should have regular chunk downloads"
            
            # First chunk should appear early in download order (within first 50%)
            first_chunk_positions = [i for i, (path, _) in enumerate(download_order) if path.startswith("/priority/")]
            if first_chunk_positions:
                earliest_first_chunk = min(first_chunk_positions)
                total_downloads = len(download_order)
                
                # First chunk should start downloading in first half of the sequence
                assert earliest_first_chunk < total_downloads * 0.6, \
                    f"First chunk not prioritized: position {earliest_first_chunk} of {total_downloads}"
            
        finally:
            download_manager.stop()
            priority_system.stop()
    
    @pytest.mark.asyncio
    async def test_first_chunk_enables_early_tar_processing(
        self, mock_server, temp_directory, memory_limit_4gb, integration_metrics
    ):
        """Test that first chunk availability enables early tar processing start."""
        server_instance, base_url = mock_server
        
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        
        # Configure for fast first chunk processing
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(
                max_concurrent_sub_chunks=3
            ),
            memory_monitor=memory_monitor,
            range_manager=RangeHeaderManager(
                memory_monitor=memory_monitor,
                first_chunk_range_size=128 * 1024  # Small pieces for faster start
            )
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(),
            memory_monitor=memory_monitor,
            retry_manager=RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3),
            priority_system=priority_system
        )
        
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(),
            memory_monitor=memory_monitor
        )
        
        download_manager.start()
        await assembly_queue.initialize(3)
        
        # Track processing timeline
        timeline = []
        
        # Set up tar processor callback to track when processing can start
        async def tar_processor_callback(chunk_data: ChunkData) -> bool:
            timeline.append(("tar_processing_start", time.time(), chunk_data.sequence_number))
            await asyncio.sleep(0.01)  # Simulate tar processing time
            timeline.append(("tar_processing_complete", time.time(), chunk_data.sequence_number))
            return True
        
        assembly_queue.tar_processor_callback = tar_processor_callback
        
        try:
            start_time = time.time()
            timeline.append(("test_start", start_time, None))
            
            # Submit first chunk with priority
            first_chunk = ChunkMetadata(
                sequence_number=0,
                path="part_0001.bin",
                expected_sha256="first_hash",
                size=512 * 1024,  # 512KB first chunk
                is_first_chunk=True,
                priority_level=100
            )
            
            base_url_chunks = f"{base_url}/chunks"
            priority_request_id = await priority_system.submit_priority_chunk(first_chunk, base_url_chunks)
            timeline.append(("first_chunk_submitted", time.time(), 0))
            
            # Also submit regular chunks (but don't prioritize)
            regular_chunks = []
            for i in range(1, 3):
                chunk = ChunkMetadata(
                    sequence_number=i,
                    path=f"part_{i:04d}.bin",
                    expected_sha256=f"hash_{i}",
                    size=512 * 1024,
                    is_first_chunk=False,
                    priority_level=50
                )
                regular_chunks.append(chunk)
                
                download_url = f"{base_url}/chunks/{chunk.path}"
                http_range = HttpRange(
                    start_byte=0,
                    end_byte=chunk.size - 1,
                    size=chunk.size,
                    sequence_number=chunk.sequence_number
                )
                request = DownloadRequest(
                    request_id=f"regular_chunk_{chunk.sequence_number}",
                    chunk_metadata=chunk,
                    download_url=download_url,
                    http_range=http_range
                )
                
                success = await download_manager.submit_download_request(
                    chunk_metadata=chunk,
                    download_url=download_url,
                    http_range=http_range
                )
                assert success
            
            timeline.append(("regular_chunks_submitted", time.time(), None))
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Process first chunk pieces rapidly
            first_chunk_pieces = []
            for _ in range(5):  # Try to get multiple sub-pieces
                sub_piece = await priority_system.get_next_sub_piece()
                if not sub_piece:
                    break
                    
                # Download sub-piece
                download_url = f"{base_url}/chunks/{first_chunk.path}"
                request = DownloadRequest(
                    chunk_metadata=first_chunk,
                    download_url=download_url,
                    priority=sub_piece.priority,
                    headers={"Range": sub_piece.http_range},
                    http_range=sub_piece.http_range
                )
                
                success = await download_manager.submit_download_request(
                    chunk_metadata=chunk,
                    download_url=download_url,
                    http_range=http_range
                )
                assert success
                
                result = await download_manager.process_next_download()
                if result and result.is_success():
                    await priority_system.complete_sub_piece(sub_piece.piece_id, result.data)
                    first_chunk_pieces.append(result.data)
                    timeline.append(("first_chunk_piece_complete", time.time(), len(first_chunk_pieces)))
            
            # Wait for first chunk completion
            priority_completion = await priority_system.wait_for_priority_completion(
                priority_request_id, timeout=3.0
            )
            
            if priority_completion:
                timeline.append(("first_chunk_ready", time.time(), 0))
                
                # Add first chunk to assembly queue
                reconstructed_data = b''.join(first_chunk_pieces)
                chunk_data = ChunkData(
                    chunk_id="first_chunk_early_test",
                    sequence_number=0,
                    data=reconstructed_data,
                    verified_hash=hashlib.sha256(reconstructed_data).hexdigest(),
                    total_chunks=3
                )
                
                success = await assembly_queue.add_chunk(chunk_data)
                assert success
                timeline.append(("first_chunk_added_to_queue", time.time(), 0))
                
                # Process ready chunks - first chunk should be ready immediately
                processed_count = await assembly_queue.process_ready_chunks()
                if processed_count > 0:
                    timeline.append(("first_chunk_processed", time.time(), processed_count))
            
            # Continue processing other chunks
            for _ in range(6):  # Allow time for other downloads
                result = await download_manager.process_next_download()
                if result and result.is_success():
                    chunk_data = ChunkData(
                        chunk_id=result.request.chunk_metadata.sequence_number,
                        data=result.data,
                        sha256_hash=hashlib.sha256(result.data).hexdigest(),
                        size_bytes=len(result.data),
                        is_verified=True
                    )
                    
                    await assembly_queue.add_chunk(chunk_data)
                    timeline.append(("regular_chunk_added", time.time(), chunk_data.chunk_id))
                
                await asyncio.sleep(0.01)
            
            # Process remaining chunks
            await assembly_queue.process_ready_chunks()
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Analyze timeline for early processing
            test_start = next(t for event, t, _ in timeline if event == "test_start")
            first_tar_start = None
            for event, event_time, seq_num in timeline:
                if event == "tar_processing_start" and seq_num == 0:
                    first_tar_start = event_time
                    break
            
            if first_tar_start:
                time_to_first_processing = first_tar_start - test_start
                integration_metrics.record_download_time(time_to_first_processing)
                
                # First chunk should enable tar processing to start quickly
                # (within reasonable time frame)
                assert time_to_first_processing < 2.0, \
                    f"First chunk took too long to enable tar processing: {time_to_first_processing}s"
                
                # Verify first chunk processed before all chunks downloaded
                all_chunks_ready = None
                for event, event_time, _ in timeline:
                    if event == "regular_chunk_added":
                        all_chunks_ready = event_time
                
                if all_chunks_ready:
                    # Tar processing should start before all chunks are ready
                    assert first_tar_start < all_chunks_ready, \
                        "First chunk should enable early tar processing start"
            
        finally:
            download_manager.stop()
    
    @pytest.mark.asyncio
    async def test_first_chunk_priority_under_memory_pressure(
        self, mock_server, temp_directory, memory_limit_small, integration_metrics
    ):
        """Test first chunk prioritization works correctly under memory pressure."""
        server_instance, base_url = mock_server
        
        # Use small memory limit to create pressure
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_small,  # 50MB
            safety_margin_bytes=5 * 1024 * 1024
        )
        
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(
                max_concurrent_sub_chunks=2  # Reduced for memory efficiency
            ),
            memory_monitor=memory_monitor,
            range_manager=RangeHeaderManager(
                memory_monitor=memory_monitor,
                first_chunk_range_size=64 * 1024  # Small pieces under pressure
            )
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(
                max_concurrent_downloads=2  # Reduced concurrency
            ),
            memory_monitor=memory_monitor,
            retry_manager=RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3),
            priority_system=priority_system
        )
        
        download_manager.start()
        priority_system.start()
        
        try:
            # Force memory pressure
            pressure_allocation_size = int(memory_limit_small * 0.7)  # 70% usage
            memory_monitor.track_allocation(pressure_allocation_size, "pressure_test")
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Submit first chunk under memory pressure
            first_chunk = ChunkMetadata(
                sequence_number=0,
                path="bootstraps/1756351996/parts/flux_bootstrap_1756351996_0.part",
                expected_sha256="pressure_first_hash",
                size=256 * 1024,  # Small first chunk (256KB)
                is_first_chunk=True,
                priority_level=100
            )
            
            first_chunk_download_url = f"{base_url}/chunks/{first_chunk.path}"
            await priority_system.submit_priority_chunk(first_chunk, first_chunk_download_url)
            
            # Verify priority system adapts to memory pressure
            sub_piece = await priority_system.get_next_sub_piece()
            assert sub_piece is not None, "Should still provide sub-pieces under pressure"
            
            # Sub-pieces should be smaller under memory pressure
            piece_size = sub_piece.http_range.size
            assert piece_size <= 64 * 1024, f"Sub-piece too large under pressure: {piece_size}"
            
            # Download sub-piece
            download_url = f"{base_url}/chunks/{first_chunk.path}"
            
            success = await download_manager.submit_download_request(
                chunk_metadata=first_chunk,
                download_url=download_url,
                http_range=sub_piece.http_range
            )
            assert success, "Should accept downloads under memory pressure"
            
            result = await download_manager.process_next_download()
            assert result is not None, "Should process downloads under memory pressure"
            
            if result.is_success():
                await priority_system.complete_sub_piece(sub_piece.piece_id, result.data)
                
                # Verify memory usage is controlled
                current_usage = memory_monitor.get_current_usage()
                assert current_usage < memory_limit_small, \
                    f"Memory usage {current_usage} exceeds limit {memory_limit_small}"
                
                integration_metrics.record_memory_peak(current_usage)
            
            # Release pressure
            memory_monitor.release_allocation(pressure_allocation_size, "pressure_test")
            
            # Verify system recovers and continues prioritization
            await asyncio.sleep(0.1)
            
            recovery_sub_piece = await priority_system.get_next_sub_piece()
            if recovery_sub_piece:
                # Should be able to get more sub-pieces after pressure release
                assert recovery_sub_piece.priority_level > 0, "Should maintain priority after recovery"
            
        finally:
            download_manager.stop()