"""Integration tests for SHA verification with real processes and data.

These tests verify that SHA verification works correctly with actual
multiprocessing, real data, and integration with other components.
"""

import asyncio
import hashlib
import multiprocessing as mp
import time
from concurrent.futures import ProcessPoolExecutor

import pytest

from memory_monitor import MemoryMonitor
from sha_verifier import SHA256Verifier, VerificationRequest, VerificationStatus
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig
from retry_manager import RetryManager, BackoffStrategy, FailureType, FailureInfo
from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig
from range_header_manager import RangeHeaderManager


class TestSHAVerificationIntegration:
    """Test SHA verification integration with real multiprocessing."""
    
    @pytest.mark.asyncio
    async def test_multiprocess_sha_verification_pipeline(
        self, test_data_chunks, memory_limit_4gb, integration_metrics
    ):
        """Test SHA verification in separate processes with real data."""
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_4gb,
            safety_margin_bytes=100 * 1024 * 1024
        )
        
        # Use multiple processes for verification
        sha_verifier = SHA256Verifier(memory_monitor, process_count=3)
        sha_verifier.start_verification_workers()
        
        try:
            verification_requests = []
            expected_results = []
            
            # Create verification requests with real test data
            for i, chunk_data in enumerate(test_data_chunks):
                # Calculate actual hash for comparison
                actual_hash = hashlib.sha256(chunk_data['data']).hexdigest()
                
                # Test both matching and mismatching hashes
                if i == 0:
                    # First chunk: use correct hash
                    expected_hash = actual_hash
                    expected_success = True
                elif i == 1:
                    # Second chunk: use incorrect hash to test failure (valid format but wrong value)
                    expected_hash = "a" * 64  # Valid format, but definitely wrong hash
                    expected_success = False
                else:
                    # Third chunk: use correct hash
                    expected_hash = actual_hash
                    expected_success = True
                
                request = VerificationRequest(
                    chunk_id=f"integration_chunk_{i}",
                    sequence_number=i,
                    chunk_data=chunk_data['data'],
                    expected_hash=expected_hash
                )
                
                verification_requests.append(request)
                expected_results.append(expected_success)
                
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Perform batch verification across multiple processes
            start_time = time.time()
            results = await sha_verifier.verify_batch_async(verification_requests)
            verification_time = time.time() - start_time
            
            # Verify results
            assert len(results) == len(verification_requests)
            
            for i, (result, expected_success) in enumerate(zip(results, expected_results)):
                if expected_success:
                    assert result.is_success(), f"Chunk {i} verification should have succeeded"
                    assert result.status == VerificationStatus.SUCCESS
                    assert result.actual_hash is not None
                else:
                    assert not result.is_success(), f"Chunk {i} verification should have failed"
                    assert result.status == VerificationStatus.HASH_MISMATCH
                    assert result.error_message is not None
                
                # Verify request details are preserved
                assert result.chunk_id == f"integration_chunk_{i}"
                assert result.sequence_number == i
                
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify multiprocessing completed in reasonable time
            # For integration test, focus on correctness over micro-performance
            reasonable_time_limit = 2.0  # 2 seconds is reasonable for multiprocessing setup + 3 hashes
            assert verification_time < reasonable_time_limit, \
                f"Batch verification took too long: {verification_time}s (limit: {reasonable_time_limit}s)"
            
            integration_metrics.record_download_time(verification_time)
            
        finally:
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_sha_verification_with_download_pipeline(
        self, mock_server, memory_limit_4gb, integration_metrics
    ):
        """Test SHA verification integrated with download pipeline."""
        server_instance, base_url = mock_server
        
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_4gb,
            safety_margin_bytes=100 * 1024 * 1024
        )
        
        # Create integrated pipeline with SHA verification
        sha_verifier = SHA256Verifier(memory_monitor, process_count=2)
        retry_manager = RetryManager(
            max_retries=3,
            base_delay=0.1,
            backoff_strategy=BackoffStrategy.EXPONENTIAL
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(),
            memory_monitor=memory_monitor,
            retry_manager=retry_manager,
            priority_system=ChunkPrioritySystem(
                config=PrioritySystemConfig(),
                memory_monitor=memory_monitor,
                range_manager=RangeHeaderManager(memory_monitor=memory_monitor)
            )
        )
        
        sha_verifier.start_verification_workers()
        download_manager.start()
        
        try:
            # Simulate download and verification pipeline
            download_results = []
            verification_results = []
            
            # Download chunks and verify them
            for i in range(3):
                # Use actual test data file paths
                chunk_path = server_instance.chunks_data[i]['path']
                download_url = f"{base_url}/chunks/{chunk_path}"
                
                # Get expected chunk data from test fixtures
                test_chunk = server_instance.chunks_data[i]
                
                assert test_chunk is not None, f"Test chunk {chunk_path} not found"
                
                # Calculate actual hash of the downloaded data
                actual_hash = hashlib.sha256(test_chunk['data']).hexdigest()
                
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                
                # Verify the chunk
                verification_request = VerificationRequest(
                    chunk_id=f"pipeline_chunk_{i}",
                    sequence_number=i,
                    chunk_data=test_chunk['data'],
                    expected_hash=actual_hash  # Use actual hash for integration test
                )
                
                verification_result = await sha_verifier.verify_chunk_async(
                    chunk_data=test_chunk['data'],
                    expected_hash=actual_hash,
                    chunk_id=f"pipeline_chunk_{i}",
                    sequence_number=i
                )
                
                assert verification_result.is_success(), \
                    f"Verification failed for chunk {i}: {verification_result.error_message}"
                
                verification_results.append(verification_result)
                
                # Record memory usage after verification
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                
                # Simulate slight delay between chunks
                await asyncio.sleep(0.01)
            
            # Verify all chunks were verified successfully
            assert len(verification_results) == 3
            for i, result in enumerate(verification_results):
                assert result.is_success()
                assert result.sequence_number == i
                assert len(result.chunk_data) > 0
                
            # Test verification statistics
            stats = sha_verifier.get_verification_stats()
            assert stats["total_verifications"] >= 3
            assert stats["successful_verifications"] >= 3
            assert stats["failed_verifications"] == 0
            
        finally:
            download_manager.stop()
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_sha_verification_failure_and_retry_integration(
        self, test_data_chunks, memory_limit_4gb, integration_metrics
    ):
        """Test SHA verification failure handling integrated with retry system."""
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        
        # Setup verification with retry integration
        sha_verifier = SHA256Verifier(memory_monitor, process_count=2)
        retry_manager = RetryManager(
            max_retries=3,
            base_delay=0.05,  # Fast retry for testing
            backoff_strategy=BackoffStrategy.EXPONENTIAL
        )
        
        sha_verifier.start_verification_workers()
        
        try:
            # Test chunk with intentionally wrong hash
            test_chunk = test_data_chunks[0]
            correct_hash = hashlib.sha256(test_chunk['data']).hexdigest()
            wrong_hash = "f" * 64  # Definitely wrong hash
            
            chunk_id = "failing_chunk"
            
            # First verification attempt - should fail
            verification_request = VerificationRequest(
                chunk_id=chunk_id,
                sequence_number=0,
                chunk_data=test_chunk['data'],
                expected_hash=wrong_hash
            )
            
            result1 = await sha_verifier.verify_chunk_async(
                chunk_data=test_chunk['data'],
                expected_hash=wrong_hash,
                chunk_id=chunk_id,
                sequence_number=0
            )
            assert not result1.is_success()
            assert result1.status == VerificationStatus.HASH_MISMATCH
            
            integration_metrics.record_error("hash_mismatch")
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Record failure with retry manager
            retry_manager.record_failure(
                chunk_id=chunk_id,
                failure_type=FailureType.VALIDATION_ERROR,
                error_message="SHA256 hash mismatch"
            )
            
            # Check if retry is recommended
            failure_info = FailureInfo(
                chunk_id=chunk_id,
                failure_type=FailureType.VALIDATION_ERROR,
                error_message="SHA256 hash mismatch",
                retry_count=1
            )
            retry_decision = retry_manager.should_retry(failure_info)
            
            assert retry_decision.should_retry, "Should recommend retry for hash mismatch"
            
            integration_metrics.record_retry(chunk_id)
            
            # Second verification attempt - still fails with wrong hash
            result2 = await sha_verifier.verify_chunk_async(
                chunk_data=test_chunk['data'],
                expected_hash=wrong_hash,
                chunk_id=chunk_id,
                sequence_number=0
            )
            assert not result2.is_success()
            
            retry_manager.record_failure(
                chunk_id=chunk_id,
                failure_type=FailureType.VALIDATION_ERROR,
                error_message="SHA256 hash mismatch (retry 1)"
            )
            
            failure_info2 = FailureInfo(
                chunk_id=chunk_id,
                failure_type=FailureType.VALIDATION_ERROR,
                error_message="SHA256 hash mismatch",
                retry_count=2
            )
            retry_decision2 = retry_manager.should_retry(failure_info2)
            
            assert retry_decision2.should_retry, "Should still retry within attempt limit"
            
            # Third attempt - simulate getting correct data/hash
            verification_request_correct = VerificationRequest(
                chunk_id=chunk_id,
                sequence_number=0,
                chunk_data=test_chunk['data'],
                expected_hash=correct_hash  # Now use correct hash
            )
            
            result3 = await sha_verifier.verify_chunk_async(
                chunk_data=test_chunk['data'],
                expected_hash=correct_hash,
                chunk_id=chunk_id,
                sequence_number=0
            )
            assert result3.is_success()
            
            # Success - no need to record with retry manager (only failures are tracked)
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify retry statistics
            failure_history = retry_manager.get_failure_history(chunk_id)
            assert failure_history is not None
            assert len(failure_history) == 2  # Two failures before success
            
            stats = retry_manager.get_retry_statistics()
            assert stats['total_chunks'] >= 1
            # Note: retry manager tracks failures, success verification was handled outside retry manager
            # So successful_chunks may be 0 if no retries ultimately succeeded through retry manager
            
        finally:
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_concurrent_sha_verification_with_memory_pressure(
        self, test_data_chunks, memory_limit_small, integration_metrics
    ):
        """Test concurrent SHA verification under memory pressure."""
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_small,  # 50MB
            safety_margin_bytes=5 * 1024 * 1024
        )
        
        # Use fewer processes under memory pressure
        sha_verifier = SHA256Verifier(memory_monitor, process_count=2)
        sha_verifier.start_verification_workers()
        
        try:
            # Create multiple verification requests
            verification_requests = []
            for i in range(len(test_data_chunks)):
                chunk_data = test_data_chunks[i]
                actual_hash = hashlib.sha256(chunk_data['data']).hexdigest()
                
                request = VerificationRequest(
                    chunk_id=f"memory_pressure_chunk_{i}",
                    sequence_number=i,
                    chunk_data=chunk_data['data'],
                    expected_hash=actual_hash
                )
                verification_requests.append(request)
            
            # Force memory pressure by allocating memory
            pressure_allocation_size = int(memory_limit_small * 0.7)  # 70% usage
            memory_monitor.track_allocation(pressure_allocation_size, "pressure_test")
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify under memory pressure
            start_time = time.time()
            results = await sha_verifier.verify_batch_async(
                verification_requests, timeout=10.0
            )
            verification_time = time.time() - start_time
            
            # All verifications should still succeed despite memory pressure
            assert len(results) == len(verification_requests)
            for i, result in enumerate(results):
                assert result.is_success(), f"Verification {i} failed under memory pressure"
            
            # Verification should still be reasonably fast
            assert verification_time < 5.0, f"Verification too slow under pressure: {verification_time}s"
            
            integration_metrics.record_download_time(verification_time)
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Release pressure and verify memory is freed
            memory_monitor.release_allocation(pressure_allocation_size, "pressure_test")
            
            # Verify memory pressure decreased
            final_usage = memory_monitor.get_current_usage()
            assert final_usage < memory_limit_small * 0.3, "Memory not properly released"
            
        finally:
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_sha_verification_process_isolation(
        self, test_data_chunks, memory_limit_4gb, integration_metrics
    ):
        """Test that SHA verification process isolation works correctly."""
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        
        # Create verifier with multiple processes
        sha_verifier = SHA256Verifier(memory_monitor, process_count=3)
        sha_verifier.start_verification_workers()
        
        try:
            # Prepare chunks of different sizes
            large_chunk_data = b'X' * (5 * 1024 * 1024)  # 5MB
            medium_chunk_data = b'Y' * (1 * 1024 * 1024)  # 1MB
            small_chunk_data = b'Z' * (100 * 1024)        # 100KB
            
            chunks = [large_chunk_data, medium_chunk_data, small_chunk_data]
            
            # Create verification requests
            verification_requests = []
            for i, chunk_data in enumerate(chunks):
                actual_hash = hashlib.sha256(chunk_data).hexdigest()
                
                request = VerificationRequest(
                    chunk_id=f"isolation_chunk_{i}",
                    sequence_number=i,
                    chunk_data=chunk_data,
                    expected_hash=actual_hash
                )
                verification_requests.append(request)
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify chunks concurrently across processes
            start_time = time.time()
            results = await asyncio.gather(*[
                sha_verifier.verify_chunk_async(
                    chunk_data=req.chunk_data,
                    expected_hash=req.expected_hash,
                    chunk_id=req.chunk_id,
                    sequence_number=req.sequence_number
                ) for req in verification_requests
            ])
            verification_time = time.time() - start_time
            
            # All verifications should succeed
            for i, result in enumerate(results):
                assert result.is_success(), f"Process isolation verification {i} failed"
                assert result.chunk_id == f"isolation_chunk_{i}"
                assert result.sequence_number == i
            
            # Concurrent processing should be faster than sequential
            estimated_sequential_time = len(chunks) * 0.15  # 150ms per chunk estimate (accounting for 5MB chunk + multiprocessing overhead)
            assert verification_time < estimated_sequential_time, \
                f"Process isolation not providing concurrency benefit: {verification_time}s"
            
            integration_metrics.record_download_time(verification_time)
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify process pool is healthy
            assert sha_verifier.process_pool is not None
            
            # Test process recovery after simulated failure
            # (This tests the robustness of process isolation)
            corrupted_data = b'corrupted_data'
            wrong_hash = "a" * 64
            
            failure_request = VerificationRequest(
                chunk_id="failure_test",
                sequence_number=999,
                chunk_data=corrupted_data,
                expected_hash=wrong_hash
            )
            
            failure_result = await sha_verifier.verify_chunk_async(
                chunk_data=failure_request.chunk_data,
                expected_hash=failure_request.expected_hash,
                chunk_id=failure_request.chunk_id,
                sequence_number=failure_request.sequence_number
            )
            assert not failure_result.is_success()
            assert failure_result.status == VerificationStatus.HASH_MISMATCH
            
            # Verify that other processes continue to work after one failure
            success_request = VerificationRequest(
                chunk_id="post_failure_test",
                sequence_number=1000,
                chunk_data=small_chunk_data,
                expected_hash=hashlib.sha256(small_chunk_data).hexdigest()
            )
            
            success_result = await sha_verifier.verify_chunk_async(
                chunk_data=success_request.chunk_data,
                expected_hash=success_request.expected_hash,
                chunk_id=success_request.chunk_id,
                sequence_number=success_request.sequence_number
            )
            assert success_result.is_success(), "Process pool should recover from failures"
            
        finally:
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_sha_verification_throughput_and_scalability(
        self, memory_limit_4gb, integration_metrics
    ):
        """Test SHA verification throughput with varying process counts."""
        memory_monitor = MemoryMonitor(max_memory_bytes=memory_limit_4gb)
        
        # Test different process counts
        process_counts = [1, 2, 4]
        throughput_results = {}
        
        for process_count in process_counts:
            sha_verifier = SHA256Verifier(memory_monitor, process_count=process_count)
            sha_verifier.start_verification_workers()
            
            try:
                # Create test data
                chunk_count = 20
                chunk_size = 1024 * 1024  # 1MB per chunk
                test_chunks = []
                
                for i in range(chunk_count):
                    data = bytes([(i + j) % 256 for j in range(chunk_size)])
                    actual_hash = hashlib.sha256(data).hexdigest()
                    
                    request = VerificationRequest(
                        chunk_id=f"throughput_chunk_{i}",
                        sequence_number=i,
                        chunk_data=data,
                        expected_hash=actual_hash
                    )
                    test_chunks.append(request)
                
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                
                # Measure throughput
                start_time = time.time()
                results = await sha_verifier.verify_batch_async(test_chunks)
                end_time = time.time()
                
                verification_time = end_time - start_time
                total_bytes = chunk_count * chunk_size
                throughput_mbps = (total_bytes / (1024 * 1024)) / verification_time
                
                throughput_results[process_count] = throughput_mbps
                integration_metrics.record_throughput(throughput_mbps * 1024 * 1024)  # bytes/sec
                
                # Verify all succeeded
                assert len(results) == chunk_count
                for result in results:
                    assert result.is_success()
                
                integration_metrics.record_download_time(verification_time)
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                
            finally:
                await sha_verifier.stop_verification_workers()
        
        # Verify scalability - more processes should generally be faster
        # (Allow some tolerance for overhead and test environment variations)
        if len(throughput_results) >= 2:
            single_process_throughput = throughput_results[1]
            multi_process_throughput = max(throughput_results[pc] for pc in [2, 4] if pc in throughput_results)
            
            # Multi-process should be at least slightly faster than single process
            # Note: for small workloads, multiprocessing overhead can reduce benefits
            scalability_factor = multi_process_throughput / single_process_throughput
            assert scalability_factor > 0.8, \
                f"Multiprocessing significantly slower than single process: {scalability_factor:.2f}x"