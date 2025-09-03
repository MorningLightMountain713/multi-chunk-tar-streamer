"""Integration tests for memory management across all components.

These tests verify that the 4GB memory constraint is enforced across
all components working together in realistic scenarios.
"""

import asyncio
import time
from pathlib import Path

import pytest

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from metadata_parser import MetadataParser
from range_header_manager import RangeHeaderManager
from sha_verifier import SHA256Verifier
from retry_manager import RetryManager, BackoffStrategy
from chunk_priority_system import ChunkPrioritySystem, PrioritySystemConfig
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig
from backpressure_coordinator import BackpressureCoordinator, BackpressureConfig
from chunk_assembly_queue import ChunkAssemblyQueue, AssemblyQueueConfig


class TestMemoryManagementIntegration:
    """Test memory management integration across components."""
    
    @pytest.mark.asyncio
    async def test_memory_constraint_enforcement_across_components(
        self, temp_directory, memory_limit_small, integration_metrics
    ):
        """Test that 4GB memory constraint is enforced across all components."""
        # Use small memory limit to trigger pressure quickly
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_small,  # 50MB for testing
            safety_margin_bytes=5 * 1024 * 1024,  # 5MB safety margin
            track_history=True
        )
        
        # Initialize all components with real instances
        metadata_parser = MetadataParser(
            memory_monitor=memory_monitor,
            first_chunk_max_pieces=20,
            max_sub_chunk_size=10 * 1024 * 1024,  # 10MB
            first_chunk_piece_size=2 * 1024 * 1024  # 2MB for first chunk pieces
        )
        
        range_manager = RangeHeaderManager(
            memory_monitor=memory_monitor,
            default_range_size=1024 * 1024,  # 1MB
            first_chunk_range_size=512 * 1024  # 512KB for first chunk
        )
        
        sha_verifier = SHA256Verifier(memory_monitor, process_count=2)
        retry_manager = RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3)
        
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(),
            memory_monitor=memory_monitor,
            range_manager=range_manager
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(max_concurrent_downloads=3),
            memory_monitor=memory_monitor,
            retry_manager=retry_manager,
            priority_system=priority_system
        )
        
        backpressure_coordinator = BackpressureCoordinator(
            config=BackpressureConfig(
                memory_warning_threshold=0.8,
                memory_critical_threshold=0.9,
                memory_emergency_threshold=0.95
            ),
            memory_monitor=memory_monitor,
            download_manager=download_manager,
            priority_system=priority_system
        )
        
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(),
            memory_monitor=memory_monitor
        )
        
        # Start components
        sha_verifier.start_verification_workers()
        download_manager.start()
        backpressure_coordinator.start()
        await assembly_queue.initialize(10)
        
        try:
            # Simulate memory pressure by allocating chunks that exceed limit
            initial_memory = memory_monitor.get_current_usage()
            integration_metrics.record_memory_peak(initial_memory)
            
            # Allocate memory progressively until we hit pressure thresholds
            allocations = []
            chunk_size = 5 * 1024 * 1024  # 5MB chunks
            
            for i in range(15):  # Try to allocate 75MB total (exceeds 50MB limit)
                allocation_id = f"test_chunk_{i}"
                success = memory_monitor.track_allocation(chunk_size, tag=allocation_id)
                
                if success:
                    allocations.append(allocation_id)
                    current_usage = memory_monitor.get_current_usage()
                    pressure_level = memory_monitor.get_pressure_level()
                    integration_metrics.record_memory_peak(current_usage)
                    
                    # Test that backpressure coordinator responds to memory pressure
                    signal = await backpressure_coordinator.analyze_system_pressure()
                    
                    if pressure_level == MemoryPressureLevel.WARNING:
                        assert signal.action.name in ['REDUCE_CONCURRENCY', 'MAINTAIN_CURRENT']
                    elif pressure_level == MemoryPressureLevel.CRITICAL:
                        assert signal.action.name in ['PAUSE_DOWNLOADS', 'REDUCE_CONCURRENCY']
                    elif pressure_level == MemoryPressureLevel.EMERGENCY:
                        assert signal.action.name == 'EMERGENCY_CLEANUP'
                        break
                else:
                    # Memory allocation should fail before hitting hard limit
                    assert memory_monitor.get_pressure_level() in [
                        MemoryPressureLevel.CRITICAL, 
                        MemoryPressureLevel.EMERGENCY
                    ]
                    break
                    
                # Small delay to allow pressure monitoring
                await asyncio.sleep(0.01)
            
            # Verify memory constraint was enforced
            final_usage = memory_monitor.get_current_usage()
            assert final_usage <= memory_limit_small, \
                f"Memory usage {final_usage} exceeded limit {memory_limit_small}"
            
            # Test that components respond appropriately to memory pressure
            pressure_level = memory_monitor.get_pressure_level()
            if pressure_level in [MemoryPressureLevel.CRITICAL, MemoryPressureLevel.EMERGENCY]:
                # Verify backpressure coordinator took action
                signal = await backpressure_coordinator.analyze_system_pressure()
                assert signal.severity > 0.8
                
                # Verify download manager responds to pressure
                assert download_manager.get_download_statistics()["active_downloads"] <= 1
            
            # Clean up allocations
            for allocation_id in allocations:
                memory_monitor.release_allocation(chunk_size, allocation_id)
            
            # Verify memory was released
            await asyncio.sleep(0.1)  # Allow cleanup
            final_usage_after_cleanup = memory_monitor.get_current_usage()
            assert final_usage_after_cleanup < final_usage
            
        finally:
            # Clean shutdown
            backpressure_coordinator.stop()
            download_manager.stop()
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_memory_pressure_cascade_across_components(
        self, temp_directory, memory_limit_small, integration_metrics
    ):
        """Test that memory pressure cascades correctly across all components."""
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_small,
            safety_margin_bytes=2 * 1024 * 1024,
            track_history=True
        )
        
        # Create component chain
        retry_manager = RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3)
        range_manager = RangeHeaderManager(memory_monitor=memory_monitor)
        
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(),
            memory_monitor=memory_monitor,
            range_manager=range_manager
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(max_concurrent_downloads=5),
            memory_monitor=memory_monitor,
            retry_manager=retry_manager,
            priority_system=priority_system
        )
        
        backpressure_coordinator = BackpressureCoordinator(
            config=BackpressureConfig(
                memory_warning_threshold=0.7,
                memory_critical_threshold=0.85,
                memory_emergency_threshold=0.95,
                enable_emergency_actions=True
            ),
            memory_monitor=memory_monitor,
            download_manager=download_manager,
            priority_system=priority_system
        )
        
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(),
            memory_monitor=memory_monitor
        )
        
        download_manager.start()
        backpressure_coordinator.start()
        await assembly_queue.initialize(5)
        
        try:
            # Force memory pressure by consuming most available memory
            large_allocation_size = int(memory_limit_small * 0.8)  # 80% of limit
            success = memory_monitor.track_allocation(large_allocation_size, "pressure_test")
            assert success, "Should be able to allocate 80% of memory"
            
            integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
            
            # Verify pressure level escalated
            pressure_level = memory_monitor.get_pressure_level()
            assert pressure_level in [MemoryPressureLevel.WARNING, MemoryPressureLevel.CRITICAL]
            
            # Test cascade: backpressure coordinator should signal pressure
            signal = await backpressure_coordinator.analyze_system_pressure()
            assert signal.severity >= 0.7
            
            # Apply the signal and verify components respond
            await backpressure_coordinator.apply_backpressure_signal(signal)
            
            # Check that download manager reduced concurrency
            initial_concurrency = download_manager.config.max_concurrent_downloads
            await asyncio.sleep(0.1)  # Allow adjustment time
            
            # Verify concurrency was reduced under pressure
            active_downloads = download_manager.get_download_statistics()["active_downloads"]
            assert active_downloads < initial_concurrency
            
            # Test assembly queue response to memory pressure
            can_accept = assembly_queue.can_accept_chunk(chunk_id=999, size_bytes=1024*1024)
            if pressure_level == MemoryPressureLevel.CRITICAL:
                # At critical level, queue should be more selective
                assert not can_accept or assembly_queue.get_stats().buffered_chunks < 2
            
            # Release pressure and verify recovery
            memory_monitor.release_allocation(large_allocation_size, "pressure_test")
            await asyncio.sleep(0.2)  # Allow recovery time
            
            # Verify pressure level decreased
            recovered_pressure = memory_monitor.get_pressure_level()
            assert recovered_pressure.value < pressure_level.value
            
            # Verify components recovered
            recovery_signal = await backpressure_coordinator.analyze_system_pressure()
            assert recovery_signal.severity < signal.severity
            
        finally:
            backpressure_coordinator.stop()
            download_manager.stop()
    
    @pytest.mark.asyncio
    async def test_memory_tracking_accuracy_across_components(
        self, temp_directory, memory_limit_4gb, integration_metrics
    ):
        """Test that memory tracking remains accurate across component interactions."""
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_4gb,
            safety_margin_bytes=200 * 1024 * 1024,  # 200MB safety
            track_history=True
        )
        
        # Create multiple components that will allocate and release memory
        components = []
        
        # Metadata parser
        metadata_parser = MetadataParser(
            memory_monitor=memory_monitor
        )
        components.append(metadata_parser)
        
        # SHA verifier
        sha_verifier = SHA256Verifier(memory_monitor, process_count=4)
        sha_verifier.start_verification_workers()
        components.append(sha_verifier)
        
        # Assembly queue
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(), memory_monitor=memory_monitor
        )
        await assembly_queue.initialize(20)
        components.append(assembly_queue)
        
        try:
            initial_usage = memory_monitor.get_current_usage()
            integration_metrics.record_memory_peak(initial_usage)
            
            # Simulate realistic allocation patterns
            allocation_history = []
            
            for round_num in range(10):  # 10 rounds of allocation/release
                # Allocate varying sizes to simulate chunks
                chunk_sizes = [
                    1024 * 1024,      # 1MB
                    2 * 1024 * 1024,  # 2MB  
                    512 * 1024,       # 512KB
                    4 * 1024 * 1024,  # 4MB
                ]
                
                round_allocations = []
                for i, size in enumerate(chunk_sizes):
                    allocation_id = f"round_{round_num}_chunk_{i}"
                    success = memory_monitor.track_allocation(size, tag=allocation_id)
                    
                    if success:
                        round_allocations.append((allocation_id, size))
                        current_usage = memory_monitor.get_current_usage()
                        integration_metrics.record_memory_peak(current_usage)
                    else:
                        # Should only fail if we're near the limit
                        usage_percent = memory_monitor.get_usage_percent()
                        assert usage_percent > 0.9, f"Allocation failed at {usage_percent:.1%} usage"
                        break
                
                allocation_history.extend(round_allocations)
                
                # Verify tracking accuracy
                expected_usage = initial_usage + sum(size for _, size in allocation_history)
                actual_usage = memory_monitor.get_current_usage()
                
                # Allow small tolerance for internal overhead
                tolerance = 1024 * 1024  # 1MB tolerance
                assert abs(actual_usage - expected_usage) <= tolerance, \
                    f"Memory tracking inaccurate: expected {expected_usage}, got {actual_usage}"
                
                # Release some allocations (simulate chunk processing completion)
                if len(round_allocations) > 2:
                    for allocation_id, size in round_allocations[:2]:
                        memory_monitor.release_allocation(size, allocation_id)
                        allocation_history.remove((allocation_id, size))
                
                await asyncio.sleep(0.01)  # Small delay between rounds
            
            # Final cleanup and verification
            for allocation_id, size in allocation_history:
                memory_monitor.release_allocation(size, allocation_id)
            
            await asyncio.sleep(0.1)
            final_usage = memory_monitor.get_current_usage()
            
            # Should return close to initial usage (allowing for component overhead)
            overhead_tolerance = 10 * 1024 * 1024  # 10MB tolerance for component overhead
            assert abs(final_usage - initial_usage) <= overhead_tolerance, \
                f"Memory leak detected: started with {initial_usage}, ended with {final_usage}"
                
        finally:
            await sha_verifier.stop_verification_workers()
    
    @pytest.mark.asyncio
    async def test_emergency_memory_recovery(
        self, temp_directory, memory_limit_small, integration_metrics
    ):
        """Test emergency memory recovery procedures."""
        memory_monitor = MemoryMonitor(
            max_memory_bytes=memory_limit_small,
            safety_margin_bytes=1 * 1024 * 1024,  # Very small safety margin
            track_history=True
        )
        
        # Setup components for emergency scenario
        priority_system = ChunkPrioritySystem(
            config=PrioritySystemConfig(),
            memory_monitor=memory_monitor,
            range_manager=RangeHeaderManager(memory_monitor=memory_monitor)
        )
        
        download_manager = ChunkDownloadManager(
            config=DownloadManagerConfig(max_concurrent_downloads=10),
            memory_monitor=memory_monitor,
            retry_manager=RetryManager(backoff_strategy=BackoffStrategy.EXPONENTIAL, max_retries=3),
            priority_system=priority_system
        )
        
        backpressure_coordinator = BackpressureCoordinator(
            config=BackpressureConfig(
                memory_emergency_threshold=0.95,
                enable_emergency_actions=True,
                emergency_cleanup_delay_seconds=1.0  # Fast recovery for testing
            ),
            memory_monitor=memory_monitor,
            download_manager=download_manager,
            priority_system=priority_system
        )
        
        assembly_queue = ChunkAssemblyQueue(
            config=AssemblyQueueConfig(),
            memory_monitor=memory_monitor
        )
        
        download_manager.start()
        backpressure_coordinator.start()
        await assembly_queue.initialize(5)
        
        try:
            # Force emergency conditions
            emergency_allocation_size = int(memory_limit_small * 0.96)  # 96% usage
            success = memory_monitor.track_allocation(emergency_allocation_size, "emergency_test")
            
            if success:  # If we can allocate this much, we should be in emergency
                integration_metrics.record_memory_peak(memory_monitor.get_current_usage())
                
                # Verify emergency state
                pressure_level = memory_monitor.get_pressure_level()
                assert pressure_level == MemoryPressureLevel.EMERGENCY
                
                # Backpressure coordinator should trigger emergency response
                signal = await backpressure_coordinator.analyze_system_pressure()
                assert signal.action.name == 'EMERGENCY_CLEANUP'
                assert signal.severity >= 0.95
                
                # Apply emergency measures
                await backpressure_coordinator.apply_backpressure_signal(signal)
                
                # Verify emergency actions taken
                # Downloads should be paused/minimized
                active_downloads = download_manager.get_download_statistics()["active_downloads"]
                assert active_downloads == 0, "All downloads should be paused in emergency"
                
                # Assembly queue should reject new chunks
                assert not assembly_queue.can_accept_chunk(chunk_id=999, size_bytes=1024*1024), \
                    "Assembly queue should reject chunks in emergency"
                
                # Simulate emergency recovery by releasing memory
                memory_monitor.release_allocation(emergency_allocation_size, "emergency_test")
                await asyncio.sleep(0.2)  # Allow recovery
                
                # Verify recovery
                recovered_level = memory_monitor.get_pressure_level()
                assert recovered_level != MemoryPressureLevel.EMERGENCY
                
                recovery_signal = await backpressure_coordinator.analyze_system_pressure()
                assert recovery_signal.action.name != 'EMERGENCY_CLEANUP'
                
            else:
                # If allocation failed, verify it was due to safety margin
                usage_percent = memory_monitor.get_usage_percent()
                assert usage_percent > 0.9, "Allocation should fail due to memory pressure"
                
        finally:
            backpressure_coordinator.stop()
            download_manager.stop()