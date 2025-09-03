"""
ChunkAssemblyQueue - Sequential chunk ordering for tar processing.

Maintains chunk sequence order, buffers out-of-order chunks efficiently,
and coordinates with tar processor while respecting memory constraints.

This component ensures chunks are processed in the correct order (0, 1, 2, ..., N)
even when they arrive out of sequence from the download manager.
"""

import asyncio
import logging
from typing import Optional, Dict, Callable, Any, List, Set
from dataclasses import dataclass
from enum import Enum

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from debug_logging import ChunkProcessingDebugger

logger = logging.getLogger(__name__)


class ChunkStatus(Enum):
    """Status of individual chunks in the assembly queue."""
    PENDING = "pending"
    DOWNLOADING = "downloading" 
    READY = "ready"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass
class ChunkData:
    """Data container for individual chunks."""
    chunk_id: int
    data: bytes
    sha256_hash: str
    size_bytes: int
    is_verified: bool = False


@dataclass
class AssemblyQueueConfig:
    """Configuration for ChunkAssemblyQueue."""
    max_buffer_size: int = 10
    memory_warning_threshold: float = 0.8
    memory_critical_threshold: float = 0.9
    processing_timeout_seconds: float = 30.0
    max_out_of_order_chunks: int = 5
    
    def __post_init__(self):
        if self.max_buffer_size <= 0:
            raise ValueError("max_buffer_size must be positive")
        if not 0.0 <= self.memory_warning_threshold <= 1.0:
            raise ValueError("memory_warning_threshold must be between 0 and 1")
        if not 0.0 <= self.memory_critical_threshold <= 1.0:
            raise ValueError("memory_critical_threshold must be between 0 and 1")
        if self.memory_warning_threshold >= self.memory_critical_threshold:
            raise ValueError("memory_warning_threshold must be less than memory_critical_threshold")
        if self.processing_timeout_seconds <= 0:
            raise ValueError("processing_timeout_seconds must be positive")
        if self.max_out_of_order_chunks < 0:
            raise ValueError("max_out_of_order_chunks must be non-negative")


@dataclass
class QueueStats:
    """Statistics about the assembly queue state."""
    total_chunks: int
    pending_chunks: int
    ready_chunks: int
    processing_chunks: int
    completed_chunks: int
    failed_chunks: int
    out_of_order_chunks: int
    memory_usage_bytes: int
    next_expected_chunk: int
    
    @property
    def progress_percent(self) -> float:
        if self.total_chunks == 0:
            return 0.0
        return (self.completed_chunks / self.total_chunks) * 100.0
    
    @property
    def is_complete(self) -> bool:
        return self.completed_chunks == self.total_chunks and self.failed_chunks == 0


class ChunkAssemblyQueue:
    """
    Sequential chunk assembly queue for tar processing.
    
    Maintains chunk order, buffers out-of-order chunks, and coordinates
    with tar processor while respecting memory constraints.
    
    Key responsibilities:
    - Accept verified chunks from download manager
    - Buffer out-of-order chunks until their turn
    - Process chunks sequentially (0, 1, 2, ..., N)
    - Track memory usage and apply backpressure
    - Coordinate with tar processor callback
    - Handle failures and retries
    """
    
    def __init__(
        self,
        config: AssemblyQueueConfig,
        memory_monitor: MemoryMonitor,
        tar_processor_callback: Optional[Callable[[ChunkData], asyncio.Future[bool]]] = None
    ):
        self.config = config
        self.memory_monitor = memory_monitor
        self.tar_processor_callback = tar_processor_callback
        self.debugger = ChunkProcessingDebugger(logger)
        
        # Chunk tracking
        self._chunks: Dict[int, ChunkData] = {}
        self._chunk_status: Dict[int, ChunkStatus] = {}
        self._next_expected_chunk = 0
        self._total_chunks = 0
        
        # Memory tracking
        self._memory_allocations: Dict[int, int] = {}
        
        # Processing coordination
        self._processing_lock = asyncio.Lock()
        self._shutdown_event = asyncio.Event()
        self._processing_tasks: Dict[int, asyncio.Task] = {}
        
        logger.info("ChunkAssemblyQueue initialized with config: %s", config)
        
    async def initialize(self, total_chunks: int) -> bool:
        """Initialize the queue with expected total chunks."""
        try:
            logger.info("Initializing ChunkAssemblyQueue with %d total chunks", total_chunks)
            
            if total_chunks < 0:
                logger.error("Invalid total_chunks: %d", total_chunks)
                return False
                
            self._total_chunks = total_chunks
            self._next_expected_chunk = 0
            
            # Clear any existing state
            self._chunks.clear()
            self._chunk_status.clear()
            self._memory_allocations.clear()
            self._processing_tasks.clear()
            self._shutdown_event.clear()
            
            logger.info("ChunkAssemblyQueue initialized successfully")
            return True
            
        except Exception as e:
            logger.error("Error initializing ChunkAssemblyQueue: %s", e)
            return False
        
    async def add_chunk(self, chunk_data: ChunkData) -> bool:
        """Add a verified chunk to the assembly queue."""
        try:
            if self._shutdown_event.is_set():
                logger.warning("Cannot add chunk after shutdown")
                return False
                
            if not chunk_data.is_verified:
                logger.warning("Rejecting unverified chunk %d", chunk_data.chunk_id)
                return False
                
            if chunk_data.chunk_id in self._chunks:
                logger.warning("Chunk %d already exists, rejecting duplicate", chunk_data.chunk_id)
                return False
                
            # Check memory constraints
            if not self.can_accept_chunk(chunk_data.chunk_id, chunk_data.size_bytes):
                logger.warning("Cannot accept chunk %d due to constraints", chunk_data.chunk_id)
                return False
                
            # Store chunk data - memory is already allocated by download manager
            # No need to double-allocate memory for assembled chunks
            self._chunks[chunk_data.chunk_id] = chunk_data
            self._chunk_status[chunk_data.chunk_id] = ChunkStatus.READY
            # Track size for monitoring but don't allocate again
            self._memory_allocations[chunk_data.chunk_id] = 0  # No additional allocation needed
            logger.debug("Added chunk %d (size: %d bytes)", chunk_data.chunk_id, chunk_data.size_bytes)
            
            # If tar processor is available, immediately try to process this chunk
            if self.tar_processor_callback:
                logger.debug("Tar processor available, attempting immediate processing of chunk %d", chunk_data.chunk_id)
                asyncio.create_task(self._trigger_processing())
            
            return True
            
        except Exception as e:
            logger.error("Error adding chunk %d: %s", chunk_data.chunk_id, e)
            return False
    
    async def _trigger_processing(self):
        """Trigger processing of ready chunks when new chunks are added."""
        try:
            processed = await self.process_ready_chunks()
            if processed > 0:
                logger.debug("Triggered processing completed %d chunks", processed)
            else:
                logger.debug("Triggered processing found no ready chunks")
        except Exception as e:
            logger.error("Error in triggered processing: %s", e)
        
    async def get_next_chunk(self) -> Optional[ChunkData]:
        """Get next chunk for tar processing in sequential order (0, 1, 2...)."""
        try:
            if self._shutdown_event.is_set():
                return None
            
            # Find the next sequential chunk that's ready
            if not hasattr(self, '_next_expected_chunk'):
                self._next_expected_chunk = 0
                
            chunk_id = self._next_expected_chunk
            
            # Check if the next expected chunk is ready
            if (chunk_id in self._chunks and 
                self._chunk_status.get(chunk_id) == ChunkStatus.READY):
                
                chunk_data = self._chunks[chunk_id]
                
                # Mark the chunk as processing
                self._chunk_status[chunk_id] = ChunkStatus.PROCESSING
                
                # Advance to next expected chunk
                self._next_expected_chunk += 1
                
                logger.debug("Retrieved and marked chunk %d as processing (sequential order)", chunk_id)
                return chunk_data
            else:
                # Next sequential chunk not ready yet
                if chunk_id in self._chunks:
                    status = self._chunk_status.get(chunk_id)
                    logger.debug("Chunk %d exists but not ready (status: %s)", chunk_id, status)
                else:
                    logger.debug("Chunk %d not available yet", chunk_id)
                return None
            
        except Exception as e:
            logger.error("Error getting next chunk: %s", e)
            return None
        
    async def mark_chunk_processing(self, chunk_id: int) -> bool:
        """Mark a chunk as currently being processed."""
        try:
            if chunk_id not in self._chunks:
                logger.warning("Cannot mark non-existent chunk %d as processing", chunk_id)
                return False
                
            if self._chunk_status.get(chunk_id) != ChunkStatus.READY:
                logger.warning("Chunk %d is not in READY status", chunk_id)
                return False
                
            self._chunk_status[chunk_id] = ChunkStatus.PROCESSING
            logger.debug("Marked chunk %d as processing", chunk_id)
            return True
            
        except Exception as e:
            logger.error("Error marking chunk %d as processing: %s", chunk_id, e)
            return False
        
    async def mark_chunk_completed(self, chunk_id: int) -> bool:
        """Mark a chunk as successfully processed."""
        try:
            logger.info("CHUNK_COMPLETION: Starting completion for chunk %d", chunk_id)
            
            if chunk_id not in self._chunks:
                logger.warning("Cannot mark non-existent chunk %d as completed", chunk_id)
                return False
                
            # Release memory allocation and chunk data
            if chunk_id in self._memory_allocations:
                # No need to release memory - it was never allocated by assembly queue
                del self._memory_allocations[chunk_id]
                
            # NOTE: Memory will be released ONLY after tar worker completion signal
            # DO NOT release memory here - this is premature and breaks memory accounting
                
            # Remove chunk data from memory after successful processing
            if chunk_id in self._chunks:
                del self._chunks[chunk_id]
                logger.info("CHUNK_COMPLETION: Released chunk %d data from assembly queue memory", chunk_id)
            else:
                logger.warning("CHUNK_COMPLETION: No chunk data found for chunk %d", chunk_id)
                
            # Update status
            self._chunk_status[chunk_id] = ChunkStatus.COMPLETED
            
            # Advance expected chunk counter logic:
            # - If chunk_id == next_expected_chunk: This chunk was marked processing manually, advance counter
            # - If chunk_id == next_expected_chunk - 1: This chunk was processed via get_next_chunk(), counter already advanced
            if chunk_id == self._next_expected_chunk:
                self._next_expected_chunk += 1
                logger.debug("Advanced next expected chunk to %d (manual processing)", self._next_expected_chunk)
            elif chunk_id == self._next_expected_chunk - 1:
                logger.debug("Completed chunk %d that was processed via get_next_chunk()", chunk_id)
            else:
                logger.warning("Completing chunk %d that doesn't match expected sequence (next=%d)", 
                             chunk_id, self._next_expected_chunk)
            
            logger.debug("Marked chunk %d as completed", chunk_id)
            return True
            
        except Exception as e:
            logger.error("Error marking chunk %d as completed: %s", chunk_id, e)
            return False
        
    async def mark_chunk_failed(self, chunk_id: int, error: str) -> bool:
        """Mark a chunk as failed and requiring retry."""
        try:
            if chunk_id not in self._chunks:
                logger.warning("Cannot mark non-existent chunk %d as failed", chunk_id)
                return False
                
            self._chunk_status[chunk_id] = ChunkStatus.FAILED
            logger.warning("Marked chunk %d as failed: %s", chunk_id, error)
            return True
            
        except Exception as e:
            logger.error("Error marking chunk %d as failed: %s", chunk_id, e)
            return False
        
    async def process_ready_chunks(self) -> int:
        """Process all ready chunks in sequence."""
        processed_count = 0
        
        try:
            async with self._processing_lock:
                while True:
                    # Check if shutdown requested
                    if self._shutdown_event.is_set():
                        logger.debug("Shutdown requested, stopping chunk processing")
                        break
                        
                    # Get next sequential chunk (automatically marks as processing)
                    next_chunk = await self.get_next_chunk()
                    if next_chunk is None:
                        # No more ready chunks available - don't log this as it's expected
                        break  # No more ready chunks
                        
                    # Only log when we actually start processing the first chunk in this batch
                    if processed_count == 0:
                        logger.debug("PROCESS_DEBUG: Starting batch processing with chunk %d", next_chunk.chunk_id)
                    logger.debug("PROCESS_DEBUG: Processing chunk %d", next_chunk.chunk_id)
                    
                    # Process chunk with tar processor
                    logger.debug("PROCESS_DEBUG: About to call _process_single_chunk for chunk %d", next_chunk.chunk_id)
                    success = await self._process_single_chunk(next_chunk)
                    logger.debug("PROCESS_DEBUG: _process_single_chunk returned %s for chunk %d", success, next_chunk.chunk_id)
                    
                    logger.debug("Chunk %d processing result: %s", next_chunk.chunk_id, success)
                    
                    if success:
                        await self.mark_chunk_completed(next_chunk.chunk_id)
                        processed_count += 1
                        logger.debug("Successfully processed chunk %d (total: %d)", next_chunk.chunk_id, processed_count)
                    else:
                        await self.mark_chunk_failed(next_chunk.chunk_id, "Tar processor failed")
                        logger.debug("Chunk %d failed, stopping processing", next_chunk.chunk_id)
                        break  # Stop on first failure to maintain sequence
                        
        except Exception as e:
            logger.error("Error processing ready chunks: %s", e)
            
        # Only log when chunks were actually processed
        if processed_count > 0:
            logger.info("Processed %d chunks in sequence", processed_count)
        return processed_count
        
    async def _process_single_chunk(self, chunk_data: ChunkData) -> bool:
        """Process a single chunk through the tar processor."""
        try:
            if self.tar_processor_callback is None:
                logger.warning("No tar processor callback configured")
                return False
                
            # Call tar processor callback
            result = self.tar_processor_callback(chunk_data)
            
            # Handle both Future and coroutine returns (for mocks)
            if asyncio.iscoroutine(result):
                success = await asyncio.wait_for(
                    result,
                    timeout=self.config.processing_timeout_seconds
                )
            elif isinstance(result, asyncio.Future):
                success = await asyncio.wait_for(
                    result,
                    timeout=self.config.processing_timeout_seconds
                )
            else:
                logger.error("Tar processor callback must return Future or coroutine")
                return False
                
            return bool(success)
            
        except asyncio.TimeoutError:
            logger.error("Timeout processing chunk %d", chunk_data.chunk_id)
            return False
        except Exception as e:
            logger.error("Error processing chunk %d: %s", chunk_data.chunk_id, e)
            return False
        
    def get_stats(self) -> QueueStats:
        """Get current queue statistics."""
        try:
            # Count chunks by status
            pending_chunks = 0
            processing_chunks = 0
            completed_chunks = 0
            failed_chunks = 0
            ready_chunks = 0
            out_of_order_chunks = 0
            
            for chunk_id, status in self._chunk_status.items():
                if status == ChunkStatus.PENDING:
                    pending_chunks += 1
                elif status == ChunkStatus.PROCESSING:
                    processing_chunks += 1
                elif status == ChunkStatus.COMPLETED:
                    completed_chunks += 1
                elif status == ChunkStatus.FAILED:
                    failed_chunks += 1
                elif status == ChunkStatus.READY:
                    # A chunk is "ready" only if it's the next expected sequential chunk
                    if chunk_id == self._next_expected_chunk:
                        ready_chunks += 1
                    else:
                        # This chunk is out of order (buffered until its turn)
                        out_of_order_chunks += 1
                    
            # Calculate memory usage
            memory_usage_bytes = sum(self._memory_allocations.values())
            
            return QueueStats(
                total_chunks=self._total_chunks,
                pending_chunks=pending_chunks,
                ready_chunks=ready_chunks,
                processing_chunks=processing_chunks,
                completed_chunks=completed_chunks,
                failed_chunks=failed_chunks,
                out_of_order_chunks=out_of_order_chunks,
                memory_usage_bytes=memory_usage_bytes,
                next_expected_chunk=self._next_expected_chunk
            )
            
        except Exception as e:
            logger.error("Error getting queue stats: %s", e)
            return QueueStats(0, 0, 0, 0, 0, 0, 0, 0, 0)
        
    def can_accept_chunk(self, chunk_id: int, size_bytes: int) -> bool:
        """Check if queue can accept a new chunk."""
        try:
            # Check shutdown status
            if self._shutdown_event.is_set():
                return False
                
            # Check buffer capacity
            current_buffer_size = len([
                chunk_id for chunk_id, status in self._chunk_status.items()
                if status in [ChunkStatus.READY, ChunkStatus.PROCESSING]
            ])
            
            if current_buffer_size >= self.config.max_buffer_size:
                logger.debug("Buffer full: %d/%d", current_buffer_size, self.config.max_buffer_size)
                return False
                
            # Check out-of-order limit
            out_of_order_count = 0
            for cid in self._chunks:
                if (cid > self._next_expected_chunk and 
                    self._chunk_status.get(cid) == ChunkStatus.READY):
                    out_of_order_count += 1
                    
            if (chunk_id > self._next_expected_chunk and 
                out_of_order_count >= self.config.max_out_of_order_chunks):
                logger.debug("Too many out-of-order chunks: %d/%d", 
                           out_of_order_count, self.config.max_out_of_order_chunks)
                return False
                
            # Check memory pressure
            pressure_level = self.memory_monitor.get_pressure_level()
            if pressure_level == MemoryPressureLevel.CRITICAL:
                logger.debug("Rejecting chunk due to critical memory pressure")
                return False
            elif pressure_level == MemoryPressureLevel.EMERGENCY:
                logger.debug("Rejecting chunk due to emergency memory pressure")
                return False
                
            # Check memory usage threshold
            usage_percent = self.memory_monitor.get_usage_percent()
            if usage_percent >= self.config.memory_critical_threshold * 100:
                logger.debug("Rejecting chunk due to memory usage: %.1f%%", usage_percent)
                return False
                
            return True
            
        except Exception as e:
            logger.error("Error checking if chunk can be accepted: %s", e)
            return False
        
    async def shutdown(self) -> None:
        """Graceful shutdown of the assembly queue."""
        try:
            logger.info("Starting ChunkAssemblyQueue shutdown")
            
            # Set shutdown flag
            self._shutdown_event.set()
            
            # Cancel any running processing tasks
            for task_id, task in self._processing_tasks.items():
                if not task.done():
                    task.cancel()
                    logger.debug("Cancelled processing task %d", task_id)
                    
            self._processing_tasks.clear()
            
            # NOTE: Memory will be released by tar completion monitoring, not here
            # Clearing memory allocations tracking (memory already released by tar completion)
            for chunk_id, size_bytes in self._memory_allocations.items():
                logger.debug("Clearing memory allocation tracking for chunk %d: %d bytes", chunk_id, size_bytes)
                
            self._memory_allocations.clear()
            
            # Clear chunk data
            self._chunks.clear()
            self._chunk_status.clear()
            
            logger.info("ChunkAssemblyQueue shutdown completed")
            
        except Exception as e:
            logger.error("Error during ChunkAssemblyQueue shutdown: %s", e)