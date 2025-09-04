"""SHA256 verification service for chunked downloads with multiprocessing."""

from __future__ import annotations

import asyncio
import hashlib
import multiprocessing as mp
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional, Dict, Any, Set, Callable
import logging

from memory_monitor import MemoryMonitor


logger = logging.getLogger(__name__)


class VerificationStatus(Enum):
    """Status of chunk verification."""
    SUCCESS = "success"
    HASH_MISMATCH = "hash_mismatch"
    INVALID_HASH_FORMAT = "invalid_hash_format"
    MEMORY_ERROR = "memory_error"
    PROCESSING_ERROR = "processing_error"
    TIMEOUT = "timeout"


class ChunkVerificationError(Exception):
    """Exception raised during chunk verification."""
    pass


@dataclass
class VerificationRequest:
    """Request for chunk verification."""
    chunk_data: bytes
    expected_hash: str
    chunk_id: str
    sequence_number: int = 0
    timestamp: float = field(default_factory=time.time)


@dataclass
class VerificationResult:
    """Result of chunk verification."""
    chunk_id: str
    sequence_number: int
    status: VerificationStatus
    actual_hash: Optional[str] = None
    expected_hash: Optional[str] = None
    chunk_data: Optional[bytes] = None
    verification_time: float = 0.0
    error_message: Optional[str] = None
    timestamp: float = field(default_factory=time.time)
    
    def is_success(self) -> bool:
        """Check if verification was successful."""
        return self.status == VerificationStatus.SUCCESS


def _verification_worker(request: VerificationRequest) -> VerificationResult:
    """
    Worker function for SHA256 verification in separate process.
    
    Args:
        request: Verification request with chunk data and expected hash
        
    Returns:
        VerificationResult with verification status and details
    """
    # Set up logging for worker process
    import os
    worker_logger = logging.getLogger(f"sha_worker_{os.getpid()}")
    if not worker_logger.handlers:
        handler = logging.FileHandler(f'/home/fluxadm/streamer_dev/logs/sha_worker_{os.getpid()}.log')
        formatter = logging.Formatter(
            '%(asctime)s.%(msecs)03d [%(levelname)s] PID:%(process)d %(name)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        handler.setFormatter(formatter)
        worker_logger.addHandler(handler)
        worker_logger.setLevel(logging.INFO)
    
    data_size = len(request.chunk_data) if request.chunk_data is not None else 0
    worker_logger.info(f"🔐 Worker processing SHA256 verification for {request.chunk_id} ({data_size} bytes)")
    start_time = time.time()
    
    try:
        # Validate hash format first
        if not _validate_hash_format_worker(request.expected_hash):
            return VerificationResult(
                chunk_id=request.chunk_id,
                sequence_number=request.sequence_number,
                status=VerificationStatus.INVALID_HASH_FORMAT,
                expected_hash=request.expected_hash,
                verification_time=time.time() - start_time,
                error_message=f"Invalid hash format: {request.expected_hash}"
            )
        
        # Handle None or empty data
        if request.chunk_data is None:
            return VerificationResult(
                chunk_id=request.chunk_id,
                sequence_number=request.sequence_number,
                status=VerificationStatus.PROCESSING_ERROR,
                expected_hash=request.expected_hash,
                verification_time=time.time() - start_time,
                error_message="Chunk data is None"
            )
        
        # Calculate actual hash using streaming approach for memory efficiency
        actual_hash = _calculate_hash_streaming_worker(request.chunk_data)
        
        # Compare hashes
        if actual_hash.lower() == request.expected_hash.lower():
            status = VerificationStatus.SUCCESS
            error_message = None
        else:
            status = VerificationStatus.HASH_MISMATCH
            error_message = f"Hash mismatch: expected {request.expected_hash}, got {actual_hash}"
        
        # Log completion
        verification_time = time.time() - start_time
        if status == VerificationStatus.SUCCESS:
            worker_logger.info(f"✅ SHA256 verification SUCCESS for {request.chunk_id} in {verification_time:.3f}s")
        else:
            worker_logger.error(f"❌ SHA256 verification FAILED for {request.chunk_id}: {error_message}")
        
        return VerificationResult(
            chunk_id=request.chunk_id,
            sequence_number=request.sequence_number,
            status=status,
            actual_hash=actual_hash,
            expected_hash=request.expected_hash,
            chunk_data=request.chunk_data if status == VerificationStatus.SUCCESS else None,
            verification_time=verification_time,
            error_message=error_message
        )
        
    except Exception as e:
        worker_logger.error(f"🚨 SHA256 verification EXCEPTION for {request.chunk_id}: {e}")
        return VerificationResult(
            chunk_id=request.chunk_id,
            sequence_number=request.sequence_number,
            status=VerificationStatus.PROCESSING_ERROR,
            expected_hash=request.expected_hash,
            verification_time=time.time() - start_time,
            error_message=str(e)
        )


def _validate_hash_format_worker(hash_str: str) -> bool:
    """Validate SHA256 hash format in worker process."""
    if not hash_str or len(hash_str) != 64:
        return False
    
    try:
        # Check if it's valid hexadecimal
        int(hash_str, 16)
        # Accept both lowercase and uppercase, but prefer lowercase
        return True
    except ValueError:
        return False


def _calculate_hash_streaming_worker(data: bytes, chunk_size: int = 65536) -> str:
    """Calculate SHA256 hash using streaming approach in worker process."""
    hash_obj = hashlib.sha256()
    
    # Process data in chunks to avoid memory issues
    for i in range(0, len(data), chunk_size):
        chunk = data[i:i + chunk_size]
        hash_obj.update(chunk)
    
    return hash_obj.hexdigest()


class SHA256Verifier:
    """
    SHA256 verification service using multiprocessing for non-blocking operation.
    
    Handles verification of downloaded chunks in separate processes to avoid
    blocking the main asyncio event loop. Integrates with memory monitoring
    to ensure verification doesn't exceed memory limits.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        process_count: Optional[int] = None,
        verification_timeout: float = 30.0,
        max_queue_size: int = 100
    ):
        """
        Initialize SHA256 verifier.
        
        Args:
            memory_monitor: Memory monitor for tracking allocations
            process_count: Number of worker processes (defaults to CPU count)
            verification_timeout: Timeout for individual verifications in seconds
            max_queue_size: Maximum size of verification queues
        """
        if process_count is not None and process_count <= 0:
            raise ValueError(f"process_count must be > 0, got {process_count}")
        
        self.memory_monitor = memory_monitor
        self.process_count = process_count or mp.cpu_count()
        self.verification_timeout = verification_timeout
        self.max_queue_size = max_queue_size
        
        # Process pool and queues - created lazily when needed
        self.process_pool: Optional[ProcessPoolExecutor] = None
        self.verification_queue: Optional[mp.Queue] = None
        self.result_queue: Optional[mp.Queue] = None
        
        # Statistics tracking
        self.stats = {
            "total_verifications": 0,
            "successful_verifications": 0,
            "failed_verifications": 0,
            "total_bytes_verified": 0,
            "total_verification_time": 0.0,
            "start_time": time.time()
        }
        
        # Streaming part verification state
        self._part_states: Dict[int, Dict] = {}  # part_id -> {hash_obj, chunks, expected_chunks, expected_hash}
        self._completed_parts: Set[int] = set()
        self._processing_parts: Set[int] = set()  # Parts currently being verified/forwarded
        
        # Async locks for thread-safe part processing
        self._part_locks: Dict[int, asyncio.Lock] = {}
        
        # Reference to tar worker queue for forwarding verified parts
        self.tar_worker_queue: Optional[mp.Queue] = None
        
        # Callback to notify main process when parts are completed
        self._part_completion_callback: Optional[Callable[[int], None]] = None
        
        logger.info(
            f"SHA256Verifier initialized: {self.process_count} processes, "
            f"timeout={verification_timeout}s, max_queue={max_queue_size}"
        )

    def start_verification_workers(self) -> None:
        """Start the verification worker processes."""
        if self.process_pool is not None:
            logger.warning("Verification workers already started")
            return
        
        # Create queues when starting workers
        self.verification_queue = mp.Queue(self.max_queue_size)
        self.result_queue = mp.Queue(self.max_queue_size)
        
        self.process_pool = ProcessPoolExecutor(
            max_workers=self.process_count,
            mp_context=mp.get_context('spawn')  # Use spawn for better isolation
        )
        
        logger.info(f"Started {self.process_count} verification worker processes")

    async def stop_verification_workers(self) -> None:
        """Stop the verification worker processes and cleanup."""
        if self.process_pool is None:
            return
        
        logger.info("Stopping verification workers...")
        
        # Shutdown the process pool
        self.process_pool.shutdown(wait=True)
        self.process_pool = None
        
        # Clear and close queues properly to prevent semaphore leaks
        if self.verification_queue is not None:
            while not self.verification_queue.empty():
                try:
                    self.verification_queue.get_nowait()
                except:
                    break
            
            try:
                self.verification_queue.close()
                self.verification_queue.join_thread()
            except Exception as e:
                logger.warning(f"Error closing verification queue: {e}")
            finally:
                self.verification_queue = None
        
        if self.result_queue is not None:
            while not self.result_queue.empty():
                try:
                    self.result_queue.get_nowait()
                except:
                    break
            
            try:
                self.result_queue.close()
                self.result_queue.join_thread()
            except Exception as e:
                logger.warning(f"Error closing result queue: {e}")
            finally:
                self.result_queue = None
        
        logger.info("Verification workers stopped and resources cleaned")

    def is_running(self) -> bool:
        """Check if verification workers are running."""
        return self.process_pool is not None

    async def verify_chunk_async(
        self,
        chunk_data: bytes,
        expected_hash: str,
        chunk_id: str,
        sequence_number: int = 0,
        timeout: Optional[float] = None
    ) -> VerificationResult:
        """
        Verify a chunk asynchronously.
        
        Args:
            chunk_data: Raw chunk data to verify
            expected_hash: Expected SHA256 hash (lowercase hex)
            chunk_id: Unique identifier for the chunk
            sequence_number: Sequence number for ordering
            timeout: Verification timeout (uses default if None)
            
        Returns:
            VerificationResult with verification status and data
        """
        if not self.is_running():
            raise ChunkVerificationError("Verification workers not started")
        
        # NOTE: Memory allocation happens ONLY before download starts, not during SHA verification
        # The data is already in memory from the download process
        chunk_size = len(chunk_data) if chunk_data else 0
        
        try:
            # Create verification request
            request = VerificationRequest(
                chunk_data=chunk_data,
                expected_hash=expected_hash,
                chunk_id=chunk_id,
                sequence_number=sequence_number
            )
            
            # Submit to process pool using run_in_executor directly
            loop = asyncio.get_running_loop()
            if self.process_pool is None:
                raise RuntimeError("SHA256Verifier is not started")
            
            # Submitting to process pool
            
            # Wait for result with timeout
            timeout_val = timeout or self.verification_timeout
            try:
                # Calling run_in_executor
                result = await asyncio.wait_for(
                    loop.run_in_executor(self.process_pool, _verification_worker, request),
                    timeout=timeout_val
                )
                # Run_in_executor completed
                # Free the request object after processing
                del request
            except asyncio.TimeoutError:
                result = VerificationResult(
                    chunk_id=chunk_id,
                    sequence_number=sequence_number,
                    status=VerificationStatus.TIMEOUT,
                    expected_hash=expected_hash,
                    error_message=f"Verification timeout after {timeout_val}s"
                )
            
            # Update statistics
            self._update_stats(result, chunk_size)
            
            return result
            
        finally:
            # NOTE: Memory will be released after tar worker completion, not here
            # The data is still in memory and being processed by the tar worker
            pass

    async def verify_batch_async(
        self,
        requests: List[VerificationRequest],
        timeout: Optional[float] = None
    ) -> List[VerificationResult]:
        """
        Verify multiple chunks concurrently.
        
        Args:
            requests: List of verification requests
            timeout: Total timeout for all verifications
            
        Returns:
            List of VerificationResult in same order as requests
        """
        if not self.is_running():
            raise ChunkVerificationError("Verification workers not started")
        
        if not requests:
            return []
        
        # Create tasks for all verification requests
        tasks = []
        for request in requests:
            task = self.verify_chunk_async(
                chunk_data=request.chunk_data,
                expected_hash=request.expected_hash,
                chunk_id=request.chunk_id,
                sequence_number=request.sequence_number,
                timeout=timeout
            )
            tasks.append(task)
        
        # Wait for all tasks to complete
        try:
            if timeout:
                results = await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=timeout
                )
            else:
                results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Convert exceptions to error results
            final_results = []
            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    error_result = VerificationResult(
                        chunk_id=requests[i].chunk_id,
                        sequence_number=requests[i].sequence_number,
                        status=VerificationStatus.PROCESSING_ERROR,
                        expected_hash=requests[i].expected_hash,
                        error_message=str(result)
                    )
                    final_results.append(error_result)
                elif isinstance(result, VerificationResult):
                    final_results.append(result)
                else:
                    # Unexpected result type
                    error_result = VerificationResult(
                        chunk_id=requests[i].chunk_id,
                        sequence_number=requests[i].sequence_number,
                        status=VerificationStatus.PROCESSING_ERROR,
                        expected_hash=requests[i].expected_hash,
                        error_message=f"Unexpected result type: {type(result)}"
                    )
                    final_results.append(error_result)
            
            return final_results
            
        except asyncio.TimeoutError:
            # Cancel all futures and return timeout results
            for future in tasks:
                if hasattr(future, 'cancel'):
                    future.cancel()
            
            timeout_results = []
            for request in requests:
                timeout_result = VerificationResult(
                    chunk_id=request.chunk_id,
                    sequence_number=request.sequence_number,
                    status=VerificationStatus.TIMEOUT,
                    expected_hash=request.expected_hash,
                    error_message=f"Batch verification timeout after {timeout}s"
                )
                timeout_results.append(timeout_result)
            
            return timeout_results

    def get_verification_stats(self) -> Dict[str, Any]:
        """
        Get verification statistics.
        
        Returns:
            Dictionary with verification statistics
        """
        current_time = time.time()
        elapsed_time = current_time - self.stats["start_time"]
        
        stats = self.stats.copy()
        stats["elapsed_time"] = elapsed_time
        
        if stats["total_verifications"] > 0:
            stats["success_rate"] = stats["successful_verifications"] / stats["total_verifications"]
            stats["failure_rate"] = stats["failed_verifications"] / stats["total_verifications"]
            stats["average_verification_time"] = (
                stats["total_verification_time"] / stats["total_verifications"]
            )
            stats["throughput_chunks_per_second"] = stats["total_verifications"] / elapsed_time if elapsed_time > 0 else 0
            stats["throughput_bytes_per_second"] = stats["total_bytes_verified"] / elapsed_time if elapsed_time > 0 else 0
        else:
            stats["success_rate"] = 0.0
            stats["failure_rate"] = 0.0
            stats["average_verification_time"] = 0.0
            stats["throughput_chunks_per_second"] = 0.0
            stats["throughput_bytes_per_second"] = 0.0
        
        return stats

    def _update_stats(self, result: VerificationResult, chunk_size: int) -> None:
        """Update internal statistics."""
        self.stats["total_verifications"] += 1
        self.stats["total_verification_time"] += result.verification_time
        self.stats["total_bytes_verified"] += chunk_size
        
        if result.is_success():
            self.stats["successful_verifications"] += 1
        else:
            self.stats["failed_verifications"] += 1

    def _calculate_hash_streaming(self, data: bytes, chunk_size: int = 65536) -> str:
        """Calculate SHA256 hash using streaming approach for memory efficiency."""
        return _calculate_hash_streaming_worker(data, chunk_size)

    def _validate_hash_format(self, hash_str: str) -> bool:
        """Validate SHA256 hash format."""
        return _validate_hash_format_worker(hash_str)

    def reset_stats(self) -> None:
        """Reset verification statistics."""
        self.stats = {
            "total_verifications": 0,
            "successful_verifications": 0,
            "failed_verifications": 0,
            "total_bytes_verified": 0,
            "total_verification_time": 0.0,
            "start_time": time.time()
        }
        logger.info("Verification statistics reset")

    async def __aenter__(self):
        """Async context manager entry."""
        self.start_verification_workers()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit with cleanup."""
        await self.stop_verification_workers()

    def __str__(self) -> str:
        """String representation of verifier."""
        status = "running" if self.is_running() else "stopped"
        return f"SHA256Verifier({self.process_count} processes, {status})"

    def __repr__(self) -> str:
        """Detailed string representation."""
        stats = self.get_verification_stats()
        return (
            f"SHA256Verifier("
            f"process_count={self.process_count}, "
            f"timeout={self.verification_timeout}, "
            f"verifications={stats['total_verifications']}, "
            f"success_rate={stats['success_rate']:.2%}"
            f")"
        )
    
    def set_tar_worker_queue(self, tar_queue: mp.Queue) -> None:
        """Set the tar worker queue for forwarding verified parts."""
        self.tar_worker_queue = tar_queue
        logger.info("Tar worker queue set for SHA verifier")
    
    def set_part_completion_callback(self, callback: Callable[[int], None]) -> None:
        """Set callback to notify when parts are completed."""
        self._part_completion_callback = callback
        logger.info("Part completion callback set for SHA verifier")
    
    async def stream_chunk_to_part(
        self, 
        part_id: int, 
        chunk_seq: int, 
        chunk_data: bytes, 
        expected_hash: str,
        total_chunks: int = 8
    ) -> bool:
        """
        Stream a chunk to a part for incremental hash verification.
        
        Args:
            part_id: The part identifier (0, 1, 2...)
            chunk_seq: The chunk sequence within the part (0-7 for 8 chunks per part)
            chunk_data: The 128MB chunk data
            expected_hash: Expected SHA256 hash for the complete part
            total_chunks: Total chunks expected for this part (default 8)
            
        Returns:
            True if chunk was accepted, False if part already completed or error
        """
        try:
            # Ensure we have a lock for this part
            if part_id not in self._part_locks:
                self._part_locks[part_id] = asyncio.Lock()
            
            # Use async lock for all part operations
            async with self._part_locks[part_id]:
                # Skip if part already completed - single authoritative check
                if part_id in self._completed_parts:
                    logger.warning(f"Part {part_id} already completed, ignoring chunk {chunk_seq}")
                    return False
                    
                # Initialize part state if first chunk
                if part_id not in self._part_states:
                    logger.info(f"🔵 Starting streaming verification for part {part_id}")
                    self._part_states[part_id] = {
                        'hash_obj': hashlib.sha256(),
                        'chunks': {},  # chunk_seq -> chunk_data
                        'received_chunks': 0,
                        'expected_chunks': total_chunks,
                        'expected_hash': expected_hash.lower(),
                        'start_time': time.time()
                    }
                
                part_state = self._part_states[part_id]
                
                # Validate chunk sequence
                if chunk_seq < 0 or chunk_seq >= total_chunks:
                    logger.error(f"Invalid chunk sequence {chunk_seq} for part {part_id} (expected 0-{total_chunks-1})")
                    return False
                    
                # Check for duplicate chunk
                if chunk_seq in part_state['chunks']:
                    logger.warning(f"Duplicate chunk {chunk_seq} for part {part_id}, ignoring")
                    return False
                
                # Store chunk and update hash (atomic within lock)
                part_state['chunks'][chunk_seq] = chunk_data
                part_state['received_chunks'] += 1
                
                logger.debug(f"📝 Received chunk {chunk_seq} for part {part_id} ({len(chunk_data)} bytes) - {part_state['received_chunks']}/{total_chunks}")
                
                # Check if we have all chunks and should start processing
                should_process = False
                if part_state['received_chunks'] == total_chunks:
                    # Check if not already completed or being processed
                    if part_id not in self._completed_parts and part_id not in self._processing_parts:
                        logger.info(f"🔍 All chunks received for part {part_id}, starting verification")
                        self._processing_parts.add(part_id)  # Mark as being processed
                        should_process = True
                    else:
                        logger.debug(f"Part {part_id} already completed or being processed, skipping")
                        return True
                
                # Release lock before expensive operations
            
            # Expensive verification happens outside the lock
            if should_process:
                try:
                    success = await self._verify_and_forward_complete_part(part_id)
                    
                    # Clean up: remove from processing, add to completed if successful
                    if success:
                        self._completed_parts.add(part_id)
                        logger.info(f"✅ Part {part_id} successfully verified and forwarded")
                    else:
                        logger.error(f"❌ Part {part_id} verification failed")
                    
                    self._processing_parts.discard(part_id)  # Always remove from processing
                    
                    # Clean up lock and state
                    if part_id in self._part_locks:
                        del self._part_locks[part_id]
                    if part_id in self._part_states:
                        del self._part_states[part_id]
                        
                    return success
                    
                except Exception as e:
                    logger.error(f"Exception during part {part_id} verification: {e}")
                    self._processing_parts.discard(part_id)
                    # Clean up lock and state
                    if part_id in self._part_locks:
                        del self._part_locks[part_id] 
                    if part_id in self._part_states:
                        del self._part_states[part_id]
                    return False
            
            return True
            
        except Exception as e:
            logger.error(f"Error streaming chunk {chunk_seq} to part {part_id}: {e}")
            # Clean up part state and lock on error
            async with self._part_locks.get(part_id, asyncio.Lock()):
                if part_id in self._part_states:
                    del self._part_states[part_id]
                self._completed_parts.add(part_id)  # Mark as failed/completed
                self._processing_parts.discard(part_id)  # Remove from processing
            if part_id in self._part_locks:
                del self._part_locks[part_id]
            return False
    
    async def _verify_and_forward_complete_part(self, part_id: int) -> bool:
        """Verify complete part and forward to tar worker if valid."""
        complete_data = None  # Initialize to avoid UnboundLocalError
        try:
            if part_id not in self._part_states:
                logger.error(f"No state found for part {part_id}")
                return False
                
            part_state = self._part_states[part_id]
            start_time = time.time()
            
            # Reconstruct complete part data in correct order
            logger.info(f"🔧 Reconstructing part {part_id} from {len(part_state['chunks'])} chunks")
            complete_data = bytearray()
            
            for chunk_seq in range(part_state['expected_chunks']):
                if chunk_seq not in part_state['chunks']:
                    logger.error(f"Missing chunk {chunk_seq} for part {part_id}")
                    return False
                complete_data.extend(part_state['chunks'][chunk_seq])
            
            # Free individual chunks after assembly - no longer needed
            part_state['chunks'].clear()
            
            # Calculate SHA256 hash of complete part
            logger.info(f"🔐 Calculating SHA256 for part {part_id} ({len(complete_data)} bytes)")
            hash_obj = hashlib.sha256()
            hash_obj.update(complete_data)
            actual_hash = hash_obj.hexdigest().lower()
            # Free the hash object
            del hash_obj
            
            # Verify hash
            expected_hash = part_state['expected_hash']
            logger.info(f"🔐 Part {part_id} hash verification - Expected: {expected_hash}")
            logger.info(f"🔐 Part {part_id} hash verification - Actual:   {actual_hash}")
            
            if actual_hash == expected_hash:
                verification_time = time.time() - start_time
                logger.info(f"✅ Part {part_id} hash verification SUCCESS in {verification_time:.3f}s - HASH MATCH")
                
                # Update statistics before forwarding (while complete_data is still available)
                data_size = len(complete_data)
                self.stats["total_verifications"] += 1
                self.stats["successful_verifications"] += 1
                self.stats["total_bytes_verified"] += data_size
                self.stats["total_verification_time"] += verification_time
                
                # Forward to tar worker
                if self.tar_worker_queue is not None:
                    logger.info(f"📤 Forwarding verified part {part_id} ({data_size} bytes) to tar worker")
                    self.tar_worker_queue.put(bytes(complete_data))
                    logger.info(f"✅ Part {part_id} forwarded to tar worker")
                    # Free the complete data after forwarding - tar worker has its own copy
                    del complete_data
                else:
                    logger.error(f"No tar worker queue available for part {part_id}")
                    return False
                
                # State cleanup is now handled by caller
                logger.info(f"🎉 Part {part_id} completely processed and verified")
                
                # Notify main process that this part is completed
                if self._part_completion_callback:
                    self._part_completion_callback(part_id)
                
                return True
            else:
                verification_time = time.time() - start_time
                logger.error(f"❌ Part {part_id} hash verification FAILED in {verification_time:.3f}s - HASH MISMATCH")
                logger.error(f"❌ Part {part_id} hash verification - Expected: {expected_hash}")
                logger.error(f"❌ Part {part_id} hash verification - Actual:   {actual_hash}")
                
                # Log first few bytes of data for debugging
                if complete_data and len(complete_data) > 16:
                    first_bytes = ' '.join(f'{b:02x}' for b in complete_data[:16])
                    logger.error(f"❌ Part {part_id} first 16 bytes: {first_bytes}")
                if complete_data:
                    logger.error(f"❌ Part {part_id} total size: {len(complete_data)} bytes")
                
                # Update statistics
                self.stats["total_verifications"] += 1
                self.stats["failed_verifications"] += 1
                self.stats["total_verification_time"] += verification_time
                
                # Cleanup failed part
                # Clear state contents before deletion
                if 'chunks' in self._part_states[part_id]:
                    self._part_states[part_id]['chunks'].clear()
                self._part_states[part_id].clear()
                del self._part_states[part_id]
                return False
                
        except Exception as e:
            logger.error(f"Error verifying complete part {part_id}: {e}")
            # Cleanup on error
            if part_id in self._part_states:
                # Clear state contents before deletion
                if 'chunks' in self._part_states[part_id]:
                    self._part_states[part_id]['chunks'].clear()
                self._part_states[part_id].clear()
                del self._part_states[part_id]
            return False