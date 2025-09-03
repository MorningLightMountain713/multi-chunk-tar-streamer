"""Chunk priority system for first chunk prioritization and sub-chunk coordination."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Optional, Any
import logging

from memory_monitor import MemoryMonitor
from metadata_parser import ChunkMetadata
from range_header_manager import RangeHeaderManager, HttpRange


logger = logging.getLogger(__name__)


class SubChunkDownloadStatus(Enum):
    """Status of sub-chunk piece download."""
    PENDING = "pending"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    FAILED = "failed"


class PriorityCoordinationError(Exception):
    """Exception raised during priority coordination."""
    pass


@dataclass
class PrioritySystemConfig:
    """Configuration for chunk priority system."""
    first_chunk_sub_piece_size_kb: int = 1024
    max_first_chunk_sub_pieces: int = 6
    sub_chunk_timeout_seconds: float = 60.0
    max_concurrent_sub_chunks: int = 3
    priority_completion_timeout_seconds: float = 300.0
    
    def __post_init__(self):
        """Validate configuration values."""
        if self.first_chunk_sub_piece_size_kb <= 0:
            raise ValueError(f"sub_piece_size_kb must be > 0, got {self.first_chunk_sub_piece_size_kb}")
        
        if self.max_first_chunk_sub_pieces <= 0:
            raise ValueError(f"max_first_chunk_sub_pieces must be > 0, got {self.max_first_chunk_sub_pieces}")
        
        if self.sub_chunk_timeout_seconds <= 0.0:
            raise ValueError(f"sub_chunk_timeout_seconds must be > 0, got {self.sub_chunk_timeout_seconds}")
        
        if self.max_concurrent_sub_chunks <= 0:
            raise ValueError(f"max_concurrent_sub_chunks must be > 0, got {self.max_concurrent_sub_chunks}")
        
        if self.priority_completion_timeout_seconds <= 0.0:
            raise ValueError(f"priority_completion_timeout_seconds must be > 0, got {self.priority_completion_timeout_seconds}")


@dataclass
class SubChunkPiece:
    """Represents a piece of the first chunk for prioritized download."""
    piece_id: str
    chunk_id: str
    http_range: HttpRange
    priority_level: int
    status: SubChunkDownloadStatus = SubChunkDownloadStatus.PENDING
    download_data: Optional[bytes] = None
    error_message: Optional[str] = None
    retry_count: int = 0
    last_attempt_time: Optional[float] = None
    created_time: float = field(default_factory=time.time)
    
    def mark_downloading(self) -> None:
        """Mark piece as currently downloading."""
        self.status = SubChunkDownloadStatus.DOWNLOADING
        self.last_attempt_time = time.time()
        
    def mark_completed(self, data: bytes) -> None:
        """Mark piece as completed with data."""
        self.status = SubChunkDownloadStatus.COMPLETED
        self.download_data = data
        self.error_message = None
        
    def mark_failed(self, error_message: str, increment_retry: bool = True) -> None:
        """Mark piece as failed with error."""
        self.status = SubChunkDownloadStatus.FAILED
        self.error_message = error_message
        if increment_retry:
            self.retry_count += 1
            
    def needs_retry(self, max_retries: int) -> bool:
        """Check if piece needs retry."""
        return (
            self.status == SubChunkDownloadStatus.FAILED and
            self.retry_count < max_retries
        )


@dataclass
class PriorityChunkRequest:
    """Request for prioritized first chunk download."""
    chunk_metadata: ChunkMetadata
    sub_pieces: List[SubChunkPiece]
    download_url: str
    start_time: float = field(default_factory=time.time)
    completion_time: Optional[float] = None
    
    def is_completed(self) -> bool:
        """Check if all sub-pieces are completed."""
        return all(
            piece.status == SubChunkDownloadStatus.COMPLETED
            for piece in self.sub_pieces
        )
    
    def mark_completed(self) -> None:
        """Mark request as completed."""
        if self.completion_time is None:
            self.completion_time = time.time()
    
    def get_assembled_data(self) -> bytes:
        """Get assembled data from completed sub-pieces in order."""
        if not self.is_completed():
            return b""
        
        # Sort by range start position and concatenate
        completed_pieces = [
            piece for piece in self.sub_pieces
            if piece.status == SubChunkDownloadStatus.COMPLETED
        ]
        
        completed_pieces.sort(key=lambda p: p.http_range.start_byte)
        
        assembled_data = b""
        for piece in completed_pieces:
            if piece.download_data:
                assembled_data += piece.download_data
        
        return assembled_data
    
    def get_failed_pieces(self) -> List[SubChunkPiece]:
        """Get list of failed sub-pieces."""
        return [
            piece for piece in self.sub_pieces
            if piece.status == SubChunkDownloadStatus.FAILED
        ]
    
    def get_downloading_pieces(self) -> List[SubChunkPiece]:
        """Get list of currently downloading sub-pieces."""
        return [
            piece for piece in self.sub_pieces
            if piece.status == SubChunkDownloadStatus.DOWNLOADING
        ]


class ChunkPrioritySystem:
    """
    Manages first chunk prioritization and sub-chunk coordination.
    
    Splits the first chunk into smaller pieces (512KB-1MB) for faster download
    start and coordinates multiple connections for optimal throughput.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        range_manager: RangeHeaderManager,
        config: PrioritySystemConfig
    ):
        """
        Initialize chunk priority system.
        
        Args:
            memory_monitor: Memory monitor for tracking allocations
            range_manager: Range header manager for sub-chunk calculations
            config: Priority system configuration
        """
        self.memory_monitor = memory_monitor
        self.range_manager = range_manager
        self.config = config
        
        # Request tracking
        self.active_requests: Dict[str, PriorityChunkRequest] = {}
        self.completed_requests: Dict[str, PriorityChunkRequest] = {}
        self.piece_lookup: Dict[str, SubChunkPiece] = {}
        
        # System state
        self._running = False
        self._stats = {
            "requests_submitted": 0,
            "requests_completed": 0,
            "sub_pieces_downloaded": 0,
            "sub_pieces_failed": 0,
            "total_bytes_downloaded": 0,
            "start_time": time.time()
        }
        
        logger.info(
            f"ChunkPrioritySystem initialized: "
            f"sub_piece_size={config.first_chunk_sub_piece_size_kb}KB, "
            f"max_pieces={config.max_first_chunk_sub_pieces}, "
            f"max_concurrent={config.max_concurrent_sub_chunks}"
        )
    
    def start(self) -> None:
        """Start the priority system."""
        if self._running:
            logger.warning("Priority system already running")
            return
        
        self._running = True
        logger.info("Chunk priority system started")
    
    def stop(self) -> None:
        """Stop the priority system."""
        if not self._running:
            return
        
        self._running = False
        
        # Cancel any ongoing downloads
        for request in self.active_requests.values():
            for piece in request.sub_pieces:
                if piece.status == SubChunkDownloadStatus.DOWNLOADING:
                    piece.mark_failed("System shutdown", increment_retry=False)
        
        logger.info("Chunk priority system stopped")
    
    def is_running(self) -> bool:
        """Check if priority system is running."""
        return self._running
    
    async def submit_priority_chunk(
        self,
        chunk_metadata: ChunkMetadata,
        download_url: str
    ) -> str:
        """
        Submit a chunk for priority download.
        
        Args:
            chunk_metadata: Metadata for the chunk to download
            download_url: URL to download the chunk from
            
        Returns:
            Request ID for tracking the priority download
            
        Raises:
            PriorityCoordinationError: If submission fails
        """
        if not chunk_metadata.is_first_chunk:
            raise PriorityCoordinationError("Priority system only handles first chunks")
        
        try:
            # Create sub-pieces for the first chunk
            sub_pieces = self._create_first_chunk_sub_pieces(chunk_metadata)
            
            # Memory allocation for priority chunks
            # We only need memory for concurrent downloads, not all pieces at once
            # The download manager will allocate memory per piece as they download
            # Just reserve a small amount for coordination overhead
            coordination_memory = 10 * 1024 * 1024  # 10MB for coordination overhead
            
            logger.info(f"Priority system: {len(sub_pieces)} sub-pieces created for first chunk, "
                       f"reserving {coordination_memory/1024**2:.1f}MB for coordination")
            
            if not self.memory_monitor.track_allocation(coordination_memory, f"priority_coord_{chunk_metadata.sequence_number}"):
                raise PriorityCoordinationError("Unable to allocate memory for priority chunk sub-pieces")
            
            # Create priority request
            request_id = f"priority_chunk_{chunk_metadata.sequence_number}"
            request = PriorityChunkRequest(
                chunk_metadata=chunk_metadata,
                sub_pieces=sub_pieces,
                download_url=download_url
            )
            
            # Store request and update lookups
            self.active_requests[request_id] = request
            for piece in sub_pieces:
                self.piece_lookup[piece.piece_id] = piece
            
            self._stats["requests_submitted"] += 1
            
            logger.info(
                f"Priority chunk submitted: {request_id}, "
                f"size={chunk_metadata.size}, sub_pieces={len(sub_pieces)}"
            )
            
            return request_id
            
        except Exception as e:
            # Release memory allocation on failure if it was allocated
            if 'total_buffer_memory' in locals():
                self.memory_monitor.release_allocation(total_buffer_memory, f"priority_{chunk_metadata.sequence_number}")
            raise PriorityCoordinationError(f"Failed to submit priority chunk: {e}")
    
    def _create_first_chunk_sub_pieces(self, chunk_metadata: ChunkMetadata) -> List[SubChunkPiece]:
        """Create sub-pieces for first chunk prioritization."""
        # Calculate ranges for first chunk with priority sizing
        range_result = self.range_manager.calculate_ranges(
            file_size=chunk_metadata.size,
            is_first_chunk=True,
            priority_level=chunk_metadata.priority_level
        )
        
        sub_pieces = []
        max_pieces = min(len(range_result.ranges), self.config.max_first_chunk_sub_pieces)
        
        for i in range(max_pieces):
            http_range = range_result.ranges[i]
            piece_id = f"{chunk_metadata.path.replace('/', '_')}_piece_{i}"
            chunk_id = f"chunk_{chunk_metadata.sequence_number}"
            
            piece = SubChunkPiece(
                piece_id=piece_id,
                chunk_id=chunk_id,
                http_range=http_range,
                priority_level=chunk_metadata.priority_level
            )
            sub_pieces.append(piece)
        
        return sub_pieces
    
    async def get_next_sub_piece(self) -> Optional[SubChunkPiece]:
        """
        Get the next sub-piece that needs downloading.
        
        Returns:
            SubChunkPiece ready for download, or None if none available
        """
        if not self._running:
            return None
        
        
        # Count currently downloading pieces
        downloading_count = sum(
            len(request.get_downloading_pieces())
            for request in self.active_requests.values()
        )
        
        # Check concurrent limit
        if downloading_count >= self.config.max_concurrent_sub_chunks:
            return None
        
        # Find highest priority pending or retry-able piece
        best_piece = None
        best_priority = float('inf')
        
        total_pieces = 0
        available_pieces = 0
        
        for request in self.active_requests.values():
            total_pieces += len(request.sub_pieces)
            for piece in request.sub_pieces:
                # Check if piece is available for download
                is_available = (
                    piece.status == SubChunkDownloadStatus.PENDING or
                    piece.needs_retry(max_retries=3)
                )
                
                if is_available:
                    available_pieces += 1
                
        
        
        if available_pieces == 0:
            # Debug why no pieces are available
            if len(self.active_requests) == 0:
                # No active requests remaining
                return None
            elif downloading_count > 0:
                # Some pieces still downloading, need to wait
                return None
            else:
                # All pieces completed or failed
                return None
            
        for request in self.active_requests.values():
            for piece in request.sub_pieces:
                # Check if piece is available for download
                is_available = (
                    piece.status == SubChunkDownloadStatus.PENDING or
                    piece.needs_retry(max_retries=3)
                )
                
                if is_available and piece.priority_level < best_priority:
                    best_piece = piece
                    best_priority = piece.priority_level
        
        # Mark piece as downloading
        if best_piece:
            best_piece.mark_downloading()
            logger.debug(f"Assigned sub-piece for download: {best_piece.piece_id}")
        
        return best_piece
    
    def has_pending_pieces(self) -> bool:
        """
        Check if there are any pending or retryable priority pieces.
        
        Returns:
            True if there are pieces available for download
        """
        if not self._running:
            return False
            
        for request in self.active_requests.values():
            for piece in request.sub_pieces:
                # Check if piece is available for download
                is_available = (
                    piece.status == SubChunkDownloadStatus.PENDING or
                    piece.needs_retry(max_retries=3)
                )
                if is_available:
                    return True
        
        return False
    
    async def complete_sub_piece(self, piece_id: str, data: bytes) -> None:
        """
        Mark a sub-piece as completed with data.
        
        Args:
            piece_id: ID of the completed piece
            data: Downloaded data for the piece
            
        Raises:
            PriorityCoordinationError: If piece not found
        """
        piece = self.piece_lookup.get(piece_id)
        if not piece:
            raise PriorityCoordinationError(f"Sub-piece not found: {piece_id}")
        
        piece.mark_completed(data)
        self._stats["sub_pieces_downloaded"] += 1
        self._stats["total_bytes_downloaded"] += len(data)
        
        # Check if request is now complete
        request = self._find_request_for_piece(piece_id)
        if request and request.is_completed():
            request.mark_completed()
            self._move_to_completed(request)
        
        logger.debug(f"Sub-piece completed: {piece_id}, size={len(data)}")
    
    async def fail_sub_piece(self, piece_id: str, error_message: str) -> None:
        """
        Mark a sub-piece as failed.
        
        Args:
            piece_id: ID of the failed piece
            error_message: Error description
            
        Raises:
            PriorityCoordinationError: If piece not found
        """
        piece = self.piece_lookup.get(piece_id)
        if not piece:
            raise PriorityCoordinationError(f"Sub-piece not found: {piece_id}")
        
        piece.mark_failed(error_message, increment_retry=True)
        self._stats["sub_pieces_failed"] += 1
        
        logger.warning(f"Sub-piece failed: {piece_id}, error: {error_message}, retry: {piece.retry_count}")
    
    def _find_request_for_piece(self, piece_id: str) -> Optional[PriorityChunkRequest]:
        """Find the request that contains the given piece."""
        for request in self.active_requests.values():
            for piece in request.sub_pieces:
                if piece.piece_id == piece_id:
                    return request
        return None
    
    def get_request_for_piece(self, piece_id: str) -> Optional[PriorityChunkRequest]:
        """Public method to find the request that contains the given piece."""
        return self._find_request_for_piece(piece_id)
    
    def _move_to_completed(self, request: PriorityChunkRequest) -> None:
        """Move request from active to completed."""
        # Find request ID
        request_id = None
        for req_id, req in self.active_requests.items():
            if req == request:
                request_id = req_id
                break
        
        if request_id:
            self.completed_requests[request_id] = self.active_requests.pop(request_id)
            self._stats["requests_completed"] += 1
            
            # Release memory allocation (same amount that was allocated - buffer memory)
            buffer_per_piece = 64 * 1024 * 1024  # Same as allocation
            total_buffer_memory = buffer_per_piece * len(request.sub_pieces)
            self.memory_monitor.release_allocation(
                total_buffer_memory,
                f"priority_{request.chunk_metadata.sequence_number}"
            )
            
            logger.info(f"Priority request completed: {request_id}")
    
    async def wait_for_priority_completion(
        self,
        request_id: str,
        timeout: Optional[float] = None
    ) -> Optional[PriorityChunkRequest]:
        """
        Wait for a priority chunk request to complete.
        
        Args:
            request_id: ID of the request to wait for
            timeout: Maximum time to wait (uses config default if None)
            
        Returns:
            Completed PriorityChunkRequest, or None if timeout
            
        Raises:
            PriorityCoordinationError: If request not found
        """
        # Check if already completed
        if request_id in self.completed_requests:
            return self.completed_requests[request_id]
        
        if request_id not in self.active_requests:
            raise PriorityCoordinationError(f"Priority request not found: {request_id}")
        
        timeout_val = timeout or self.config.priority_completion_timeout_seconds
        start_time = time.time()
        
        while time.time() - start_time < timeout_val:
            # Check if completed
            if request_id in self.completed_requests:
                return self.completed_requests[request_id]
            
            # Check if request still active
            if request_id not in self.active_requests:
                break
            
            # Small delay to avoid busy waiting
            await asyncio.sleep(0.1)
        
        logger.warning(f"Priority request timeout: {request_id}")
        return None
    
    def get_priority_status(self) -> Dict[str, Any]:
        """
        Get current priority system status.
        
        Returns:
            Dictionary with system status and statistics
        """
        # Count sub-pieces by status
        total_sub_pieces = 0
        completed_sub_pieces = 0
        failed_sub_pieces = 0
        pending_sub_pieces = 0
        downloading_sub_pieces = 0
        
        for request in list(self.active_requests.values()) + list(self.completed_requests.values()):
            for piece in request.sub_pieces:
                total_sub_pieces += 1
                if piece.status == SubChunkDownloadStatus.COMPLETED:
                    completed_sub_pieces += 1
                elif piece.status == SubChunkDownloadStatus.FAILED:
                    failed_sub_pieces += 1
                elif piece.status == SubChunkDownloadStatus.PENDING:
                    pending_sub_pieces += 1
                elif piece.status == SubChunkDownloadStatus.DOWNLOADING:
                    downloading_sub_pieces += 1
        
        # Calculate rates
        completion_rate = completed_sub_pieces / total_sub_pieces if total_sub_pieces > 0 else 0.0
        failure_rate = failed_sub_pieces / total_sub_pieces if total_sub_pieces > 0 else 0.0
        
        return {
            "active_requests": len(self.active_requests),
            "completed_requests": len(self.completed_requests),
            "total_sub_pieces": total_sub_pieces,
            "completed_sub_pieces": completed_sub_pieces,
            "failed_sub_pieces": failed_sub_pieces,
            "pending_sub_pieces": pending_sub_pieces,
            "downloading_sub_pieces": downloading_sub_pieces,
            "completion_rate": completion_rate,
            "failure_rate": failure_rate,
            "is_running": self._running,
            "stats": self._stats.copy()
        }
    
    def cleanup_completed_requests(self, max_age_seconds: float = 3600.0) -> int:
        """
        Clean up old completed requests.
        
        Args:
            max_age_seconds: Maximum age for keeping completed requests
            
        Returns:
            Number of requests cleaned up
        """
        current_time = time.time()
        cleanup_count = 0
        
        # Find old completed requests
        old_request_ids = []
        for request_id, request in self.completed_requests.items():
            if request.completion_time and (current_time - request.completion_time) > max_age_seconds:
                old_request_ids.append(request_id)
        
        # Remove old requests and their piece lookups
        for request_id in old_request_ids:
            request = self.completed_requests.pop(request_id)
            for piece in request.sub_pieces:
                self.piece_lookup.pop(piece.piece_id, None)
            cleanup_count += 1
        
        if cleanup_count > 0:
            logger.info(f"Cleaned up {cleanup_count} completed priority requests")
        
        return cleanup_count
    
    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        self.stop()
    
    def __str__(self) -> str:
        """String representation."""
        status = "running" if self._running else "stopped"
        return f"ChunkPrioritySystem({len(self.active_requests)} active, {status})"
    
    def __repr__(self) -> str:
        """Detailed string representation."""
        stats = self.get_priority_status()
        return (
            f"ChunkPrioritySystem("
            f"active={stats['active_requests']}, "
            f"completed={stats['completed_requests']}, "
            f"sub_pieces={stats['total_sub_pieces']}, "
            f"completion_rate={stats['completion_rate']:.2%}"
            f")"
        )