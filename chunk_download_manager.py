"""Chunk download manager for orchestrating concurrent chunk downloads."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Optional, Any, Set
from urllib.parse import urlparse
import logging
import aiohttp

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from metadata_parser import ChunkMetadata
from range_header_manager import HttpRange
from retry_manager import RetryManager, FailureInfo, FailureType
from chunk_priority_system import ChunkPrioritySystem, SubChunkPiece


logger = logging.getLogger(__name__)


class DownloadStatus(Enum):
    """Status of chunk download."""
    PENDING = "pending"
    DOWNLOADING = "downloading"
    SUCCESS = "success"
    NETWORK_ERROR = "network_error"
    TIMEOUT = "timeout"
    HTTP_ERROR = "http_error"
    MEMORY_ERROR = "memory_error"
    CANCELLED = "cancelled"


class ChunkDownloadError(Exception):
    """Exception raised during chunk download operations."""
    pass


@dataclass
class DownloadManagerConfig:
    """Configuration for chunk download manager."""
    max_concurrent_downloads: int = 5
    max_connections_per_host: int = 3
    connection_timeout_seconds: float = 15.0
    read_timeout_seconds: float = 60.0
    total_timeout_seconds: float = 300.0
    chunk_size: int = 65536  # 64KB chunks for reading
    max_redirects: int = 5
    enable_compression: bool = True
    user_agent: str = "ChunkDownloadManager/1.0"
    
    def __post_init__(self):
        """Validate configuration values."""
        if self.max_concurrent_downloads <= 0:
            raise ValueError(f"max_concurrent_downloads must be > 0, got {self.max_concurrent_downloads}")
        
        if self.max_connections_per_host <= 0:
            raise ValueError(f"max_connections_per_host must be > 0, got {self.max_connections_per_host}")
        
        if self.connection_timeout_seconds <= 0.0:
            raise ValueError(f"connection_timeout_seconds must be > 0, got {self.connection_timeout_seconds}")
        
        if self.read_timeout_seconds <= 0.0:
            raise ValueError(f"read_timeout_seconds must be > 0, got {self.read_timeout_seconds}")
        
        if self.total_timeout_seconds <= 0.0:
            raise ValueError(f"total_timeout_seconds must be > 0, got {self.total_timeout_seconds}")
        
        if self.chunk_size <= 0:
            raise ValueError(f"chunk_size must be > 0, got {self.chunk_size}")
        
        if self.max_redirects < 0:
            raise ValueError(f"max_redirects must be >= 0, got {self.max_redirects}")


@dataclass
class DownloadRequest:
    """Request for chunk download."""
    request_id: str
    chunk_metadata: ChunkMetadata
    download_url: str
    http_range: HttpRange
    priority_level: int = field(init=False)
    retry_count: int = 0
    created_time: float = field(default_factory=time.time)
    start_time: Optional[float] = None
    completion_time: Optional[float] = None
    custom_headers: Optional[Dict[str, str]] = None
    
    def __post_init__(self):
        """Set priority level from chunk metadata."""
        self.priority_level = self.chunk_metadata.priority_level
    
    def is_started(self) -> bool:
        """Check if download has started."""
        return self.start_time is not None
    
    def is_completed(self) -> bool:
        """Check if download has completed."""
        return self.completion_time is not None
    
    def mark_started(self) -> None:
        """Mark download as started."""
        if self.start_time is None:
            self.start_time = time.time()
    
    def mark_completed(self) -> None:
        """Mark download as completed."""
        if self.completion_time is None:
            self.completion_time = time.time()
    
    def get_duration(self) -> float:
        """Get download duration in seconds."""
        if self.start_time is None:
            return 0.0
        
        end_time = self.completion_time or time.time()
        return end_time - self.start_time
    
    def increment_retry(self) -> None:
        """Increment retry count."""
        self.retry_count += 1


@dataclass
class DownloadResult:
    """Result of chunk download."""
    request: DownloadRequest
    status: DownloadStatus
    data: Optional[bytes] = None
    download_time: float = 0.0
    bytes_downloaded: int = 0
    error_message: Optional[str] = None
    http_status_code: Optional[int] = None
    response_headers: Optional[Dict[str, str]] = None
    
    def is_success(self) -> bool:
        """Check if download was successful."""
        return self.status == DownloadStatus.SUCCESS
    
    def is_failure(self) -> bool:
        """Check if download failed."""
        return self.status not in {DownloadStatus.PENDING, DownloadStatus.DOWNLOADING, DownloadStatus.SUCCESS}
    
    def get_throughput_mbps(self) -> float:
        """Get download throughput in Mbps."""
        if self.download_time <= 0.0 or self.bytes_downloaded <= 0:
            return 0.0
        
        bits_per_second = (self.bytes_downloaded * 8) / self.download_time
        return bits_per_second / (1024 * 1024)  # Convert to Mbps


@dataclass
class DownloadSession:
    """HTTP session for downloads from a specific host."""
    session_id: str
    base_url: str
    max_connections: int
    active_requests: int = 0
    total_requests: int = 0
    total_bytes_downloaded: int = 0
    session: Optional[aiohttp.ClientSession] = None
    created_time: float = field(default_factory=time.time)
    
    def start(self) -> None:
        """Start the HTTP session."""
        if self.session is not None:
            return
        
        connector = aiohttp.TCPConnector(
            limit=self.max_connections,
            limit_per_host=self.max_connections,
            enable_cleanup_closed=True,
            ssl=False  # Disable SSL verification for self-signed certificates
        )
        
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=300)
        )
    
    def stop(self) -> None:
        """Stop the HTTP session."""
        if self.session is not None:
            # Mark as closed - actual cleanup happens in event loop
            if not self.session.closed:
                try:
                    asyncio.create_task(self.session.close())
                except RuntimeError:
                    # No event loop running - mark as closed directly
                    self.session._connector_owner = False
                    self.session._connector = None
            self.session = None
    
    def add_request(self) -> None:
        """Add an active request."""
        self.active_requests += 1
        self.total_requests += 1
    
    def remove_request(self, bytes_downloaded: int = 0) -> None:
        """Remove an active request."""
        self.active_requests = max(0, self.active_requests - 1)
        self.total_bytes_downloaded += bytes_downloaded


@dataclass
class DownloadProgress:
    """Progress tracking for downloads."""
    total_chunks: int
    chunk_size: int
    completed_chunks: int = 0
    failed_chunks: int = 0
    active_downloads: int = 0
    total_bytes_downloaded: int = 0
    start_time: float = field(default_factory=time.time)
    
    def add_completed_chunk(self, bytes_downloaded: int) -> None:
        """Add a completed chunk."""
        self.completed_chunks += 1
        self.total_bytes_downloaded += bytes_downloaded
    
    def add_failed_chunk(self) -> None:
        """Add a failed chunk."""
        self.failed_chunks += 1
    
    def set_active_downloads(self, count: int) -> None:
        """Set number of active downloads."""
        self.active_downloads = count
    
    def get_completion_rate(self) -> float:
        """Get completion rate (0.0 to 1.0)."""
        if self.total_chunks <= 0:
            return 0.0
        return self.completed_chunks / self.total_chunks
    
    def get_failure_rate(self) -> float:
        """Get failure rate (0.0 to 1.0)."""
        if self.total_chunks <= 0:
            return 0.0
        return self.failed_chunks / self.total_chunks
    
    def get_success_rate(self) -> float:
        """Get success rate (0.0 to 1.0)."""
        if self.total_chunks <= 0:
            return 0.0
        return self.completed_chunks / self.total_chunks
    
    def get_estimated_total_bytes(self) -> int:
        """Get estimated total bytes."""
        return self.total_chunks * self.chunk_size
    
    def get_throughput_mbps(self) -> float:
        """Get current throughput in Mbps."""
        elapsed_time = time.time() - self.start_time
        if elapsed_time <= 0.0 or self.total_bytes_downloaded <= 0:
            return 0.0
        
        bits_per_second = (self.total_bytes_downloaded * 8) / elapsed_time
        return bits_per_second / (1024 * 1024)  # Convert to Mbps


class ChunkDownloadManager:
    """
    Manages concurrent chunk downloads with HTTP session pooling.
    
    Orchestrates downloads across multiple hosts with connection limiting,
    retry logic, memory pressure handling, and priority system integration.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        retry_manager: RetryManager,
        priority_system: ChunkPrioritySystem,
        config: DownloadManagerConfig
    ):
        """
        Initialize chunk download manager.
        
        Args:
            memory_monitor: Memory monitor for tracking allocations
            retry_manager: Retry manager for failure handling
            priority_system: Priority system for first chunk coordination
            config: Download manager configuration
        """
        self.memory_monitor = memory_monitor
        self.retry_manager = retry_manager
        self.priority_system = priority_system
        self.config = config
        
        # Request tracking
        self.active_requests: Dict[str, DownloadRequest] = {}
        self.completed_requests: Dict[str, DownloadResult] = {}
        self.priority_requests: Dict[str, DownloadRequest] = {}
        
        # Session management
        self.download_sessions: Dict[str, DownloadSession] = {}
        
        # System state
        self._running = False
        self._paused = False
        self._request_counter = 0
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._consecutive_priority_count = 0  # Track consecutive priority requests for fair scheduling
        
        # Statistics
        self._stats = {
            "downloads_submitted": 0,
            "downloads_completed": 0,
            "downloads_failed": 0,
            "total_bytes_downloaded": 0,
            "total_download_time": 0.0,
            "start_time": time.time()
        }
        
        # Progress tracking
        self._progress = DownloadProgress(total_chunks=0, chunk_size=config.chunk_size)
        
        # File server URL for priority downloads
        self._file_server_url: str = ""
        
        logger.info(
            f"ChunkDownloadManager initialized: "
            f"max_concurrent={config.max_concurrent_downloads}, "
            f"max_per_host={config.max_connections_per_host}"
        )
    
    def start(self) -> None:
        """Start the download manager."""
        if self._running:
            logger.warning("Download manager already running")
            return
        
        self._running = True
        self._paused = False
        self._semaphore = asyncio.Semaphore(self.config.max_concurrent_downloads)
        
        logger.info("Chunk download manager started")
    
    def stop(self) -> None:
        """Stop the download manager."""
        if not self._running:
            return
        
        self._running = False
        self._paused = False
        
        # Close all sessions
        for session in self.download_sessions.values():
            session.stop()
        self.download_sessions.clear()
        
        logger.info("Chunk download manager stopped")
    
    def update_concurrency_limit(self, new_limit: int) -> None:
        """
        Update the concurrent download limit dynamically.
        
        Args:
            new_limit: New maximum concurrent downloads
        """
        if new_limit <= 0:
            logger.error(f"Invalid concurrency limit: {new_limit}")
            return
            
        if not self._running or self._semaphore is None:
            logger.warning("Cannot update concurrency limit - download manager not running")
            return
        
        current_limit = self._semaphore._value + len(self._semaphore._waiters or [])  # Current + waiting
        if current_limit == new_limit:
            return  # No change needed
            
        logger.info(f"Updating concurrency limit: {current_limit} -> {new_limit}")
        
        # Create new semaphore with updated limit
        # Note: This approach preserves existing waiters but updates capacity
        old_semaphore = self._semaphore
        self._semaphore = asyncio.Semaphore(new_limit)
        
        # If we're reducing capacity and have more active downloads than the new limit,
        # the semaphore will naturally throttle new requests until capacity is available
    
    def pause(self) -> None:
        """Pause downloads."""
        self._paused = True
        logger.info("Downloads paused")
    
    def resume(self) -> None:
        """Resume downloads."""
        self._paused = False
        logger.info("Downloads resumed")
    
    def is_running(self) -> bool:
        """Check if download manager is running."""
        return self._running
    
    def is_paused(self) -> bool:
        """Check if downloads are paused."""
        return self._paused
    
    async def submit_download_request(
        self,
        chunk_metadata: ChunkMetadata,
        download_url: str,
        http_range: HttpRange,
        custom_headers: Optional[Dict[str, str]] = None
    ) -> str:
        """
        Submit a chunk download request.
        
        Args:
            chunk_metadata: Metadata for the chunk to download
            download_url: URL to download from
            http_range: HTTP range for the download
            custom_headers: Optional custom headers
            
        Returns:
            Request ID for tracking
            
        Raises:
            ChunkDownloadError: If submission fails
        """
        if not self._running:
            raise ChunkDownloadError("Download manager not running")
        
        # Check memory availability - track reasonable buffer size, not full range size
        # Allocate memory for the full range size
        buffer_size = http_range.size  # Allocate exact size needed
        if not self.memory_monitor.track_allocation(buffer_size, f"download_{chunk_metadata.sequence_number}"):
            raise ChunkDownloadError("Unable to allocate memory for download")
        
        try:
            # Generate request ID
            self._request_counter += 1
            request_id = f"download_{self._request_counter}_{chunk_metadata.sequence_number}"
            
            # Create request
            request = DownloadRequest(
                request_id=request_id,
                chunk_metadata=chunk_metadata,
                download_url=download_url,
                http_range=http_range,
                custom_headers=custom_headers
            )
            
            # Store request
            self.active_requests[request_id] = request
            self._stats["downloads_submitted"] += 1
            
            # Update progress tracking
            self._progress.total_chunks += 1
            
            logger.debug(
                f"Download request submitted: {request_id}, "
                f"url={download_url}, range={http_range.start_byte}-{http_range.end_byte}"
            )
            
            return request_id
            
        except Exception as e:
            # Release memory allocation on failure
            self.memory_monitor.release_allocation(buffer_size, f"download_{chunk_metadata.sequence_number}")
            raise ChunkDownloadError(f"Failed to submit download request: {e}")
    
    def _get_or_create_session(self, url: str) -> DownloadSession:
        """Get or create HTTP session for URL."""
        parsed_url = urlparse(url)
        host_key = f"{parsed_url.scheme}://{parsed_url.netloc}"
        
        if host_key not in self.download_sessions:
            session_id = f"session_{len(self.download_sessions) + 1}"
            session = DownloadSession(
                session_id=session_id,
                base_url=host_key,
                max_connections=self.config.max_connections_per_host
            )
            session.start()
            self.download_sessions[host_key] = session
            
            logger.debug(f"Created new session: {session_id} for {host_key}")
        
        return self.download_sessions[host_key]
    
    async def _download_chunk(self, request: DownloadRequest) -> DownloadResult:
        """Download a single chunk."""
        request.mark_started()
        start_time = time.time()
        
        try:
            # Get session for this URL
            session = self._get_or_create_session(request.download_url)
            session.add_request()
            
            try:
                # Prepare headers
                headers = {
                    "User-Agent": self.config.user_agent
                }
                
                # Add range header
                if request.http_range:
                    range_header = f"bytes={request.http_range.start_byte}-{request.http_range.end_byte}"
                    headers["Range"] = range_header
                
                # Add custom headers
                if request.custom_headers:
                    headers.update(request.custom_headers)
                
                # Configure timeout
                timeout = aiohttp.ClientTimeout(
                    connect=self.config.connection_timeout_seconds,
                    sock_read=self.config.read_timeout_seconds,
                    total=self.config.total_timeout_seconds
                )
                
                # Make the request
                if session.session is None:
                    raise RuntimeError("Session not properly initialized")
                async with session.session.get(
                    request.download_url,
                    headers=headers,
                    timeout=timeout,
                    allow_redirects=True,
                    max_redirects=self.config.max_redirects
                ) as response:
                    
                    # Check status
                    if response.status not in {200, 206}:
                        return DownloadResult(
                            request=request,
                            status=DownloadStatus.HTTP_ERROR,
                            error_message=f"HTTP {response.status}: {response.reason}",
                            http_status_code=response.status,
                            download_time=time.time() - start_time
                        )
                    
                    # Read data
                    data = await response.read()
                    bytes_downloaded = len(data)
                    
                    # Update session stats
                    session.remove_request(bytes_downloaded)
                    
                    # Create successful result
                    result = DownloadResult(
                        request=request,
                        status=DownloadStatus.SUCCESS,
                        data=data,
                        download_time=time.time() - start_time,
                        bytes_downloaded=bytes_downloaded,
                        http_status_code=response.status,
                        response_headers=dict(response.headers)
                    )
                    
                    return result
                    
            finally:
                session.remove_request()
                
        except asyncio.TimeoutError as e:
            return DownloadResult(
                request=request,
                status=DownloadStatus.TIMEOUT,
                error_message=f"Download timeout: {e}",
                download_time=time.time() - start_time
            )
        
        except aiohttp.ClientConnectorError as e:
            return DownloadResult(
                request=request,
                status=DownloadStatus.NETWORK_ERROR,
                error_message=f"Connection error: {e}",
                download_time=time.time() - start_time
            )
        
        except aiohttp.ClientError as e:
            return DownloadResult(
                request=request,
                status=DownloadStatus.NETWORK_ERROR,
                error_message=f"Client error: {e}",
                download_time=time.time() - start_time
            )
        
        except Exception as e:
            return DownloadResult(
                request=request,
                status=DownloadStatus.NETWORK_ERROR,
                error_message=f"Unexpected error: {e}",
                download_time=time.time() - start_time
            )
    
    async def process_next_download(self) -> Optional[DownloadResult]:
        """
        Process the next pending download request.
        
        Returns:
            DownloadResult if processed, None if no requests pending
        """
        if not self._running:
            return None
        
        # Check memory pressure - stop NEW downloads at critical level
        pressure_level = self.memory_monitor.get_pressure_level()
        if pressure_level in [MemoryPressureLevel.CRITICAL, MemoryPressureLevel.EMERGENCY]:
            logger.debug("Memory pressure %s - not starting new downloads", pressure_level.value)
            return None
        
        # Process priority downloads first, but only if they exist
        # Check if priority system has pending work before calling process_priority_downloads
        if self._file_server_url and self.priority_system and self.priority_system.has_pending_pieces():
            priority_result = await self.process_priority_downloads(self._file_server_url)
            if priority_result:
                return priority_result
            else:
                logger.debug("No more priority downloads available, switching to regular chunks")
        
        # No priority downloads available, process regular requests
        if not self.active_requests:
            logger.debug("No active regular download requests available")
            return None
        else:
            logger.debug(f"Processing regular downloads: {len(self.active_requests)} requests pending")
        
        
        # Sort by sequence number first (for sequential processing), then priority, then creation time
        sorted_requests = sorted(
            self.active_requests.values(),
            key=lambda r: (r.chunk_metadata.sequence_number, r.priority_level, r.created_time)
        )
        
        request = sorted_requests[0]
        request_id = request.request_id
        
        logger.debug(f"Selected chunk {request.chunk_metadata.sequence_number} for download from {len(self.active_requests)} active requests")
        
        # Remove from active requests
        self.active_requests.pop(request_id)
        
        try:
            # Acquire semaphore for concurrency control
            if self._semaphore is None:
                raise RuntimeError("Download manager not started")
            
            
            # Update progress
            self._progress.set_active_downloads(len(self.active_requests))
            
            # Download the chunk
            logger.info(f"🔽 Starting download: part {request.chunk_metadata.sequence_number}, range {request.http_range.start_byte}-{request.http_range.end_byte} ({request.http_range.size/1024/1024:.1f}MB)")
            result = await self._download_chunk(request)
            
            # Log completion
            if result.is_success():
                logger.info(f"✅ Download complete: part {request.chunk_metadata.sequence_number}, range {request.http_range.start_byte}-{request.http_range.end_byte} ({len(result.data)/1024/1024:.1f}MB)")
            else:
                logger.warning(f"❌ Download failed: part {request.chunk_metadata.sequence_number}, range {request.http_range.start_byte}-{request.http_range.end_byte} - {result.error_message}")
            
            # Mark request as completed
            request.mark_completed()
            
            # Update statistics
            self._update_stats(result)
            
            # Update progress
            if result.is_success():
                self._progress.add_completed_chunk(result.bytes_downloaded)
            else:
                self._progress.add_failed_chunk()
            
            # Store completed request
            self.completed_requests[request_id] = result
            
            # Handle retry logic if needed
            if result.is_failure():
                await self._handle_download_failure(result)
            
            # Memory will be released by tar worker after processing complete part
            
            logger.debug(f"Download completed: {request_id}, status={result.status.value}")
            
            return result
                
        except Exception as e:
            # Create error result
            result = DownloadResult(
                request=request,
                status=DownloadStatus.NETWORK_ERROR,
                error_message=f"Processing error: {e}",
                download_time=request.get_duration()
            )
            
            # Store completed request
            self.completed_requests[request_id] = result
            
            # Memory will be released by tar worker after processing complete part
            
            return result
    
    async def process_priority_downloads(self, base_url: str = "http://example.com") -> Optional[DownloadResult]:
        """
        Process priority chunk downloads.
        
        Args:
            base_url: Base URL for priority downloads
            
        Returns:
            DownloadResult if processed, None if no priority downloads
        """
        if not self._running or self._paused:
            return None
        
        # Get next priority sub-piece
        sub_piece = await self.priority_system.get_next_sub_piece()
        if not sub_piece:
            return None
        
        try:
            # Get the actual priority request to get the correct download URL
            priority_request = self.priority_system.get_request_for_piece(sub_piece.piece_id)
            if not priority_request:
                logger.error(f"No priority request found for piece {sub_piece.piece_id}")
                return None
            
            # Create temporary request for sub-piece
            temp_chunk = ChunkMetadata(
                sequence_number=0,
                path=f"/priority/{sub_piece.chunk_id}",
                expected_sha256="",  # Not needed for download
                size=sub_piece.http_range.size,
                is_first_chunk=True,
                priority_level=sub_piece.priority_level
            )
            
            # Use the correct download URL from the priority request
            download_url = priority_request.download_url
            
            request = DownloadRequest(
                request_id=f"priority_{sub_piece.piece_id}",
                chunk_metadata=temp_chunk,
                download_url=download_url,
                http_range=sub_piece.http_range
            )
            
            # Download the sub-piece
            logger.info(f"🔼 Starting priority download: sub-piece {sub_piece.piece_id} ({sub_piece.http_range.size/1024/1024:.1f}MB)")
            result = await self._download_chunk(request)
            
            # Log priority completion
            if result.is_success():
                logger.info(f"✅ Priority download complete: sub-piece {sub_piece.piece_id} ({len(result.data)/1024/1024:.1f}MB)")
            else:
                logger.warning(f"❌ Priority download failed: sub-piece {sub_piece.piece_id} - {result.error_message}")
            
            # Update priority system
            if result.is_success() and result.data is not None:
                await self.priority_system.complete_sub_piece(sub_piece.piece_id, result.data)
            else:
                await self.priority_system.fail_sub_piece(sub_piece.piece_id, result.error_message or "Unknown error")
            
            return result
            
        except Exception as e:
            # Fail the sub-piece
            await self.priority_system.fail_sub_piece(sub_piece.piece_id, str(e))
            return None
    
    async def process_all_downloads(self) -> List[DownloadResult]:
        """
        Process all pending downloads concurrently.
        
        Returns:
            List of DownloadResult objects
        """
        if not self._running:
            return []
        
        results = []
        
        # Process regular downloads
        while self.active_requests and not self._paused:
            result = await self.process_next_download()
            if result:
                results.append(result)
            else:
                break
        
        return results
    
    async def _handle_download_failure(self, result: DownloadResult) -> None:
        """Handle download failure with retry logic."""
        request = result.request
        
        # Create failure info
        failure_info = FailureInfo(
            chunk_id=f"chunk_{request.chunk_metadata.sequence_number}",
            failure_type=self._classify_failure_type(result),
            error_message=result.error_message or "Unknown error",
            retry_count=request.retry_count,
            timestamp=time.time()
        )
        
        # Record failure
        self.retry_manager.record_failure(
            chunk_id=failure_info.chunk_id,
            failure_type=failure_info.failure_type,
            error_message=failure_info.error_message
        )
        
        # Check if should retry
        retry_decision = self.retry_manager.should_retry(failure_info)
        
        if retry_decision.should_retry:
            # Increment retry count and resubmit
            request.increment_retry()
            
            # Add back to active requests after delay
            if retry_decision.delay_seconds > 0:
                await asyncio.sleep(retry_decision.delay_seconds)
            
            # Re-add to active requests
            self.active_requests[request.request_id] = request
            
            logger.info(f"Retrying download: {request.request_id}, attempt {request.retry_count}")
    
    def _classify_failure_type(self, result: DownloadResult) -> FailureType:
        """Classify download failure type."""
        if result.status == DownloadStatus.TIMEOUT:
            return FailureType.TIMEOUT_ERROR
        elif result.status == DownloadStatus.HTTP_ERROR:
            if result.http_status_code in {401, 403}:
                return FailureType.AUTHENTICATION_ERROR
            elif result.http_status_code == 404:
                return FailureType.PERMANENT_ERROR
            else:
                return FailureType.NETWORK_ERROR
        elif result.status == DownloadStatus.NETWORK_ERROR:
            return FailureType.NETWORK_ERROR
        else:
            return FailureType.NETWORK_ERROR
    
    def _update_stats(self, result: DownloadResult) -> None:
        """Update internal statistics."""
        if result.is_success():
            self._stats["downloads_completed"] += 1
            self._stats["total_bytes_downloaded"] += result.bytes_downloaded
        else:
            self._stats["downloads_failed"] += 1
        
        self._stats["total_download_time"] += result.download_time
    
    def get_download_statistics(self) -> Dict[str, Any]:
        """
        Get download statistics.
        
        Returns:
            Dictionary with download statistics
        """
        current_time = time.time()
        elapsed_time = current_time - self._stats["start_time"]
        
        stats = self._stats.copy()
        stats.update({
            "active_downloads": len(self.active_requests),
            "completed_downloads": len(self.completed_requests),
            "failed_downloads": self._stats["downloads_failed"],
            "active_sessions": len(self.download_sessions),
            "elapsed_time": elapsed_time
        })
        
        # Calculate rates
        total_downloads = self._stats["downloads_completed"] + self._stats["downloads_failed"]
        if total_downloads > 0:
            stats["success_rate"] = self._stats["downloads_completed"] / total_downloads
            stats["failure_rate"] = self._stats["downloads_failed"] / total_downloads
            stats["average_download_speed_mbps"] = (
                (self._stats["total_bytes_downloaded"] * 8) / (self._stats["total_download_time"] * 1024 * 1024)
                if self._stats["total_download_time"] > 0 else 0.0
            )
        else:
            stats["success_rate"] = 0.0
            stats["failure_rate"] = 0.0
            stats["average_download_speed_mbps"] = 0.0
        
        return stats
    
    def get_download_progress(self) -> DownloadProgress:
        """Get current download progress."""
        # Update active downloads count
        self._progress.set_active_downloads(len(self.active_requests))
        return self._progress
    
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
        for request_id, result in self.completed_requests.items():
            request_age = current_time - result.request.created_time
            if request_age > max_age_seconds:
                old_request_ids.append(request_id)
        
        # Remove old requests
        for request_id in old_request_ids:
            self.completed_requests.pop(request_id)
            cleanup_count += 1
        
        if cleanup_count > 0:
            logger.info(f"Cleaned up {cleanup_count} completed download requests")
        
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
        if self._paused:
            status += " (paused)"
        return f"ChunkDownloadManager({len(self.active_requests)} active, {status})"
    
    def __repr__(self) -> str:
        """Detailed string representation."""
        stats = self.get_download_statistics()
        return (
            f"ChunkDownloadManager("
            f"active={stats['active_downloads']}, "
            f"completed={stats['completed_downloads']}, "
            f"failed={stats['failed_downloads']}, "
            f"success_rate={stats['success_rate']:.2%}"
            f")"
        )