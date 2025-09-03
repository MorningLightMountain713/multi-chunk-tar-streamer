"""
ChunkedStreamer - Main orchestrator for chunked file downloads.

Integrates all 9 components to provide chunked downloads with SHA256 verification,
replacing existing streamer.py functionality while maintaining interface compatibility.
"""

import asyncio
import os
import time
import multiprocessing
from pathlib import Path
from typing import Optional, Callable, Dict, Any, List, Set
from dataclasses import dataclass
from enum import Enum
from logging_config import get_logger

# Import all 9 components
from memory_monitor import MemoryMonitor, MemoryPressureLevel
from metadata_parser import MetadataParser, ParsedBootstrapData
from range_header_manager import RangeHeaderManager
from sha_verifier import SHA256Verifier
from retry_manager import RetryManager, RetryPolicy, BackoffStrategy
# Priority system removed
from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig, DownloadStatus
from backpressure_coordinator import BackpressureCoordinator, BackpressureConfig
from chunk_assembly_queue import ChunkAssemblyQueue, AssemblyQueueConfig, ChunkData
import stream_worker

# Import original models for compatibility
from models import BootstrapInfo, FileInfo

logger = get_logger("chunked_streamer")


class StreamerStatus(Enum):
    """Status of the chunked streamer."""
    IDLE = "idle"
    INITIALIZING = "initializing"
    DOWNLOADING = "downloading"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class StreamerConfig:
    """Configuration for ChunkedStreamer."""
    # Memory constraints
    max_memory_usage_mb: int = 3800  # 3.8GB to stay under 4GB limit
    memory_warning_threshold: float = 0.8
    memory_critical_threshold: float = 0.9
    
    # Download settings
    max_concurrent_downloads: int = 10
    chunk_size_mib: int = 8  # Default chunk size - reduced for memory constraints
    # Priority chunk system removed - all chunks handled equally
    enable_adaptive_concurrency: bool = False
    connection_pool_size: int = 4
    
    # Timeouts
    connect_timeout: int = 10
    read_timeout: int = 30
    processing_timeout: int = 60
    total_timeout: int = 3600  # 1 hour max
    
    # Retry settings
    max_retries: int = 3
    base_delay: float = 1.0
    max_delay: float = 60.0
    
    def __post_init__(self):
        if self.max_memory_usage_mb <= 0:
            raise ValueError("max_memory_usage_mb must be positive")
        if not 0.0 <= self.memory_warning_threshold <= 1.0:
            raise ValueError("memory_warning_threshold must be between 0 and 1")
        if not 0.0 <= self.memory_critical_threshold <= 1.0:
            raise ValueError("memory_critical_threshold must be between 0 and 1")
        if self.memory_warning_threshold >= self.memory_critical_threshold:
            raise ValueError("memory_warning_threshold must be less than memory_critical_threshold")
        if self.max_concurrent_downloads <= 0:
            raise ValueError("max_concurrent_downloads must be positive")
        if self.chunk_size_mib <= 0:
            raise ValueError("chunk_size_mib must be positive")


@dataclass
class StreamerStats:
    """Statistics about the chunked streamer progress."""
    status: StreamerStatus
    total_chunks: int
    downloaded_chunks: int
    verified_chunks: int
    processed_chunks: int
    completed_chunks: int
    failed_chunks: int
    
    # Progress metrics
    bytes_downloaded: int
    bytes_processed: int
    total_bytes: int
    
    # Performance metrics
    download_speed_mbps: float
    processing_speed_mbps: float
    elapsed_seconds: float
    estimated_remaining_seconds: float
    
    # Memory usage
    memory_usage_mb: float
    memory_usage_percent: float
    
    # Concurrency tracking
    max_concurrent_downloads_used: int = 0
    
    # Recovery tracking
    retry_count: int = 0
    
    @property
    def download_progress_percent(self) -> float:
        if self.total_chunks == 0:
            return 0.0
        return (self.downloaded_chunks / self.total_chunks) * 100.0
    
    @property 
    def progress_percent(self) -> float:
        """Overall progress percentage (for interface compatibility)."""
        # Use byte-based progress for more granular tracking
        if self.total_bytes == 0:
            return 0.0
        return (self.bytes_downloaded / self.total_bytes) * 100.0
    
    @property
    def processing_progress_percent(self) -> float:
        if self.total_chunks == 0:
            return 0.0
        return (self.processed_chunks / self.total_chunks) * 100.0
    
    @property
    def is_complete(self) -> bool:
        return (self.status == StreamerStatus.COMPLETED and 
                self.processed_chunks == self.total_chunks and 
                self.failed_chunks == 0)


class ChunkedStreamer:
    """
    Main orchestrator for chunked file downloads with SHA256 verification.
    
    Integrates all 9 components:
    1. MemoryMonitor - 4GB limit enforcement
    2. MetadataParser - Bootstrap parsing and planning
    3. RangeHeaderManager - HTTP range optimization
    4. SHA256Verifier - Process-isolated verification
    5. RetryManager - Intelligent failure handling
    6. ChunkPrioritySystem - First chunk coordination
    7. ChunkDownloadManager - HTTP orchestration
    8. BackpressureCoordinator - System-wide flow control
    9. ChunkAssemblyQueue - Sequential processing
    
    Replaces existing HttpStreamer functionality with chunked approach
    while maintaining interface compatibility with flux_config_frontend.
    """
    
    def __init__(self, config: StreamerConfig):
        self.config = config
        
        # Component instances (initialized in setup)
        self.memory_monitor: Optional[MemoryMonitor] = None
        self.metadata_parser: Optional[MetadataParser] = None
        self.range_manager: Optional[RangeHeaderManager] = None
        self.sha_verifier: Optional[SHA256Verifier] = None
        self.retry_manager: Optional[RetryManager] = None
        # Priority system removed
        self.download_manager: Optional[ChunkDownloadManager] = None
        self.backpressure_coordinator: Optional[BackpressureCoordinator] = None
        self.assembly_queue: Optional[ChunkAssemblyQueue] = None
        
        # State tracking
        self._status = StreamerStatus.IDLE
        self._bootstrap_info: Optional[BootstrapInfo] = None
        self._start_time: Optional[float] = None
        self._progress_callback: Optional[Callable[[StreamerStats], None]] = None
        self._shutdown_event = asyncio.Event()
        self._file_server_url: str = ""
        self._download_task: Optional[asyncio.Task] = None
        self._processing_task: Optional[asyncio.Task] = None
        
        # Progressive range submission tracking
        self._chunk_ranges: Dict[int, List] = {}  # chunk_seq -> all ranges (RangeCalculationResult.ranges)
        self._submitted_ranges: Dict[int, int] = {}  # chunk_seq -> count of submitted ranges  
        self._chunk_urls: Dict[int, str] = {}  # chunk_seq -> download URL
        self._chunk_metadata: Dict[int, Any] = {}  # chunk_seq -> ChunkMetadata
        self._completed_downloads: Dict[int, int] = {}  # part_id -> count of completed downloads
        
        # Failed range submission tracking for retry
        self._failed_submissions: Dict[int, Set[int]] = {}  # chunk_seq -> set of failed range indices
        
        # Chunk data reassembly tracking
        self._chunk_data: Dict[int, Dict[str, bytes]] = {}  # chunk_seq -> {range_key: data}
        self._completed_chunks: Set[int] = set()  # chunks that have been assembled and processed
        
        # Direct progress tracking
        self._total_bytes_downloaded: int = 0  # Track bytes downloaded directly
        self._actual_total_bytes: int = 0  # Track actual total bytes from assembled chunks
        
        # Tar processing multiprocessing components
        self.tar_queue: Optional[multiprocessing.Queue] = None
        self.tar_stop_event: Optional[multiprocessing.Event] = None
        self.tar_process: Optional[multiprocessing.Process] = None
        
        logger.info("ChunkedStreamer initialized with config: %s", config)
        
    async def initialize_components(self) -> bool:
        """Initialize all 9 components with proper configuration."""
        try:
            logger.info("Initializing ChunkedStreamer components")
            
            # 1. Memory Monitor - Foundation layer
            memory_limit_bytes = self.config.max_memory_usage_mb * 1024 * 1024
            # Use smaller safety margin for production: 5% of memory limit, maximum 200MB
            safety_margin_bytes = min(200 * 1024 * 1024, int(memory_limit_bytes * 0.05))
            self.memory_monitor = MemoryMonitor(
                max_memory_bytes=memory_limit_bytes,
                safety_margin_bytes=safety_margin_bytes,
                track_history=True
            )
            
            # 2. Metadata Parser - Data processing layer
            self.metadata_parser = MetadataParser(self.memory_monitor)
            
            # 3. Range Header Manager - Network operations layer
            self.range_manager = RangeHeaderManager(
                memory_monitor=self.memory_monitor,
                default_range_size=self.config.chunk_size_mib * 1024 * 1024,
                first_chunk_range_size=1024 * 1024,  # 1MB default
                max_ranges_per_chunk=30  # Reduced to prevent memory exhaustion with progressive submission
            )
            
            # 4. SHA256 Verifier - Verification layer
            self.sha_verifier = SHA256Verifier(
                memory_monitor=self.memory_monitor,
                process_count=4,
                verification_timeout=self.config.processing_timeout,
                max_queue_size=100
            )
            
            # 5. Retry Manager - Failure handling layer
            self.retry_manager = RetryManager(
                max_retries=self.config.max_retries,
                base_delay=self.config.base_delay,
                max_delay=self.config.max_delay,
                backoff_strategy=BackoffStrategy.EXPONENTIAL,
                jitter=True
            )
            
            # 6. Priority System removed - using simple approach
            self.priority_system = None
            
            # 7. Chunk Download Manager - HTTP orchestration  
            download_config = DownloadManagerConfig(
                max_concurrent_downloads=self.config.max_concurrent_downloads,
                connection_timeout_seconds=self.config.connect_timeout,
                read_timeout_seconds=self.config.read_timeout,
                total_timeout_seconds=self.config.total_timeout
            )
            self.download_manager = ChunkDownloadManager(
                self.memory_monitor, self.retry_manager, None, download_config
            )
            
            # 8. Backpressure Coordinator - System-wide flow control
            backpressure_config = BackpressureConfig(
                check_interval_seconds=1.0,
                memory_warning_threshold=self.config.memory_warning_threshold,
                memory_critical_threshold=self.config.memory_critical_threshold,
                max_concurrent_downloads=10,  # Will be overridden by StreamerConfig value
                min_concurrent_downloads=1   # Keep as minimum floor
            )
            self.backpressure_coordinator = BackpressureCoordinator(
                self.memory_monitor, self.download_manager, backpressure_config, self.config
            )
            
            # 9. Chunk Assembly Queue - Sequential processing
            assembly_config = AssemblyQueueConfig(
                max_buffer_size=self.config.max_concurrent_downloads * 2,
                memory_warning_threshold=self.config.memory_warning_threshold,
                memory_critical_threshold=self.config.memory_critical_threshold,
                processing_timeout_seconds=self.config.processing_timeout
            )
            self.assembly_queue = ChunkAssemblyQueue(
                assembly_config, self.memory_monitor
            )
            
            # Start SHA verifier process pool
            if self.sha_verifier:
                self.sha_verifier.start_verification_workers()
                logger.info("SHA256 verifier workers started")
                logger.debug("SHA verifier process pool: %s", self.sha_verifier.process_pool)
                logger.debug("SHA verifier is running: %s", self.sha_verifier.is_running())
            
            logger.info("All 9 components initialized successfully")
            return True
            
        except Exception as e:
            logger.error("Error initializing components: %s", e)
            return False
        
    async def stream_tar_to_filesystem(
        self, 
        bootstrap_url: str,
        file_server_url: str,
        dest_path: Path,
        progress_callback: Optional[Callable[[StreamerStats], None]] = None
    ) -> StreamerStats:
        """
        Main entry point - stream chunked tar to filesystem.
        
        Compatible interface with existing HttpStreamer.http_stream_tar_to_fs()
        """
        try:
            logger.info("Starting chunked stream to %s", dest_path)
            
            self._status = StreamerStatus.INITIALIZING
            self._start_time = time.time()
            self._progress_callback = progress_callback
            
            # Initialize components if not already done
            if self.memory_monitor is None:
                logger.info("Initializing components...")
                if not await self.initialize_components():
                    logger.error("Component initialization failed")
                    self._status = StreamerStatus.FAILED
                    return self.get_stats()
                logger.info("Component initialization successful")
            
            # Start download process
            logger.info("Starting download process...")
            if not await self.start_download(bootstrap_url, file_server_url):
                logger.error("Download start failed")
                self._status = StreamerStatus.FAILED
                return self.get_stats()
            logger.info("Download process started successfully")
            
            # Start concurrent download processing, tar processing, and tar completion monitoring
            logger.info("Starting download, tar processing, and tar completion monitoring tasks...")
            self._status = StreamerStatus.DOWNLOADING
            if progress_callback:
                progress_callback(self.get_stats())
            download_task = asyncio.create_task(self._process_downloads())
            tar_task = asyncio.create_task(self.process_chunks_to_tar(dest_path))
            tar_monitor_task = asyncio.create_task(self._monitor_tar_completion())
            
            # Wait for all to complete
            try:
                logger.info("Waiting for download, tar, and tar monitor tasks to complete...")
                logger.debug("About to wait for download, tar, and tar monitor tasks")
                download_result, tar_result, _ = await asyncio.gather(download_task, tar_task, tar_monitor_task)
                logger.info("Tasks completed - download: %s, tar: %s", download_result, tar_result)
                logger.info("Tasks completed - download: %s, tar: %s", download_result, tar_result)
                if not download_result or not tar_result:
                    logger.error("One or both tasks failed")
                    self._status = StreamerStatus.FAILED
                    return self.get_stats()
            except Exception as e:
                logger.error("Error in download/tar processing: %s", e)
                logger.exception("Exception in gather: %s", e)
                self._status = StreamerStatus.FAILED
                return self.get_stats()
            
            self._status = StreamerStatus.COMPLETED
            
            # Call progress callback with final stats if provided
            if progress_callback:
                progress_callback(self.get_stats())
            
            logger.info("Chunked stream completed successfully")
            return self.get_stats()
            
        except Exception as e:
            logger.error("Error in stream_tar_to_filesystem: %s", e)
            self._status = StreamerStatus.FAILED
            return self.get_stats()
        
    async def start_download(self, bootstrap_url: str, file_server_url: str) -> bool:
        """Start the chunked download process."""
        try:
            logger.info("Starting download from %s", bootstrap_url)
            logger.info("File server URL: %s", file_server_url)
            logger.debug("start_download called with %s", bootstrap_url)
            
            # Fetch bootstrap metadata from API
            from helpers import do_http
            
            logger.info("Fetching bootstrap metadata from %s", bootstrap_url)
            try:
                bootstrap_data = await do_http(
                    bootstrap_url, connect_timeout=2, total_timeout=5
                )
                logger.debug("HTTP request succeeded, got data: %s", type(bootstrap_data))
            except Exception as e:
                logger.error("Exception during HTTP request: %s", e)
                logger.exception("HTTP request exception: %s", e)
                return False
            
            if not bootstrap_data:
                logger.error("Failed to fetch bootstrap metadata from %s", bootstrap_url)
                logger.warning("HTTP request returned empty data")
                return False
                
            logger.info("Received bootstrap data: %s keys", list(bootstrap_data.keys()) if bootstrap_data else 'None')
            logger.debug("Bootstrap data keys: %s", list(bootstrap_data.keys()))
            
            # Extract latest entry from bootstrap API response (same as original code)
            latest_key = max(bootstrap_data.keys())
            bootstrap_raw = bootstrap_data[latest_key]
            logger.info("Using bootstrap entry: %s", latest_key)
            
            # Free the bootstrap_data dict after extracting what we need
            del bootstrap_data
            
            # Parse bootstrap metadata using the latest entry
            if self.metadata_parser is None:
                logger.error("Metadata parser not initialized")
                logger.error("Metadata parser not initialized")
                return False
            logger.debug("About to parse bootstrap info with %d keys: %s", len(bootstrap_raw), list(bootstrap_raw.keys()))
            try:
                parsed_data = self.metadata_parser.parse_bootstrap_info(bootstrap_raw)
                if not parsed_data:
                    logger.error("Failed to parse bootstrap metadata")
                    logger.error("Failed to parse bootstrap metadata - returned None")
                    return False
                logger.debug("Successfully parsed bootstrap data, got %d files", len(parsed_data.files))
                # Free raw bootstrap data after parsing
                del bootstrap_raw
            except Exception as e:
                logger.error("Exception during bootstrap parsing: %s", e)
                logger.exception("Exception during bootstrap parsing: %s", e)
                return False
            
            # Create compatible bootstrap info for internal tracking using parsed data
            # Convert FileData to bootstrap parts format expected by components
            bootstrap_parts = []
            for file_data in parsed_data.files:
                bootstrap_parts.append(type('BootstrapPart', (), {
                    'path': file_data.path,
                    'sha256': file_data.sha256,
                    'bytes': file_data.size
                })())
            
            self._bootstrap_info = type('BootstrapInfo', (), {
                'bootstrap_parts': bootstrap_parts,
                'bootstrap': type('Bootstrap', (), {'bytes': parsed_data.total_size})(),
                'block_height': parsed_data.block_height
            })()
            
            logger.info("Parsed bootstrap: %d parts, %d bytes total, block height: %s", 
                       len(self._bootstrap_info.bootstrap_parts), 
                       self._bootstrap_info.bootstrap.bytes,
                       self._bootstrap_info.block_height)
            logger.info("Bootstrap parsed successfully - %d parts", len(self._bootstrap_info.bootstrap_parts))
            
            # Initialize assembly queue with chunk count
            if self.assembly_queue is None:
                logger.error("Assembly queue not initialized")
                logger.error("Assembly queue not initialized!")
                return False
            logger.debug("Initializing assembly queue with %d chunks", len(self._bootstrap_info.bootstrap_parts))
            await self.assembly_queue.initialize(len(self._bootstrap_info.bootstrap_parts))
            logger.debug("Assembly queue initialized")
            
            # Set up chunk processing pipeline
            logger.info("Setting up download pipeline...")
            logger.debug("About to set up download pipeline")
            await self._setup_download_pipeline(file_server_url)
            logger.debug("Download pipeline setup completed")
            
            # Validate that download requests were actually submitted
            if self.download_manager and hasattr(self.download_manager, 'active_requests'):
                active_count = len(self.download_manager.active_requests)
                logger.info(f"Pipeline setup completed with {active_count} active download requests")
                
                if active_count == 0:
                    logger.warning("No download requests were submitted - this may cause hanging")
                    
                    # Try to get more info about why no requests were submitted
                    if hasattr(self.download_manager, 'completed_requests'):
                        completed_count = len(self.download_manager.completed_requests)
                        logger.warning(f"Completed requests: {completed_count}")
                    
                    # Don't fail here immediately - let the timeout handling catch it
                    # But warn the user that this might hang
            else:
                logger.warning("Cannot validate download requests - download manager not accessible")
            
            logger.info("Download pipeline setup completed")
            
            self._status = StreamerStatus.DOWNLOADING
            return True
            
        except Exception as e:
            logger.error("Error starting download: %s", e)
            import traceback
            logger.error("Traceback: %s", traceback.format_exc())
            return False
        
    async def _setup_download_pipeline(self, file_server_url: str) -> None:
        """Set up the download pipeline with all components."""
        try:
            # Store file server URL for priority downloads
            self._file_server_url = file_server_url
            if self.download_manager:
                self.download_manager._file_server_url = file_server_url
            # Start backpressure coordinator
            if self.backpressure_coordinator is None:
                logger.error("Backpressure coordinator not initialized")
                return
            self.backpressure_coordinator.start()
            
            # Priority system removed
            
            # Start download manager
            if self.download_manager is None:
                logger.error("Download manager not initialized")
                return
            
            logger.info("Starting download manager...")
            self.download_manager.start()
            logger.info("Download manager started")
            
            # Create and submit download tasks for all chunks
            if self._bootstrap_info is None or self._bootstrap_info.bootstrap_parts is None:
                logger.error("Bootstrap info not properly initialized")
                return
            
            # Generate chunk metadata from bootstrap parts
            if self.metadata_parser is None:
                logger.error("Metadata parser not initialized")
                return
            
            # Create ParsedBootstrapData from bootstrap info for chunk metadata generation
            files = []
            for part in self._bootstrap_info.bootstrap_parts:
                from metadata_parser import FileData
                files.append(FileData(path=part.path, sha256=part.sha256, size=part.bytes))
            
            from metadata_parser import ParsedBootstrapData
            parsed_data = ParsedBootstrapData(
                files=files,
                total_size=self._bootstrap_info.bootstrap.bytes,
                chunk_count=len(files),
                timestamp=0,
                block_height=self._bootstrap_info.block_height
            )
            
            # Free the temporary files list after creating ParsedBootstrapData
            del files
            
            chunk_metadata_list = self.metadata_parser.get_chunk_metadata(parsed_data)
            
            # Free parsed_data after getting chunk metadata
            del parsed_data
            
            # Submit initial chunks conservatively to avoid memory exhaustion
            # Only start downloads for first part, let processing loop handle the rest sequentially
            max_initial_parts = 1  # Only Part 0 initially for sequential processing
            
            for i, chunk_meta in enumerate(chunk_metadata_list):
                download_url = f"{file_server_url}/{chunk_meta.path}"
                
                try:
                    # All chunks: split using range headers, then submit to download manager
                    range_result = self.range_manager.calculate_ranges(
                        file_size=chunk_meta.size,
                        priority_level=1  # Simple priority level
                    )
                    
                    # Use ranges as calculated - no optimization needed
                    optimized_ranges = range_result.ranges
                    
                    # Free the range_result object after extracting ranges
                    del range_result
                    
                    # Store range information for progressive submission
                    chunk_seq = chunk_meta.sequence_number
                    self._chunk_ranges[chunk_seq] = optimized_ranges
                    self._chunk_urls[chunk_seq] = download_url
                    self._chunk_metadata[chunk_seq] = chunk_meta
                    self._submitted_ranges[chunk_seq] = 0
                    
                    # Debug: log the range count for this part
                    logger.debug("RANGE_DEBUG: Part %d assigned %d ranges", chunk_seq, len(optimized_ranges))
                    
                    # Submit ranges only for initial parts to avoid memory exhaustion
                    if i >= max_initial_parts:
                        logger.debug("Skipping initial submission for part %d - will be handled by processing loop", i)
                        continue
                    
                    # Only submit enough ranges initially to keep all workers busy
                    max_initial_ranges = min(self.config.max_concurrent_downloads, len(optimized_ranges))  # Up to max_concurrent_downloads ranges per initial part
                    ranges_to_submit = optimized_ranges[:max_initial_ranges]
                    
                    for j, http_range in enumerate(ranges_to_submit):
                        
                        # Try to submit range - no retries during pipeline setup
                        try:
                            sub_request_id = await self.download_manager.submit_download_request(
                                chunk_metadata=chunk_meta,
                                download_url=download_url,
                                http_range=http_range
                            )
                            self._submitted_ranges[chunk_seq] += 1
                        except Exception as e:
                            if "Unable to allocate memory" in str(e):
                                logger.info("Memory exhausted during pipeline setup, skipping range %d for chunk %d - processing loop will handle it", j, i)
                            else:
                                logger.warning("Failed to submit range %d for chunk %d: %s", j, i, e)
                            # Continue with next range instead of retrying
                    
                    logger.debug("Initially submitted %d of %d ranges for chunk %d: %s", 
                               len(ranges_to_submit), len(optimized_ranges), i, chunk_meta.path)
                except Exception as e:
                    logger.error("Failed to process chunk %d: %s - %s", i, chunk_meta.path, e)
                    raise
            
            logger.info("Download pipeline configured successfully")
            
            logger.info("Download pipeline configured and %d download requests submitted", len(chunk_metadata_list))
            
        except Exception as e:
            logger.error("Error setting up download pipeline: %s", e)
            raise
    
    async def _process_downloads(self) -> bool:
        """Process download requests with concurrent downloads and sequential streaming."""
        try:
            logger.info("Starting concurrent download processing with sequential streaming")
            
            if self.download_manager is None or self.assembly_queue is None:
                logger.error("Download manager or assembly queue not initialized")
                return False
            
            # Initialize concurrent download coordination
            completed_chunks = {}  # {part_id: {chunk_seq: result}}
            next_expected_chunk = {}  # {part_id: next_chunk_seq_to_stream}
            processed_downloads = 0
            total_expected_ranges = sum(len(ranges) for ranges in self._chunk_ranges.values())
            
            # Initialize next expected chunk for each part
            for part_id in self._chunk_ranges.keys():
                next_expected_chunk[part_id] = 0
                completed_chunks[part_id] = {}
            
            # Completion queue for download results
            completion_queue = asyncio.Queue()
            
            # Start concurrent download workers
            num_workers = self.config.max_concurrent_downloads
            download_tasks = []
            for worker_id in range(num_workers):
                task = asyncio.create_task(self._download_worker(worker_id, completion_queue))
                download_tasks.append(task)
            
            logger.info(f"Started {num_workers} concurrent download workers")
            
            # Add timeout handling  
            start_time = time.time()
            max_wait_time = self.config.total_timeout
            last_progress_time = start_time
            no_progress_timeout = 30.0
            
            # Process completed downloads and maintain streaming order
            while not self._shutdown_event.is_set():
                current_time = time.time()
                
                # Check total timeout
                if current_time - start_time > max_wait_time:
                    logger.error(f"Download processing timed out after {max_wait_time}s")
                    return False
                
                # Check no-progress timeout
                if current_time - last_progress_time > no_progress_timeout:
                    logger.error(f"No download progress for {no_progress_timeout}s, giving up")
                    return False
                
                # Wait for completed download from workers
                try:
                    result = await asyncio.wait_for(completion_queue.get(), timeout=0.1)
                    last_progress_time = current_time
                except asyncio.TimeoutError:
                    # Check if all workers are done
                    active_workers = sum(1 for task in download_tasks if not task.done())
                    has_active_requests = bool(getattr(self.download_manager, 'active_requests', {}))
                    
                    # Check if there are still parts that haven't been submitted
                    unsubmitted_parts = len([part_id for part_id in self._chunk_ranges.keys() 
                                           if self._submitted_ranges.get(part_id, 0) == 0])
                    
                    if active_workers == 0 and not has_active_requests and unsubmitted_parts == 0:
                        logger.info("All download workers completed - processing complete")
                        break
                    continue
                
                # Process completed download result with ordering
                try:
                    if result.status == DownloadStatus.SUCCESS and result.data:
                        part_id = result.request.chunk_metadata.sequence_number
                        http_range = result.request.http_range
                        
                        # Find which chunk within the part this range belongs to
                        chunk_within_part = self._find_chunk_sequence_in_part(part_id, http_range)
                        if chunk_within_part is None:
                            logger.error(f"Could not determine chunk sequence for part {part_id}, range {http_range.start_byte}-{http_range.end_byte}")
                            continue
                        
                        logger.info(f"📥 Downloaded chunk {chunk_within_part} of part {part_id} ({len(result.data)} bytes)")
                        
                        # Track completed downloads for part completion logic
                        self._completed_downloads[part_id] = self._completed_downloads.get(part_id, 0) + 1
                        
                        # Check if this part completed all downloads and try to start next part
                        total_chunks_for_part = len(self._chunk_ranges.get(part_id, []))
                        if self._completed_downloads[part_id] == total_chunks_for_part:
                            logger.info(f"🎯 Part {part_id} completed all {total_chunks_for_part} downloads, trying to start next part")
                            
                            # Warn if not all ranges were submitted for this part
                            if not self._all_ranges_submitted_for_part(part_id):
                                logger.warning(f"⚠️ Part {part_id} completed downloads but not all ranges were submitted - some chunks may be missing")
                            
                            await self._try_start_new_part()
                        
                        # Store completed chunk in ordering buffer
                        completed_chunks[part_id][chunk_within_part] = result
                        
                        # Stream all ready chunks in order
                        await self._stream_ready_chunks(part_id, completed_chunks, next_expected_chunk)
                        
                        processed_downloads += 1
                    else:
                        logger.warning(f"❌ Chunk download failed: {result.status.name}")
                except Exception as e:
                    logger.error("Exception processing download result: %s", e)
                    continue
            
            # Clean up download workers
            for task in download_tasks:
                if not task.done():
                    task.cancel()
                    
            logger.info("Download processing completed: %d/%d ranges processed", processed_downloads, total_expected_ranges)
            return processed_downloads > 0
            
        except Exception as e:
            logger.error("Error in download processing: %s", e)
            return False
    
    async def _download_worker(self, worker_id: int, completion_queue: asyncio.Queue) -> None:
        """Concurrent download worker that processes download requests."""
        logger.info(f"Download worker {worker_id} started")
        
        while not self._shutdown_event.is_set():
            try:
                # Get next download from download manager
                result = await self.download_manager.process_next_download()
                
                if result is None:
                    # No downloads available, check if we should exit
                    active_requests_dict = getattr(self.download_manager, 'active_requests', {})
                    has_active_requests = bool(active_requests_dict)
                    if not has_active_requests:
                        # Check if there are still parts that haven't been submitted
                        unsubmitted_parts = len([part_id for part_id in self._chunk_ranges.keys() 
                                               if self._submitted_ranges.get(part_id, 0) == 0])
                        
                        # Check if there are failed submissions that need retry
                        has_failed_submissions = bool(self._failed_submissions)
                        
                        if unsubmitted_parts > 0 or has_failed_submissions:
                            # Still have parts that could be started or failed ranges to retry
                            if has_failed_submissions:
                                logger.debug(f"Download worker {worker_id} - waiting for {len(self._failed_submissions)} failed range retries")
                            await asyncio.sleep(0.1)
                            continue
                        else:
                            # No more parts to process, safe to exit
                            logger.info(f"Download worker {worker_id} - no more requests available (active_requests: {len(active_requests_dict)} items, unsubmitted_parts: {unsubmitted_parts})")
                            break
                    await asyncio.sleep(0.1)
                    continue
                
                # Send completed download to main processor
                await completion_queue.put(result)
                
                # Handle next range submission and part initialization
                await self._handle_download_completion(result)
                
            except Exception as e:
                logger.error(f"Download worker {worker_id} error: %s", e)
                await asyncio.sleep(0.5)
                
        logger.info(f"Download worker {worker_id} completed")
    
    async def _handle_download_completion(self, result) -> None:
        """Handle submission of next ranges and part initialization after download completion."""
        if result.status == DownloadStatus.SUCCESS and result.data:
            chunk_seq = result.request.chunk_metadata.sequence_number
            
            # Submit next range for this chunk if available
            if chunk_seq in self._chunk_ranges:
                submitted_count = self._submitted_ranges.get(chunk_seq, 0)
                total_ranges = len(self._chunk_ranges[chunk_seq])
                
                if submitted_count < total_ranges:
                    # Submit next range for this chunk
                    next_range = self._chunk_ranges[chunk_seq][submitted_count]
                    download_url = self._chunk_urls[chunk_seq]
                    chunk_meta = self._chunk_metadata[chunk_seq]
                    
                    try:
                        await self.download_manager.submit_download_request(
                            chunk_metadata=chunk_meta,
                            download_url=download_url,
                            http_range=next_range
                        )
                        self._submitted_ranges[chunk_seq] += 1
                        logger.debug("Submitted next range %d/%d for chunk %d", 
                                   submitted_count + 1, total_ranges, chunk_seq)
                    except Exception as e:
                        # Track failed submission for retry instead of marking as submitted
                        if chunk_seq not in self._failed_submissions:
                            self._failed_submissions[chunk_seq] = set()
                        self._failed_submissions[chunk_seq].add(submitted_count)
                        logger.warning("Failed to submit range %d/%d for chunk %d: %s (will retry)", 
                                     submitted_count + 1, total_ranges, chunk_seq, e)
            
            # Start new parts when memory allows
            await self._try_start_new_part()
            
            # Retry failed range submissions
            await self._retry_failed_submissions()
    
    async def _retry_failed_submissions(self) -> None:
        """Retry failed range submissions when conditions improve."""
        if not self._failed_submissions:
            return
            
        chunks_to_retry = list(self._failed_submissions.keys())
        for chunk_seq in chunks_to_retry:
            failed_ranges = list(self._failed_submissions[chunk_seq])
            
            for range_idx in failed_ranges:
                try:
                    # Get the range and metadata for retry
                    next_range = self._chunk_ranges[chunk_seq][range_idx]
                    download_url = self._chunk_urls[chunk_seq]
                    chunk_meta = self._chunk_metadata[chunk_seq]
                    
                    # Attempt to resubmit
                    await self.download_manager.submit_download_request(
                        chunk_metadata=chunk_meta,
                        download_url=download_url,
                        http_range=next_range
                    )
                    
                    # Success - remove from failed list and update submitted count
                    self._failed_submissions[chunk_seq].remove(range_idx)
                    self._submitted_ranges[chunk_seq] += 1
                    
                    total_ranges = len(self._chunk_ranges[chunk_seq])
                    logger.info("✅ Successfully retried range %d/%d for chunk %d", 
                              range_idx + 1, total_ranges, chunk_seq)
                              
                except Exception as e:
                    # Still failing, keep in failed list
                    logger.debug("Retry failed for range %d of chunk %d: %s", 
                               range_idx + 1, chunk_seq, e)
                    continue
            
            # Clean up empty failed submission sets
            if not self._failed_submissions[chunk_seq]:
                del self._failed_submissions[chunk_seq]
    
    def _all_ranges_submitted_for_part(self, part_id: int) -> bool:
        """Check if all ranges for a part have been successfully submitted."""
        if part_id not in self._chunk_ranges:
            return False
            
        part_ranges = self._chunk_ranges[part_id]
        total_expected_submissions = len(part_ranges)  # Each part_ranges is a list of HttpRange objects
        
        # Count successful submissions (excluding failed ones)
        total_submitted = 0
        for chunk_seq in range(len(part_ranges)):
            if chunk_seq in self._submitted_ranges:
                total_submitted += self._submitted_ranges[chunk_seq]
                
        # Check if there are pending failed submissions for this part
        pending_failures = 0
        for chunk_seq in range(len(part_ranges)):
            if chunk_seq in self._failed_submissions:
                pending_failures += len(self._failed_submissions[chunk_seq])
        
        all_submitted = (total_submitted + pending_failures) >= total_expected_submissions
        if not all_submitted:
            logger.debug(f"Part {part_id}: {total_submitted}/{total_expected_submissions} ranges submitted, {pending_failures} pending retries")
            
        return all_submitted
    
    async def _try_start_new_part(self) -> None:
        """Try to start a new part if conditions allow."""
        # Count parts that have started downloading but haven't completed all downloads
        active_parts = len([part_id for part_id in self._submitted_ranges.keys() 
                          if (self._submitted_ranges[part_id] > 0 and 
                              self._completed_downloads.get(part_id, 0) < len(self._chunk_ranges.get(part_id, [])))])
        max_concurrent_parts = 1  # Process parts sequentially for tar stream compatibility
        
        if active_parts < max_concurrent_parts:
            # Check memory usage if available
            if hasattr(self, 'memory_monitor') and self.memory_monitor:
                current_usage_pct = (self.memory_monitor._current_usage.value / self.memory_monitor.max_memory_bytes) * 100
                if current_usage_pct >= 85.0:
                    logger.debug("Memory usage too high (%.1f%%), delaying new part start", current_usage_pct)
                    return  # Memory usage too high
            
            # Find next part to start
            for next_chunk_seq in sorted(self._chunk_ranges.keys()):
                submitted_count = self._submitted_ranges.get(next_chunk_seq, 0)
                if submitted_count == 0:  # Part not started yet
                    # Submit enough ranges to keep all workers busy
                    all_ranges = self._chunk_ranges[next_chunk_seq]
                    max_initial_ranges = min(self.config.max_concurrent_downloads, len(all_ranges))
                    ranges_to_submit = all_ranges[:max_initial_ranges]
                    download_url = self._chunk_urls[next_chunk_seq]
                    chunk_meta = self._chunk_metadata[next_chunk_seq]
                    
                    ranges_submitted = 0
                    for http_range in ranges_to_submit:
                        try:
                            await self.download_manager.submit_download_request(
                                chunk_metadata=chunk_meta,
                                download_url=download_url,
                                http_range=http_range
                            )
                            ranges_submitted += 1
                            logger.debug("✅ Successfully submitted range %d/%d for part %d", 
                                       ranges_submitted, len(all_ranges), next_chunk_seq)
                        except Exception as e:
                            logger.error("❌ Failed to submit range %d for new part %d: %s", ranges_submitted, next_chunk_seq, e)
                            break
                    
                    if ranges_submitted > 0:
                        self._submitted_ranges[next_chunk_seq] = ranges_submitted
                        logger.info("🚀 Started downloading part %d (submitted %d/%d ranges)", 
                                  next_chunk_seq, ranges_submitted, len(all_ranges))
                        break
                    else:
                        logger.warning("Failed to submit any ranges for new part %d", next_chunk_seq)
                        break
    
    def _find_chunk_sequence_in_part(self, part_id: int, http_range) -> Optional[int]:
        """Find which chunk sequence (0-7) within a part this HTTP range belongs to."""
        if part_id not in self._chunk_ranges:
            return None
            
        part_ranges = self._chunk_ranges[part_id]
        
        # Find the matching range by comparing start_byte
        for chunk_seq, range_obj in enumerate(part_ranges):
            if hasattr(range_obj, 'start_byte') and range_obj.start_byte == http_range.start_byte:
                return chunk_seq
        
        # If no exact match, log for debugging
        logger.warning(f"No matching range found for part {part_id}, HTTP range {http_range.start_byte}-{http_range.end_byte}")
        logger.debug(f"Available ranges for part {part_id}: {[(r.start_byte, r.end_byte) for r in part_ranges if hasattr(r, 'start_byte')]}")
        return None

    async def _stream_ready_chunks(self, part_id: int, completed_chunks: dict, next_expected_chunk: dict) -> None:
        """Stream all ready chunks for a part in sequential order."""
        while True:
            expected_seq = next_expected_chunk[part_id]
            
            # Check if the next expected chunk is ready
            if expected_seq not in completed_chunks[part_id]:
                break  # Next chunk not ready yet
                
            # Get the completed chunk
            result = completed_chunks[part_id][expected_seq]
            
            # Stream chunk to SHA verifier
            success = await self._stream_chunk_to_verifier(part_id, expected_seq, result)
            
            if success:
                # Remove from completed chunks and advance expected sequence
                del completed_chunks[part_id][expected_seq]
                next_expected_chunk[part_id] += 1
                logger.info(f"📤 Streamed chunk {expected_seq} of part {part_id} in order")
            else:
                logger.error(f"❌ Failed to stream chunk {expected_seq} of part {part_id}")
                break
    
    async def _stream_chunk_to_verifier(self, part_id: int, chunk_seq: int, result) -> bool:
        """Stream a single chunk to the SHA verifier."""
        try:
            # Get expected hash for this part
            part_metadata = self._chunk_metadata.get(part_id)
            if not part_metadata or not part_metadata.expected_sha256:
                logger.error(f"No expected hash found for part {part_id}")
                return False
            
            expected_hash = part_metadata.expected_sha256
            
            if self.sha_verifier:
                # Get the actual number of chunks for this part
                actual_chunks = len(self._chunk_ranges.get(part_id, []))
                
                # Debug logging for final chunk issues  
                logger.info(f"🔍 CHUNK_DEBUG: Streaming part {part_id}, chunk {chunk_seq}/{actual_chunks-1} (total_chunks={actual_chunks}) to SHA verifier")
                if chunk_seq == 7:  # Final chunk - add extra debugging
                    logger.info(f"🔍 FINAL_CHUNK_DEBUG: part {part_id}, chunk {chunk_seq}, total_chunks={actual_chunks}, ranges_count={len(self._chunk_ranges.get(part_id, []))}")
                
                success = await self.sha_verifier.stream_chunk_to_part(
                    part_id=part_id,
                    chunk_seq=chunk_seq, 
                    chunk_data=result.data,
                    expected_hash=expected_hash,
                    total_chunks=actual_chunks
                )
                
                if success:
                    # Track bytes downloaded and release chunk data immediately after streaming
                    chunk_size = len(result.data)
                    self._total_bytes_downloaded += chunk_size
                    result.data = None
                    logger.debug(f"🗑️ Released {chunk_size/1024**2:.1f}MB chunk data from main process")
                    
                    # Progress callback
                    if self._progress_callback:
                        self._progress_callback(self.get_stats())
                    
                    return True
                else:
                    logger.error(f"❌ SHA verifier rejected chunk {chunk_seq} of part {part_id} (total_chunks={actual_chunks})")
                    return False
            else:
                logger.error("SHA verifier not available for streaming")
                return False
                
        except Exception as e:
            logger.error(f"Error streaming chunk {chunk_seq} of part {part_id}: %s", e)
            return False
    
    async def _try_assemble_chunk(self, chunk_seq: int) -> bool:
        """Try to assemble a complete chunk from downloaded ranges."""
        try:
            if chunk_seq in self._completed_chunks:
                return False  # Already assembled
                
            chunk_data_dict = self._chunk_data.get(chunk_seq, {})
            
            # All chunks now use range-based assembly
            # No more 'complete' chunks
            
            # For range chunks, check if we have all expected ranges
            expected_ranges = self._chunk_ranges.get(chunk_seq, [])
            if not expected_ranges:
                logger.debug("ASSEMBLY_DEBUG: Chunk %d has no expected ranges", chunk_seq)
                return False  # No range info available
            
            # Debug the expected vs available ranges
            expected_keys = [f"{r.start_byte}-{r.end_byte}" for r in expected_ranges]
            available_keys = list(chunk_data_dict.keys())
            
            # Check if we have all range data
            assembled_data = bytearray()
            missing_ranges = []
            
            for http_range in sorted(expected_ranges, key=lambda r: r.start_byte):
                range_key = f"{http_range.start_byte}-{http_range.end_byte}"
                if range_key not in chunk_data_dict:
                    missing_ranges.append(range_key)
                else:
                    assembled_data.extend(chunk_data_dict[range_key])
            
            if missing_ranges:
                # Chunk still missing ranges
                logger.debug("ASSEMBLY_DEBUG: Chunk %d missing ranges: %s (have: %s, expect: %s)", 
                           chunk_seq, missing_ranges, available_keys, expected_keys)
                return False  # Not complete yet
            
            # All ranges present, assemble complete part and SHA-verify
            logger.info("ASSEMBLY_DEBUG: Successfully assembling chunk %d with %d ranges (%d bytes)", 
                       chunk_seq, len(expected_ranges), len(assembled_data))
            await self._add_assembled_part(chunk_seq, bytes(assembled_data))
            return True
            
        except Exception as e:
            logger.error("Error assembling chunk %d: %s", chunk_seq, e)
            return False
    
    async def _add_assembled_part(self, part_seq: int, data: bytes) -> None:
        """SHA-verify assembled part and add to assembly queue for tar processing."""
        try:
            # Get expected SHA from part metadata
            if part_seq not in self._chunk_metadata:
                logger.error("No metadata found for part %d", part_seq)
                return
                
            part_metadata = self._chunk_metadata[part_seq]
            expected_sha = part_metadata.expected_sha256
            
            if not expected_sha:
                logger.error("No expected SHA256 for part %d", part_seq)
                return
            
            # Use SHA256 verification workers to verify complete part
            logger.debug("🔐 Submitting part %d for SHA256 verification (%d bytes)", part_seq, len(data))
            verification_result = await self.sha_verifier.verify_chunk_async(data, expected_sha, f"part_{part_seq}")
            
            # Check verification result
            if not verification_result.is_success():
                logger.error("SHA256 mismatch for part %d: expected=%s, actual=%s", 
                           part_seq, expected_sha, verification_result.actual_hash)
                return
                
            logger.info("✅ SHA256 verified for part %d (%d bytes) by worker", part_seq, len(data))
            
            from chunk_assembly_queue import ChunkData
            
            # Create verified chunk data for sequential tar processing
            chunk_data = ChunkData(
                chunk_id=part_seq,
                data=data,
                sha256_hash=verification_result.actual_hash,  # Verified SHA
                size_bytes=len(data),
                is_verified=True  # Now truly verified
            )
            
            if self.assembly_queue:
                result = await self.assembly_queue.add_chunk(chunk_data)
                # Free the ChunkData object after queue takes ownership
                del chunk_data
                if result:
                    self._completed_chunks.add(part_seq)
                    self._actual_total_bytes += len(data)  # Track actual total bytes
                    logger.info("🔒 Verified part %d (%d bytes) added to assembly queue for sequential processing", part_seq, len(data))
                    
                    # Release chunk data from chunked_streamer memory since assembly queue now owns it
                    if part_seq in self._chunk_data:
                        # Clear dictionary contents first, then delete
                        self._chunk_data[part_seq].clear()
                        del self._chunk_data[part_seq]
                        logger.info("MEMORY_DEBUG: Released part %d data from chunked_streamer memory", part_seq)
                    
                    # Also clean up related tracking for completed chunks
                    if part_seq in self._chunk_urls:
                        del self._chunk_urls[part_seq]
                    if part_seq in self._chunk_metadata:
                        del self._chunk_metadata[part_seq]
                    if part_seq in self._chunk_ranges:
                        del self._chunk_ranges[part_seq]
                else:
                    logger.error("Failed to add verified part %d to assembly queue", part_seq)
            else:
                logger.error("Assembly queue not available for part %d", part_seq)
                
        except Exception as e:
            logger.error("Error adding assembled part %d: %s", part_seq, e)
    
        
    async def _monitor_tar_completion(self) -> None:
        """Monitor for tar worker completion signals asynchronously."""
        try:
            import asyncio
            loop = asyncio.get_event_loop()
            
            logger.info("🔍 Starting tar completion monitoring task")
            
            while True:
                try:
                    # Check for completion signal (non-blocking with short timeout)
                    completion_msg = await loop.run_in_executor(
                        None, 
                        lambda: self.tar_response_queue.get(timeout=1)
                    )
                    
                    # Handle tar worker completion signals with specific memory amounts
                    if completion_msg.startswith("release_memory:"):
                        # Parse the amount of memory to release
                        try:
                            bytes_to_release = int(completion_msg.split(":")[1])
                            logger.info(f"✅ Received completion signal for {bytes_to_release/1024**2:.1f}MB part processing")
                            
                            if self.memory_monitor is not None:
                                # Release the 1GB part that was transferred through the pipeline
                                # Memory was allocated during download, transferred through SHA verifier to tar worker
                                # Now tar worker has completed processing, so memory can be released
                                self.memory_monitor.release_allocation(bytes_to_release, "part_processing")
                                logger.info(f"🗑️  Released {bytes_to_release/1024**2:.1f}MB after tar worker completed processing 1GB part")
                                
                                # Log current memory status after release
                                current_usage_pct = (self.memory_monitor._current_usage.value / self.memory_monitor.max_memory_bytes) * 100
                                logger.info(f"📊 Memory after release: {self.memory_monitor._current_usage.value/1024**2:.1f}MB ({current_usage_pct:.1f}%)")
                                
                        except (ValueError, IndexError) as e:
                            logger.error(f"Failed to parse memory release amount from '{completion_msg}': {e}")
                    
                    elif completion_msg == "tar_extraction_complete":
                        logger.info("✅ Tar extraction completely finished")
                        break
                        
                except Exception:
                    # Timeout is normal - continue monitoring
                    await asyncio.sleep(0.1)
                    
        except Exception as e:
            logger.error(f"Error monitoring tar completion: {e}")
        
        logger.info("🏁 Tar completion monitoring task finished")
    
    async def process_chunks_to_tar(self, dest_path: Path) -> bool:
        """Process downloaded chunks through tar extraction."""
        try:
            logger.critical("TAR_DEBUG: process_chunks_to_tar STARTED for %s", dest_path)
            logger.info("Starting tar processing to %s", dest_path)
            logger.debug("process_chunks_to_tar starting for %s", dest_path)
            
            self._status = StreamerStatus.PROCESSING
            
            # Ensure destination directory exists
            dest_path.mkdir(parents=True, exist_ok=True)
            
            # Start tar worker process
            if not await self._start_tar_worker_process(dest_path):
                logger.error("Failed to start tar worker process")
                return False
                
            # Connect SHA verifier to tar worker queue for direct forwarding
            if self.sha_verifier and self.tar_queue:
                self.sha_verifier.set_tar_worker_queue(self.tar_queue)
                logger.info("🔗 Connected SHA verifier to tar worker queue")
            
            # SHA verifier now handles forwarding verified parts directly to tar worker
            # No need for assembly queue tar processor callback
            
            # SHA verifier now handles all processing - just wait for tar worker to complete
            logger.info("SHA verifier is handling part verification and tar worker forwarding")
            logger.info("Waiting for tar worker to complete all parts...")
            
            # Add timeout handling
            start_time = time.time()
            max_wait_time = self.config.total_timeout  # Use configured total timeout
            
            while True:
                if self._shutdown_event.is_set():
                    logger.info("Shutdown requested during processing")
                    break
                
                current_time = time.time()
                
                # Check tar worker process health
                if self.tar_process and not self.tar_process.is_alive():
                    logger.critical("Tar worker process died unexpectedly (PID: %d)", self.tar_process.pid)
                    return False
                
                # Check if tar worker signaled an error via stop event
                if self.tar_stop_event and self.tar_stop_event.is_set():
                    logger.critical("Tar worker process signaled an error")
                    return False
                
                # Check total timeout
                if current_time - start_time > max_wait_time:
                    logger.error("Tar processing timed out after %ds", max_wait_time)
                    return False
                
                # Check if SHA verifier completed all parts
                if self.sha_verifier:
                    completed_parts = len(self.sha_verifier._completed_parts)
                    total_parts = len(self._bootstrap_info.bootstrap_parts) if self._bootstrap_info else 0
                    
                    if completed_parts >= total_parts and total_parts > 0:
                        logger.info(f"SHA verifier completed all {completed_parts} parts - sending end signal to tar worker")
                        # Send end signal now that all parts are forwarded to tar worker
                        if self.tar_queue is not None:
                            self.tar_queue.put(b"")  # Empty chunk signals end of data
                            logger.info("Sent end signal to tar worker - waiting for extraction to complete")
                        
                        # Now wait for tar extraction complete signal
                        while self.tar_process and self.tar_process.is_alive():
                            if self.tar_response_queue:
                                try:
                                    msg = self.tar_response_queue.get_nowait()
                                    if msg == "tar_extraction_complete":
                                        logger.info("Tar worker signaled extraction complete")
                                        break
                                    elif msg.startswith("release_memory:"):
                                        # Put it back for the monitor task
                                        self.tar_response_queue.put(msg)
                                except:
                                    pass  # Queue is empty
                            await asyncio.sleep(0.5)
                        break
                    else:
                        logger.debug(f"SHA verifier progress: {completed_parts}/{total_parts} parts completed")
                
                # Wait before next check
                await asyncio.sleep(1.0)  # Check every second
            
            logger.info("Tar processing completed successfully")
            return True
            
        except Exception as e:
            logger.error("Error processing chunks to tar: %s", e)
            return False
        finally:
            # Clean up tar worker process
            await self._stop_tar_worker_process()

    async def _start_tar_worker_process(self, dest_path: Path) -> bool:
        """Start tar worker process for extracting chunks."""
        try:
            logger.info("About to start tar worker process for %s", dest_path)
            
            # Create multiprocessing components
            self.tar_queue = multiprocessing.Queue()
            self.tar_response_queue = multiprocessing.Queue()  # For completion signals
            self.tar_stop_event = multiprocessing.Event()
            
            logger.debug("Created tar queue and stop event")
            
            # Create a wrapper function that initializes the worker then handles tar stream
            def tar_worker_main():
                try:
                    # Tar worker process starting
                    stream_worker.initializer_worker(self.tar_stop_event, self.tar_queue, self.tar_response_queue)
                    stream_worker.handle_tar_stream(dest_path)
                    logger.info("Tar worker process completed successfully")
                except Exception as e:
                    logger.critical("tar_worker_main() failed - PID: %d, Error: %s", os.getpid(), e)
                    import traceback
                    logger.critical("tar_worker_main() traceback:\n%s", traceback.format_exc())
                    # Set stop event to signal failure to main process
                    if self.tar_stop_event:
                        self.tar_stop_event.set()
            
            # Start tar worker process
            logger.debug("About to start tar process with daemon=True")
            self.tar_process = multiprocessing.Process(
                target=tar_worker_main,
                daemon=True
            )
            
            self.tar_process.start()
            logger.debug("tar_process.start() called, PID: %d", self.tar_process.pid)
            logger.info("Started tar worker process (PID: %s)", self.tar_process.pid)
            
            # Check if process is actually alive
            if self.tar_process.is_alive():
                logger.info(f"Confirmed tar worker process alive (PID: {self.tar_process.pid})")
            else:
                logger.error("Tar worker process is not alive after start()!")
                return False
            
            return True
            
        except Exception as e:
            logger.exception("Exception in _start_tar_worker_process: %s", e)
            logger.error("Failed to start tar worker process: %s", e)
            return False
    
    async def _stop_tar_worker_process(self) -> None:
        """Stop tar worker process and clean up resources."""
        try:
            if self.tar_stop_event:
                self.tar_stop_event.set()
            
            # Don't send empty bytes - tar worker will complete naturally
            # when it finishes processing all data
                
            if self.tar_process and self.tar_process.is_alive():
                # Give process time to finish gracefully (longer timeout for large files)
                self.tar_process.join(timeout=30.0)
                
                if self.tar_process.is_alive():
                    logger.warning("Tar worker process did not stop gracefully after 30s, terminating")
                    self.tar_process.terminate()
                    self.tar_process.join(timeout=5.0)
                    
                    if self.tar_process.is_alive():
                        logger.error("Tar worker process did not terminate, killing")
                        self.tar_process.kill()
                        
                logger.info("Tar worker process stopped")
                
        except Exception as e:
            logger.error("Error stopping tar worker process: %s", e)
        finally:
            # Clean up references
            self.tar_process = None
            self.tar_queue = None
            self.tar_stop_event = None
        
    def get_stats(self) -> StreamerStats:
        """Get current download and processing statistics."""
        try:
            # Default stats for idle state
            total_chunks = 0
            total_bytes = 0
            if self._bootstrap_info:
                total_chunks = len(self._bootstrap_info.bootstrap_parts)
                # Use actual total bytes from assembled chunks if available, otherwise bootstrap metadata
                if self._actual_total_bytes > 0:
                    total_bytes = self._actual_total_bytes
                else:
                    # Fallback to bootstrap metadata
                    total_bytes = sum(part.bytes for part in self._bootstrap_info.bootstrap_parts)
            
            # Initialize default values
            downloaded_chunks = 0
            verified_chunks = 0
            processed_chunks = 0
            failed_chunks = 0
            bytes_downloaded = 0
            bytes_processed = 0
            memory_usage_mb = 0.0
            memory_usage_percent = 0.0
            
            # Get stats from components if available
            if self.download_manager:
                download_stats = self.download_manager.get_download_statistics()
                downloaded_chunks = download_stats.get('completed_downloads', 0)
                failed_chunks += download_stats.get('failed_downloads', 0)
                # Use direct tracking for more responsive progress
                bytes_downloaded = self._total_bytes_downloaded
                
            if self.assembly_queue:
                queue_stats = self.assembly_queue.get_stats()
                processed_chunks = queue_stats.completed_chunks
                failed_chunks += queue_stats.failed_chunks
                bytes_processed = queue_stats.memory_usage_bytes  # Approximation
                
            if self.memory_monitor:
                memory_usage_percent = self.memory_monitor.get_usage_percent()
                memory_usage_mb = (self.memory_monitor.get_current_usage() / 1024 / 1024)
            
            # Calculate performance metrics
            elapsed_seconds = 0.0
            download_speed_mbps = 0.0
            processing_speed_mbps = 0.0
            estimated_remaining_seconds = 0.0
            
            if self._start_time:
                elapsed_seconds = time.time() - self._start_time
                if elapsed_seconds > 0:
                    # Convert bytes to Mbps (megabits per second)
                    download_speed_mbps = (bytes_downloaded * 8) / (elapsed_seconds * 1000000)
                    processing_speed_mbps = (bytes_processed * 8) / (elapsed_seconds * 1000000)
                    
                    # Ensure reasonable values
                    download_speed_mbps = max(0.0, download_speed_mbps)
                    processing_speed_mbps = max(0.0, processing_speed_mbps)
                    
                    # Estimate remaining time
                    if downloaded_chunks > 0 and total_chunks > downloaded_chunks:
                        chunks_per_second = downloaded_chunks / elapsed_seconds
                        remaining_chunks = total_chunks - downloaded_chunks
                        estimated_remaining_seconds = remaining_chunks / chunks_per_second
            
            # Verified chunks approximation (would be from SHA verifier in real implementation)
            verified_chunks = min(downloaded_chunks, processed_chunks)
            
            # Track max concurrent downloads used
            max_concurrent_used = self.config.max_concurrent_downloads
            if self.download_manager:
                # Use the configured value as default, would track actual in production
                max_concurrent_used = self.config.max_concurrent_downloads
            
            # Track retry count (would get from retry manager in production)
            retry_count = 0
            if self.retry_manager:
                # In a real implementation, get from retry manager
                retry_count = 0
            
            return StreamerStats(
                status=self._status,
                total_chunks=total_chunks,
                downloaded_chunks=downloaded_chunks,
                verified_chunks=verified_chunks,
                processed_chunks=processed_chunks,
                completed_chunks=processed_chunks,
                failed_chunks=failed_chunks,
                bytes_downloaded=bytes_downloaded,
                bytes_processed=bytes_processed,
                total_bytes=total_bytes,
                download_speed_mbps=download_speed_mbps,
                processing_speed_mbps=processing_speed_mbps,
                elapsed_seconds=elapsed_seconds,
                estimated_remaining_seconds=estimated_remaining_seconds,
                memory_usage_mb=memory_usage_mb,
                memory_usage_percent=memory_usage_percent,
                max_concurrent_downloads_used=max_concurrent_used,
                retry_count=retry_count
            )
            
        except Exception as e:
            logger.error("Error getting stats: %s", e)
            return StreamerStats(
                status=StreamerStatus.FAILED,
                total_chunks=0, downloaded_chunks=0, verified_chunks=0,
                processed_chunks=0, completed_chunks=0, failed_chunks=0, bytes_downloaded=0,
                bytes_processed=0, total_bytes=0, download_speed_mbps=0.0,
                processing_speed_mbps=0.0, elapsed_seconds=0.0,
                estimated_remaining_seconds=0.0, memory_usage_mb=0.0,
                memory_usage_percent=0.0, max_concurrent_downloads_used=0,
                retry_count=0
            )
        
    async def cancel(self) -> None:
        """Cancel ongoing download and cleanup resources."""
        try:
            logger.info("Cancelling chunked streamer")
            
            self._status = StreamerStatus.CANCELLED
            self._shutdown_event.set()
            
            # Cancel download task if running
            if self._download_task and not self._download_task.done():
                self._download_task.cancel()
                
            # Cancel processing task if running
            if self._processing_task and not self._processing_task.done():
                self._processing_task.cancel()
            
            # Stop components
            if self.download_manager:
                self.download_manager.stop()
                
            if self.backpressure_coordinator:
                self.backpressure_coordinator.stop()
            
            logger.info("Chunked streamer cancelled")
            
        except Exception as e:
            logger.error("Error during cancellation: %s", e)
        
    async def shutdown(self) -> None:
        """Graceful shutdown of all components."""
        try:
            logger.info("Starting ChunkedStreamer shutdown")
            
            # Set shutdown flag
            self._shutdown_event.set()
            
            # Stop tar worker process first
            await self._stop_tar_worker_process()
            
            # Stop download and processing
            await self.cancel()
            
            # Shutdown all components
            components = [
                self.assembly_queue,
                self.backpressure_coordinator, 
                self.download_manager,
                # Priority system removed
                self.retry_manager,
                self.sha_verifier,
                self.range_manager,
                self.metadata_parser,
                self.memory_monitor
            ]
            
            for component in components:
                if component:
                    try:
                        # Special handling for SHA verifier
                        if component == self.sha_verifier:
                            await self.sha_verifier.stop_verification_workers()
                        elif hasattr(component, 'shutdown'):
                            await component.shutdown()
                        elif hasattr(component, 'cleanup'):
                            component.cleanup()
                    except Exception as e:
                        logger.warning("Error shutting down component %s: %s", 
                                     component.__class__.__name__, e)
            
            logger.info("ChunkedStreamer shutdown completed")
            
        except Exception as e:
            logger.error("Error during shutdown: %s", e)
