# Chunked File Download Implementation Plan

## Executive Summary

This plan details the implementation of a new chunked file download service with SHA256 verification, extending the existing streaming tar.gz implementation. The system must handle multi-chunk downloads while maintaining strict memory limits, prioritizing first chunk availability, and following TDD principles.

## Key Constraints and Requirements

- **Memory Limit**: 4GB hard constraint (system destruction if exceeded)
- **TDD Approach**: Write failing tests before implementation
- **First Chunk Priority**: Split into smaller pieces for fast tar processing start
- **SHA256 Verification**: Must verify before queuing for tar processing
- **Process Isolation**: SHA verification and tar processing in separate processes
- **No File Modification**: Create new code in `streamer_dev` directory only
- **Interface Compatibility**: Maintain existing HttpStreamer interface

## Phase 1: Project Setup

### Directory Structure Creation
Create the following structure in `streamer_dev/`:

```
streamer_dev/
├── __init__.py
├── chunked_streamer.py         # Main ChunkedHttpStreamer class
├── chunk_download_manager.py   # Multi-chunk download orchestration
├── sha_verifier.py             # SHA256 verification worker
├── chunk_assembly_queue.py     # Ordered chunk assembly
├── memory_monitor.py           # 4GB limit enforcement
├── chunk_priority_system.py    # First chunk prioritization
├── range_header_manager.py     # HTTP range request handling
├── metadata_parser.py          # BootstrapInfo processing
├── retry_manager.py            # Chunk failure handling
├── backpressure_coordinator.py # Memory-based flow control
├── tests/
│   ├── __init__.py
│   ├── test_chunked_streamer.py
│   ├── test_chunk_download_manager.py
│   ├── test_sha_verifier.py
│   ├── test_chunk_assembly_queue.py
│   ├── test_memory_monitor.py
│   ├── test_chunk_priority_system.py
│   ├── test_range_header_manager.py
│   ├── test_metadata_parser.py
│   ├── test_retry_manager.py
│   ├── test_backpressure_coordinator.py
│   ├── test_integration.py
│   ├── test_memory_compliance.py
│   └── test_performance.py
└── copied_files/
    ├── streamer.py             # Copy of original
    ├── stream_worker.py        # Copy of original
    ├── models.py               # Copy of original
    └── helpers.py              # Copy of original
```

### Files to Copy
Copy these files from `flux_config_frontend/` to `streamer_dev/copied_files/`:
- `streamer.py` - Current HTTP streaming implementation
- `stream_worker.py` - Tar processing worker
- `models.py` - BootstrapInfo and FileInfo data models
- `helpers.py` - HTTP utilities and memory management

### Test Infrastructure Setup
- Configure pytest for asyncio testing
- Set up mocking infrastructure for external dependencies
- Create test data generators for BootstrapInfo metadata
- Establish memory usage testing utilities

## Phase 2: Test Development (TDD)

Following TDD principles, implement comprehensive test suites before each component:

### Unit Test Files

#### test_memory_monitor.py
**Purpose**: Validate 4GB memory limit enforcement
- Test allocation tracking accuracy
- Test threshold trigger points (80%, 90%, 95%)
- Test atomic operations under concurrency
- Test cleanup and memory release
- Test emergency shutdown scenarios

#### test_metadata_parser.py
**Purpose**: Validate BootstrapInfo processing
- Test BootstrapInfo parsing with various API formats
- Test FileInfo extraction and validation
- Test SHA256 hash format validation (64-char hex)
- Test sub-chunk size calculations
- Test error handling for malformed metadata

#### test_range_header_manager.py
**Purpose**: Validate HTTP range request handling
- Test range calculation for various chunk sizes
- Test first chunk prioritization (smaller ranges)
- Test range optimization based on memory constraints
- Test edge cases (small files, large files)
- Test boundary conditions and alignment

#### test_sha_verifier.py
**Purpose**: Validate SHA256 verification process
- Test hash verification with known test vectors
- Test verification failure handling
- Test memory usage during verification
- Test process pool scaling and management
- Test timeout handling and recovery

#### test_retry_manager.py
**Purpose**: Validate failure and retry handling
- Test exponential backoff calculations
- Test retry count tracking per chunk
- Test permanent failure detection
- Test retry coordination with other components
- Test cascading failure prevention

#### test_chunk_priority_system.py
**Purpose**: Validate first chunk prioritization
- Test first chunk identification
- Test priority level assignment
- Test sub-chunk splitting for first chunk
- Test completion tracking
- Test coordination with download manager

#### test_chunk_download_manager.py
**Purpose**: Validate concurrent download orchestration
- Test multiple concurrent downloads
- Test HTTP session management
- Test backpressure response
- Test download failure handling
- Test connection pooling and reuse

#### test_backpressure_coordinator.py
**Purpose**: Validate memory-based flow control
- Test memory pressure detection
- Test adaptive concurrency adjustment
- Test backpressure signal propagation
- Test recovery from memory pressure
- Test coordination across components

#### test_chunk_assembly_queue.py
**Purpose**: Validate chunk ordering and assembly
- Test sequential chunk ordering (0, 1, 2, ...)
- Test out-of-order chunk buffering
- Test missing chunk detection
- Test backpressure to SHA verification
- Test integration with tar processor

#### test_chunked_streamer.py
**Purpose**: Validate main orchestrator
- Test full workflow integration
- Test interface compatibility with existing HttpStreamer
- Test graceful shutdown and cleanup
- Test error propagation and handling
- Test configuration and parameter handling

### Integration Test Files

#### test_integration.py
**Purpose**: End-to-end workflow validation
- Test complete download and extraction workflow
- Test multi-component coordination
- Test error propagation and recovery
- Test shutdown and cleanup procedures
- Test realistic Bootstrap metadata scenarios

#### test_memory_compliance.py
**Purpose**: 4GB memory limit validation
- Test memory usage under various download scenarios
- Test emergency cleanup when approaching limits
- Test memory accounting accuracy
- Test memory pressure response
- Test long-running stability

#### test_performance.py
**Purpose**: Performance and throughput validation
- Test throughput comparison with current implementation
- Test first chunk availability timing
- Test concurrent download scaling
- Test verification performance impact
- Test memory efficiency metrics

### Mock Strategies
- **HTTP Server Mocking**: Use aioresponses for HTTP request mocking
- **File System Mocking**: Use temporary directories for tar extraction
- **Process Mocking**: Mock multiprocessing components where appropriate
- **Memory Mocking**: Controllable memory usage simulation
- **Time Mocking**: Control backoff timing and timeouts

## Phase 3: Core Components Implementation

### Component 1: MemoryMonitor (`memory_monitor.py`)
**Implementation Priority**: FIRST - Required by all other components

**Class Definition**:
```python
class MemoryMonitor:
    def __init__(self, max_memory_bytes: int = 4 * 1024**3):
        self.max_memory_bytes = max_memory_bytes
        self._current_usage = multiprocessing.Value('L', 0)  # Atomic counter
        self._usage_lock = multiprocessing.Lock()
    
    def track_allocation(self, size_bytes: int) -> bool:
        # Atomic allocation tracking with limit checking
    
    def release_allocation(self, size_bytes: int) -> None:
        # Atomic memory release
    
    def get_usage_percent(self) -> float:
        # Current memory usage percentage
    
    def get_pressure_level(self) -> MemoryPressureLevel:
        # Return pressure level (NORMAL, WARNING, CRITICAL, EMERGENCY)
```

**Key Responsibilities**:
- Track memory allocations atomically across all processes
- Enforce 4GB hard limit with safety margins
- Provide pressure level indicators (80%, 90%, 95% thresholds)
- Support emergency cleanup coordination

**Dependencies**: None (foundation component)

### Component 2: MetadataParser (`metadata_parser.py`)
**Implementation Priority**: SECOND - Required for download planning

**Class Definition**:
```python
class MetadataParser:
    def __init__(self, memory_monitor: MemoryMonitor):
        self.memory_monitor = memory_monitor
    
    def parse_bootstrap_info(self, api_response: dict) -> BootstrapInfo:
        # Parse API response to BootstrapInfo
    
    def get_chunk_metadata(self, bootstrap_info: BootstrapInfo) -> List[ChunkMetadata]:
        # Extract chunk information with download priorities
    
    def calculate_sub_chunks(self, chunk: ChunkMetadata, priority_level: int) -> List[SubChunkRange]:
        # Calculate optimal sub-chunk ranges based on priority and memory
```

**Key Responsibilities**:
- Parse BootstrapInfo from API response
- Validate FileInfo data (SHA256 hashes, file paths, sizes)
- Calculate optimal sub-chunk sizes based on memory constraints
- Generate download metadata for chunk manager

**Dependencies**: MemoryMonitor, models.py (BootstrapInfo, FileInfo)

### Component 3: RangeHeaderManager (`range_header_manager.py`)
**Implementation Priority**: THIRD - Required for HTTP range requests

**Class Definition**:
```python
class RangeHeaderManager:
    def __init__(self, memory_monitor: MemoryMonitor):
        self.memory_monitor = memory_monitor
    
    def calculate_ranges(self, file_size: int, chunk_size: int, priority_level: int) -> List[HttpRange]:
        # Calculate HTTP Range headers for sub-chunks
    
    def create_range_header(self, range_info: HttpRange) -> Dict[str, str]:
        # Generate HTTP headers for range request
    
    def adjust_for_priority(self, ranges: List[HttpRange], is_first_chunk: bool) -> List[HttpRange]:
        # Adjust range sizes for first chunk prioritization
```

**Key Responsibilities**:
- Calculate HTTP Range headers for chunk splitting
- Optimize range sizes based on memory constraints
- Implement first chunk prioritization (smaller ranges: 512KB-1MB)
- Handle edge cases and boundary conditions

**Dependencies**: MemoryMonitor

### Component 4: SHA256Verifier (`sha_verifier.py`)
**Implementation Priority**: FOURTH - Critical for data integrity

**Class Definition**:
```python
class SHA256Verifier:
    def __init__(self, memory_monitor: MemoryMonitor, process_count: int = None):
        self.memory_monitor = memory_monitor
        self.process_count = process_count or multiprocessing.cpu_count()
        self.process_pool = None
        self.verification_queue = multiprocessing.Queue()
        self.result_queue = multiprocessing.Queue()
    
    async def verify_chunk_async(self, chunk_data: bytes, expected_hash: str, chunk_id: str) -> VerificationResult:
        # Asynchronous chunk verification
    
    def start_verification_workers(self) -> None:
        # Start process pool for verification
    
    def stop_verification_workers(self) -> None:
        # Clean shutdown of verification processes
```

**Key Responsibilities**:
- Process pool for parallel SHA256 verification
- Stream-based hashing to minimize memory usage
- Handle verification failures and coordinate retries
- Memory accounting for verification buffers
- Integration with retry manager for failed verifications

**Dependencies**: MemoryMonitor, RetryManager (forward reference)

### Component 5: RetryManager (`retry_manager.py`)
**Implementation Priority**: FIFTH - Required for reliability

**Class Definition**:
```python
class RetryManager:
    def __init__(self, max_retries: int = 3, base_delay: float = 1.0):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.retry_counts = {}
        self.failure_reasons = {}
    
    def should_retry(self, chunk_id: str, error_type: ErrorType) -> bool:
        # Determine if chunk should be retried
    
    def get_backoff_delay(self, chunk_id: str) -> float:
        # Calculate exponential backoff delay
    
    def mark_failure(self, chunk_id: str, error: Exception) -> None:
        # Record failure for retry tracking
    
    def mark_permanent_failure(self, chunk_id: str, reason: str) -> None:
        # Mark chunk as permanently failed
```

**Key Responsibilities**:
- Implement exponential backoff for failed downloads
- Track retry counts and failure reasons per chunk
- Coordinate with SHA verifier for verification failures
- Prevent cascading failures across chunks
- Maintain failure statistics for monitoring

**Dependencies**: None (utility component)

### Component 6: ChunkPrioritySystem (`chunk_priority_system.py`)
**Implementation Priority**: SIXTH - Critical for first chunk handling

**Class Definition**:
```python
class ChunkPrioritySystem:
    def __init__(self, memory_monitor: MemoryMonitor):
        self.memory_monitor = memory_monitor
        self.first_chunk_pieces = []
        self.first_chunk_complete = False
    
    def prioritize_chunk(self, chunk_metadata: ChunkMetadata) -> ChunkPriority:
        # Assign priority level to chunk
    
    def split_first_chunk(self, first_chunk: ChunkMetadata) -> List[SubChunkMetadata]:
        # Split first chunk into small pieces (512KB-1MB)
    
    def is_first_chunk_complete(self) -> bool:
        # Check if first chunk is fully downloaded and verified
    
    def get_priority_level(self, chunk_id: str) -> int:
        # Get numerical priority level (higher = more important)
```

**Key Responsibilities**:
- Identify and prioritize first chunk for immediate processing
- Split first chunk into smallest viable pieces (512KB-1MB)
- Coordinate multiple connections for first chunk pieces
- Track first chunk completion status
- Ensure tar processing can start as soon as first chunk is available

**Dependencies**: MemoryMonitor

### Component 7: ChunkDownloadManager (`chunk_download_manager.py`)
**Implementation Priority**: SEVENTH - Core download coordination

**Class Definition**:
```python
class ChunkDownloadManager:
    def __init__(self, session: ClientSession, memory_monitor: MemoryMonitor, 
                 retry_manager: RetryManager, priority_system: ChunkPrioritySystem):
        self.session = session
        self.memory_monitor = memory_monitor
        self.retry_manager = retry_manager
        self.priority_system = priority_system
        self.active_downloads = {}
        self.download_semaphore = asyncio.Semaphore(8)  # Max concurrent downloads
    
    async def download_chunk(self, chunk_metadata: ChunkMetadata, 
                           file_server_url: str) -> ChunkDownloadResult:
        # Download single chunk with sub-chunk handling
    
    async def download_all_chunks(self, chunks: List[ChunkMetadata], 
                                file_server_url: str) -> AsyncIterator[ChunkDownloadResult]:
        # Coordinate download of all chunks with prioritization
    
    def pause_downloads(self) -> None:
        # Pause new downloads due to memory pressure
    
    def resume_downloads(self) -> None:
        # Resume downloads when memory available
```

**Key Responsibilities**:
- Orchestrate multiple concurrent chunk downloads
- Manage HTTP sessions and connection pooling
- Coordinate with memory monitor for backpressure
- Handle download failures and coordinate retries
- Implement adaptive concurrency based on system resources
- Support pause/resume for memory management

**Dependencies**: MemoryMonitor, RetryManager, ChunkPrioritySystem, aiohttp

### Component 8: BackpressureCoordinator (`backpressure_coordinator.py`)
**Implementation Priority**: EIGHTH - Memory flow control

**Class Definition**:
```python
class BackpressureCoordinator:
    def __init__(self, memory_monitor: MemoryMonitor):
        self.memory_monitor = memory_monitor
        self.backpressure_active = False
        self.max_concurrency = 8
    
    def apply_backpressure(self, pressure_level: MemoryPressureLevel) -> BackpressureAction:
        # Apply appropriate backpressure based on memory pressure
    
    def get_max_concurrency(self) -> int:
        # Get current maximum concurrency based on memory pressure
    
    def signal_memory_pressure(self, component: str, action: str) -> None:
        # Signal memory pressure to other components
    
    async def monitor_and_adjust(self) -> None:
        # Continuous monitoring and adjustment loop
```

**Key Responsibilities**:
- Monitor memory pressure across all components
- Implement adaptive concurrency based on memory usage
- Coordinate backpressure signals between components
- Manage queue sizes and flow control
- Provide emergency cleanup coordination

**Dependencies**: MemoryMonitor

### Component 9: ChunkAssemblyQueue (`chunk_assembly_queue.py`)
**Implementation Priority**: NINTH - Chunk ordering and buffering

**Class Definition**:
```python
class ChunkAssemblyQueue:
    def __init__(self, memory_monitor: MemoryMonitor, backpressure_coordinator: BackpressureCoordinator):
        self.memory_monitor = memory_monitor
        self.backpressure_coordinator = backpressure_coordinator
        self.expected_sequence = 0
        self.out_of_order_buffer = {}
        self.tar_processing_queue = multiprocessing.Queue()
    
    def add_verified_chunk(self, chunk_data: bytes, sequence_number: int) -> bool:
        # Add verified chunk to assembly queue
    
    def get_next_sequential_chunk(self) -> Optional[bytes]:
        # Get next chunk in sequence for tar processing
    
    def mark_missing_chunk(self, sequence_number: int) -> None:
        # Mark chunk as missing and coordinate retry
    
    def get_assembly_stats(self) -> AssemblyStats:
        # Get statistics about queue state
```

**Key Responsibilities**:
- Maintain chunk sequence order (0, 1, 2, ..., N)
- Buffer out-of-order chunks efficiently
- Feed chunks to tar processor sequentially
- Handle missing chunks and coordinate retries
- Memory-aware buffering with cleanup
- Backpressure management to SHA verification

**Dependencies**: MemoryMonitor, BackpressureCoordinator

### Component 10: ChunkedHttpStreamer (`chunked_streamer.py`)
**Implementation Priority**: TENTH - Main orchestrator

**Class Definition**:
```python
class ChunkedHttpStreamer(HttpStreamer):
    def __init__(self, api_url: str, file_server_url: str):
        super().__init__(api_url, file_server_url)
        self.memory_monitor = MemoryMonitor()
        self.metadata_parser = MetadataParser(self.memory_monitor)
        # ... initialize all components
    
    async def chunked_stream_tar_to_fs(self, bootstrap_metadata: BootstrapInfo, 
                                     dest_path: Path, **kwargs) -> StreamDetails:
        # Main chunked download orchestration
    
    async def start_chunked_download(self, chunks: List[ChunkMetadata], 
                                   dest_path: Path) -> StreamDetails:
        # Start coordinated multi-chunk download
    
    # Maintain compatibility with existing HttpStreamer interface
```

**Key Responsibilities**:
- Extend existing HttpStreamer class for compatibility
- Orchestrate all components for chunked downloads
- Maintain existing interface for seamless integration
- Handle graceful shutdown and resource cleanup
- Provide comprehensive error handling and recovery
- Coordinate component lifecycle management

**Dependencies**: All previous components, existing HttpStreamer

## Phase 4: Integration

### Component Integration Pattern

```
ChunkedHttpStreamer (Main Orchestrator)
├── MetadataParser → Parse bootstrap info
├── MemoryMonitor → Track usage across all components
├── ChunkPrioritySystem → Identify first chunk priority
├── ChunkDownloadManager → Download chunks concurrently
│   ├── RetryManager → Handle download failures
│   └── RangeHeaderManager → Create HTTP range requests
├── SHA256Verifier → Verify downloaded chunks
├── BackpressureCoordinator → Manage memory pressure
├── ChunkAssemblyQueue → Order chunks for processing
└── Existing StreamWorker → Process tar stream
```

### Queue Setup and Communication

1. **Download to Verification Queue**
   - Raw chunk data from downloads
   - Metadata for verification process
   - Memory accounting information

2. **Verification to Assembly Queue**
   - Verified chunk data
   - Sequence numbers for ordering
   - Failure notifications for retries

3. **Assembly to Tar Processing Queue**
   - Sequential chunk data
   - Existing multiprocessing.Queue interface
   - Compatible with current stream_worker.py

### Process Spawning and Management

1. **Main Process (AsyncIO)**
   - Download coordination
   - Component orchestration
   - Memory monitoring
   - Error handling

2. **SHA Verification Process Pool**
   - CPU core count workers
   - Chunk verification tasks
   - Memory usage reporting

3. **Tar Processing Process (Existing)**
   - Single process for extraction
   - Uses existing stream_worker.py
   - Sequential chunk processing

### Graceful Shutdown Procedures

1. **Stop Signal Propagation**
   - Stop new downloads
   - Drain existing queues
   - Complete in-flight operations

2. **Resource Cleanup Order**
   - Close HTTP sessions
   - Terminate process pools
   - Clean up memory allocations
   - Release file handles

3. **Error Handling During Shutdown**
   - Timeout-based forced cleanup
   - Process termination if unresponsive
   - Memory cleanup and malloc_trim()

## Phase 5: Testing & Validation

### Integration Test Scenarios

#### End-to-End Workflow Testing
- **Scenario 1**: Normal multi-chunk download
- **Scenario 2**: First chunk priority validation
- **Scenario 3**: Memory pressure handling
- **Scenario 4**: SHA verification failure recovery
- **Scenario 5**: Network failure and retry
- **Scenario 6**: Graceful shutdown under load

#### Memory Usage Validation
- **Test 1**: Stay under 4GB limit during large downloads
- **Test 2**: Memory pressure response (80%, 90%, 95% thresholds)
- **Test 3**: Emergency cleanup when approaching limit
- **Test 4**: Memory leak detection in long-running tests
- **Test 5**: Memory accounting accuracy across components

#### Performance Benchmarks
- **Benchmark 1**: Throughput vs current single-stream implementation
- **Benchmark 2**: First chunk availability timing
- **Benchmark 3**: Concurrent download scaling efficiency
- **Benchmark 4**: SHA verification performance impact
- **Benchmark 5**: Memory efficiency metrics

#### Error Recovery Testing
- **Test 1**: Individual chunk failure isolation
- **Test 2**: SHA verification failure recovery
- **Test 3**: Network connection failure handling
- **Test 4**: Process crash recovery
- **Test 5**: Memory limit enforcement

## Implementation Order

### Week 1: Foundation (Days 1-5)
1. **Day 1**: Create directory structure and copy base files
2. **Day 2**: Set up test infrastructure and basic mocking
3. **Day 3**: Write and implement `test_memory_monitor.py` and `memory_monitor.py`
4. **Day 4**: Write and implement `test_metadata_parser.py` and `metadata_parser.py`
5. **Day 5**: Write and implement `test_range_header_manager.py` and `range_header_manager.py`

### Week 2: Core Components (Days 6-10)
6. **Day 6**: Write and implement `test_sha_verifier.py` and `sha_verifier.py`
7. **Day 7**: Write and implement `test_retry_manager.py` and `retry_manager.py`
8. **Day 8**: Write and implement `test_chunk_priority_system.py` and `chunk_priority_system.py`
9. **Day 9**: Write and implement `test_chunk_download_manager.py` and `chunk_download_manager.py`
10. **Day 10**: Write and implement `test_backpressure_coordinator.py` and `backpressure_coordinator.py`

### Week 3: Integration Components (Days 11-15)
11. **Day 11**: Write and implement `test_chunk_assembly_queue.py` and `chunk_assembly_queue.py`
12. **Day 12**: Write and implement `test_chunked_streamer.py` and `chunked_streamer.py`
13. **Day 13**: Write `test_integration.py` - comprehensive workflow tests
14. **Day 14**: Write `test_memory_compliance.py` and `test_performance.py`
15. **Day 15**: Run integration tests, fix issues, optimize performance

### Week 4: Validation and Documentation (Days 16-20)
16. **Day 16**: Memory limit compliance validation and tuning
17. **Day 17**: Performance comparison with current implementation
18. **Day 18**: Error scenario testing and recovery validation
19. **Day 19**: Create documentation and usage examples
20. **Day 20**: Final integration testing and deployment preparation

## Risk Mitigation

### Memory Management Risks

**Risk**: Exceeding 4GB memory limit causing system destruction
- **Mitigation**: Conservative memory accounting with 200MB safety buffer
- **Implementation**: Real-time tracking with atomic operations
- **Fallback**: Emergency cleanup at 95% threshold
- **Monitoring**: Continuous memory usage logging

**Risk**: Memory accounting errors leading to incorrect limits
- **Mitigation**: Comprehensive unit tests for memory tracking accuracy
- **Implementation**: Separate validation process for memory counters
- **Recovery**: Memory audit and correction mechanisms

### Performance Risks

**Risk**: First chunk delay blocking tar processing
- **Mitigation**: Aggressive first chunk prioritization with 512KB pieces
- **Implementation**: Dedicated connection pool for first chunk
- **Fallback**: Traditional single-stream if chunked fails
- **Optimization**: Parallel download of first chunk pieces

**Risk**: SHA verification bottleneck limiting throughput
- **Mitigation**: Stream-based hashing with parallel verification
- **Implementation**: Process pool sized to CPU cores
- **Optimization**: Early failure detection to avoid wasted computation
- **Monitoring**: Verification performance metrics

### Reliability Risks

**Risk**: Chunk coordination complexity causing failures
- **Mitigation**: Well-defined state machines and timeout-based operations
- **Implementation**: Comprehensive error handling and recovery
- **Testing**: Extensive integration tests for all failure scenarios
- **Fallback**: Graceful degradation to simpler download modes

**Risk**: Network failures causing complete download failure
- **Mitigation**: Chunk-level retry with exponential backoff
- **Implementation**: Failure isolation between chunks
- **Recovery**: Individual chunk retry without affecting others
- **Monitoring**: Failure rate tracking and alerting

### Integration Risks

**Risk**: Interface compatibility issues with existing code
- **Mitigation**: Maintain exact HttpStreamer interface compatibility
- **Implementation**: Comprehensive interface testing
- **Validation**: Integration tests with existing codebase
- **Fallback**: Feature flags for gradual rollout

## Success Criteria

### Functional Requirements (Must Have)
- ✅ Successfully download and extract chunked files using new API
- ✅ SHA256 verification passes for all chunks (99%+ success rate)
- ✅ First chunk available within 10% of total download time
- ✅ Individual chunk retry without affecting other chunks
- ✅ Compatible interface with existing HttpStreamer usage
- ✅ Memory usage stays below 3.8GB (with 4GB hard limit)

### Performance Requirements (Should Have)
- ✅ Throughput equal to or better than current implementation
- ✅ <5% overhead for chunk coordination vs raw download
- ✅ First chunk processing starts within first 10% of download
- ✅ 95% of chunks download successfully on first attempt
- ✅ Memory usage remains stable during long downloads

### Reliability Requirements (Must Have)
- ✅ Handle individual chunk failures gracefully
- ✅ Graceful degradation when approaching memory limits
- ✅ Clean shutdown and resource cleanup under all conditions
- ✅ No data corruption or incomplete extractions
- ✅ Process isolation prevents failures affecting main application

### Maintainability Requirements (Should Have)
- ✅ >90% test coverage across all components
- ✅ Clear component interfaces and responsibilities
- ✅ Comprehensive logging for debugging and monitoring
- ✅ Configuration options for performance tuning
- ✅ Documentation for future maintenance and extension

## Configuration Parameters

### Memory Management
```python
MAX_MEMORY_BYTES = 4 * 1024**3      # 4GB hard limit
SAFETY_MARGIN_BYTES = 200 * 1024**2  # 200MB safety buffer
MEMORY_PRESSURE_THRESHOLDS = {
    'WARNING': 0.8,   # 80% - slow new downloads
    'CRITICAL': 0.9,  # 90% - pause new downloads
    'EMERGENCY': 0.95 # 95% - emergency cleanup
}
```

### Download Configuration
```python
MAX_CONCURRENT_CHUNKS = 8           # Max simultaneous chunk downloads
FIRST_CHUNK_PIECE_SIZE = 1024**2    # 1MB pieces for first chunk
REGULAR_CHUNK_MAX_SIZE = 100*1024**2 # 100MB max before splitting
CONNECTION_POOL_SIZE = 16           # HTTP connection pool
```

### Retry Configuration
```python
RETRY_MAX_ATTEMPTS = 3              # Max retries per chunk
BACKOFF_BASE_DELAY = 1.0           # Base delay in seconds
BACKOFF_MAX_DELAY = 60.0           # Maximum delay in seconds
PERMANENT_FAILURE_CODES = [404, 403, 401] # Don't retry these HTTP codes
```

### Verification Configuration
```python
SHA_VERIFICATION_WORKERS = None     # CPU count if None
SHA_VERIFICATION_TIMEOUT = 30       # Seconds per chunk
VERIFICATION_BATCH_SIZE = 4         # Chunks per batch
```

This comprehensive plan provides detailed guidance for implementing the chunked file download service while maintaining strict adherence to the 4GB memory limit and TDD principles. The phased approach ensures systematic development with proper testing and validation at each stage.