# Codebase Investigation Report: Chunked File Download Implementation

## Executive Summary

This investigation analyzes the existing streaming tar.gz download implementation in the flux_config_frontend codebase to understand the architecture and identify requirements for implementing a new chunked file download service with SHA256 verification.

## Current Architecture Overview

### Core Components

1. **HttpStreamer Class** (`flux_config_frontend/streamer.py`)
   - Main orchestrator for streaming downloads
   - Handles HTTP connections, speedtest functionality, and download coordination
   - Contains `fetch_bootstrap_metadata()` method for retrieving chunk metadata

2. **Stream Worker** (`flux_config_frontend/stream_worker.py`) 
   - Processes tar extraction in separate process to avoid blocking asyncio loop
   - Uses `GeneratorStream` to convert generator to stream interface
   - Handles file extraction and writing to filesystem

3. **Data Models** (`flux_config_frontend/models.py`)
   - `BootstrapInfo`: Contains block_height, bootstrap file info, and bootstrap_parts list
   - `FileInfo`: Represents chunks with path, sha256 hash, and size
   - Built-in SHA256 validation (64-char hex string validation)

4. **Utilities** (`flux_config_frontend/helpers.py`)
   - HTTP functions with retry logic and timeout handling
   - Memory management utilities (`malloc_trim()`)
   - Process execution utilities

## Current Data Flow

```
1. HttpStreamer.http_stream_tar_to_fs()
   └── Creates multiprocessing Queue and ProcessPoolExecutor
   └── Starts HTTP download task (start_http_stream)
   └── Starts tar processing task (handle_tar_stream in separate process)

2. start_http_stream() 
   └── Downloads in 65536-byte chunks
   └── Applies backpressure based on queue size
   └── Puts chunks into mp.Queue
   └── Signals end with empty bytes (b"")

3. handle_tar_stream() (separate process)
   └── Reads chunks from mp.Queue via generator
   └── Converts generator to BufferedReader stream
   └── Uses tarfile.open() to process stream
   └── Extracts files directly to filesystem
```

## Memory Management Strategies

### Backpressure Control
- **Algorithm**: Gentle exponential backpressure in `HttpStreamer.gentle_exponential_backpressure()`
- **Thresholds**: No delay < 512 items, exponential delay 512-8192 items, max 100ms delay
- **Formula**: `min(0.1, 0.00023644 * math.exp(progress * 0.000488))`
- **Purpose**: Prevents queue from growing beyond memory limits

### Memory Cleanup
- **malloc_trim()**: Uses ctypes to call glibc malloc_trim(0) to return memory to OS
- **Queue Draining**: Comprehensive cleanup in error handling to prevent memory leaks
- **Buffer Sizing**: Specific buffer sizes (65535 * 4) for optimal performance

## Multiprocessing Communication Patterns

### Queue-Based Communication
- **Queue Type**: `multiprocessing.Queue[bytes]` for data transfer
- **Coordination**: `multiprocessing.Event` for stop signaling
- **Initialization**: Global variables set via `initializer_worker()`
- **Error Handling**: Queue cleanup and stop event coordination

### Process Management  
- **Executor**: `ProcessPoolExecutor(max_workers=1)` for isolation
- **Timeout**: 20-second no-data timeout in worker process
- **Cleanup**: Proper process termination and resource cleanup

## Areas Requiring Modification for Chunked Downloads

### 1. Download Orchestration
- **Current**: Single stream download
- **Required**: Multi-chunk download coordinator
- **Challenges**: Managing multiple concurrent downloads, prioritizing first chunk

### 2. SHA256 Verification
- **Current**: No verification (relies on tar format validation)
- **Required**: SHA256 verification before queuing for processing
- **Implementation**: Hash verification process before adding to tar queue

### 3. Range Header Support
- **Current**: Full stream downloads
- **Required**: HTTP Range header support for chunk splitting
- **Purpose**: Split large chunks into smaller pieces for memory management

### 4. Chunk Reassembly
- **Current**: Direct stream processing
- **Required**: Chunk reassembly logic while maintaining memory limits
- **Challenge**: Ordering chunks correctly without exceeding 4GB memory limit

### 5. Retry Logic
- **Current**: Connection-level retries
- **Required**: Chunk-level retry with SHA verification
- **Implementation**: Re-download failed chunks without affecting others

## Potential Challenges and Risks

### Memory Management
- **Risk**: 4GB hard memory limit must not be exceeded
- **Challenge**: Chunk buffering without exceeding limits
- **Mitigation**: Streaming verification and processing

### Complexity Increase
- **Risk**: Managing multiple concurrent downloads increases complexity
- **Challenge**: Coordinating multiple async tasks, error handling, and cleanup
- **Mitigation**: Well-defined state management and error handling

### First Chunk Priority
- **Risk**: Tar processing cannot begin until first chunk is available
- **Challenge**: Prioritizing first chunk download and splitting it into smaller pieces
- **Mitigation**: Priority queue system for chunk downloads

### SHA Verification Performance
- **Risk**: SHA256 computation is CPU-intensive
- **Challenge**: Performing verification without blocking asyncio loop
- **Mitigation**: SHA verification in separate process/thread pool

## Recommended Implementation Approach

### Phase 1: Foundation
1. Create `ChunkedDownloader` class extending current architecture
2. Implement chunk metadata parsing from `BootstrapInfo`
3. Add SHA256 verification worker process
4. Create chunk priority system (first chunk gets highest priority)

### Phase 2: Download Manager
1. Implement multi-chunk download coordinator
2. Add Range header support for chunk splitting
3. Create memory-aware chunk buffering system
4. Implement retry logic for failed chunks

### Phase 3: Integration
1. Integrate SHA verification with tar processing queue
2. Add comprehensive error handling and recovery
3. Implement metrics and progress tracking
4. Create tests following TDD approach

### Architecture Proposal

```
ChunkedStreamer
├── ChunkDownloadManager
│   ├── Multiple HTTP download tasks (one per chunk/sub-chunk)
│   ├── SHA256 verification process pool
│   └── Priority queue for first chunk processing
├── MemoryManager
│   ├── Tracks total memory usage across all buffers
│   ├── Enforces 4GB hard limit
│   └── Coordinates with backpressure system
└── ChunkAssemblyQueue
    ├── Verified chunks ready for tar processing
    ├── Maintains order for sequential processing
    └── Interfaces with existing stream_worker
```

## Key Files for Implementation

1. **streamer.py**: Extend with chunked download capabilities
2. **stream_worker.py**: Adapt for chunk-based input verification
3. **models.py**: Already contains necessary data structures
4. **helpers.py**: Utilize existing HTTP and memory management utilities

## Recommended Testing Strategy

1. **Unit Tests**: Individual chunk download, SHA verification, memory management
2. **Integration Tests**: Multi-chunk download coordination, error recovery
3. **Memory Tests**: Validate 4GB limit compliance under various scenarios
4. **Performance Tests**: Compare throughput with existing implementation

## Conclusion

The existing codebase provides a solid foundation for implementing chunked downloads. The multiprocessing architecture, memory management strategies, and error handling patterns can be extended to support the new requirements. The main challenges involve coordinating multiple downloads while maintaining memory limits and ensuring proper SHA verification before tar processing.

The recommended approach leverages existing patterns while adding the necessary complexity for chunked downloads with SHA verification. The TDD approach should be used throughout implementation to ensure reliability and maintainability.