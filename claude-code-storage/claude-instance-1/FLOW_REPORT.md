# Flow Analysis Report: Chunked File Download Implementation

## Executive Summary

This report provides a detailed analysis of execution flows for implementing a new chunked file download service with SHA256 verification. The analysis compares the current streaming tar.gz implementation with the proposed multi-chunk download system, identifying critical paths, synchronization points, and potential bottlenecks.

## Current Stream Download Flow

### Architecture Overview
```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   HTTP Client   │───▶│ Multiprocessing  │───▶│  Tar Processor  │
│  (AsyncIO)      │    │     Queue        │    │   (Process)     │
│                 │    │                  │    │                 │
│ - 65KB chunks   │    │ - Backpressure   │    │ - Stream untar  │
│ - Exponential   │    │ - Stop events    │    │ - File extract  │
│   backpressure  │    │ - Cleanup        │    │ - Direct to FS  │
└─────────────────┘    └──────────────────┘    └─────────────────┘
```

### Current Flow Sequence

```
1. HttpStreamer.http_stream_tar_to_fs()
   ├── Create mp.Queue[bytes]
   ├── Create ProcessPoolExecutor
   ├── Start HTTP download task
   └── Start tar processing task

2. start_http_stream()
   ├── Connect to server
   ├── Stream 65KB chunks
   ├── Apply backpressure (queue size based)
   ├── Put chunks in mp.Queue
   └── Signal completion with b""

3. handle_tar_stream() [separate process]
   ├── Read from mp.Queue via generator
   ├── Convert to BufferedReader stream
   ├── Open tarfile stream
   └── Extract files to filesystem

4. Cleanup and termination
   ├── Stop events propagation
   ├── Queue cleanup
   └── malloc_trim() memory return
```

### Current Backpressure Algorithm
```python
# Gentle exponential backpressure
def gentle_exponential_backpressure(qsize: int) -> float:
    if qsize < 512: return 0
    progress = qsize - 512
    return min(0.1, 0.00023644 * math.exp(progress * 0.000488))
```

## New Chunked Download Flow

### Architecture Overview
```
                    ┌─────────────────┐
                    │  Bootstrap API  │
                    │   (metadata)    │
                    └─────────┬───────┘
                              │
                    ┌─────────▼───────┐
                    │ ChunkedStreamer │
                    │  Orchestrator   │
                    └─────────┬───────┘
                              │
        ┌─────────────────────┼─────────────────────┐
        │                     │                     │
┌───────▼────────┐  ┌─────────▼────────┐  ┌────────▼────────┐
│ Chunk Download │  │ Chunk Download   │  │ Chunk Download  │
│   Manager #1   │  │   Manager #2     │  │   Manager #N    │
│ (First Chunk   │  │  (Regular)       │  │  (Regular)      │
│  Priority)     │  │                  │  │                 │
└───────┬────────┘  └─────────┬────────┘  └────────┬────────┘
        │                     │                     │
        └─────────────────────┼─────────────────────┘
                              │
                    ┌─────────▼───────┐
                    │ SHA256 Verifier │
                    │ Process Pool    │
                    └─────────┬───────┘
                              │
                    ┌─────────▼───────┐
                    │ Assembly Queue  │
                    │ (Ordered)       │
                    └─────────┬───────┘
                              │
                    ┌─────────▼───────┐
                    │  Tar Processor  │
                    │   (Existing)    │
                    └─────────────────┘
```

### New Flow Sequence

```
1. fetch_bootstrap_metadata()
   ├── HTTP request to API endpoint
   ├── Parse BootstrapInfo with chunk list
   ├── Extract FileInfo objects (path, sha256, size)
   └── Return structured metadata

2. ChunkedStreamer.start_chunked_download()
   ├── Initialize memory tracking (4GB limit)
   ├── Create priority queue (first chunk highest)
   ├── Create SHA verification process pool
   ├── Create assembly queue (ordered)
   ├── Start download managers for each chunk
   └── Start assembly coordinator

3. ChunkDownloadManager.download_chunk()
   ├── Calculate sub-chunk splits (Range headers)
   ├── Priority handling (first chunk gets smallest pieces)
   ├── Concurrent download of sub-chunks
   ├── Memory awareness (pause if approaching limit)
   ├── Retry logic for failed downloads
   └── Queue for SHA verification

4. SHA256Verifier.verify_chunk()
   ├── Receive chunk from download queue
   ├── Calculate SHA256 hash (separate process)
   ├── Compare with expected hash
   ├── On success: queue for assembly
   ├── On failure: mark for re-download
   └── Update memory accounting

5. AssemblyCoordinator.manage_sequence()
   ├── Maintain chunk order (0, 1, 2, ...)
   ├── Buffer out-of-order chunks
   ├── Feed chunks to tar processor sequentially
   ├── Handle missing chunks (retry coordination)
   └── Backpressure management

6. Existing tar processor (unchanged)
   ├── Receive from assembly queue
   ├── Process as current implementation
   └── Extract to filesystem
```

## State Transition Diagrams

### Chunk Download State Machine
```
    PENDING
       │
       ▼
  DOWNLOADING ──┐
       │        │
       ▼        │ (retry)
   DOWNLOADED   │
       │        │
       ▼        │
   VERIFYING    │
       │        │
       ▼        │
   VERIFIED ────┘
       │
       ▼
    QUEUED
       │
       ▼
   PROCESSED
```

### System State Transitions
```
  INITIALIZING
       │
       ▼
   DOWNLOADING ──┐
       │         │
       ▼         │ (error)
  PROCESSING     │
       │         │
       ▼         │
   COMPLETED ────┘
       │
       ▼
   CLEANED_UP
```

## Process Communication Patterns

### Communication Architecture
```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   Main Process  │     │ SHA Verification │     │  Tar Processor  │
│   (AsyncIO)     │     │    Processes     │     │    Process      │
│                 │     │                  │     │                 │
│ ┌─────────────┐ │     │ ┌──────────────┐ │     │ ┌─────────────┐ │
│ │Download     │ │────▶│ │ Hash Calc    │ │────▶│ │Stream       │ │
│ │Coroutines   │ │     │ │ Workers      │ │     │ │Processor    │ │
│ └─────────────┘ │     │ └──────────────┘ │     │ └─────────────┘ │
│                 │     │                  │     │                 │
│ ┌─────────────┐ │     │ ┌──────────────┐ │     │                 │
│ │Memory       │ │◀────┤ │Memory        │ │     │                 │
│ │Manager      │ │     │ │Accounting    │ │     │                 │
│ └─────────────┘ │     │ └──────────────┘ │     │                 │
└─────────────────┘     └──────────────────┘     └─────────────────┘
        │                         │                         │
        └─────────────────────────┼─────────────────────────┘
                                  │
                        ┌─────────▼───────┐
                        │ Stop Events &   │
                        │ Error Signals   │
                        └─────────────────┘
```

### Queue Flow Patterns

```
Download Queues (per chunk):
┌─────────┐    ┌─────────┐    ┌─────────┐
│Chunk 0  │───▶│Chunk 1  │───▶│Chunk N  │
│Sub-parts│    │Sub-parts│    │Sub-parts│
└─────────┘    └─────────┘    └─────────┘
      │              │              │
      └──────────────┼──────────────┘
                     ▼
           ┌─────────────────┐
           │ SHA Verify      │
           │ Queue           │
           └─────────┬───────┘
                     │
           ┌─────────▼───────┐
           │ Assembly Queue  │
           │ (Ordered)       │
           └─────────┬───────┘
                     │
           ┌─────────▼───────┐
           │ Tar Processing  │
           │ Queue           │
           └─────────────────┘
```

## Critical Synchronization Points

### 1. First Chunk Priority
```
First Chunk Download:
├── Split into smallest viable pieces (e.g., 1MB each)
├── Download all pieces with highest priority
├── SHA verify each piece individually
├── Assemble pieces in correct order
└── Queue complete first chunk before any others

Critical: Tar processing cannot begin until first chunk is complete
```

### 2. Memory Coordination
```
Memory Management:
├── Global memory counter (atomic operations)
├── Per-component memory tracking
├── Backpressure triggers at thresholds:
│   ├── 80% limit: Slow downloads
│   ├── 90% limit: Pause new downloads
│   └── 95% limit: Emergency cleanup
└── Cleanup priority: Failed chunks → Completed chunks → Download buffers
```

### 3. SHA Verification Bottleneck
```
SHA Verification Flow:
├── Process pool with N workers (CPU core count)
├── Chunk queue feeding workers
├── Verification results queue
├── Memory tracking per verification
└── Failure handling (re-queue for download)

Optimization: SHA verification starts as soon as first bytes available
```

### 4. Assembly Queue Ordering
```
Assembly Coordination:
├── Expected sequence: 0, 1, 2, ..., N
├── Out-of-order buffer for early chunks
├── Sequential feeding to tar processor
├── Gap detection and retry signaling
└── Backpressure to SHA verifiers
```

## Race Conditions and Deadlock Prevention

### Identified Race Conditions

1. **Chunk Ordering Race**
   - **Problem**: Chunks 2, 3 complete verification before chunk 1
   - **Solution**: Assembly queue with ordered buffering
   - **Implementation**: Use sequence numbers and hold buffer

2. **Memory Counter Race**
   - **Problem**: Multiple downloaders updating memory count simultaneously
   - **Solution**: Atomic operations or lock-protected updates
   - **Implementation**: Use multiprocessing.Value with lock

3. **Stop Event Race**
   - **Problem**: Stop event set while chunks still being queued
   - **Solution**: Two-phase shutdown with drain period
   - **Implementation**: Stop new downloads, then drain existing queues

### Deadlock Prevention Strategies

1. **Queue Backpressure Deadlock**
   - **Risk**: All queues full, no progress possible
   - **Prevention**: Timeout-based queue operations with cleanup
   - **Recovery**: Emergency cleanup of oldest buffers

2. **Process Communication Deadlock**
   - **Risk**: Main process waiting for worker that's waiting for queue space
   - **Prevention**: Non-blocking queue operations with timeouts
   - **Recovery**: Process restart capability

3. **Shutdown Deadlock**
   - **Risk**: Workers not responding to stop events
   - **Prevention**: Forced termination after timeout
   - **Recovery**: Process pool recreation

## Performance Bottlenecks and Mitigations

### 1. First Chunk Bottleneck
```
Problem: Tar processing blocked until complete first chunk available
Mitigation:
├── Split first chunk into very small pieces (512KB - 1MB)
├── Use multiple connections for first chunk pieces
├── Start SHA verification on first bytes received
└── Prioritize first chunk network resources
```

### 2. SHA Verification Bottleneck
```
Problem: CPU-intensive SHA calculation limiting throughput
Mitigation:
├── Process pool sized to CPU cores
├── Stream hashing (don't buffer entire chunk)
├── Parallel verification of multiple chunks
└── Early failure detection to avoid wasted computation
```

### 3. Memory Limit Bottleneck
```
Problem: Downloads paused when approaching 4GB limit
Mitigation:
├── Intelligent buffering strategy
├── Immediate cleanup of processed data
├── Dynamic concurrency adjustment
└── Streaming verification to reduce buffer time
```

### 4. Network Coordination Overhead
```
Problem: Managing multiple concurrent downloads
Mitigation:
├── Connection pooling and reuse
├── Adaptive concurrency based on performance
├── Smart retry with exponential backoff
└── Range request optimization
```

## Memory Usage Patterns

### Memory Distribution
```
4GB Total Memory Budget:
├── Download Buffers: ~2GB (50%)
│   ├── Active chunk downloads
│   ├── Sub-chunk pieces
│   └── Retry buffers
├── SHA Verification: ~800MB (20%)
│   ├── Chunks being hashed
│   └── Verification process memory
├── Assembly Queue: ~800MB (20%)
│   ├── Verified chunks waiting
│   └── Out-of-order buffers
├── Tar Processing: ~400MB (10%)
│   ├── Stream buffers
│   └── Extraction workspace
└── System Overhead: ~200MB (5%)
    ├── Process communication
    └── Metadata structures
```

### Dynamic Memory Management
```
Memory Pressure Response:
├── Level 1 (80% used): Slow new downloads
├── Level 2 (90% used): Pause new downloads, expedite processing
├── Level 3 (95% used): Emergency cleanup, halt all new work
└── Recovery: Resume downloads as memory becomes available
```

## Implementation Recommendations

### Phase 1: Foundation (Week 1-2)
1. Create ChunkedStreamer class extending HttpStreamer
2. Implement chunk metadata parsing from BootstrapInfo
3. Add memory tracking infrastructure
4. Create basic SHA256 verification worker

### Phase 2: Download Coordination (Week 3-4)
1. Implement multi-chunk download manager
2. Add Range header support for chunk splitting
3. Create priority system for first chunk
4. Implement retry logic with exponential backoff

### Phase 3: Integration (Week 5-6)
1. Create assembly queue with ordering logic
2. Integrate SHA verification with existing tar processing
3. Add comprehensive error handling and recovery
4. Implement memory-aware backpressure system

### Phase 4: Testing and Optimization (Week 7-8)
1. TDD test suite covering all components
2. Memory limit compliance testing
3. Performance optimization and tuning
4. Error scenario testing and recovery validation

## Testing Strategy

### Unit Tests
- Individual chunk download with mocked server
- SHA256 verification with known test vectors
- Memory accounting accuracy
- Backpressure algorithm behavior

### Integration Tests
- Multi-chunk download coordination
- Out-of-order chunk completion handling
- Memory limit enforcement
- Error propagation and recovery

### Performance Tests
- Throughput comparison with current implementation
- Memory usage under various scenarios
- Concurrent download scaling
- First chunk priority effectiveness

### Stress Tests
- 4GB memory limit compliance
- Network failure recovery
- Process crash recovery
- Large file download completion

## Conclusion

The transition from single-stream to multi-chunk download represents a significant architectural change requiring careful coordination of multiple concurrent processes and strict memory management. The proposed design maintains the robustness of the current implementation while adding the flexibility and resilience needed for chunked downloads with SHA256 verification.

Key success factors:
1. Proper memory accounting and backpressure propagation
2. Robust error handling and recovery at chunk level
3. Efficient first chunk prioritization
4. Clean process communication and shutdown procedures

The implementation should follow TDD principles with comprehensive testing at each phase to ensure reliability and maintainability of this critical system component.