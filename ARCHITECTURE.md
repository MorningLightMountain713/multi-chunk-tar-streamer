# Streaming Architecture Documentation

## Memory Transfer Flow (Corrected Understanding)

**Key Principle:** Memory is **transferred** between processes, not duplicated. Data flows through the pipeline without being stored multiple times.

### Correct Memory Flow
```
Download Process → SHA Verifier Process → Tar Worker Process → Disk
     (128MB)           (accumulate to 1GB)     (process 1GB)      (flush)
        ↓                        ↓                    ↓             ↓
   Allocate 128MB          Transfer Memory      Transfer Memory   Release
   Release immediately     Accumulate chunks    Process & Release   to Disk
```

**Memory Movement:**
1. **Download 128MB chunk** → Memory allocated in downloader process
2. **Stream to SHA verifier** → Memory **transferred** to SHA verifier process (not duplicated)
3. **SHA verifier accumulates 8 chunks** → Still same 1GB total, just moved/accumulated
4. **SHA verifier forwards 1GB part** → Memory **transferred** to tar worker process  
5. **Tar worker processes compressed data** → Releases memory as it extracts and flushes to disk

## Root Cause of Memory Accounting Bug

**The Problem:** Tar worker completion signals were based on **uncompressed output size** instead of **compressed input size**.

### Incorrect Flow (Fixed)
```
Tar Worker: "I extracted 1.2GB of files, release 1.2GB of memory"
Main Process: "Releases 1.2GB from accounting"
Reality: Only 1GB was actually transferred through the system
Result: Memory accounting becomes negative/incorrect
```

### Correct Flow (Current)
```
Tar Worker: "I processed 1GB of compressed input"  
Main Process: Memory already released when chunks streamed to SHA verifier
Result: No double-accounting, memory correctly tracked
```

## Current Architecture Status

### ✅ COMPLETED: Unified Concurrency Management

**Consolidated Concurrency Control:**
- Single source of truth for concurrency limits via BackpressureCoordinator
- User-configured maximum (3) set in StreamerConfig, passed to BackpressureCoordinator
- Dynamic range management from 1-3 based on memory pressure
- ChunkDownloadManager queries BackpressureCoordinator for current limits
- Eliminates dual-concurrency conflict that caused incomplete parts

**Concurrency Flow:**
```
StreamerConfig (run.py)
    max_concurrent_downloads = 3
         ↓
BackpressureCoordinator
    Range: 1-3 (dynamic based on memory)
         ↓
ChunkDownloadManager
    Semaphore updated dynamically
```

### ✅ COMPLETED: Core Streaming Implementation

**1. SHA Verifier Streaming (`sha_verifier.py`):**
- `stream_chunk_to_part()` receives 128MB chunks with minimal lock duration
- Lock only held during state updates, not during expensive SHA verification
- Uses `_processing_parts` set to prevent duplicate verification attempts
- Accumulates 8 chunks per part (1GB total) with atomic state transitions
- Verifies SHA256 hash and forwards to tar worker outside of locks
- Clear part lifecycle: accepting → processing → completed
- Memory transferred, not duplicated
- Fixed: Previous 13+ second lock holds now reduced to microseconds

**2. Main Process Streaming (`chunked_streamer.py`):**
- Downloads 128MB chunks concurrently (up to 3 workers per part)
- Uses ordering buffer to maintain sequential streaming to SHA verifier
- Releases chunk memory immediately after streaming
- No part assembly in main process

**3. Tar Worker Process (`stream_worker.py`):**
- Fixed logging nomenclature: "parts" instead of "chunks" with 0-based indexing
- Enhanced performance monitoring: timing for read, write, and overall extraction
- Tracks gaps between part arrivals to identify bottlenecks
- Proper end signal delivery after attribute error fix (tar_worker_process → tar_process)
- Memory released incrementally as files are extracted to disk

**4. Memory Management:**
- Chunks released immediately after streaming to SHA verifier
- No tar completion memory releases (prevents double-accounting)
- Memory flows through pipeline without duplication
- Concurrent downloads with sequential processing pipeline
- Re-enabled bytes_downloaded tracking for accurate statistics

### ✅ FIXED: Tar Completion Signal Bug

**Previous Issue:**
- Tar worker sent completion signals based on uncompressed extracted file sizes
- Main process tried to release more memory than was actually allocated
- Created negative memory accounting and system stalls

**Current Solution:**
- Disabled tar completion memory releases in main process
- Memory management handled entirely by immediate release after streaming
- No double-accounting between allocated chunks and processed parts

## Memory Usage Targets

**Expected Memory Distribution:**
- **Main process:** ~128-256MB (1-2 chunks downloading simultaneously)
- **SHA verifier process:** ~1-2GB (partial parts + 1 complete part being verified)  
- **Tar worker process:** ~1GB (1 part being processed and extracted)
- **Total system:** ~2.5-3.5GB (well under 4GB limit)

## Data Flow Architecture

```
HTTP Download (Concurrent 128MB chunks, up to 3 workers)
    ↓ Transfer (Sequential streaming via ordering buffer)
SHA Verifier Process (with async locks for race condition prevention)
    ├── Accumulate 8 chunks → 1GB part  
    ├── Verify SHA256 hash
    └── Forward to Tar Worker
           ↓ Transfer  
Tar Worker Process
    ├── Receive 1GB compressed part
    ├── Extract compressed data
    ├── Stream extracted files to disk
    └── Release memory as data is flushed
           ↓ Write
Filesystem (extracted files)
```

## Key Insights

1. **No Memory Duplication:** Data is transferred between processes, not copied
2. **Immediate Release:** Download chunks released as soon as streamed to SHA verifier
3. **Process Isolation:** Each process handles its own memory management
4. **Streaming Extraction:** Tar worker releases memory incrementally as files are extracted
5. **No Double-Accounting:** Tar completion signals don't trigger memory releases in main process
6. **Concurrent Downloads with Sequential Processing:** Multiple chunks download simultaneously but stream to verifier in order
7. **Atomic Part State Management:** Per-part locks ensure thread-safe transitions without race conditions
8. **Clear Lifecycle Management:** Parts have defined states (accepting → completed) preventing corruption

## Current Issues Resolved

- ✅ Fixed negative chunk calculations in download processing
- ✅ Fixed memory double-release bug between download and tar completion
- ✅ Fixed bootstrap logic to progressively start new parts
- ✅ Fixed memory accounting mismatch between compressed input and uncompressed output
- ✅ Added comprehensive logging for debugging memory flow
- ✅ Implemented concurrent chunk downloads with sequential streaming
- ✅ Fixed race condition in SHA verifier causing premature part completion
- ✅ Replaced double-check locking pattern with single authoritative completion check
- ✅ Implemented clear part lifecycle preventing chunks to completed parts
- ✅ Added async locks with atomic state transitions for thread-safe part processing
- ✅ Fixed SHA verifier locking bottleneck (13+ seconds → microseconds)
- ✅ Fixed tar worker end signal delivery (attribute error: tar_worker_process → tar_process)
- ✅ Consolidated dual-concurrency systems into single BackpressureCoordinator authority
- ✅ Fixed incomplete parts issue caused by concurrency reduction below part completion threshold
- ✅ Fixed progress calculation showing 780% (chunks vs parts confusion)
- ✅ Re-enabled bytes_downloaded tracking for accurate speed/progress metrics
- ✅ Fixed tar worker logging nomenclature (chunks → parts, 0-based indexing)

## Architecture Validation

The streaming architecture successfully:
- Reduces memory usage from 10.1GB to ~2.5GB  
- Eliminates memory duplication across pipeline stages
- Provides correct memory accounting without double-releases
- Supports concurrent part processing while maintaining sequential tar extraction
- Handles 35 parts totaling 36GB with 4GB memory limit
- Enables concurrent chunk downloads (up to 3 workers) within each part
- Maintains sequential chunk streaming to SHA verifier via ordering buffer
- Prevents race conditions through per-part async locks and atomic state transitions
- Enforces clear part lifecycle preventing processing corruption from late chunks