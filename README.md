# Chunked Streaming System - Testing & Production Guide

A high-performance, memory-efficient streaming system for downloading and extracting large tar.gz files using chunked HTTP requests with SHA256 verification.

## 🧪 Running Tests

### Prerequisites
Make sure you're in the `streamer_dev` directory:
```bash
cd /path/to/flux_config_frontend/streamer_dev
```

### Unit Tests (Fast - ~5 seconds total)
```bash
# Test individual components
python -m pytest tests/test_chunk_download_manager.py -v    # 39 tests, ~2.5s
python -m pytest tests/test_sha_verifier.py -v             # 31 tests, ~2.6s  
python -m pytest tests/test_chunk_assembly_queue.py -v     # 41 tests, ~0.1s
python -m pytest tests/test_chunk_priority_system.py -v    # Priority system tests
python -m pytest tests/test_memory_monitor.py -v           # Memory management tests
python -m pytest tests/test_range_header_manager.py -v     # Range calculation tests
python -m pytest tests/test_retry_manager.py -v            # Retry logic tests
python -m pytest tests/test_backpressure_coordinator.py -v # Backpressure tests
python -m pytest tests/test_metadata_parser.py -v          # Metadata parsing tests

# Run all unit tests (excludes integration tests)
python -m pytest tests/ -v --ignore=tests/integration/
```

### Integration Tests (Slower - ~45 seconds each)
```bash
# Test complete pipeline with small data sets
python -m pytest tests/integration/test_chunk_download_pipeline_integration.py -v

# Test end-to-end streaming (may take 2+ minutes)
python -m pytest tests/integration/test_end_to_end_streaming_integration.py -v

# Test specific integration scenarios
python -m pytest tests/integration/test_first_chunk_prioritization_integration.py -v
python -m pytest tests/integration/test_retry_failure_recovery_integration.py -v
python -m pytest tests/integration/test_sha_verification_integration.py -v
python -m pytest tests/integration/test_memory_management_integration.py -v
```

### Run All Tests
```bash
# Run everything - unit tests + integration tests (will take several minutes)
python -m pytest tests/ -v

# Run with coverage report
python -m pytest tests/ --cov=. --cov-report=html
```

---

## 🚀 Production Usage

### Basic Setup
```python
import asyncio
from pathlib import Path
from streamer_dev.chunked_streamer import ChunkedStreamer, StreamerConfig

async def download_bootstrap():
    # Configure the streamer
    config = StreamerConfig(
        max_memory_usage_mb=4000,    # 4GB memory limit (HARD REQUIREMENT)
        max_concurrent_downloads=5,   # Concurrent download connections
        chunk_size=1024*1024*100     # 100MB chunk processing size
    )
    
    # Initialize the streamer
    streamer = ChunkedStreamer(config)
    success = await streamer.initialize_components()
    
    if not success:
        raise RuntimeError("Failed to initialize chunked streamer components")
    
    try:
        # Download and extract
        final_stats = await streamer.stream_tar_to_filesystem(
            bootstrap_url="https://your-api-server.com/bootstrap/metadata",
            file_server_url="https://your-file-server.com/chunks", 
            dest_path=Path("/path/to/extraction/directory")
        )
        
        # Check results
        if final_stats.status.name == 'COMPLETED':
            print(f"✅ Success! Downloaded {final_stats.downloaded_chunks} chunks")
            print(f"📊 Progress: {final_stats.progress_percent:.1f}%")
            print(f"⚡ Speed: {final_stats.download_speed_mbps:.1f} Mbps")
            print(f"⏱️  Total time: {final_stats.elapsed_seconds:.1f}s")
        else:
            print(f"❌ Failed with status: {final_stats.status.name}")
            print(f"💥 Failed chunks: {final_stats.failed_chunks}")
            
    finally:
        await streamer.shutdown()

# Run the download
asyncio.run(download_bootstrap())
```

### Production Configuration Options

```python
config = StreamerConfig(
    # Memory Management (CRITICAL - DO NOT EXCEED 4GB)
    max_memory_usage_mb=4000,          # Total system memory limit
    memory_warning_threshold=3200,     # Warning at 3.2GB (80%)
    memory_critical_threshold=3800,    # Critical at 3.8GB (95%)
    
    # Download Performance
    max_concurrent_downloads=5,        # Parallel downloads
    max_connections_per_host=3,        # HTTP connections per server
    chunk_size=1024*1024*100,         # 100MB processing chunks
    
    # Retry & Reliability  
    max_retries=3,                     # Retry failed downloads
    retry_delay_seconds=2,             # Base retry delay
    total_timeout=1800,                # 30-minute total timeout
    
    # Priority System (for first chunk)
    max_concurrent_sub_chunks=3,       # First chunk sub-piece parallelism
    sub_chunk_size=1024*1024*50       # 50MB sub-pieces
)
```

### API Requirements

Your bootstrap metadata API must return JSON in this format:
```json
{
  "1756351996": {
    "block_height": 1978185,
    "bootstrap": {
      "path": "bootstraps/1756351996/flux_bootstrap_1756351996.tar.gz",
      "sha256": "dd6a4ea870b2186a69304cb864b4ff05dece0ecf5d2dd0e3c8a0b03ded141137",
      "bytes": 36502045108
    },
    "bootstrap_parts": [
      {
        "path": "bootstraps/1756351996/parts/flux_bootstrap_1756351996_0.part",
        "sha256": "e4a8759353061cba2aea96cac4a5090f57d2042de8a74df88ef985b9e0221013", 
        "bytes": 4294967296
      }
      // ... more parts
    ]
  }
}
```

### File Server Requirements

- Must support HTTP Range requests (`Range: bytes=start-end`)
- Must return proper `Content-Range` headers for partial responses
- Must serve chunks at paths specified in bootstrap metadata

### Production Monitoring

```python
# Monitor progress during download
async def monitor_download():
    streamer = ChunkedStreamer(config)
    await streamer.initialize_components()
    
    # Start download in background
    download_task = asyncio.create_task(
        streamer.stream_tar_to_filesystem(bootstrap_url, file_server_url, dest_path)
    )
    
    # Monitor progress
    while not download_task.done():
        stats = streamer.get_stats()
        print(f"Progress: {stats.progress_percent:.1f}% "
              f"({stats.downloaded_chunks}/{stats.total_chunks} chunks)")
        print(f"Speed: {stats.download_speed_mbps:.1f} Mbps, "
              f"Memory: {stats.memory_usage_mb:.0f}MB")
        await asyncio.sleep(10)  # Update every 10 seconds
    
    final_stats = await download_task
    await streamer.shutdown()
    return final_stats
```

### Error Handling

```python
try:
    final_stats = await streamer.stream_tar_to_filesystem(...)
    
    if final_stats.status.name != 'COMPLETED':
        # Handle different failure types
        if final_stats.failed_chunks > 0:
            print(f"Download failed: {final_stats.failed_chunks} chunks failed")
        elif final_stats.memory_usage_percent > 95:
            print("Download failed: Memory limit exceeded")
        else:
            print(f"Download failed: {final_stats.status.name}")
            
except Exception as e:
    print(f"System error: {e}")
finally:
    await streamer.shutdown()  # Always cleanup
```

---

## ⚠️ Important Production Notes

1. **Memory Limit**: Never exceed 4GB total memory usage - the system will fail
2. **SHA256 Verification**: All chunks are verified before extraction - corrupted chunks are re-downloaded
3. **First Chunk Priority**: The first chunk gets priority processing to enable early tar extraction
4. **Range Headers**: Large chunks are automatically split using HTTP Range requests
5. **Automatic Retry**: Failed downloads are automatically retried with exponential backoff
6. **Progress Tracking**: Use `streamer.get_stats()` for real-time monitoring

---

## 🏗️ System Architecture

The chunked streaming system consists of 9 integrated components:

1. **Memory Monitor** - Tracks memory usage and enforces 4GB limit
2. **Metadata Parser** - Parses bootstrap API responses
3. **Range Header Manager** - Calculates optimal HTTP range requests
4. **SHA256 Verifier** - Verifies chunk integrity in separate processes
5. **Retry Manager** - Handles failed downloads with exponential backoff
6. **Priority System** - Prioritizes first chunk for early tar extraction
7. **Download Manager** - Manages concurrent HTTP downloads
8. **Backpressure Coordinator** - Prevents memory overload
9. **Assembly Queue** - Assembles chunks and streams to tar processor

### Key Features

- ✅ **Memory Efficient**: Never exceeds 4GB memory usage
- ✅ **Fault Tolerant**: Automatic retry with exponential backoff
- ✅ **High Performance**: Concurrent downloads with range requests
- ✅ **Data Integrity**: SHA256 verification of all chunks
- ✅ **Progressive Processing**: Tar extraction starts with first chunk
- ✅ **Production Ready**: Comprehensive test coverage and monitoring

---

## 🔧 Development

### Running Development Server
```bash
# Install dependencies
pip install -r requirements.txt

# Run tests continuously during development
python -m pytest tests/ --watch

# Generate coverage report
python -m pytest tests/ --cov=. --cov-report=html
open htmlcov/index.html
```

### Adding New Features
1. Write failing tests first (TDD approach)
2. Implement feature with proper error handling
3. Ensure all tests pass
4. Update this README if needed

---

## 📝 License

This chunked streaming system is part of the Flux blockchain infrastructure.