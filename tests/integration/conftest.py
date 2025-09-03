"""Integration test configuration and fixtures."""

import asyncio
import hashlib
import random
import tarfile
import tempfile
import time
from pathlib import Path
from typing import AsyncGenerator, Dict, List, Optional, Tuple

import pytest
import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer, unused_port
from unittest.mock import patch

# Test data for integration tests - reasonable sizes for faster testing
REALISTIC_BOOTSTRAP_DATA = {
    "1756351996": {
        "block_height": 1978185,
        "bootstrap": {
            "path": "bootstraps/1756351996/flux_bootstrap_1756351996.tar.gz",
            "sha256": "dd6a4ea870b2186a69304cb864b4ff05dece0ecf5d2dd0e3c8a0b03ded141137",
            "bytes": 419430400  # 400MB total (4 x 100MB)
        },
        "bootstrap_parts": [
            {
                "path": "bootstraps/1756351996/parts/flux_bootstrap_1756351996_0.part",
                "sha256": "e4a8759353061cba2aea96cac4a5090f57d2042de8a74df88ef985b9e0221013",
                "bytes": 104857600  # 100MB
            },
            {
                "path": "bootstraps/1756351996/parts/flux_bootstrap_1756351996_1.part",
                "sha256": "392771228aa3352628251164d9553ab7de93b52e8991b1024d28ee88b4eed1d1",
                "bytes": 104857600  # 100MB
            },
            {
                "path": "bootstraps/1756351996/parts/flux_bootstrap_1756351996_2.part",
                "sha256": "0276618b1a033a20c1a1bc193d7a527ca304f6a34433ba6f92cf96a5884cecf4",
                "bytes": 104857600  # 100MB
            },
            {
                "path": "bootstraps/1756351996/parts/flux_bootstrap_1756351996_3.part",
                "sha256": "9c06a99e1819b479d32c49ddcae69aaa4dfee7f6176c5e70000935cb24432e00",
                "bytes": 104857600  # 100MB
            }
        ]
    }
}

def generate_test_chunk_stream(size: int, seed: Optional[int] = None, chunk_size: int = 65536):
    """Generate deterministic test data of specified size as a stream."""
    if seed is not None:
        random.seed(seed)
    
    remaining = size
    while remaining > 0:
        current_chunk_size = min(chunk_size, remaining)
        chunk = bytes([random.randint(0, 255) for _ in range(current_chunk_size)])
        yield chunk
        remaining -= current_chunk_size

def calculate_sha256(data: bytes) -> str:
    """Calculate SHA256 hash of data."""
    return hashlib.sha256(data).hexdigest()

def create_test_tar_data(size: int, seed: int = 0) -> bytes:
    """Create actual tar file data of approximately the specified size."""
    import io
    
    # Create a temporary tar file in memory
    tar_buffer = io.BytesIO()
    
    with tarfile.open(fileobj=tar_buffer, mode='w') as tar:
        # Calculate how many files we need to reach the target size
        # Aim for files of around 1MB each to get close to target size
        file_size = min(1024 * 1024, size // 4)  # 1MB or size/4 if smaller
        num_files = max(1, size // file_size)
        
        for i in range(num_files):
            # Create deterministic file content based on seed and file index
            file_content = bytes([((seed + i + j) % 256) for j in range(file_size)])
            
            # Create a file info
            tarinfo = tarfile.TarInfo(name=f"test_file_{i}.dat")
            tarinfo.size = len(file_content)
            
            # Add file to tar
            tar.addfile(tarinfo, io.BytesIO(file_content))
    
    tar_data = tar_buffer.getvalue()
    tar_buffer.close()
    
    # If the tar file is smaller than requested size, pad it with additional files
    if len(tar_data) < size:
        remaining_size = size - len(tar_data)
        # Create one more file with the remaining size
        tar_buffer = io.BytesIO(tar_data)
        
        with tarfile.open(fileobj=tar_buffer, mode='a') as tar:
            file_content = bytes([((seed + 999 + j) % 256) for j in range(remaining_size // 2)])
            tarinfo = tarfile.TarInfo(name="final_file.dat")
            tarinfo.size = len(file_content)
            tar.addfile(tarinfo, io.BytesIO(file_content))
        
        tar_data = tar_buffer.getvalue()
        tar_buffer.close()
    
    # Truncate to exact size if needed (tar files can be truncated safely at block boundaries)
    if len(tar_data) > size:
        tar_data = tar_data[:size]
    
    return tar_data

@pytest.fixture
def test_data_chunks():
    """Generate test chunk metadata (data generated on demand) - 4 x 100MB chunks for end-to-end tests."""
    chunks = []
    for i, part_info in enumerate(REALISTIC_BOOTSTRAP_DATA["1756351996"]["bootstrap_parts"]):
        size = part_info["bytes"]
        
        # Pre-calculate hash for first 64KB to get deterministic hash
        # In real implementation, we'd serve actual content that matches the expected hash
        sample_data = bytes([i] * min(65536, size))  # Simple deterministic pattern
        actual_hash = calculate_sha256(sample_data)
        
        # Calculate the actual hash for the range this chunk represents in the master tar file
        chunk_start_offset = i * size
        
        chunks.append({
            "path": part_info["path"],
            "size": size,
            "seed": i,  # For generating data on demand
            "chunk_start_offset": chunk_start_offset,
            "actual_hash": actual_hash,  # Will be updated after master tar creation
            "expected_hash": part_info["sha256"],  # Will be updated to match actual
            "data": sample_data  # Add pre-generated data for tests that expect it
        })
    
    return chunks

@pytest.fixture
def small_test_data_chunks():
    """Generate smaller test chunk metadata for pipeline integration tests (3 chunks)."""
    # Use first 3 chunks from realistic data but with smaller sizes for faster testing
    chunks = []
    bootstrap_parts = REALISTIC_BOOTSTRAP_DATA["1756351996"]["bootstrap_parts"][:3]
    
    for i, part_info in enumerate(bootstrap_parts):
        # Use smaller chunk sizes for pipeline tests (100MB instead of 4GB)
        small_size = 100 * 1024 * 1024  # 100MB each
        
        sample_data = bytes([i] * min(65536, small_size))
        actual_hash = calculate_sha256(sample_data)
        
        # Calculate the actual hash for the range this chunk represents in the master tar file
        chunk_start_offset = i * small_size
        chunk_data_for_hash = b"placeholder"  # Will be updated after master tar is created
        
        chunks.append({
            "path": part_info["path"],
            "size": small_size,
            "seed": i,
            "chunk_start_offset": chunk_start_offset,
            "actual_hash": actual_hash,  # Will be updated after master tar creation
            "expected_hash": part_info["sha256"],  # Will be updated to match actual
            "data": sample_data  # Add pre-generated data for tests that expect it
        })
    
    return chunks

@pytest.fixture 
def temp_directory():
    """Provide a temporary directory for test output."""
    with tempfile.TemporaryDirectory() as temp_dir:
        yield Path(temp_dir)

class MockHTTPServer:
    """Mock HTTP server for testing downloads."""
    
    def __init__(self, chunks_data: List[Dict]):
        self.chunks_data = chunks_data
        self.request_log = []
        self.failure_patterns = {}  # path -> failure_type
        self.delay_patterns = {}    # path -> delay_seconds
        self.partial_failures = {}  # path -> list of byte ranges that should fail
        
        # Generate ONE continuous tar file that will be split across chunks
        self._master_tar_data = self._create_master_tar_file()
        
        # Update chunk hashes to match actual data
        self._update_chunk_hashes()
        
    def _create_master_tar_file(self) -> bytes:
        """Create one large tar file that will be split across all chunks."""
        import io
        
        # Calculate total size across all chunks
        total_size = sum(chunk['size'] for chunk in self.chunks_data)
        
        # Create a single large tar file with multiple files
        tar_buffer = io.BytesIO()
        
        with tarfile.open(fileobj=tar_buffer, mode='w') as tar:
            # Create enough files to fill most of the total size
            file_size = 218453  # ~213KB per file for reasonable tar overhead  
            num_files = max(16, (total_size * 8) // (file_size * 10))  # Ensure we fill most of the space with actual data
            
            for i in range(num_files):
                # Create deterministic file content
                file_content = bytes([(i + j) % 256 for j in range(file_size)])
                
                # Create a file info
                tarinfo = tarfile.TarInfo(name=f"test_file_{i}.dat")
                tarinfo.size = len(file_content)
                
                # Add file to tar
                tar.addfile(tarinfo, io.BytesIO(file_content))
        
        tar_data = tar_buffer.getvalue()
        tar_buffer.close()
        
        # Pad to match total expected size (tar files must be padded to 512-byte boundaries)
        if len(tar_data) < total_size:
            # Pad with zeros - tar files end with null blocks
            padding_needed = total_size - len(tar_data)
            # Ensure padding aligns to tar block boundaries (512 bytes)
            padding_blocks = (padding_needed + 511) // 512
            padding = b'\x00' * (padding_blocks * 512)
            tar_data += padding[:padding_needed]  # Truncate to exact size needed
        elif len(tar_data) > total_size:
            # Truncate to exact size, but ensure we don't break tar records
            # Find a safe truncation point at a 512-byte boundary
            safe_size = (total_size // 512) * 512
            if safe_size < total_size:
                # Add final padding to reach exact size
                tar_data = tar_data[:safe_size] + b'\x00' * (total_size - safe_size)
            else:
                tar_data = tar_data[:total_size]
        
        return tar_data
    
    def _update_chunk_hashes(self):
        """Update chunk hashes to match the actual tar data."""
        offset = 0
        for chunk in self.chunks_data:
            chunk_size = chunk['size']
            chunk_data = self._master_tar_data[offset:offset + chunk_size]
            actual_hash = calculate_sha256(chunk_data)
            
            # Update both actual and expected hash to match real data
            chunk['actual_hash'] = actual_hash
            chunk['expected_hash'] = actual_hash
            
            offset += chunk_size
        
    async def bootstrap_metadata_handler(self, request):
        """Handle bootstrap metadata requests."""
        self.request_log.append(('metadata', request.path, dict(request.headers)))
        
        # Generate bootstrap metadata dynamically based on our chunks data
        bootstrap_parts = []
        total_bytes = 0
        
        for chunk in self.chunks_data:
            bootstrap_parts.append({
                "path": chunk["path"],
                "sha256": chunk["expected_hash"],
                "bytes": chunk["size"]
            })
            total_bytes += chunk["size"]
        
        # Create bootstrap metadata in the same format as REALISTIC_BOOTSTRAP_DATA
        bootstrap_metadata = {
            "1756351996": {  # Use same timestamp for consistency
                "block_height": 1978185,
                "bootstrap": {
                    "path": "bootstraps/1756351996/flux_bootstrap_1756351996.tar.gz",
                    "sha256": "dd6a4ea870b2186a69304cb864b4ff05dece0ecf5d2dd0e3c8a0b03ded141137",
                    "bytes": total_bytes
                },
                "bootstrap_parts": bootstrap_parts
            }
        }
        
        return web.json_response(bootstrap_metadata)
    
    async def chunk_handler(self, request):
        """Handle chunk download requests."""
        path = request.match_info.get('path', '')
        self.request_log.append(('chunk', path, dict(request.headers)))
        
        # Find matching chunk data
        chunk_data = None
        for chunk in self.chunks_data:
            if chunk['path'] == path:
                chunk_data = chunk
                break
                
        if not chunk_data:
            return web.Response(status=404, text=f"Chunk {path} not found")
            
        # Simulate delays if configured
        if path in self.delay_patterns:
            await asyncio.sleep(self.delay_patterns[path])
            
        # Simulate failures if configured
        if path in self.failure_patterns:
            failure_type = self.failure_patterns[path]
            if failure_type == 'network_error':
                raise aiohttp.ClientError("Simulated network error")
            elif failure_type == 'timeout':
                await asyncio.sleep(30)  # Cause timeout
            elif failure_type == 'http_error':
                return web.Response(status=500, text="Internal server error")
                
        # Handle range requests and generate data on demand
        range_header = request.headers.get('Range')
        total_size = chunk_data['size']
        seed = chunk_data['seed']
        
        if range_header:
            # Parse range header: "bytes=start-end"
            range_match = range_header.replace('bytes=', '').split('-')
            start = int(range_match[0]) if range_match[0] else 0
            end = int(range_match[1]) if range_match[1] else total_size - 1
            
            # Check for partial failures in this range
            if path in self.partial_failures:
                for fail_start, fail_end in self.partial_failures[path]:
                    if not (end < fail_start or start > fail_end):
                        return web.Response(status=500, text="Partial failure")
            
            # Generate requested range data on demand
            range_size = end - start + 1
            response_data = self._generate_range_data(seed, start, range_size)
            headers = {
                'Content-Range': f'bytes {start}-{end}/{total_size}',
                'Content-Length': str(len(response_data))
            }
            return web.Response(body=response_data, status=206, headers=headers)
        else:
            # For full file requests, stream the data in chunks to avoid memory issues
            return web.StreamResponse(
                status=200,
                headers={'Content-Length': str(total_size)}
            )
    
    def _generate_range_data(self, seed: int, start_offset: int, size: int) -> bytes:
        """Generate deterministic tar data for a specific range from the master tar file."""
        # Calculate the absolute offset within the master tar file
        absolute_offset = 0
        
        # Find which chunk this request is for by looking at the seed
        chunk_index = seed
        if chunk_index < len(self.chunks_data):
            # Calculate absolute offset by summing sizes of previous chunks
            for i in range(chunk_index):
                absolute_offset += self.chunks_data[i]['size']
        
        absolute_offset += start_offset
        
        # Return slice of master tar data
        if absolute_offset + size <= len(self._master_tar_data):
            return self._master_tar_data[absolute_offset:absolute_offset + size]
        else:
            # Handle edge case where request goes beyond master data
            available_data = self._master_tar_data[absolute_offset:]
            if len(available_data) >= size:
                return available_data[:size]
            else:
                # Pad with zeros if needed
                padding = b'\x00' * (size - len(available_data))
                return available_data + padding

@pytest.fixture
async def mock_server(test_data_chunks) -> AsyncGenerator[Tuple[MockHTTPServer, str], None]:
    """Create a mock HTTP server for testing - uses realistic 9-chunk data."""
    server_instance = MockHTTPServer(test_data_chunks)
    
    app = web.Application()
    app.router.add_get('/bootstrap/metadata', server_instance.bootstrap_metadata_handler)
    app.router.add_get('/chunks/{path:.*}', server_instance.chunk_handler)
    
    # Find an unused port
    port = unused_port()
    server = TestServer(app, port=port)
    
    await server.start_server()
    base_url = f"http://localhost:{server.port}"
    
    try:
        yield server_instance, base_url
    finally:
        await server.close()

@pytest.fixture
async def small_mock_server(small_test_data_chunks) -> AsyncGenerator[Tuple[MockHTTPServer, str], None]:
    """Create a mock HTTP server for pipeline integration testing - uses smaller 3-chunk data."""
    server_instance = MockHTTPServer(small_test_data_chunks)
    
    app = web.Application()
    app.router.add_get('/bootstrap/metadata', server_instance.bootstrap_metadata_handler)
    app.router.add_get('/chunks/{path:.*}', server_instance.chunk_handler)
    
    # Find an unused port
    port = unused_port()
    server = TestServer(app, port=port)
    
    await server.start_server()
    base_url = f"http://localhost:{server.port}"
    
    try:
        yield server_instance, base_url
    finally:
        await server.close()

@pytest.fixture
def memory_limit_4gb():
    """Memory limit for tests (4GB as specified in requirements)."""
    return 4 * 1024 * 1024 * 1024

@pytest.fixture  
def memory_limit_small():
    """Memory limit for testing that allows 2x105MB chunks (250MB)."""
    return 250 * 1024 * 1024

@pytest.fixture
async def event_loop():
    """Create an event loop for async tests."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        yield loop
    finally:
        loop.close()

class IntegrationTestMetrics:
    """Collect metrics during integration tests."""
    
    def __init__(self):
        self.download_times = []
        self.memory_peaks = []
        self.retry_counts = []
        self.throughput_measurements = []
        self.error_counts = {}
        
    def record_download_time(self, duration: float):
        """Record a download completion time."""
        self.download_times.append(duration)
        
    def record_memory_peak(self, peak_bytes: int):
        """Record a memory usage peak."""
        self.memory_peaks.append(peak_bytes)
        
    def record_retry(self, chunk_id: str):
        """Record a retry attempt."""
        self.retry_counts.append(chunk_id)
        
    def record_throughput(self, bytes_per_second: float):
        """Record throughput measurement."""
        self.throughput_measurements.append(bytes_per_second)
        
    def record_error(self, error_type: str):
        """Record an error occurrence."""
        self.error_counts[error_type] = self.error_counts.get(error_type, 0) + 1
        
    def get_summary(self) -> Dict:
        """Get test metrics summary."""
        return {
            'avg_download_time': sum(self.download_times) / len(self.download_times) if self.download_times else 0,
            'max_memory_usage': max(self.memory_peaks) if self.memory_peaks else 0,
            'total_retries': len(self.retry_counts),
            'avg_throughput': sum(self.throughput_measurements) / len(self.throughput_measurements) if self.throughput_measurements else 0,
            'error_counts': self.error_counts.copy()
        }

@pytest.fixture
def integration_metrics():
    """Provide metrics collection for integration tests."""
    return IntegrationTestMetrics()


