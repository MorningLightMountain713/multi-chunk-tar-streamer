"""Common test fixtures and configuration for chunked download tests."""

import asyncio
import multiprocessing as mp
import pytest
from pathlib import Path
from typing import Generator, AsyncGenerator
from unittest.mock import MagicMock, AsyncMock, patch
import tempfile
import shutil


@pytest.fixture
def event_loop():
    """Create an instance of the default event loop for each test case."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture
async def mock_session():
    """Create a mock aiohttp ClientSession."""
    session = AsyncMock()
    session.get = AsyncMock()
    session.post = AsyncMock()
    session.close = AsyncMock()
    return session


@pytest.fixture
def temp_dir():
    """Create a temporary directory for test file operations."""
    temp_path = Path(tempfile.mkdtemp())
    yield temp_path
    # Cleanup
    if temp_path.exists():
        shutil.rmtree(temp_path)


@pytest.fixture
def mock_queue():
    """Create a mock multiprocessing Queue."""
    queue = MagicMock()
    queue.qsize.return_value = 0
    queue.put = MagicMock()
    queue.get = MagicMock()
    queue.empty.return_value = True
    queue.close = MagicMock()
    return queue


@pytest.fixture
def mock_mp_event():
    """Create a mock multiprocessing Event."""
    event = MagicMock()
    event.is_set.return_value = False
    event.set = MagicMock()
    event.clear = MagicMock()
    return event


@pytest.fixture
def sample_bootstrap_metadata():
    """Sample BootstrapInfo metadata for testing."""
    return {
        "1735663726": {
            "files": [
                {
                    "sha256": "a" * 64,  # Valid 64-char hex hash
                    "path": "/fluxnode/bootstrap/chunk_0.tar.gz.part",
                    "size": 104857600  # 100MB
                },
                {
                    "sha256": "b" * 64,
                    "path": "/fluxnode/bootstrap/chunk_1.tar.gz.part",
                    "size": 104857600
                },
                {
                    "sha256": "c" * 64,
                    "path": "/fluxnode/bootstrap/chunk_2.tar.gz.part",
                    "size": 52428800  # 50MB
                }
            ],
            "totalSize": 261928000,
            "chunkCount": 3,
            "timestamp": 1735663726
        }
    }


@pytest.fixture
def sample_chunk_data():
    """Generate sample chunk data for testing."""
    def _generate(size: int = 1024) -> bytes:
        """Generate random bytes of specified size."""
        return b'X' * size
    return _generate


@pytest.fixture
def mock_memory_value():
    """Create a mock multiprocessing.Value for memory tracking."""
    with patch('multiprocessing.Value') as mock_value:
        instance = MagicMock()
        instance.value = 0
        mock_value.return_value = instance
        yield instance


@pytest.fixture
def mock_process_pool():
    """Create a mock ProcessPoolExecutor."""
    pool = MagicMock()
    pool.submit = MagicMock()
    pool.shutdown = MagicMock()
    pool.map = MagicMock()
    return pool


@pytest.fixture
async def mock_http_response():
    """Create a mock HTTP response with streaming content."""
    response = AsyncMock()
    response.status = 200
    response.headers = {"Content-Length": "1024"}
    
    # Mock content.iter_chunked
    async def mock_iter_chunked(chunk_size):
        yield b'X' * chunk_size
    
    response.content.iter_chunked = mock_iter_chunked
    return response


@pytest.fixture
def memory_limits():
    """Standard memory limit configurations for testing."""
    return {
        "max_memory_bytes": 4 * 1024**3,  # 4GB
        "safety_margin_bytes": 200 * 1024**2,  # 200MB
        "warning_threshold": 0.8,
        "critical_threshold": 0.9,
        "emergency_threshold": 0.95
    }


@pytest.fixture
def retry_config():
    """Standard retry configuration for testing."""
    return {
        "max_retries": 3,
        "base_delay": 1.0,
        "max_delay": 60.0,
        "backoff_factor": 2.0
    }


@pytest.fixture
def chunk_config():
    """Standard chunk configuration for testing."""
    return {
        "first_chunk_piece_size": 1024**2,  # 1MB
        "regular_chunk_max_size": 100 * 1024**2,  # 100MB
        "max_concurrent_chunks": 8,
        "connection_pool_size": 16
    }


@pytest.fixture(autouse=True)
async def mock_asyncio_sleep(request):
    """Mock asyncio.sleep for unit tests only - integration tests use real timing."""
    
    # Skip mocking for integration tests
    if 'integration' in request.fspath.basename or 'integration' in str(request.fspath):
        yield None
        return
    
    # Check if the test is marked to use real timing
    if hasattr(request, 'param') and request.param == 'real_timing':
        yield None
        return
        
    # Check for markers that indicate real timing is needed
    if request.node.get_closest_marker('real_timing'):
        yield None
        return
    
    # Store the original sleep function to avoid recursion
    original_sleep = asyncio.sleep
    
    async def instant_sleep(delay: float = 0) -> None:
        """Instant sleep replacement that doesn't actually wait."""
        # Allow minimal yielding to the event loop for cooperative multitasking
        await original_sleep(0)
    
    with patch('asyncio.sleep', side_effect=instant_sleep) as mock_sleep:
        yield mock_sleep


@pytest.fixture
def mock_asyncio_sleep_with_delay():
    """Alternative sleep mock that preserves relative timing but runs much faster."""
    
    async def fast_sleep(delay: float = 0) -> None:
        """Fast sleep that preserves timing relationships but runs 100x faster."""
        if delay > 0:
            # Scale down delays by 100x, minimum 0.001s to preserve ordering
            actual_delay = max(0.001, delay / 100.0)
            await asyncio.sleep(actual_delay)
        else:
            await asyncio.sleep(0)
    
    return patch('asyncio.sleep', side_effect=fast_sleep)


@pytest.fixture 
def no_sleep_mocking():
    """Disable sleep mocking for tests that need real timing."""
    # This is a marker fixture - tests can use it to indicate they need real sleep
    # The autouse fixture above can check for this marker
    pass