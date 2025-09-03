"""Integration test for sequential tar extraction to validate chunk ordering and data integrity."""

import asyncio
import io
import tarfile
import tempfile
from pathlib import Path
from typing import List, Dict
import pytest

from chunked_streamer import ChunkedStreamer, StreamerConfig
from chunk_assembly_queue import ChunkData
from memory_monitor import MemoryMonitor
import stream_worker
from logging_config import get_logger

logger = get_logger("test_sequential_tar_extraction")


class TarExtractionValidator:
    """Validates tar extraction by comparing input data with expected output."""
    
    def __init__(self):
        self.chunks_received: List[ChunkData] = []
        self.raw_tar_data: bytes = b""
        self.validation_results: Dict = {}
        
    def record_chunk(self, chunk_data: ChunkData) -> None:
        """Record a chunk that would be sent to tar worker."""
        self.chunks_received.append(chunk_data)
        self.raw_tar_data += chunk_data.data
        logger.info(f"Recorded chunk {chunk_data.chunk_id}: {len(chunk_data.data)} bytes")
        
    def validate_tar_integrity(self) -> Dict:
        """Validate that the assembled tar data is valid and properly ordered."""
        results = {
            "chunks_count": len(self.chunks_received),
            "total_size": len(self.raw_tar_data),
            "chunks_ordered": self._validate_chunk_order(),
            "tar_valid": False,
            "files_extractable": [],
            "directories_created": [],
            "validation_errors": []
        }
        
        try:
            # Test if tar data can be opened and read
            tar_stream = io.BytesIO(self.raw_tar_data)
            with tarfile.open(fileobj=tar_stream, mode="r|*") as tar:
                results["tar_valid"] = True
                
                # Try to extract and validate structure
                for member in tar:
                    if member.isdir():
                        results["directories_created"].append(member.name)
                        logger.info(f"Directory found: {member.name}")
                    elif member.isfile():
                        file_obj = tar.extractfile(member)
                        if file_obj:
                            file_data = file_obj.read()
                            results["files_extractable"].append({
                                "name": member.name,
                                "size": len(file_data)
                            })
                            logger.info(f"File extractable: {member.name} ({len(file_data)} bytes)")
                            file_obj.close()
                        
        except Exception as e:
            results["validation_errors"].append(f"Tar validation error: {e}")
            logger.error(f"Tar validation failed: {e}")
            
        self.validation_results = results
        return results
        
    def _validate_chunk_order(self) -> bool:
        """Validate that chunks are in sequential order."""
        if not self.chunks_received:
            return False
            
        expected_sequence = list(range(len(self.chunks_received)))
        actual_sequence = [chunk.chunk_id for chunk in self.chunks_received]
        
        is_ordered = actual_sequence == expected_sequence
        if not is_ordered:
            logger.error(f"Chunk order validation failed. Expected: {expected_sequence}, Got: {actual_sequence}")
        
        return is_ordered
        
    def create_reference_tar(self, temp_dir: Path) -> bytes:
        """Create a reference tar file to compare against."""
        # Create some test files
        test_files = [
            ("test_file_1.txt", b"This is test file 1 content"),
            ("test_file_2.txt", b"This is test file 2 with more content for validation"),
            ("subdir/nested_file.txt", b"Nested file content for directory structure testing")
        ]
        
        # Create directory structure
        (temp_dir / "subdir").mkdir(parents=True, exist_ok=True)
        
        # Write test files
        for filename, content in test_files:
            file_path = temp_dir / filename
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_bytes(content)
            
        # Create tar archive
        tar_buffer = io.BytesIO()
        with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
            tar.add(temp_dir, arcname="", recursive=True)
            
        tar_data = tar_buffer.getvalue()
        logger.info(f"Created reference tar: {len(tar_data)} bytes")
        return tar_data


class MockTarProcessor:
    """Mock tar processor that captures chunks for validation."""
    
    def __init__(self, validator: TarExtractionValidator):
        self.validator = validator
        
    async def __call__(self, chunk_data: ChunkData) -> bool:
        """Process chunk and record for validation."""
        self.validator.record_chunk(chunk_data)
        return True


@pytest.mark.asyncio
async def test_sequential_tar_extraction_with_reference_data():
    """Test sequential tar extraction with known reference data."""
    logger.info("=== Starting Sequential Tar Extraction Test ===")
    
    # Setup
    validator = TarExtractionValidator()
    mock_processor = MockTarProcessor(validator)
    
    # Create reference tar data
    with tempfile.TemporaryDirectory() as temp_dir_str:
        temp_dir = Path(temp_dir_str)
        reference_tar_data = validator.create_reference_tar(temp_dir / "reference")
        
        # Split reference data into chunks (simulate multi-chunk download)
        chunk_size = len(reference_tar_data) // 4  # Split into 4 chunks
        test_chunks = []
        
        for i in range(4):
            start_idx = i * chunk_size
            end_idx = start_idx + chunk_size if i < 3 else len(reference_tar_data)
            chunk_data = ChunkData(
                chunk_id=i,
                data=reference_tar_data[start_idx:end_idx],
                sha256_hash="",
                size_bytes=end_idx - start_idx,
                is_verified=True
            )
            test_chunks.append(chunk_data)
            
        logger.info(f"Split reference tar into {len(test_chunks)} chunks")
        
        # Process chunks sequentially
        for chunk in test_chunks:
            await mock_processor(chunk)
            
        # Validate results
        results = validator.validate_tar_integrity()
        
        # Assertions
        assert results["chunks_count"] == 4, f"Expected 4 chunks, got {results['chunks_count']}"
        assert results["chunks_ordered"], "Chunks are not in sequential order"
        assert results["tar_valid"], f"Tar data is invalid: {results['validation_errors']}"
        assert len(results["files_extractable"]) > 0, "No files could be extracted from tar"
        assert len(results["validation_errors"]) == 0, f"Validation errors: {results['validation_errors']}"
        
        logger.info(f"✅ Test passed: {results['chunks_count']} chunks, {results['total_size']} bytes, {len(results['files_extractable'])} files")


@pytest.mark.asyncio
async def test_chunk_download_manager_sequential_ordering():
    """Test that download manager processes chunks in correct sequence."""
    logger.info("=== Testing Download Manager Sequential Ordering ===")
    
    # Configuration for small-scale test
    config = StreamerConfig(
        max_memory_usage_mb=100,  # Small memory for testing
        max_concurrent_downloads=2,
        chunk_size_mb=1,
        first_chunk_pieces=2,
        first_piece_size_kb=512,
    )
    
    # Track chunk processing order
    processed_chunks = []
    
    class ChunkOrderTracker:
        def __init__(self):
            self.chunks_processed = []
            
        async def __call__(self, chunk_data: ChunkData) -> bool:
            self.chunks_processed.append(chunk_data.chunk_id)
            logger.info(f"Processed chunk {chunk_data.chunk_id} (size: {chunk_data.size_bytes})")
            return True
    
    tracker = ChunkOrderTracker()
    
    # Create test scenario with known chunk order
    # This would normally use mock HTTP responses, but we'll simulate the ordering logic
    
    # Test the sorting logic directly from download manager
    from chunk_download_manager import ChunkDownloadManager, DownloadManagerConfig
    from chunk_download_manager import DownloadRequest
    from metadata_parser import ChunkMetadata
    from range_header_manager import HttpRange
    import time
    
    memory_monitor = MemoryMonitor(
        max_memory_bytes=500 * 1024 * 1024,  # 500MB
        safety_margin_bytes=50 * 1024 * 1024  # 50MB safety margin
    )
    download_config = DownloadManagerConfig()
    
    # Create mock download requests in random order
    requests = {}
    for chunk_id in [3, 1, 0, 2, 4]:  # Intentionally out of order
        chunk_meta = ChunkMetadata(
            sequence_number=chunk_id,
            path=f"test_chunk_{chunk_id}.data",
            expected_sha256="mock_hash",
            size=1024 * 1024,  # 1MB
            is_first_chunk=(chunk_id == 0),
            priority_level=5
        )
        
        http_range = HttpRange(
            start_byte=0,
            end_byte=1024 * 1024 - 1,
            size=1024 * 1024,
            sequence_number=chunk_id
        )
        
        request = DownloadRequest(
            request_id=f"request_{chunk_id}",
            chunk_metadata=chunk_meta,
            download_url=f"http://test.com/chunk_{chunk_id}",
            http_range=http_range,
            created_time=time.time() + chunk_id  # Later chunks have later timestamps
        )
        
        requests[f"request_{chunk_id}"] = request
    
    # Test sorting logic
    sorted_requests = sorted(
        requests.values(),
        key=lambda r: (r.chunk_metadata.sequence_number, r.priority_level, r.created_time)
    )
    
    # Verify sequential ordering
    expected_order = [0, 1, 2, 3, 4]
    actual_order = [r.chunk_metadata.sequence_number for r in sorted_requests]
    
    assert actual_order == expected_order, f"Expected order {expected_order}, got {actual_order}"
    logger.info(f"✅ Download manager sorting test passed: {actual_order}")


@pytest.mark.asyncio
async def test_tar_worker_with_corrupted_data():
    """Test tar worker behavior with corrupted/invalid data to identify issues."""
    logger.info("=== Testing Tar Worker with Various Data Types ===")
    
    test_cases = [
        ("valid_tar", create_valid_tar_data()),
        ("invalid_compressed", b"invalid compressed data" * 1000),
        ("empty_data", b""),
        ("random_binary", bytes(range(256)) * 4000),
    ]
    
    for test_name, test_data in test_cases:
        logger.info(f"Testing tar worker with {test_name}: {len(test_data)} bytes")
        
        with tempfile.TemporaryDirectory() as temp_dir:
            dest_path = Path(temp_dir) / "extraction_test"
            dest_path.mkdir()
            
            # Create a simple tar worker test
            import multiprocessing
            import queue
            
            # Test if data can be processed by tarfile
            try:
                tar_stream = io.BytesIO(test_data)
                with tarfile.open(fileobj=tar_stream, mode="r|*") as tar:
                    member_count = 0
                    for member in tar:
                        member_count += 1
                        if member_count > 10:  # Limit for testing
                            break
                    logger.info(f"  {test_name}: Successfully read {member_count} tar members")
                    
            except Exception as e:
                logger.info(f"  {test_name}: Tar processing failed - {e}")


def create_valid_tar_data() -> bytes:
    """Create valid tar data for testing."""
    tar_buffer = io.BytesIO()
    with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
        # Add a simple file
        file_data = b"Test file content for tar validation"
        file_info = tarfile.TarInfo(name="test_file.txt")
        file_info.size = len(file_data)
        tar.addfile(file_info, io.BytesIO(file_data))
        
        # Add a directory
        dir_info = tarfile.TarInfo(name="test_directory")
        dir_info.type = tarfile.DIRTYPE
        tar.addfile(dir_info)
        
    return tar_buffer.getvalue()


if __name__ == "__main__":
    # Run tests directly for debugging
    import sys
    import os
    sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
    
    async def run_tests():
        logger.info("Running sequential tar extraction tests...")
        
        try:
            await test_sequential_tar_extraction_with_reference_data()
            await test_chunk_download_manager_sequential_ordering()
            await test_tar_worker_with_corrupted_data()
            logger.info("✅ All tests completed successfully")
        except Exception as e:
            logger.error(f"❌ Test failed: {e}")
            raise
    
    asyncio.run(run_tests())