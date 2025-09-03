"""Tests for metadata_parser module - parsing BootstrapInfo and creating chunk metadata."""

import pytest
from unittest.mock import MagicMock, patch
from typing import List, Dict, Any

# This will fail initially - following TDD
from metadata_parser import (
    MetadataParser, 
    ChunkMetadata, 
    SubChunkRange, 
    ParsedBootstrapData
)
from memory_monitor import MemoryMonitor


class TestMetadataParser:
    """Test suite for MetadataParser class."""

    @pytest.fixture
    def mock_memory_monitor(self):
        """Create a mock memory monitor."""
        monitor = MagicMock(spec=MemoryMonitor)
        monitor.can_allocate.return_value = True
        monitor.get_available_memory.return_value = 3 * 1024**3  # 3GB available
        return monitor

    @pytest.fixture
    def parser(self, mock_memory_monitor):
        """Create MetadataParser instance."""
        return MetadataParser(memory_monitor=mock_memory_monitor)

    @pytest.fixture
    def api_response_data(self):
        """Sample API response data structure."""
        return {
            "1735663726": {
                "files": [
                    {
                        "sha256": "a" * 64,
                        "path": "/fluxnode/bootstrap/chunk_0.tar.gz.part",
                        "size": 104857600  # 100MB
                    },
                    {
                        "sha256": "b" * 64,
                        "path": "/fluxnode/bootstrap/chunk_1.tar.gz.part",
                        "size": 104857600  # 100MB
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
    def bootstrap_info_data(self):
        """Sample BootstrapInfo structured data."""
        return {
            "block_height": 123456,
            "bootstrap": {
                "path": "/fluxnode/bootstrap/bootstrap.tar.gz",
                "sha256": "main" + "0" * 60,
                "bytes": 261928000
            },
            "bootstrap_parts": [
                {
                    "path": "/fluxnode/bootstrap/chunk_0.tar.gz.part",
                    "sha256": "a" * 64,
                    "bytes": 104857600
                },
                {
                    "path": "/fluxnode/bootstrap/chunk_1.tar.gz.part",
                    "sha256": "b" * 64,
                    "bytes": 104857600
                },
                {
                    "path": "/fluxnode/bootstrap/chunk_2.tar.gz.part",
                    "sha256": "c" * 64,
                    "bytes": 52428800
                }
            ]
        }

    @pytest.mark.unit
    def test_initialization(self, mock_memory_monitor):
        """Test MetadataParser initialization."""
        parser = MetadataParser(memory_monitor=mock_memory_monitor)
        
        assert parser.memory_monitor is mock_memory_monitor
        assert hasattr(parser, 'first_chunk_max_pieces')
        assert hasattr(parser, 'max_sub_chunk_size')

    @pytest.mark.unit
    def test_parse_api_response_success(self, parser, api_response_data):
        """Test successful parsing of API response format."""
        result = parser.parse_api_response(api_response_data)
        
        assert isinstance(result, ParsedBootstrapData)
        assert result.timestamp == 1735663726
        assert result.total_size == 262144000  # 100MB + 100MB + 50MB actual
        assert result.chunk_count == 3
        assert len(result.files) == 3
        
        # Check first file
        first_file = result.files[0]
        assert first_file.sha256 == "a" * 64
        assert first_file.path == "/fluxnode/bootstrap/chunk_0.tar.gz.part"
        assert first_file.size == 104857600

    @pytest.mark.unit
    def test_parse_api_response_latest_timestamp(self, parser):
        """Test parsing selects latest timestamp when multiple exist."""
        api_data = {
            "1735663700": {
                "files": [{"sha256": "old" * 16, "path": "/old", "size": 1000}],
                "totalSize": 1000,
                "chunkCount": 1,
                "timestamp": 1735663700
            },
            "1735663726": {
                "files": [{"sha256": "d" * 64, "path": "/new", "size": 2000}],
                "totalSize": 2000,
                "chunkCount": 1,
                "timestamp": 1735663726
            }
        }
        
        result = parser.parse_api_response(api_data)
        assert result.timestamp == 1735663726
        assert result.files[0].sha256 == "d" * 64

    @pytest.mark.unit
    def test_parse_api_response_invalid_sha256(self, parser):
        """Test handling of invalid SHA256 hashes."""
        api_data = {
            "1735663726": {
                "files": [
                    {
                        "sha256": "invalid_hash",  # Invalid length
                        "path": "/test",
                        "size": 1000
                    }
                ],
                "totalSize": 1000,
                "chunkCount": 1,
                "timestamp": 1735663726
            }
        }
        
        with pytest.raises(ValueError, match="Invalid SHA256 hash"):
            parser.parse_api_response(api_data)

    @pytest.mark.unit
    def test_parse_api_response_missing_fields(self, parser):
        """Test handling of missing required fields."""
        api_data = {
            "1735663726": {
                "files": [
                    {
                        # Missing sha256 field
                        "path": "/test",
                        "size": 1000
                    }
                ]
            }
        }
        
        with pytest.raises((KeyError, ValueError)):
            parser.parse_api_response(api_data)

    @pytest.mark.unit
    def test_parse_bootstrap_info_success(self, parser, bootstrap_info_data):
        """Test successful parsing of BootstrapInfo format."""
        result = parser.parse_bootstrap_info(bootstrap_info_data)
        
        assert isinstance(result, ParsedBootstrapData)
        assert result.block_height == 123456
        assert result.total_size == 262144000  # 100MB + 100MB + 50MB actual
        assert len(result.files) == 3
        
        # Should use bootstrap_parts, not the main bootstrap file
        assert all(f.path.endswith('.part') for f in result.files)

    @pytest.mark.unit
    def test_get_chunk_metadata_basic(self, parser, api_response_data):
        """Test basic chunk metadata generation."""
        parsed_data = parser.parse_api_response(api_response_data)
        chunks = parser.get_chunk_metadata(parsed_data)
        
        assert len(chunks) == 3
        
        # Check first chunk (should be marked as priority)
        first_chunk = chunks[0]
        assert isinstance(first_chunk, ChunkMetadata)
        assert first_chunk.sequence_number == 0
        assert first_chunk.is_first_chunk is True
        assert first_chunk.path == "/fluxnode/bootstrap/chunk_0.tar.gz.part"
        assert first_chunk.expected_sha256 == "a" * 64
        assert first_chunk.size == 104857600
        assert first_chunk.priority_level > chunks[1].priority_level

    @pytest.mark.unit
    def test_get_chunk_metadata_ordering(self, parser, api_response_data):
        """Test chunk metadata maintains correct ordering."""
        parsed_data = parser.parse_api_response(api_response_data)
        chunks = parser.get_chunk_metadata(parsed_data)
        
        # Should be ordered by sequence number
        for i, chunk in enumerate(chunks):
            assert chunk.sequence_number == i
        
        # First chunk should have highest priority
        priorities = [chunk.priority_level for chunk in chunks]
        assert priorities[0] == max(priorities)

    @pytest.mark.unit
    def test_calculate_sub_chunks_first_chunk(self, parser, mock_memory_monitor):
        """Test sub-chunk calculation for first chunk (high priority)."""
        chunk_metadata = ChunkMetadata(
            sequence_number=0,
            path="/test/chunk_0.part",
            expected_sha256="a" * 64,
            size=104857600,  # 100MB
            is_first_chunk=True,
            priority_level=10
        )
        
        sub_chunks = parser.calculate_sub_chunks(chunk_metadata, priority_level=10)
        
        assert len(sub_chunks) > 1  # Should be split into smaller pieces
        
        # Check that sub-chunks are smaller for first chunk
        for sub_chunk in sub_chunks:
            assert isinstance(sub_chunk, SubChunkRange)
            assert sub_chunk.size <= 2 * 1024**2  # Max 2MB for first chunk pieces
            assert sub_chunk.start_byte >= 0
            assert sub_chunk.end_byte <= chunk_metadata.size
            assert sub_chunk.parent_chunk_id == 0

    @pytest.mark.unit
    def test_calculate_sub_chunks_regular_chunk(self, parser, mock_memory_monitor):
        """Test sub-chunk calculation for regular chunks (lower priority)."""
        chunk_metadata = ChunkMetadata(
            sequence_number=1,
            path="/test/chunk_1.part",
            expected_sha256="b" * 64,
            size=104857600,  # 100MB
            is_first_chunk=False,
            priority_level=5
        )
        
        sub_chunks = parser.calculate_sub_chunks(chunk_metadata, priority_level=5)
        
        # Regular chunks can be larger pieces
        for sub_chunk in sub_chunks:
            assert sub_chunk.size <= 50 * 1024**2  # Max 50MB for regular chunks

    @pytest.mark.unit
    def test_calculate_sub_chunks_memory_pressure(self, parser, mock_memory_monitor):
        """Test sub-chunk calculation adjusts to memory pressure."""
        # Simulate low available memory
        mock_memory_monitor.get_available_memory.return_value = 100 * 1024**2  # 100MB
        
        chunk_metadata = ChunkMetadata(
            sequence_number=0,
            path="/test/chunk_0.part",
            expected_sha256="a" * 64,
            size=104857600,  # 100MB
            is_first_chunk=True,
            priority_level=10
        )
        
        sub_chunks = parser.calculate_sub_chunks(chunk_metadata, priority_level=10)
        
        # Should create smaller sub-chunks due to memory pressure
        for sub_chunk in sub_chunks:
            # Should be much smaller than normal due to low memory
            assert sub_chunk.size <= 10 * 1024**2  # Max 10MB pieces

    @pytest.mark.unit
    def test_calculate_sub_chunks_boundary_alignment(self, parser, mock_memory_monitor):
        """Test sub-chunk boundaries are properly aligned."""
        chunk_metadata = ChunkMetadata(
            sequence_number=0,
            path="/test/chunk_0.part",
            expected_sha256="a" * 64,
            size=1048576,  # Exactly 1MB
            is_first_chunk=True,
            priority_level=10
        )
        
        sub_chunks = parser.calculate_sub_chunks(chunk_metadata, priority_level=10)
        
        # Verify no gaps or overlaps
        sorted_chunks = sorted(sub_chunks, key=lambda x: x.start_byte)
        
        for i in range(len(sorted_chunks) - 1):
            current = sorted_chunks[i]
            next_chunk = sorted_chunks[i + 1]
            
            # No gap between chunks
            assert current.end_byte + 1 == next_chunk.start_byte
            
        # First chunk starts at 0
        assert sorted_chunks[0].start_byte == 0
        
        # Last chunk ends at total size - 1
        assert sorted_chunks[-1].end_byte == chunk_metadata.size - 1

    @pytest.mark.unit
    def test_validate_chunk_metadata(self, parser):
        """Test chunk metadata validation."""
        valid_chunks = [
            ChunkMetadata(
                sequence_number=0,
                path="/test/chunk_0.part",
                expected_sha256="a" * 64,
                size=1000,
                is_first_chunk=True,
                priority_level=10
            ),
            ChunkMetadata(
                sequence_number=1,
                path="/test/chunk_1.part",
                expected_sha256="b" * 64,
                size=1000,
                is_first_chunk=False,
                priority_level=5
            )
        ]
        
        # Should pass validation
        assert parser.validate_chunk_metadata(valid_chunks) is True

    @pytest.mark.unit
    def test_validate_chunk_metadata_duplicate_sequence(self, parser):
        """Test validation fails with duplicate sequence numbers."""
        invalid_chunks = [
            ChunkMetadata(
                sequence_number=0,
                path="/test/chunk_0.part",
                expected_sha256="a" * 64,
                size=1000,
                is_first_chunk=True,
                priority_level=10
            ),
            ChunkMetadata(
                sequence_number=0,  # Duplicate!
                path="/test/chunk_1.part",
                expected_sha256="b" * 64,
                size=1000,
                is_first_chunk=False,
                priority_level=5
            )
        ]
        
        with pytest.raises(ValueError, match="Duplicate sequence number"):
            parser.validate_chunk_metadata(invalid_chunks)

    @pytest.mark.unit
    def test_validate_chunk_metadata_missing_first_chunk(self, parser):
        """Test validation fails when no first chunk is marked."""
        invalid_chunks = [
            ChunkMetadata(
                sequence_number=0,
                path="/test/chunk_0.part",
                expected_sha256="a" * 64,
                size=1000,
                is_first_chunk=False,  # Should be True!
                priority_level=10
            )
        ]
        
        with pytest.raises(ValueError, match="Expected exactly one first chunk, found 0"):
            parser.validate_chunk_metadata(invalid_chunks)

    @pytest.mark.unit
    def test_get_total_download_size(self, parser, api_response_data):
        """Test total download size calculation."""
        parsed_data = parser.parse_api_response(api_response_data)
        total_size = parser.get_total_download_size(parsed_data)
        
        assert total_size == 262144000  # Sum of all chunk sizes

    @pytest.mark.unit
    def test_memory_estimation(self, parser, api_response_data):
        """Test memory usage estimation for download."""
        parsed_data = parser.parse_api_response(api_response_data)
        chunks = parser.get_chunk_metadata(parsed_data)
        
        memory_estimate = parser.estimate_memory_usage(chunks)
        
        # Should include buffer space, verification space, etc.
        assert memory_estimate > 0
        assert memory_estimate < 4 * 1024**3  # Should be under 4GB limit

    @pytest.mark.unit
    def test_memory_estimation_with_pressure(self, parser, api_response_data, mock_memory_monitor):
        """Test memory estimation considers current memory pressure."""
        # Simulate high memory usage
        mock_memory_monitor.get_available_memory.return_value = 500 * 1024**2  # 500MB
        
        parsed_data = parser.parse_api_response(api_response_data)
        chunks = parser.get_chunk_metadata(parsed_data)
        
        memory_estimate = parser.estimate_memory_usage(chunks)
        
        # Should be more conservative with memory estimation
        assert memory_estimate <= 500 * 1024**2

    @pytest.mark.unit
    def test_get_download_plan(self, parser, api_response_data):
        """Test complete download plan generation."""
        parsed_data = parser.parse_api_response(api_response_data)
        download_plan = parser.get_download_plan(parsed_data)
        
        assert hasattr(download_plan, 'chunks')
        assert hasattr(download_plan, 'total_size')
        assert hasattr(download_plan, 'estimated_memory_usage')
        assert hasattr(download_plan, 'first_chunk_sub_chunks')
        
        # First chunk should have sub-chunks for prioritization
        assert len(download_plan.first_chunk_sub_chunks) > 1

    @pytest.mark.unit
    def test_configuration_validation(self, mock_memory_monitor):
        """Test parser configuration validation."""
        # Test with invalid configuration
        with pytest.raises(ValueError):
            MetadataParser(
                memory_monitor=mock_memory_monitor,
                first_chunk_max_pieces=0  # Invalid
            )
        
        with pytest.raises(ValueError):
            MetadataParser(
                memory_monitor=mock_memory_monitor,
                max_sub_chunk_size=0  # Invalid
            )

    @pytest.mark.unit
    def test_file_extension_handling(self, parser):
        """Test handling of different file extensions."""
        api_data = {
            "1735663726": {
                "files": [
                    {
                        "sha256": "a" * 64,
                        "path": "/test/file.tar.gz.part",
                        "size": 1000
                    },
                    {
                        "sha256": "b" * 64,
                        "path": "/test/file.part",  # Different extension
                        "size": 1000
                    }
                ],
                "totalSize": 2000,
                "chunkCount": 2,
                "timestamp": 1735663726
            }
        }
        
        parsed_data = parser.parse_api_response(api_data)
        chunks = parser.get_chunk_metadata(parsed_data)
        
        # Should handle both extensions correctly
        assert len(chunks) == 2
        assert chunks[0].path.endswith('.part')
        assert chunks[1].path.endswith('.part')