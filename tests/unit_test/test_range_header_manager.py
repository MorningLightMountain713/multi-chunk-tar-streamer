"""Tests for range_header_manager module - HTTP range request handling."""

import pytest
from unittest.mock import MagicMock
from typing import List, Dict, Any

# This will fail initially - following TDD
from range_header_manager import (
    RangeHeaderManager,
    HttpRange,
    RangeRequest,
    RangeCalculationResult
)
from memory_monitor import MemoryMonitor


class TestRangeHeaderManager:
    """Test suite for RangeHeaderManager class."""

    @pytest.fixture
    def mock_memory_monitor(self):
        """Create a mock memory monitor."""
        monitor = MagicMock(spec=MemoryMonitor)
        monitor.can_allocate.return_value = True
        monitor.get_available_memory.return_value = 2 * 1024**3  # 2GB available
        monitor.get_pressure_level.return_value = "normal"
        return monitor

    @pytest.fixture
    def range_manager(self, mock_memory_monitor):
        """Create RangeHeaderManager instance."""
        return RangeHeaderManager(memory_monitor=mock_memory_monitor)

    @pytest.mark.unit
    def test_initialization(self, mock_memory_monitor):
        """Test RangeHeaderManager initialization."""
        manager = RangeHeaderManager(memory_monitor=mock_memory_monitor)
        
        assert manager.memory_monitor is mock_memory_monitor
        assert hasattr(manager, 'default_range_size')
        assert hasattr(manager, 'first_chunk_range_size')
        assert hasattr(manager, 'max_ranges_per_chunk')

    @pytest.mark.unit
    def test_initialization_with_custom_params(self, mock_memory_monitor):
        """Test initialization with custom parameters."""
        manager = RangeHeaderManager(
            memory_monitor=mock_memory_monitor,
            default_range_size=10 * 1024**2,  # 10MB
            first_chunk_range_size=512 * 1024,  # 512KB
            max_ranges_per_chunk=100
        )
        
        assert manager.default_range_size == 10 * 1024**2
        assert manager.first_chunk_range_size == 512 * 1024
        assert manager.max_ranges_per_chunk == 100

    @pytest.mark.unit
    def test_initialization_validation(self, mock_memory_monitor):
        """Test initialization parameter validation."""
        # Invalid default_range_size
        with pytest.raises(ValueError, match="default_range_size must be > 0"):
            RangeHeaderManager(
                memory_monitor=mock_memory_monitor,
                default_range_size=0
            )
        
        # Invalid first_chunk_range_size
        with pytest.raises(ValueError, match="first_chunk_range_size must be > 0"):
            RangeHeaderManager(
                memory_monitor=mock_memory_monitor,
                first_chunk_range_size=0
            )
        
        # Invalid max_ranges_per_chunk
        with pytest.raises(ValueError, match="max_ranges_per_chunk must be > 0"):
            RangeHeaderManager(
                memory_monitor=mock_memory_monitor,
                max_ranges_per_chunk=0
            )

    @pytest.mark.unit
    def test_calculate_ranges_basic(self, range_manager):
        """Test basic range calculation."""
        file_size = 100 * 1024**2  # 100MB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=False,
            priority_level=5
        )
        
        assert isinstance(result, RangeCalculationResult)
        assert len(result.ranges) > 0
        
        # Check that ranges cover entire file
        total_covered = sum(r.size for r in result.ranges)
        assert total_covered == file_size
        
        # Check that ranges are sequential and non-overlapping
        sorted_ranges = sorted(result.ranges, key=lambda r: r.start_byte)
        for i in range(len(sorted_ranges) - 1):
            current = sorted_ranges[i]
            next_range = sorted_ranges[i + 1]
            assert current.end_byte + 1 == next_range.start_byte

    @pytest.mark.unit
    def test_calculate_ranges_first_chunk(self, range_manager):
        """Test range calculation for first chunk (smaller pieces)."""
        file_size = 100 * 1024**2  # 100MB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=True,
            priority_level=10
        )
        
        # First chunk should have more ranges (smaller pieces)
        assert len(result.ranges) > 20  # Expect many small pieces
        
        # Each range should be relatively small for first chunk
        for range_obj in result.ranges:
            assert range_obj.size <= 2 * 1024**2  # Max 2MB per piece for first chunk

    @pytest.mark.unit
    def test_calculate_ranges_regular_chunk(self, range_manager):
        """Test range calculation for regular chunks (larger pieces)."""
        file_size = 100 * 1024**2  # 100MB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=False,
            priority_level=5
        )
        
        # Regular chunks should have fewer, larger ranges
        assert len(result.ranges) <= 10  # Fewer pieces
        
        # Each range can be larger for regular chunks
        for range_obj in result.ranges:
            assert range_obj.size >= 5 * 1024**2  # Min 5MB per piece for regular chunks

    @pytest.mark.unit
    def test_calculate_ranges_memory_pressure(self, range_manager, mock_memory_monitor):
        """Test range calculation adjusts to memory pressure."""
        # Simulate low available memory
        mock_memory_monitor.get_available_memory.return_value = 100 * 1024**2  # 100MB
        mock_memory_monitor.get_pressure_level.return_value = "critical"
        
        file_size = 100 * 1024**2  # 100MB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=False,
            priority_level=5
        )
        
        # Should create more, smaller ranges due to memory pressure
        assert len(result.ranges) > 10
        for range_obj in result.ranges:
            # Should be smaller than normal due to memory pressure
            assert range_obj.size <= 10 * 1024**2  # Max 10MB pieces

    @pytest.mark.unit
    def test_calculate_ranges_small_file(self, range_manager):
        """Test range calculation for small files."""
        file_size = 512 * 1024  # 512KB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=True,
            priority_level=10
        )
        
        # Small files should result in single range
        assert len(result.ranges) == 1
        assert result.ranges[0].start_byte == 0
        assert result.ranges[0].end_byte == file_size - 1
        assert result.ranges[0].size == file_size

    @pytest.mark.unit
    def test_calculate_ranges_boundary_conditions(self, range_manager):
        """Test range calculation boundary conditions."""
        # Test 1-byte file
        result = range_manager.calculate_ranges(
            file_size=1,
            is_first_chunk=False,
            priority_level=5
        )
        assert len(result.ranges) == 1
        assert result.ranges[0].start_byte == 0
        assert result.ranges[0].end_byte == 0
        assert result.ranges[0].size == 1
        
        # Test exact multiple of range size
        file_size = 10 * 1024**2  # Exactly 10MB
        result = range_manager.calculate_ranges(
            file_size=file_size,
            is_first_chunk=False,
            priority_level=5
        )
        
        # Verify exact coverage
        total_covered = sum(r.size for r in result.ranges)
        assert total_covered == file_size

    @pytest.mark.unit
    def test_create_range_header(self, range_manager):
        """Test HTTP range header creation."""
        http_range = HttpRange(
            start_byte=1000,
            end_byte=2000,
            size=1001,
            sequence_number=0
        )
        
        headers = range_manager.create_range_header(http_range)
        
        assert isinstance(headers, dict)
        assert "Range" in headers
        assert headers["Range"] == "bytes=1000-2000"

    @pytest.mark.unit
    def test_create_range_header_edge_cases(self, range_manager):
        """Test range header creation for edge cases."""
        # Test zero-start range
        http_range = HttpRange(
            start_byte=0,
            end_byte=999,
            size=1000,
            sequence_number=0
        )
        headers = range_manager.create_range_header(http_range)
        assert headers["Range"] == "bytes=0-999"
        
        # Test single-byte range
        http_range = HttpRange(
            start_byte=500,
            end_byte=500,
            size=1,
            sequence_number=0
        )
        headers = range_manager.create_range_header(http_range)
        assert headers["Range"] == "bytes=500-500"

    @pytest.mark.unit
    def test_adjust_for_priority_first_chunk(self, range_manager):
        """Test priority adjustment for first chunk."""
        # Create initial ranges
        initial_ranges = [
            HttpRange(0, 9999999, 10000000, 0),      # 10MB
            HttpRange(10000000, 19999999, 10000000, 1)  # 10MB
        ]
        
        adjusted = range_manager.adjust_for_priority(
            ranges=initial_ranges,
            is_first_chunk=True,
            priority_level=10
        )
        
        # Should have more ranges (smaller pieces) for first chunk
        assert len(adjusted) > len(initial_ranges)
        
        # Each adjusted range should be smaller
        for range_obj in adjusted:
            assert range_obj.size <= 2 * 1024**2  # Max 2MB for first chunk

    @pytest.mark.unit
    def test_adjust_for_priority_regular_chunk(self, range_manager):
        """Test priority adjustment for regular chunks."""
        # Create initial ranges
        initial_ranges = [
            HttpRange(0, 4999999, 5000000, 0),      # 5MB
            HttpRange(5000000, 9999999, 5000000, 1)  # 5MB
        ]
        
        adjusted = range_manager.adjust_for_priority(
            ranges=initial_ranges,
            is_first_chunk=False,
            priority_level=3
        )
        
        # Lower priority should result in larger ranges
        assert len(adjusted) <= len(initial_ranges) * 2  # Reasonable increase
        
        # Should maintain coverage
        total_initial = sum(r.size for r in initial_ranges)
        total_adjusted = sum(r.size for r in adjusted)
        assert total_adjusted == total_initial

    @pytest.mark.unit
    def test_validate_ranges(self, range_manager):
        """Test range validation."""
        # Valid ranges
        valid_ranges = [
            HttpRange(0, 999, 1000, 0),
            HttpRange(1000, 1999, 1000, 1),
            HttpRange(2000, 2999, 1000, 2)
        ]
        
        # Should pass validation
        assert range_manager.validate_ranges(valid_ranges, total_size=3000) is True

    @pytest.mark.unit
    def test_validate_ranges_gaps(self, range_manager):
        """Test range validation detects gaps."""
        # Ranges with gap
        invalid_ranges = [
            HttpRange(0, 999, 1000, 0),
            HttpRange(1001, 1999, 999, 1),  # Gap at byte 1000
            HttpRange(2000, 2999, 1000, 2)
        ]
        
        with pytest.raises(ValueError, match="Gap detected"):
            range_manager.validate_ranges(invalid_ranges, total_size=3000)

    @pytest.mark.unit
    def test_validate_ranges_overlaps(self, range_manager):
        """Test range validation detects overlaps."""
        # Ranges with overlap
        invalid_ranges = [
            HttpRange(0, 999, 1000, 0),
            HttpRange(999, 1998, 1000, 1),  # Overlap at byte 999
            HttpRange(1999, 2999, 1001, 2)
        ]
        
        with pytest.raises(ValueError, match="Overlap detected"):
            range_manager.validate_ranges(invalid_ranges, total_size=3000)

    @pytest.mark.unit
    def test_validate_ranges_size_mismatch(self, range_manager):
        """Test range validation detects size mismatches."""
        # Ranges don't cover total size
        invalid_ranges = [
            HttpRange(0, 999, 1000, 0),
            HttpRange(1000, 1999, 1000, 1)
            # Missing coverage for bytes 2000-2999
        ]
        
        with pytest.raises(ValueError, match="Total range size"):
            range_manager.validate_ranges(invalid_ranges, total_size=3000)

    @pytest.mark.unit
    def test_optimize_for_memory(self, range_manager, mock_memory_monitor):
        """Test range optimization based on available memory."""
        # Simulate low memory
        mock_memory_monitor.get_available_memory.return_value = 50 * 1024**2  # 50MB
        
        initial_ranges = [
            HttpRange(0, 100 * 1024**2 - 1, 100 * 1024**2, 0)  # 100MB range
        ]
        
        optimized = range_manager.optimize_for_memory(initial_ranges)
        
        # Should split large range into smaller ones
        assert len(optimized) > 1
        
        # Each optimized range should fit in available memory
        for range_obj in optimized:
            assert range_obj.size <= 50 * 1024**2

    @pytest.mark.unit
    def test_get_optimal_range_size(self, range_manager, mock_memory_monitor):
        """Test optimal range size calculation."""
        # Test with normal memory
        mock_memory_monitor.get_available_memory.return_value = 2 * 1024**3  # 2GB
        mock_memory_monitor.get_pressure_level.return_value = "normal"
        
        optimal_size = range_manager.get_optimal_range_size(
            is_first_chunk=False,
            priority_level=5
        )
        
        assert optimal_size > 0
        assert optimal_size <= 50 * 1024**2  # Should be reasonable size

    @pytest.mark.unit
    def test_get_optimal_range_size_first_chunk(self, range_manager, mock_memory_monitor):
        """Test optimal range size for first chunk."""
        mock_memory_monitor.get_available_memory.return_value = 2 * 1024**3  # 2GB
        
        optimal_size = range_manager.get_optimal_range_size(
            is_first_chunk=True,
            priority_level=10
        )
        
        # First chunk should have smaller optimal size
        assert optimal_size <= 2 * 1024**2  # Max 2MB for first chunk

    @pytest.mark.unit
    def test_get_optimal_range_size_memory_pressure(self, range_manager, mock_memory_monitor):
        """Test optimal range size under memory pressure."""
        # Simulate high memory pressure
        mock_memory_monitor.get_available_memory.return_value = 100 * 1024**2  # 100MB
        mock_memory_monitor.get_pressure_level.return_value = "critical"
        
        optimal_size = range_manager.get_optimal_range_size(
            is_first_chunk=False,
            priority_level=5
        )
        
        # Should be smaller due to memory pressure
        assert optimal_size <= 10 * 1024**2  # Max 10MB under pressure

    @pytest.mark.unit
    def test_create_range_requests(self, range_manager):
        """Test creation of complete range requests."""
        ranges = [
            HttpRange(0, 999999, 1000000, 0),      # 1MB
            HttpRange(1000000, 1999999, 1000000, 1)  # 1MB
        ]
        
        base_url = "https://example.com/file.part"
        requests = range_manager.create_range_requests(ranges, base_url)
        
        assert len(requests) == 2
        
        for i, request in enumerate(requests):
            assert isinstance(request, RangeRequest)
            assert request.url == base_url
            assert request.headers["Range"] == f"bytes={ranges[i].start_byte}-{ranges[i].end_byte}"
            assert request.expected_size == ranges[i].size
            assert request.sequence_number == i

    @pytest.mark.unit
    def test_create_range_requests_custom_headers(self, range_manager):
        """Test range request creation with custom headers."""
        ranges = [HttpRange(0, 999, 1000, 0)]
        base_url = "https://example.com/file.part"
        custom_headers = {"Authorization": "Bearer token123"}
        
        requests = range_manager.create_range_requests(
            ranges=ranges, 
            base_url=base_url,
            additional_headers=custom_headers
        )
        
        request = requests[0]
        assert request.headers["Range"] == "bytes=0-999"
        assert request.headers["Authorization"] == "Bearer token123"

    @pytest.mark.unit
    def test_merge_adjacent_ranges(self, range_manager):
        """Test merging of adjacent small ranges."""
        # Small adjacent ranges that should be merged
        small_ranges = [
            HttpRange(0, 99, 100, 0),
            HttpRange(100, 199, 100, 1),
            HttpRange(200, 299, 100, 2),
            HttpRange(300, 399, 100, 3)
        ]
        
        merged = range_manager.merge_adjacent_ranges(small_ranges, min_range_size=300)
        
        # Should merge into fewer, larger ranges
        assert len(merged) < len(small_ranges)
        
        # Total size should be preserved
        original_total = sum(r.size for r in small_ranges)
        merged_total = sum(r.size for r in merged)
        assert merged_total == original_total

    @pytest.mark.unit
    def test_get_range_statistics(self, range_manager):
        """Test range statistics calculation."""
        ranges = [
            HttpRange(0, 999999, 1000000, 0),      # 1MB
            HttpRange(1000000, 2999999, 2000000, 1),  # 2MB  
            HttpRange(3000000, 3999999, 1000000, 2)   # 1MB
        ]
        
        stats = range_manager.get_range_statistics(ranges)
        
        assert stats["total_ranges"] == 3
        assert stats["total_size"] == 4000000
        assert stats["average_size"] == pytest.approx(4000000 / 3, rel=0.01)
        assert stats["min_size"] == 1000000
        assert stats["max_size"] == 2000000
        assert stats["size_distribution"]["1MB"] == 2  # Two 1MB ranges
        assert stats["size_distribution"]["2MB"] == 1  # One 2MB range

    @pytest.mark.unit  
    def test_estimate_download_time(self, range_manager):
        """Test download time estimation."""
        ranges = [HttpRange(0, 999999, 1000000, 0)]  # 1MB
        
        # Estimate with 10 Mbps connection
        estimated_time = range_manager.estimate_download_time(
            ranges=ranges,
            connection_speed_mbps=10,
            concurrent_connections=4
        )
        
        assert estimated_time > 0
        assert estimated_time < 10  # Should be reasonable for 1MB at 10Mbps

    @pytest.mark.unit
    def test_range_header_manager_configuration(self, mock_memory_monitor):
        """Test various configuration options."""
        # Test minimum configuration
        manager = RangeHeaderManager(
            memory_monitor=mock_memory_monitor,
            default_range_size=1024**2,  # 1MB
            first_chunk_range_size=256 * 1024,  # 256KB
            max_ranges_per_chunk=200
        )
        
        assert manager.default_range_size == 1024**2
        assert manager.first_chunk_range_size == 256 * 1024
        assert manager.max_ranges_per_chunk == 200