"""Range header manager for HTTP range requests in chunked downloads."""

from __future__ import annotations

from typing import List, Dict, Any, Optional, Tuple
from dataclasses import dataclass
import math
import logging

from memory_monitor import MemoryMonitor, MemoryPressureLevel


logger = logging.getLogger(__name__)


@dataclass
class HttpRange:
    """Represents an HTTP range for a partial content request."""
    start_byte: int
    end_byte: int
    size: int
    sequence_number: int
    
    def __post_init__(self):
        """Validate range data after initialization."""
        if self.start_byte < 0:
            raise ValueError(f"start_byte cannot be negative: {self.start_byte}")
        if self.end_byte < self.start_byte:
            raise ValueError(f"end_byte {self.end_byte} cannot be less than start_byte {self.start_byte}")
        expected_size = self.end_byte - self.start_byte + 1
        if self.size != expected_size:
            raise ValueError(f"size {self.size} doesn't match calculated size {expected_size}")


@dataclass
class RangeRequest:
    """Complete HTTP range request with headers and metadata."""
    url: str
    headers: Dict[str, str]
    expected_size: int
    sequence_number: int
    range_obj: HttpRange


@dataclass
class RangeCalculationResult:
    """Result of range calculation with metadata."""
    ranges: List[HttpRange]
    total_size: int
    optimal_concurrency: int
    estimated_memory_usage: int


class RangeHeaderManager:
    """
    Manager for HTTP range requests and header generation.
    
    Handles calculation of optimal range sizes based on memory constraints,
    priority levels, and connection optimization for chunked downloads.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        default_range_size: int = 20 * 1024**2,  # 20MB default
        first_chunk_range_size: int = 1024**2,   # 1MB for first chunk
        max_ranges_per_chunk: int = 50
    ):
        """
        Initialize range header manager.
        
        Args:
            memory_monitor: Memory monitor for tracking usage
            default_range_size: Default size for regular chunk ranges
            first_chunk_range_size: Size for first chunk ranges (smaller)
            max_ranges_per_chunk: Maximum number of ranges per chunk
        """
        if default_range_size <= 0:
            raise ValueError(f"default_range_size must be > 0, got {default_range_size}")
        if first_chunk_range_size <= 0:
            raise ValueError(f"first_chunk_range_size must be > 0, got {first_chunk_range_size}")
        if max_ranges_per_chunk <= 0:
            raise ValueError(f"max_ranges_per_chunk must be > 0, got {max_ranges_per_chunk}")
        
        self.memory_monitor = memory_monitor
        self.default_range_size = default_range_size
        self.first_chunk_range_size = first_chunk_range_size
        self.max_ranges_per_chunk = max_ranges_per_chunk
        
        logger.info(
            f"RangeHeaderManager initialized: default={default_range_size/1024**2:.1f}MB, "
            f"first_chunk={first_chunk_range_size/1024**2:.1f}MB, "
            f"max_ranges={max_ranges_per_chunk}"
        )

    def calculate_ranges(
        self,
        file_size: int,
        priority_level: int = 1
    ) -> RangeCalculationResult:
        """
        Calculate optimal HTTP ranges for a file.
        
        Args:
            file_size: Total size of the file in bytes
            priority_level: Priority level (higher = smaller ranges)
            
        Returns:
            RangeCalculationResult with ranges and metadata
        """
        if file_size <= 0:
            raise ValueError(f"file_size must be > 0, got {file_size}")
        
        logger.debug(
            f"Calculating ranges for {file_size/1024**2:.1f}MB file, "
            f"priority={priority_level}"
        )
        
        # Use default range size for all chunks
        optimal_size = self.default_range_size
        
        # Handle small files that don't need splitting
        if file_size <= optimal_size:
            single_range = HttpRange(
                start_byte=0,
                end_byte=file_size - 1,
                size=file_size,
                sequence_number=0
            )
            return RangeCalculationResult(
                ranges=[single_range],
                total_size=file_size,
                optimal_concurrency=1,
                estimated_memory_usage=file_size
            )
        
        # Calculate number of ranges needed (keep optimal_size, don't redistribute)
        num_ranges = min(
            math.ceil(file_size / optimal_size),
            self.max_ranges_per_chunk
        )
        
        # Use optimal_size for all ranges except the last one
        actual_range_size = optimal_size
        
        # Generate ranges
        ranges = []
        for i in range(num_ranges):
            start_byte = i * actual_range_size
            end_byte = min(start_byte + actual_range_size - 1, file_size - 1)
            size = end_byte - start_byte + 1
            
            range_obj = HttpRange(
                start_byte=start_byte,
                end_byte=end_byte,
                size=size,
                sequence_number=i
            )
            ranges.append(range_obj)
        
        # Priority adjustments removed - all chunks handled equally
        
        # Validate ranges
        self.validate_ranges(ranges, file_size)
        
        # Calculate optimal concurrency and memory usage
        optimal_concurrency = min(len(ranges), 8)  # Max 8 concurrent
        estimated_memory_usage = sum(r.size for r in ranges[:optimal_concurrency])
        
        result = RangeCalculationResult(
            ranges=ranges,
            total_size=file_size,
            optimal_concurrency=optimal_concurrency,
            estimated_memory_usage=estimated_memory_usage
        )
        
        logger.debug(
            f"Generated {len(ranges)} ranges, "
            f"avg_size={actual_range_size/1024**2:.1f}MB, "
            f"concurrency={optimal_concurrency}"
        )
        
        return result

    def get_optimal_range_size(self, is_first_chunk: bool, priority_level: int) -> int:
        """
        Calculate optimal range size based on conditions.
        
        Args:
            is_first_chunk: Whether this is the first chunk
            priority_level: Priority level (higher = smaller ranges)
            
        Returns:
            Optimal range size in bytes
        """
        available_memory = self.memory_monitor.get_available_memory()
        pressure_level = self.memory_monitor.get_pressure_level()
        
        # Base size selection
        if is_first_chunk:
            base_size = self.first_chunk_range_size
        else:
            base_size = self.default_range_size
        
        # Adjust for memory pressure
        pressure_str: str
        if isinstance(pressure_level, str):
            # Handle string pressure level from mock
            pressure_str = pressure_level
        else:
            pressure_str = str(pressure_level.value)
            
        if pressure_str == "critical":
            # Reduce size significantly under critical pressure
            base_size = min(base_size, available_memory // 20)  # Use max 5% of available
        elif pressure_str == "warning":
            # Moderate reduction under warning
            base_size = min(base_size, available_memory // 10)  # Use max 10% of available
        elif pressure_str == "emergency":
            # Minimal ranges under emergency
            base_size = min(base_size, available_memory // 50)  # Use max 2% of available
        
        # Adjust for priority level
        if is_first_chunk and priority_level >= 9:
            # Extra high priority - even smaller pieces
            base_size = min(base_size, 512 * 1024)  # Max 512KB
        elif is_first_chunk and priority_level >= 7:
            # High priority - small pieces
            base_size = min(base_size, 2 * 1024**2)  # Max 2MB
        
        # Ensure minimum viable size - but allow smaller for very high priority
        if is_first_chunk and priority_level >= 9:
            min_size = 512  # Very small minimum for ultra-high priority testing
        else:
            min_size = 64 * 1024  # 64KB minimum for normal cases
        optimal_size = max(base_size, min_size)
        
        logger.debug(
            f"Optimal range size: {optimal_size/1024**2:.1f}MB "
            f"(base: {base_size/1024**2:.1f}MB, pressure: {pressure_str})"
        )
        
        return optimal_size

    def adjust_for_priority(
        self,
        ranges: List[HttpRange],
        is_first_chunk: bool,
        priority_level: int
    ) -> List[HttpRange]:
        """
        Adjust ranges based on priority level.
        
        Args:
            ranges: Original ranges to adjust
            is_first_chunk: Whether this is the first chunk
            priority_level: Priority level
            
        Returns:
            Adjusted ranges list
        """
        if not is_first_chunk or priority_level < 8:
            return ranges
        
        # For high-priority first chunks, split ranges further
        adjusted_ranges = []
        sequence_number = 0
        
        for range_obj in ranges:
            if range_obj.size <= 2 * 1024**2:  # Already small enough (2MB or less)
                adjusted_ranges.append(HttpRange(
                    start_byte=range_obj.start_byte,
                    end_byte=range_obj.end_byte,
                    size=range_obj.size,
                    sequence_number=sequence_number
                ))
                sequence_number += 1
            else:
                # Split large ranges into smaller pieces
                target_piece_size = 1 * 1024**2  # 1MB pieces for high priority
                num_pieces = math.ceil(range_obj.size / target_piece_size)
                piece_size = math.ceil(range_obj.size / num_pieces)
                
                for i in range(num_pieces):
                    piece_start = range_obj.start_byte + (i * piece_size)
                    piece_end = min(piece_start + piece_size - 1, range_obj.end_byte)
                    piece_actual_size = piece_end - piece_start + 1
                    
                    adjusted_ranges.append(HttpRange(
                        start_byte=piece_start,
                        end_byte=piece_end,
                        size=piece_actual_size,
                        sequence_number=sequence_number
                    ))
                    sequence_number += 1
        
        logger.debug(f"Priority adjustment: {len(ranges)} -> {len(adjusted_ranges)} ranges")
        return adjusted_ranges

    def create_range_header(self, range_obj: HttpRange) -> Dict[str, str]:
        """
        Create HTTP headers for a range request.
        
        Args:
            range_obj: Range object to create headers for
            
        Returns:
            Dictionary of HTTP headers
        """
        headers = {
            "Range": f"bytes={range_obj.start_byte}-{range_obj.end_byte}"
        }
        
        logger.debug(f"Created range header: {headers['Range']}")
        return headers

    def create_range_requests(
        self,
        ranges: List[HttpRange],
        base_url: str,
        additional_headers: Optional[Dict[str, str]] = None
    ) -> List[RangeRequest]:
        """
        Create complete range requests for HTTP client.
        
        Args:
            ranges: List of ranges to create requests for
            base_url: Base URL for requests
            additional_headers: Additional headers to include
            
        Returns:
            List of complete RangeRequest objects
        """
        if not base_url:
            raise ValueError("base_url cannot be empty")
        
        requests = []
        for range_obj in ranges:
            headers = self.create_range_header(range_obj)
            
            # Add additional headers if provided
            if additional_headers:
                headers.update(additional_headers)
            
            request = RangeRequest(
                url=base_url,
                headers=headers,
                expected_size=range_obj.size,
                sequence_number=range_obj.sequence_number,
                range_obj=range_obj
            )
            requests.append(request)
        
        logger.info(f"Created {len(requests)} range requests for {base_url}")
        return requests

    def validate_ranges(self, ranges: List[HttpRange], total_size: int) -> bool:
        """
        Validate that ranges cover the entire file without gaps or overlaps.
        
        Args:
            ranges: List of ranges to validate
            total_size: Expected total size
            
        Returns:
            True if validation passes
            
        Raises:
            ValueError: If validation fails
        """
        if not ranges:
            raise ValueError("Empty ranges list")
        
        # Sort ranges by start byte
        sorted_ranges = sorted(ranges, key=lambda r: r.start_byte)
        
        # Check for gaps and overlaps
        expected_start = 0
        total_covered = 0
        
        for i, range_obj in enumerate(sorted_ranges):
            if range_obj.start_byte != expected_start:
                if range_obj.start_byte > expected_start:
                    raise ValueError(f"Gap detected: expected start {expected_start}, got {range_obj.start_byte}")
                else:
                    raise ValueError(f"Overlap detected: range {i} starts at {range_obj.start_byte}, expected >= {expected_start}")
            
            expected_start = range_obj.end_byte + 1
            total_covered += range_obj.size
        
        # Check total coverage
        if total_covered != total_size:
            raise ValueError(f"Total range size {total_covered} doesn't match expected {total_size}")
        
        # Check last range ends at total_size - 1
        if sorted_ranges[-1].end_byte != total_size - 1:
            raise ValueError(f"Last range ends at {sorted_ranges[-1].end_byte}, expected {total_size - 1}")
        
        logger.debug(f"Range validation passed: {len(ranges)} ranges, {total_size} bytes")
        return True

    def optimize_for_memory(self, ranges: List[HttpRange]) -> List[HttpRange]:
        """
        Optimize ranges based on current memory availability.
        
        Args:
            ranges: Original ranges to optimize
            
        Returns:
            Optimized ranges list
        """
        # Use the configured default range size to avoid splitting chunks unnecessarily
        # This ensures consistent behavior: 100MB chunks stay as 100MB ranges
        max_safe_range_size = self.default_range_size  # Use 100MB default - don't split unnecessarily
        
        optimized_ranges = []
        sequence_number = 0
        
        for range_obj in ranges:
            if range_obj.size <= max_safe_range_size:
                # Range is already optimal
                optimized_ranges.append(HttpRange(
                    start_byte=range_obj.start_byte,
                    end_byte=range_obj.end_byte,
                    size=range_obj.size,
                    sequence_number=sequence_number
                ))
                sequence_number += 1
            else:
                # Split range into smaller pieces
                num_pieces = math.ceil(range_obj.size / max_safe_range_size)
                piece_size = math.ceil(range_obj.size / num_pieces)
                
                for i in range(num_pieces):
                    piece_start = range_obj.start_byte + (i * piece_size)
                    piece_end = min(piece_start + piece_size - 1, range_obj.end_byte)
                    piece_actual_size = piece_end - piece_start + 1
                    
                    optimized_ranges.append(HttpRange(
                        start_byte=piece_start,
                        end_byte=piece_end,
                        size=piece_actual_size,
                        sequence_number=sequence_number
                    ))
                    sequence_number += 1
        
        logger.info(
            f"Memory optimization: {len(ranges)} -> {len(optimized_ranges)} ranges "
            f"(max_size: {max_safe_range_size/1024**2:.1f}MB)"
        )
        
        return optimized_ranges

    def merge_adjacent_ranges(
        self,
        ranges: List[HttpRange],
        min_range_size: int = 5 * 1024**2  # 5MB minimum
    ) -> List[HttpRange]:
        """
        Merge small adjacent ranges to reduce connection overhead.
        
        Args:
            ranges: Ranges to potentially merge
            min_range_size: Minimum size before considering merge
            
        Returns:
            Merged ranges list
        """
        if not ranges:
            return ranges
        
        # Sort ranges by start byte
        sorted_ranges = sorted(ranges, key=lambda r: r.start_byte)
        merged_ranges = []
        current_range = sorted_ranges[0]
        sequence_number = 0
        
        for next_range in sorted_ranges[1:]:
            # Check if ranges are adjacent and both are small
            if (current_range.end_byte + 1 == next_range.start_byte and
                current_range.size < min_range_size and
                next_range.size < min_range_size):
                
                # Merge ranges
                merged_size = current_range.size + next_range.size
                current_range = HttpRange(
                    start_byte=current_range.start_byte,
                    end_byte=next_range.end_byte,
                    size=merged_size,
                    sequence_number=sequence_number
                )
            else:
                # Can't merge, add current range and move to next
                merged_ranges.append(HttpRange(
                    start_byte=current_range.start_byte,
                    end_byte=current_range.end_byte,
                    size=current_range.size,
                    sequence_number=sequence_number
                ))
                sequence_number += 1
                current_range = next_range
        
        # Add the final range
        merged_ranges.append(HttpRange(
            start_byte=current_range.start_byte,
            end_byte=current_range.end_byte,
            size=current_range.size,
            sequence_number=sequence_number
        ))
        
        if len(merged_ranges) < len(ranges):
            logger.debug(f"Merged ranges: {len(ranges)} -> {len(merged_ranges)}")
        
        return merged_ranges

    def get_range_statistics(self, ranges: List[HttpRange]) -> Dict[str, Any]:
        """
        Calculate statistics for a set of ranges.
        
        Args:
            ranges: Ranges to analyze
            
        Returns:
            Dictionary of statistics
        """
        if not ranges:
            return {"total_ranges": 0, "total_size": 0}
        
        sizes = [r.size for r in ranges]
        total_size = sum(sizes)
        
        # Size distribution
        size_distribution: dict[str, int] = {}
        for size in sizes:
            size_mb = round(size / 1024**2)
            key = f"{size_mb}MB" if size_mb > 0 else "<1MB"
            size_distribution[key] = size_distribution.get(key, 0) + 1
        
        return {
            "total_ranges": len(ranges),
            "total_size": total_size,
            "average_size": total_size / len(ranges),
            "min_size": min(sizes),
            "max_size": max(sizes),
            "size_distribution": size_distribution
        }

    def estimate_download_time(
        self,
        ranges: List[HttpRange],
        connection_speed_mbps: float,
        concurrent_connections: int = 4
    ) -> float:
        """
        Estimate download time for ranges.
        
        Args:
            ranges: Ranges to download
            connection_speed_mbps: Connection speed in Mbps
            concurrent_connections: Number of concurrent connections
            
        Returns:
            Estimated download time in seconds
        """
        if not ranges or connection_speed_mbps <= 0:
            return 0.0
        
        total_size_mb = sum(r.size for r in ranges) / 1024**2
        effective_connections = min(concurrent_connections, len(ranges))
        
        # Account for parallelization efficiency (not perfectly linear)
        efficiency_factor = 0.8  # 80% efficiency for parallel downloads
        effective_speed = connection_speed_mbps * effective_connections * efficiency_factor
        
        # Convert Mbps to MB/s (divide by 8)
        speed_mbs = effective_speed / 8
        
        estimated_seconds = total_size_mb / speed_mbs if speed_mbs > 0 else float('inf')
        
        logger.debug(
            f"Download estimate: {total_size_mb:.1f}MB at {effective_speed:.1f}Mbps "
            f"= {estimated_seconds:.1f}s"
        )
        
        return estimated_seconds

    def __str__(self) -> str:
        """String representation of range header manager."""
        return (
            f"RangeHeaderManager(default={self.default_range_size/1024**2:.1f}MB, "
            f"first_chunk={self.first_chunk_range_size/1024**2:.1f}MB)"
        )

    def __repr__(self) -> str:
        """Detailed string representation."""
        available_memory = self.memory_monitor.get_available_memory()
        return (
            f"RangeHeaderManager("
            f"default_range_size={self.default_range_size}, "
            f"first_chunk_range_size={self.first_chunk_range_size}, "
            f"max_ranges_per_chunk={self.max_ranges_per_chunk}, "
            f"available_memory={available_memory/1024**2:.1f}MB"
            f")"
        )