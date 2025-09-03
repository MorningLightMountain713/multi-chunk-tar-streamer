"""Metadata parser for chunked download service - handles BootstrapInfo parsing and chunk planning."""

from __future__ import annotations

import re
from typing import List, Dict, Any, Optional
from dataclasses import dataclass
import logging

from memory_monitor import MemoryMonitor


logger = logging.getLogger(__name__)


@dataclass
class FileData:
    """Represents a file with metadata for downloading."""
    path: str
    sha256: str
    size: int
    
    def __post_init__(self):
        """Validate file data after initialization."""
        self._validate_sha256()
        if self.size <= 0:
            raise ValueError(f"Invalid file size: {self.size}")
    
    def _validate_sha256(self) -> None:
        """Validate SHA256 hash format."""
        if len(self.sha256) != 64 or not all(c in "0123456789abcdef" for c in self.sha256.lower()):
            raise ValueError(f"Invalid SHA256 hash: {self.sha256}")


@dataclass
class ParsedBootstrapData:
    """Parsed bootstrap data ready for chunk planning."""
    files: List[FileData]
    total_size: int
    chunk_count: int
    timestamp: int
    block_height: Optional[int] = None


@dataclass
class ChunkMetadata:
    """Metadata for a single chunk download."""
    sequence_number: int
    path: str
    expected_sha256: str
    size: int
    is_first_chunk: bool
    priority_level: int


@dataclass
class SubChunkRange:
    """Represents a range within a chunk for HTTP range requests."""
    parent_chunk_id: int
    start_byte: int
    end_byte: int
    size: int
    sequence_in_parent: int
    
    def __post_init__(self):
        """Validate range data."""
        if self.start_byte < 0:
            raise ValueError(f"Invalid start_byte: {self.start_byte}")
        if self.end_byte < self.start_byte:
            raise ValueError(f"Invalid range: end_byte {self.end_byte} < start_byte {self.start_byte}")
        if self.size != (self.end_byte - self.start_byte + 1):
            raise ValueError(f"Size {self.size} doesn't match range {self.end_byte - self.start_byte + 1}")


@dataclass
class DownloadPlan:
    """Complete download plan with chunks and sub-chunks."""
    chunks: List[ChunkMetadata]
    total_size: int
    estimated_memory_usage: int
    first_chunk_sub_chunks: List[SubChunkRange]


class MetadataParser:
    """
    Parser for bootstrap metadata and chunk download planning.
    
    Handles both API response format and BootstrapInfo format,
    creates chunk metadata with proper prioritization for downloads.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        first_chunk_max_pieces: int = 50,
        max_sub_chunk_size: int = 50 * 1024**2,  # 50MB
        first_chunk_piece_size: int = 1024**2  # 1MB for first chunk pieces
    ):
        """
        Initialize metadata parser.
        
        Args:
            memory_monitor: Memory monitor for allocation tracking
            first_chunk_max_pieces: Max pieces to split first chunk into
            max_sub_chunk_size: Maximum size for sub-chunks (regular)
            first_chunk_piece_size: Preferred size for first chunk pieces
        """
        if first_chunk_max_pieces <= 0:
            raise ValueError(f"first_chunk_max_pieces must be > 0, got {first_chunk_max_pieces}")
        if max_sub_chunk_size <= 0:
            raise ValueError(f"max_sub_chunk_size must be > 0, got {max_sub_chunk_size}")
        if first_chunk_piece_size <= 0:
            raise ValueError(f"first_chunk_piece_size must be > 0, got {first_chunk_piece_size}")
        
        self.memory_monitor = memory_monitor
        self.first_chunk_max_pieces = first_chunk_max_pieces
        self.max_sub_chunk_size = max_sub_chunk_size
        self.first_chunk_piece_size = first_chunk_piece_size
        
        logger.info(
            f"MetadataParser initialized: max_pieces={first_chunk_max_pieces}, "
            f"max_sub_chunk={max_sub_chunk_size/1024**2:.1f}MB, "
            f"first_chunk_piece={first_chunk_piece_size/1024**2:.1f}MB"
        )

    def parse_api_response(self, api_response: Dict[str, Any]) -> ParsedBootstrapData:
        """
        Parse API response format to extract bootstrap data.
        
        Args:
            api_response: Dictionary from API with timestamp keys
            
        Returns:
            ParsedBootstrapData with validated file information
            
        Raises:
            ValueError: If data validation fails
            KeyError: If required fields are missing
        """
        if not api_response:
            raise ValueError("Empty API response")
        
        # Get the latest timestamp key
        latest_key = max(api_response.keys())
        data = api_response[latest_key]
        
        logger.info(f"Parsing API response for timestamp: {latest_key}")
        
        # Extract required fields
        try:
            files_data = data["files"]
            total_size = data["totalSize"]
            chunk_count = data["chunkCount"]
            timestamp = data["timestamp"]
        except KeyError as e:
            raise KeyError(f"Missing required field in API response: {e}")
        
        # Parse file data
        files = []
        for i, file_data in enumerate(files_data):
            try:
                file_obj = FileData(
                    path=file_data["path"],
                    sha256=file_data["sha256"],
                    size=file_data["size"]
                )
                files.append(file_obj)
            except KeyError as e:
                raise KeyError(f"Missing field in file {i}: {e}")
            except ValueError as e:
                raise ValueError(f"Invalid data in file {i}: {e}")
        
        # Validate chunk count matches file count
        if len(files) != chunk_count:
            logger.warning(
                f"File count {len(files)} doesn't match declared chunk_count {chunk_count}"
            )
        
        # Validate total size
        calculated_size = sum(f.size for f in files)
        if calculated_size != total_size:
            logger.warning(
                f"Calculated size {calculated_size} doesn't match declared total_size {total_size}"
            )
            total_size = calculated_size  # Use calculated size
        
        return ParsedBootstrapData(
            files=files,
            total_size=total_size,
            chunk_count=len(files),
            timestamp=timestamp
        )

    def parse_bootstrap_info(self, bootstrap_info: Dict[str, Any]) -> ParsedBootstrapData:
        """
        Parse BootstrapInfo format to extract bootstrap data.
        
        Args:
            bootstrap_info: BootstrapInfo dictionary
            
        Returns:
            ParsedBootstrapData with validated file information
        """
        try:
            block_height = bootstrap_info["block_height"]
            bootstrap_parts = bootstrap_info["bootstrap_parts"]
        except KeyError as e:
            raise KeyError(f"Missing required field in BootstrapInfo: {e}")
        
        logger.info(f"Parsing BootstrapInfo for block height: {block_height}")
        
        # Parse bootstrap parts (chunks)
        files = []
        for i, part_data in enumerate(bootstrap_parts):
            try:
                # Handle both 'bytes' and 'size' fields
                size = part_data.get("bytes") or part_data.get("size")
                if size is None:
                    raise KeyError("Neither 'bytes' nor 'size' field found")
                
                file_obj = FileData(
                    path=part_data["path"],
                    sha256=part_data["sha256"],
                    size=size
                )
                files.append(file_obj)
            except KeyError as e:
                raise KeyError(f"Missing field in bootstrap part {i}: {e}")
            except ValueError as e:
                raise ValueError(f"Invalid data in bootstrap part {i}: {e}")
        
        total_size = sum(f.size for f in files)
        
        return ParsedBootstrapData(
            files=files,
            total_size=total_size,
            chunk_count=len(files),
            timestamp=0,  # Not available in BootstrapInfo format
            block_height=block_height
        )

    def get_chunk_metadata(self, parsed_data: ParsedBootstrapData) -> List[ChunkMetadata]:
        """
        Generate chunk metadata for download planning.
        
        Args:
            parsed_data: Parsed bootstrap data
            
        Returns:
            List of ChunkMetadata ordered by sequence
        """
        chunks = []
        
        for i, file_data in enumerate(parsed_data.files):
            # Determine if this is the first chunk
            is_first_chunk = (i == 0)
            
            # Set priority level (higher for first chunk)
            priority_level = 10 if is_first_chunk else 5 - i  # Decreasing priority
            
            chunk = ChunkMetadata(
                sequence_number=i,
                path=file_data.path,
                expected_sha256=file_data.sha256,
                size=file_data.size,
                is_first_chunk=is_first_chunk,
                priority_level=priority_level
            )
            chunks.append(chunk)
        
        logger.info(f"Generated {len(chunks)} chunk metadata entries")
        
        # Validate the generated metadata
        self.validate_chunk_metadata(chunks)
        
        return chunks

    def calculate_sub_chunks(
        self, 
        chunk_metadata: ChunkMetadata, 
        priority_level: int
    ) -> List[SubChunkRange]:
        """
        Calculate sub-chunk ranges for HTTP range requests.
        
        Args:
            chunk_metadata: Metadata for the chunk to split
            priority_level: Priority level affecting piece size
            
        Returns:
            List of SubChunkRange for the chunk
        """
        available_memory = self.memory_monitor.get_available_memory()
        
        # Determine piece size based on priority and available memory
        if chunk_metadata.is_first_chunk:
            # First chunk gets smaller pieces for faster initial processing
            base_piece_size = self.first_chunk_piece_size
            
            # Adjust for memory pressure
            if available_memory < 1024**3:  # Less than 1GB available
                base_piece_size = min(base_piece_size, 512 * 1024)  # 512KB pieces
            elif available_memory < 500 * 1024**2:  # Less than 500MB available
                base_piece_size = min(base_piece_size, 256 * 1024)  # 256KB pieces
        else:
            # Regular chunks can be larger
            base_piece_size = min(self.max_sub_chunk_size, available_memory // 10)
            
            # Don't make pieces too small for regular chunks
            base_piece_size = max(base_piece_size, 5 * 1024**2)  # Min 5MB
        
        # Calculate number of pieces
        chunk_size = chunk_metadata.size
        num_pieces = max(1, (chunk_size + base_piece_size - 1) // base_piece_size)
        
        # Limit number of pieces for first chunk
        if chunk_metadata.is_first_chunk:
            num_pieces = min(num_pieces, self.first_chunk_max_pieces)
        
        # Recalculate piece size for even distribution
        actual_piece_size = (chunk_size + num_pieces - 1) // num_pieces
        
        # Generate sub-chunk ranges
        sub_chunks = []
        for i in range(num_pieces):
            start_byte = i * actual_piece_size
            end_byte = min(start_byte + actual_piece_size - 1, chunk_size - 1)
            size = end_byte - start_byte + 1
            
            sub_chunk = SubChunkRange(
                parent_chunk_id=chunk_metadata.sequence_number,
                start_byte=start_byte,
                end_byte=end_byte,
                size=size,
                sequence_in_parent=i
            )
            sub_chunks.append(sub_chunk)
        
        logger.debug(
            f"Split chunk {chunk_metadata.sequence_number} ({chunk_size/1024**2:.1f}MB) "
            f"into {len(sub_chunks)} pieces of ~{actual_piece_size/1024**2:.1f}MB each"
        )
        
        return sub_chunks

    def validate_chunk_metadata(self, chunks: List[ChunkMetadata]) -> bool:
        """
        Validate chunk metadata for consistency.
        
        Args:
            chunks: List of chunk metadata to validate
            
        Returns:
            True if validation passes
            
        Raises:
            ValueError: If validation fails
        """
        if not chunks:
            raise ValueError("Empty chunk list")
        
        # Check for duplicate sequence numbers
        sequence_numbers = [chunk.sequence_number for chunk in chunks]
        if len(set(sequence_numbers)) != len(sequence_numbers):
            raise ValueError("Duplicate sequence numbers found")
        
        # Check that sequence numbers are consecutive starting from 0
        expected_sequences = set(range(len(chunks)))
        actual_sequences = set(sequence_numbers)
        if actual_sequences != expected_sequences:
            raise ValueError(f"Non-consecutive sequence numbers: expected {expected_sequences}, got {actual_sequences}")
        
        # Check that exactly one chunk is marked as first
        first_chunks = [chunk for chunk in chunks if chunk.is_first_chunk]
        if len(first_chunks) != 1:
            raise ValueError(f"Expected exactly one first chunk, found {len(first_chunks)}")
        
        # Check that first chunk has sequence number 0
        if first_chunks[0].sequence_number != 0:
            raise ValueError(f"First chunk should have sequence number 0, got {first_chunks[0].sequence_number}")
        
        # Validate SHA256 hashes
        for chunk in chunks:
            if len(chunk.expected_sha256) != 64:
                raise ValueError(f"Invalid SHA256 length in chunk {chunk.sequence_number}")
        
        logger.info(f"Chunk metadata validation passed for {len(chunks)} chunks")
        return True

    def get_total_download_size(self, parsed_data: ParsedBootstrapData) -> int:
        """Get total download size from parsed data."""
        return parsed_data.total_size

    def estimate_memory_usage(self, chunks: List[ChunkMetadata]) -> int:
        """
        Estimate memory usage for downloading chunks.
        
        Args:
            chunks: List of chunks to download
            
        Returns:
            Estimated memory usage in bytes
        """
        available_memory = self.memory_monitor.get_available_memory()
        
        # Base memory usage components:
        # - Download buffers (2-3 chunks worth)
        # - SHA verification buffers (1 chunk worth)
        # - Assembly queue buffers (2-3 chunks worth)
        # - Process overhead and misc (fixed amount)
        
        avg_chunk_size = sum(chunk.size for chunk in chunks) / len(chunks) if chunks else 0
        
        download_buffers = avg_chunk_size * 3  # 3 chunks buffered
        verification_buffers = avg_chunk_size * 1  # 1 chunk for verification
        assembly_buffers = avg_chunk_size * 2  # 2 chunks in assembly queue
        process_overhead = 100 * 1024**2  # 100MB for processes and overhead
        
        total_estimate = (
            download_buffers + 
            verification_buffers + 
            assembly_buffers + 
            process_overhead
        )
        
        # Be conservative - don't use more than 80% of available memory
        max_safe_usage = int(available_memory * 0.8)
        estimated_usage = min(total_estimate, max_safe_usage)
        
        logger.info(
            f"Memory usage estimate: {estimated_usage/1024**2:.1f}MB "
            f"(limit: {max_safe_usage/1024**2:.1f}MB)"
        )
        
        return int(estimated_usage)

    def get_download_plan(self, parsed_data: ParsedBootstrapData) -> DownloadPlan:
        """
        Generate complete download plan with chunks and sub-chunks.
        
        Args:
            parsed_data: Parsed bootstrap data
            
        Returns:
            Complete DownloadPlan ready for execution
        """
        # Generate chunk metadata
        chunks = self.get_chunk_metadata(parsed_data)
        
        # Calculate memory usage
        memory_estimate = self.estimate_memory_usage(chunks)
        
        # Generate sub-chunks for first chunk (priority download)
        first_chunk = chunks[0]
        first_chunk_sub_chunks = self.calculate_sub_chunks(
            first_chunk, 
            first_chunk.priority_level
        )
        
        plan = DownloadPlan(
            chunks=chunks,
            total_size=parsed_data.total_size,
            estimated_memory_usage=memory_estimate,
            first_chunk_sub_chunks=first_chunk_sub_chunks
        )
        
        logger.info(
            f"Generated download plan: {len(chunks)} chunks, "
            f"{len(first_chunk_sub_chunks)} first-chunk pieces, "
            f"total {plan.total_size/1024**2:.1f}MB"
        )
        
        return plan

    def __str__(self) -> str:
        """String representation of metadata parser."""
        return (
            f"MetadataParser(max_pieces={self.first_chunk_max_pieces}, "
            f"max_sub_chunk={self.max_sub_chunk_size/1024**2:.1f}MB)"
        )

    def __repr__(self) -> str:
        """Detailed string representation."""
        available_memory = self.memory_monitor.get_available_memory()
        return (
            f"MetadataParser("
            f"first_chunk_max_pieces={self.first_chunk_max_pieces}, "
            f"max_sub_chunk_size={self.max_sub_chunk_size}, "
            f"first_chunk_piece_size={self.first_chunk_piece_size}, "
            f"available_memory={available_memory/1024**2:.1f}MB"
            f")"
        )