"""Debug logging configuration for detailed troubleshooting."""

import logging
import logging.handlers
from pathlib import Path
from typing import Optional


def setup_debug_logging(log_dir: Path = Path('/tmp/streamer_debug'), enable_debug: bool = True) -> None:
    """Set up debug logging with detailed formatters and multiple log files.
    
    Args:
        log_dir: Directory to store log files
        enable_debug: Whether to enable DEBUG level logging
    """
    # Create log directory
    log_dir.mkdir(parents=True, exist_ok=True)
    
    # Create formatters
    detailed_formatter = logging.Formatter(
        '%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s:%(funcName)s:%(lineno)d - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    simple_formatter = logging.Formatter(
        '%(asctime)s [%(levelname)s] %(name)s - %(message)s',
        datefmt='%H:%M:%S'
    )
    
    # Create debug handler
    debug_handler = logging.handlers.RotatingFileHandler(
        log_dir / 'debug.log',
        maxBytes=52428800,  # 50MB
        backupCount=3
    )
    debug_handler.setLevel(logging.DEBUG if enable_debug else logging.INFO)
    debug_handler.setFormatter(detailed_formatter)
    
    # Create chunk processing handler
    chunk_handler = logging.handlers.RotatingFileHandler(
        log_dir / 'chunk_processing.log',
        maxBytes=10485760,  # 10MB
        backupCount=2
    )
    chunk_handler.setLevel(logging.DEBUG)
    chunk_handler.setFormatter(detailed_formatter)
    
    # Create tar worker handler
    tar_handler = logging.handlers.RotatingFileHandler(
        log_dir / 'tar_worker.log',
        maxBytes=10485760,  # 10MB
        backupCount=2
    )
    tar_handler.setLevel(logging.DEBUG)
    tar_handler.setFormatter(detailed_formatter)
    
    # Create error handler
    error_handler = logging.handlers.RotatingFileHandler(
        log_dir / 'errors.log',
        maxBytes=10485760,  # 10MB
        backupCount=5
    )
    error_handler.setLevel(logging.WARNING)
    error_handler.setFormatter(detailed_formatter)
    
    # Configure root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG if enable_debug else logging.INFO)
    
    # Remove existing handlers
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Add main handlers to root logger
    root_logger.addHandler(debug_handler)
    root_logger.addHandler(error_handler)
    
    # Configure chunk assembly queue logger
    chunk_logger = logging.getLogger('chunk_assembly_queue')
    chunk_logger.addHandler(chunk_handler)
    chunk_logger.setLevel(logging.DEBUG)
    
    # Configure stream worker (tar) logger
    tar_logger = logging.getLogger('stream_worker')
    tar_logger.addHandler(tar_handler)
    tar_logger.setLevel(logging.DEBUG)
    
    # Log initialization
    root_logger.info('============================================================')
    root_logger.info('Debug logging initialized')
    root_logger.info(f'Log directory: {log_dir}')
    root_logger.info(f'Debug mode: {enable_debug}')
    root_logger.info('============================================================')


def get_debug_logger(name: str) -> logging.Logger:
    """Get a debug logger with the specified name.
    
    Args:
        name: Logger name
        
    Returns:
        Configured logger instance
    """
    return logging.getLogger(name)


class ChunkProcessingDebugger:
    """Helper class for detailed chunk processing debugging."""
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger('chunk_assembly_queue')
    
    def log_chunk_arrival(self, chunk_id: int, size: int, status: str) -> None:
        """Log chunk arrival details."""
        self.logger.debug(
            'Chunk arrival - ID: %d, Size: %d bytes, Status: %s',
            chunk_id, size, status
        )
    
    def log_chunk_assembly(self, chunk_id: int, ranges_complete: int, ranges_total: int) -> None:
        """Log chunk assembly progress."""
        percentage = (ranges_complete / ranges_total * 100) if ranges_total > 0 else 0
        self.logger.debug(
            'Chunk assembly - ID: %d, Ranges: %d/%d (%.1f%%)',
            chunk_id, ranges_complete, ranges_total, percentage
        )
    
    def log_processing_state(
        self,
        next_expected: int,
        available_chunks: list,
        ready_chunks: list,
        processing_chunks: list,
        completed_chunks: list
    ) -> None:
        """Log current processing state."""
        self.logger.debug(
            'Processing state - Next expected: %d, Available: %s, Ready: %s, Processing: %s, Completed: %s',
            next_expected,
            sorted(available_chunks),
            sorted(ready_chunks),
            sorted(processing_chunks),
            sorted(completed_chunks)
        )
    
    def log_sequential_mismatch(self, expected: int, available: list) -> None:
        """Log when sequential processing expectations aren't met."""
        self.logger.warning(
            'Sequential mismatch - Expected chunk %d, but have chunks %s available',
            expected, sorted(available)
        )