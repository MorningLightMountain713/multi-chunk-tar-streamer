#!/usr/bin/env python3
"""
Unit tests for stream_worker module - focusing on testable components.
"""

import pytest
import tempfile
import logging
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock
from io import DEFAULT_BUFFER_SIZE

# Import the testable components
from stream_worker import GeneratorStream, setup_worker_logging


class TestGeneratorStream:
    """Test the GeneratorStream class for converting generators to streams."""
    
    def test_generator_stream_creation(self):
        """Test GeneratorStream can be created with a generator."""
        def test_generator():
            yield b"hello"
            yield b"world"
        
        stream = GeneratorStream(test_generator())
        assert stream.readable() is True
        assert stream.leftover is None
        assert stream.total_consumed == 0
    
    def test_generator_stream_readinto_single_chunk(self):
        """Test reading from generator stream with single chunk."""
        def test_generator():
            yield b"hello world"
        
        stream = GeneratorStream(test_generator())
        buffer = bytearray(20)
        
        bytes_read = stream.readinto(buffer)
        
        assert bytes_read == 11
        assert buffer[:11] == b"hello world"
        assert stream.total_consumed == 11
        assert stream.leftover is None
    
    def test_generator_stream_readinto_multiple_chunks(self):
        """Test reading from generator stream with multiple chunks."""
        def test_generator():
            yield b"hello"
            yield b"world"
            yield b"test"
        
        stream = GeneratorStream(test_generator())
        buffer = bytearray(5)
        
        # First read - should get "hello"
        bytes_read1 = stream.readinto(buffer)
        assert bytes_read1 == 5
        assert buffer[:5] == b"hello"
        assert stream.total_consumed == 5
        
        # Second read - should get "world"
        bytes_read2 = stream.readinto(buffer)
        assert bytes_read2 == 5
        assert buffer[:5] == b"world"
        assert stream.total_consumed == 10
        
        # Third read - should get "test"
        bytes_read3 = stream.readinto(buffer)
        assert bytes_read3 == 4
        assert buffer[:4] == b"test"
        assert stream.total_consumed == 14
    
    def test_generator_stream_readinto_with_leftover(self):
        """Test reading when buffer is smaller than chunk."""
        def test_generator():
            yield b"hello world"
        
        stream = GeneratorStream(test_generator())
        buffer = bytearray(5)
        
        # First read - should get "hello" and leave "world" as leftover
        bytes_read1 = stream.readinto(buffer)
        assert bytes_read1 == 5
        assert buffer[:5] == b"hello"
        assert stream.leftover == b" world"
        assert stream.total_consumed == 5
        
        # Second read - should get " worl" from leftover
        bytes_read2 = stream.readinto(buffer)
        assert bytes_read2 == 5
        assert buffer[:5] == b" worl"
        assert stream.leftover == b"d"
        assert stream.total_consumed == 10
        
        # Third read - should get "d" from leftover
        bytes_read3 = stream.readinto(buffer)
        assert bytes_read3 == 1
        assert buffer[0:1] == b"d"
        assert stream.leftover is None
        assert stream.total_consumed == 11
    
    def test_generator_stream_empty_generator(self):
        """Test reading from empty generator."""
        def empty_generator():
            return
            yield  # unreachable
        
        stream = GeneratorStream(empty_generator())
        buffer = bytearray(10)
        
        bytes_read = stream.readinto(buffer)
        
        assert bytes_read == 0
        assert stream.total_consumed == 0
    
    def test_generator_stream_generator_exhausted(self):
        """Test reading after generator is exhausted."""
        def test_generator():
            yield b"hello"
        
        stream = GeneratorStream(test_generator())
        buffer = bytearray(10)
        
        # First read - should get "hello"
        bytes_read1 = stream.readinto(buffer)
        assert bytes_read1 == 5
        assert buffer[:5] == b"hello"
        
        # Second read - generator exhausted, should return 0
        bytes_read2 = stream.readinto(buffer)
        assert bytes_read2 == 0
    
    def test_generator_stream_tracks_total_read_legacy(self):
        """Test that _total_read attribute is tracked for legacy compatibility."""
        def test_generator():
            yield b"hello"
            yield b"world"
        
        stream = GeneratorStream(test_generator())
        buffer = bytearray(10)
        
        # First read
        stream.readinto(buffer)
        assert hasattr(stream, '_total_read')
        assert stream._total_read == 5
        
        # Second read should accumulate
        stream.readinto(buffer)
        assert stream._total_read == 10


class TestSetupWorkerLogging:
    """Test the setup_worker_logging function."""
    
    @patch('stream_worker.Path.cwd')
    @patch('stream_worker.logging.handlers.RotatingFileHandler')
    @patch('stream_worker.logging.StreamHandler')
    def test_setup_worker_logging_creates_logger(self, mock_stream_handler, mock_file_handler, mock_cwd):
        """Test that setup_worker_logging creates and configures logger properly."""
        # Mock the current working directory and log directory
        mock_log_dir = Mock()
        mock_log_dir.mkdir = Mock()
        mock_log_dir.__truediv__ = Mock(return_value=Mock())  # Mock the log file path
        
        mock_cwd_path = Mock()
        mock_cwd_path.__truediv__ = Mock(return_value=mock_log_dir)
        mock_cwd.return_value = mock_cwd_path
        
        # Mock handlers
        mock_file_handler_instance = Mock()
        mock_stream_handler_instance = Mock()
        mock_file_handler.return_value = mock_file_handler_instance
        mock_stream_handler.return_value = mock_stream_handler_instance
        
        # Call the function
        logger = setup_worker_logging()
        
        # Verify logger configuration
        assert logger.name == "stream_worker"
        assert logger.level == logging.DEBUG
        
        # Verify log directory creation
        mock_log_dir.mkdir.assert_called_once_with(parents=True, exist_ok=True)
        
        # Verify file handler creation and configuration
        mock_file_handler.assert_called_once()
        mock_file_handler_instance.setLevel.assert_called_with(logging.DEBUG)
        mock_file_handler_instance.setFormatter.assert_called_once()
        
        # Verify stream handler creation and configuration  
        mock_stream_handler.assert_called_once()
        mock_stream_handler_instance.setLevel.assert_called_with(logging.WARNING)
        mock_stream_handler_instance.setFormatter.assert_called_once()
        
        # Verify both handlers were added
        assert len(logger.handlers) == 2
    
    def test_setup_worker_logging_clears_existing_handlers(self):
        """Test that setup_worker_logging clears existing handlers."""
        # Get the logger and add a fake handler BEFORE patching
        test_logger = logging.getLogger("stream_worker")
        fake_handler = logging.StreamHandler()
        test_logger.addHandler(fake_handler)
        
        # Verify handler exists before calling setup
        assert len(test_logger.handlers) >= 1
        
        # Now apply patches and call setup_worker_logging
        with patch('stream_worker.Path.cwd') as mock_cwd, \
             patch('stream_worker.logging.handlers.RotatingFileHandler') as mock_file_handler, \
             patch('stream_worker.logging.StreamHandler') as mock_stream_handler:
            
            # Mock the current working directory and log directory
            mock_log_dir = Mock()
            mock_log_dir.mkdir = Mock()
            mock_log_dir.__truediv__ = Mock(return_value=Mock())  # Mock the log file path
            
            mock_cwd_path = Mock()
            mock_cwd_path.__truediv__ = Mock(return_value=mock_log_dir)
            mock_cwd.return_value = mock_cwd_path
            
            # Mock handlers
            mock_file_handler_instance = Mock()
            mock_stream_handler_instance = Mock()
            mock_file_handler.return_value = mock_file_handler_instance
            mock_stream_handler.return_value = mock_stream_handler_instance
            
            # Call setup_worker_logging
            logger = setup_worker_logging()
            
            # Verify the fake handler was cleared and new ones added
            assert fake_handler not in logger.handlers
            assert len(logger.handlers) == 2  # File and console handlers


if __name__ == "__main__":
    pytest.main([__file__, "-v"])