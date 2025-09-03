"""Centralized logging configuration for the streamer project."""

from logging.config import dictConfig
from logging import getLogger
import os
from pathlib import Path

# Ensure logs directory exists
LOGS_DIR = Path("logs")
LOGS_DIR.mkdir(exist_ok=True)

LOGGING_CONFIG = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "standard": {
            "format": "{asctime} [{levelname:8}] {name:30} {funcName:20} L{lineno:4}: {message}",
            "datefmt": "%Y-%m-%d %H:%M:%S",
            "style": "{",
        },
        "detailed": {
            "format": "{asctime}.{msecs:03.0f} [{levelname:8}] PID:{process} {name} - {funcName}:{lineno} - {message}",
            "datefmt": "%Y-%m-%d %H:%M:%S",
            "style": "{",
        },
    },
    "handlers": {
        "console": {
            "level": "INFO",
            "formatter": "standard",
            "class": "logging.StreamHandler",
            "stream": "ext://sys.stdout",
        },
        "main_file": {
            "level": "DEBUG",
            "formatter": "detailed",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/streamer_main.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 5,
        },
        "memory_file": {
            "level": "DEBUG",
            "formatter": "detailed",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/memory_allocations.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 3,
        },
        "download_file": {
            "level": "DEBUG",
            "formatter": "detailed",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/downloads.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 3,
        },
        "assembly_file": {
            "level": "DEBUG",
            "formatter": "detailed",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/assembly.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 3,
        },
        "sha_file": {
            "level": "DEBUG",
            "formatter": "detailed",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/sha_verification.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 3,
        },
        "stdout_file": {
            "level": "INFO",
            "formatter": "standard",
            "class": "logging.handlers.RotatingFileHandler",
            "filename": "logs/stdout.log",
            "mode": "a",
            "maxBytes": 10485760,  # 10MB
            "backupCount": 5,
        },
    },
    "loggers": {
        "": {  # Root logger
            "handlers": ["console", "main_file", "stdout_file"],
            "level": "WARNING",
            "propagate": False,
        },
        "chunked_streamer": {
            "handlers": ["console", "main_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "memory_monitor": {
            "handlers": ["console", "memory_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "chunk_download_manager": {
            "handlers": ["console", "download_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "chunk_assembly_queue": {
            "handlers": ["console", "assembly_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "sha_verifier": {
            "handlers": ["sha_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "chunk_priority_system": {
            "handlers": ["console", "main_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "backpressure_coordinator": {
            "handlers": ["console", "main_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
        "__main__": {
            "handlers": ["console", "main_file", "stdout_file"],
            "level": "DEBUG",
            "propagate": False,
        },
    },
}

def setup_logging():
    """Initialize logging configuration."""
    dictConfig(LOGGING_CONFIG)
    logger = getLogger("chunked_streamer")
    logger.info("=" * 80)
    logger.info("STREAMER SESSION STARTED")
    logger.info("=" * 80)
    return logger

# For modules that import this
def get_logger(name):
    """Get a logger instance for a module."""
    return getLogger(name)