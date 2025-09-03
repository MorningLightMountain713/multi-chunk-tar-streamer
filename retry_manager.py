"""Retry manager for handling failures and exponential backoff in chunked downloads."""

from __future__ import annotations

import asyncio
import random
import threading
import time
from collections import defaultdict, Counter
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set, Any
import re
import logging


logger = logging.getLogger(__name__)


class FailureType(Enum):
    """Types of failures that can occur during chunk downloads."""
    NETWORK_ERROR = "network_error"
    TIMEOUT_ERROR = "timeout_error"
    SERVER_ERROR = "server_error"
    CLIENT_ERROR = "client_error"
    NOT_FOUND_ERROR = "not_found_error"
    AUTHENTICATION_ERROR = "authentication_error"
    VALIDATION_ERROR = "validation_error"  # SHA mismatch, etc.
    MEMORY_ERROR = "memory_error"
    PROCESSING_ERROR = "processing_error"
    PERMANENT_ERROR = "permanent_error"
    UNKNOWN_ERROR = "unknown_error"


class BackoffStrategy(Enum):
    """Backoff strategies for retry delays."""
    EXPONENTIAL = "exponential"
    LINEAR = "linear" 
    FIXED = "fixed"


@dataclass
class FailureInfo:
    """Information about a chunk download failure."""
    chunk_id: str
    failure_type: FailureType
    error_message: str
    timestamp: float = field(default_factory=time.time)
    retry_count: int = 0
    context: Optional[Dict[str, Any]] = None


@dataclass
class RetryDecision:
    """Decision about whether to retry a failed chunk."""
    should_retry: bool
    delay_seconds: float
    reason: str
    new_retry_count: int
    suggested_timeout: Optional[float] = None


@dataclass
class RetryPolicy:
    """Policy configuration for retry behavior."""
    max_retries_by_type: Optional[Dict[FailureType, int]] = None
    permanent_failure_types: Optional[Set[FailureType]] = None
    retry_multiplier_by_type: Optional[Dict[FailureType, float]] = None


class RetryManager:
    """
    Manager for handling failures and retry logic with exponential backoff.
    
    Provides intelligent retry decisions based on failure types, tracks
    failure statistics, and implements various backoff strategies.
    """
    
    def __init__(
        self,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        backoff_factor: float = 2.0,
        backoff_strategy: BackoffStrategy = BackoffStrategy.EXPONENTIAL,
        jitter: bool = True,
        retry_policy: Optional[RetryPolicy] = None
    ):
        """
        Initialize retry manager.
        
        Args:
            max_retries: Maximum number of retries per chunk
            base_delay: Base delay in seconds for first retry
            max_delay: Maximum delay in seconds between retries
            backoff_factor: Factor for exponential backoff
            backoff_strategy: Strategy for calculating delays
            jitter: Whether to add random jitter to delays
            retry_policy: Custom retry policy for specific failure types
        """
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        if base_delay <= 0:
            raise ValueError(f"base_delay must be > 0, got {base_delay}")
        if max_delay <= 0:
            raise ValueError(f"max_delay must be > 0, got {max_delay}")
        if backoff_factor < 1.0:
            raise ValueError(f"backoff_factor must be >= 1.0, got {backoff_factor}")
        
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.backoff_factor = backoff_factor
        self.backoff_strategy = backoff_strategy
        self.jitter = jitter
        self.retry_policy = retry_policy or RetryPolicy()
        
        # Thread-safe tracking of failures and successes
        self._lock = threading.RLock()
        self.failure_history: Dict[str, List[FailureInfo]] = defaultdict(list)
        self.successful_chunks: Set[str] = set()
        self.permanent_failures: Dict[str, str] = {}
        
        # Memory pressure tracking
        self._memory_pressure = False
        
        # Default timeouts by failure type
        self.default_timeouts = {
            FailureType.NETWORK_ERROR: 30.0,
            FailureType.TIMEOUT_ERROR: 45.0,
            FailureType.SERVER_ERROR: 60.0,
        }
        
        # Pattern matching for failure classification
        self._failure_patterns = {
            FailureType.TIMEOUT_ERROR: [
                r"timeout", r"timed out", r"read timeout", r"connect timeout"
            ],
            FailureType.NOT_FOUND_ERROR: [
                r"404", r"not found", r"file not found"
            ],
            FailureType.AUTHENTICATION_ERROR: [
                r"401", r"unauthorized", r"authentication", r"forbidden", r"403"
            ],
            FailureType.SERVER_ERROR: [
                r"500", r"502", r"503", r"504", r"internal server error", r"bad gateway"
            ],
            FailureType.NETWORK_ERROR: [
                r"connection", r"network", r"dns", r"host", r"unreachable"
            ],
            FailureType.VALIDATION_ERROR: [
                r"hash", r"checksum", r"corruption", r"invalid data"
            ],
        }
        
        logger.info(
            f"RetryManager initialized: max_retries={max_retries}, "
            f"base_delay={base_delay}s, strategy={backoff_strategy.value}"
        )

    def should_retry(self, failure: FailureInfo) -> RetryDecision:
        """
        Determine if a chunk should be retried based on failure information.
        
        Args:
            failure: Information about the failure
            
        Returns:
            RetryDecision with retry recommendation and details
        """
        with self._lock:
            chunk_id = failure.chunk_id
            
            # Check if permanently failed
            if self.is_permanently_failed(chunk_id):
                return RetryDecision(
                    should_retry=False,
                    delay_seconds=0,
                    reason=f"Chunk marked as permanent failure: {self.permanent_failures[chunk_id]}",
                    new_retry_count=failure.retry_count
                )
            
            # Check for permanent failure types
            if (self.retry_policy.permanent_failure_types and 
                failure.failure_type in self.retry_policy.permanent_failure_types):
                return RetryDecision(
                    should_retry=False,
                    delay_seconds=0,
                    reason=f"Failure type {failure.failure_type.value} is permanent",
                    new_retry_count=failure.retry_count
                )
            
            # Check for inherently permanent failure types
            if failure.failure_type in {FailureType.PERMANENT_ERROR, FailureType.AUTHENTICATION_ERROR}:
                return RetryDecision(
                    should_retry=False,
                    delay_seconds=0,
                    reason=f"Failure type {failure.failure_type.value} is permanent",
                    new_retry_count=failure.retry_count
                )
            
            # Check retry count limits
            max_retries_for_type = self._get_max_retries_for_type(failure.failure_type)
            if failure.retry_count >= max_retries_for_type:
                return RetryDecision(
                    should_retry=False,
                    delay_seconds=0,
                    reason=f"Maximum retries ({max_retries_for_type}) exceeded for {failure.failure_type.value}",
                    new_retry_count=failure.retry_count
                )
            
            # Calculate delay
            delay = self.calculate_backoff_delay(failure.retry_count)
            
            # Apply memory pressure adjustments
            if self._memory_pressure:
                delay *= 1.5  # Increase delay under memory pressure
            
            # Get suggested timeout
            suggested_timeout = self.get_suggested_timeout(chunk_id)
            
            return RetryDecision(
                should_retry=True,
                delay_seconds=delay,
                reason=f"Retrying {failure.failure_type.value} after {delay:.1f}s",
                new_retry_count=failure.retry_count + 1,
                suggested_timeout=suggested_timeout
            )

    def calculate_backoff_delay(self, retry_count: int) -> float:
        """
        Calculate backoff delay based on retry count and strategy.
        
        Args:
            retry_count: Current retry count (0-based)
            
        Returns:
            Delay in seconds
        """
        if retry_count < 0:
            retry_count = 0
        
        # Calculate base delay based on strategy
        if self.backoff_strategy == BackoffStrategy.FIXED:
            delay = self.base_delay
        elif self.backoff_strategy == BackoffStrategy.LINEAR:
            delay = self.base_delay * (retry_count + 1)
        else:  # EXPONENTIAL
            delay = self.base_delay * (self.backoff_factor ** retry_count)
        
        # Add jitter if enabled (up to 10% variation)
        if self.jitter:
            jitter_factor = 1.0 + (random.random() - 0.5) * 0.2  # ±10%
            delay *= jitter_factor
        
        # Apply maximum delay limit after jitter
        delay = min(delay, self.max_delay)
        
        return max(0.1, delay)  # Minimum 100ms delay

    def record_failure(
        self, 
        chunk_id: str, 
        failure_type: FailureType, 
        error_message: str,
        context: Optional[Dict[str, Any]] = None
    ) -> None:
        """
        Record a failure for a chunk.
        
        Args:
            chunk_id: Identifier for the failed chunk
            failure_type: Type of failure that occurred
            error_message: Detailed error message
            context: Additional context information
        """
        with self._lock:
            current_retry_count = len(self.failure_history[chunk_id])
            
            failure_info = FailureInfo(
                chunk_id=chunk_id,
                failure_type=failure_type,
                error_message=error_message,
                retry_count=current_retry_count,
                context=context or {}
            )
            
            self.failure_history[chunk_id].append(failure_info)
            
            logger.debug(
                f"Recorded failure for {chunk_id}: {failure_type.value} "
                f"(retry {current_retry_count}) - {error_message}"
            )

    def classify_failure_type(self, error_message: str) -> FailureType:
        """
        Classify failure type based on error message.
        
        Args:
            error_message: Error message to analyze
            
        Returns:
            FailureType based on message content
        """
        error_lower = error_message.lower()
        
        for failure_type, patterns in self._failure_patterns.items():
            for pattern in patterns:
                if re.search(pattern, error_lower):
                    return failure_type
        
        return FailureType.UNKNOWN_ERROR

    def get_current_retry_count(self, chunk_id: str) -> int:
        """
        Get current retry count for a chunk.
        
        Args:
            chunk_id: Chunk identifier
            
        Returns:
            Number of retries attempted
        """
        with self._lock:
            return len(self.failure_history.get(chunk_id, []))

    def get_failure_history(self, chunk_id: str) -> List[FailureInfo]:
        """
        Get failure history for a chunk.
        
        Args:
            chunk_id: Chunk identifier
            
        Returns:
            List of failure information
        """
        with self._lock:
            return self.failure_history.get(chunk_id, []).copy()

    def mark_success(self, chunk_id: str) -> None:
        """
        Mark a chunk as successfully processed.
        
        Args:
            chunk_id: Chunk identifier
        """
        with self._lock:
            self.successful_chunks.add(chunk_id)
            logger.debug(f"Marked chunk {chunk_id} as successful")

    def mark_permanent_failure(self, chunk_id: str, reason: str) -> None:
        """
        Mark a chunk as permanently failed.
        
        Args:
            chunk_id: Chunk identifier
            reason: Reason for permanent failure
        """
        with self._lock:
            self.permanent_failures[chunk_id] = reason
            logger.warning(f"Marked chunk {chunk_id} as permanent failure: {reason}")

    def is_permanently_failed(self, chunk_id: str) -> bool:
        """
        Check if a chunk is permanently failed.
        
        Args:
            chunk_id: Chunk identifier
            
        Returns:
            True if chunk is permanently failed
        """
        with self._lock:
            return chunk_id in self.permanent_failures

    def get_suggested_timeout(self, chunk_id: str) -> float:
        """
        Get suggested timeout for a chunk based on failure history.
        
        Args:
            chunk_id: Chunk identifier
            
        Returns:
            Suggested timeout in seconds
        """
        with self._lock:
            failures = self.failure_history.get(chunk_id, [])
            
            # Count timeout failures
            timeout_failures = sum(1 for f in failures if f.failure_type == FailureType.TIMEOUT_ERROR)
            
            # Base timeout
            base_timeout = 30.0
            
            # Increase timeout based on timeout failure count
            if timeout_failures > 0:
                # Increase by 50% for each timeout failure
                base_timeout *= (1.5 ** timeout_failures)
                base_timeout = min(base_timeout, 300.0)  # Max 5 minutes
            
            return base_timeout

    def set_memory_pressure(self, under_pressure: bool) -> None:
        """
        Set memory pressure state to adjust retry behavior.
        
        Args:
            under_pressure: Whether system is under memory pressure
        """
        self._memory_pressure = under_pressure
        if under_pressure:
            logger.info("Memory pressure detected - adjusting retry behavior")

    def get_retry_statistics(self) -> Dict[str, Any]:
        """
        Get comprehensive retry statistics.
        
        Returns:
            Dictionary with retry statistics
        """
        with self._lock:
            all_chunks = set(self.failure_history.keys()) | self.successful_chunks | set(self.permanent_failures.keys())
            
            # Count failure types
            failure_type_counts: Counter[str] = Counter()
            total_failures = 0
            
            for failures in self.failure_history.values():
                for failure in failures:
                    failure_type_counts[failure.failure_type.value] += 1
                    total_failures += 1
            
            # Calculate success/failure rates
            successful_count = len(self.successful_chunks)
            permanent_failure_count = len(self.permanent_failures)
            still_failing_count = len([
                chunk_id for chunk_id in self.failure_history
                if chunk_id not in self.successful_chunks and chunk_id not in self.permanent_failures
            ])
            
            return {
                "total_chunks": len(all_chunks),
                "successful_chunks": successful_count,
                "failed_chunks": still_failing_count,
                "permanent_failures": permanent_failure_count,
                "total_failures": total_failures,
                "failure_types": dict(failure_type_counts),
                "success_rate": successful_count / max(len(all_chunks), 1),
                "average_retries_per_chunk": total_failures / max(len(self.failure_history), 1),
                "memory_pressure": self._memory_pressure
            }

    def reset_statistics(self) -> None:
        """Reset all retry statistics."""
        with self._lock:
            self.failure_history.clear()
            self.successful_chunks.clear()
            self.permanent_failures.clear()
            logger.info("Retry statistics reset")

    async def wait_for_retry(self, delay_seconds: float) -> None:
        """
        Asynchronously wait for retry delay.
        
        Args:
            delay_seconds: Delay in seconds
        """
        if delay_seconds > 0:
            logger.debug(f"Waiting {delay_seconds:.1f}s before retry")
            await asyncio.sleep(delay_seconds)

    def _get_max_retries_for_type(self, failure_type: FailureType) -> int:
        """Get maximum retries allowed for a specific failure type."""
        if (self.retry_policy.max_retries_by_type and 
            failure_type in self.retry_policy.max_retries_by_type):
            return self.retry_policy.max_retries_by_type[failure_type]
        return self.max_retries

    def get_failure_summary(self) -> Dict[str, Any]:
        """
        Get a summary of failures for debugging.
        
        Returns:
            Summary of failure patterns and trends
        """
        with self._lock:
            summary: dict[str, Any] = {
                "most_common_failures": [],
                "problematic_chunks": [],
                "failure_trends": {},
                "retry_effectiveness": {}
            }
            
            # Find most common failure types
            failure_counts: Counter[str] = Counter()
            for failures in self.failure_history.values():
                for failure in failures:
                    failure_counts[failure.failure_type.value] += 1
            
            summary["most_common_failures"] = failure_counts.most_common(5)
            
            # Find chunks with most failures
            chunk_failure_counts = {
                chunk_id: len(failures) 
                for chunk_id, failures in self.failure_history.items()
            }
            
            problematic = sorted(
                chunk_failure_counts.items(), 
                key=lambda x: x[1], 
                reverse=True
            )[:5]
            
            summary["problematic_chunks"] = problematic
            
            # Calculate retry effectiveness (success after failures)
            successful_after_failures = 0
            total_retried = 0
            
            for chunk_id in self.successful_chunks:
                if chunk_id in self.failure_history:
                    successful_after_failures += 1
                    total_retried += 1
            
            for chunk_id in self.permanent_failures:
                if chunk_id in self.failure_history:
                    total_retried += 1
            
            retry_effectiveness: dict[str, Any] = {}
            if total_retried > 0:
                retry_effectiveness["success_rate"] = successful_after_failures / total_retried
                retry_effectiveness["total_retried"] = total_retried
            else:
                retry_effectiveness["success_rate"] = 0.0
                retry_effectiveness["total_retried"] = 0
            summary["retry_effectiveness"] = retry_effectiveness
            
            return summary

    def __str__(self) -> str:
        """String representation of retry manager."""
        stats = self.get_retry_statistics()
        return (
            f"RetryManager(max_retries={self.max_retries}, "
            f"chunks={stats['total_chunks']}, "
            f"success_rate={stats['success_rate']:.1%})"
        )

    def __repr__(self) -> str:
        """Detailed string representation."""
        return (
            f"RetryManager("
            f"max_retries={self.max_retries}, "
            f"base_delay={self.base_delay}, "
            f"backoff_strategy={self.backoff_strategy.value}, "
            f"jitter={self.jitter}"
            f")"
        )