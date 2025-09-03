"""Memory monitor for enforcing 4GB memory limit across processes."""

from __future__ import annotations

import multiprocessing as mp
from multiprocessing.synchronize import Lock as LockType
import threading
from enum import Enum
from typing import Dict, List, Any, Optional, Callable
import time
from dataclasses import dataclass
from logging_config import get_logger

logger = get_logger("memory_monitor")


class MemoryPressureLevel(Enum):
    """Memory pressure levels based on usage percentage."""
    NORMAL = "normal"           # < 80%
    WARNING = "warning"         # 80-89%
    CRITICAL = "critical"       # 90-94%
    EMERGENCY = "emergency"     # >= 95%


@dataclass
class AllocationRecord:
    """Record of memory allocation/release for history tracking."""
    timestamp: float
    action: str  # "allocate" or "release"
    size: int
    tag: Optional[str] = None
    current_usage: int = 0


class MemoryMonitor:
    """
    Thread-safe memory monitor for enforcing hard memory limits.
    
    Tracks memory allocations atomically across multiple processes
    and enforces a strict 4GB memory limit with configurable safety margins.
    """
    
    def __init__(
        self, 
        max_memory_bytes: int = 4 * 1024**3,
        safety_margin_bytes: int = 200 * 1024**2,
        track_history: bool = False,
        on_warning: Optional[Callable] = None,
        on_critical: Optional[Callable] = None,
        on_emergency: Optional[Callable] = None
    ):
        """
        Initialize memory monitor.
        
        Args:
            max_memory_bytes: Maximum memory limit (default 4GB)
            safety_margin_bytes: Safety buffer (default 200MB)
            track_history: Whether to track allocation history
            on_warning: Callback for warning threshold (80%)
            on_critical: Callback for critical threshold (90%)
            on_emergency: Callback for emergency threshold (95%)
        """
        # Validate memory configuration
        if max_memory_bytes <= 0:
            raise ValueError(f"max_memory_bytes must be positive, got {max_memory_bytes}")
        if safety_margin_bytes < 0:
            raise ValueError(f"safety_margin_bytes must be non-negative, got {safety_margin_bytes}")
        if max_memory_bytes <= safety_margin_bytes:
            raise ValueError(
                f"max_memory_bytes ({max_memory_bytes}) must be greater than "
                f"safety_margin_bytes ({safety_margin_bytes}). "
                f"Effective limit would be {max_memory_bytes - safety_margin_bytes} bytes."
            )
        
        self.max_memory_bytes = max_memory_bytes
        self.safety_margin_bytes = safety_margin_bytes
        self.effective_limit = max_memory_bytes - safety_margin_bytes
        self.track_history = track_history
        
        # Track when we've already logged memory limit reached to avoid spam
        self._limit_reached_logged = False
        
        # Callbacks for threshold events
        self._on_warning = on_warning
        self._on_critical = on_critical
        self._on_emergency = on_emergency
        
        # Atomic shared memory counter for multiprocessing - use same context as other components
        self._mp_context = mp.get_context('spawn')
        self._current_usage = self._mp_context.Value('L', 0)  # Unsigned long
        self._usage_lock = self._mp_context.Lock()
        
        # Allocation history for debugging (if enabled)
        self._allocation_history: List[AllocationRecord] = []
        self._history_lock = threading.Lock()
        
        # Track last triggered threshold to avoid spam
        self._last_triggered_level = MemoryPressureLevel.NORMAL
        
        logger.info(
            f"MemoryMonitor initialized: max={max_memory_bytes/1024**3:.1f}GB, "
            f"effective={self.effective_limit/1024**3:.1f}GB"
        )

    def track_allocation(self, size_bytes: int, tag: Optional[str] = None) -> bool:
        """
        Track memory allocation atomically.
        
        Args:
            size_bytes: Number of bytes to allocate
            tag: Optional tag for debugging
            
        Returns:
            True if allocation was successful, False if it would exceed limits
        """
        if size_bytes <= 0:
            return True
            
        with self._usage_lock:
            current_usage = self._current_usage.value
            new_usage = current_usage + size_bytes
            
            # Check against effective limit (includes safety margin)
            if new_usage > self.effective_limit:
                # Only log the first time we hit the limit to avoid spam
                if not self._limit_reached_logged:
                    logger.warning(
                        f"Memory limit reached - blocking new allocations. "
                        f"Current: {current_usage/1024**2:.1f}MB, "
                        f"Limit: {self.effective_limit/1024**2:.1f}MB"
                    )
                    self._limit_reached_logged = True
                return False
            
            # Allocation is allowed
            self._current_usage.value = new_usage
            
            # Log ALL allocations temporarily for debugging
            logger.info(f"ALLOCATION: {size_bytes/1024**2:.1f}MB for '{tag}', "
                       f"usage: {current_usage/1024**2:.1f}MB -> {new_usage/1024**2:.1f}MB")
            
            # Reset limit reached flag since we successfully allocated
            if self._limit_reached_logged:
                self._limit_reached_logged = False
                logger.info("Memory allocation resumed - sufficient memory available")
            
            # Record in history if enabled
            if self.track_history:
                self._record_allocation("allocate", size_bytes, tag, new_usage)
            
            # Check for threshold triggers
            self._check_and_trigger_thresholds(new_usage)
            
            logger.debug(
                f"Memory allocated: {size_bytes/1024**2:.1f}MB, "
                f"Total: {new_usage/1024**2:.1f}MB "
                f"({self.get_usage_percent():.1f}%)"
            )
            
            return True

    def release_allocation(self, size_bytes: int, tag: Optional[str] = None) -> None:
        """
        Release memory allocation atomically.
        
        Args:
            size_bytes: Number of bytes to release
            tag: Optional tag for debugging
        """
        if size_bytes <= 0:
            return
            
        with self._usage_lock:
            current_usage = self._current_usage.value
            new_usage = max(0, current_usage - size_bytes)  # Prevent underflow
            self._current_usage.value = new_usage
            
            # DEBUG: Add explicit logging for memory releases
            logger.info(
                f"MEMORY_RELEASE: Released {size_bytes/1024**2:.1f}MB for {tag}. "
                f"Usage: {current_usage/1024**2:.1f}MB -> {new_usage/1024**2:.1f}MB"
            )
            
            # Record in history if enabled
            if self.track_history:
                self._record_allocation("release", size_bytes, tag, new_usage)
                
            logger.debug(
                f"Memory released: {size_bytes/1024**2:.1f}MB, "
                f"Total: {new_usage/1024**2:.1f}MB "
                f"({self.get_usage_percent():.1f}%)"
            )

    def get_current_usage(self) -> int:
        """Get current memory usage in bytes."""
        return self._current_usage.value

    def get_available_memory(self) -> int:
        """Get available memory in bytes (considering safety margin)."""
        return max(0, self.effective_limit - self._current_usage.value)

    def get_usage_percent(self) -> float:
        """Get memory usage as percentage of maximum."""
        if self.max_memory_bytes == 0:
            return 0.0
        return (self._current_usage.value / self.max_memory_bytes) * 100.0

    def get_pressure_level(self) -> MemoryPressureLevel:
        """Get current memory pressure level."""
        usage_percent = self.get_usage_percent()
        
        if usage_percent >= 95.0:
            return MemoryPressureLevel.EMERGENCY
        elif usage_percent >= 90.0:
            return MemoryPressureLevel.CRITICAL
        elif usage_percent >= 80.0:
            return MemoryPressureLevel.WARNING
        else:
            return MemoryPressureLevel.NORMAL

    def can_allocate(self, size_bytes: int) -> bool:
        """
        Check if allocation is possible without actually allocating.
        
        Args:
            size_bytes: Number of bytes to check
            
        Returns:
            True if allocation would succeed
        """
        if size_bytes <= 0:
            return True
            
        current_usage = self._current_usage.value
        return (current_usage + size_bytes) <= self.effective_limit

    def should_trigger_emergency_cleanup(self) -> bool:
        """Check if emergency cleanup should be triggered."""
        return self.get_pressure_level() == MemoryPressureLevel.EMERGENCY

    def reset(self) -> None:
        """Reset memory tracking (useful for testing)."""
        with self._usage_lock:
            self._current_usage.value = 0
            
        if self.track_history:
            with self._history_lock:
                self._allocation_history.clear()
                
        self._last_triggered_level = MemoryPressureLevel.NORMAL
        logger.info("Memory tracking reset")

    def get_memory_stats(self) -> Dict[str, Any]:
        """Get comprehensive memory statistics."""
        current_usage = self._current_usage.value
        usage_percent = self.get_usage_percent()
        pressure_level = self.get_pressure_level()
        
        return {
            "current_usage_bytes": current_usage,
            "current_usage_mb": current_usage / 1024**2,
            "current_usage_gb": current_usage / 1024**3,
            "max_memory_bytes": self.max_memory_bytes,
            "max_memory_gb": self.max_memory_bytes / 1024**3,
            "safety_margin_bytes": self.safety_margin_bytes,
            "safety_margin_mb": self.safety_margin_bytes / 1024**2,
            "effective_limit_bytes": self.effective_limit,
            "effective_limit_gb": self.effective_limit / 1024**3,
            "available_bytes": self.get_available_memory(),
            "available_mb": self.get_available_memory() / 1024**2,
            "available_gb": self.get_available_memory() / 1024**3,
            "usage_percent": usage_percent,
            "pressure_level": pressure_level.value,
            "emergency_cleanup_needed": self.should_trigger_emergency_cleanup()
        }

    def get_allocation_history(self) -> List[Dict[str, Any]]:
        """Get allocation history (if tracking enabled)."""
        if not self.track_history:
            return []
            
        with self._history_lock:
            return [
                {
                    "timestamp": record.timestamp,
                    "action": record.action,
                    "size": record.size,
                    "size_mb": record.size / 1024**2,
                    "tag": record.tag,
                    "current_usage": record.current_usage,
                    "current_usage_mb": record.current_usage / 1024**2
                }
                for record in self._allocation_history
            ]

    def _record_allocation(
        self, 
        action: str, 
        size_bytes: int, 
        tag: Optional[str], 
        current_usage: int
    ) -> None:
        """Record allocation in history (internal method)."""
        if not self.track_history:
            return
            
        record = AllocationRecord(
            timestamp=time.time(),
            action=action,
            size=size_bytes,
            tag=tag,
            current_usage=current_usage
        )
        
        with self._history_lock:
            self._allocation_history.append(record)
            
            # Limit history size to prevent memory issues
            max_history = 1000
            if len(self._allocation_history) > max_history:
                self._allocation_history = self._allocation_history[-max_history:]

    def _check_and_trigger_thresholds(self, current_usage: int) -> None:
        """Check and trigger threshold callbacks if needed."""
        current_level = self.get_pressure_level()
        
        # Only trigger if we've moved to a higher pressure level
        if current_level.value != self._last_triggered_level.value:
            level_order = {
                MemoryPressureLevel.NORMAL: 0,
                MemoryPressureLevel.WARNING: 1,
                MemoryPressureLevel.CRITICAL: 2,
                MemoryPressureLevel.EMERGENCY: 3
            }
            
            if level_order[current_level] > level_order[self._last_triggered_level]:
                # Trigger appropriate callback
                if current_level == MemoryPressureLevel.WARNING and self._on_warning:
                    self._on_warning()
                elif current_level == MemoryPressureLevel.CRITICAL and self._on_critical:
                    self._on_critical()
                elif current_level == MemoryPressureLevel.EMERGENCY and self._on_emergency:
                    self._on_emergency()
                
                self._last_triggered_level = current_level
                
                logger.warning(
                    f"Memory pressure level changed to {current_level.value.upper()}: "
                    f"{self.get_usage_percent():.1f}% usage "
                    f"({current_usage/1024**2:.1f}MB/{self.max_memory_bytes/1024**2:.1f}MB)"
                )

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        # Log final stats
        stats = self.get_memory_stats()
        logger.info(
            f"MemoryMonitor cleanup: Final usage {stats['usage_percent']:.1f}% "
            f"({stats['current_usage_mb']:.1f}MB)"
        )

    def __str__(self) -> str:
        """String representation of memory monitor."""
        return (
            f"MemoryMonitor(usage={self.get_usage_percent():.1f}%, "
            f"level={self.get_pressure_level().value})"
        )

    def __repr__(self) -> str:
        """Detailed string representation."""
        stats = self.get_memory_stats()
        return (
            f"MemoryMonitor("
            f"current={stats['current_usage_mb']:.1f}MB, "
            f"max={stats['max_memory_gb']:.1f}GB, "
            f"effective={stats['effective_limit_gb']:.1f}GB, "
            f"pressure={stats['pressure_level']}"
            f")"
        )
    
    def cleanup(self) -> None:
        """Clean up multiprocessing resources to prevent leaks."""
        try:
            # Reset the shared memory value to release resources
            with self._usage_lock:
                self._current_usage.value = 0
            logger.debug("MemoryMonitor resources cleaned up")
        except Exception as e:
            logger.warning(f"Error during MemoryMonitor cleanup: {e}")