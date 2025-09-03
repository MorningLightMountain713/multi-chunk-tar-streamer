"""Backpressure coordinator for memory-based flow control across components."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Optional, Callable, Any
import logging

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from chunk_download_manager import ChunkDownloadManager
# Priority system removed

# TYPE_CHECKING import to avoid circular import issues
if False:  # TYPE_CHECKING
    from chunked_streamer import StreamerConfig


logger = logging.getLogger(__name__)


class BackpressureAction(Enum):
    """Actions for backpressure control."""
    MAINTAIN = "maintain"
    REDUCE_CONCURRENCY = "reduce_concurrency"
    INCREASE_CONCURRENCY = "increase_concurrency"
    PAUSE_DOWNLOADS = "pause_downloads"
    RESUME_DOWNLOADS = "resume_downloads"
    EMERGENCY_CLEANUP = "emergency_cleanup"


class BackpressureError(Exception):
    """Exception raised during backpressure coordination."""
    pass


@dataclass
class BackpressureConfig:
    """Configuration for backpressure coordinator."""
    check_interval_seconds: float = 2.0
    memory_warning_threshold: float = 0.8
    memory_critical_threshold: float = 0.9
    memory_emergency_threshold: float = 0.95
    max_concurrent_downloads: int = 10
    min_concurrent_downloads: int = 1
    download_success_rate_threshold: float = 0.7
    adaptive_adjustment_factor: float = 0.2
    emergency_cleanup_delay_seconds: float = 5.0
    enable_adaptive_concurrency: bool = True
    enable_emergency_actions: bool = True
    
    def __post_init__(self):
        """Validate configuration values."""
        if self.check_interval_seconds <= 0.0:
            raise ValueError(f"check_interval_seconds must be > 0, got {self.check_interval_seconds}")
        
        if not (0.0 <= self.memory_warning_threshold <= 1.0):
            raise ValueError(f"memory_warning_threshold must be between 0 and 1, got {self.memory_warning_threshold}")
        
        if self.memory_critical_threshold <= self.memory_warning_threshold:
            raise ValueError(f"memory_critical_threshold must be > memory_warning_threshold")
        
        if self.memory_emergency_threshold <= self.memory_critical_threshold:
            raise ValueError(f"memory_emergency_threshold must be > memory_critical_threshold")
        
        if self.max_concurrent_downloads <= self.min_concurrent_downloads:
            raise ValueError(f"max_concurrent_downloads must be > min_concurrent_downloads")
        
        if not (0.0 <= self.download_success_rate_threshold <= 1.0):
            raise ValueError(f"download_success_rate_threshold must be between 0 and 1")
        
        if not (0.0 <= self.adaptive_adjustment_factor <= 1.0):
            raise ValueError(f"adaptive_adjustment_factor must be between 0 and 1")


@dataclass
class ComponentThresholds:
    """Thresholds for different components."""
    memory_thresholds: Dict[str, float] = field(default_factory=lambda: {
        "warning": 0.8,
        "critical": 0.9,
        "emergency": 0.95
    })
    concurrency_thresholds: Dict[str, int] = field(default_factory=lambda: {
        "min": 1,
        "max": 10,
        "optimal": 5
    })
    performance_thresholds: Dict[str, float] = field(default_factory=lambda: {
        "min_success_rate": 0.7,
        "target_success_rate": 0.9
    })


@dataclass
class BackpressureSignal:
    """Signal for backpressure coordination."""
    action: BackpressureAction
    reason: str
    severity: float
    recommended_concurrency: Optional[int] = None
    memory_usage_percent: Optional[float] = None
    suggested_delay_seconds: Optional[float] = None
    component_specific_data: Optional[Dict[str, Any]] = None
    timestamp: float = field(default_factory=time.time)
    
    def is_urgent(self) -> bool:
        """Check if signal is urgent (requires immediate attention)."""
        return self.severity >= 0.8 or self.action in {
            BackpressureAction.PAUSE_DOWNLOADS,
            BackpressureAction.EMERGENCY_CLEANUP
        }
    
    def requires_immediate_action(self) -> bool:
        """Check if signal requires immediate action."""
        return self.severity >= 0.95 or self.action == BackpressureAction.EMERGENCY_CLEANUP


@dataclass
class BackpressureMetrics:
    """Metrics for backpressure system monitoring."""
    memory_usage_percent: float
    active_downloads: int
    download_success_rate: float
    current_concurrency: int
    recommended_concurrency: int
    pressure_level: MemoryPressureLevel
    timestamp: float = field(default_factory=time.time)
    
    def needs_adjustment(self) -> bool:
        """Check if system needs adjustment."""
        return (
            self.current_concurrency != self.recommended_concurrency or
            self.pressure_level in {MemoryPressureLevel.WARNING, MemoryPressureLevel.CRITICAL, MemoryPressureLevel.EMERGENCY} or
            self.download_success_rate < 0.7
        )
    
    def needs_concurrency_reduction(self) -> bool:
        """Check if concurrency needs to be reduced."""
        return (
            self.current_concurrency > self.recommended_concurrency or
            self.pressure_level in {MemoryPressureLevel.CRITICAL, MemoryPressureLevel.EMERGENCY} or
            self.download_success_rate < 0.6
        )


@dataclass
class AdaptiveSettings:
    """Adaptive settings for dynamic adjustment."""
    current_concurrency: int = 5
    optimal_concurrency: int = 5
    adjustment_history: List[float] = field(default_factory=list)
    last_adjustment_time: Optional[float] = None
    stabilization_period: float = 30.0
    max_history_size: int = 10
    
    def is_stable(self) -> bool:
        """Check if system is stable (no recent adjustments)."""
        if self.last_adjustment_time is None:
            return True
        
        return (time.time() - self.last_adjustment_time) > self.stabilization_period
    
    def record_adjustment(self, adjustment: float, new_concurrency: int) -> None:
        """Record a concurrency adjustment."""
        self.adjustment_history.append(adjustment)
        if len(self.adjustment_history) > self.max_history_size:
            self.adjustment_history.pop(0)
        
        self.current_concurrency = max(1, int(new_concurrency))  # Ensure integer and minimum 1
        self.last_adjustment_time = time.time()
    
    def get_recent_trend(self) -> float:
        """Get recent adjustment trend (positive = increasing, negative = decreasing)."""
        if len(self.adjustment_history) < 3:
            return 0.0
        
        recent = self.adjustment_history[-3:]
        return sum(recent) / len(recent)


class BackpressureCoordinator:
    """
    Coordinates backpressure across components based on memory usage.
    
    Monitors memory pressure and adjusts component behavior to maintain
    system stability within memory limits while optimizing performance.
    """
    
    def __init__(
        self,
        memory_monitor: MemoryMonitor,
        download_manager: ChunkDownloadManager,
        config: BackpressureConfig,
        streamer_config: 'StreamerConfig'
    ):
        """
        Initialize backpressure coordinator.
        
        Args:
            memory_monitor: Memory monitor for pressure detection
            download_manager: Download manager to control
            config: Backpressure configuration
            streamer_config: StreamerConfig to get max_concurrent_downloads from
        """
        self.memory_monitor = memory_monitor
        self.download_manager = download_manager
        self.config = config
        
        # Override config max_concurrent_downloads with value from StreamerConfig
        # This ensures BackpressureCoordinator respects user-configured limit
        self.config.max_concurrent_downloads = streamer_config.max_concurrent_downloads
        
        # State tracking
        self._running = False
        self._emergency_mode = False
        self._emergency_start_time: Optional[float] = None
        self._monitor_task: Optional[asyncio.Task] = None
        
        # Adaptive settings
        self._adaptive_settings = AdaptiveSettings(
            current_concurrency=config.max_concurrent_downloads,
            optimal_concurrency=config.max_concurrent_downloads
        )
        
        # Signal and metrics history
        self._signal_history: List[BackpressureSignal] = []
        self._metrics_history: List[BackpressureMetrics] = []
        self._pressure_callbacks: List[Callable[[BackpressureSignal], None]] = []
        
        # Statistics
        self._stats = {
            "total_signals": 0,
            "emergency_activations": 0,
            "concurrency_adjustments": 0,
            "downloads_paused": 0,
            "downloads_resumed": 0,
            "start_time": time.time()
        }
        
        logger.info(
            f"BackpressureCoordinator initialized: "
            f"check_interval={config.check_interval_seconds}s, "
            f"adaptive={config.enable_adaptive_concurrency}, "
            f"emergency={config.enable_emergency_actions}"
        )
    
    def start(self) -> None:
        """Start the backpressure coordinator."""
        if self._running:
            logger.warning("Backpressure coordinator already running")
            return
        
        self._running = True
        self._emergency_mode = False
        
        # Start monitoring task if event loop is available
        try:
            loop = asyncio.get_running_loop()
            self._monitor_task = asyncio.create_task(self._monitor_loop())
        except RuntimeError:
            # No event loop running - monitoring will be handled manually
            self._monitor_task = None
        
        logger.info("Backpressure coordinator started")
    
    def stop(self) -> None:
        """Stop the backpressure coordinator."""
        if not self._running:
            return
        
        self._running = False
        
        # Cancel monitoring task
        if self._monitor_task:
            self._monitor_task.cancel()
            self._monitor_task = None
        
        logger.info("Backpressure coordinator stopped")
    
    def is_running(self) -> bool:
        """Check if coordinator is running."""
        return self._running
    
    def is_emergency_mode(self) -> bool:
        """Check if coordinator is in emergency mode."""
        return self._emergency_mode
    
    async def _monitor_loop(self) -> None:
        """Main monitoring loop."""
        try:
            while self._running:
                await self._monitor_and_adjust_once()
                await asyncio.sleep(self.config.check_interval_seconds)
        except asyncio.CancelledError:
            logger.info("Backpressure monitoring loop cancelled")
        except Exception as e:
            logger.error(f"Error in backpressure monitoring loop: {e}")
    
    async def _monitor_and_adjust_once(self) -> None:
        """Perform one iteration of monitoring and adjustment."""
        try:
            # Analyze current system pressure
            signal = await self.analyze_system_pressure()
            
            # Store signal in history
            self._signal_history.append(signal)
            self._stats["total_signals"] += 1
            
            # Apply backpressure signal
            await self.apply_backpressure_signal(signal)
            
            # Check for emergency recovery if needed
            if self._emergency_mode:
                await self._check_emergency_recovery()
            
            # Cleanup old data
            self._cleanup_old_signals()
            self._cleanup_old_metrics()
            
        except Exception as e:
            logger.error(f"Error in backpressure monitoring iteration: {e}")
    
    async def analyze_system_pressure(self) -> BackpressureSignal:
        """
        Analyze current system pressure and generate backpressure signal.
        
        Returns:
            BackpressureSignal with recommended action
        """
        # Get current metrics
        memory_usage = self.memory_monitor.get_usage_percent()
        pressure_level = self.memory_monitor.get_pressure_level()
        
        # Get component statistics
        download_stats = self.download_manager.get_download_statistics()
        
        # Determine action based on pressure level
        if pressure_level == MemoryPressureLevel.EMERGENCY or memory_usage >= self.config.memory_emergency_threshold * 100:
            return BackpressureSignal(
                action=BackpressureAction.EMERGENCY_CLEANUP,
                reason=f"Emergency memory pressure: {memory_usage:.1f}%",
                severity=0.95 + (memory_usage / 100 - 0.95) * 0.05,
                memory_usage_percent=memory_usage,
                suggested_delay_seconds=self.config.emergency_cleanup_delay_seconds
            )
        
        elif pressure_level == MemoryPressureLevel.CRITICAL or memory_usage >= self.config.memory_critical_threshold * 100:
            # NEVER pause active downloads - they need to complete to free memory
            # Instead, just reduce concurrency to prevent new submissions
            return BackpressureSignal(
                action=BackpressureAction.REDUCE_CONCURRENCY,
                reason=f"Critical memory pressure: {memory_usage:.1f}% - preventing new downloads",
                severity=0.9 + (memory_usage / 100 - 0.9) * 0.1,
                memory_usage_percent=memory_usage,
                recommended_concurrency=0  # Prevent new download submissions
            )
        
        elif pressure_level == MemoryPressureLevel.WARNING or memory_usage >= self.config.memory_warning_threshold * 100:
            optimal_concurrency = await self.calculate_optimal_concurrency()
            return BackpressureSignal(
                action=BackpressureAction.REDUCE_CONCURRENCY,
                reason=f"High memory pressure: {memory_usage:.1f}%",
                severity=0.8 + (memory_usage / 100 - 0.8) * 0.1,
                memory_usage_percent=memory_usage,
                recommended_concurrency=optimal_concurrency
            )
        
        else:
            # Normal operation - check if we can increase concurrency
            if self.config.enable_adaptive_concurrency:
                optimal_concurrency = await self.calculate_optimal_concurrency()
                current_concurrency = self._adaptive_settings.current_concurrency
                
                if optimal_concurrency > current_concurrency and self._adaptive_settings.is_stable():
                    return BackpressureSignal(
                        action=BackpressureAction.INCREASE_CONCURRENCY,
                        reason=f"Memory pressure low, performance good: {memory_usage:.1f}%",
                        severity=0.2,
                        memory_usage_percent=memory_usage,
                        recommended_concurrency=optimal_concurrency
                    )
            
            return BackpressureSignal(
                action=BackpressureAction.MAINTAIN,
                reason=f"Normal operation: {memory_usage:.1f}%",
                severity=memory_usage / 100,
                memory_usage_percent=memory_usage,
                recommended_concurrency=self._adaptive_settings.current_concurrency
            )
    
    async def apply_backpressure_signal(self, signal: BackpressureSignal) -> None:
        """
        Apply a backpressure signal to the system.
        
        Args:
            signal: Backpressure signal to apply
        """
        logger.debug(f"Applying backpressure signal: {signal.action.value} (severity: {signal.severity:.2f})")
        
        # Notify callbacks
        for callback in self._pressure_callbacks:
            try:
                callback(signal)
            except Exception as e:
                logger.error(f"Error in pressure callback: {e}")
        
        # Apply action
        if signal.action == BackpressureAction.EMERGENCY_CLEANUP:
            await self._trigger_emergency_mode(signal)
        
        # Removed PAUSE_DOWNLOADS and RESUME_DOWNLOADS - never pause active downloads
        # They need to complete to free memory. Only prevent new submissions via concurrency control.
        
        elif signal.action == BackpressureAction.REDUCE_CONCURRENCY:
            if signal.recommended_concurrency is not None:
                # For urgent signals, apply immediate adjustment
                if signal.is_urgent():
                    new_concurrency = max(
                        self.config.min_concurrent_downloads,
                        signal.recommended_concurrency
                    )
                    self._adaptive_settings.current_concurrency = new_concurrency
                    self._stats["concurrency_adjustments"] += 1
                    
                    # Apply the new concurrency limit to the download manager
                    self.download_manager.update_concurrency_limit(new_concurrency)
                else:
                    await self._adjust_concurrency(signal.recommended_concurrency, signal.reason)
        
        elif signal.action == BackpressureAction.INCREASE_CONCURRENCY:
            if signal.recommended_concurrency is not None:
                await self._adjust_concurrency(signal.recommended_concurrency, signal.reason)
        
        # MAINTAIN action requires no specific action
    
    async def _trigger_emergency_mode(self, signal: BackpressureSignal) -> None:
        """Trigger emergency mode."""
        if not self.config.enable_emergency_actions:
            logger.warning("Emergency actions disabled, skipping emergency mode")
            return
        
        if not self._emergency_mode:
            self._emergency_mode = True
            self._emergency_start_time = time.time()
            self._stats["emergency_activations"] += 1
            
            logger.critical(f"EMERGENCY MODE ACTIVATED: {signal.reason}")
            
            # Pause all downloads immediately
            if not self.download_manager.is_paused():
                self.download_manager.pause()
                self._stats["downloads_paused"] += 1
            
            # Schedule emergency cleanup if specified
            if signal.suggested_delay_seconds:
                await asyncio.sleep(signal.suggested_delay_seconds)
    
    async def _check_emergency_recovery(self) -> None:
        """Check if system can recover from emergency mode."""
        if not self._emergency_mode:
            return
        
        # Check if memory pressure has decreased significantly
        memory_usage = self.memory_monitor.get_usage_percent()
        pressure_level = self.memory_monitor.get_pressure_level()
        
        # Recovery condition: memory back to normal or warning level
        can_recover = (
            pressure_level in {MemoryPressureLevel.NORMAL, MemoryPressureLevel.WARNING} and
            memory_usage < self.config.memory_warning_threshold * 100
        )
        
        if can_recover:
            self._emergency_mode = False
            self._emergency_start_time = None
            
            logger.info(f"Emergency mode deactivated - memory: {memory_usage:.1f}%")
            
            # Resume downloads - they were paused during emergency
            self.download_manager.resume()
            self._stats["downloads_resumed"] += 1
    
    async def calculate_optimal_concurrency(self) -> int:
        """
        Calculate optimal concurrency based on current conditions.
        
        Returns:
            Optimal concurrency level
        """
        if not self.config.enable_adaptive_concurrency:
            return self.config.max_concurrent_downloads
        
        # Base calculation on memory usage
        memory_usage = self.memory_monitor.get_usage_percent() / 100
        memory_factor = max(0.1, 1.0 - memory_usage)
        
        # Factor in download performance
        download_stats = self.download_manager.get_download_statistics()
        success_rate = download_stats.get("success_rate", 0.9)
        performance_factor = success_rate if success_rate >= self.config.download_success_rate_threshold else success_rate * 0.5
        
        # Calculate base optimal concurrency
        max_concurrency = self.config.max_concurrent_downloads
        base_optimal = int(max_concurrency * memory_factor * performance_factor)
        
        # Apply bounds
        optimal = max(
            self.config.min_concurrent_downloads,
            min(base_optimal, self.config.max_concurrent_downloads)
        )
        
        # Consider recent adjustment history
        if not self._adaptive_settings.is_stable():
            # If recently adjusted, be more conservative
            current = self._adaptive_settings.current_concurrency
            trend = self._adaptive_settings.get_recent_trend()
            
            if trend < 0:  # Recent downward trend
                optimal = min(optimal, current)
            elif trend > 0:  # Recent upward trend
                optimal = min(optimal, current + 1)  # Gradual increase
        
        return optimal
    
    async def _adjust_concurrency(self, target_concurrency: int, reason: str) -> None:
        """Adjust system concurrency."""
        current = self._adaptive_settings.current_concurrency
        
        if target_concurrency == current:
            return
        
        # Calculate gradual adjustment
        adjustment_factor = self.config.adaptive_adjustment_factor
        max_change = max(1, int((self.config.max_concurrent_downloads - self.config.min_concurrent_downloads) * adjustment_factor))
        
        if target_concurrency > current:
            # Gradual increase
            new_concurrency = min(target_concurrency, current + max_change)
        else:
            # Gradual decrease
            new_concurrency = max(target_concurrency, current - max_change)
        
        # Apply bounds
        new_concurrency = max(
            self.config.min_concurrent_downloads,
            min(new_concurrency, self.config.max_concurrent_downloads)
        )
        
        # Record adjustment
        adjustment = new_concurrency - current
        self._adaptive_settings.record_adjustment(adjustment, new_concurrency)
        self._stats["concurrency_adjustments"] += 1
        
        # Apply the new concurrency limit to the download manager
        self.download_manager.update_concurrency_limit(new_concurrency)
        
        logger.info(f"Concurrency adjusted: {current} -> {new_concurrency} ({reason})")
    
    def get_backpressure_metrics(self) -> BackpressureMetrics:
        """
        Get current backpressure metrics.
        
        Returns:
            Current system metrics
        """
        download_stats = self.download_manager.get_download_statistics()
        
        metrics = BackpressureMetrics(
            memory_usage_percent=self.memory_monitor.get_usage_percent(),
            active_downloads=download_stats.get("active_downloads", 0),
            download_success_rate=download_stats.get("success_rate", 0.0),
            current_concurrency=self._adaptive_settings.current_concurrency,
            recommended_concurrency=self._adaptive_settings.optimal_concurrency,
            pressure_level=self.memory_monitor.get_pressure_level()
        )
        
        # Store in history
        self._metrics_history.append(metrics)
        
        return metrics
    
    def get_current_concurrency(self) -> int:
        """
        Get the current concurrency limit.
        
        Returns:
            Current maximum concurrent downloads allowed
        """
        return self._adaptive_settings.current_concurrency
    
    def get_coordination_statistics(self) -> Dict[str, Any]:
        """
        Get coordination statistics.
        
        Returns:
            Dictionary with coordination statistics
        """
        current_time = time.time()
        elapsed_time = current_time - self._stats["start_time"]
        
        # Calculate average memory usage from recent metrics
        recent_metrics = self._metrics_history[-10:] if self._metrics_history else []
        avg_memory = sum(m.memory_usage_percent for m in recent_metrics) / len(recent_metrics) if recent_metrics else 0.0
        
        stats = self._stats.copy()
        stats.update({
            "elapsed_time": elapsed_time,
            "average_memory_usage": avg_memory,
            "current_concurrency": self._adaptive_settings.current_concurrency,
            "optimal_concurrency": self._adaptive_settings.optimal_concurrency,
            "recent_signals": len(self._signal_history),
            "is_running": self._running,
            "is_emergency_mode": self._emergency_mode,
            "pressure_callbacks": len(self._pressure_callbacks)
        })
        
        return stats
    
    def register_pressure_callback(self, callback: Callable[[BackpressureSignal], None]) -> None:
        """
        Register a callback for pressure signals.
        
        Args:
            callback: Function to call when pressure signals are generated
        """
        self._pressure_callbacks.append(callback)
        logger.debug(f"Registered pressure callback: {callback.__name__}")
    
    def unregister_pressure_callback(self, callback: Callable[[BackpressureSignal], None]) -> None:
        """
        Unregister a pressure callback.
        
        Args:
            callback: Function to remove from callbacks
        """
        if callback in self._pressure_callbacks:
            self._pressure_callbacks.remove(callback)
            logger.debug(f"Unregistered pressure callback: {callback.__name__}")
    
    async def check_component_health(self) -> Dict[str, Any]:
        """
        Check health of managed components.
        
        Returns:
            Dictionary with component health status
        """
        health_status: Dict[str, Any] = {
            "overall_healthy": True,
            "failed_components": [],
            "component_status": {}
        }
        
        # Check download manager
        dm_healthy = self.download_manager.is_running()
        health_status["component_status"]["download_manager"] = {
            "healthy": dm_healthy,
            "running": dm_healthy,
            "paused": self.download_manager.is_paused() if dm_healthy else False
        }
        
        if not dm_healthy:
            health_status["overall_healthy"] = False
            health_status["failed_components"].append("download_manager")
        
        health_status["download_manager_healthy"] = dm_healthy
        
        # Priority system removed - no stats needed
        
        # Check memory monitor
        try:
            memory_usage = self.memory_monitor.get_usage_percent()
            pressure_level = self.memory_monitor.get_pressure_level()
            mm_healthy = True
        except Exception:
            mm_healthy = False
            memory_usage = 0.0
            pressure_level = MemoryPressureLevel.NORMAL
        
        health_status["component_status"]["memory_monitor"] = {
            "healthy": mm_healthy,
            "memory_usage_percent": memory_usage,
            "pressure_level": pressure_level.value if pressure_level else "unknown"
        }
        
        if not mm_healthy:
            health_status["overall_healthy"] = False
            health_status["failed_components"].append("memory_monitor")
        
        return health_status
    
    def _cleanup_old_signals(self, max_signals: int = 100) -> None:
        """Clean up old signals to limit memory usage."""
        if len(self._signal_history) > max_signals:
            # Keep only the most recent signals
            self._signal_history = self._signal_history[-max_signals:]
    
    def _cleanup_old_metrics(self, max_metrics: int = 50) -> None:
        """Clean up old metrics to limit memory usage."""
        if len(self._metrics_history) > max_metrics:
            # Keep only the most recent metrics
            self._metrics_history = self._metrics_history[-max_metrics:]
    
    def __enter__(self):
        """Context manager entry."""
        self.start()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit with cleanup."""
        self.stop()
    
    def __str__(self) -> str:
        """String representation."""
        status = "running" if self._running else "stopped"
        if self._emergency_mode:
            status += " (EMERGENCY)"
        return f"BackpressureCoordinator({self._adaptive_settings.current_concurrency} concurrency, {status})"
    
    def __repr__(self) -> str:
        """Detailed string representation."""
        stats = self.get_coordination_statistics()
        return (
            f"BackpressureCoordinator("
            f"concurrency={stats['current_concurrency']}, "
            f"signals={stats['total_signals']}, "
            f"emergency_activations={stats['emergency_activations']}, "
            f"memory={stats.get('average_memory_usage', 0):.1f}%"
            f")"
        )