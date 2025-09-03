"""Tests for backpressure coordinator."""

from __future__ import annotations

import asyncio
import pytest
from unittest.mock import Mock, AsyncMock, call
from dataclasses import dataclass
from typing import List, Dict, Optional, Callable
import time

from memory_monitor import MemoryMonitor, MemoryPressureLevel
from chunk_download_manager import ChunkDownloadManager
from backpressure_coordinator import (
    BackpressureCoordinator,
    BackpressureConfig,
    BackpressureAction,
    BackpressureSignal,
    BackpressureMetrics,
    BackpressureError,
    ComponentThresholds,
    AdaptiveSettings
)


@pytest.fixture
def memory_monitor():
    """Mock memory monitor."""
    monitor = Mock(spec=MemoryMonitor)
    monitor.get_pressure_level.return_value = MemoryPressureLevel.NORMAL
    monitor.get_current_usage.return_value = 1024 * 1024 * 1024  # 1GB
    monitor.get_available_memory.return_value = 3 * 1024 * 1024 * 1024  # 3GB
    monitor.get_usage_percent.return_value = 25.0
    monitor.should_trigger_emergency_cleanup.return_value = False
    return monitor


@pytest.fixture
def download_manager():
    """Mock download manager."""
    manager = Mock(spec=ChunkDownloadManager)
    manager.is_running.return_value = True
    manager.is_paused.return_value = False
    manager.pause = Mock()
    manager.resume = Mock()
    manager.get_download_statistics.return_value = {
        "active_downloads": 3,
        "success_rate": 0.95,
        "failure_rate": 0.05,
        "average_download_speed_mbps": 50.0
    }
    return manager


@pytest.fixture
def streamer_config():
    """Mock streamer config."""
    config = Mock()
    config.max_concurrent_downloads = 5
    return config


@pytest.fixture
def backpressure_config():
    """Default backpressure configuration."""
    return BackpressureConfig(
        check_interval_seconds=1.0,
        memory_warning_threshold=0.8,
        memory_critical_threshold=0.9,
        memory_emergency_threshold=0.95,
        max_concurrent_downloads=5,
        min_concurrent_downloads=1,
        download_success_rate_threshold=0.8,
        adaptive_adjustment_factor=0.1,
        emergency_cleanup_delay_seconds=2.0,
        enable_adaptive_concurrency=True,
        enable_emergency_actions=True
    )


@pytest.fixture
def backpressure_coordinator(memory_monitor, download_manager, streamer_config, backpressure_config):
    """Backpressure coordinator instance."""
    return BackpressureCoordinator(
        memory_monitor=memory_monitor,
        download_manager=download_manager,
        config=backpressure_config,
        streamer_config=streamer_config
    )


class TestBackpressureConfig:
    """Test backpressure configuration."""

    def test_default_config(self):
        """Test default configuration values."""
        config = BackpressureConfig()
        assert config.check_interval_seconds == 2.0
        assert config.memory_warning_threshold == 0.8
        assert config.memory_critical_threshold == 0.9
        assert config.memory_emergency_threshold == 0.95
        assert config.max_concurrent_downloads == 10
        assert config.min_concurrent_downloads == 1
        assert config.download_success_rate_threshold == 0.7
        assert config.adaptive_adjustment_factor == 0.2
        assert config.emergency_cleanup_delay_seconds == 5.0
        assert config.enable_adaptive_concurrency is True
        assert config.enable_emergency_actions is True

    def test_custom_config(self):
        """Test custom configuration values."""
        config = BackpressureConfig(
            check_interval_seconds=0.5,
            memory_warning_threshold=0.75,
            memory_critical_threshold=0.85,
            memory_emergency_threshold=0.92,
            max_concurrent_downloads=8,
            min_concurrent_downloads=2,
            download_success_rate_threshold=0.85,
            adaptive_adjustment_factor=0.15,
            emergency_cleanup_delay_seconds=3.0,
            enable_adaptive_concurrency=False,
            enable_emergency_actions=False
        )
        assert config.check_interval_seconds == 0.5
        assert config.memory_warning_threshold == 0.75
        assert config.memory_critical_threshold == 0.85
        assert config.memory_emergency_threshold == 0.92
        assert config.max_concurrent_downloads == 8
        assert config.min_concurrent_downloads == 2
        assert config.download_success_rate_threshold == 0.85
        assert config.adaptive_adjustment_factor == 0.15
        assert config.emergency_cleanup_delay_seconds == 3.0
        assert config.enable_adaptive_concurrency is False
        assert config.enable_emergency_actions is False

    def test_config_validation(self):
        """Test configuration validation."""
        with pytest.raises(ValueError, match="check_interval_seconds must be > 0"):
            BackpressureConfig(check_interval_seconds=0.0)

        with pytest.raises(ValueError, match="memory_warning_threshold must be between 0 and 1"):
            BackpressureConfig(memory_warning_threshold=1.5)

        with pytest.raises(ValueError, match="memory_critical_threshold must be > memory_warning_threshold"):
            BackpressureConfig(memory_warning_threshold=0.9, memory_critical_threshold=0.8)

        with pytest.raises(ValueError, match="memory_emergency_threshold must be > memory_critical_threshold"):
            BackpressureConfig(memory_critical_threshold=0.9, memory_emergency_threshold=0.85)

        with pytest.raises(ValueError, match="max_concurrent_downloads must be > min_concurrent_downloads"):
            BackpressureConfig(max_concurrent_downloads=2, min_concurrent_downloads=5)


class TestBackpressureSignal:
    """Test backpressure signal data structure."""

    def test_backpressure_signal_creation(self):
        """Test backpressure signal creation."""
        signal = BackpressureSignal(
            action=BackpressureAction.REDUCE_CONCURRENCY,
            reason="High memory usage",
            severity=0.8,
            recommended_concurrency=3,
            memory_usage_percent=85.0,
            suggested_delay_seconds=2.0
        )
        
        assert signal.action == BackpressureAction.REDUCE_CONCURRENCY
        assert signal.reason == "High memory usage"
        assert signal.severity == 0.8
        assert signal.recommended_concurrency == 3
        assert signal.memory_usage_percent == 85.0
        assert signal.suggested_delay_seconds == 2.0
        assert signal.timestamp is not None

    def test_backpressure_signal_urgency_methods(self):
        """Test backpressure signal urgency methods."""
        normal_signal = BackpressureSignal(
            action=BackpressureAction.MAINTAIN,
            reason="Normal operation",
            severity=0.3
        )
        assert not normal_signal.is_urgent()
        assert not normal_signal.requires_immediate_action()

        urgent_signal = BackpressureSignal(
            action=BackpressureAction.EMERGENCY_CLEANUP,
            reason="Memory emergency",
            severity=0.95
        )
        assert urgent_signal.is_urgent()
        assert urgent_signal.requires_immediate_action()

        critical_signal = BackpressureSignal(
            action=BackpressureAction.PAUSE_DOWNLOADS,
            reason="Critical memory usage",
            severity=0.85
        )
        assert critical_signal.is_urgent()
        assert not critical_signal.requires_immediate_action()


class TestBackpressureMetrics:
    """Test backpressure metrics tracking."""

    def test_backpressure_metrics_creation(self):
        """Test backpressure metrics creation."""
        metrics = BackpressureMetrics(
            memory_usage_percent=75.0,
            active_downloads=4,
            download_success_rate=0.92,
            current_concurrency=5,
            recommended_concurrency=4,
            pressure_level=MemoryPressureLevel.WARNING
        )
        
        assert metrics.memory_usage_percent == 75.0
        assert metrics.active_downloads == 4
        assert metrics.download_success_rate == 0.92
        assert metrics.current_concurrency == 5
        assert metrics.recommended_concurrency == 4
        assert metrics.pressure_level == MemoryPressureLevel.WARNING
        assert metrics.timestamp is not None

    def test_backpressure_metrics_needs_adjustment(self):
        """Test metrics adjustment detection."""
        metrics = BackpressureMetrics(
            memory_usage_percent=85.0,
            active_downloads=8,
            download_success_rate=0.6,
            current_concurrency=8,
            recommended_concurrency=4,
            pressure_level=MemoryPressureLevel.CRITICAL
        )
        
        assert metrics.needs_adjustment()
        assert metrics.needs_concurrency_reduction()

    def test_backpressure_metrics_stable_operation(self):
        """Test metrics for stable operation."""
        metrics = BackpressureMetrics(
            memory_usage_percent=70.0,
            active_downloads=4,
            download_success_rate=0.95,
            current_concurrency=4,
            recommended_concurrency=4,
            pressure_level=MemoryPressureLevel.NORMAL
        )
        
        assert not metrics.needs_adjustment()
        assert not metrics.needs_concurrency_reduction()


class TestAdaptiveSettings:
    """Test adaptive settings management."""

    def test_adaptive_settings_creation(self):
        """Test adaptive settings creation."""
        settings = AdaptiveSettings(
            current_concurrency=5,
            optimal_concurrency=4,
            adjustment_history=[0.1, -0.2, 0.1],
            last_adjustment_time=time.time(),
            stabilization_period=30.0
        )
        
        assert settings.current_concurrency == 5
        assert settings.optimal_concurrency == 4
        assert len(settings.adjustment_history) == 3
        assert settings.last_adjustment_time is not None
        assert settings.stabilization_period == 30.0

    def test_adaptive_settings_stability_check(self):
        """Test adaptive settings stability checking."""
        # Recent adjustment - not stable
        recent_settings = AdaptiveSettings(
            current_concurrency=5,
            optimal_concurrency=4,
            last_adjustment_time=time.time() - 10.0,  # 10 seconds ago
            stabilization_period=30.0
        )
        assert not recent_settings.is_stable()

        # Old adjustment - stable
        stable_settings = AdaptiveSettings(
            current_concurrency=5,
            optimal_concurrency=5,
            last_adjustment_time=time.time() - 40.0,  # 40 seconds ago
            stabilization_period=30.0
        )
        assert stable_settings.is_stable()

    def test_adaptive_settings_adjustment_tracking(self):
        """Test adaptive settings adjustment tracking."""
        settings = AdaptiveSettings(
            current_concurrency=5,
            optimal_concurrency=4
        )
        
        # Record adjustment (adjustment of -1, new concurrency of 4)
        settings.record_adjustment(-1, 4)
        assert settings.current_concurrency == 4
        assert len(settings.adjustment_history) == 1
        assert settings.adjustment_history[0] == -1

        # Should limit history size
        for i in range(15):
            settings.record_adjustment(0.1, 0.1)
        assert len(settings.adjustment_history) <= 10  # Max history size


class TestBackpressureCoordinator:
    """Test backpressure coordinator functionality."""

    def test_initialization(self, memory_monitor, download_manager, streamer_config, backpressure_config):
        """Test coordinator initialization."""
        coordinator = BackpressureCoordinator(
            memory_monitor=memory_monitor,
            download_manager=download_manager,
            config=backpressure_config,
            streamer_config=streamer_config
        )
        
        assert coordinator.memory_monitor == memory_monitor
        assert coordinator.download_manager == download_manager
        assert coordinator.config == backpressure_config
        # Verify config max_concurrent_downloads was overridden by streamer_config value
        assert coordinator.config.max_concurrent_downloads == streamer_config.max_concurrent_downloads
        assert not coordinator.is_running()
        assert not coordinator.is_emergency_mode()

    @pytest.mark.asyncio
    async def test_start_stop(self, backpressure_coordinator):
        """Test coordinator start and stop."""
        assert not backpressure_coordinator.is_running()
        
        backpressure_coordinator.start()
        assert backpressure_coordinator.is_running()
        
        backpressure_coordinator.stop()
        assert not backpressure_coordinator.is_running()

    @pytest.mark.asyncio
    async def test_analyze_system_pressure_normal(self, backpressure_coordinator):
        """Test system pressure analysis under normal conditions."""
        # Set normal conditions
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 70.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.NORMAL
        
        signal = await backpressure_coordinator.analyze_system_pressure()
        
        assert signal.action == BackpressureAction.MAINTAIN
        assert signal.severity < 0.8
        assert not signal.is_urgent()

    @pytest.mark.asyncio
    async def test_analyze_system_pressure_warning(self, backpressure_coordinator):
        """Test system pressure analysis under warning conditions."""
        # Set warning conditions
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 85.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.WARNING
        
        signal = await backpressure_coordinator.analyze_system_pressure()
        
        assert signal.action == BackpressureAction.REDUCE_CONCURRENCY
        assert signal.severity >= 0.8
        assert signal.is_urgent()

    @pytest.mark.asyncio
    async def test_analyze_system_pressure_critical(self, backpressure_coordinator):
        """Test system pressure analysis under critical conditions."""
        # Set critical conditions
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 92.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.CRITICAL
        
        signal = await backpressure_coordinator.analyze_system_pressure()
        
        # Critical pressure now reduces concurrency to 0 instead of pausing
        assert signal.action == BackpressureAction.REDUCE_CONCURRENCY
        assert signal.recommended_concurrency == 0  # Prevent new downloads
        assert signal.severity >= 0.9
        assert signal.is_urgent()

    @pytest.mark.asyncio
    async def test_analyze_system_pressure_emergency(self, backpressure_coordinator):
        """Test system pressure analysis under emergency conditions."""
        # Set emergency conditions
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 97.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.EMERGENCY
        backpressure_coordinator.memory_monitor.should_trigger_emergency_cleanup.return_value = True
        
        signal = await backpressure_coordinator.analyze_system_pressure()
        
        assert signal.action == BackpressureAction.EMERGENCY_CLEANUP
        assert signal.severity >= 0.95
        assert signal.requires_immediate_action()

    @pytest.mark.asyncio
    async def test_apply_backpressure_signal_maintain(self, backpressure_coordinator):
        """Test applying maintain backpressure signal."""
        signal = BackpressureSignal(
            action=BackpressureAction.MAINTAIN,
            reason="Normal operation",
            severity=0.3
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should not call pause or emergency actions
        backpressure_coordinator.download_manager.pause.assert_not_called()

    @pytest.mark.asyncio
    async def test_apply_backpressure_signal_reduce_concurrency(self, backpressure_coordinator):
        """Test applying reduce concurrency backpressure signal."""
        signal = BackpressureSignal(
            action=BackpressureAction.REDUCE_CONCURRENCY,
            reason="High memory usage",
            severity=0.8,
            recommended_concurrency=3
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should apply concurrency reduction
        assert backpressure_coordinator._adaptive_settings.current_concurrency <= 3

    @pytest.mark.asyncio
    async def test_apply_backpressure_signal_pause_downloads(self, backpressure_coordinator):
        """Test applying pause downloads backpressure signal."""
        # PAUSE_DOWNLOADS is no longer used - removed from the implementation
        # Pausing only happens in emergency mode now
        signal = BackpressureSignal(
            action=BackpressureAction.PAUSE_DOWNLOADS,
            reason="Critical memory usage",
            severity=0.9
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should not pause downloads (action is no longer implemented)
        backpressure_coordinator.download_manager.pause.assert_not_called()

    @pytest.mark.asyncio
    async def test_apply_backpressure_signal_emergency_cleanup(self, backpressure_coordinator):
        """Test applying emergency cleanup backpressure signal."""
        signal = BackpressureSignal(
            action=BackpressureAction.EMERGENCY_CLEANUP,
            reason="Memory emergency",
            severity=0.95
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should trigger emergency mode and pause downloads
        assert backpressure_coordinator.is_emergency_mode()
        backpressure_coordinator.download_manager.pause.assert_called_once()

    @pytest.mark.asyncio
    async def test_calculate_optimal_concurrency(self, backpressure_coordinator):
        """Test optimal concurrency calculation."""
        # Set moderate memory pressure
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 80.0
        backpressure_coordinator.download_manager.get_download_statistics.return_value = {
            "active_downloads": 5,
            "success_rate": 0.9,
            "average_download_speed_mbps": 45.0
        }
        
        optimal = await backpressure_coordinator.calculate_optimal_concurrency()
        
        # Should reduce from current based on memory pressure
        assert optimal < 5
        assert optimal >= backpressure_coordinator.config.min_concurrent_downloads

    @pytest.mark.asyncio
    async def test_calculate_optimal_concurrency_low_success_rate(self, backpressure_coordinator):
        """Test optimal concurrency calculation with low success rate."""
        # Set low success rate
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 70.0
        backpressure_coordinator.download_manager.get_download_statistics.return_value = {
            "active_downloads": 5,
            "success_rate": 0.6,  # Below threshold
            "average_download_speed_mbps": 30.0
        }
        
        optimal = await backpressure_coordinator.calculate_optimal_concurrency()
        
        # Should reduce due to low success rate
        assert optimal < 5

    @pytest.mark.asyncio
    async def test_monitor_and_adjust_loop(self, backpressure_coordinator):
        """Test monitoring and adjustment loop."""
        backpressure_coordinator.start()
        
        # Set conditions that require adjustment
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 85.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.WARNING
        
        # Run one iteration of the monitoring loop
        await backpressure_coordinator._monitor_and_adjust_once()
        
        # Should have analyzed and applied backpressure
        assert len(backpressure_coordinator._signal_history) > 0

    @pytest.mark.asyncio
    async def test_emergency_recovery(self, backpressure_coordinator):
        """Test emergency recovery process."""
        # Trigger emergency mode
        backpressure_coordinator._emergency_mode = True
        backpressure_coordinator._emergency_start_time = time.time()
        
        # Set recovery conditions (memory back to normal)
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 65.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.NORMAL
        
        await backpressure_coordinator._check_emergency_recovery()
        
        # Should exit emergency mode and resume downloads
        assert not backpressure_coordinator.is_emergency_mode()
        backpressure_coordinator.download_manager.resume.assert_called_once()

    def test_get_backpressure_metrics(self, backpressure_coordinator):
        """Test getting backpressure metrics."""
        # Set up mock data
        backpressure_coordinator.memory_monitor.get_usage_percent.return_value = 75.0
        backpressure_coordinator.memory_monitor.get_pressure_level.return_value = MemoryPressureLevel.WARNING
        
        metrics = backpressure_coordinator.get_backpressure_metrics()
        
        assert isinstance(metrics, BackpressureMetrics)
        assert metrics.memory_usage_percent == 75.0
        assert metrics.pressure_level == MemoryPressureLevel.WARNING
        assert metrics.current_concurrency is not None

    def test_get_coordination_statistics(self, backpressure_coordinator):
        """Test getting coordination statistics."""
        # Add some history
        signal = BackpressureSignal(
            action=BackpressureAction.REDUCE_CONCURRENCY,
            reason="Test",
            severity=0.8
        )
        backpressure_coordinator._signal_history.append(signal)
        
        stats = backpressure_coordinator.get_coordination_statistics()
        
        assert "total_signals" in stats
        assert "emergency_activations" in stats
        assert "average_memory_usage" in stats
        assert "current_concurrency" in stats
        assert "optimal_concurrency" in stats
        assert "is_running" in stats
        assert "is_emergency_mode" in stats

    @pytest.mark.asyncio
    async def test_register_pressure_callback(self, backpressure_coordinator):
        """Test registering pressure callbacks."""
        callback_called = False
        
        def test_callback(signal: BackpressureSignal) -> None:
            nonlocal callback_called
            callback_called = True
        
        # Register callback
        backpressure_coordinator.register_pressure_callback(test_callback)
        
        # Trigger backpressure signal
        signal = BackpressureSignal(
            action=BackpressureAction.REDUCE_CONCURRENCY,
            reason="Test callback",
            severity=0.8
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Callback should have been called
        assert callback_called

    @pytest.mark.asyncio
    async def test_adaptive_concurrency_disabled(self, backpressure_coordinator):
        """Test behavior with adaptive concurrency disabled."""
        # Disable adaptive concurrency
        backpressure_coordinator.config.enable_adaptive_concurrency = False
        
        # Calculate optimal concurrency
        optimal = await backpressure_coordinator.calculate_optimal_concurrency()
        
        # Should return current max as no adaptation
        assert optimal == backpressure_coordinator.config.max_concurrent_downloads

    @pytest.mark.asyncio
    async def test_emergency_actions_disabled(self, backpressure_coordinator):
        """Test behavior with emergency actions disabled."""
        # Disable emergency actions
        backpressure_coordinator.config.enable_emergency_actions = False
        
        # Try to trigger emergency
        signal = BackpressureSignal(
            action=BackpressureAction.EMERGENCY_CLEANUP,
            reason="Memory emergency",
            severity=0.95
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should not enter emergency mode
        assert not backpressure_coordinator.is_emergency_mode()

    @pytest.mark.asyncio
    async def test_context_manager(self, backpressure_coordinator):
        """Test context manager functionality."""
        assert not backpressure_coordinator.is_running()
        
        with backpressure_coordinator:
            assert backpressure_coordinator.is_running()
        
        assert not backpressure_coordinator.is_running()

    @pytest.mark.asyncio
    async def test_str_repr(self, backpressure_coordinator):
        """Test string representation."""
        str_repr = str(backpressure_coordinator)
        assert "BackpressureCoordinator" in str_repr
        assert "stopped" in str_repr
        
        backpressure_coordinator.start()
        str_repr = str(backpressure_coordinator)
        assert "running" in str_repr
        backpressure_coordinator.stop()

    @pytest.mark.asyncio
    async def test_component_health_monitoring(self, backpressure_coordinator):
        """Test component health monitoring."""
        # Mock component failure
        backpressure_coordinator.download_manager.is_running.return_value = False
        
        health_status = await backpressure_coordinator.check_component_health()
        
        assert not health_status["download_manager_healthy"]
        assert "download_manager" in health_status["failed_components"]

    @pytest.mark.asyncio
    async def test_signal_history_management(self, backpressure_coordinator):
        """Test signal history management and cleanup."""
        # Add many signals to test history limiting
        for i in range(150):
            signal = BackpressureSignal(
                action=BackpressureAction.MAINTAIN,
                reason=f"Test signal {i}",
                severity=0.3
            )
            backpressure_coordinator._signal_history.append(signal)
        
        # Cleanup old signals
        backpressure_coordinator._cleanup_old_signals()
        
        # Should limit history size
        assert len(backpressure_coordinator._signal_history) <= 100

    @pytest.mark.asyncio
    async def test_gradual_concurrency_adjustment(self, backpressure_coordinator):
        """Test gradual concurrency adjustment."""
        # Start with high concurrency
        backpressure_coordinator._adaptive_settings.current_concurrency = 8
        
        # Apply gradual reduction signal
        signal = BackpressureSignal(
            action=BackpressureAction.REDUCE_CONCURRENCY,
            reason="Memory pressure",
            severity=0.7,
            recommended_concurrency=3
        )
        
        await backpressure_coordinator.apply_backpressure_signal(signal)
        
        # Should not immediately jump to 3, but make gradual adjustment
        current = backpressure_coordinator._adaptive_settings.current_concurrency
        assert current < 8  # Reduced
        assert current >= 3  # But not necessarily to minimum immediately