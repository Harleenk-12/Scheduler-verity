"""
Comprehensive retry utility module with advanced retry strategies and circuit breaker pattern.

This module provides robust retry mechanisms for handling transient failures in distributed systems,
database operations, and external API calls.
"""

import functools
import logging
import random
import statistics
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Type, TypeVar

# Type variables for generic functions
T = TypeVar("T")
F = TypeVar("F", bound=Callable[..., Any])

logger = logging.getLogger(__name__)


class RetryStrategy(Enum):
    """Available retry strategies."""

    CONSTANT = "constant"
    LINEAR = "linear"
    EXPONENTIAL = "exponential"
    FIBONACCI = "fibonacci"


class CircuitState(Enum):
    """Circuit breaker states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class RetryConfig:
    """Configuration for retry behavior."""

    max_attempts: int = 3
    base_delay: float = 1.0
    max_delay: float = 60.0
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL
    jitter: bool = True
    jitter_factor: float = 0.1
    retry_on_exceptions: Set[Type[Exception]] = field(
        default_factory=lambda: {Exception}
    )
    retry_on_error_codes: Optional[Set[int]] = None
    timeout: Optional[float] = 5.0
    backoff_factor: float = 2.0
    linear_increment: float = 1.0


@dataclass
class RetryMetrics:
    """Metrics for retry operations."""

    total_calls: int = 0
    successful_calls: int = 0
    failed_calls: int = 0
    total_retries: int = 0
    average_retry_count: float = 0.0
    success_rate: float = 0.0
    failure_rate: float = 0.0
    total_execution_time: float = 0.0
    average_execution_time: float = 0.0
    retry_counts: deque = field(default_factory=lambda: deque(maxlen=1000))
    execution_times: deque = field(default_factory=lambda: deque(maxlen=1000))


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker pattern."""

    failure_threshold: int = 5
    recovery_timeout: float = 60.0
    expected_exception: Type[Exception] = Exception
    monitor_interval: float = 10.0


class RetryStrategyBase(ABC):
    """Base class for retry strategies."""

    @abstractmethod
    def calculate_delay(self, attempt: int, config: RetryConfig) -> float:
        """Calculate delay for the given attempt."""
        raise NotImplementedError


class ConstantRetryStrategy(RetryStrategyBase):
    """Constant delay retry strategy."""

    def calculate_delay(self, attempt: int, config: RetryConfig) -> float:
        return min(config.base_delay, config.max_delay)


class LinearRetryStrategy(RetryStrategyBase):
    """Linear delay retry strategy."""

    def calculate_delay(self, attempt: int, config: RetryConfig) -> float:
        delay = config.base_delay + (attempt - 1) * config.linear_increment
        return min(delay, config.max_delay)


class ExponentialRetryStrategy(RetryStrategyBase):
    """Exponential delay retry strategy."""

    def calculate_delay(self, attempt: int, config: RetryConfig) -> float:
        delay = config.base_delay * (config.backoff_factor ** (attempt - 1))
        return min(delay, config.max_delay)


class FibonacciRetryStrategy(RetryStrategyBase):
    """Fibonacci delay retry strategy."""

    def calculate_delay(self, attempt: int, config: RetryConfig) -> float:
        if attempt <= 2:
            delay = config.base_delay
        else:
            a, b = config.base_delay, config.base_delay
            for _ in range(3, attempt + 1):
                a, b = b, a + b
            delay = b
        return min(delay, config.max_delay)


class RetryStrategyFactory:
    """Factory for creating retry strategy instances."""

    _strategies = {
        RetryStrategy.CONSTANT: ConstantRetryStrategy,
        RetryStrategy.LINEAR: LinearRetryStrategy,
        RetryStrategy.EXPONENTIAL: ExponentialRetryStrategy,
        RetryStrategy.FIBONACCI: FibonacciRetryStrategy,
    }

    @classmethod
    def create(cls, strategy: RetryStrategy) -> RetryStrategyBase:
        """Create a retry strategy instance."""
        strategy_class = cls._strategies.get(strategy)
        if not strategy_class:
            raise ValueError(f"Unknown retry strategy: {strategy}")
        return strategy_class()  # type: ignore


class CircuitBreaker:
    """Circuit breaker implementation for preventing repeated failures."""

    def __init__(self, config: CircuitBreakerConfig):
        self.config = config
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.last_failure_time = 0.0
        self.last_state_change = time.time()
        self._lock = threading.Lock()

    def call(self, func: Callable[..., T], *args, **kwargs) -> T:
        """Execute function with circuit breaker protection."""
        with self._lock:
            if self.state == CircuitState.OPEN:
                if time.time() - self.last_state_change >= self.config.recovery_timeout:
                    self.state = CircuitState.HALF_OPEN
                    self.last_state_change = time.time()
                    logger.info("Circuit breaker moved to HALF_OPEN state")
                else:
                    raise ValueError("Circuit breaker is OPEN")

            try:
                result = func(*args, **kwargs)

                if self.state == CircuitState.HALF_OPEN:
                    self.state = CircuitState.CLOSED
                    self.failure_count = 0
                    self.last_state_change = time.time()
                    logger.info("Circuit breaker moved to CLOSED state")

                return result

            except self.config.expected_exception as e:
                self.failure_count += 1
                self.last_failure_time = time.time()

                if self.failure_count >= self.config.failure_threshold:
                    self.state = CircuitState.OPEN
                    self.last_state_change = time.time()
                    logger.warning(
                        f"Circuit breaker moved to OPEN state after {self.failure_count} failures"
                    )

                raise e

    def get_state(self) -> CircuitState:
        """Get current circuit breaker state."""
        return self.state

    def get_failure_count(self) -> int:
        """Get current failure count."""
        return self.failure_count


class RetryManager:
    """Main retry manager with comprehensive retry logic."""

    def __init__(
        self,
        config: RetryConfig,
        circuit_breaker_config: Optional[CircuitBreakerConfig] = None,
    ):
        self.config = config
        self.strategy = RetryStrategyFactory.create(config.strategy)
        self.circuit_breaker = (
            CircuitBreaker(circuit_breaker_config) if circuit_breaker_config else None
        )
        self.metrics = RetryMetrics()
        self._lock = threading.Lock()

    def _add_jitter(self, delay: float) -> float:
        """Add jitter to prevent thundering herd problems."""
        if not self.config.jitter:
            return delay

        jitter_range = delay * self.config.jitter_factor
        return delay + random.uniform(-jitter_range, jitter_range)

    def _should_retry(self, exception: Exception) -> bool:
        """Determine if the exception should trigger a retry."""
        if not any(
            isinstance(exception, exc_type)
            for exc_type in self.config.retry_on_exceptions
        ):
            return False

        if self.config.retry_on_error_codes and hasattr(exception, "code"):
            if exception.code not in self.config.retry_on_error_codes:
                return False

        return True

    # ------------------------------
    # Helpers added to reduce Sonar Cognitive Complexity
    # ------------------------------
    def _call_target(self, func: Callable[..., T], *args, **kwargs) -> T:
        """Call the function, optionally through circuit breaker."""
        if self.circuit_breaker:
            return self.circuit_breaker.call(func, *args, **kwargs)
        return func(*args, **kwargs)

    def _record_success_metrics(self, attempt: int, execution_time: float) -> None:
        with self._lock:
            self.metrics.successful_calls += 1
            self.metrics.total_calls += 1
            self.metrics.total_execution_time += execution_time
            self.metrics.retry_counts.append(attempt - 1)
            self.metrics.execution_times.append(execution_time)
            self._update_metrics()

    def _record_failure_metrics(self, attempt: int, execution_time: float) -> None:
        with self._lock:
            self.metrics.failed_calls += 1
            self.metrics.total_calls += 1
            self.metrics.total_execution_time += execution_time
            # Preserve original behavior: attempt appended (not attempt-1)
            self.metrics.retry_counts.append(attempt)
            self.metrics.execution_times.append(execution_time)
            self._update_metrics()

    def _compute_retry_delay(self, attempt: int) -> float:
        delay = self.strategy.calculate_delay(attempt, self.config)
        return self._add_jitter(delay)

    def _apply_timeout_cap_or_raise(
        self,
        delay: float,
        start_time: float,
        attempt: int,
        exception: Exception,
    ) -> float:
        """Cap delay to remaining timeout; raise if timeout exceeded."""
        if self.config.timeout is None:
            return delay

        elapsed = time.time() - start_time
        remaining = max(0.0, self.config.timeout - elapsed)

        if remaining <= 0:
            logger.error(
                f"Retry timeout reached after {elapsed:.2f}s and {attempt} attempts: {exception}"
            )
            raise RuntimeError(
                f"Retry attempts exhausted after {attempt} tries"
            ) from exception

        return min(delay, remaining)

    # ------------------------------
    # Refactored function (Sonar target)
    # ------------------------------
    def _execute_with_retry_sync(self, func: Callable[..., T], *args, **kwargs) -> T:
        """Execute function with retry logic."""
        start_time = time.time()
        last_exception: Optional[Exception] = None

        for attempt in range(1, self.config.max_attempts + 1):
            try:
                result = self._call_target(func, *args, **kwargs)

                execution_time = time.time() - start_time
                self._record_success_metrics(attempt, execution_time)

                logger.info(f"Function executed successfully on attempt {attempt}")
                return result

            except Exception as e:
                last_exception = e
                execution_time = time.time() - start_time

                is_last_attempt = attempt == self.config.max_attempts
                if is_last_attempt or not self._should_retry(e):
                    self._record_failure_metrics(attempt, execution_time)
                    logger.error(
                        f"Function failed permanently after {attempt} attempts: {e}"
                    )
                    raise e

                delay = self._compute_retry_delay(attempt)
                delay = self._apply_timeout_cap_or_raise(delay, start_time, attempt, e)

                logger.warning(
                    f"Attempt {attempt} failed: {e}. Retrying in {delay:.2f}s..."
                )

                with self._lock:
                    self.metrics.total_retries += 1

                time.sleep(delay)

        if last_exception:
            raise last_exception
        raise RuntimeError("Unexpected end of retry loop")

    def _update_metrics(self):
        """Update calculated metrics."""
        if self.metrics.total_calls > 0:
            self.metrics.success_rate = (
                self.metrics.successful_calls / self.metrics.total_calls
            )
            self.metrics.failure_rate = (
                self.metrics.failed_calls / self.metrics.total_calls
            )

        if self.metrics.retry_counts:
            self.metrics.average_retry_count = statistics.mean(
                self.metrics.retry_counts
            )

        if self.metrics.execution_times:
            self.metrics.average_execution_time = statistics.mean(
                self.metrics.execution_times
            )

    def execute_sync(self, func: Callable[..., T], *args, **kwargs) -> T:
        """Execute function with retry logic."""
        return self._execute_with_retry_sync(func, *args, **kwargs)

    def get_metrics(self) -> RetryMetrics:
        """Get current retry metrics."""
        return self.metrics

    def reset_metrics(self):
        """Reset retry metrics."""
        self.metrics = RetryMetrics()


# Decorator functions for easy usage
def retry(
    max_attempts: Optional[int] = None,
    base_delay: Optional[float] = None,
    max_delay: Optional[float] = None,
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL,
    jitter: Optional[bool] = None,
    retry_on_exceptions: Optional[Set[Type[Exception]]] = None,
    retry_on_error_codes: Optional[Set[int]] = None,
    timeout: Optional[float] = None,
    circuit_breaker_config: Optional[CircuitBreakerConfig] = None,
):
    """Decorator for adding retry logic to functions."""

    def decorator(func: F) -> F:
        config = RetryConfig(
            max_attempts=max_attempts or 3,
            base_delay=base_delay or 1.0,
            max_delay=max_delay or 5.0,
            strategy=strategy,
            jitter=jitter if jitter is not None else True,
            retry_on_exceptions=retry_on_exceptions or {Exception},
            retry_on_error_codes=retry_on_error_codes,
            timeout=timeout or 5.0,
            backoff_factor=2.0,
            linear_increment=1.0,
        )

        retry_manager = RetryManager(config, circuit_breaker_config)

        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            return retry_manager.execute_sync(func, *args, **kwargs)

        return sync_wrapper  # type: ignore

    return decorator


def db_retry(
    max_attempts: Optional[int] = None,
    base_delay: Optional[float] = None,
    max_delay: Optional[float] = None,
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL,
    jitter: Optional[bool] = None,
):
    """Decorator specifically for database operations with configurable defaults."""
    try:
        from sqlalchemy.exc import DisconnectionError, OperationalError, TimeoutError

        db_exceptions = {OperationalError, DisconnectionError, TimeoutError}
    except ImportError:
        db_exceptions = {Exception}

    final_max_attempts = max_attempts if max_attempts is not None else 3
    final_base_delay = base_delay if base_delay is not None else 0.25
    final_max_delay = max_delay if max_delay is not None else 5.0
    final_jitter = jitter if jitter is not None else True
    final_timeout = 5.0

    return retry(
        max_attempts=final_max_attempts,
        base_delay=final_base_delay,
        max_delay=final_max_delay,
        strategy=strategy,
        jitter=final_jitter,
        timeout=final_timeout,
        retry_on_exceptions=db_exceptions,
        circuit_breaker_config=CircuitBreakerConfig(
            failure_threshold=10, recovery_timeout=120.0, expected_exception=Exception
        ),
    )


# Context managers for retry logic
@contextmanager
def retry_context(
    max_attempts: int = 3,
    base_delay: float = 1.0,
    strategy: RetryStrategy = RetryStrategy.EXPONENTIAL,
    jitter: bool = True,
    retry_on_exceptions: Optional[Set[Type[Exception]]] = None,
):
    """Context manager for retry logic."""
    config = RetryConfig(
        max_attempts=max_attempts,
        base_delay=base_delay,
        strategy=strategy,
        jitter=jitter,
        retry_on_exceptions=retry_on_exceptions or {Exception},
    )

    retry_manager = RetryManager(config)

    def execute_with_retry(operation: Callable[[], T]) -> T:
        return retry_manager.execute_sync(operation)

    yield execute_with_retry


# Health check integration
class RetryHealthChecker:
    """Health checker for retry patterns and circuit breaker states."""

    def __init__(self, retry_managers: List[RetryManager]):
        self.retry_managers = retry_managers

    def get_health_status(self) -> Dict[str, Any]:
        """Get overall health status of all retry managers."""
        health_status: Dict[str, Any] = {
            "overall_status": "healthy",
            "retry_managers": [],
            "circuit_breakers": [],
            "summary": {
                "total_calls": 0,
                "total_failures": 0,
                "overall_success_rate": 0.0,
            },
        }

        total_calls = 0
        total_failures = 0

        for i, manager in enumerate(self.retry_managers):
            metrics = manager.get_metrics()
            total_calls += metrics.total_calls
            total_failures += metrics.failed_calls

            manager_status = {
                "id": f"manager_{i}",
                "total_calls": metrics.total_calls,
                "success_rate": metrics.success_rate,
                "average_retry_count": metrics.average_retry_count,
                "average_execution_time": metrics.average_execution_time,
            }
            health_status["retry_managers"].append(manager_status)

            if manager.circuit_breaker:
                cb_status = {
                    "id": f"circuit_breaker_{i}",
                    "state": manager.circuit_breaker.get_state().value,
                    "failure_count": manager.circuit_breaker.get_failure_count(),
                }
                health_status["circuit_breakers"].append(cb_status)

                if manager.circuit_breaker.get_state() == CircuitState.OPEN:
                    health_status["overall_status"] = "degraded"

        if total_calls > 0:
            health_status["summary"]["total_calls"] = total_calls
            health_status["summary"]["total_failures"] = total_failures
            health_status["summary"]["overall_success_rate"] = (
                total_calls - total_failures
            ) / total_calls

        if health_status["summary"]["overall_success_rate"] < 0.8:
            health_status["overall_status"] = "unhealthy"

        return health_status


# Configuration presets for common use cases
class RetryPresets:
    """Predefined retry configurations for common scenarios."""

    @staticmethod
    def database_operations() -> RetryConfig:
        """Configuration for database operations."""
        return RetryConfig(
            max_attempts=3,
            base_delay=0.25,
            max_delay=5.0,
            strategy=RetryStrategy.EXPONENTIAL,
            jitter=True,
            retry_on_exceptions={Exception},
            timeout=5.0,
        )

    @staticmethod
    def api_calls() -> RetryConfig:
        """Configuration for external API calls."""
        return RetryConfig(
            max_attempts=3,
            base_delay=1.0,
            max_delay=5.0,
            strategy=RetryStrategy.EXPONENTIAL,
            jitter=True,
            retry_on_exceptions={Exception},
            timeout=5.0,
        )

    @staticmethod
    def file_operations() -> RetryConfig:
        """Configuration for file operations."""
        return RetryConfig(
            max_attempts=3,
            base_delay=0.5,
            max_delay=5.0,
            strategy=RetryStrategy.LINEAR,
            jitter=False,
            retry_on_exceptions={OSError, IOError},
            timeout=5.0,
        )

    @staticmethod
    def network_operations() -> RetryConfig:
        """Configuration for network operations."""
        return RetryConfig(
            max_attempts=3,
            base_delay=0.5,
            max_delay=5.0,
            strategy=RetryStrategy.EXPONENTIAL,
            jitter=True,
            retry_on_exceptions={Exception},
            timeout=5.0,
        )
