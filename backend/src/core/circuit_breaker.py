import asyncio
import random
import time
from collections import deque
from enum import Enum
from typing import Any, Callable, Coroutine, Deque, Optional, Tuple, Type

import httpx

from src.config.settings import get_settings
from src.core.logger import get_logger


logger = get_logger("circuit_breaker")


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreakerOpenError(Exception):
    """Raised when the circuit is open or the HALF_OPEN probe is busy."""
    pass


class TransientServiceError(Exception):
    """Transient network/server errors that are safe to retry."""
    pass


class RateLimitExceededError(Exception):
    """HTTP 429 with provider-requested retry delay."""

    def __init__(self, message: str, retry_after: float = 0.0):
        super().__init__(message)
        self.retry_after = retry_after


DEFAULT_RETRYABLE_EXCEPTIONS: Tuple[Type[Exception], ...] = (
    TransientServiceError,
    httpx.TimeoutException,
    httpx.NetworkError,
    asyncio.TimeoutError,
)


class AsyncCircuitBreaker:
    """
    Production-Grade Async Circuit Breaker (Contract v3.0).

    - Concurrency-safe state transitions via asyncio.Lock.
    - Sliding time window for failure counting.
    - Single probe enforcement in HALF_OPEN.
    - Immediate OPEN on HALF_OPEN 429/transient failure.
    - Absolute request deadline bounding attempts + waits.
    - Full Jitter exponential backoff.
    """

    def __init__(
        self,
        service_name: str,
        retryable_exceptions: Tuple[
            Type[Exception], ...
        ] = DEFAULT_RETRYABLE_EXCEPTIONS,
    ):
        settings = get_settings()

        self.service_name = service_name

        self.max_attempts: int = settings.circuit_breaker_max_attempts
        self.base_delay: float = settings.circuit_breaker_base_delay_seconds
        self.max_delay: float = settings.circuit_breaker_max_delay_seconds

        self.failure_threshold: int = (
            settings.circuit_breaker_failure_threshold
        )
        self.failure_window_seconds: int = (
            settings.circuit_breaker_failure_window_seconds
        )
        self.recovery_timeout_seconds: int = (
            settings.circuit_breaker_recovery_timeout_seconds
        )
        self.overall_timeout_seconds: float = (
            settings.circuit_breaker_overall_timeout_seconds
        )

        self.max_rate_limit_wait: float = (
            settings.circuit_breaker_max_wait_seconds
        )

        self.retryable_exceptions = retryable_exceptions

        self._lock = asyncio.Lock()
        self._state: CircuitState = CircuitState.CLOSED
        self._failure_timestamps: Deque[float] = deque()
        self._opened_at: Optional[float] = None
        self._half_open_in_flight: bool = False

    @property
    def state(self) -> CircuitState:
        return self._state

    def _prune_old_failures(self, now: float) -> None:
        cutoff = now - self.failure_window_seconds

        while (
            self._failure_timestamps
            and self._failure_timestamps[0] < cutoff
        ):
            self._failure_timestamps.popleft()

    async def _acquire_execution_slot(self) -> Tuple[bool, bool]:
        """
        Returns:
            (is_allowed, is_half_open_probe)
        """
        async with self._lock:
            now = time.monotonic()

            if self._state == CircuitState.CLOSED:
                return True, False

            if (
                self._state == CircuitState.OPEN
                and self._opened_at is not None
            ):
                if (
                    now - self._opened_at
                    >= self.recovery_timeout_seconds
                ):
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_in_flight = True

                    logger.info(
                        "circuit_transition_half_open",
                        service=self.service_name,
                    )

                    return True, True

                return False, False

            if self._state == CircuitState.HALF_OPEN:
                if not self._half_open_in_flight:
                    self._half_open_in_flight = True
                    return True, True

                return False, False

            return False, False

    async def _record_success(self, is_probe: bool) -> None:
        async with self._lock:
            if (
                self._state != CircuitState.CLOSED
                or self._failure_timestamps
            ):
                logger.info(
                    "circuit_closed_recovered",
                    service=self.service_name,
                    was_probe=is_probe,
                )

            self._state = CircuitState.CLOSED
            self._failure_timestamps.clear()
            self._opened_at = None
            self._half_open_in_flight = False

    async def _record_failure_and_maybe_open(
        self,
        error: Exception,
        is_probe: bool,
        force_open: bool = False,
    ) -> None:
        async with self._lock:
            now = time.monotonic()

            if is_probe:
                self._half_open_in_flight = False

            if is_probe or force_open:
                self._state = CircuitState.OPEN
                self._opened_at = now
                self._failure_timestamps.clear()

                logger.error(
                    "circuit_opened_immediately",
                    service=self.service_name,
                    was_probe=is_probe,
                    force_open=force_open,
                    error=str(error),
                )

                return

            self._prune_old_failures(now)
            self._failure_timestamps.append(now)

            if len(self._failure_timestamps) >= self.failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = now

                logger.error(
                    "circuit_opened_window_threshold_reached",
                    service=self.service_name,
                    failures_in_window=len(
                        self._failure_timestamps
                    ),
                    window_seconds=self.failure_window_seconds,
                    error=str(error),
                )
            else:
                logger.warning(
                    "circuit_transient_failure_recorded",
                    service=self.service_name,
                    failures_in_window=len(
                        self._failure_timestamps
                    ),
                    threshold=self.failure_threshold,
                )

    async def _release_probe_on_non_retryable(
        self,
        is_probe: bool,
    ) -> None:
        if not is_probe:
            return

        async with self._lock:
            if self._state == CircuitState.HALF_OPEN:
                self._half_open_in_flight = False

    def _compute_full_jitter_backoff(
        self,
        attempt: int,
    ) -> float:
        cap = min(
            self.max_delay,
            self.base_delay * (2 ** (attempt - 1)),
        )

        return random.uniform(0.0, cap)

    async def _execute_fallback_or_raise(
        self,
        exc: Exception,
        fallback: Optional[
            Callable[..., Coroutine[Any, Any, Any]]
        ],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        if fallback is not None:
            logger.info(
                "executing_fail_safe_fallback",
                service=self.service_name,
                reason=type(exc).__name__,
            )

            return await fallback(*args, **kwargs)

        raise exc

    async def call(
        self,
        func: Callable[..., Coroutine[Any, Any, Any]],
        *args: Any,
        fallback: Optional[
            Callable[..., Coroutine[Any, Any, Any]]
        ] = None,
        overall_timeout: Optional[float] = None,
        **kwargs: Any,
    ) -> Any:
        is_allowed, is_probe = (
            await self._acquire_execution_slot()
        )

        if not is_allowed:
            err = CircuitBreakerOpenError(
                f"Circuit breaker is {self._state} "
                f"for {self.service_name}"
            )

            logger.warning(
                "circuit_fast_fail_rejected",
                service=self.service_name,
                state=self._state,
            )

            return await self._execute_fallback_or_raise(
                err,
                fallback,
                *args,
                **kwargs,
            )

        timeout_budget = (
            overall_timeout
            if overall_timeout is not None
            else self.overall_timeout_seconds
        )

        deadline = time.monotonic() + timeout_budget

        max_allowed_attempts = (
            1 if is_probe else self.max_attempts
        )

        attempt = 0

        try:
            while attempt < max_allowed_attempts:
                attempt += 1

                remaining_budget = (
                    deadline - time.monotonic()
                )

                if remaining_budget <= 0:
                    timeout_err = asyncio.TimeoutError(
                        f"Overall deadline ({timeout_budget}s) "
                        f"exceeded before attempt {attempt} "
                        f"for {self.service_name}"
                    )

                    await self._record_failure_and_maybe_open(
                        timeout_err,
                        is_probe=is_probe,
                    )

                    return await self._execute_fallback_or_raise(
                        timeout_err,
                        fallback,
                        *args,
                        **kwargs,
                    )

                try:
                    result = await asyncio.wait_for(
                        func(*args, **kwargs),
                        timeout=remaining_budget,
                    )

                    await self._record_success(
                        is_probe=is_probe
                    )

                    return result

                except RateLimitExceededError as rate_err:
                    # HALF_OPEN 429 => immediately OPEN.
                    if is_probe:
                        await self._record_failure_and_maybe_open(
                            rate_err,
                            is_probe=True,
                            force_open=True,
                        )

                        return await (
                            self._execute_fallback_or_raise(
                                rate_err,
                                fallback,
                                *args,
                                **kwargs,
                            )
                        )

                    wait_time = rate_err.retry_after

                    remaining_after_call = (
                        deadline - time.monotonic()
                    )

                    if (
                        0 < wait_time <= self.max_rate_limit_wait
                        and wait_time < remaining_after_call
                        and attempt < max_allowed_attempts
                    ):
                        logger.warning(
                            "rate_limit_bounded_sleep",
                            service=self.service_name,
                            wait_seconds=wait_time,
                            attempt=attempt,
                        )

                        await asyncio.sleep(wait_time)
                        continue

                    logger.warning(
                        "rate_limit_exceeded_budget_triggering_fallback",
                        service=self.service_name,
                        requested_wait=wait_time,
                        remaining_budget=round(
                            remaining_after_call,
                            2,
                        ),
                    )

                    return await (
                        self._execute_fallback_or_raise(
                            rate_err,
                            fallback,
                            *args,
                            **kwargs,
                        )
                    )

                except self.retryable_exceptions as trans_err:
                    if (
                        is_probe
                        or attempt >= max_allowed_attempts
                    ):
                        await (
                            self._record_failure_and_maybe_open(
                                trans_err,
                                is_probe=is_probe,
                            )
                        )

                        return await (
                            self._execute_fallback_or_raise(
                                trans_err,
                                fallback,
                                *args,
                                **kwargs,
                            )
                        )

                    backoff_delay = (
                        self._compute_full_jitter_backoff(  
                            attempt
                        )
                    )

                    remaining_after_call = (
                        deadline - time.monotonic()
                    )

                    if (
                        backoff_delay
                        >= remaining_after_call
                    ):
                        deadline_err = asyncio.TimeoutError(
                            f"Insufficient deadline budget "
                            f"({round(remaining_after_call, 2)}s) "
                            f"for backoff "
                            f"({round(backoff_delay, 2)}s)"
                        )

                        await (
                            self._record_failure_and_maybe_open(
                                deadline_err,
                                is_probe=is_probe,
                            )
                        )

                        return await (
                            self._execute_fallback_or_raise(
                                deadline_err,
                                fallback,
                                *args,
                                **kwargs,
                            )
                        )

                    logger.warning(
                        "retrying_with_full_jitter",
                        service=self.service_name,
                        attempt=attempt,
                        max_attempts=max_allowed_attempts,
                        sleep_seconds=round(
                            backoff_delay,
                            2,
                        ),
                        error=str(trans_err),
                    )

                    await asyncio.sleep(backoff_delay)

                except Exception as non_retryable_err:
                    await self._release_probe_on_non_retryable(
                        is_probe=is_probe
                    )

                    logger.error(
                        "non_retryable_error_bypassed",
                        service=self.service_name,
                        error_type=type(
                            non_retryable_err
                        ).__name__,
                        error=str(non_retryable_err),
                    )

                    raise

        finally:
            # Prevent a stale HALF_OPEN probe reservation,
            # especially if the task is cancelled.
            if is_probe and self._half_open_in_flight:
                async with self._lock:
                    if self._state == CircuitState.HALF_OPEN:
                        self._half_open_in_flight = False