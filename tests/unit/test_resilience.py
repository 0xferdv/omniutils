"""重试策略与熔断器的状态机."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientTimeoutError,
)
from omniutils.client.resilience import (
    CircuitBreaker,
    CircuitConfig,
    CircuitState,
    RetryPolicy,
    retry_async,
    retry_sync,
)

logger = logging.getLogger(__name__)


def test_retry_policy_validation() -> None:
    """非法退避参数在构造期报错, delay 受 max_delay 约束."""
    with pytest.raises(ClientConfigError):
        RetryPolicy(attempts=0)
    with pytest.raises(ClientConfigError):
        RetryPolicy(backoff=0.5)
    with pytest.raises(ClientConfigError):
        RetryPolicy(jitter=2)
    assert RetryPolicy(base_delay=1, backoff=2, max_delay=3, jitter=0).delay(3) == 3


def test_circuit_breaker_state_machine() -> None:
    """连续失败打开, 冷却后半开, 探测成功闭合."""
    now = 0.0
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=2, recovery_timeout=5))
    breaker._clock = lambda: now  # 注入假时钟, 测试不依赖真实等待

    breaker.before_call()
    breaker.record_failure()
    state = breaker.state
    assert state is CircuitState.CLOSED
    breaker.record_failure()
    state = breaker.state
    assert state is CircuitState.OPEN

    with pytest.raises(ClientCircuitOpenError):
        breaker.before_call()

    now = 6.0
    breaker.before_call()
    state = breaker.state
    assert state is CircuitState.HALF_OPEN
    breaker.record_success()
    state = breaker.state
    assert state is CircuitState.CLOSED


def test_stale_success_does_not_close_half_open() -> None:
    """熔断前放行的调用成功，不能被当成半开探测成功."""
    now = 0.0
    breaker = CircuitBreaker(
        CircuitConfig(failure_threshold=1, recovery_timeout=5, half_open_max_calls=1, success_threshold=2)
    )
    breaker._clock = lambda: now

    stale = breaker.before_call()  # CLOSED 下放行的长调用
    breaker.record_failure()  # 另一个调用失败 -> OPEN
    now = 6.0
    breaker.before_call()  # 真正的半开探测占用唯一名额
    breaker.record_success(stale)  # 旧调用成功：必须被忽略

    snapshot = breaker.snapshot()
    assert snapshot["half_open_calls"] == 1
    assert snapshot["successes"] == 0
    assert breaker.state is CircuitState.HALF_OPEN


def test_stale_failure_does_not_reopen_half_open() -> None:
    """熔断前放行的调用失败，不能把刚进入的半开状态重新打开."""
    now = 0.0
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=1, recovery_timeout=5))
    breaker._clock = lambda: now

    stale = breaker.before_call()
    breaker.record_failure()
    now = 6.0
    breaker.before_call()
    breaker.record_failure(stale)  # 旧失败：必须被忽略

    assert breaker.state is CircuitState.HALF_OPEN
    assert breaker.snapshot()["half_open_calls"] == 1


def test_guard_result_is_ignored_after_state_transition() -> None:
    """guard 使用入场票据：内部发生状态迁移后，退出时的成功不再记账."""
    now = 0.0
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=1, recovery_timeout=5, success_threshold=2))
    breaker._clock = lambda: now

    with breaker.guard():
        breaker.record_failure()  # 手动制造一次失败 -> OPEN
        now = 6.0
        breaker.before_call()  # 进入半开并占用探测名额

    assert breaker.state is CircuitState.HALF_OPEN
    assert breaker.snapshot()["half_open_calls"] == 1


def test_guard_classifies_errors() -> None:
    """只有后端错误计入失败; 业务异常与本地池压力不打开熔断."""
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=1))
    with pytest.raises(ClientConnectionError), breaker.guard():
        raise ClientConnectionError("down")
    state = breaker.state
    assert state is CircuitState.OPEN

    breaker.reset()
    with pytest.raises(ClientPoolExhaustedError), breaker.guard():
        raise ClientPoolExhaustedError("pool")
    state = breaker.state
    assert state is CircuitState.CLOSED

    with pytest.raises(ValueError), breaker.guard():
        raise ValueError("business")
    state = breaker.state
    assert state is CircuitState.CLOSED


def test_guard_counts_429_as_failure_but_other_4xx_as_success() -> None:
    """429 表示后端过载必须计失败; 其他 4xx 表示后端已响应, 不计失败."""
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=1))
    with pytest.raises(ClientResponseError), breaker.guard():
        raise ClientResponseError("too many", status_code=429, method="GET", url="/x")
    assert breaker.state is CircuitState.OPEN

    breaker.reset()
    with pytest.raises(ClientResponseError), breaker.guard():
        raise ClientResponseError("bad request", status_code=400, method="GET", url="/x")
    assert breaker.snapshot()["state"] == CircuitState.CLOSED.value


def test_guard_marks_explicit_failure_on_successful_exit() -> None:
    """guard 体内可显式标记后端失败: 正常退出也按失败记账."""
    breaker = CircuitBreaker(CircuitConfig(failure_threshold=1))
    with breaker.guard() as outcome:
        outcome.mark_failure()
    assert breaker.state is CircuitState.OPEN


def test_circuit_logger_failure_does_not_leak_half_open_slot() -> None:
    """状态日志异常不能占用半开名额，后续探测仍可正常进入."""
    now = 0.0

    class BrokenLogger:
        def info(self, message: str, *args: Any) -> None:
            raise RuntimeError("logger failed")

    breaker = CircuitBreaker(
        CircuitConfig(failure_threshold=1, recovery_timeout=5, half_open_max_calls=1),
        logger=BrokenLogger(),
    )
    breaker._clock = lambda: now
    breaker.record_failure()
    now = 6.0

    ticket = breaker.before_call()

    assert breaker.state is CircuitState.HALF_OPEN
    assert breaker.snapshot()["half_open_calls"] == 1
    breaker.record_success(ticket)
    assert breaker.snapshot()["state"] == CircuitState.CLOSED.value


def test_retry_sync_retries_retryable_errors() -> None:
    attempts = 0

    def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 2:
            raise ClientTimeoutError("slow")
        return "ok"

    retries: list[tuple[int, BaseException, float]] = []
    result = retry_sync(
        flaky,
        policy=RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0),
        logger=logger,
        operation="flaky",
        on_retry=lambda attempt, err, duration: retries.append((attempt, err, duration)),
    )
    assert result == "ok"
    assert retries and retries[0][0] == 1


def test_retry_async_never_retries_pool_exhaustion() -> None:
    calls = 0

    async def exhausted() -> None:
        nonlocal calls
        calls += 1
        raise ClientPoolExhaustedError("pool")

    async def run() -> None:
        with pytest.raises(ClientPoolExhaustedError):
            await retry_async(
                exhausted,
                policy=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0),
                logger=logger,
                operation="exhausted",
            )

    asyncio.run(run())
    assert calls == 1
