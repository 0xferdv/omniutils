"""重试执行器在单次与多次尝试下的等价行为."""

from __future__ import annotations

import logging

import pytest

from omniutils.client.errors import ClientConnectionError
from omniutils.client.resilience import RetryPolicy
from omniutils.client.retry_runner import run_async, run_sync

logger = logging.getLogger(__name__)
_POLICY = RetryPolicy(attempts=2, base_delay=0, jitter=0)


def test_run_sync_single_attempt_skips_retry() -> None:
    """attempts <= 1 时只调用一次, 可重试异常也不再尝试."""
    calls: list[int] = []

    def invoke() -> None:
        calls.append(1)
        raise ClientConnectionError("boom")

    with pytest.raises(ClientConnectionError):
        run_sync(invoke, attempts=1, policy=_POLICY, logger=logger, operation="probe")
    assert len(calls) == 1


def test_run_sync_retries_until_success() -> None:
    """attempts > 1 时按策略重试, 重试前回调收到尝试序号与异常."""
    calls: list[int] = []
    retries: list[tuple[int, str]] = []

    def invoke() -> str:
        calls.append(1)
        if len(calls) == 1:
            raise ClientConnectionError("transient")
        return "ok"

    def on_retry(attempt: int, err: BaseException, duration: float) -> None:
        assert duration >= 0
        retries.append((attempt, type(err).__name__))

    result = run_sync(
        invoke,
        attempts=2,
        policy=_POLICY,
        logger=logger,
        operation="probe",
        on_retry=on_retry,
    )
    assert result == "ok"
    assert len(calls) == 2
    assert retries == [(1, "ClientConnectionError")]


def test_run_sync_does_not_retry_other_errors() -> None:
    """不在 retry_on 内的异常直接上抛, 不触发重试回调."""
    calls: list[int] = []
    retries: list[int] = []

    def invoke() -> None:
        calls.append(1)
        raise ValueError("bad input")

    with pytest.raises(ValueError, match="bad input"):
        run_sync(
            invoke,
            attempts=3,
            policy=_POLICY,
            logger=logger,
            operation="probe",
            on_retry=lambda attempt, err, duration: retries.append(attempt),
        )
    assert len(calls) == 1
    assert retries == []


def test_run_sync_propagates_last_error_after_exhaustion() -> None:
    """尝试次数用尽后保留最后一次的原始异常."""
    calls: list[int] = []

    def invoke() -> None:
        calls.append(1)
        raise ClientConnectionError("still down")

    with pytest.raises(ClientConnectionError, match="still down"):
        run_sync(invoke, attempts=2, policy=_POLICY, logger=logger, operation="probe")
    assert len(calls) == 2


def test_run_sync_attempts_argument_overrides_policy_attempts() -> None:
    """显式 attempts 必须生效, 不能被策略里的次数覆盖."""
    calls: list[int] = []
    policy = RetryPolicy(attempts=5, base_delay=0, jitter=0)

    def invoke() -> None:
        calls.append(1)
        raise ClientConnectionError("still down")

    with pytest.raises(ClientConnectionError):
        run_sync(invoke, attempts=2, policy=policy, logger=logger, operation="probe")
    assert len(calls) == 2


async def test_run_async_single_attempt_skips_retry() -> None:
    """异步单次尝试路径同样不做重试."""
    calls: list[int] = []

    async def invoke() -> None:
        calls.append(1)
        raise ClientConnectionError("boom")

    with pytest.raises(ClientConnectionError):
        await run_async(invoke, attempts=1, policy=_POLICY, logger=logger, operation="probe")
    assert len(calls) == 1


async def test_run_async_attempts_argument_overrides_policy_attempts() -> None:
    """异步路径的 attempts 同样优先于策略次数."""
    calls: list[int] = []
    policy = RetryPolicy(attempts=5, base_delay=0, jitter=0)

    async def invoke() -> None:
        calls.append(1)
        raise ClientConnectionError("still down")

    with pytest.raises(ClientConnectionError):
        await run_async(invoke, attempts=2, policy=policy, logger=logger, operation="probe")
    assert len(calls) == 2


async def test_run_async_retries_until_success() -> None:
    """异步路径重试到成功, 并回调观测函数."""
    calls: list[int] = []
    retries: list[int] = []

    async def invoke() -> str:
        calls.append(1)
        if len(calls) == 1:
            raise ClientConnectionError("transient")
        return "ok"

    result = await run_async(
        invoke,
        attempts=2,
        policy=_POLICY,
        logger=logger,
        operation="probe",
        on_retry=lambda attempt, err, duration: retries.append(attempt),
    )
    assert result == "ok"
    assert len(calls) == 2
    assert retries == [1]
