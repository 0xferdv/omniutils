"""并发隔离（Bulkhead）的同步与异步回归测试."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable

import pytest

from omniutils.infra import AsyncBulkhead, Bulkhead, BulkheadFullError


def test_bulkhead_rejects_when_full() -> None:
    """并发名额耗尽且未配置等待时立即拒绝."""
    bulkhead = Bulkhead(max_concurrency=1)

    with bulkhead.acquire(), pytest.raises(BulkheadFullError), bulkhead.acquire():
        pass

    stats = bulkhead.stats()
    assert stats.active == 0
    assert stats.accepted == 1
    assert stats.rejected == 1


def test_bulkhead_releases_slot_on_exception() -> None:
    """业务异常不会泄漏名额."""
    bulkhead = Bulkhead(max_concurrency=1)

    with pytest.raises(RuntimeError, match="boom"), bulkhead.acquire():
        raise RuntimeError("boom")

    with bulkhead.acquire():
        assert bulkhead.stats().active == 1
    assert bulkhead.stats().active == 0


def test_bulkhead_waiter_acquires_after_release() -> None:
    """等待者在名额释放后继续执行."""
    bulkhead = Bulkhead(max_concurrency=1, max_waiters=1, wait_timeout=1.0)
    acquired = threading.Event()
    errors: list[BaseException] = []

    def worker() -> None:
        try:
            with bulkhead.acquire():
                acquired.set()
        except BaseException as err:  # noqa: BLE001 - 测试需要记录线程内异常
            errors.append(err)

    with bulkhead.acquire():
        thread = threading.Thread(target=worker)
        thread.start()
        deadline = time.monotonic() + 1.0
        while bulkhead.stats().waiting == 0 and time.monotonic() < deadline:
            time.sleep(0.001)

    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert acquired.is_set()
    assert not errors
    assert bulkhead.stats().accepted == 2


def test_bulkhead_rejects_extra_waiter() -> None:
    """等待者数量达到上限后，新调用不再排队."""
    bulkhead = Bulkhead(max_concurrency=1, max_waiters=1, wait_timeout=1.0)
    entered = threading.Event()
    release = threading.Event()

    def waiter() -> None:
        with bulkhead.acquire():
            entered.set()
            release.wait(1.0)

    with bulkhead.acquire():
        thread = threading.Thread(target=waiter)
        thread.start()
        deadline = time.monotonic() + 1.0
        while bulkhead.stats().waiting == 0 and time.monotonic() < deadline:
            time.sleep(0.001)
        with pytest.raises(BulkheadFullError), bulkhead.acquire():
            pass
        release.set()

    thread.join(timeout=2.0)
    assert entered.is_set()
    assert bulkhead.stats().rejected == 1


def test_bulkhead_wait_timeout_is_counted() -> None:
    """等待超时抛出 BulkheadFullError 并单独计数."""
    bulkhead = Bulkhead(max_concurrency=1, max_waiters=1, wait_timeout=0.01)

    with (
        bulkhead.acquire(),
        pytest.raises(BulkheadFullError, match="timed out"),
        bulkhead.acquire(),
    ):
        pass

    stats = bulkhead.stats()
    assert stats.timed_out == 1
    assert stats.rejected == 0


def test_bulkhead_zero_wait_timeout_is_rejected_not_timed_out() -> None:
    """不允许等待（wait_timeout=0）属于拒绝，不是等待超时."""
    bulkhead = Bulkhead(max_concurrency=1, max_waiters=1, wait_timeout=0.0)

    with bulkhead.acquire(), pytest.raises(BulkheadFullError, match="wait_timeout is 0"), bulkhead.acquire():
        pass

    stats = bulkhead.stats()
    assert stats.rejected == 1
    assert stats.timed_out == 0


def test_bulkhead_rejects_invalid_limits() -> None:
    """非法并发/等待配置在构造期拒绝."""
    with pytest.raises(ValueError):
        Bulkhead(0)
    with pytest.raises(ValueError):
        Bulkhead(1, max_waiters=-1)
    with pytest.raises(ValueError):
        Bulkhead(1, wait_timeout=-0.1)


async def _wait_until(predicate: Callable[[], bool], limit: float = 1.0) -> None:
    """等待异步条件成立，避免测试依赖固定 sleep 时长."""

    async def _poll() -> None:
        while not predicate():  # noqa: ASYNC110 - 测试轮询内部计数，没有可等待的事件
            await asyncio.sleep(0)

    async with asyncio.timeout(limit):
        await _poll()


async def test_async_bulkhead_rejects_when_full() -> None:
    """异步版本在名额耗尽时立即拒绝."""
    bulkhead = AsyncBulkhead(max_concurrency=1)

    async with bulkhead.acquire():
        with pytest.raises(BulkheadFullError):
            async with bulkhead.acquire():
                pass

    stats = bulkhead.stats()
    assert stats.active == 0
    assert stats.rejected == 1


async def test_async_bulkhead_waiter_acquires_after_release() -> None:
    """异步等待者在名额释放后继续执行."""
    bulkhead = AsyncBulkhead(max_concurrency=1, max_waiters=1, wait_timeout=1.0)
    holding = asyncio.Event()
    release = asyncio.Event()
    acquired = asyncio.Event()

    async def holder() -> None:
        async with bulkhead.acquire():
            holding.set()
            await release.wait()

    async def waiter() -> None:
        async with bulkhead.acquire():
            acquired.set()

    holder_task = asyncio.create_task(holder())
    await holding.wait()
    waiter_task = asyncio.create_task(waiter())
    await _wait_until(lambda: bulkhead.stats().waiting == 1)
    release.set()
    await asyncio.wait_for(waiter_task, timeout=1.0)
    await holder_task
    assert acquired.is_set()
    assert bulkhead.stats().accepted == 2


async def test_async_bulkhead_wait_timeout_is_counted() -> None:
    """异步等待超时单独计数."""
    bulkhead = AsyncBulkhead(max_concurrency=1, max_waiters=1, wait_timeout=0.01)

    async with bulkhead.acquire():
        with pytest.raises(BulkheadFullError, match="timed out"):
            async with bulkhead.acquire():
                pass

    assert bulkhead.stats().timed_out == 1


async def test_async_bulkhead_zero_wait_timeout_is_rejected() -> None:
    """异步实现同样把“不允许等待”计入 rejected."""
    bulkhead = AsyncBulkhead(max_concurrency=1, max_waiters=1, wait_timeout=0.0)

    async with bulkhead.acquire():
        with pytest.raises(BulkheadFullError, match="wait_timeout is 0"):
            async with bulkhead.acquire():
                pass

    stats = bulkhead.stats()
    assert stats.rejected == 1
    assert stats.timed_out == 0


async def test_async_bulkhead_cancelled_waiter_releases_count() -> None:
    """取消等待者不会占用名额，也不会留下等待计数."""
    bulkhead = AsyncBulkhead(max_concurrency=1, max_waiters=1, wait_timeout=5.0)
    holding = asyncio.Event()
    release = asyncio.Event()

    async def holder() -> None:
        async with bulkhead.acquire():
            holding.set()
            await release.wait()

    async def waiter() -> None:
        async with bulkhead.acquire():
            pass

    holder_task = asyncio.create_task(holder())
    await holding.wait()
    waiter_task = asyncio.create_task(waiter())
    await _wait_until(lambda: bulkhead.stats().waiting == 1)
    waiter_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter_task
    release.set()
    await holder_task
    stats = bulkhead.stats()
    assert stats.waiting == 0
    assert stats.active == 0
