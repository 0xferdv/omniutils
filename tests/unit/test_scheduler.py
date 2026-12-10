"""同步与异步任务调度器的回归测试.

测试使用注入的假时钟与 Event/Barrier 驱动，不依赖固定 sleep 赌时序；
调度器内部最多每 50ms 做一次真实短轮询，用于在假时钟推进后重新计算.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from omniutils.client.errors import ClientConfigError
from omniutils.client.rds.guard import RedisTaskGuard
from omniutils.scheduler import (
    AsyncScheduler,
    Cron,
    Delay,
    Interval,
    MemoryTaskGuard,
    Scheduler,
)
from omniutils.scheduler.aio import _AsyncTask, _AsyncWorkItem


class FakeClock:
    """线程安全的可推进假时钟."""

    def __init__(self, start: float = 0.0) -> None:
        self._value = start
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self._value

    def set(self, value: float) -> None:
        with self._lock:
            self._value = value

    def advance(self, delta: float) -> None:
        with self._lock:
            self._value += delta


def _utc_timestamp(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> float:
    """构造 UTC 时间戳，用于 Cron 测试."""
    return datetime(year, month, day, hour, minute, tzinfo=UTC).timestamp()


def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    """同步等待条件成立；轮询只用于读取内部计数，主要同步依靠 Event."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    pytest.fail("condition was not met before timeout")


async def _wait_until_async(predicate: Callable[[], bool], limit: float = 2.0) -> None:
    """异步等待条件成立；轮询让出事件循环，主要同步依靠 Event."""
    async with asyncio.timeout(limit):
        while not predicate():  # noqa: ASYNC110 - bounded poll for internal counters
            await asyncio.sleep(0.005)


def _make_scheduler(
    *,
    monotonic: FakeClock,
    wall: FakeClock,
    max_workers: int = 1,
    queue_size: int = 4,
    overlap: str = "queue",
    on_error: Callable[[str, BaseException], None] | None = None,
    guard: Any = None,
) -> Scheduler:
    """构造同步调度器的小助手，统一注入假时钟."""
    return Scheduler(
        max_workers=max_workers,
        queue_size=queue_size,
        overlap=cast("Any", overlap),
        on_error=on_error,
        guard=guard,
        monotonic=monotonic,
        wall_time=wall,
    )


def _make_async_scheduler(
    *,
    monotonic: FakeClock,
    wall: FakeClock,
    max_workers: int = 1,
    queue_size: int = 4,
    overlap: str = "queue",
    on_error: Callable[[str, BaseException], None] | None = None,
    guard: Any = None,
) -> AsyncScheduler:
    """构造异步调度器的小助手，统一注入假时钟."""
    return AsyncScheduler(
        max_workers=max_workers,
        queue_size=queue_size,
        overlap=cast("Any", overlap),
        on_error=on_error,
        guard=guard,
        monotonic=monotonic,
        wall_time=wall,
    )


def test_scheduler_stats_and_validation() -> None:
    """初始统计为零，非法配置在构造期拒绝."""
    scheduler = Scheduler(monotonic=FakeClock(), wall_time=FakeClock(), queue_size=4)
    stats = scheduler.stats()
    assert stats.queued == 0
    assert stats.running == 0
    assert stats.in_flight == 0
    assert stats.queue_capacity == 4
    assert stats.submitted == stats.completed == stats.failed == 0
    with pytest.raises(ValueError):
        Scheduler(max_workers=0)
    with pytest.raises(ValueError):
        Scheduler(queue_size=0)
    with pytest.raises(ValueError):
        Scheduler(overlap=cast("Any", "bogus"))
    with pytest.raises(TypeError):
        Scheduler(monotonic=cast("Any", None))


def test_scheduler_interval_dispatches_after_fake_time_advance() -> None:
    """假单调时钟推进后，间隔任务执行一次."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = threading.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("tick", Interval(0.5), job)
    scheduler.start()
    monotonic.advance(0.5)
    assert called.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().completed == 1


def test_scheduler_counts_late_trigger_as_misfire() -> None:
    """调度迟到超过容差只触发一次，并累计 misfires 而不是补跑多个周期."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls = 0
    called = threading.Event()

    def job() -> None:
        nonlocal calls
        calls += 1
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("tick", Interval(0.5), job)
    scheduler.start()
    monotonic.advance(10.0)  # 错过 20 个周期
    assert called.wait(2.0)
    scheduler.stop(timeout=2.0)
    stats = scheduler.stats()
    assert calls == 1
    assert stats.misfires == 1


def test_scheduler_delay_runs_once() -> None:
    """一次性延时只投递并执行一次."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = threading.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("once", Delay(0.0), job)
    scheduler.start()
    assert called.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().submitted == 1
    assert scheduler.stats().completed == 1


def test_scheduler_cron_uses_wall_clock() -> None:
    """Cron 任务按注入的墙钟触发."""
    monotonic = FakeClock()
    wall = FakeClock(_utc_timestamp(2024, 1, 1))
    calls: list[int] = []
    called = threading.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("cron", Cron("* * * * *", timezone="UTC"), job)
    scheduler.start()
    wall.advance(60)
    assert called.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert calls == [1]


def test_scheduler_mixes_monotonic_and_wall_clock_tasks() -> None:
    """同一个调度器可以同时运行间隔任务与 Cron 任务."""
    monotonic = FakeClock()
    wall = FakeClock(_utc_timestamp(2024, 1, 1))
    calls: list[str] = []
    interval_done = threading.Event()
    cron_done = threading.Event()

    def interval_job() -> None:
        calls.append("interval")
        interval_done.set()

    def cron_job() -> None:
        calls.append("cron")
        cron_done.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("interval", Interval(1.0), interval_job)
    scheduler.add("cron", Cron("* * * * *", timezone="UTC"), cron_job)
    scheduler.start()
    monotonic.advance(1.0)
    wall.advance(60)
    assert interval_done.wait(2.0)
    assert cron_done.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert sorted(calls) == ["cron", "interval"]
    assert scheduler.stats().completed == 2


def test_scheduler_skip_overlap_counts_skipped_round() -> None:
    """skip 策略在上一轮未结束时跳过本轮."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = threading.Event()
    gate = threading.Event()

    def job() -> None:
        calls.append(1)
        started.set()
        gate.wait(5.0)

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, overlap="skip")
    scheduler.add("skip", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().skipped == 1)
    gate.set()
    scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().skipped == 1


def test_scheduler_queue_overlap_queues_next_round() -> None:
    """queue 策略允许下一轮在队列中等待上一轮结束."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = threading.Event()
    finish = threading.Event()
    second_done = threading.Event()
    gate = threading.Event()

    def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            started.set()
            gate.wait(5.0)
            finish.set()
        else:
            second_done.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, overlap="queue")
    scheduler.add("queue", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().in_flight == 2)
    gate.set()
    assert finish.wait(2.0)
    assert second_done.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert calls == [1, 2]
    assert scheduler.stats().completed == 2


def test_scheduler_replace_cancels_only_queued_round_sync() -> None:
    """同步 replace 只能取消排队项，运行中的上一轮继续执行."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = threading.Event()
    third_done = threading.Event()
    gate = threading.Event()

    def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            started.set()
            gate.wait(5.0)
        else:
            third_done.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, overlap="replace")
    scheduler.add("replace", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().in_flight == 2)
    assert scheduler.stats().replaced == 0
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().replaced == 1)
    gate.set()
    assert third_done.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert calls == [1, 2]
    assert scheduler.stats().replaced == 1
    assert scheduler.stats().completed == 2


def test_scheduler_queue_full_counts_backpressure() -> None:
    """队列满时丢弃投递并计入 queue_full."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = threading.Event()
    gate = threading.Event()

    def job() -> None:
        calls.append(1)
        started.set()
        gate.wait(5.0)

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, queue_size=1)
    scheduler.add("full", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().in_flight == 2)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().queue_full == 1)
    gate.set()
    scheduler.stop(timeout=2.0)
    assert scheduler.stats().queue_full == 1
    assert scheduler.stats().completed == 2


def test_scheduler_task_exception_is_isolated_and_reported() -> None:
    """任务异常只计数并回调，下一轮继续执行."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    errors: list[tuple[str, BaseException]] = []

    def job() -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")

    scheduler = _make_scheduler(
        monotonic=monotonic,
        wall=wall,
        on_error=lambda name, err: errors.append((name, err)),
    )
    scheduler.add("boom", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().failed == 1)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().completed == 1)
    scheduler.stop(timeout=2.0)
    assert len(errors) == 1
    assert errors[0][0] == "boom"
    assert isinstance(errors[0][1], RuntimeError)
    assert scheduler.stats().failed == 1
    assert scheduler.stats().completed == 1


def test_scheduler_stop_timeout_marks_stuck_without_killing_worker() -> None:
    """stop 超时返回并标记 stuck，任务结束后再次 stop 可清零."""
    monotonic = FakeClock()
    wall = FakeClock()
    started = threading.Event()
    gate = threading.Event()

    def job() -> None:
        started.set()
        gate.wait(10.0)

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("stuck", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    scheduler.stop(timeout=0.05)
    assert scheduler.stats().stuck == 1
    gate.set()
    scheduler.stop(timeout=2.0)
    assert scheduler.stats().stuck == 0


def test_scheduler_wall_clock_rollback_warns_and_recomputes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """墙钟回拨记录 WARNING 并重算，不补跑历史任务."""
    base = _utc_timestamp(2024, 1, 1)
    monotonic = FakeClock()
    wall = FakeClock(base)
    calls: list[int] = []
    called = threading.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("rollback", Cron("* * * * *", timezone="UTC"), job)
    with caplog.at_level(logging.WARNING, logger="omniutils.scheduler.scheduler"):
        scheduler.start()
        wall.advance(60)
        assert called.wait(2.0)
        called.clear()
        wall.set(base + 30)
        _wait_until(
            lambda: any("moved backwards" in record.getMessage() for record in caplog.records),
        )
        assert not called.is_set()
        wall.set(base + 60)
        assert called.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert len(calls) >= 2


def test_scheduler_removes_task_when_rollback_recompute_fails() -> None:
    """回拨重算失败的任务必须移除，不能留下永久静默的僵尸条目."""

    class FailingOnRecompute:
        """首次注册成功，之后的重算都抛异常."""

        uses_wall_clock = True
        calls = 0

        def next_after(self, now: float) -> float:
            type(self).calls += 1
            if type(self).calls >= 2:
                raise RuntimeError("boom")
            return now + 3600.0

    base = _utc_timestamp(2024, 1, 1)
    monotonic = FakeClock()
    wall = FakeClock(base)
    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("zombie", cast("Any", FailingOnRecompute()), lambda: None)
    scheduler.start()
    try:
        wall.advance(10)
        _wait_until(lambda: scheduler._last_wall == base + 10)
        wall.set(base)
        _wait_until(lambda: scheduler.stats().schedule_errors == 1)
        _wait_until(lambda: all(task.name != "zombie" for task in scheduler._tasks))
        # 同名任务可以重新注册，说明旧条目已被移除.
        scheduler.add("zombie", Delay(10.0), lambda: None)
    finally:
        scheduler.stop(timeout=2.0)


def test_scheduler_guard_skips_when_lease_held() -> None:
    """守卫已被占用时任务不执行，并计入 guard_skipped."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    guard = MemoryTaskGuard()
    assert guard.acquire("guarded")
    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, guard=guard)
    scheduler.add("guarded", Delay(0.0), lambda: calls.append(1))
    scheduler.start()
    _wait_until(lambda: scheduler.stats().guard_skipped == 1)
    scheduler.stop(timeout=2.0)
    assert calls == []
    guard.release("guarded")


def test_scheduler_guard_is_held_during_execution_and_released_after() -> None:
    """任务执行期间守卫由调度器持有，结束后释放."""
    monotonic = FakeClock()
    wall = FakeClock()
    inside: list[bool] = []
    done = threading.Event()
    guard = MemoryTaskGuard()

    def job() -> None:
        inside.append(guard.acquire("job"))
        done.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, guard=guard)
    scheduler.add("job", Delay(0.0), job)
    scheduler.start()
    assert done.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert inside == [False]
    assert guard.acquire("job") is True
    guard.release("job")


def test_scheduler_rejects_duplicate_and_post_stop_add() -> None:
    """重复名称与停止后的注册都被拒绝."""
    monotonic = FakeClock()
    wall = FakeClock()
    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("task", Delay(60.0), lambda: None)
    with pytest.raises(ValueError):
        scheduler.add("task", Delay(60.0), lambda: None)
    scheduler.start()
    scheduler.stop(timeout=1.0)
    with pytest.raises(RuntimeError):
        scheduler.add("late", Delay(60.0), lambda: None)


def test_scheduler_rejects_generator_task_function() -> None:
    """生成器函数体在迭代前不会执行，注册期必须拒绝，不能静默空转."""
    monotonic = FakeClock()
    wall = FakeClock()

    def gen_job() -> Iterator[None]:
        yield None

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    with pytest.raises(TypeError, match="generator"):
        scheduler.add("gen", Delay(1.0), gen_job)
    assert scheduler.stats().queued == 0


async def test_async_scheduler_rejects_generator_task_functions() -> None:
    """异步调度器同样拒绝同步生成器与异步生成器任务."""
    monotonic = FakeClock()
    wall = FakeClock()

    def gen_job() -> Iterator[None]:
        yield None

    async def async_gen_job() -> AsyncIterator[None]:
        yield None

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    with pytest.raises(TypeError, match="generator"):
        scheduler.add("gen", Delay(1.0), gen_job)
    with pytest.raises(TypeError, match="generator"):
        scheduler.add("agen", Delay(1.0), cast("Any", async_gen_job))
    assert scheduler.stats().queued == 0


class _FakeRdsClient:
    """记录 `set` / `eval` 调用的假 Redis 客户端."""

    def __init__(self, set_result: bool = True) -> None:
        self.set_result = set_result
        self.calls: list[tuple[Any, ...]] = []

    def set(
        self,
        key: Any,
        value: Any,
        *,
        expire: int | None = None,
        nx: bool = False,
        xx: bool = False,
        retry: bool | None = None,
    ) -> bool:
        self.calls.append(("set", key, value, expire, nx, xx, retry))
        return self.set_result

    def eval(self, script: Any, numkeys: int, *args: Any, retry: bool | None = None) -> int:
        self.calls.append(("eval", script, numkeys, args, retry))
        return 1


def test_redis_task_guard_uses_set_nx_ex_and_compare_delete() -> None:
    """Redis 守卫用 SET NX EX 获取、用 Lua compare-and-delete 释放."""
    client = _FakeRdsClient()
    guard = RedisTaskGuard(cast("Any", client), ttl=30, key_prefix="p:")
    assert guard.acquire("job") is True
    kind, key, token, expire, nx, xx, retry = client.calls[0]
    assert (kind, key, expire, nx, xx, retry) == ("set", "p:job", 30, True, False, False)
    assert isinstance(token, str) and token
    guard.release("job")
    kind, script, numkeys, args, retry = client.calls[1]
    assert kind == "eval" and numkeys == 1
    assert args == ("p:job", token)
    assert retry is False
    assert "redis.call('GET', KEYS[1])" in script


def test_redis_task_guard_release_without_acquire_keeps_foreign_lease() -> None:
    """没有本地所有权时 release 不删除键，避免误删其他实例的租约."""
    client = _FakeRdsClient()
    guard = RedisTaskGuard(cast("Any", client), key_prefix="p:")
    guard.release("job")
    assert client.calls == []


def test_redis_task_guard_late_release_keeps_new_holder_lease() -> None:
    """旧租约过期后重新获取：释放按获取顺序配对 token，迟到释放不会删掉新租约."""
    client = _FakeRdsClient()
    guard = RedisTaskGuard(cast("Any", client), key_prefix="p:")
    assert guard.acquire("job") is True
    first_token = client.calls[-1][2]
    assert guard.acquire("job") is True
    second_token = client.calls[-1][2]
    assert first_token != second_token
    guard.release("job")
    # 第一次释放携带旧 token：服务端键值是 second_token，比较删除保持无操作.
    assert client.calls[-1][3] == ("p:job", first_token)
    guard.release("job")
    assert client.calls[-1][3] == ("p:job", second_token)


def test_redis_task_guard_requires_atomic_eval_client() -> None:
    """缺少原子 eval 的客户端在构造期拒绝，避免退化成无条件 DEL 释放."""
    with pytest.raises(ClientConfigError):
        RedisTaskGuard(cast("Any", object()))


def test_redis_task_guard_returns_false_when_lease_held() -> None:
    """SET NX 返回 False 时 acquire 返回 False."""
    guard = RedisTaskGuard(cast("Any", _FakeRdsClient(set_result=False)))
    assert guard.acquire("job") is False


def test_redis_task_guard_validates_ttl() -> None:
    """租约 TTL 必须是正整数."""
    with pytest.raises(ClientConfigError):
        RedisTaskGuard(cast("Any", _FakeRdsClient()), ttl=0)


class _NeverSchedule:
    """永远不触发的调度表达式，用于验证注册期拒绝."""

    uses_wall_clock = False

    def next_after(self, now: float) -> float:
        return float("inf")


class _StuckSchedule:
    """每次返回当前时刻的表达式，用于验证不会进入微秒级死循环."""

    uses_wall_clock = False

    def next_after(self, now: float) -> float:
        return now


def test_scheduler_rejects_async_callables_and_never_triggering_schedule() -> None:
    """同步调度器不能 await，协程任务、协程回调和永不触发的表达式在注册期拒绝."""

    async def async_job() -> None:
        pass

    async def async_error(name: str, err: BaseException) -> None:
        pass

    monotonic = FakeClock()
    wall = FakeClock()
    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    with pytest.raises(TypeError, match="synchronous"):
        scheduler.add("async", Interval(1.0), async_job)
    with pytest.raises(ValueError, match="never trigger"):
        scheduler.add("never", cast("Any", _NeverSchedule()), lambda: None)
    with pytest.raises(TypeError, match="synchronous"):
        Scheduler(on_error=cast("Any", async_error), monotonic=monotonic, wall_time=wall)


def test_scheduler_removes_non_advancing_schedule() -> None:
    """返回当前时刻的坏表达式只触发一次并被移除，不会以微秒级反复触发."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = threading.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("stuck", cast("Any", _StuckSchedule()), job)
    scheduler.start()
    assert called.wait(2.0)
    _wait_until(lambda: scheduler.stats().schedule_errors == 1)
    scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().schedule_errors == 1


def test_scheduler_queue_full_retries_one_shot_delay() -> None:
    """一次性 Delay 首次投递遇到队列满时会在短暂延迟后重试，而不是永久丢失."""
    monotonic = FakeClock()
    wall = FakeClock()
    started = threading.Event()
    gate = threading.Event()
    once_done = threading.Event()

    def blocker() -> None:
        started.set()
        gate.wait(5.0)

    scheduler = _make_scheduler(monotonic=monotonic, wall=wall, queue_size=1)
    scheduler.add("blocker", Delay(0.0), blocker)
    scheduler.add("once", Delay(0.0), once_done.set)
    scheduler.start()
    assert started.wait(2.0)
    _wait_until(lambda: scheduler.stats().queue_full == 1)

    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().queued == 1)
    gate.set()
    assert once_done.wait(2.0)
    scheduler.stop(timeout=2.0)
    assert scheduler.stats().queue_full == 1


def test_scheduler_replace_frees_queue_capacity() -> None:
    """replace 取消排队项后释放容量，新一轮不会被旧的占位挤掉."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = threading.Event()
    gate = threading.Event()
    later_done = threading.Event()

    def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            started.set()
            gate.wait(5.0)
        else:
            later_done.set()

    scheduler = _make_scheduler(
        monotonic=monotonic,
        wall=wall,
        queue_size=1,
        overlap="replace",
    )
    scheduler.add("replace", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    assert started.wait(2.0)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().in_flight == 2)
    monotonic.advance(1.0)
    _wait_until(lambda: scheduler.stats().replaced == 1)
    gate.set()
    assert later_done.wait(2.0)
    scheduler.stop(timeout=2.0)
    stats = scheduler.stats()
    assert stats.queue_full == 0
    assert stats.replaced == 1
    assert stats.completed == 2


async def test_async_scheduler_rejects_never_triggering_schedule() -> None:
    """异步调度器同样拒绝永不触发的表达式."""
    scheduler = _make_async_scheduler(monotonic=FakeClock(), wall=FakeClock())
    with pytest.raises(ValueError, match="never trigger"):
        scheduler.add("never", cast("Any", _NeverSchedule()), lambda: None)


async def test_async_scheduler_removes_non_advancing_schedule() -> None:
    """异步坏表达式只触发一次并被移除."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = asyncio.Event()

    def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("stuck", cast("Any", _StuckSchedule()), job)
    scheduler.start()
    await asyncio.wait_for(called.wait(), 2.0)
    await _wait_until_async(lambda: scheduler.stats().schedule_errors == 1)
    await scheduler.stop(timeout=2.0)
    assert calls == [1]


async def test_async_scheduler_removes_runtime_invalid_time_value() -> None:
    """运行期返回值必须遵守与注册期相同的类型契约，bool 不能被当作时间戳."""
    monotonic = FakeClock()

    class InvalidAfterFirstRun:
        uses_wall_clock = False
        calls = 0

        def next_after(self, now: float) -> float:
            type(self).calls += 1
            return now + 1.0 if type(self).calls == 1 else True

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=FakeClock())
    scheduler.add("invalid", cast("Any", InvalidAfterFirstRun()), lambda: None)
    scheduler.start()
    try:
        monotonic.advance(1.0)
        await _wait_until_async(lambda: scheduler.stats().schedule_errors == 1)
        await _wait_until_async(lambda: not scheduler._tasks)
    finally:
        await scheduler.stop(timeout=2.0)


async def test_async_scheduler_queue_full_retries_one_shot_delay() -> None:
    """异步一次性 Delay 首次投递失败后会在短暂延迟后重试."""
    monotonic = FakeClock()
    wall = FakeClock()
    started = asyncio.Event()
    gate = asyncio.Event()
    once_done = asyncio.Event()

    async def blocker() -> None:
        started.set()
        await gate.wait()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, queue_size=1)
    scheduler.add("blocker", Delay(0.0), blocker)
    scheduler.add("once", Delay(0.0), once_done.set)
    scheduler.start()
    await asyncio.wait_for(started.wait(), 2.0)
    await _wait_until_async(lambda: scheduler.stats().queue_full == 1)

    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().queued == 1)
    gate.set()
    await asyncio.wait_for(once_done.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert scheduler.stats().queue_full == 1


async def test_async_scheduler_replace_frees_queue_capacity() -> None:
    """异步 replace 取消排队项后释放容量：旧占位不能让新一轮被 QueueFull 丢弃."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = asyncio.Event()
    gate = asyncio.Event()
    later_done = asyncio.Event()

    async def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            started.set()
            # 故意吞掉取消，让执行中的上一轮占住 worker，排队项才可能积累.
            while True:
                try:
                    await gate.wait()
                except asyncio.CancelledError:
                    continue
                return
        later_done.set()

    scheduler = _make_async_scheduler(
        monotonic=monotonic,
        wall=wall,
        queue_size=1,
        overlap="replace",
    )
    scheduler.add("replace", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await asyncio.wait_for(started.wait(), 2.0)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().replaced >= 1)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().submitted == 3)
    gate.set()
    await asyncio.wait_for(later_done.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    stats = scheduler.stats()
    assert stats.queue_full == 0
    assert stats.submitted == 3
    assert stats.completed == 2
    assert calls == [1, 2]


async def test_async_scheduler_interval_dispatches() -> None:
    """假时钟推进后异步间隔任务执行一次."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = asyncio.Event()

    async def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("tick", Interval(0.5), job)
    scheduler.start()
    monotonic.advance(0.5)
    await asyncio.wait_for(called.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().completed == 1


async def test_async_scheduler_counts_late_trigger_as_misfire() -> None:
    """异步调度迟到超过容差只触发一次，并累计 misfires."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls = 0
    called = asyncio.Event()

    async def job() -> None:
        nonlocal calls
        calls += 1
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("tick", Interval(0.5), job)
    scheduler.start()
    monotonic.advance(10.0)
    await asyncio.wait_for(called.wait(), 2.0)
    await _wait_until_async(lambda: scheduler.stats().misfires == 1)
    await scheduler.stop(timeout=2.0)
    assert calls == 1


async def test_async_scheduler_releases_dedicated_plan_executor() -> None:
    """表达式计算使用专属执行器，stop() 后释放，避免与业务线程池争用."""
    monotonic = FakeClock()
    wall = FakeClock()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.start()
    assert isinstance(scheduler._plan_executor, ThreadPoolExecutor)
    await scheduler.stop(timeout=2.0)
    assert scheduler._plan_executor is None


async def test_async_scheduler_delay_runs_once() -> None:
    """异步一次性延时只执行一次."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    called = asyncio.Event()

    async def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("once", Delay(0.0), job)
    scheduler.start()
    await asyncio.wait_for(called.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert calls == [1]
    assert scheduler.stats().submitted == 1


async def test_async_scheduler_cron_uses_wall_clock() -> None:
    """异步 Cron 任务按注入的墙钟触发."""
    monotonic = FakeClock()
    wall = FakeClock(_utc_timestamp(2024, 1, 1))
    called = asyncio.Event()

    async def job() -> None:
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("cron", Cron("* * * * *", timezone="UTC"), job)
    scheduler.start()
    wall.advance(60)
    await asyncio.wait_for(called.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert scheduler.stats().completed == 1


async def test_async_scheduler_skip_overlap() -> None:
    """异步 skip 策略在上一轮未结束时跳过本轮."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = asyncio.Event()
    gate = asyncio.Event()

    async def job() -> None:
        calls.append(1)
        started.set()
        await gate.wait()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, overlap="skip")
    scheduler.add("skip", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await asyncio.wait_for(started.wait(), 2.0)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().skipped == 1)
    gate.set()
    await scheduler.stop(timeout=2.0)
    assert calls == [1]


async def test_async_scheduler_queue_overlap() -> None:
    """异步 queue 策略允许下一轮排队等待."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = asyncio.Event()
    second_done = asyncio.Event()
    gate = asyncio.Event()

    async def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            started.set()
            await gate.wait()
        else:
            second_done.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, overlap="queue")
    scheduler.add("queue", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await asyncio.wait_for(started.wait(), 2.0)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().in_flight == 2)
    gate.set()
    await asyncio.wait_for(second_done.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert calls == [1, 2]
    assert scheduler.stats().completed == 2


async def test_async_scheduler_replace_cancels_running_round() -> None:
    """异步 replace 能取消正在执行的上一轮."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    cancelled = asyncio.Event()
    second_done = asyncio.Event()

    async def job() -> None:
        calls.append(len(calls) + 1)
        if len(calls) == 1:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
        else:
            second_done.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, overlap="replace")
    scheduler.add("replace", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await _wait_until_async(lambda: len(calls) == 1)
    monotonic.advance(1.0)
    await asyncio.wait_for(cancelled.wait(), 2.0)
    await asyncio.wait_for(second_done.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    stats = scheduler.stats()
    assert stats.replaced >= 1
    assert stats.completed == 1


async def test_async_scheduler_queue_full_counts_backpressure() -> None:
    """异步队列满时丢弃并计数."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    started = asyncio.Event()
    gate = asyncio.Event()

    async def job() -> None:
        calls.append(1)
        started.set()
        await gate.wait()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, queue_size=1)
    scheduler.add("full", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await asyncio.wait_for(started.wait(), 2.0)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().in_flight == 2)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().queue_full == 1)
    gate.set()
    await scheduler.stop(timeout=2.0)
    assert scheduler.stats().queue_full == 1
    assert scheduler.stats().completed == 2


async def test_async_scheduler_task_exception_is_isolated() -> None:
    """异步任务异常只计数并回调，下一轮继续."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    errors: list[tuple[str, BaseException]] = []

    async def job() -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")

    scheduler = _make_async_scheduler(
        monotonic=monotonic,
        wall=wall,
        on_error=lambda name, err: errors.append((name, err)),
    )
    scheduler.add("boom", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().failed == 1)
    monotonic.advance(1.0)
    await _wait_until_async(lambda: scheduler.stats().completed == 1)
    await scheduler.stop(timeout=2.0)
    assert len(errors) == 1
    assert isinstance(errors[0][1], RuntimeError)
    assert scheduler.stats().failed == 1


async def test_async_scheduler_stop_timeout_marks_stuck() -> None:
    """异步 stop 超时标记 stuck，任务结束后再次 stop 清零."""
    monotonic = FakeClock()
    wall = FakeClock()
    started = asyncio.Event()
    gate = asyncio.Event()

    async def job() -> None:
        started.set()
        await gate.wait()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("stuck", Interval(1.0), job)
    scheduler.start()
    monotonic.advance(1.0)
    await asyncio.wait_for(started.wait(), 2.0)
    await scheduler.stop(timeout=0.05)
    assert scheduler.stats().stuck == 1
    gate.set()
    await scheduler.stop(timeout=2.0)
    assert scheduler.stats().stuck == 0


class _BlockingSchedule:
    """注册期正常返回，之后的 next_after 阻塞到放行，用于制造调度循环卡死."""

    def __init__(self) -> None:
        self.calls = 0
        self.planning = threading.Event()
        self.release = threading.Event()

    def next_after(self, now: float) -> float:
        self.calls += 1
        if self.calls > 1:
            self.planning.set()
            self.release.wait(10.0)
        return now + 60.0


async def test_async_scheduler_stop_after_cancelled_loop_task_is_idempotent() -> None:
    """stop 超时取消调度循环后, 再次 stop 不能把 CancelledError 抛给调用方."""
    monotonic = FakeClock()
    wall = FakeClock()
    schedule = _BlockingSchedule()
    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("slow", cast("Any", schedule), lambda: None)
    scheduler.start()
    try:
        monotonic.advance(60.0)
        await asyncio.wait_for(asyncio.to_thread(schedule.planning.wait), 2.0)
        await scheduler.stop(timeout=0.05)
        await scheduler.stop(timeout=0.05)
    finally:
        schedule.release.set()


async def test_async_scheduler_stop_tolerates_externally_cancelled_loop_task() -> None:
    """调度任务被外部取消(如事件循环关停)后, stop 仍然正常返回."""
    monotonic = FakeClock()
    wall = FakeClock()
    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("noop", Interval(60.0), lambda: None)
    scheduler.start()
    loop_task = scheduler._loop_task
    assert loop_task is not None
    loop_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await loop_task
    await scheduler.stop(timeout=0.05)
    await scheduler.stop(timeout=0.05)


async def test_async_scheduler_awaits_async_on_error() -> None:
    """异步调度器必须 await 协程 on_error，不能静默丢弃通知."""
    monotonic = FakeClock()
    wall = FakeClock()
    errors: list[tuple[str, BaseException]] = []
    notified = asyncio.Event()

    async def on_error(name: str, err: BaseException) -> None:
        errors.append((name, err))
        notified.set()

    def boom() -> None:
        raise RuntimeError("boom")

    scheduler = _make_async_scheduler(
        monotonic=monotonic,
        wall=wall,
        on_error=cast("Any", on_error),
    )
    scheduler.add("boom", Delay(0.0), boom)
    scheduler.start()
    try:
        await asyncio.wait_for(notified.wait(), 2.0)
    finally:
        await scheduler.stop(timeout=2.0)
    assert errors
    assert errors[0][0] == "boom"
    assert isinstance(errors[0][1], RuntimeError)


async def test_async_scheduler_releases_guard_when_cancelled_during_acquire() -> None:
    """子任务在 await acquire 时被取消：线程若已拿到租约必须补偿释放."""
    acquire_entered = threading.Event()
    gate = threading.Event()

    class SlowGuard:
        def __init__(self) -> None:
            self.held: set[str] = set()
            self.release_calls = 0

        def acquire(self, name: str) -> bool:
            acquire_entered.set()
            gate.wait(2)
            self.held.add(name)
            return True

        def release(self, name: str) -> None:
            self.release_calls += 1
            self.held.discard(name)

    guard = SlowGuard()
    scheduler = _make_async_scheduler(monotonic=FakeClock(), wall=FakeClock(), guard=guard)
    task = _AsyncTask(
        name="k",
        schedule=Delay(0.0),
        func=lambda: None,
        args=(),
        kwargs={},
        uses_wall_clock=False,
        next_due=0.0,
    )
    child = asyncio.create_task(scheduler._execute(_AsyncWorkItem(task=task)))
    assert await asyncio.to_thread(acquire_entered.wait, 2)
    child.cancel()
    with pytest.raises(asyncio.CancelledError):
        await child

    gate.set()  # 放行线程里的 acquire；补偿释放由 done callback 完成
    for _ in range(100):
        if guard.release_calls and not guard.held:
            break
        await asyncio.sleep(0.01)
    assert guard.held == set()
    assert guard.release_calls == 1


async def test_async_scheduler_next_after_does_not_block_event_loop() -> None:
    """运行期 next_after 即使阻塞，事件循环仍能调度其它协程."""
    monotonic = FakeClock()
    entered = threading.Event()
    release = threading.Event()
    completed = asyncio.Event()

    class SlowSchedule:
        uses_wall_clock = False
        calls = 0

        def next_after(self, now: float) -> float:
            type(self).calls += 1
            if type(self).calls == 2:
                entered.set()
                release.wait(2)
            return now + 1.0

    async def job() -> None:
        completed.set()

    async def tick() -> None:
        await asyncio.sleep(0)

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=FakeClock())
    scheduler.add("slow", cast("Any", SlowSchedule()), job)
    scheduler.start()
    try:
        monotonic.advance(1.0)
        assert await asyncio.to_thread(entered.wait, 2)
        await asyncio.wait_for(tick(), 0.5)
        release.set()
        await asyncio.wait_for(completed.wait(), 2)
    finally:
        release.set()
        await scheduler.stop(timeout=2.0)


async def test_async_scheduler_rollback_recompute_does_not_block_event_loop() -> None:
    """墙钟回拨触发的重算同样不能阻塞事件循环."""
    base = _utc_timestamp(2024, 1, 1)
    wall = FakeClock(base)
    entered = threading.Event()
    release = threading.Event()

    class SlowWallSchedule:
        uses_wall_clock = True
        calls = 0

        def next_after(self, now: float) -> float:
            type(self).calls += 1
            if type(self).calls == 2:
                entered.set()
                release.wait(2)
            return now + 3600.0

    async def tick() -> None:
        await asyncio.sleep(0)

    scheduler = _make_async_scheduler(monotonic=FakeClock(), wall=wall)
    scheduler.add("slow", cast("Any", SlowWallSchedule()), lambda: None)
    scheduler.start()
    try:
        wall.set(base - 1)
        assert await asyncio.to_thread(entered.wait, 2)
        await asyncio.wait_for(tick(), 0.5)
    finally:
        release.set()
        await scheduler.stop(timeout=2.0)


async def test_async_scheduler_wall_clock_rollback_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """异步调度器检测墙钟回拨并记录 WARNING."""
    base = _utc_timestamp(2024, 1, 1)
    monotonic = FakeClock()
    wall = FakeClock(base)
    calls: list[int] = []
    called = asyncio.Event()

    async def job() -> None:
        calls.append(1)
        called.set()

    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall)
    scheduler.add("rollback", Cron("* * * * *", timezone="UTC"), job)
    with caplog.at_level(logging.WARNING, logger="omniutils.scheduler.aio"):
        scheduler.start()
        wall.advance(60)
        await asyncio.wait_for(called.wait(), 2.0)
        called.clear()
        wall.set(base + 30)
        await _wait_until_async(
            lambda: any("moved backwards" in record.getMessage() for record in caplog.records),
        )
        assert not called.is_set()
        wall.set(base + 60)
        await asyncio.wait_for(called.wait(), 2.0)
    await scheduler.stop(timeout=2.0)
    assert len(calls) >= 2


async def test_async_scheduler_guard_skips_when_lease_held() -> None:
    """异步调度器通过守卫跳过未获取租约的任务."""
    monotonic = FakeClock()
    wall = FakeClock()
    calls: list[int] = []
    guard = MemoryTaskGuard()
    assert guard.acquire("guarded")
    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, guard=guard)
    scheduler.add("guarded", Delay(0.0), lambda: calls.append(1))
    scheduler.start()
    await _wait_until_async(lambda: scheduler.stats().guard_skipped == 1)
    await scheduler.stop(timeout=2.0)
    assert calls == []
    guard.release("guarded")


async def test_async_scheduler_guard_is_released_after_execution() -> None:
    """任务结束后必须归还守卫；释放经由线程池，不能因取消而丢失."""
    monotonic = FakeClock()
    wall = FakeClock()
    guard = MemoryTaskGuard()
    scheduler = _make_async_scheduler(monotonic=monotonic, wall=wall, guard=guard)
    scheduler.add("guarded", Delay(0.0), lambda: None)
    scheduler.start()
    await _wait_until_async(lambda: scheduler.stats().completed == 1)
    await _wait_until_async(lambda: guard.held_names() == set())
    await scheduler.stop(timeout=2.0)
    assert guard.held_names() == set()
    assert scheduler.stats().guard_errors == 0
