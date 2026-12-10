"""命名客户端注册表的关闭语义：失败保留、成功移除、取消安全."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future
from typing import Any

import pytest

import omniutils.client.registry.helpers as registry_helpers
from omniutils.client.errors import ClientConfigError, ClientStateError
from omniutils.client.registry import (
    AsyncClientRegistry,
    AsyncRegistryState,
    SyncClientRegistry,
    SyncRegistryState,
)


class _FakeClient(SyncClientRegistry):
    """只记录关闭状态的最小同步客户端."""

    def __init__(self, meta: Any, *, logger: Any = None) -> None:
        self._meta = meta
        self._logger = logger
        self._closed = False
        self.fail_close = False

    @property
    def meta(self) -> Any:
        return self._meta

    @property
    def started(self) -> bool:
        return True

    def start(self) -> _FakeClient:
        return self

    def close(self) -> None:
        if self.fail_close:
            raise RuntimeError("close failed")
        self._closed = True


class _FakeAsyncClient(AsyncClientRegistry):
    """只记录关闭状态的最小异步客户端."""

    def __init__(self, meta: Any, *, logger: Any = None) -> None:
        self._meta = meta
        self._logger = logger
        self._closed = False

    @property
    def meta(self) -> Any:
        return self._meta

    @property
    def started(self) -> bool:
        return True

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        return None

    async def start(self) -> _FakeAsyncClient:
        return self

    async def aclose(self) -> None:
        self._closed = True


@pytest.fixture(autouse=True)
def _clear_registries() -> Iterator[None]:
    _FakeClient.registry_state().clear()
    _FakeAsyncClient.registry_state().clear()
    yield
    _FakeClient.registry_state().clear()
    _FakeAsyncClient.registry_state().clear()


def test_sync_open_is_single_flight_across_threads() -> None:
    """并发 open() 同一名称只允许一个线程执行 start()."""
    release = threading.Event()
    lock = threading.Lock()
    init_count = [0]
    start_count = [0]

    class SlowStart(_FakeClient):
        def __init__(self, meta: Any, *, logger: Any = None) -> None:
            super().__init__(meta, logger=logger)
            self._started = False

        @classmethod
        def init(
            cls,
            meta: Any,
            *,
            name: str = "default",
            logger: Any = None,
            observer: Any = None,
        ) -> SlowStart:
            client = super().init(meta, name=name, logger=logger, observer=observer)
            with lock:
                init_count[0] += 1
            return client

        @property
        def started(self) -> bool:
            return self._started

        def start(self) -> SlowStart:
            with lock:
                start_count[0] += 1
            release.wait(2)
            self._started = True
            return self

    def opener() -> None:
        SlowStart.open({"k": 1}, name="dup")

    threads = [threading.Thread(target=opener) for _ in range(2)]
    for thread in threads:
        thread.start()
    try:
        _wait_until(lambda: init_count[0] == 2, timeout=2)
        release.set()
        for thread in threads:
            thread.join(2)
            assert not thread.is_alive()
    finally:
        release.set()
    assert start_count[0] == 1


def test_sync_close_wakes_open_follower_before_leader_finishes() -> None:
    """Leader 仍卡在 start() 时，关闭也必须让并发 open 等待者退出."""
    release = threading.Event()
    waiting = threading.Event()

    class SlowStart(_FakeClient):
        entered = threading.Event()

        def __init__(self, meta: Any, *, logger: Any = None) -> None:
            super().__init__(meta, logger=logger)
            self._started = False

        @property
        def started(self) -> bool:
            return self._started and not self._closed

        @property
        def closed(self) -> bool:
            return self._closed

        def start(self) -> SlowStart:
            self.entered.set()
            release.wait(2)
            self._started = True
            return self

    SlowStart.init(meta=1)
    leader_errors: list[Exception] = []
    follower_errors: list[Exception] = []

    def leader() -> None:
        try:
            SlowStart.open(1)
        except ClientStateError as err:
            leader_errors.append(err)

    def follower() -> None:
        try:
            SlowStart.open(1)
        except ClientStateError as err:
            follower_errors.append(err)

    leader_thread = threading.Thread(target=leader)
    leader_thread.start()
    assert SlowStart.entered.wait(2)
    entry = SlowStart.registry_state().entries["default"]
    starting = entry.starting
    assert starting is not None
    original_wait = starting.wait

    def observable_wait(timeout: float | None = None) -> bool:
        waiting.set()
        return original_wait(timeout)

    starting.wait = observable_wait  # type: ignore[method-assign]
    follower_thread = threading.Thread(target=follower)
    follower_thread.start()
    try:
        assert waiting.wait(2)
        SlowStart.close_named("default")
        follower_thread.join(2)
        assert not follower_thread.is_alive()
        assert len(follower_errors) == 1 and isinstance(follower_errors[0], ClientStateError)
        assert SlowStart.instances() == {}
    finally:
        release.set()
        leader_thread.join(2)
        follower_thread.join(2)
    assert len(leader_errors) == 1 and isinstance(leader_errors[0], ClientStateError)


def test_late_callbacks_clean_original_registry_state() -> None:
    """状态替换后，后台关闭与探测回调仍只清理原状态."""
    client = _FakeClient.init(meta=1, name="a")
    original = _FakeClient.registry_state()
    entry = original.entries["a"]
    entry.closing = True
    box: Future[Any] = Future()
    box.set_result(None)
    entry.probe = (client, box)
    replacement = SyncRegistryState()
    _FakeClient.use_registry_state(replacement)
    try:
        _FakeClient._finish_late_close(original, "a", client, box)
        _FakeClient._finish_probe(original, "a", client, box)
        assert original.entries == {}
        assert replacement.entries == {}
    finally:
        _FakeClient.use_registry_state(original)


def test_bounded_close_completion_race_is_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """等待超时与 close 完成交错时按成功收尾，不能误报客户端 TimeoutError."""
    release = threading.Event()

    class Slow(_FakeClient):
        def close(self) -> None:
            release.wait(2)
            self._closed = True

    class RaceFuture(Future[None]):
        def set_result(self, result: None) -> None:
            if not self.done():
                super().set_result(result)

        def set_exception(self, exception: BaseException | None) -> None:
            if not self.done():
                super().set_exception(exception)

    def completing_wait(
        futures: set[Future[Any]], timeout: float | None = None
    ) -> tuple[set[Future[Any]], set[Future[Any]]]:
        box = next(iter(futures))
        box.set_result(None)
        return {box}, set()

    monkeypatch.setattr(registry_helpers, "Future", RaceFuture)
    monkeypatch.setattr(registry_helpers, "wait", completing_wait)
    Slow.init(meta=1, name="slow")
    try:
        Slow.close_named("slow", timeout=0.01)
        assert Slow.instances() == {}
        assert Slow.registry_state().closing_names() == set()
    finally:
        release.set()


def test_probe_health_waits_outside_registry_lock() -> None:
    """探测等待不能持有注册表锁，否则所有名称的 init/open/close 都被拖住."""
    ping_started = threading.Event()
    release = threading.Event()

    class SlowPing(_FakeClient):
        def ping(self) -> bool:
            ping_started.set()
            release.wait(2)
            return True

    client = SlowPing(1)

    def probe() -> None:
        with contextlib.suppress(BaseException):
            SlowPing._probe_health("missing", client, 0.2)

    thread = threading.Thread(target=probe)
    thread.start()
    try:
        assert ping_started.wait(2)
        assert SlowPing.registry_state().lock.acquire(timeout=0.1) is True
        SlowPing.registry_state().lock.release()
    finally:
        release.set()
        thread.join(2)


def test_close_all_recovers_names_when_interrupted() -> None:
    """close() 抛 KeyboardInterrupt 时，未处理的名称不能卡在 closing."""
    first = _FakeClient.init(meta=1, name="a")
    _FakeClient.init(meta=2, name="b")

    def interrupt() -> None:
        raise KeyboardInterrupt

    first.close = interrupt  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        _FakeClient.close_all()
    assert _FakeClient.registry_state().closing_names() == set()
    _FakeClient.init(meta=2, name="b")


def test_close_named_keeps_entry_when_close_fails() -> None:
    """关闭失败时条目保留, 修复外部条件后可以重试."""
    client = _FakeClient.init(meta=1, name="a")
    client.fail_close = True
    with pytest.raises(RuntimeError):
        _FakeClient.close_named("a")
    assert _FakeClient.instances() == {"a": client}
    client.fail_close = False
    _FakeClient.close_named("a")
    assert _FakeClient.instances() == {}


def test_close_all_keeps_failed_and_removes_closed() -> None:
    """批量关闭：失败项保留并汇报, 成功项移除."""
    good = _FakeClient.init(meta=1, name="good")
    bad = _FakeClient.init(meta=2, name="bad")
    bad.fail_close = True
    with pytest.raises(ClientStateError, match="bad"):
        _FakeClient.close_all()
    assert _FakeClient.instances() == {"bad": bad}
    assert good._closed


def test_close_named_does_not_remove_replacement_registered_during_close() -> None:
    """关闭期间注册的同名新实例不能被误删."""
    old = _FakeClient.init(meta=1, name="a")
    replacement = _FakeClient(2)

    def replace() -> None:
        _FakeClient.registry_state().put("a", replacement)

    old.close = replace  # type: ignore[method-assign]
    _FakeClient.close_named("a")
    assert _FakeClient.instances() == {"a": replacement}


def test_concurrent_close_named_waits_for_shared_task() -> None:
    """第二个同步关闭调用必须等待同一个关闭任务, 不能在资源仍开放时返回."""
    client = _FakeClient.init(meta=1, name="a")
    entered = threading.Event()
    release = threading.Event()

    def slow_close() -> None:
        entered.set()
        release.wait(2.0)
        client._closed = True

    client.close = slow_close  # type: ignore[method-assign]
    first = threading.Thread(target=lambda: _FakeClient.close_named("a"))
    first.start()
    assert entered.wait(2.0)
    second = threading.Thread(target=lambda: _FakeClient.close_named("a"))
    second.start()
    second.join(timeout=0.2)
    blocked = second.is_alive()
    release.set()
    first.join(2.0)
    second.join(2.0)

    assert blocked
    assert client._closed is True
    assert _FakeClient.instances() == {}


def test_close_all_joins_in_progress_close() -> None:
    """close_all 不能跳过已有关闭任务, 必须等待其结束."""
    client = _FakeClient.init(meta=1, name="a")
    entered = threading.Event()
    release = threading.Event()

    def slow_close() -> None:
        entered.set()
        release.wait(2.0)
        client._closed = True

    client.close = slow_close  # type: ignore[method-assign]
    first = threading.Thread(target=lambda: _FakeClient.close_named("a"))
    first.start()
    assert entered.wait(2.0)
    closing_all = threading.Thread(target=_FakeClient.close_all)
    closing_all.start()
    closing_all.join(timeout=0.2)
    blocked = closing_all.is_alive()
    release.set()
    first.join(2.0)
    closing_all.join(2.0)

    assert blocked
    assert client._closed is True
    assert _FakeClient.instances() == {}


async def test_async_close_named_failure_keeps_entry() -> None:
    """异步关闭失败包装为 ClientStateError, 条目保留以便重试."""
    client = _FakeAsyncClient.init(meta=1, name="a")

    async def fail() -> None:
        raise RuntimeError("boom")

    client.aclose = fail  # type: ignore[method-assign]
    with pytest.raises(ClientStateError, match="boom"):
        await _FakeAsyncClient.aclose_named("a")
    assert _FakeAsyncClient.instances() == {"a": client}


async def test_async_close_named_cancellation_keeps_entry() -> None:
    """关闭被取消时不能从注册表移除, 否则调用方再也关不掉它."""
    client = _FakeAsyncClient.init(meta=1, name="a")
    started = asyncio.Event()

    async def slow_close() -> None:
        started.set()
        await asyncio.Event().wait()

    client.aclose = slow_close  # type: ignore[method-assign]
    task = asyncio.create_task(_FakeAsyncClient.aclose_named("a"))
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert _FakeAsyncClient.instances() == {"a": client}


async def test_async_concurrent_close_named_waits_for_shared_task() -> None:
    """第二个关闭调用必须等待同一个关闭任务，不能在资源仍开放时返回."""
    client = _FakeAsyncClient.init(meta=1, name="a")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_close() -> None:
        entered.set()
        await release.wait()
        client._closed = True

    client.aclose = slow_close  # type: ignore[method-assign]
    first = asyncio.create_task(_FakeAsyncClient.aclose_named("a"))
    await asyncio.wait_for(entered.wait(), 1)
    second = asyncio.create_task(_FakeAsyncClient.aclose_named("a"))
    await asyncio.sleep(0)
    assert second.done() is False
    release.set()
    await asyncio.gather(first, second)
    assert client._closed is True
    assert _FakeAsyncClient.instances() == {}


async def test_async_close_all_joins_in_progress_close() -> None:
    """close_all 不能跳过已有关闭任务，必须等待其结束."""
    client = _FakeAsyncClient.init(meta=1, name="a")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_close() -> None:
        entered.set()
        await release.wait()
        client._closed = True

    client.aclose = slow_close  # type: ignore[method-assign]
    first = asyncio.create_task(_FakeAsyncClient.aclose_named("a"))
    await asyncio.wait_for(entered.wait(), 1)
    closing_all = asyncio.create_task(_FakeAsyncClient.aclose_all())
    await asyncio.sleep(0)
    assert closing_all.done() is False
    release.set()
    await asyncio.gather(first, closing_all)
    assert _FakeAsyncClient.instances() == {}


async def test_async_close_all_keeps_failed_and_removes_closed() -> None:
    """异步批量关闭：失败项保留并汇报, 成功项移除."""
    good = _FakeAsyncClient.init(meta=1, name="good")
    bad = _FakeAsyncClient.init(meta=2, name="bad")

    async def fail() -> None:
        raise RuntimeError("boom")

    bad.aclose = fail  # type: ignore[method-assign]
    with pytest.raises(ClientStateError, match="bad"):
        await _FakeAsyncClient.aclose_all()
    assert _FakeAsyncClient.instances() == {"bad": bad}
    assert good._closed


async def test_async_close_all_success_removes_entries() -> None:
    """全部关闭成功时注册表清空."""
    good = _FakeAsyncClient.init(meta=1, name="good")
    await _FakeAsyncClient.aclose_all()
    assert _FakeAsyncClient.instances() == {}
    assert good._closed


def test_init_and_lookup_reject_name_being_closed() -> None:
    """关闭动作在锁外执行期间，新注册与查表必须被拒绝."""
    client = _FakeClient.init(meta=1, name="a")
    entered = threading.Event()
    release = threading.Event()

    def slow_close() -> None:
        entered.set()
        release.wait(1)
        client._closed = True

    client.close = slow_close  # type: ignore[method-assign]
    thread = threading.Thread(target=lambda: _FakeClient.close_named("a"))
    thread.start()
    try:
        assert entered.wait(1)
        with pytest.raises(ClientStateError, match="is closing"):
            _FakeClient.init(meta=1, name="a")
        with pytest.raises(ClientStateError, match="is closing"):
            _FakeClient.lookup("a")
    finally:
        release.set()
        thread.join(2)
    assert _FakeClient.instances() == {}


async def test_async_init_and_lookup_reject_name_being_closed() -> None:
    """异步注册表在关闭期间同样拒绝复用旧实例."""
    _FakeAsyncClient.init(meta=1, name="a")
    client = _FakeAsyncClient.lookup("a")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def slow_close() -> None:
        entered.set()
        await release.wait()
        client._closed = True

    client.aclose = slow_close  # type: ignore[method-assign]
    task = asyncio.create_task(_FakeAsyncClient.aclose_named("a"))
    await asyncio.wait_for(entered.wait(), 1)
    try:
        with pytest.raises(ClientStateError, match="is closing"):
            _FakeAsyncClient.init(meta=1, name="a")
        with pytest.raises(ClientStateError, match="is closing"):
            _FakeAsyncClient.lookup("a")
    finally:
        release.set()
        await task
    assert _FakeAsyncClient.instances() == {}


def test_sync_health_all_times_out_stuck_client() -> None:
    """同步健康检查可以给每个客户端设置等待上限."""

    class Stuck(_FakeClient):
        def __init__(self, meta: Any, *, logger: Any = None) -> None:
            super().__init__(meta, logger=logger)
            self.release = threading.Event()

        def ping(self) -> bool:
            self.release.wait(2)
            return True

    client = Stuck.init(meta=1, name="stuck")
    try:
        assert Stuck.health_all(timeout=0.05) == {"stuck": False}
    finally:
        client.release.set()


def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    """轮询等待条件成立，避免依赖固定 sleep 的时序."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("等待条件超时")


def test_sync_close_named_times_out_and_keeps_name_blocked() -> None:
    """close() 卡住时关闭调用要有上限，期间名称不能被重新初始化."""
    release = threading.Event()

    class Slow(_FakeClient):
        def close(self) -> None:
            release.wait(5)
            self._closed = True

    Slow.init(meta=1, name="slow")
    try:
        with pytest.raises(ClientStateError, match="timed out"):
            Slow.close_named("slow", timeout=0.05)
        with pytest.raises(ClientStateError, match="is closing"):
            Slow.lookup("slow")
        with pytest.raises(ClientStateError, match="is closing"):
            Slow.init(meta=1, name="slow")
    finally:
        release.set()
    _wait_until(lambda: not Slow.instances() and not Slow.registry_state().closing_names())
    with pytest.raises(ClientStateError, match="not initialized"):
        Slow.lookup("slow")


def test_sync_close_named_late_failure_allows_retry() -> None:
    """超时后的 close() 若失败，名称解除封锁并保留实例供重试."""
    release = threading.Event()

    class Flaky(_FakeClient):
        attempts = 0

        def close(self) -> None:
            type(self).attempts += 1
            if type(self).attempts == 1:
                release.wait(5)
                raise RuntimeError("late close failed")
            self._closed = True

    Flaky.init(meta=1, name="flaky")
    try:
        with pytest.raises(ClientStateError, match="timed out"):
            Flaky.close_named("flaky", timeout=0.05)
    finally:
        release.set()
    _wait_until(lambda: not Flaky.registry_state().closing_names())
    assert "flaky" in Flaky.instances()
    Flaky.close_named("flaky")
    assert Flaky.instances() == {}
    assert Flaky.attempts == 2


def test_sync_close_all_times_out_but_closes_others() -> None:
    """批量关闭中单个超时不影响其它客户端，失败列表包含超时名称."""
    release = threading.Event()

    class Mixed(_FakeClient):
        def close(self) -> None:
            if self.meta == 1:
                release.wait(5)
            self._closed = True

    Mixed.init(meta=1, name="stuck")
    Mixed.init(meta=2, name="fast")
    try:
        with pytest.raises(ClientStateError, match="stuck"):
            Mixed.close_all(timeout=0.05)
        assert "fast" not in Mixed.instances()
        assert "stuck" in Mixed.instances()
        assert "stuck" in Mixed.registry_state().closing_names()
    finally:
        release.set()
    _wait_until(lambda: not Mixed.instances() and not Mixed.registry_state().closing_names())


def test_sync_close_timeout_must_be_positive() -> None:
    """timeout 在动作开始前校验，非法值不留下关闭中标记."""
    _FakeClient.init(meta=1, name="a")
    with pytest.raises(ClientConfigError):
        _FakeClient.close_named("a", timeout=0)
    with pytest.raises(ClientConfigError):
        _FakeClient.close_all(timeout=float("nan"))
    assert _FakeClient.registry_state().closing_names() == set()
    assert "a" in _FakeClient.instances()


def test_abandon_named_recovers_stuck_close_without_touching_new_instance() -> None:
    """超时后可以显式放弃名称，随后能注册同名新实例."""
    release = threading.Event()

    class Reusable(_FakeClient):
        def __init__(self, meta: Any, *, logger: Any = None) -> None:
            super().__init__(meta, logger=logger)
            self.finished = threading.Event()

        def close(self) -> None:
            if self.meta == 1:
                release.wait(5)
            self._closed = True
            self.finished.set()

    old = Reusable.init(meta=1, name="svc")
    with pytest.raises(ClientStateError, match="timed out"):
        Reusable.close_named("svc", timeout=0.05)
    assert Reusable.abandon_named("svc") is True
    assert Reusable.instances() == {}
    assert Reusable.registry_state().closing_names() == set()
    new = Reusable.init(meta=2, name="svc")
    try:
        release.set()
        _wait_until(old.finished.is_set)
        assert Reusable.instances() == {"svc": new}
        assert new._closed is False
    finally:
        Reusable.close_named("svc")
    assert old._closed is True


def test_late_close_does_not_remove_same_name_replacement() -> None:
    """超时回调只清理自己那一个实例，同名替换保持不动."""
    old = _FakeClient.init(meta=1, name="svc")
    replacement = _FakeClient(2)
    _FakeClient.registry_state().put("svc", replacement)
    box: Future[None] = Future()
    box.set_result(None)
    _FakeClient._finish_late_close(_FakeClient.registry_state(), "svc", old, box)
    assert _FakeClient.instances() == {"svc": replacement}


def test_abandon_named_rejects_healthy_or_missing_names() -> None:
    """只有真正卡住的关闭才允许放弃，正常实例不会被误放."""
    client = _FakeClient.init(meta=1, name="a")
    assert _FakeClient.abandon_named("a") is False
    assert _FakeClient.abandon_all() == []
    assert _FakeClient.instances() == {"a": client}
    assert _FakeClient.abandon_named("missing") is False


def test_abandon_all_recovers_all_stuck_names() -> None:
    """批量放弃只覆盖已超时且仍在后台关闭的名称."""
    release = threading.Event()

    class Stuck(_FakeClient):
        def close(self) -> None:
            release.wait(5)

    Stuck.init(meta=1, name="a")
    Stuck.init(meta=2, name="b")
    try:
        with pytest.raises(ClientStateError, match="a"):
            Stuck.close_all(timeout=0.05)
        assert set(Stuck.registry_state().stuck_names()) == {"a", "b"}
        assert set(Stuck.abandon_all()) == {"a", "b"}
        assert Stuck.instances() == {}
        assert Stuck.registry_state().closing_names() == set()
        assert Stuck.registry_state().stuck_names() == set()
    finally:
        release.set()


def test_health_all_reuses_stuck_probe() -> None:
    """探测卡住时后续健康检查复用同一线程，不会每次新建."""
    release = threading.Event()

    class SlowPing(_FakeClient):
        calls = 0

        def ping(self) -> bool:
            type(self).calls += 1
            release.wait(5)
            return True

    SlowPing.init(meta=1, name="p")
    try:
        assert SlowPing.health_all(timeout=0.05) == {"p": False}
        assert SlowPing.health_all(timeout=0.05) == {"p": False}
        assert SlowPing.calls == 1
    finally:
        release.set()
    _wait_until(lambda: not SlowPing.registry_state().probe_names())
    assert SlowPing.health_all(timeout=1) == {"p": True}
    assert SlowPing.calls == 2


def test_health_probe_result_is_consumed_after_failure() -> None:
    """探测异常由回调取走，条目清理后下一次健康检查可以重新探测."""

    class FailingPing(_FakeClient):
        calls = 0

        def ping(self) -> bool:
            type(self).calls += 1
            raise RuntimeError("down")

    FailingPing.init(meta=1, name="f")
    assert FailingPing.health_all(timeout=1) == {"f": False}
    _wait_until(lambda: not FailingPing.registry_state().probe_names())
    assert FailingPing.health_all(timeout=1) == {"f": False}
    assert FailingPing.calls == 2


def test_sync_use_registry_state_isolates_names() -> None:
    """注入独立状态后从空注册表开始；恢复旧状态后原有实例仍在."""
    original = _FakeClient.registry_state()
    shared = _FakeClient.init(meta=1, name="shared")
    isolated = SyncRegistryState()
    assert _FakeClient.use_registry_state(isolated) is original
    try:
        assert _FakeClient.registry_state() is isolated
        assert _FakeClient.instances() == {}
        _FakeClient.init(meta=2, name="local")
        assert set(_FakeClient.instances()) == {"local"}
    finally:
        assert _FakeClient.use_registry_state(original) is isolated
    assert _FakeClient.instances() == {"shared": shared}


async def test_async_use_registry_state_isolates_names() -> None:
    """异步注册表同样支持状态注入，初始化任务与实例都留在注入状态里."""
    original = _FakeAsyncClient.registry_state()
    shared = _FakeAsyncClient.init(meta=1, name="shared")
    isolated = AsyncRegistryState()
    assert _FakeAsyncClient.use_registry_state(isolated) is original
    try:
        assert _FakeAsyncClient.registry_state() is isolated
        assert _FakeAsyncClient.instances() == {}
        local = _FakeAsyncClient.init(meta=2, name="local")
        assert _FakeAsyncClient.lookup("local") is local
        assert _FakeAsyncClient.pending_names() == []
    finally:
        assert _FakeAsyncClient.use_registry_state(original) is isolated
    assert _FakeAsyncClient.instances() == {"shared": shared}


def test_sync_registry_close_wait_ignores_superseded_generation() -> None:
    """等待关闭期间新一代关闭开始时，旧事件的结果不得被误读成成功或失败."""
    from omniutils.client.registry.state import SyncEntry

    state = SyncRegistryState()
    entry = SyncEntry(client=object())
    state.entries["n"] = entry
    old_event = threading.Event()
    entry.close_event = old_event
    entry.close_error = RuntimeError("first close failed")
    # leader1 失败并唤醒等待者.
    old_event.set()
    # 在 follower 读取结果前，leader2 开始新一轮关闭并重置共享结果字段.
    new_event = threading.Event()
    entry.close_event = new_event
    entry.close_error = None

    closed, error, next_event = SyncClientRegistry._wait_close_round(state, "n", entry, old_event, 0)
    assert closed is True
    assert error is None
    assert next_event is new_event

    # 新一代失败后，等待新事件能读到这一代的错误.
    entry.close_error = RuntimeError("second close failed")
    new_event.set()
    closed, error, next_event = SyncClientRegistry._wait_close_round(state, "n", entry, new_event, 0)
    assert closed is True
    assert isinstance(error, RuntimeError)
    assert next_event is None

    # 条目被移除（成功关闭或被显式放弃）后，旧事件只表示闭环结束.
    state.entries.clear()
    closed, error, next_event = SyncClientRegistry._wait_close_round(state, "n", entry, old_event, 0)
    assert (closed, error, next_event) == (True, None, None)
