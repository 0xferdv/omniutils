"""单例元类与 Singleton 基类的行为契约."""

from __future__ import annotations

import asyncio
import copy
import logging
import pickle
import threading

import pytest

from omniutils.singleton import Singleton, SingletonError, SingletonMeta


class Picklable(Singleton):
    """需要 pickle / copy 支持的单例, 必须定义在模块级."""


class Retryable(metaclass=SingletonMeta):
    """首次构造失败, 用于验证失败后可重试."""

    attempts = 0

    def __init__(self) -> None:
        type(self).attempts += 1
        if type(self).attempts == 1:
            raise RuntimeError("first init fails")


class AsyncService(metaclass=SingletonMeta):
    """带异步初始化的单例."""

    inits = 0

    async def __ainit__(self) -> None:
        type(self).inits += 1
        await asyncio.sleep(0)


def test_same_instance_and_ignored_args() -> None:
    """同一类只构造一次, 后续参数被忽略."""

    class Service(metaclass=SingletonMeta):
        def __init__(self, name: str = "default") -> None:
            self.name = name

    first = Service("a")
    second = Service("b")
    assert first is second
    assert first.name == "a"
    assert Service.get_instance() is first
    assert Service.has_instance()


def test_reset_and_clear() -> None:
    """reset_instance 重建实例, clear_all 清空槽位."""

    class Service(metaclass=SingletonMeta):
        def __init__(self, name: str = "default") -> None:
            self.name = name

    original = Service("a")
    rebuilt = Service.reset_instance("b")
    assert rebuilt is not original
    assert rebuilt.name == "b"
    assert Service.get_instance() is rebuilt
    Service.clear_all()
    assert not Service.has_instance()
    assert Service.get_instance() is None


def test_concurrent_shutdown_all_closes_each_instance_once() -> None:
    """并发 shutdown_all 对同一实例只能调用一次 close."""
    release = threading.Event()
    started = threading.Event()

    class Service(metaclass=SingletonMeta):
        closes = 0

        def close(self) -> None:
            type(self).closes += 1
            started.set()
            assert release.wait(2.0)

    Service()
    first = threading.Thread(target=SingletonMeta.shutdown_all)
    first.start()
    assert started.wait(2.0)

    second_result: list[list[type]] = []
    second = threading.Thread(target=lambda: second_result.append(SingletonMeta.shutdown_all()))
    second.start()
    second.join(timeout=2.0)
    # 第二个调用必须立即跳过已被认领的实例, 而不是阻塞在同一 close 上.
    blocked = second.is_alive()
    release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert not blocked
    assert Service.closes == 1
    assert second_result == [[]]


def test_shutdown_all_closes_in_reverse_creation_order() -> None:
    """shutdown_all 先关闭后创建的依赖方，再关闭构造期创建的依赖."""
    order: list[str] = []

    class Database(metaclass=SingletonMeta):
        def close(self) -> None:
            order.append("db")

    class Repository(metaclass=SingletonMeta):
        def __init__(self) -> None:
            self.db = Database()

        def close(self) -> None:
            order.append("repo")

    Repository()
    SingletonMeta.shutdown_all()
    assert order == ["repo", "db"]
    assert Repository.has_instance() is False
    assert Database.has_instance() is False


def test_shutdown_all_continues_after_close_failure() -> None:
    """单个 close 抛异常不阻断其余实例，抛错的实例仍被清出槽位."""
    order: list[str] = []

    class Broken(metaclass=SingletonMeta):
        def close(self) -> None:
            order.append("broken")
            raise RuntimeError("close failed")

    class Healthy(metaclass=SingletonMeta):
        def close(self) -> None:
            order.append("healthy")

    Broken()
    Healthy()
    closed = SingletonMeta.shutdown_all()
    # 逆创建序先关 Healthy，再关 Broken；后者失败不影响前者.
    assert order == ["healthy", "broken"]
    assert Broken not in closed
    assert Healthy in closed
    assert Broken.has_instance() is False
    assert Healthy.has_instance() is False


def test_construction_failure_can_retry() -> None:
    """__init__ 抛异常时槽位不写入, 下一次可重试."""
    Retryable.clear_all()
    Retryable.attempts = 0
    with pytest.raises(RuntimeError):
        Retryable()
    instance = Retryable()
    assert Retryable.get_instance() is instance
    assert Retryable.attempts == 2


def test_recursive_construction_raises() -> None:
    """__init__ 内再次构造自身会显式报错而不是栈溢出."""

    class Recursive(metaclass=SingletonMeta):
        def __init__(self) -> None:
            type(self)()

    with pytest.raises(SingletonError):
        Recursive()


def test_async_init_single_flight() -> None:
    """并发 aget 只执行一次初始化, 未创建时同步构造被拒绝."""
    AsyncService.clear_all()
    AsyncService.inits = 0
    with pytest.raises(SingletonError):
        AsyncService()

    async def run() -> tuple[object, ...]:
        return await asyncio.gather(AsyncService.aget(), AsyncService.aget(), AsyncService.aget())

    results = asyncio.run(run())
    assert results[0] is results[1] is results[2]
    assert AsyncService.inits == 1
    assert AsyncService.has_instance()
    # 已初始化完成后, Cls() 不再创建, 直接取回既有实例.
    assert AsyncService() is results[0]


def test_reset_instance_rejects_async_initialized_class_without_side_effects() -> None:
    """对 __ainit__ 单例调用 reset_instance 必须在改动状态前失败."""
    AsyncService.clear_all()
    AsyncService.inits = 0
    instance = asyncio.run(AsyncService.aget())
    with pytest.raises(SingletonError):
        AsyncService.reset_instance()
    assert AsyncService.get_instance() is instance


def test_ignored_args_log_does_not_leak_secrets(caplog: pytest.LogCaptureFixture) -> None:
    """重复构造被忽略时只记录参数数量与关键字名，不把 DSN/口令写进日志."""

    class Service(metaclass=SingletonMeta):
        def __init__(self, dsn: str = "", *, token: str = "") -> None:
            self.dsn = dsn

    with caplog.at_level(logging.WARNING):
        Service("redis://user:s3cret@db/0", token="t0ken")
        Service("redis://user:s3cret@db/0", token="t0ken")

    messages = [record.getMessage() for record in caplog.records]
    assert any("Singleton" in message for message in messages)
    text = "\n".join(messages)
    assert "s3cret" not in text
    assert "t0ken" not in text
    assert "token" in text


def test_singleton_pickle_and_copy() -> None:
    """Singleton 的序列化/拷贝取回当前实例."""
    Picklable.clear_all()
    config = Picklable()
    assert pickle.loads(pickle.dumps(config)) is config
    assert copy.copy(config) is config
    assert copy.deepcopy(config) is config


def test_reset_closes_old_instance() -> None:
    """reset_instance 重建时释放旧实例持有的资源."""
    closed: list[object] = []

    class Service(metaclass=SingletonMeta):
        def __init__(self, name: str = "a") -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self)

    original = Service("a")
    rebuilt = Service.reset_instance("b")
    assert rebuilt is not original
    assert rebuilt.name == "b"
    assert closed == [original]


def test_reset_closes_old_instance_even_when_rebuild_fails() -> None:
    """重建失败时旧实例同样关闭, 槽位保持为空以便重试."""
    closed: list[object] = []

    class Service(metaclass=SingletonMeta):
        def __init__(self, fail: bool = False) -> None:
            if fail:
                raise RuntimeError("rebuild fails")

        def close(self) -> None:
            closed.append(self)

    original = Service()
    with pytest.raises(RuntimeError):
        Service.reset_instance(fail=True)
    assert closed == [original]
    assert not Service.has_instance()
    assert Service() is not original


def test_async_init_failure_closes_partial_instance() -> None:
    """__ainit__ 失败时部分初始化的实例被关闭, 槽位可重试."""
    closed: list[object] = []

    class Service(metaclass=SingletonMeta):
        def __init__(self) -> None:
            pass

        async def __ainit__(self) -> None:
            raise RuntimeError("init fails")

        def close(self) -> None:
            closed.append(self)

    async def run() -> None:
        with pytest.raises(RuntimeError):
            await Service.aget()

    asyncio.run(run())
    assert len(closed) == 1
    assert not Service.has_instance()


def test_async_cancelled_init_closes_partial_instance() -> None:
    """__ainit__ 被取消时同样兜底关闭已构造的实例, 槽位可重试."""
    closed: list[object] = []
    entered = asyncio.Event()

    class Service(metaclass=SingletonMeta):
        def __init__(self) -> None:
            pass

        async def __ainit__(self) -> None:
            entered.set()
            await asyncio.Event().wait()

        def close(self) -> None:
            closed.append(self)

    async def run() -> None:
        task = asyncio.create_task(Service.aget())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert len(closed) == 1
    assert not Service.has_instance()


def test_shutdown_all_invalidates_in_flight_async_initialization() -> None:
    """shutdown_all 与在途 aget 并发：初始化被作废，实例不会在 shutdown 之后发布."""
    closed: list[object] = []
    entered = asyncio.Event()
    allow = asyncio.Event()

    class Service(metaclass=SingletonMeta):
        async def __ainit__(self) -> None:
            entered.set()
            await allow.wait()

        def close(self) -> None:
            closed.append(self)

    async def run() -> None:
        task = asyncio.create_task(Service.aget())
        await entered.wait()
        # 实例尚未发布，快照看不到它；初始化必须被作废.
        assert Service not in SingletonMeta.shutdown_all()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not Service.has_instance()
        assert len(closed) == 1
        # 槽位已恢复可创建：shutdown 之后再次 aget 应成功并发布新实例.
        allow.set()
        instance = await Service.aget()
        assert Service.get_instance() is instance
        Service.clear_all()

    asyncio.run(run())


def test_cancelling_one_aget_waiter_does_not_cancel_shared_init() -> None:
    """取消一个等待者不能连带取消共享初始化，其余调用者仍应拿到实例."""
    created: list[object] = []

    class Service(metaclass=SingletonMeta):
        inits = 0

        async def __ainit__(self) -> None:
            type(self).inits += 1
            created.append(self)
            await asyncio.sleep(0.05)

    async def run() -> None:
        first = asyncio.create_task(Service.aget())
        second = asyncio.create_task(Service.aget())
        await asyncio.sleep(0)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        instance = await second
        assert Service.get_instance() is instance
        assert Service.inits == 1
        assert created == [instance]

    asyncio.run(run())
