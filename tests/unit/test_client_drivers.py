"""驱动异常分类与 RMQ URL 构造（不连接外部服务）."""

from __future__ import annotations

import asyncio
import threading
from typing import Any, cast

import pytest

from omniutils.client.errors import ClientConfigError, ClientConnectionError, ClientPoolExhaustedError, ClientStateError
from omniutils.client.rds import RdsAsyncClient, RdsClient, RdsMeta
from omniutils.client.resilience import CircuitConfig, RetryPolicy
from omniutils.client.rmq import RmqAsyncClient, RmqClient, RmqMeta
from omniutils.client.rmq.helpers import _amqp_url
from omniutils.client.sql.helpers import _is_connection_error


def test_amqp_url_wraps_ipv6_host_in_brackets() -> None:
    """IPv6 字面量必须加方括号, 否则 yarl 会把末段当端口."""
    meta = RmqMeta(host="::1", user="u", password="p")
    assert _amqp_url(meta) == "amqp://u:p@[::1]:5672/%2F"


def test_amqp_url_keeps_hostname_plain() -> None:
    """普通主机名不额外加括号."""
    meta = RmqMeta(host="rabbit.internal", user="u", password="p")
    assert _amqp_url(meta) == "amqp://u:p@rabbit.internal:5672/%2F"


def test_psycopg_error_classification() -> None:
    """psycopg 的连接类异常按类名识别, 非连接错误不重试."""
    psycopg = pytest.importorskip("psycopg")
    errors = pytest.importorskip("psycopg.errors")
    assert _is_connection_error(errors.TooManyConnections("too many clients"))
    assert _is_connection_error(errors.AdminShutdown("shutting down"))
    assert _is_connection_error(errors.ConnectionFailure("boom"))
    assert _is_connection_error(errors.ConnectionTimeout("timeout"))
    assert _is_connection_error(psycopg.OperationalError("connection refused"))
    assert not _is_connection_error(psycopg.OperationalError("syntax error"))
    assert not _is_connection_error(errors.UniqueViolation("duplicate"))


def test_redis_rejects_bool_values_and_invalid_keys() -> None:
    """bool 值与非法键在本地拒绝：不能等驱动抛 DataError，也不能经前缀静默改名."""

    class FakeRedis:
        def __init__(self) -> None:
            self.calls = 0

        def get(self, key: Any) -> Any:
            self.calls += 1
            return None

        def set(self, key: Any, value: Any, **kwargs: Any) -> bool:
            self.calls += 1
            return True

        def exists(self, key: Any) -> int:
            self.calls += 1
            return 0

        def close(self) -> None:
            pass

    fake = FakeRedis()
    client = RdsClient(RdsMeta(host="h", port=6379, db=0, password=""), client=fake)
    try:
        with pytest.raises(ClientConfigError, match="bool"):
            client.set("k", True)
        with pytest.raises(ClientConfigError, match="Redis key"):
            client.get(None)
        with pytest.raises(ClientConfigError, match="Redis key"):
            client.exists({"a": 1})
    finally:
        client.close()
    assert fake.calls == 0

    prefixed = RdsClient(RdsMeta(host="h", port=6379, db=0, password="", key_prefix="app:"), client=fake)
    try:
        with pytest.raises(ClientConfigError, match="Redis key"):
            prefixed.get(None)
        with pytest.raises(ClientConfigError, match="Redis key"):
            prefixed.get(True)
    finally:
        prefixed.close()


def test_redis_pool_exhaustion_is_not_retried_nor_counted_by_circuit() -> None:
    """Redis 本地连接池满映射为池耗尽, 不重试、不计熔断失败."""
    redis = pytest.importorskip("redis")
    raw_error = getattr(redis, "MaxConnectionsError", None)
    if raw_error is None:
        pytest.skip("redis-py lacks MaxConnectionsError")
    max_connections = cast("type[Exception]", raw_error)

    class FakeRedis:
        def __init__(self) -> None:
            self.calls = 0

        def get(self, key: Any) -> Any:
            self.calls += 1
            raise max_connections("Too many connections")

        def close(self) -> None:
            pass

    fake = FakeRedis()
    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="p",
        retry=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0),
    )
    client = RdsClient(meta, client=fake)
    try:
        with pytest.raises(ClientPoolExhaustedError):
            client.get("k")
        assert fake.calls == 1
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        client.close()


def test_redis_pool_exhaustion_detected_by_exception_type() -> None:
    """池耗尽按 MaxConnectionsError 类型识别，不依赖驱动错误文案."""
    redis = pytest.importorskip("redis")
    raw_error = getattr(redis, "MaxConnectionsError", None)
    if raw_error is None:
        pytest.skip("redis-py lacks MaxConnectionsError")
    max_connections = cast("type[Exception]", raw_error)

    class FakeRedis:
        def __init__(self) -> None:
            self.calls = 0

        def get(self, key: Any) -> Any:
            self.calls += 1
            raise max_connections("pool limit reached")

        def close(self) -> None:
            pass

    fake = FakeRedis()
    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="p",
        retry=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0),
    )
    client = RdsClient(meta, client=fake)
    try:
        with pytest.raises(ClientPoolExhaustedError):
            client.get("k")
        assert fake.calls == 1
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        client.close()


def test_rmq_start_maps_driver_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """同步 start() 把驱动异常映射成客户端异常, 不把原始 pika 异常抛给业务."""
    pika = pytest.importorskip("pika")

    def boom(params: Any) -> Any:
        raise pika.exceptions.AMQPConnectionError("refused")

    monkeypatch.setattr(pika, "BlockingConnection", boom)
    client = RmqClient(RmqMeta(host="h", user="u", password="p"))
    try:
        with pytest.raises(ClientConnectionError):
            client.start()
    finally:
        client.close()


async def test_rmq_async_start_maps_driver_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """异步 start() 同样映射驱动异常."""
    aio_pika = pytest.importorskip("aio_pika")

    async def boom(url: str, **kwargs: Any) -> Any:
        raise aio_pika.exceptions.AMQPConnectionError("refused")

    monkeypatch.setattr(aio_pika, "connect_robust", boom)
    client = RmqAsyncClient(RmqMeta(host="h", user="u", password="p"))
    try:
        with pytest.raises(ClientConnectionError):
            await client.start()
    finally:
        await client.aclose()


async def test_async_redis_close_during_command_is_local_state_error_without_retry() -> None:
    """异步在途命令与关闭重叠时与同步语义一致：不重试、不计入熔断."""
    redis = pytest.importorskip("redis")

    class AsyncClosingRedis:
        def __init__(self) -> None:
            self.closed = False
            self.calls = 0
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def get(self, key: Any) -> Any:
            self.calls += 1
            self.entered.set()
            await self.release.wait()
            if self.closed:
                raise redis.ConnectionError("client closed")
            return b"ok"

        async def aclose(self) -> None:
            self.closed = True
            self.release.set()

    driver = AsyncClosingRedis()
    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="",
        retry=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = RdsAsyncClient(meta, client=driver)
    task = asyncio.create_task(client.get("k"))
    try:
        await asyncio.wait_for(driver.entered.wait(), timeout=2.0)
        await client.aclose()
        with pytest.raises(ClientStateError):
            await task
        assert driver.calls == 1
        assert client.breaker.snapshot()["failures"] == 0
        with pytest.raises(ClientStateError):
            await client.get("k")
        assert driver.calls == 1
    finally:
        await client.aclose()


def test_redis_close_during_command_is_local_state_error_without_retry() -> None:
    """在途命令与关闭重叠时不得重试，也不得打开熔断器."""
    redis = pytest.importorskip("redis")
    entered = threading.Event()
    release = threading.Event()

    class ClosingRedis:
        def __init__(self) -> None:
            self.closed = False
            self.calls = 0

        def get(self, key: Any) -> Any:
            self.calls += 1
            entered.set()
            release.wait(2)
            if self.closed:
                raise redis.ConnectionError("client closed")
            return b"ok"

        def close(self) -> None:
            self.closed = True
            release.set()

    driver = ClosingRedis()
    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="",
        retry=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = RdsClient(meta, client=driver)
    errors: list[Exception] = []

    def command() -> None:
        try:
            client.get("k")
        except ClientStateError as err:
            errors.append(err)

    thread = threading.Thread(target=command)
    thread.start()
    try:
        assert entered.wait(2)
        client.close()
        thread.join(2)
        assert not thread.is_alive()
        assert len(errors) == 1 and isinstance(errors[0], ClientStateError)
        assert driver.calls == 1
        assert client.breaker.snapshot()["failures"] == 0
        with pytest.raises(ClientStateError):
            client.get("k")
        assert driver.calls == 1
    finally:
        release.set()
        thread.join(2)
        client.close()


def test_redis_close_failure_keeps_client_reference() -> None:
    """同步关闭失败时保留客户端引用, 可修复后重试."""

    class FakeRedis:
        def __init__(self) -> None:
            self.fail = True

        def close(self) -> None:
            if self.fail:
                raise RuntimeError("close failed")

    fake = FakeRedis()
    client = RdsClient(RdsMeta(host="h", port=6379, db=0, password="p"), client=fake)
    with pytest.raises(RuntimeError):
        client.close()
    assert client.closed is False
    assert client._client is fake
    fake.fail = False
    client.close()
    assert client.closed is True
    assert client._client is None


async def test_async_redis_close_failure_keeps_client_reference() -> None:
    """异步关闭失败时同样保留客户端引用, 恢复可重试状态."""

    class FakeRedis:
        def __init__(self) -> None:
            self.fail = True

        async def aclose(self) -> None:
            if self.fail:
                raise RuntimeError("close failed")

    fake = FakeRedis()
    client = RdsAsyncClient(RdsMeta(host="h", port=6379, db=0, password="p"), client=fake)
    with pytest.raises(RuntimeError):
        await client.aclose()
    assert client.closed is False
    assert client._client is fake
    fake.fail = False
    await client.aclose()
    assert client.closed is True
    assert client._client is None


async def test_rmq_async_close_cancellation_keeps_references() -> None:
    """关闭被取消时保留 channel 引用, 之后可以重新关闭."""

    class FakeChannel:
        async def close(self) -> None:
            raise asyncio.CancelledError

    fake = FakeChannel()
    client = RmqAsyncClient(RmqMeta(host="h", user="u", password="p"))
    client._channel = cast("Any", fake)
    with pytest.raises(asyncio.CancelledError):
        await client.aclose()
    assert client.closed is False
    assert client._channel is fake


def test_redis_ping_returns_false_on_driver_failure() -> None:
    """同步探活失败按约定返回 False，不把驱动异常抛给健康检查调用方."""
    redis = pytest.importorskip("redis")

    class FakeRedis:
        def ping(self) -> bool:
            raise redis.ConnectionError("down")

        def close(self) -> None:
            pass

    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="p",
        retry=RetryPolicy(attempts=1),
    )
    client = RdsClient(meta, client=FakeRedis())
    try:
        assert client.ping() is False
    finally:
        client.close()


async def test_async_redis_ping_returns_false_on_driver_failure() -> None:
    """异步探活失败同样返回 False."""
    redis = pytest.importorskip("redis")

    class FakeRedis:
        async def ping(self) -> bool:
            raise redis.ConnectionError("down")

        async def aclose(self) -> None:
            pass

    meta = RdsMeta(
        host="h",
        port=6379,
        db=0,
        password="p",
        retry=RetryPolicy(attempts=1),
    )
    client = RdsAsyncClient(meta, client=FakeRedis())
    try:
        assert await client.ping() is False
    finally:
        await client.aclose()


def test_rmq_sync_consume_rejects_async_callable_handler() -> None:
    """可调用对象的 __call__ 是协程时同样拒绝，不能只看 iscoroutinefunction(handler)."""

    class AsyncHandler:
        async def __call__(self, message: Any) -> None: ...

    client = RmqClient(RmqMeta(host="h", user="u", password="p", queue="q"))
    try:
        with pytest.raises(ClientConfigError, match="sync function"):
            client.consume(handler=AsyncHandler())
    finally:
        client.close()


async def test_rmq_async_consume_registration_retries_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    """channel 持续被替换时，注册重试必须有上限，不能无限占用协程."""
    client = RmqAsyncClient(RmqMeta(host="h", user="u", password="p", queue="q"))
    attempts = 0
    cancelled = 0

    class FakeQueue:
        async def cancel(self, tag: str) -> None:
            nonlocal cancelled
            cancelled += 1

    async def fake_channel() -> Any:
        return object()

    async def fake_start(channel: Any, registration: Any) -> str:
        nonlocal attempts
        attempts += 1
        registration.tag = f"tag-{attempts}"
        registration.queue = FakeQueue()
        return str(registration.tag)

    monkeypatch.setattr(client, "_ensure_channel", fake_channel)
    monkeypatch.setattr(client, "_start_consumer", fake_start)
    try:
        with pytest.raises(ClientStateError, match="rebuilt"):
            await client.consume(handler=lambda message: None)
    finally:
        await client.aclose()
    assert attempts == 5
    assert cancelled == 5


def test_rmq_close_closes_connection_owned_by_dead_thread() -> None:
    """拥有者线程已退出时直接关闭连接，不能只投递永远不会处理的回调."""

    class FakeConn:
        def __init__(self) -> None:
            self.is_open = True
            self.closed = False
            self.callbacks = 0

        def close(self) -> None:
            self.closed = True

        def add_callback_threadsafe(self, callback: Any) -> None:
            self.callbacks += 1

    finished = threading.Thread(target=lambda: None)
    finished.start()
    finished.join()
    conn = FakeConn()
    client = RmqClient(RmqMeta(host="h", user="u", password="p"))
    client._connections[conn] = finished
    client.close()
    assert conn.closed is True
    assert conn.callbacks == 0


def test_rmq_close_dispatches_to_live_owner_thread() -> None:
    """拥有者线程仍存活时优先投递，不在其它线程直接操作连接."""

    class FakeConn:
        def __init__(self) -> None:
            self.is_open = True
            self.closed = False
            self.callbacks = 0

        def close(self) -> None:
            self.closed = True

        def add_callback_threadsafe(self, callback: Any) -> None:
            self.callbacks += 1

    conn = FakeConn()
    client = RmqClient(RmqMeta(host="h", user="u", password="p"))
    client._connections[conn] = threading.current_thread()
    client.close()
    assert conn.callbacks == 1
    assert conn.closed is False
