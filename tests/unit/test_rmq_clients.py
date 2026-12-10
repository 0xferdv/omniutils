"""RMQ 同步 / 异步客户端在假驱动下的完整接口路径.

不连接真实 broker：用最小假模块替换 `_load_pika` / `_load_aio_pika`，
覆盖声明、发布、消费确认、连接重建、重试与关闭等分支.
"""

from __future__ import annotations

import asyncio
import itertools
import threading
import time
from typing import Any

import pytest

from omniutils.client.errors import (
    ClientConfigError,
    ClientOperationError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.resilience import RetryPolicy
from omniutils.client.rmq import RmqAsyncClient, RmqClient, RmqMeta


def _meta(**overrides: Any) -> RmqMeta:
    """构造最小可用的 RMQ 配置，按用例覆盖字段."""
    values: dict[str, Any] = {"host": "h", "user": "u", "password": "p"}
    values.update(overrides)
    return RmqMeta(**values)


# ---------------------------------------------------------------- 同步假驱动


class _FakeMethod:
    """pika 的 method 帧：声明结果与投递属性共用."""

    def __init__(
        self,
        queue: str = "q.generated",
        routing_key: str = "rk",
        redelivered: bool = False,
        delivery_tag: int = 7,
    ) -> None:
        self.queue = queue
        self.routing_key = routing_key
        self.redelivered = redelivered
        self.delivery_tag = delivery_tag


class _FakeProperties:
    """pika 的 properties 帧."""

    def __init__(self, headers: dict[str, Any] | None = None) -> None:
        self.headers = headers or {}


class _FakeDeclareResult:
    """`queue_declare` 的返回值."""

    method = _FakeMethod()


class FakeChannel:
    """足够覆盖 `RmqClient` 调用的同步 channel."""

    def __init__(self, behavior: dict[str, Any]) -> None:
        self.behavior = behavior
        self.is_open = True
        self.closed = False
        self.published: list[dict[str, Any]] = []
        self.acked: list[int] = []
        self.nacked: list[tuple[int, bool]] = []
        self.prefetch: int | None = None
        self.queued: str | None = None
        self.on_message_callback: Any = None
        self.stopped = False

    def confirm_delivery(self) -> None:
        """发布确认模式；假实现无需额外动作."""

    def queue_declare(self, **kwargs: Any) -> _FakeDeclareResult:
        self.behavior["queue_declare"].append(kwargs)
        return _FakeDeclareResult()

    def exchange_declare(self, **kwargs: Any) -> None:
        self.behavior["exchange_declare"].append(kwargs)

    def basic_publish(self, **kwargs: Any) -> bool:
        errors = self.behavior["publish_errors"]
        if errors:
            raise errors.pop(0)
        self.published.append(kwargs)
        return True

    def basic_qos(self, prefetch_count: int) -> None:
        self.prefetch = prefetch_count

    def basic_consume(self, *, queue: str, on_message_callback: Any, auto_ack: bool) -> None:
        self.queued = queue
        self.on_message_callback = on_message_callback

    def start_consuming(self) -> None:
        """立即投递一条消息，模拟 broker 推送."""
        callback = self.on_message_callback
        callback(self, _FakeMethod(delivery_tag=3), _FakeProperties({"h": "v"}), b"payload")

    def basic_get(self, *, queue: str, auto_ack: bool) -> tuple[_FakeMethod, _FakeProperties, bytes]:
        return _FakeMethod(delivery_tag=9), _FakeProperties({"h": 1}), b"body"

    def basic_ack(self, delivery_tag: int) -> None:
        self.acked.append(delivery_tag)

    def basic_nack(self, delivery_tag: int, requeue: bool) -> None:
        self.nacked.append((delivery_tag, requeue))

    def stop_consuming(self) -> None:
        self.stopped = True

    def close(self) -> None:
        self.closed = True
        self.is_open = False


class FakeConnection:
    """pika `BlockingConnection` 的假实现."""

    def __init__(self, behavior: dict[str, Any]) -> None:
        self.behavior = behavior
        self.is_open = True
        self.closed = False
        self.events = 0
        self.channels: list[FakeChannel] = []

    def channel(self) -> FakeChannel:
        channel = FakeChannel(self.behavior)
        self.channels.append(channel)
        return channel

    def process_data_events(self, time_limit: float = 0) -> None:
        error = self.behavior["ping_error"]
        if error is not None:
            raise error
        self.events += 1

    def close(self) -> None:
        self.closed = True
        self.is_open = False


def _new_behavior() -> dict[str, Any]:
    return {
        "connections": [],
        "params": [],
        "queue_declare": [],
        "exchange_declare": [],
        "publish_errors": [],
        "ping_error": None,
    }


def _install_fake_pika(monkeypatch: pytest.MonkeyPatch, behavior: dict[str, Any]) -> None:
    """把同步客户端模块里的 `_load_pika` 换成假模块."""

    def make_connection(params: Any) -> FakeConnection:
        behavior["params"].append(params)
        connection = FakeConnection(behavior)
        behavior["connections"].append(connection)
        return connection

    module = type(
        "FakePika",
        (),
        {
            "PlainCredentials": staticmethod(lambda user, password: (user, password)),
            "ConnectionParameters": staticmethod(lambda **kwargs: kwargs),
            "BasicProperties": staticmethod(lambda **kwargs: kwargs),
            "SSLOptions": staticmethod(lambda context, server_hostname=None: (context, server_hostname)),
            "BlockingConnection": staticmethod(make_connection),
        },
    )
    monkeypatch.setattr("omniutils.client.rmq.client._load_pika", lambda: module)


def _boom_handler(message: Any) -> None:
    raise RuntimeError(f"handler failed: {message.delivery_tag}")


async def _awaitable_handler(message: Any) -> None:
    """用于验证同步客户端拒绝返回协程的 handler."""


def _returns_awaitable(message: Any) -> Any:
    """同步可调用对象，但调用后返回协程."""
    return _awaitable_handler(message)


# ---------------------------------------------------------------- 同步用例


def test_rmq_sync_lifecycle_with_fake_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """同步客户端在假驱动上完成声明、发布、读取、确认与关闭."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta(queue="q", prefetch=5))
    try:
        client.start()
        assert client.started
        connection = behavior["connections"][0]

        assert client.declare_queue() == "q.generated"
        channel = connection.channels[0]
        assert behavior["queue_declare"][0]["queue"] == "q"
        assert client.declare_exchange("events", kind="topic") == "events"
        assert behavior["exchange_declare"][0]["exchange_type"] == "topic"

        client.publish(b"payload", exchange="", routing_key="rk")
        assert channel.published[0]["body"] == b"payload"
        assert channel.published[0]["mandatory"] is True

        message = client.get()
        assert message is not None
        assert (message.body, message.delivery_tag) == (b"body", 9)
        client.ack(message)
        client.nack(message, requeue=True)
        assert channel.acked == [9]
        assert channel.nacked == [(9, True)]

        assert client.ping() is True
        client.stop_consuming()
        assert channel.stopped is True
    finally:
        client.close()
    assert client.closed is True
    assert connection.closed is True


def test_rmq_sync_context_manager_opens_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    """上下文管理器先建连，退出时关闭本线程连接."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    with client as entered:
        assert entered is client
        assert client.started
    assert client.closed is True
    assert behavior["connections"][0].closed is True
    with pytest.raises(ClientStateError):
        client.start()
    assert client.ping() is False


def test_rmq_sync_consume_ack_nack_and_awaitable_rejection(monkeypatch: pytest.MonkeyPatch) -> None:
    """消费成功 ack；handler 抛错或返回协程时 nack."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta(queue="q", prefetch=3))
    try:
        client.consume("q", handler=lambda message: None)
        channel = behavior["connections"][0].channels[0]
        assert channel.prefetch == 3
        assert channel.queued == "q"
        assert channel.acked == [3]

        client.consume("q", handler=_boom_handler)
        assert channel.nacked[-1] == (3, True)

        client.consume("q", handler=_returns_awaitable)
        assert channel.nacked[-1] == (3, True)
    finally:
        client.close()


def test_rmq_sync_consume_validates_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    """缺少队列或 handler 时在调用期报错."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    try:
        with pytest.raises(ClientConfigError, match="queue"):
            client.consume(handler=lambda message: None)
        with pytest.raises(ClientConfigError, match="callable handler"):
            client.consume("q")
    finally:
        client.close()


def test_rmq_sync_publish_retries_connection_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """连接类错误按策略重试，并在重试前丢弃坏连接."""
    pika = pytest.importorskip("pika")
    behavior = _new_behavior()
    behavior["publish_errors"].append(pika.exceptions.AMQPConnectionError("reset"))
    _install_fake_pika(monkeypatch, behavior)
    meta = _meta(retry=RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0))
    client = RmqClient(meta)
    try:
        client.publish(b"payload", exchange="", retry=True)
    finally:
        client.close()
    assert len(behavior["connections"]) == 2
    assert behavior["connections"][0].closed is True
    assert behavior["connections"][1].channels[0].published


def test_rmq_sync_publish_maps_non_connection_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """非连接类驱动错误映射为操作错误，且不重建连接."""
    behavior = _new_behavior()
    behavior["publish_errors"].append(RuntimeError("nack"))
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    try:
        with pytest.raises(ClientOperationError, match="nack"):
            client.publish(b"payload", exchange="", retry=False)
        assert len(behavior["connections"]) == 1
        assert behavior["connections"][0].closed is False
    finally:
        client.close()


def test_rmq_sync_ssl_parameters(monkeypatch: pytest.MonkeyPatch) -> None:
    """启用 TLS 时把 SSL 选项传给驱动."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta(ssl=True))
    try:
        client.start()
    finally:
        client.close()
    assert "ssl_options" in behavior["params"][0]


def test_rmq_sync_ping_reports_closed_channel_as_unhealthy(monkeypatch: pytest.MonkeyPatch) -> None:
    """连接还能收事件但 channel 已关闭时, ping 必须返回 False 并重置当前连接."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta(queue="q"))
    try:
        client.start()
        client.declare_queue()
        connection = behavior["connections"][0]
        connection.channels[0].is_open = False

        assert client.ping() is False
        assert connection.closed

        # 下一次操作重新建连，拿到新的可用 channel.
        assert client.declare_queue() == "q.generated"
        assert not behavior["connections"][1].channels[0].closed
    finally:
        client.close()


def test_rmq_sync_ping_failure_resets_current_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """驱动探活异常时丢弃当前线程连接并返回 False."""
    behavior = _new_behavior()
    behavior["ping_error"] = RuntimeError("io loop stopped")
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    try:
        assert client.ping() is False
        assert client.started is False
    finally:
        client.close()


def test_rmq_sync_new_connection_sweeps_dead_owner(monkeypatch: pytest.MonkeyPatch) -> None:
    """线程退出而未关闭的连接，在下一次新连接登记时被清扫关闭."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    try:
        client.start()
        own_conn = behavior["connections"][0]

        def first_worker() -> None:
            client.start()

        first = threading.Thread(target=first_worker)
        first.start()
        first.join(timeout=2.0)
        assert not first.is_alive()
        dead_conn = behavior["connections"][1]
        # 没有后台回收线程：在下一次登记之前，连接保持打开（契约窗口）.
        assert dead_conn.closed is False

        def second_worker() -> None:
            client.start()

        second = threading.Thread(target=second_worker)
        second.start()
        second.join(timeout=2.0)
        assert not second.is_alive()
        # 第二个线程登记新连接时清扫第一个线程的遗留连接.
        assert dead_conn.closed is True
        assert own_conn.closed is False
        assert client.started is True
    finally:
        client.close()


def test_rmq_sync_connection_context_closes_only_current_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """connection() 退出时只关闭当前线程连接，不影响其它线程."""
    behavior = _new_behavior()
    _install_fake_pika(monkeypatch, behavior)
    client = RmqClient(_meta())
    try:
        client.start()
        own_conn = behavior["connections"][0]
        worker_conns: list[FakeConnection] = []

        def worker() -> None:
            with client.connection():
                worker_conns.append(behavior["connections"][-1])
                assert worker_conns[-1].closed is False

        thread = threading.Thread(target=worker)
        thread.start()
        thread.join(timeout=2.0)
        assert not thread.is_alive()
        assert worker_conns
        assert worker_conns[0].closed is True
        assert own_conn.closed is False
        assert client.started is True
    finally:
        client.close()


# ---------------------------------------------------------------- 异步假驱动


class FakeAioMessage:
    """aio-pika 投递消息的假实现."""

    def __init__(
        self,
        body: bytes = b"payload",
        headers: dict[str, Any] | None = None,
        routing_key: str = "rk",
        redelivered: bool = False,
        delivery_tag: int = 11,
    ) -> None:
        self.body = body
        self.headers = headers or {"h": "v"}
        self.routing_key = routing_key
        self.redelivered = redelivered
        self.delivery_tag = delivery_tag
        self.acked = False
        self.nacked: bool | None = None

    async def ack(self) -> None:
        self.acked = True

    async def nack(self, *, requeue: bool = False) -> None:
        self.nacked = requeue


class FakeAioQueue:
    """aio-pika 队列对象的假实现."""

    def __init__(self, name: str, behavior: dict[str, Any]) -> None:
        self.name = name
        self.behavior = behavior
        self.callbacks: list[Any] = []
        self.cancelled: list[str] = []
        self.consumer_tags: list[str | None] = []
        self.active = False
        self.consume_started = asyncio.Event()

    async def consume(
        self,
        callback: Any,
        no_ack: bool = False,
        consumer_tag: str | None = None,
    ) -> str:
        self.callbacks.append(callback)
        self.consumer_tags.append(consumer_tag)
        self.active = True
        self.consume_started.set()
        if self.behavior.get("consume_hang"):
            await asyncio.Event().wait()
        return consumer_tag or f"{self.name}.tag{len(self.callbacks)}"

    async def cancel(self, tag: str) -> None:
        self.cancelled.append(tag)
        self.active = False


class FakeAioExchange:
    """aio-pika 交换机的假实现."""

    def __init__(self, name: str, behavior: dict[str, Any]) -> None:
        self.name = name
        self.behavior = behavior
        self.published: list[tuple[Any, str, bool]] = []

    async def publish(self, message: Any, routing_key: str, mandatory: bool) -> Any:
        errors = self.behavior["publish_errors"]
        if errors:
            raise errors.pop(0)
        self.published.append((message, routing_key, mandatory))
        if self.behavior.get("publish_hang"):
            await asyncio.Event().wait()
        return self.behavior["publish_result"]


class FakeAioChannel:
    """足够覆盖 `RmqAsyncClient` 调用的异步 channel."""

    def __init__(self, behavior: dict[str, Any]) -> None:
        self.behavior = behavior
        self.is_closed = False
        self.qos: list[int] = []
        self.declared_queues: list[str] = []
        self.declare_calls: list[dict[str, Any]] = []
        self.declared_exchanges: list[tuple[str, Any]] = []
        self.queues: dict[str, FakeAioQueue] = {}
        self.queue_declared = asyncio.Event()
        self.default_exchange = FakeAioExchange("", behavior)

    async def set_qos(self, prefetch_count: int) -> None:
        self.qos.append(prefetch_count)

    async def declare_queue(
        self,
        name: str,
        *,
        durable: bool = True,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: dict[str, Any] | None = None,
    ) -> FakeAioQueue:
        errors = self.behavior["declare_queue_errors"]
        if errors:
            # 真实驱动在连接错误后会关闭 channel；标记关闭以触发客户端的重建分支.
            self.is_closed = True
            raise errors.pop(0)
        self.declared_queues.append(name)
        self.declare_calls.append(
            {
                "name": name,
                "durable": durable,
                "exclusive": exclusive,
                "auto_delete": auto_delete,
                "arguments": arguments,
            }
        )
        # 服务端队列声明是幂等的，重复声明返回同一个队列对象.
        queue = self.queues.get(name) or FakeAioQueue(name, self.behavior)
        self.queues[name] = queue
        self.queue_declared.set()
        return queue

    async def get_queue(self, name: str) -> FakeAioQueue:
        return self.queues.get(name) or FakeAioQueue(name, self.behavior)

    async def declare_exchange(
        self,
        name: str,
        exchange_type: Any,
        *,
        durable: bool = True,
        auto_delete: bool = False,
    ) -> None:
        self.declared_exchanges.append((name, exchange_type))

    async def get_exchange(self, name: str, ensure: bool = False) -> FakeAioExchange:
        return FakeAioExchange(name, self.behavior)

    async def close(self) -> None:
        self.is_closed = True


class FakeAioConnection:
    """aio-pika robust 连接的假实现."""

    def __init__(self, behavior: dict[str, Any]) -> None:
        self.behavior = behavior
        self.is_closed = False
        self.channels: list[FakeAioChannel] = []

    async def channel(self, on_return_raises: bool = False) -> FakeAioChannel:
        self.on_return_raises = on_return_raises
        channel = FakeAioChannel(self.behavior)
        self.channels.append(channel)
        return channel

    async def ready(self) -> bool:
        error = self.behavior["ready_error"]
        if error is not None:
            raise error
        return True

    async def close(self) -> None:
        self.is_closed = True


def _new_aio_behavior() -> dict[str, Any]:
    return {
        "connections": [],
        "declare_queue_errors": [],
        "publish_errors": [],
        "publish_result": True,
        "publish_hang": False,
        "consume_hang": False,
        "ready_error": None,
    }


def _install_fake_aio_pika(monkeypatch: pytest.MonkeyPatch, behavior: dict[str, Any]) -> None:
    """把异步客户端模块里的 `_load_aio_pika` 换成假模块."""

    class ExchangeType:
        DIRECT = "direct"
        FANOUT = "fanout"
        TOPIC = "topic"
        HEADERS = "headers"

    class DeliveryMode:
        PERSISTENT = 2
        NOT_PERSISTENT = 1

    class Message:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    async def connect_robust(url: str, **kwargs: Any) -> FakeAioConnection:
        connection = FakeAioConnection(behavior)
        behavior["connections"].append(connection)
        return connection

    module = type(
        "FakeAioPika",
        (),
        {
            "ExchangeType": ExchangeType,
            "DeliveryMode": DeliveryMode,
            "Message": Message,
            "connect_robust": staticmethod(connect_robust),
        },
    )
    monkeypatch.setattr("omniutils.client.rmq.aio._load_aio_pika", lambda: module)


# ---------------------------------------------------------------- 异步用例


async def test_rmq_async_lifecycle_with_fake_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """异步客户端在假驱动上完成声明、发布、消费与关闭."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q", prefetch=4))
    try:
        async with client:
            assert client.started
            connection = behavior["connections"][0]
            channel = connection.channels[0]

            assert await client.declare_queue() == "q"
            assert channel.declared_queues == ["q"]
            assert await client.declare_exchange("events", kind="direct") == "events"
            assert channel.declared_exchanges[0][1] == "direct"

            await client.publish(b"payload", exchange="", routing_key="rk")
            assert channel.default_exchange.published[0][1:] == ("rk", True)

            tag = await client.consume(handler=lambda message: None)
            queue = channel.queues["q"]
            assert tag.startswith("omniutils-")
            assert tag == queue.consumer_tags[0]
            assert channel.qos[-1] == 4
            message = FakeAioMessage(delivery_tag=5)
            await queue.callbacks[0](message)
            assert message.acked is True

            await client.consume(handler=_boom_handler)
            failed = FakeAioMessage(delivery_tag=6)
            await channel.queues["q"].callbacks[-1](failed)
            assert failed.nacked is True

            assert await client.ping() is True
    finally:
        await client.aclose()
    assert client.closed is True
    assert queue.cancelled


async def test_rmq_async_consume_cancel_while_registering_rolls_back_broker_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """等待注册锁时被取消：broker 侧消费者必须撤销，不能变成 aclose 管不到的孤儿."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    connection = behavior["connections"][0]
    channel = connection.channels[0]
    await client._lock.acquire()
    try:
        task = asyncio.create_task(client.consume(handler=lambda message: None))
        await asyncio.wait_for(channel.queue_declared.wait(), timeout=2.0)
        queue = channel.queues["q"]
        await asyncio.wait_for(queue.consume_started.wait(), timeout=2.0)
        assert queue.active is True
        # 让 consume() 走到“broker 已注册、本地等锁”的窗口，再取消.
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert queue.active is False
        assert queue.cancelled == [queue.consumer_tags[0]]
    finally:
        client._lock.release()
        await client.aclose()


async def test_rmq_async_consume_rpc_is_bounded_by_connection_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """broker 吞掉消费者注册 RPC 时，consume() 必须按 connection_timeout 超时返回."""
    behavior = _new_aio_behavior()
    behavior["consume_hang"] = True
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q", connection_timeout=0.05))
    try:
        await client.start()
        loop = asyncio.get_running_loop()
        started = loop.time()
        with pytest.raises(ClientTimeoutError):
            await asyncio.wait_for(client.consume(handler=lambda message: None), timeout=2.0)
        assert loop.time() - started < 2.0
    finally:
        await client.aclose()


async def test_rmq_async_aclose_is_bounded_when_driver_close_hangs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """驱动关闭卡死时 aclose() 不得无限等待."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    monkeypatch.setattr("omniutils.client.rmq.aio._CLOSE_TIMEOUT", 0.05)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    connection = behavior["connections"][0]
    channel = connection.channels[0]

    async def hanging_close() -> None:
        await asyncio.Event().wait()

    channel.close = hanging_close
    loop = asyncio.get_running_loop()
    started = loop.time()
    await asyncio.wait_for(client.aclose(), timeout=2.0)
    assert loop.time() - started < 2.0
    assert client.closed is True


async def test_rmq_async_restores_consumers_after_channel_rebuild(monkeypatch: pytest.MonkeyPatch) -> None:
    """channel 失效后重建，并在新 channel 上恢复已注册消费者."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    try:
        await client.start()
        connection = behavior["connections"][0]
        channel = connection.channels[0]
        await client.consume(handler=lambda message: None)
        channel.is_closed = True

        assert await client.declare_queue() == "q"
        assert len(connection.channels) == 2
        rebuilt = connection.channels[1]
        assert rebuilt.qos
        assert rebuilt.queues["q"].callbacks
    finally:
        await client.aclose()


async def test_rmq_async_retries_after_connection_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """连接类错误按策略重试，并丢弃失败的 channel 后新建."""
    aio_pika = pytest.importorskip("aio_pika")
    behavior = _new_aio_behavior()
    behavior["declare_queue_errors"].append(aio_pika.exceptions.AMQPConnectionError("reset"))
    _install_fake_aio_pika(monkeypatch, behavior)
    meta = _meta(retry=RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0))
    client = RmqAsyncClient(meta)
    try:
        assert await client.declare_queue("q", retry=True) == "q"
    finally:
        await client.aclose()
    connection = behavior["connections"][0]
    assert len(connection.channels) == 2
    assert connection.channels[0].is_closed is True


async def test_rmq_async_publish_nack_raises_operation_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """驱动只返回 False 时也要把未确认发布当作失败."""
    behavior = _new_aio_behavior()
    behavior["publish_result"] = False
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta())
    try:
        with pytest.raises(ClientOperationError, match="not confirmed"):
            await client.publish(b"payload", exchange="", retry=False)
    finally:
        await client.aclose()


async def test_rmq_async_validates_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    """缺少队列、handler 或交换机类型非法时报配置错误."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta())
    try:
        with pytest.raises(ClientConfigError, match="queue"):
            await client.consume(handler=lambda message: None)
        with pytest.raises(ClientConfigError, match="callable handler"):
            await client.consume("q")
        with pytest.raises(ClientConfigError, match="exchange"):
            await client.declare_exchange()
        with pytest.raises(ClientConfigError, match="exchange type"):
            await client.declare_exchange("ex", kind="bogus")
    finally:
        await client.aclose()


async def test_rmq_async_ping_failure_and_closed_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """ready 探活失败返回 False；关闭后不能再次启动."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta())
    await client.start()
    behavior["ready_error"] = RuntimeError("heartbeat stopped")
    assert await client.ping() is False
    await client.aclose()
    with pytest.raises(ClientStateError):
        await client.start()


async def test_rmq_async_ping_reports_closed_channel_as_unhealthy(monkeypatch: pytest.MonkeyPatch) -> None:
    """连接 ready 但 channel 已关闭时, ping 必须返回 False 并在下次操作重建 channel."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    try:
        await client.start()
        await client.declare_queue()
        connection = behavior["connections"][0]
        channel = connection.channels[0]
        channel.is_closed = True

        assert await client.ping() is False
        assert client._channel is None

        await client.declare_queue()
        assert client._channel is not None
        assert client._channel is not channel
        assert not client._channel.is_closed
    finally:
        await client.aclose()


async def test_rmq_async_consume_redeclares_queue_with_registered_kwargs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """auto_declare 重建时必须复用注册时的队列参数, 退回默认值会 406 并中断消费."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q", durable=True))
    try:
        await client.consume(
            handler=lambda message: None,
            durable=False,
            exclusive=True,
            auto_delete=True,
            arguments={"x-message-ttl": 5000},
        )
        channel = behavior["connections"][0].channels[0]
        expected = {
            "name": "q",
            "durable": False,
            "exclusive": True,
            "auto_delete": True,
            "arguments": {"x-message-ttl": 5000},
        }
        assert channel.declare_calls[-1] == expected

        # channel 被 broker 关闭后重建：恢复消费者时的重声明必须使用同一组参数.
        channel.is_closed = True
        await client.declare_queue()
        rebuilt = behavior["connections"][0].channels[-1]
        assert rebuilt is not channel
        assert rebuilt.declare_calls[0] == expected
    finally:
        await client.aclose()


async def test_rmq_async_consumer_recovers_after_channel_closed_by_broker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """纯消费者在 channel 被 broker 关闭后由看护任务重建, 不能永久停摆."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    monkeypatch.setattr("omniutils.client.rmq.aio._WATCHDOG_INTERVAL", 0.01)
    client = RmqAsyncClient(_meta(queue="q"))
    try:
        await client.start()
        await client.consume(handler=lambda message: None)
        connection = behavior["connections"][0]
        channel = connection.channels[0]
        channel.is_closed = True

        async with asyncio.timeout(2.0):
            while True:
                channels = connection.channels
                queue = channels[1].queues.get("q") if len(channels) >= 2 else None
                if queue is not None and queue.consumer_tags:
                    break
                await asyncio.sleep(0.005)

        rebuilt = connection.channels[1]
        assert rebuilt.queues["q"].consumer_tags
        assert client._channel is rebuilt
    finally:
        await client.aclose()
    assert client._watchdog is None


async def test_rmq_async_consume_registration_on_closed_channel_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    """注册过程中 channel 被关闭时撤销本次注册并重试，最终成功."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    attempts = 0
    original_start = client._start_consumer

    async def flaky_start(channel: Any, registration: Any) -> str:
        nonlocal attempts
        attempts += 1
        tag = await original_start(channel, registration)
        if attempts == 1:
            channel.is_closed = True
        return tag

    monkeypatch.setattr(client, "_start_consumer", flaky_start)
    try:
        tag = await client.consume(handler=lambda message: None)
    finally:
        await client.aclose()
    assert attempts == 2
    assert tag.startswith("omniutils-")


async def test_rmq_async_close_cancellation_keeps_client_reusable(monkeypatch: pytest.MonkeyPatch) -> None:
    """关闭被取消时恢复 `closed` 状态，允许再次关闭."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta())
    await client.start()
    channel = behavior["connections"][0].channels[0]

    async def cancelled_close() -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(channel, "close", cancelled_close)
    with pytest.raises(asyncio.CancelledError):
        await client.aclose()
    assert client.closed is False
    monkeypatch.undo()
    await client.aclose()
    assert client.closed is True


async def test_rmq_async_mandatory_return_fails_without_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Basic.Return 形状的返回值必须失败，且不能重试造成重复发布."""
    behavior = _new_aio_behavior()

    class DeliveredMessage:
        """模拟 aio-pika 对 Basic.Return 的包装类型."""

    behavior["publish_result"] = DeliveredMessage()
    _install_fake_aio_pika(monkeypatch, behavior)
    meta = _meta(retry=RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0))
    client = RmqAsyncClient(meta)
    try:
        await client.start()
        with pytest.raises(ClientOperationError, match="not confirmed"):
            await client.publish(b"payload", exchange="", routing_key="missing", mandatory=True, retry=True)
        channel = behavior["connections"][0].channels[0]
        assert len(channel.default_exchange.published) == 1
        assert behavior["connections"][0].on_return_raises is True
    finally:
        await client.aclose()


async def test_rmq_async_operation_timeout_is_bounded_when_driver_swallows_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """驱动吞掉取消时，操作超时仍必须在取消宽限期后返回."""
    behavior = _new_aio_behavior()
    behavior["publish_hang"] = True
    _install_fake_aio_pika(monkeypatch, behavior)
    monkeypatch.setattr("omniutils.client.registry.helpers._CANCEL_GRACE", 0.01)
    client = RmqAsyncClient(_meta(connection_timeout=0.01))
    try:
        await client.start()
        with pytest.raises(ClientTimeoutError):
            await asyncio.wait_for(
                client.publish(b"payload", exchange="", routing_key="q", retry=False),
                timeout=0.5,
            )
        # 超时后驱动可能仍在后台执行：channel 状态不可信，必须丢弃并由下次操作重建.
        assert client._channel is None
    finally:
        await client.aclose()


async def test_rmq_async_consume_cancellation_uses_preassigned_tag(monkeypatch: pytest.MonkeyPatch) -> None:
    """注册响应前取消时，用预生成 consumer_tag 撤销 broker 侧消费者."""
    behavior = _new_aio_behavior()
    behavior["consume_hang"] = True
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    channel = behavior["connections"][0].channels[0]
    task = asyncio.create_task(client.consume(handler=lambda message: None))
    await asyncio.wait_for(channel.queue_declared.wait(), 1)
    queue = channel.queues["q"]
    await asyncio.wait_for(queue.consume_started.wait(), 1)
    tag = queue.consumer_tags[0]
    assert tag and tag.startswith("omniutils-")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert queue.cancelled == [tag]
    assert queue.active is False
    assert client._consumers == []
    await client.aclose()


async def test_rmq_async_cancelled_handler_nacks_and_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    """异步 handler 取消时必须重投消息并继续传播取消."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()

    async def cancelled(message: Any) -> None:
        raise asyncio.CancelledError

    await client.consume(handler=cancelled)
    channel = behavior["connections"][0].channels[0]
    message = FakeAioMessage(delivery_tag=7)
    with pytest.raises(asyncio.CancelledError):
        await channel.queues["q"].callbacks[0](message)
    assert message.acked is False
    assert message.nacked is True
    await client.aclose()


async def test_rmq_async_sync_handler_does_not_block_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """同步 handler 在线程中执行，不能阻塞事件循环."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()

    def handler(message: Any) -> None:
        time.sleep(0.1)

    await client.consume(handler=handler)
    channel = behavior["connections"][0].channels[0]
    ticks: list[float] = []

    async def ticker() -> None:
        for _ in range(3):
            ticks.append(time.perf_counter())
            await asyncio.sleep(0.01)

    ticker_task = asyncio.create_task(ticker())
    await asyncio.sleep(0.01)
    await channel.queues["q"].callbacks[0](FakeAioMessage())
    await ticker_task
    assert max(b - a for a, b in itertools.pairwise(ticks)) < 0.08
    await client.aclose()


async def test_rmq_async_cancelled_sync_handler_waits_for_thread_before_ack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """同步线程取消不可终止；取消调用后不能立即 nack，线程结束再 ack."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    started = threading.Event()
    release = threading.Event()

    def handler(message: Any) -> None:
        started.set()
        release.wait(2)

    await client.consume(handler=handler)
    channel = behavior["connections"][0].channels[0]
    message = FakeAioMessage(delivery_tag=8)
    task = asyncio.create_task(channel.queues["q"].callbacks[0](message))
    assert await asyncio.to_thread(started.wait, 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert message.nacked is None
    release.set()
    for _ in range(100):
        if message.acked:
            break
        await asyncio.sleep(0.01)
    assert message.acked is True
    assert message.nacked is None
    await client.aclose()


async def test_rmq_async_aclose_drains_deferred_settlement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """aclose() 在关闭 channel 前等待延迟结算，消息不会被搁置成未确认."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    started = threading.Event()
    release = threading.Event()

    def handler(message: Any) -> None:
        started.set()
        release.wait(2)

    await client.consume(handler=handler)
    channel = behavior["connections"][0].channels[0]
    message = FakeAioMessage(delivery_tag=9)
    task = asyncio.create_task(channel.queues["q"].callbacks[0](message))
    assert await asyncio.to_thread(started.wait, 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert client._background, "取消后必须登记延迟结算任务"

    close_task = asyncio.create_task(client.aclose())
    await asyncio.sleep(0.05)
    # 同步线程未结束时 aclose 必须继续等待，不能先关掉 channel 让结算失败.
    assert not close_task.done()
    release.set()
    await asyncio.wait_for(close_task, timeout=2.0)
    assert message.acked is True
    assert message.nacked is None
    assert not client._background


async def test_rmq_async_channel_rebuild_cancelled_mid_restore_discards_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """恢复消费者途中被取消：部分恢复的 channel 不能留在引用里，后续必须整体重建."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    client = RmqAsyncClient(_meta(queue="q"))
    try:
        await client.start()
        connection = behavior["connections"][0]
        old_channel = connection.channels[0]
        await client.consume(handler=lambda message: None)
        await client.consume(handler=lambda message: None)
        old_channel.is_closed = True

        # 让第二个消费者在新 channel 上的恢复挂起，再取消整个重建.
        second_restore_started = asyncio.Event()
        original_consume = FakeAioQueue.consume
        restore_calls = 0

        async def hanging_consume(
            self: FakeAioQueue,
            callback: Any,
            no_ack: bool = False,
            consumer_tag: str | None = None,
        ) -> str:
            nonlocal restore_calls
            restore_calls += 1
            if restore_calls == 2:
                second_restore_started.set()
                await asyncio.Event().wait()
            return await original_consume(self, callback, no_ack=no_ack, consumer_tag=consumer_tag)

        monkeypatch.setattr(FakeAioQueue, "consume", hanging_consume)
        rebuild = asyncio.create_task(client.declare_queue())
        await asyncio.wait_for(second_restore_started.wait(), timeout=2.0)
        rebuild.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rebuild

        rebuilt = connection.channels[1]
        # 部分恢复的 channel 必须被丢弃并关闭，而不是留下来冒充可用 channel.
        assert rebuilt.is_closed is True
        assert client._channel is None

        monkeypatch.setattr(FakeAioQueue, "consume", original_consume)
        assert await client.declare_queue() == "q"
        restored = connection.channels[2].queues["q"]
        assert restored.active is True
        assert len(restored.callbacks) == 2
    finally:
        await client.aclose()


async def test_rmq_async_close_timeout_keeps_running_sync_handler_unacked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """aclose 超时取消 to_thread 任务时线程仍在跑：消息保持未确认，不能立即重投."""
    behavior = _new_aio_behavior()
    _install_fake_aio_pika(monkeypatch, behavior)
    monkeypatch.setattr("omniutils.client.rmq.aio._CLOSE_TIMEOUT", 0.05)
    client = RmqAsyncClient(_meta(queue="q"))
    await client.start()
    started = threading.Event()
    release = threading.Event()

    def handler(message: Any) -> None:
        started.set()
        release.wait(5)

    try:
        await client.consume(handler=handler)
        channel = behavior["connections"][0].channels[0]
        message = FakeAioMessage(delivery_tag=10)
        task = asyncio.create_task(channel.queues["q"].callbacks[0](message))
        assert await asyncio.to_thread(started.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert message.nacked is None

        await asyncio.wait_for(client.aclose(), timeout=2.0)
        await asyncio.sleep(0.05)
        # 线程仍在执行、结果未知：既不能 nack(requeue=True)，也不能伪造 ack.
        assert message.nacked is None
        assert message.acked is False
    finally:
        release.set()
        await asyncio.wait_for(client.aclose(), timeout=2.0)
        await asyncio.sleep(0.05)
        assert message.nacked is None


async def test_rmq_async_rejects_control_characters_in_external_names() -> None:
    """显式队列名不能绕过配置校验向日志注入控制字符."""
    client = RmqAsyncClient(_meta())
    with pytest.raises(ClientConfigError, match="control characters"):
        await client.consume("q\nFORGED", handler=lambda message: None)
