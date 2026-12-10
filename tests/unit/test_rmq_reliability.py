"""RMQ 消息可靠性的确定性单测.

覆盖内存/Redis 去重存储、幂等包装器与重试拓扑；不连接真实 broker，
所有客户端均为记录调用的假实现.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

import pytest

from omniutils.client.errors import ClientConfigError, ClientOperationError
from omniutils.client.rds.reliability import _MAX_LOCAL_OWNERS, AsyncRedisSeenStore, RedisSeenStore
from omniutils.client.rmq.meta import RmqMessage
from omniutils.client.rmq.reliability import (
    _MAX_SEEN_OWNERS,
    AsyncIdempotentHandler,
    AsyncRetryTopology,
    DuplicateMessageError,
    IdempotentHandler,
    MemorySeenStore,
    RetryTopology,
)


def _msg(headers: dict[str, Any] | None = None, body: bytes = b"payload") -> RmqMessage:
    """构造测试消息."""
    return RmqMessage(body=body, headers=headers or {})


class _SeenSetStore:
    """基于集合的同步去重存储，记录调用参数."""

    def __init__(self) -> None:
        self.keys: set[str] = set()
        self.calls: list[tuple[str, float]] = []

    def add_once(self, key: str, ttl: float) -> bool:
        """首次出现返回 True，之后返回 False."""
        self.calls.append((key, ttl))
        if key in self.keys:
            return False
        self.keys.add(key)
        return True

    def discard(self, key: str) -> None:
        """撤销登记，便于失败重投."""
        self.keys.discard(key)


class _AsyncSeenSetStore:
    """基于集合的异步去重存储，记录调用参数."""

    def __init__(self) -> None:
        self.keys: set[str] = set()
        self.calls: list[tuple[str, float]] = []

    async def add_once(self, key: str, ttl: float) -> bool:
        """首次出现返回 True，之后返回 False."""
        self.calls.append((key, ttl))
        if key in self.keys:
            return False
        self.keys.add(key)
        return True

    async def discard(self, key: str) -> None:
        """异步撤销登记，便于失败重投."""
        self.keys.discard(key)


class _FakeSetClient:
    """记录 `set` 参数的同步 Redis 客户端替身."""

    def __init__(self, result: bool = True) -> None:
        self.result = result
        self.calls: list[dict[str, Any]] = []
        self.values: dict[str, str] = {}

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
        """记录参数并返回预设结果."""
        self.calls.append({"key": key, "value": value, "expire": expire, "nx": nx, "xx": xx, "retry": retry})
        if self.result:
            self.values[str(key)] = str(value)
        return self.result

    def delete(self, *keys: Any, retry: bool | None = None) -> int:
        """记录删除参数并返回删除数量."""
        self.calls.append({"delete": keys, "retry": retry})
        return len(keys)

    def eval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> int:
        """模拟仅删除值匹配标记的 Lua 脚本."""
        self.calls.append({"eval": args, "numkeys": numkeys, "retry": retry})
        key, token = str(args[0]), str(args[1])
        if self.values.get(key) != token:
            return 0
        self.values.pop(key, None)
        return 1


class _FakeAsyncSetClient:
    """记录 `set` 参数的异步 Redis 客户端替身."""

    def __init__(self, result: bool = True) -> None:
        self.result = result
        self.calls: list[dict[str, Any]] = []
        self.values: dict[str, str] = {}

    async def set(
        self,
        key: Any,
        value: Any,
        *,
        expire: int | None = None,
        nx: bool = False,
        xx: bool = False,
        retry: bool | None = None,
    ) -> bool:
        """记录参数并返回预设结果."""
        self.calls.append({"key": key, "value": value, "expire": expire, "nx": nx, "xx": xx, "retry": retry})
        if self.result:
            self.values[str(key)] = str(value)
        return self.result

    async def delete(self, *keys: Any, retry: bool | None = None) -> int:
        """记录异步删除参数并返回删除数量."""
        self.calls.append({"delete": keys, "retry": retry})
        return len(keys)

    async def aeval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> int:
        """模拟异步仅删除值匹配标记的 Lua 脚本."""
        self.calls.append({"aeval": args, "numkeys": numkeys, "retry": retry})
        key, token = str(args[0]), str(args[1])
        if self.values.get(key) != token:
            return 0
        self.values.pop(key, None)
        return 1


class _FakeRmqClient:
    """记录声明与发布的同步 RMQ 客户端替身."""

    def __init__(self) -> None:
        self.declares: list[dict[str, Any]] = []
        self.publishes: list[dict[str, Any]] = []

    def declare_queue(
        self,
        name: str = "",
        *,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Any = None,
        retry: bool | None = True,
    ) -> str:
        """记录队列声明参数."""
        self.declares.append(
            {
                "name": name,
                "durable": durable,
                "exclusive": exclusive,
                "auto_delete": auto_delete,
                "arguments": dict(arguments) if arguments else None,
            }
        )
        return name

    def publish(  # noqa: PLR0913 - 假实现需要与协议保持同形
        self,
        body: bytes | str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
        headers: Any = None,
        persistent: bool = True,
        content_type: str = "application/octet-stream",
        message_id: str | None = None,
        correlation_id: str | None = None,
        reply_to: str | None = None,
        amqp_properties: Any = None,
        mandatory: bool = True,
        retry: bool | None = None,
    ) -> None:
        """记录发布参数."""
        self.publishes.append(
            {
                "body": body,
                "exchange": exchange,
                "routing_key": routing_key,
                "headers": headers,
                "persistent": persistent,
                "content_type": content_type,
                "message_id": message_id,
                "correlation_id": correlation_id,
                "reply_to": reply_to,
                "amqp_properties": amqp_properties,
                "mandatory": mandatory,
            }
        )


class _FakeAsyncRmqClient:
    """记录声明与发布的异步 RMQ 客户端替身."""

    def __init__(self) -> None:
        self.declares: list[dict[str, Any]] = []
        self.publishes: list[dict[str, Any]] = []

    async def declare_queue(
        self,
        name: str = "",
        *,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Any = None,
        retry: bool | None = True,
    ) -> str:
        """记录异步队列声明参数."""
        self.declares.append(
            {
                "name": name,
                "durable": durable,
                "arguments": dict(arguments) if arguments else None,
            }
        )
        return name

    async def publish(  # noqa: PLR0913 - 假实现需要与协议保持同形
        self,
        body: bytes | str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
        headers: Any = None,
        persistent: bool = True,
        content_type: str = "application/octet-stream",
        message_id: str | None = None,
        correlation_id: str | None = None,
        reply_to: str | None = None,
        amqp_properties: Any = None,
        mandatory: bool = True,
        retry: bool | None = None,
    ) -> None:
        """记录异步发布参数."""
        self.publishes.append(
            {
                "body": body,
                "exchange": exchange,
                "routing_key": routing_key,
                "headers": headers,
                "persistent": persistent,
                "content_type": content_type,
                "message_id": message_id,
                "correlation_id": correlation_id,
                "reply_to": reply_to,
                "amqp_properties": amqp_properties,
                "mandatory": mandatory,
            }
        )


# ---------------------------------------------------------------- MemorySeenStore


def test_memory_seen_store_first_then_duplicate() -> None:
    """首次登记成功，窗口内第二次返回 False."""
    store = MemorySeenStore()

    assert store.add_once("message-1", 60.0) is True
    assert store.add_once("message-1", 60.0) is False


def test_memory_seen_store_expires_with_injected_clock() -> None:
    """TTL 到期后允许重新登记，不依赖真实 sleep."""
    now = [100.0]
    store = MemorySeenStore(clock=lambda: now[0])

    assert store.add_once("k", 2.0) is True
    now[0] = 101.9
    assert store.add_once("k", 2.0) is False
    now[0] = 102.1
    assert store.add_once("k", 2.0) is True


def test_memory_seen_store_late_discard_preserves_new_generation(caplog: pytest.LogCaptureFixture) -> None:
    """同一上下文经历第二代时，迟到 discard(key) 不能删除新标记."""
    now = [100.0]
    store = MemorySeenStore(clock=lambda: now[0])
    assert store.add_once("k", 1.0) is True
    now[0] = 102.0
    assert store.add_once("k", 1.0) is True

    with caplog.at_level(logging.WARNING):
        store.discard("k")

    assert store.add_once("k", 1.0) is False
    assert "no unambiguous ownership token" in caplog.text


async def test_memory_seen_store_async_tasks_compare_ownership() -> None:
    """不同异步任务各自持有 token，旧任务迟到清理不删除新任务标记."""
    now = [100.0]
    store = MemorySeenStore(clock=lambda: now[0])
    first_registered = asyncio.Event()
    allow_cleanup = asyncio.Event()

    async def first_generation() -> None:
        assert store.add_once("k", 1.0) is True
        first_registered.set()
        await allow_cleanup.wait()
        store.discard("k")

    async def second_generation() -> None:
        await first_registered.wait()
        now[0] = 102.0
        assert store.add_once("k", 1.0) is True
        allow_cleanup.set()

    await asyncio.gather(first_generation(), second_generation())

    assert store.add_once("k", 1.0) is False


def test_memory_seen_store_ownership_cache_is_bounded(caplog: pytest.LogCaptureFixture) -> None:
    """成功但不撤销的键持续增长时，线程/任务所有权记录不得无限增长."""
    store = MemorySeenStore()
    for index in range(_MAX_SEEN_OWNERS + 1):
        assert store.add_once(str(index), 60.0) is True

    with caplog.at_level(logging.WARNING):
        store.discard("0")

    assert store.add_once("0", 60.0) is False
    assert "no unambiguous ownership token" in caplog.text


def test_memory_seen_store_evicts_lru_entries() -> None:
    """容量上限触发 LRU 淘汰，防止无界增长."""
    store = MemorySeenStore(maxsize=1)

    assert store.add_once("a", 60.0) is True
    assert store.add_once("b", 60.0) is True
    assert store.add_once("a", 60.0) is True


def test_memory_seen_store_concurrent_add_once_is_atomic() -> None:
    """32 个线程同时登记同一键，只有一个成功."""
    store = MemorySeenStore()
    barrier = threading.Barrier(32)
    results: list[bool] = []
    results_lock = threading.Lock()

    def worker() -> None:
        barrier.wait()
        outcome = store.add_once("same-key", 60.0)
        with results_lock:
            results.append(outcome)

    threads = [threading.Thread(target=worker) for _ in range(32)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
        assert not thread.is_alive()

    assert len(results) == 32
    assert results.count(True) == 1
    assert results.count(False) == 31


def test_memory_seen_store_validates_parameters() -> None:
    """容量、键与 TTL 在本地校验."""
    with pytest.raises(ClientConfigError):
        MemorySeenStore(maxsize=0)
    store = MemorySeenStore()
    with pytest.raises(ClientConfigError):
        store.add_once("", 1.0)
    with pytest.raises(ClientConfigError):
        store.add_once("k", 0.0)
    with pytest.raises(ClientConfigError):
        store.add_once("k", 31 * 86_400.0)


# ---------------------------------------------------------------- RedisSeenStore


def test_redis_seen_store_uses_set_nx_and_rounds_ttl() -> None:
    """TTL 向上取整且至少 1 秒；显式关闭重试避免误判重复."""
    client = _FakeSetClient(result=True)
    store = RedisSeenStore(client)

    assert store.add_once("k", 0.2) is True
    assert store.add_once("k", 1.2) is True

    first, second = client.calls
    assert first["expire"] == 1
    assert second["expire"] == 2
    assert isinstance(first["value"], str) and len(first["value"]) == 32
    assert first["value"] != second["value"]


def test_redis_seen_store_returns_false_for_duplicate() -> None:
    """`SET NX` 失败表示窗口内已存在."""
    store = RedisSeenStore(_FakeSetClient(result=False))

    assert store.add_once("k", 5.0) is False


def test_redis_seen_store_validates_parameters() -> None:
    """空键与非法 TTL 在发出命令前拒绝."""
    store = RedisSeenStore(_FakeSetClient())

    with pytest.raises(ClientConfigError):
        store.add_once("", 1.0)
    with pytest.raises(ClientConfigError):
        store.add_once("k", -1.0)
    bad_client: Any = object()
    with pytest.raises(ClientConfigError):
        RedisSeenStore(bad_client)


async def test_async_redis_seen_store_uses_set_nx() -> None:
    """异步适配器使用相同的 SET NX EX 语义."""
    client = _FakeAsyncSetClient(result=True)
    store = AsyncRedisSeenStore(client)

    assert await store.add_once("k", 1.2) is True

    call = client.calls[0]
    assert call["key"] == "k"
    assert call["expire"] == 2
    assert isinstance(call["value"], str) and len(call["value"]) == 32


def test_redis_seen_store_late_discard_preserves_new_generation() -> None:
    """迟到清理使用旧 token，不能删除 TTL 到期后重新登记的标记."""
    client = _FakeSetClient()
    store = RedisSeenStore(client)

    assert store.add_once("k", 1.0, token="old") is True
    client.values.pop("k")  # 模拟 TTL 到期
    assert store.add_once("k", 1.0, token="new") is True

    store.discard("k", token="old")

    assert client.values["k"] == "new"
    client.result = False
    assert store.add_once("k", 1.0, token="third") is False
    store.discard("k", token="new")
    assert "k" not in client.values


def test_redis_seen_store_legacy_discard_uses_thread_ownership() -> None:
    """旧线程的 discard(key) 只删除自己的代际，不删除其他线程的新标记."""
    client = _FakeSetClient()
    store = RedisSeenStore(client)
    registered = threading.Event()
    cleanup = threading.Event()

    def old_handler() -> None:
        assert store.add_once("k", 1.0, token="old") is True
        registered.set()
        assert cleanup.wait(2)
        store.discard("k")

    thread = threading.Thread(target=old_handler)
    thread.start()
    try:
        assert registered.wait(2)
        client.values.pop("k")
        assert store.add_once("k", 1.0, token="new") is True
        cleanup.set()
        thread.join(2)
        assert not thread.is_alive()
        assert client.values["k"] == "new"
    finally:
        cleanup.set()
        thread.join(2)


def test_redis_seen_store_same_thread_generation_conflict_disables_legacy_discard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """同一线程经历两代标记时，旧 discard(key) 无法证明归属，必须跳过."""
    client = _FakeSetClient()
    store = RedisSeenStore(client)
    assert store.add_once("k", 1.0, token="old") is True
    client.values.pop("k")
    assert store.add_once("k", 1.0, token="new") is True

    with caplog.at_level(logging.WARNING):
        store.discard("k")

    assert client.values["k"] == "new"
    assert "no ownership token" in caplog.text


def test_redis_seen_store_local_ownership_cache_is_bounded(caplog: pytest.LogCaptureFixture) -> None:
    """成功但不撤销的键持续增长时，本地所有权记录必须有界."""
    client = _FakeSetClient()
    store = RedisSeenStore(client)
    for index in range(_MAX_LOCAL_OWNERS + 1):
        assert store.add_once(str(index), 1.0, token=str(index)) is True

    with caplog.at_level(logging.WARNING):
        store.discard("0")

    assert client.values["0"] == "0"
    assert "no ownership token" in caplog.text


def test_redis_seen_store_discard_without_ownership_is_skipped(caplog: pytest.LogCaptureFixture) -> None:
    """没有所有权证据时禁用失败撤销并记录原因，不能退化为无条件 DEL."""
    client = _FakeSetClient()
    client.values["k"] = "new"
    store = RedisSeenStore(client)

    with caplog.at_level(logging.WARNING):
        store.discard("k")

    assert client.values["k"] == "new"
    assert "no ownership token" in caplog.text
    assert not any("delete" in call for call in client.calls)


async def test_async_redis_seen_store_same_task_generation_conflict_disables_legacy_discard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """同一异步任务经历两代标记时，隐式撤销同样必须跳过."""
    client = _FakeAsyncSetClient()
    store = AsyncRedisSeenStore(client)
    assert await store.add_once("k", 1.0, token="old") is True
    client.values.pop("k")
    assert await store.add_once("k", 1.0, token="new") is True

    with caplog.at_level(logging.WARNING):
        await store.discard("k")

    assert client.values["k"] == "new"
    assert "no ownership token" in caplog.text


async def test_async_redis_seen_store_late_discard_preserves_new_generation() -> None:
    """异步撤销同样按 token 比较删除，迟到清理不影响新代际."""
    client = _FakeAsyncSetClient()
    store = AsyncRedisSeenStore(client)

    assert await store.add_once("k", 1.0, token="old") is True
    client.values.pop("k")
    assert await store.add_once("k", 1.0, token="new") is True

    await store.discard("k", token="old")

    assert client.values["k"] == "new"
    client.result = False
    assert await store.add_once("k", 1.0, token="third") is False
    await store.discard("k", token="new")
    assert "k" not in client.values


# ---------------------------------------------------------------- IdempotentHandler


def test_idempotent_handler_skips_duplicate_with_ack_policy() -> None:
    """重复消息返回 None，业务 handler 只执行一次."""
    handled: list[RmqMessage] = []
    store = _SeenSetStore()

    def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = IdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    message = _msg()

    assert wrapper(message) == "ok"
    assert wrapper(message) is None
    assert handled == [message]
    assert store.calls == [("id-1", 60.0), ("id-1", 60.0)]


def test_idempotent_handler_raise_policy() -> None:
    """`raise` 策略抛出可捕获的 ClientOperationError 子类."""
    store = _SeenSetStore()
    wrapper = IdempotentHandler(
        lambda message: "ok",
        key=lambda message: "id-1",
        store=store,
        ttl=60.0,
        on_duplicate="raise",
    )
    message = _msg()

    assert wrapper(message) == "ok"
    with pytest.raises(DuplicateMessageError, match="duplicate"):
        wrapper(message)
    assert issubclass(DuplicateMessageError, ClientOperationError)


def test_idempotent_handler_degrades_on_invalid_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """不可用去重键降级为直接处理，不能抛错让 consumer 无限热重投."""
    handled: list[RmqMessage] = []
    store = _SeenSetStore()

    def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = IdempotentHandler(handler, key=lambda message: "A" * 600, store=store, ttl=60.0)
    with caplog.at_level(logging.WARNING, logger="omniutils.client.rmq.reliability"):
        assert wrapper(_msg()) == "ok"
        assert wrapper(_msg()) == "ok"

    assert len(handled) == 2
    assert store.calls == []
    messages = [record.getMessage() for record in caplog.records]
    assert any("unusable dedup key" in message for message in messages)
    assert all("A" * 20 not in message for message in messages)


def test_idempotent_handler_rejects_coroutine_handler() -> None:
    """同步包装器必须拒绝协程 handler，否则执行期异常无法撤销去重标记."""
    store = _SeenSetStore()

    async def handler(message: RmqMessage) -> None:
        raise RuntimeError("must never run")

    with pytest.raises(ClientConfigError, match="AsyncIdempotentHandler"):
        IdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    assert store.calls == []


def test_idempotent_handler_releases_marker_when_handler_returns_awaitable() -> None:
    """handler 返回 awaitable 时无法同步执行：撤销标记并报配置错误, 不能永久占窗."""
    store = _SeenSetStore()

    async def coro(message: RmqMessage) -> None:
        raise RuntimeError("boom")

    def returns_awaitable(message: RmqMessage) -> Any:
        return coro(message)

    wrapper = IdempotentHandler(
        returns_awaitable,
        key=lambda message: "id-1",
        store=store,
        ttl=60.0,
    )
    with pytest.raises(ClientConfigError, match="awaitable"):
        wrapper(_msg())
    assert "id-1" not in store.keys


def test_duplicate_error_does_not_echo_raw_key() -> None:
    """重复异常只带键摘要，避免 message_id / 邮箱进入消费端日志."""
    store = _SeenSetStore()
    wrapper = IdempotentHandler(
        lambda message: "ok",
        key=lambda message: "user:alice@example.com",
        store=store,
        ttl=60.0,
        on_duplicate="raise",
    )
    wrapper(_msg())
    with pytest.raises(DuplicateMessageError) as info:
        wrapper(_msg())
    assert "alice@example.com" not in str(info.value)
    assert "key_digest=" in str(info.value)


async def test_async_idempotent_handler_propagates_cancellation_from_cleanup() -> None:
    """清理阶段被取消时，任务必须以 CancelledError 结束，而不是业务失败."""

    class SlowDiscardStore(_AsyncSeenSetStore):
        def __init__(self) -> None:
            super().__init__()
            self.discard_started = asyncio.Event()

        async def discard(self, key: str) -> None:
            self.discard_started.set()
            await asyncio.Event().wait()

    store = SlowDiscardStore()

    async def handler(message: RmqMessage) -> str:
        raise RuntimeError("boom")

    wrapper = AsyncIdempotentHandler(handler, key=lambda message: "k", store=store, ttl=60.0)
    task = asyncio.create_task(wrapper(_msg()))
    await asyncio.wait_for(store.discard_started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()


def test_retry_topology_preserves_message_properties() -> None:
    """重试复投保留持久化模式与其余 AMQP 属性."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders")
    message = RmqMessage(
        body=b"x",
        persistent=False,
        amqp_properties={"expiration": "5000", "priority": 7, "content_encoding": "gzip"},
    )

    assert topology.publish_retry(message) is True

    published = client.publishes[-1]
    assert published["persistent"] is False
    assert published["amqp_properties"] == {
        "expiration": "5000",
        "priority": 7,
        "content_encoding": "gzip",
    }


def test_idempotent_handler_key_none_bypasses_dedup() -> None:
    """key 返回 None 的消息每次都执行，不写去重存储."""
    handled: list[RmqMessage] = []
    store = _SeenSetStore()

    def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = IdempotentHandler(handler, key=lambda message: None, store=store, ttl=60.0)
    message = _msg()

    assert wrapper(message) == "ok"
    assert wrapper(message) == "ok"
    assert len(handled) == 2
    assert store.calls == []


def test_idempotent_handler_releases_marker_after_failure() -> None:
    """handler 失败后撤销去重标记，重投可以再次执行."""
    store = _SeenSetStore()
    attempts = 0

    def handler(message: RmqMessage) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient")
        return "ok"

    wrapper = IdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    message = _msg()

    with pytest.raises(RuntimeError, match="transient"):
        wrapper(message)
    assert wrapper(message) == "ok"
    assert attempts == 2


def test_idempotent_handler_validates_parameters() -> None:
    """handler/key/store/TTL/策略在构造期校验."""
    store = _SeenSetStore()
    bad_handler: Any = "not-callable"
    bad_key: Any = "not-callable"
    bad_policy: Any = "skip"
    bad_store: Any = object()
    with pytest.raises(ClientConfigError):
        IdempotentHandler(bad_handler, key=lambda message: None, store=store, ttl=1.0)
    with pytest.raises(ClientConfigError):
        IdempotentHandler(lambda message: None, key=bad_key, store=store, ttl=1.0)
    with pytest.raises(ClientConfigError):
        IdempotentHandler(lambda message: None, key=lambda message: None, store=bad_store, ttl=1.0)
    with pytest.raises(ClientConfigError):
        IdempotentHandler(lambda message: None, key=lambda message: None, store=store, ttl=0.0)
    with pytest.raises(ClientConfigError):
        IdempotentHandler(
            lambda message: None,
            key=lambda message: None,
            store=store,
            ttl=1.0,
            on_duplicate=bad_policy,
        )


async def test_async_idempotent_handler_with_async_store() -> None:
    """异步存储与异步 handler 正常配合."""
    handled: list[RmqMessage] = []
    store = _AsyncSeenSetStore()

    async def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = AsyncIdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    message = _msg()

    assert await wrapper(message) == "ok"
    assert await wrapper(message) is None
    assert handled == [message]


async def test_async_idempotent_handler_with_memory_store() -> None:
    """同步内存存储可直接用于异步处理器."""
    handled: list[RmqMessage] = []
    store = MemorySeenStore()

    async def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = AsyncIdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    message = _msg()

    assert await wrapper(message) == "ok"
    assert await wrapper(message) is None
    assert handled == [message]


async def test_async_idempotent_handler_releases_marker_after_failure() -> None:
    """异步 handler 失败后同样撤销去重标记."""
    store = _AsyncSeenSetStore()
    attempts = 0

    async def handler(message: RmqMessage) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient")
        return "ok"

    wrapper = AsyncIdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    message = _msg()

    with pytest.raises(RuntimeError, match="transient"):
        await wrapper(message)
    assert await wrapper(message) == "ok"
    assert attempts == 2


async def test_async_idempotent_handler_add_failure_does_not_discard_existing_marker() -> None:
    """add_once 结果不确定时不能删除旧标记，否则重复消息会绕过幂等窗口."""
    handled: list[RmqMessage] = []

    class FailingStore(_AsyncSeenSetStore):
        def __init__(self) -> None:
            super().__init__()
            self.keys.add("id-1")
            self.discard_calls = 0

        async def add_once(self, key: str, ttl: float) -> bool:
            raise TimeoutError("lost SET NX reply")

        async def discard(self, key: str) -> None:
            self.discard_calls += 1
            self.keys.discard(key)

    store = FailingStore()

    async def handler(message: RmqMessage) -> str:
        handled.append(message)
        return "ok"

    wrapper = AsyncIdempotentHandler(handler, key=lambda message: "id-1", store=store, ttl=60.0)
    with pytest.raises(TimeoutError):
        await wrapper(_msg())
    assert "id-1" in store.keys
    assert store.discard_calls == 0
    assert handled == []


async def test_async_idempotent_handler_raise_policy() -> None:
    """异步 raise 策略同样抛出 DuplicateMessageError."""
    store = _AsyncSeenSetStore()

    async def handler(message: RmqMessage) -> str:
        return "ok"

    wrapper = AsyncIdempotentHandler(
        handler,
        key=lambda message: "id-1",
        store=store,
        ttl=60.0,
        on_duplicate="raise",
    )
    message = _msg()

    assert await wrapper(message) == "ok"
    with pytest.raises(DuplicateMessageError):
        await wrapper(message)


# ---------------------------------------------------------------- RetryTopology


def test_retry_topology_declares_ttl_and_dlx() -> None:
    """重试队列带 TTL 与回主队列的 DLX，死信队列无 TTL."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders", retry_delay=2.5, max_retries=3)

    topology.declare()

    assert [item["name"] for item in client.declares] == ["orders", "orders.retry", "orders.dlq"]
    main, retry, dead = client.declares
    assert main["arguments"] == {
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "orders.dlq",
    }
    assert retry["arguments"] == {
        "x-message-ttl": 2500,
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "orders",
    }
    assert dead["arguments"] is None
    assert topology.queue == "orders"
    assert topology.retry_queue == "orders.retry"
    assert topology.dead_letter_queue == "orders.dlq"
    assert topology.max_retries == 3


def test_publish_retry_increments_custom_header() -> None:
    """首次重试写入自定义头并投递到重试队列."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders")

    assert topology.publish_retry(_msg()) is True

    published = client.publishes[0]
    assert published["routing_key"] == "orders.retry"
    assert published["exchange"] == ""
    assert published["headers"] == {"x-retries": 1}
    assert published["body"] == b"payload"
    assert published["persistent"] is True
    assert published["mandatory"] is True


def test_publish_retry_moves_to_dead_letter_after_limit() -> None:
    """自定义头达到上限后改投死信队列并返回 False."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders", max_retries=2)

    assert topology.publish_retry(_msg({"x-retries": 2})) is False

    published = client.publishes[0]
    assert published["routing_key"] == "orders.dlq"
    assert published["headers"] == {"x-retries": 3}


def test_publish_retry_accumulates_x_death() -> None:
    """缺少自定义头时累加 broker 的 x-death 计数."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders", max_retries=3)
    message = _msg({"x-death": [{"count": 2}, {"count": 1}]})

    assert topology.publish_retry(message) is False

    published = client.publishes[0]
    assert published["routing_key"] == "orders.dlq"
    assert published["headers"]["x-retries"] == 4


def test_custom_header_takes_precedence_over_x_death() -> None:
    """自定义头存在时不重复累加 x-death."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders", max_retries=3)
    message = _msg({"x-retries": 1, "x-death": [{"count": 5}]})

    assert topology.publish_retry(message) is True

    published = client.publishes[0]
    assert published["routing_key"] == "orders.retry"
    assert published["headers"]["x-retries"] == 2


def test_publish_dead_uses_dead_letter_queue() -> None:
    """直接投死信不增加重试次数."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders")

    topology.publish_dead(_msg({"x-retries": 4}))

    published = client.publishes[0]
    assert published["routing_key"] == "orders.dlq"
    assert published["headers"] == {"x-retries": 4}


def test_retry_topology_validates_parameters() -> None:
    """队列名、延迟、次数、头名称与重复队列在构造期拒绝."""
    client = _FakeRmqClient()
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="")
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", retry_queue="q")
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", dead_letter_queue="q.retry", retry_queue="q.retry")
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", retry_delay=0.0)
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", max_retries=-1)
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", max_retries=101)
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q", retry_header="x-death")
    with pytest.raises(ClientConfigError):
        RetryTopology(client, queue="q" * 256)


def test_retry_topology_counts_amqp_names_in_utf8_bytes() -> None:
    """队列名与头名称按 UTF-8 字节而非字符数校验.

    多字节名称字符数不超限但字节数超限时，broker 会拒绝声明；
    旧实现按字符数放过，错误要到协议层才暴露.
    """
    client = _FakeRmqClient()
    # 90 个汉字 = 270 字节，字符数 90 远小于 255.
    with pytest.raises(ClientConfigError, match="UTF-8 bytes"):
        RetryTopology(client, queue="队" * 90)
    # 86 个汉字 = 258 字节，字符数 86 小于 128 的字符上限.
    with pytest.raises(ClientConfigError, match="UTF-8 bytes"):
        RetryTopology(client, queue="q", retry_header="头" * 86)
    # 80 个汉字 = 240 字节；加上生成的 `.retry`/`.dlq` 后缀仍在 255 字节内.
    topology = RetryTopology(client, queue="队" * 80)
    assert topology.queue == "队" * 80


def test_retry_topology_rejects_invalid_headers_and_messages() -> None:
    """消息类型错误直接拒绝；畸形重试头按 0 处理，避免消费端无限热重投."""
    client = _FakeRmqClient()
    topology = RetryTopology(client, queue="orders")
    bad_message: Any = object()

    with pytest.raises(ClientConfigError):
        topology.publish_retry(bad_message)
    with pytest.raises(ClientConfigError):
        topology.publish_dead(bad_message)

    assert topology.publish_retry(_msg({"x-retries": -1})) is True
    assert client.publishes[-1]["headers"] == {"x-retries": 1}
    assert topology.publish_retry(_msg({"x-retries": "7"})) is False
    assert client.publishes[-1]["headers"] == {"x-retries": 8}
    assert topology.publish_retry(_msg({"x-retries": object()})) is True
    assert client.publishes[-1]["headers"] == {"x-retries": 1}


async def test_async_retry_topology_declares_and_retries() -> None:
    """异步拓扑声明与重试参数和同步版本一致."""
    client = _FakeAsyncRmqClient()
    topology = AsyncRetryTopology(client, queue="orders", retry_delay=1.5, max_retries=2)

    await topology.declare()
    assert [item["name"] for item in client.declares] == ["orders", "orders.retry", "orders.dlq"]
    assert client.declares[1]["arguments"]["x-message-ttl"] == 1500

    assert await topology.publish_retry(_msg()) is True
    assert client.publishes[0]["routing_key"] == "orders.retry"
    assert client.publishes[0]["headers"] == {"x-retries": 1}

    assert await topology.publish_retry(_msg({"x-retries": 2})) is False
    assert client.publishes[1]["routing_key"] == "orders.dlq"


async def test_async_retry_topology_publish_dead() -> None:
    """异步直接投死信不增加重试次数."""
    client = _FakeAsyncRmqClient()
    topology = AsyncRetryTopology(client, queue="orders")

    await topology.publish_dead(_msg({"x-retries": 7}))

    assert client.publishes[0]["routing_key"] == "orders.dlq"
    assert client.publishes[0]["headers"] == {"x-retries": 7}


async def test_async_retry_topology_counts_amqp_names_in_utf8_bytes() -> None:
    """异步拓扑与同步拓扑共用字节校验，同步拒绝的名称异步同样拒绝."""
    with pytest.raises(ClientConfigError, match="UTF-8 bytes"):
        AsyncRetryTopology(_FakeAsyncRmqClient(), queue="队" * 90)
