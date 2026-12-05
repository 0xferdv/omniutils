"""Redis 缓存适配器测试：字节归一、TTL 取整、逐 key 读取与批量删除."""

from __future__ import annotations

from typing import Any, cast

import pytest

from omniutils.client.errors import ClientConfigError
from omniutils.client.rds import RdsAsyncClient, RdsClient, RdsMeta
from omniutils.client.rds.cache import AsyncRedisStore, RedisStore
from omniutils.client.resilience import RetryPolicy


class FakeRedis:
    """最小同步驱动替身，记录命令调用并按 Redis 语义返回."""

    def __init__(self) -> None:
        self.values: dict[Any, Any] = {}
        self.get_calls: list[Any] = []
        self.set_calls: list[tuple[Any, Any, int | None]] = []
        self.delete_calls: list[tuple[Any, ...]] = []

    def get(self, key: Any) -> Any:
        self.get_calls.append(key)
        return self.values.get(key)

    def set(
        self,
        key: Any,
        value: Any,
        *,
        ex: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        self.set_calls.append((key, value, ex))
        self.values[key] = value
        return True

    def delete(self, *keys: Any) -> int:
        self.delete_calls.append(keys)
        removed = 0
        for key in keys:
            if key in self.values:
                del self.values[key]
                removed += 1
        return removed

    def close(self) -> None:
        pass


class FakeAsyncRedis:
    """最小异步驱动替身，记录命令调用并按 Redis 语义返回."""

    def __init__(self) -> None:
        self.values: dict[Any, Any] = {}
        self.get_calls: list[Any] = []
        self.set_calls: list[tuple[Any, Any, int | None]] = []
        self.delete_calls: list[tuple[Any, ...]] = []

    async def get(self, key: Any) -> Any:
        self.get_calls.append(key)
        return self.values.get(key)

    async def set(
        self,
        key: Any,
        value: Any,
        *,
        ex: int | None = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        self.set_calls.append((key, value, ex))
        self.values[key] = value
        return True

    async def delete(self, *keys: Any) -> int:
        self.delete_calls.append(keys)
        removed = 0
        for key in keys:
            if key in self.values:
                del self.values[key]
                removed += 1
        return removed

    async def aclose(self) -> None:
        pass


def _meta() -> RdsMeta:
    """构造不建连的测试配置，重试次数固定为 1，关闭响应解码以支持二进制值."""
    return RdsMeta(host="h", port=6379, db=0, password="", decode_responses=False, retry=RetryPolicy(attempts=1))


def test_redis_store_get_many_normalizes_to_bytes() -> None:
    """`str` 响应编码为 UTF-8，`bytes` 原样返回，缺失键为 None."""
    fake = FakeRedis()
    fake.values.update({"a": "text", "b": b"raw"})
    client = RdsClient(_meta(), client=fake)
    try:
        store = RedisStore(client)
        assert store.get_many(["a", "b", "missing"]) == [b"text", b"raw", None]
        assert fake.get_calls == ["a", "b", "missing"]
    finally:
        client.close()


def test_redis_store_rejects_unexpected_response_type() -> None:
    """驱动返回非 str/bytes 时明确失败，而不是把对象当字节缓存."""
    fake = FakeRedis()
    fake.values["k"] = 123
    client = RdsClient(_meta(), client=fake)
    try:
        store = RedisStore(client)
        with pytest.raises(TypeError, match="str or bytes"):
            store.get_many(["k"])
    finally:
        client.close()


def test_redis_store_set_rounds_ttl_up_to_at_least_one_second() -> None:
    """TTL 向上取整且至少为 1 秒；空映射不发起调用."""
    fake = FakeRedis()
    client = RdsClient(_meta(), client=fake)
    try:
        store = RedisStore(client)
        store.set({"a": b"1"}, ttl=1.2)
        store.set({"b": b"2"}, ttl=0.2)
        store.set({"c": b"3"}, ttl=3.0)
        store.set({}, ttl=1.0)
        assert [call[2] for call in fake.set_calls] == [2, 1, 3]
    finally:
        client.close()


def test_redis_store_set_rejects_non_positive_ttl() -> None:
    """非有限或非正 TTL 在本地拒绝，避免静默改成 1 秒."""
    fake = FakeRedis()
    client = RdsClient(_meta(), client=fake)
    try:
        store = RedisStore(client)
        with pytest.raises(ValueError, match="finite"):
            store.set({"k": b"v"}, ttl=float("inf"))
        with pytest.raises(ValueError, match="positive"):
            store.set({"k": b"v"}, ttl=0.0)
        with pytest.raises(ValueError, match="positive"):
            store.set({"k": b"v"}, ttl=-1.0)
        with pytest.raises(TypeError):
            store.set({"k": b"v"}, ttl=cast("Any", "bad"))
        assert fake.set_calls == []
    finally:
        client.close()


def test_redis_store_delete_batches_keys() -> None:
    """删除一次传完所有键；空序列不调用驱动."""
    fake = FakeRedis()
    fake.values.update({"a": b"1", "b": b"2"})
    client = RdsClient(_meta(), client=fake)
    try:
        store = RedisStore(client)
        store.delete(["a", "missing", "b"])
        store.delete([])
        assert fake.delete_calls == [("a", "missing", "b")]
    finally:
        client.close()


async def test_async_redis_store_get_many_normalizes_to_bytes() -> None:
    """异步适配器同样把 str/bytes 归一为 bytes."""
    fake = FakeAsyncRedis()
    fake.values.update({"a": "text", "b": b"raw"})
    client = RdsAsyncClient(_meta(), client=fake)
    try:
        store = AsyncRedisStore(client)
        assert await store.get_many(["a", "b", "missing"]) == [b"text", b"raw", None]
        assert fake.get_calls == ["a", "b", "missing"]
    finally:
        await client.aclose()


async def test_async_redis_store_set_rounds_ttl() -> None:
    """异步写入同样向上取整，空映射不发起调用."""
    fake = FakeAsyncRedis()
    client = RdsAsyncClient(_meta(), client=fake)
    try:
        store = AsyncRedisStore(client)
        await store.set({"a": b"1"}, ttl=1.1)
        await store.set({}, ttl=1.0)
        assert fake.set_calls == [("a", b"1", 2)]
    finally:
        await client.aclose()


async def test_async_redis_store_delete_and_type_error() -> None:
    """异步删除批量传参；意外响应类型明确失败."""
    fake = FakeAsyncRedis()
    fake.values.update({"a": b"1", "bad": object()})
    client = RdsAsyncClient(_meta(), client=fake)
    try:
        store = AsyncRedisStore(client)
        await store.delete(["a", "missing"])
        assert fake.delete_calls == [("a", "missing")]
        with pytest.raises(TypeError, match="str or bytes"):
            await store.get_many(["bad"])
    finally:
        await client.aclose()


def test_redis_store_requires_binary_safe_client() -> None:
    """decode_responses=True 无法返回非 UTF-8 字节，构造期直接拒绝."""
    fake = FakeRedis()
    meta = RdsMeta(host="h", port=6379, db=0, password="", decode_responses=True)
    client = RdsClient(meta, client=fake)
    try:
        with pytest.raises(ClientConfigError, match="decode_responses=False"):
            RedisStore(client)
    finally:
        client.close()


async def test_async_redis_store_requires_binary_safe_client() -> None:
    """异步适配器同样要求关闭响应解码."""
    fake = FakeAsyncRedis()
    meta = RdsMeta(host="h", port=6379, db=0, password="", decode_responses=True)
    client = RdsAsyncClient(meta, client=fake)
    try:
        with pytest.raises(ClientConfigError, match="decode_responses=False"):
            AsyncRedisStore(client)
    finally:
        await client.aclose()
