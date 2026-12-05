#!/usr/bin/python3

# @Author : 0xfe
# @File   : cache.py
# @Time   : 2026/12/05

"""两级缓存的 Redis 存储适配器.

职责：把 `RdsClient` / `RdsAsyncClient` 适配成 `CacheStore` / `AsyncCacheStore`，
统一处理字节归一、TTL 取整与删除批量调用，不改变客户端签名.
依赖方向：本模块依赖 `omniutils.cache.store` 与 `client.rds`，不反向被缓存层依赖.
关键取舍：`RdsClient` 没有 `mget`，`get_many` 逐 key 调用 `GET`，
因此往返次数等于 key 数量；`SET` 的过期时间是整数秒，这里向上取整且至少 1 秒.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence

from omniutils.client.errors import ClientConfigError
from omniutils.client.rds.aio import RdsAsyncClient
from omniutils.client.rds.client import RdsClient


def _require_binary_safe(client: RdsClient | RdsAsyncClient) -> None:
    """拒绝把 `decode_responses=True` 的客户端用于缓存适配.

    Args:
        client (RdsClient | RdsAsyncClient): 待检查的 Redis 客户端.

    Raises:
        ClientConfigError: 客户端的 `RdsMeta.decode_responses` 为 True.

    设计逻辑：缓存值按 `CacheStore` 协议是任意字节，其中负缓存哨兵本身就含
    `\\xff`；`decode_responses=True` 时 redis-py 在 RESP 解析阶段就按严格 UTF-8
    解码，读到非 UTF-8 值会抛 `UnicodeDecodeError`，永远无法返回原始字节.
    与其在运行期偶发失败，不如在构造适配器时明确要求
    `RdsMeta(..., decode_responses=False)`（适配器自身仍兼容 `str` 响应）.
    """
    meta = getattr(client, "meta", None)
    if meta is not None and getattr(meta, "decode_responses", False):
        raise ClientConfigError(
            "RedisStore requires a client with decode_responses=False; "
            "cache values are arbitrary bytes and redis-py cannot decode non-UTF-8 payloads"
        )


def _as_bytes(value: object, operation: str) -> bytes:
    """把 Redis 的响应归一为 `bytes`.

    Args:
        value (object): 驱动返回值，通常是 `str` 或 `bytes`.
        operation (str): 操作名，用于错误消息定位.

    Returns:
        bytes: UTF-8 编码后的字节值.

    Raises:
        TypeError: 返回值不是 `str` 或 `bytes`.

    设计逻辑：`RdsClient` 在 `decode_responses=True` 时返回 `str`，
    缓存层只接受 `bytes`；集中在这里转换，避免每个调用点重复判断.
    """
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    raise TypeError(
        f"Redis cache {operation} expected str or bytes; got {type(value).__name__}",
    )


def _ttl_seconds(ttl: float) -> int:
    """把浮点秒数转换成 Redis `EX` 所需的整数秒.

    Args:
        ttl (float): 过期秒数.

    Returns:
        int: 向上取整后的秒数，最小为 1.

    Raises:
        TypeError: `ttl` 不是数字.
        ValueError: `ttl` 不是有限数或不是正数.

    设计逻辑：Redis 的 `EX` 只接受正整数秒，`0.5` 会被截断成 0 并被服务端拒绝；
    向上取整避免调用方传入的小数 TTL 意外变成“立即过期”.
    非正 TTL 表示调用方把过期语义用错了，直接拒绝而不是悄悄改成 1 秒.
    """
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)):
        raise TypeError(f"Redis cache ttl must be a number; got {type(ttl).__name__}")
    if not math.isfinite(ttl):
        raise ValueError(f"Redis cache ttl must be finite; got {ttl!r}")
    if ttl <= 0:
        raise ValueError(f"Redis cache ttl must be positive; got {ttl!r}")
    return math.ceil(ttl)


class RedisStore:
    """同步 `CacheStore` 的 Redis 适配器.

    设计逻辑：适配器只做类型与 TTL 转换，不引入额外的重试、熔断或序列化；
    这些能力已经由 `RdsClient` 统一提供，适配层保持薄，避免重复策略.
    `get_many` 逐 key 调用 `GET`，因为 `RdsClient` 没有暴露 `MGET`；
    需要低往返时应在客户端另加批量接口，而不是在适配器里拼私有驱动调用.
    """

    def __init__(self, client: RdsClient) -> None:
        """保存同步客户端引用.

        Args:
            client (RdsClient): 已构造的同步 Redis 客户端；
                必须使用 `decode_responses=False` 的 `RdsMeta`.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ClientConfigError: 客户端开启了 `decode_responses`.
        """
        _require_binary_safe(client)
        self._client = client

    def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        """按输入顺序逐 key 读取.

        Args:
            keys (Sequence[str]): 待读取的键.

        Returns:
            list[bytes | None]: 与 `keys` 等长的值列表，未命中的位置为 `None`.

        Raises:
            TypeError: 驱动返回了非 `str` / `bytes` 的值.
            ClientError: 连接、超时或命令失败.

        设计逻辑：`RdsClient` 没有 `mget`，这里逐 key 调用 `get`；
        往返次数与 key 数量相同，批量读取的代价应在调用方或客户端层评估.
        """
        values: list[bytes | None] = []
        for key in keys:
            raw = self._client.get(key)
            values.append(None if raw is None else _as_bytes(raw, "get_many"))
        return values

    def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        """批量写入并设置统一的整数秒过期时间.

        Args:
            values (Mapping[str, bytes]): 键到字节值的映射.
            ttl (float): 过期秒数；向上取整且至少 1 秒.

        Returns:
            None: 无返回值.

        Raises:
            TypeError: `ttl` 不是数字.
            ValueError: `ttl` 不是有限正数.
            ClientError: 连接、超时或命令失败.

        设计逻辑：逐 key 调用 `set`，每次写入使用同一个取整后的秒数；
        空映射直接返回，不发起无意义的服务端调用.
        """
        seconds = _ttl_seconds(ttl)
        for key, value in values.items():
            self._client.set(key, value, expire=seconds)

    def delete(self, keys: Sequence[str]) -> None:
        """批量删除给定键.

        Args:
            keys (Sequence[str]): 待删除的键.

        Returns:
            None: 无返回值.

        Raises:
            ClientError: 连接、超时或命令失败.

        设计逻辑：空序列直接返回；非空时一次 `DEL` 传完所有键，
        避免每个键一次往返.
        """
        names = list(keys)
        if not names:
            return
        self._client.delete(*names)


class AsyncRedisStore:
    """异步 `AsyncCacheStore` 的 Redis 适配器.

    设计逻辑：语义与 `RedisStore` 完全一致，逐个 `await` 命令；
    同一个实例应只在绑定它的事件循环内使用，与 `RdsAsyncClient` 的生命周期一致.
    """

    def __init__(self, client: RdsAsyncClient) -> None:
        """保存异步客户端引用.

        Args:
            client (RdsAsyncClient): 已构造的异步 Redis 客户端；
                必须使用 `decode_responses=False` 的 `RdsMeta`.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ClientConfigError: 客户端开启了 `decode_responses`.
        """
        _require_binary_safe(client)
        self._client = client

    async def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        """按输入顺序逐 key 读取.

        Args:
            keys (Sequence[str]): 待读取的键.

        Returns:
            list[bytes | None]: 与 `keys` 等长的值列表，未命中的位置为 `None`.

        Raises:
            TypeError: 驱动返回了非 `str` / `bytes` 的值.
            ClientError: 连接、超时或命令失败.
            asyncio.CancelledError: 调用方取消，原样传播.

        设计逻辑：`RdsAsyncClient` 没有 `mget`，这里逐 key `await get`；
        往返次数与 key 数量相同.
        """
        values: list[bytes | None] = []
        for key in keys:
            raw = await self._client.get(key)
            values.append(None if raw is None else _as_bytes(raw, "get_many"))
        return values

    async def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        """批量写入并设置统一的整数秒过期时间.

        Args:
            values (Mapping[str, bytes]): 键到字节值的映射.
            ttl (float): 过期秒数；向上取整且至少 1 秒.

        Returns:
            None: 无返回值.

        Raises:
            TypeError: `ttl` 不是数字.
            ValueError: `ttl` 不是有限正数.
            ClientError: 连接、超时或命令失败.
            asyncio.CancelledError: 调用方取消，原样传播.

        设计逻辑：逐 key `await set`，每次写入使用同一个取整后的秒数；
        空映射直接返回.
        """
        seconds = _ttl_seconds(ttl)
        for key, value in values.items():
            await self._client.set(key, value, expire=seconds)

    async def delete(self, keys: Sequence[str]) -> None:
        """批量删除给定键.

        Args:
            keys (Sequence[str]): 待删除的键.

        Returns:
            None: 无返回值.

        Raises:
            ClientError: 连接、超时或命令失败.
            asyncio.CancelledError: 调用方取消，原样传播.

        设计逻辑：空序列直接返回；非空时一次 `DEL` 传完所有键.
        """
        names = list(keys)
        if not names:
            return
        await self._client.delete(*names)


__all__ = ("AsyncRedisStore", "RedisStore")
