#!/usr/bin/python3

# @Author : 0xfe
# @File   : reliability.py
# @Time   : 2026/12/05

"""Redis 消息去重存储适配器.

把 Redis 的 `SET key value NX EX ttl` 包装成 `add_once`，
供 `omniutils.client.rmq.reliability` 的幂等处理器使用；
本模块只依赖 Redis 客户端的公开 `set` / `delete` / `eval`，不导入 RMQ 子包，
保持依赖方向简单；不支持原子 `eval` 的客户端会跳过隐式撤销.
关键取舍：键前缀由 `RdsMeta.key_prefix` 统一叠加，调用方传入逻辑键即可；
`SET NX` 的语义是“首次写入返回成功，已存在返回失败”，天然适合去重窗口.
"""

from __future__ import annotations

import contextvars
import logging
import math
import threading
import uuid
from typing import Any, Protocol

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import require_number, require_text

_MAX_TTL_SECONDS = 30 * 86_400
_MAX_KEY_LENGTH = 512
_MAX_TOKEN_LENGTH = 512
_MAX_LOCAL_OWNERS = 1024

_COMPARE_DELETE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class _SyncSetClient(Protocol):
    """Redis 同步去重适配器依赖的最小接口.

    只要求 `set`，便于测试注入假客户端；生产环境通常传 `RdsClient`.
    """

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
        """写入字符串，`nx=True` 时仅当键不存在才成功."""
        ...

    def delete(self, *keys: Any, retry: bool | None = None) -> int:
        """删除一个或多个键，返回实际删除数量."""
        ...


class _AsyncSetClient(Protocol):
    """Redis 异步去重适配器依赖的最小接口.

    只要求 `set`，便于测试注入假客户端；生产环境通常传 `RdsAsyncClient`.
    """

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
        """异步写入字符串，`nx=True` 时仅当键不存在才成功."""
        ...

    async def delete(self, *keys: Any, retry: bool | None = None) -> int:
        """异步删除一个或多个键，返回实际删除数量."""
        ...


def _validate_key(key: str) -> str:
    """校验去重键并限制长度.

    Args:
        key (str): 业务去重键，通常由消息 ID 或业务唯一键组成.

    Returns:
        str: 原键.

    Raises:
        ClientConfigError: 键为空、含控制字符或超过 512 字符.
    """
    text = require_text(key, "seen store key")
    if len(text) > _MAX_KEY_LENGTH:
        raise ClientConfigError(f"seen store key must be at most {_MAX_KEY_LENGTH} characters")
    return text


def _validate_token(token: str) -> str:
    """校验去重标记的所有权令牌.

    Args:
        token (str): 调用方提供或客户端生成的唯一令牌.

    Returns:
        str: 校验后的原令牌.

    Raises:
        ClientConfigError: 令牌为空、含控制字符或超过 512 字符.
    """
    text = require_text(token, "seen store token")
    if len(text) > _MAX_TOKEN_LENGTH:
        raise ClientConfigError(f"seen store token must be at most {_MAX_TOKEN_LENGTH} characters")
    return text


def _validate_ttl(ttl: float) -> int:
    """校验去重 TTL 并向上取整到 Redis 可接受的整数秒.

    Args:
        ttl (float): 去重窗口秒数，必须 `> 0` 且不超过 30 天.

    Returns:
        int: 至少为 1 的整数秒.

    Raises:
        ClientConfigError: `ttl` 非有限值、`<= 0` 或超过 30 天.
    """
    seconds = require_number(ttl, "seen store ttl", minimum=0, exclusive_min=True, maximum=_MAX_TTL_SECONDS)
    return max(1, math.ceil(seconds))


class RedisSeenStore:
    """基于 Redis `SET NX EX` 的同步去重存储.

    结构上满足 `omniutils.client.rmq.reliability.SeenStore`：
    `add_once` 返回 `True` 表示首次出现，`False` 表示去重窗口内已出现过.
    键会经过 `RdsClient` 的 `key_prefix`，因此调用方与限流、缓存共用同一套前缀策略.

    去重标记在业务 handler 之前写入；如果在写入标记后、handler 完成前进程崩溃，
    该消息在 TTL 窗口内会被当成重复消息跳过。这是“至少一次 + 去重窗口”的
    已知取舍，不是 exactly-once.

    设计逻辑：显式传 `retry=False`，因为 `SET NX` 的响应丢失后重试无法区分
    “本次已写入”和“其它实例已写入”；失败向上抛出，让消息重投后再判断，
    比把可能成功的写入误判成重复更安全.
    撤销使用所有权 token 和原子比较删除，迟到清理不会删除后续代际的标记.
    """

    def __init__(self, client: _SyncSetClient) -> None:
        """初始化同步 Redis 去重存储.

        Args:
            client (_SyncSetClient): 提供 `set` 的同步 Redis 客户端，通常是 `RdsClient`.

        Raises:
            ClientConfigError: 客户端缺少可调用的 `set`.
        """
        if not callable(getattr(client, "set", None)):
            raise ClientConfigError("RedisSeenStore requires a client with a callable set method")
        if not callable(getattr(client, "delete", None)):
            raise ClientConfigError("RedisSeenStore requires a client with a callable delete method")
        self._client = client
        self._local = threading.local()
        self._logger = logging.getLogger(f"{__name__}.{type(self).__name__}")

    def _remember(self, key: str, token: str) -> None:
        """记录当前线程成功登记的 token.

        Args:
            key (str): 逻辑去重键.
            token (str): 本次登记的唯一令牌.
        """
        tokens = getattr(self._local, "tokens", None)
        if tokens is None:
            tokens = {}
            self._local.tokens = tokens
        existing = tokens.get(key)
        if existing is None and len(tokens) >= _MAX_LOCAL_OWNERS:
            # 正常成功处理不会调用 discard；本地所有权缓存必须有界，淘汰后隐式撤销安全跳过.
            tokens.pop(next(iter(tokens)))
        if existing is not None and existing != token:
            # 同一线程出现第二代会使旧的 discard(key) 无法判断归属，禁用隐式撤销.
            tokens[key] = ""
        else:
            tokens[key] = token

    def _owned_token(self, key: str) -> str | None:
        """返回当前线程对键记录的 token.

        Args:
            key (str): 逻辑去重键.

        Returns:
            str | None: 已登记的 token；没有本地所有权记录时为 None.
        """
        tokens = getattr(self._local, "tokens", None)
        return None if tokens is None else tokens.get(key) or None

    def _forget(self, key: str, token: str, *, deleted: bool) -> None:
        """仅在 token 匹配或显式删除已解除歧义时移除本地所有权记录.

        Args:
            key (str): 逻辑去重键.
            token (str): 本次撤销的 token.
            deleted (bool): 是否实际删除了标记；成功删除可解除第二代造成的歧义.
        """
        tokens = getattr(self._local, "tokens", None)
        if tokens is not None:
            current = tokens.get(key)
            if current == token or (deleted and current == ""):
                tokens.pop(key, None)

    def _compare_delete(self, key: str, token: str) -> bool:
        """原子删除仍属于该 token 的标记.

        Args:
            key (str): 逻辑去重键.
            token (str): 预期标记值.

        Returns:
            bool: 实际删除返回 True；标记不存在或属于其他代际时返回 False.
        """
        evaluator = getattr(self._client, "eval", None)
        if not callable(evaluator):
            self._logger.warning("redis seen discard skipped: client does not provide atomic eval")
            return False
        return bool(evaluator(_COMPARE_DELETE_SCRIPT, 1, key, token, retry=False))

    def add_once(self, key: str, ttl: float, *, token: str | None = None) -> bool:
        """在去重窗口中登记键.

        Args:
            key (str): 逻辑去重键；`RdsClient` 会自动叠加 `key_prefix`.
            ttl (float): 去重窗口秒数，向上取整且至少 1 秒.
            token (str | None): 可选的所有权令牌；None 时生成 UUID4.
                需要跨线程或显式撤销时应由调用方保存并传给 `discard()`.

        Returns:
            bool: `True` 表示首次登记，可以继续处理；`False` 表示窗口内重复.

        Raises:
            ClientConfigError: 键、TTL 或 token 非法.
            ClientError: Redis 连接、超时或命令失败.
        """
        text = _validate_key(key)
        seconds = _validate_ttl(ttl)
        ownership = uuid.uuid4().hex if token is None else _validate_token(token)
        added = bool(self._client.set(text, ownership, expire=seconds, nx=True, retry=False))
        if added:
            self._remember(text, ownership)
        return added

    def discard(self, key: str, *, token: str | None = None) -> None:
        """删除去重标记，让业务处理失败的消息可以重新被消费.

        Args:
            key (str): 之前登记过的逻辑去重键.
            token (str | None): 可选的所有权令牌；None 时使用当前线程最近一次
                成功登记该键时保存的 token。没有所有权记录时跳过删除并记录原因.

        Returns:
            None: 键不存在、token 不匹配或无法安全撤销时保持幂等.

        Raises:
            ClientConfigError: 键或 token 非法.
            ClientError: Redis 连接、超时或命令失败.
        """
        text = _validate_key(key)
        ownership = self._owned_token(text) if token is None else _validate_token(token)
        if ownership is None:
            self._logger.warning("redis seen discard skipped: no ownership token for key")
            return
        deleted = self._compare_delete(text, ownership)
        self._forget(text, ownership, deleted=deleted)


class AsyncRedisSeenStore:
    """基于 Redis `SET NX EX` 的异步去重存储.

    结构上满足 `omniutils.client.rmq.reliability.AsyncSeenStore`；
    语义与 `RedisSeenStore` 一致，区别只在 `await` 驱动调用.
    所有权记录使用 `ContextVar`，避免同一事件循环中的并发任务互相覆盖 token.
    """

    def __init__(self, client: _AsyncSetClient) -> None:
        """初始化异步 Redis 去重存储.

        Args:
            client (_AsyncSetClient): 提供异步 `set` 的 Redis 客户端，
                通常是 `RdsAsyncClient`.

        Raises:
            ClientConfigError: 客户端缺少可调用的 `set`.
        """
        if not callable(getattr(client, "set", None)):
            raise ClientConfigError("AsyncRedisSeenStore requires a client with a callable set method")
        if not callable(getattr(client, "delete", None)):
            raise ClientConfigError("AsyncRedisSeenStore requires a client with a callable delete method")
        self._client = client
        self._tokens: contextvars.ContextVar[dict[str, str] | None] = contextvars.ContextVar(
            f"{__name__}.seen_tokens", default=None
        )
        self._logger = logging.getLogger(f"{__name__}.{type(self).__name__}")

    def _remember(self, key: str, token: str) -> None:
        """记录当前异步任务成功登记的 token.

        Args:
            key (str): 逻辑去重键.
            token (str): 本次登记的唯一令牌.
        """
        tokens = self._tokens.get() or {}
        existing = tokens.get(key)
        if existing is None and len(tokens) >= _MAX_LOCAL_OWNERS:
            # 正常成功处理不会调用 discard；本地所有权缓存必须有界，淘汰后隐式撤销安全跳过.
            oldest = next(iter(tokens))
            tokens = {name: value for name, value in tokens.items() if name != oldest}
        # 同一任务出现第二代会使旧的 discard(key) 无法判断归属，禁用隐式撤销.
        ambiguous = existing is not None and existing != token
        tokens = {**tokens, key: "" if ambiguous else token}
        self._tokens.set(tokens)

    def _owned_token(self, key: str) -> str | None:
        """返回当前异步任务对键记录的 token.

        Args:
            key (str): 逻辑去重键.

        Returns:
            str | None: 已登记的 token；没有本地所有权记录时为 None.
        """
        return (self._tokens.get() or {}).get(key) or None

    def _forget(self, key: str, token: str, *, deleted: bool) -> None:
        """仅在 token 匹配或显式删除已解除歧义时移除当前任务的所有权记录.

        Args:
            key (str): 逻辑去重键.
            token (str): 本次撤销的 token.
            deleted (bool): 是否实际删除了标记；成功删除可解除第二代造成的歧义.
        """
        tokens = self._tokens.get() or {}
        current = tokens.get(key)
        if current == token or (deleted and current == ""):
            self._tokens.set({name: value for name, value in tokens.items() if name != key})

    async def _compare_delete(self, key: str, token: str) -> bool:
        """原子删除仍属于该 token 的标记.

        Args:
            key (str): 逻辑去重键.
            token (str): 预期标记值.

        Returns:
            bool: 实际删除返回 True；标记不存在或属于其他代际时返回 False.
        """
        evaluator = getattr(self._client, "aeval", None)
        if not callable(evaluator):
            self._logger.warning("async redis seen discard skipped: client does not provide atomic aeval")
            return False
        return bool(await evaluator(_COMPARE_DELETE_SCRIPT, 1, key, token, retry=False))

    async def add_once(self, key: str, ttl: float, *, token: str | None = None) -> bool:
        """异步在去重窗口中登记键.

        Args:
            key (str): 逻辑去重键；`RdsAsyncClient` 会自动叠加 `key_prefix`.
            ttl (float): 去重窗口秒数，向上取整且至少 1 秒.
            token (str | None): 可选的所有权令牌；None 时生成 UUID4.

        Returns:
            bool: `True` 表示首次登记，可以继续处理；`False` 表示窗口内重复.

        Raises:
            ClientConfigError: 键、TTL 或 token 非法.
            ClientError: Redis 连接、超时或命令失败.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        text = _validate_key(key)
        seconds = _validate_ttl(ttl)
        ownership = uuid.uuid4().hex if token is None else _validate_token(token)
        added = bool(await self._client.set(text, ownership, expire=seconds, nx=True, retry=False))
        if added:
            self._remember(text, ownership)
        return added

    async def discard(self, key: str, *, token: str | None = None) -> None:
        """异步删除去重标记，让失败消息可以重新被消费.

        Args:
            key (str): 之前登记过的逻辑去重键.
            token (str | None): 可选的所有权令牌；None 时使用当前任务最近一次
                成功登记该键时保存的 token。没有所有权记录时跳过删除并记录原因.

        Returns:
            None: 键不存在、token 不匹配或无法安全撤销时保持幂等.

        Raises:
            ClientConfigError: 键或 token 非法.
            ClientError: Redis 连接、超时或命令失败.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        text = _validate_key(key)
        ownership = self._owned_token(text) if token is None else _validate_token(token)
        if ownership is None:
            self._logger.warning("async redis seen discard skipped: no ownership token for key")
            return
        deleted = await self._compare_delete(text, ownership)
        self._forget(text, ownership, deleted=deleted)


__all__ = ("AsyncRedisSeenStore", "RedisSeenStore")
