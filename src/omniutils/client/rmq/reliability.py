#!/usr/bin/python3

# @Author : 0xfe
# @File   : reliability.py
# @Time   : 2026/12/05

"""RMQ 消息可靠性：幂等去重与延迟重试拓扑.

组成：

- `SeenStore` / `AsyncSeenStore`：去重存储协议.
- `MemorySeenStore`：进程内 TTLCache + 锁，测试与小规模单实例使用.
- `IdempotentHandler` / `AsyncIdempotentHandler`：在业务 handler 前做去重.
- `RetryTopology` / `AsyncRetryTopology`：声明主队列、TTL+DLX 重试队列与死信队列，
  并按自定义头或 `x-death` 累计重试次数.

语义边界：这是“至少一次 + 去重窗口”，不是 exactly-once.
去重标记在 handler 之前写入；若进程在写入后、处理完成前崩溃，
该消息在 TTL 窗口内会被跳过，业务必须接受这个权衡.
handler 抛出异常时会撤销本次标记，让重投可以再次执行；
撤销失败只记录日志，不会覆盖原始业务异常.
依赖方向：本模块只依赖 `client.errors` / `client.meta` / `rmq.meta` 与 `infra.cache`；
Redis 去重适配器放在 `client.rds.reliability`，本模块不导入 Redis.
"""

from __future__ import annotations

import contextvars
import hashlib
import inspect
import logging
import math
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from threading import Lock
from typing import Any, Literal, Protocol, cast

from omniutils.client.errors import ClientConfigError, ClientOperationError
from omniutils.client.meta import require_bool, require_int, require_number, require_text
from omniutils.client.rmq.meta import RmqMessage
from omniutils.infra.cache import TTLCache
from omniutils.utils.callables import is_await_fun

_MAX_SEEN_TTL_SECONDS = 30 * 86_400
_MAX_SEEN_KEY_LENGTH = 512
_MAX_SEEN_ENTRIES = 1_000_000
_MAX_SEEN_OWNERS = 1024
_MAX_QUEUE_NAME_BYTES = 255
_MAX_RETRY_HEADER_LENGTH = 128
_MAX_RETRY_HEADER_BYTES = 255
_MAX_RETRIES = 100
_MAX_RETRY_DELAY_SECONDS = 86_400.0

logger = logging.getLogger(__name__)


class SeenStore(Protocol):
    """同步去重存储协议.

    实现必须原子地完成“检查并登记”：并发调用同一 `key` 时只有一个调用返回 `True`.
    `discard` 只能撤销当前调用自己的登记；无法区分代际时应跳过删除，
    不能无条件按 key 删除其它调用刚写入的新标记.
    """

    def add_once(self, key: str, ttl: float) -> bool:
        """在去重窗口中登记键.

        Args:
            key (str): 去重键；同一消息在窗口内必须得到完全相同的键.
            ttl (float): 去重窗口秒数，必须 `> 0`.

        Returns:
            bool: `True` 表示首次出现；`False` 表示窗口内已出现过.
        """
        ...

    def discard(self, key: str) -> None:
        """撤销一次登记，让失败消息可以重新处理.

        Args:
            key (str): 之前传给 `add_once` 的去重键.

        Returns:
            None: 键不存在时保持幂等.
        """
        ...


class AsyncSeenStore(Protocol):
    """异步去重存储协议，语义与 `SeenStore` 一致."""

    async def add_once(self, key: str, ttl: float) -> bool:
        """异步在去重窗口中登记键.

        Args:
            key (str): 去重键.
            ttl (float): 去重窗口秒数，必须 `> 0`.

        Returns:
            bool: `True` 表示首次出现；`False` 表示窗口内已出现过.
        """
        ...

    async def discard(self, key: str) -> None:
        """异步撤销一次登记，让失败消息可以重新处理.

        Args:
            key (str): 之前传给 `add_once` 的去重键.

        Returns:
            None: 键不存在时保持幂等.
        """
        ...


def _validate_seen_key(key: str) -> str:
    """校验去重键并限制长度.

    Args:
        key (str): 业务去重键.

    Returns:
        str: 原键.

    Raises:
        ClientConfigError: 键为空、含控制字符或超过 512 字符.
    """
    text = require_text(key, "seen store key")
    if len(text) > _MAX_SEEN_KEY_LENGTH:
        raise ClientConfigError(f"seen store key must be at most {_MAX_SEEN_KEY_LENGTH} characters")
    return text


def _key_digest(key: str) -> str:
    """返回去重键的短摘要，用于日志与异常文本而不暴露原文.

    Args:
        key (str): 去重键.

    Returns:
        str: 前 16 位十六进制 SHA-256 摘要.

    设计逻辑：去重键常由 message_id、邮箱、手机号或租户 ID 构成，
    原文进入日志会造成 PII 泄漏；截断到 64 bit 足以在同一排障窗口内关联消息.
    """
    return hashlib.sha256(key.encode("utf-8", "replace")).hexdigest()[:16]


def _safe_seen_key(key: str, where: str) -> str | None:
    """校验去重键；键不可用时告警并降级为不去重.

    Args:
        key (str): 从消息提取的去重键.
        where (str): 调用方名称，用于日志定位.

    Returns:
        str | None: 合法键；不可用时为 None，调用方应直接执行业务 handler.

    设计逻辑：键来自消息内容，可能是外部写入的 `message_id` 或业务唯一键；
    超长/含控制字符时若直接抛错，consumer 默认 `nack(requeue=True)` 会无限重投
    同一条消息且 `max_retries` 不生效. 去重不可用不应阻断业务，
    因此降级为直接处理，并用摘要记录一次告警，避免原始键进入日志.
    """
    try:
        return _validate_seen_key(key)
    except ClientConfigError as err:
        logger.warning(
            "%s: unusable dedup key (digest=%s); processing without idempotency: %s",
            where,
            _key_digest(str(key)),
            err,
        )
        return None


def _validate_seen_ttl(ttl: float) -> float:
    """校验去重窗口秒数.

    Args:
        ttl (float): 去重窗口秒数.

    Returns:
        float: 原值.

    Raises:
        ClientConfigError: 非有限值、`<= 0` 或超过 30 天.
    """
    return require_number(ttl, "seen store ttl", minimum=0, exclusive_min=True, maximum=_MAX_SEEN_TTL_SECONDS)


def _discard_seen(store: SeenStore, key: str) -> None:
    """在业务失败后撤销去重标记，不覆盖原始业务异常.

    Args:
        store (SeenStore): 去重存储.
        key (str): 已登记的去重键.

    Returns:
        None: 撤销失败只记录日志，由调用方继续抛出原始异常.

    设计逻辑：清理失败说明存储不可用，此时无法保证重投一定可处理；
    记录异常类型而不记录键，避免消息标识进入日志.
    """
    try:
        store.discard(key)
    except Exception as err:  # noqa: BLE001 - 清理失败不能覆盖原始业务异常
        logger.warning(
            "failed to discard seen marker after handler error: %s",
            type(err).__name__,
        )
    except BaseException:  # noqa: BLE001 - 原始异常仍在传播，清理中断不能覆盖它
        return


async def _discard_seen_async(store: SeenStore | AsyncSeenStore, key: str) -> None:
    """异步撤销去重标记，兼容同步与异步存储实现.

    Args:
        store (SeenStore | AsyncSeenStore): 去重存储.
        key (str): 已登记的去重键.

    Returns:
        None: 撤销失败只记录日志.

    Raises:
        asyncio.CancelledError: 清理过程中被取消，原样传播.

    设计逻辑：普通异常不覆盖调用方正在传播的业务异常；
    但取消必须继续向上传播，否则任务会以“业务失败”而不是“已取消”结束，
    关停逻辑无法区分“处理失败”和“已被取消”.
    """
    try:
        outcome = store.discard(key)
        if inspect.isawaitable(outcome):
            await cast("Awaitable[None]", outcome)
    except Exception as err:  # noqa: BLE001 - 清理失败不能覆盖原始业务异常
        logger.warning(
            "failed to discard seen marker after handler error: %s",
            type(err).__name__,
        )


class MemorySeenStore:
    """进程内去重存储，使用 `TTLCache` 与一把锁.

    每个条目记录自己的过期时刻，因此支持逐次调用不同的 TTL；
    `TTLCache` 只负责容量上限与 LRU 淘汰，过期判断在锁内惰性完成.
    容量有上限：过期条目在未被访问前仍占槽位，最坏情况占满 `maxsize` 后被 LRU 淘汰，
    不会无界增长.

    线程安全：检查与登记在同一把锁内完成，多个线程同时登记同一键只有一个返回 `True`.
    撤销按当前线程/异步任务保存的 token 与缓存值原子比较，迟到清理不会删除下一代标记.
    异步处理器可以直接复用本类：临界区只有字典操作与时钟读取，不会阻塞事件循环.
    时钟默认使用 `time.monotonic`，测试可注入假时钟以避免 sleep.
    """

    def __init__(
        self,
        *,
        maxsize: int = 100_000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """初始化内存去重存储.

        Args:
            maxsize (int, optional): 条目上限，默认 100000，最大 1000000.
            clock (Callable[[], float] | None, optional): 返回单调秒的时钟；
                `None` 使用 `time.monotonic`.

        Raises:
            ClientConfigError: `maxsize` 非正整数或超上限，或 `clock` 不可调用.
        """
        self._cache: TTLCache = TTLCache(
            require_int(maxsize, "MemorySeenStore.maxsize", minimum=1, maximum=_MAX_SEEN_ENTRIES),
            ttl=None,
        )
        if clock is not None and not callable(clock):
            raise ClientConfigError("MemorySeenStore.clock must be callable")
        self._clock: Callable[[], float] = time.monotonic if clock is None else clock
        self._lock = Lock()
        self._owners: contextvars.ContextVar[dict[str, str] | None] = contextvars.ContextVar(
            f"{__name__}.memory_seen_owners", default=None
        )

    def _remember(self, key: str, token: str) -> None:
        """记录当前线程或异步任务成功登记的 token.

        Args:
            key (str): 去重键.
            token (str): 本次登记的唯一令牌.
        """
        owners = self._owners.get() or {}
        existing = owners.get(key)
        if existing is None and len(owners) >= _MAX_SEEN_OWNERS:
            # 正常成功处理不会调用 discard；所有权记录必须有界，淘汰后隐式撤销安全跳过.
            oldest = next(iter(owners))
            owners = {name: value for name, value in owners.items() if name != oldest}
        # 同一上下文出现第二代会使 discard(key) 无法判断归属，禁用隐式撤销.
        ambiguous = existing is not None and existing != token
        self._owners.set({**owners, key: "" if ambiguous else token})

    def _owned_token(self, key: str) -> str | None:
        """返回当前线程或异步任务对键记录的 token.

        Args:
            key (str): 去重键.

        Returns:
            str | None: 已登记的 token；没有记录或归属存在歧义时为 None.
        """
        return (self._owners.get() or {}).get(key) or None

    def _forget(self, key: str, token: str) -> None:
        """移除已匹配的所有权记录.

        Args:
            key (str): 去重键.
            token (str): 本次撤销的 token.
        """
        owners = self._owners.get() or {}
        if owners.get(key) == token:
            self._owners.set({name: value for name, value in owners.items() if name != key})

    def add_once(self, key: str, ttl: float) -> bool:
        """在去重窗口中登记键.

        Args:
            key (str): 去重键.
            ttl (float): 去重窗口秒数，必须 `> 0` 且不超过 30 天.

        Returns:
            bool: `True` 表示首次登记；`False` 表示窗口内已存在且未过期.

        Raises:
            ClientConfigError: 键或 TTL 非法.
        """
        text = _validate_seen_key(key)
        seconds = _validate_seen_ttl(ttl)
        now = self._clock()
        with self._lock:
            hit, stored = self._cache.get(text)
            if hit:
                _token, deadline = cast("tuple[str, float]", stored)
                if deadline > now:
                    return False
            token = uuid.uuid4().hex
            self._cache.set(text, (token, now + seconds))
            self._remember(text, token)
            return True

    def discard(self, key: str) -> None:
        """移除去重标记，供业务处理失败后允许重投再次执行.

        Args:
            key (str): 之前登记过的去重键.

        Returns:
            None: 键不存在时保持幂等.

        Raises:
            ClientConfigError: 键非法.
        """
        text = _validate_seen_key(key)
        token = self._owned_token(text)
        if token is None:
            logger.warning("memory seen discard skipped: no unambiguous ownership token for key")
            return
        with self._lock:
            hit, stored = self._cache.get(text)
            current = cast("tuple[str, float]", stored)[0] if hit else None
            deleted = current == token
            if deleted:
                self._cache.delete(text)
        self._forget(text, token)


class DuplicateMessageError(ClientOperationError):
    """重复消息且策略为 `raise` 时抛出.

    继承 `ClientOperationError`，调用方捕获 `ClientError` 即可覆盖；
    单独的类型让上层能把“重复消息”与真实处理失败分开记录.
    设计逻辑：抛出而不是静默跳过，适用于需要统计重复量或触发告警的场景；
    配合 `requeue_on_error=False` 或死信队列使用，避免重复消息被持续重投.
    """


class IdempotentHandler:
    """同步幂等包装器：在业务 handler 之前做去重.

    `key` 返回 `None` 时不参与去重，直接执行 handler；
    返回字符串时，首次出现执行 handler，窗口内重复按 `on_duplicate` 处理：

    - `"ack"`（默认）：直接返回 `None`，配合 `RmqClient.consume` 的正常返回即确认，
      不会重复处理；
    - `"raise"`：抛出 `DuplicateMessageError`，调用方需要把消费端配置为
      `requeue_on_error=False` 或挂死信队列，否则重复消息会被反复重投.

    语义是“至少一次 + 去重窗口”，不是 exactly-once；
    标记先于处理写入，崩溃窗口内可能跳过尚未处理的消息.
    """

    def __init__(
        self,
        handler: Callable[[RmqMessage], Any],
        *,
        key: Callable[[RmqMessage], str | None],
        store: SeenStore,
        ttl: float,
        on_duplicate: Literal["ack", "raise"] = "ack",
    ) -> None:
        """初始化同步幂等包装器.

        Args:
            handler (Callable[[RmqMessage], Any]): 业务处理函数；必须是同步函数，
                协程 handler 请使用 `AsyncIdempotentHandler`.
            key (Callable[[RmqMessage], str | None]): 从消息提取去重键；返回 `None`
                表示该消息不参与去重.
            store (SeenStore): 去重存储，例如 `MemorySeenStore` 或 `RedisSeenStore`.
            ttl (float): 去重窗口秒数，必须 `> 0` 且不超过 30 天.
            on_duplicate (Literal["ack", "raise"], optional): 重复消息策略，默认 `"ack"`.

        Raises:
            ClientConfigError: handler/key 不可调用、store 缺少 `add_once`、
                TTL 非法或策略未知.
        """
        if not callable(handler):
            raise ClientConfigError("IdempotentHandler.handler must be callable")
        if is_await_fun(handler):
            # 同步包装器无法 await：协程体的异常会在包装器返回之后才出现，
            # 届时去重标记已无法撤销，重投消息会被静默当作重复而 ack 掉.
            raise ClientConfigError(
                "IdempotentHandler handler must be synchronous; use AsyncIdempotentHandler for coroutine handlers"
            )
        if not callable(key):
            raise ClientConfigError("IdempotentHandler.key must be callable")
        if not callable(getattr(store, "add_once", None)):
            raise ClientConfigError("IdempotentHandler.store must provide add_once")
        if not callable(getattr(store, "discard", None)):
            raise ClientConfigError("IdempotentHandler.store must provide discard")
        if on_duplicate not in ("ack", "raise"):
            raise ClientConfigError(f"IdempotentHandler.on_duplicate must be 'ack' or 'raise'; got {on_duplicate!r}")
        self._handler = handler
        self._key = key
        self._store = store
        self._ttl = _validate_seen_ttl(ttl)
        self._on_duplicate: Literal["ack", "raise"] = on_duplicate

    def __call__(self, message: RmqMessage) -> Any:
        """处理一条消息，重复时按策略跳过或抛错.

        Args:
            message (RmqMessage): 消费到的消息.

        Returns:
            Any: 业务 handler 的返回值；重复且策略为 `"ack"` 时返回 `None`.

        Raises:
            DuplicateMessageError: 重复且策略为 `"raise"`（消息里只有键摘要）.
            ClientError: 去重存储失败，或 handler 自身抛出的客户端异常.

        设计逻辑：去重键由消息内容派生，可能超长或含控制字符；
        这类键无法安全用于存储时降级为直接处理（见 `_safe_seen_key`），
        避免 consumer 对同一条消息无限重投.
        """
        dedup_key = self._key(message)
        if dedup_key is None:
            return self._handler(message)
        text = _safe_seen_key(dedup_key, "IdempotentHandler")
        if text is None:
            return self._handler(message)
        if not self._store.add_once(text, self._ttl):
            if self._on_duplicate == "raise":
                raise DuplicateMessageError(f"duplicate message within ttl: key_digest={_key_digest(text)}")
            return None
        try:
            result = self._handler(message)
        except BaseException:
            _discard_seen(self._store, text)
            raise
        if inspect.isawaitable(result):
            # 普通函数也可能返回 awaitable：同步执行到这里就会把未等待的对象交出去，
            # 协程体的异常发生在包装器返回之后，去重标记无法撤销.
            # 发现后立即撤销标记并报配置错误，避免重投被误判为重复而静默 ack.
            _discard_seen(self._store, text)
            if inspect.iscoroutine(result):
                result.close()
            raise ClientConfigError("IdempotentHandler handler returned an awaitable; use AsyncIdempotentHandler")
        return result


class AsyncIdempotentHandler:
    """异步幂等包装器：在业务 handler 之前做去重.

    `store` 可以是同步的 `SeenStore`（例如 `MemorySeenStore`），也可以是
    异步的 `AsyncSeenStore`（例如 `AsyncRedisSeenStore`）；处理器会检测返回值
    是否为 awaitable. 同步存储的临界区必须很短，否则会阻塞事件循环.
    handler 可以是协程函数，也可以是返回 awaitable 的普通函数.
    重复语义与 `IdempotentHandler` 一致.
    """

    def __init__(
        self,
        handler: Callable[[RmqMessage], Any],
        *,
        key: Callable[[RmqMessage], str | None],
        store: SeenStore | AsyncSeenStore,
        ttl: float,
        on_duplicate: Literal["ack", "raise"] = "ack",
    ) -> None:
        """初始化异步幂等包装器.

        Args:
            handler (Callable[[RmqMessage], Any]): 业务处理函数；可为协程函数，
                也可返回 awaitable.
            key (Callable[[RmqMessage], str | None]): 从消息提取去重键；返回 `None`
                表示该消息不参与去重.
            store (SeenStore | AsyncSeenStore): 同步或异步去重存储.
            ttl (float): 去重窗口秒数，必须 `> 0` 且不超过 30 天.
            on_duplicate (Literal["ack", "raise"], optional): 重复消息策略，默认 `"ack"`.

        Raises:
            ClientConfigError: handler/key 不可调用、store 缺少 `add_once`、
                TTL 非法或策略未知.
        """
        if not callable(handler):
            raise ClientConfigError("AsyncIdempotentHandler.handler must be callable")
        if not callable(key):
            raise ClientConfigError("AsyncIdempotentHandler.key must be callable")
        if not callable(getattr(store, "add_once", None)):
            raise ClientConfigError("AsyncIdempotentHandler.store must provide add_once")
        if not callable(getattr(store, "discard", None)):
            raise ClientConfigError("AsyncIdempotentHandler.store must provide discard")
        if on_duplicate not in ("ack", "raise"):
            raise ClientConfigError(
                f"AsyncIdempotentHandler.on_duplicate must be 'ack' or 'raise'; got {on_duplicate!r}"
            )
        self._handler = handler
        self._key = key
        self._store = store
        self._ttl = _validate_seen_ttl(ttl)
        self._on_duplicate: Literal["ack", "raise"] = on_duplicate

    async def __call__(self, message: RmqMessage) -> Any:
        """异步处理一条消息，重复时按策略跳过或抛错.

        Args:
            message (RmqMessage): 消费到的消息.

        Returns:
            Any: 业务 handler 的返回值；重复且策略为 `"ack"` 时返回 `None`.

        Raises:
            DuplicateMessageError: 重复且策略为 `"raise"`（消息里只有键摘要）.
            ClientError: 去重存储失败，或 handler 自身抛出的客户端异常.
            asyncio.CancelledError: 调用方取消，原样传播（包括清理阶段）.

        设计逻辑：`add_once` 失败时无法判断标记是否已写入，因此不撤销标记，
        避免删除其它调用持有的旧标记；只有确认首次登记成功后才在 handler 失败时清理.
        """
        dedup_key = self._key(message)
        if dedup_key is None:
            return await self._invoke(message)
        text = _safe_seen_key(dedup_key, "AsyncIdempotentHandler")
        if text is None:
            return await self._invoke(message)
        outcome = self._store.add_once(text, self._ttl)
        # add_once 失败时结果不确定：可能已写入，也可能键早已存在.
        # 此时绝不能 discard，否则会删除其它并发/先前调用持有的标记并绕过幂等窗口.
        first = bool(await cast("Awaitable[bool]", outcome)) if inspect.isawaitable(outcome) else bool(outcome)
        if not first:
            if self._on_duplicate == "raise":
                raise DuplicateMessageError(f"duplicate message within ttl: key_digest={_key_digest(text)}")
            return None
        try:
            return await self._invoke(message)
        except BaseException:
            await _discard_seen_async(self._store, text)
            raise

    async def _invoke(self, message: RmqMessage) -> Any:
        """调用 handler；返回 awaitable 时等待，否则原样返回."""
        result = self._handler(message)
        if inspect.isawaitable(result):
            return await result
        return result


class _SyncRmqClient(Protocol):
    """重试拓扑依赖的最小同步客户端接口.

    只要求声明队列与发布，便于测试注入假客户端；生产环境通常传 `RmqClient`.
    """

    def declare_queue(
        self,
        name: str = "",
        *,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Mapping[str, Any] | None = None,
        retry: bool | None = True,
    ) -> str:
        """声明队列并返回实际队列名."""
        ...

    def publish(  # noqa: PLR0913 - 协议需要与 `RmqClient.publish` 保持同形
        self,
        body: bytes | str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
        headers: Mapping[str, Any] | None = None,
        persistent: bool = True,
        content_type: str = "application/octet-stream",
        message_id: str | None = None,
        correlation_id: str | None = None,
        reply_to: str | None = None,
        mandatory: bool = True,
        retry: bool | None = None,
        amqp_properties: Mapping[str, Any] | None = None,
    ) -> None:
        """发布一条消息."""
        ...


class _AsyncRmqClient(Protocol):
    """重试拓扑依赖的最小异步客户端接口，语义与同步版本一致."""

    async def declare_queue(
        self,
        name: str = "",
        *,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Mapping[str, Any] | None = None,
        retry: bool | None = True,
    ) -> str:
        """异步声明队列并返回实际队列名."""
        ...

    async def publish(  # noqa: PLR0913 - 协议需要与 `RmqAsyncClient.publish` 保持同形
        self,
        body: bytes | str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
        headers: Mapping[str, Any] | None = None,
        persistent: bool = True,
        content_type: str = "application/octet-stream",
        message_id: str | None = None,
        correlation_id: str | None = None,
        reply_to: str | None = None,
        mandatory: bool = True,
        retry: bool | None = None,
        amqp_properties: Mapping[str, Any] | None = None,
    ) -> None:
        """异步发布一条消息."""
        ...


def _validate_queue_name(name: str, where: str) -> str:
    """校验 AMQP 队列名.

    Args:
        name (str): 队列名.
        where (str): 报错位置.

    Returns:
        str: 原队列名.

    Raises:
        ClientConfigError: 为空、含控制字符或 UTF-8 字节数超过 255.
    """
    text = require_text(name, where)
    # AMQP shortstr 的上限按 UTF-8 字节计；按字符数校验会放过
    # 多字节名称，直到 broker 或客户端其余入口才报错.
    if len(text.encode("utf-8")) > _MAX_QUEUE_NAME_BYTES:
        raise ClientConfigError(f"{where} must be at most {_MAX_QUEUE_NAME_BYTES} UTF-8 bytes")
    return text


def _validate_retry_header(header: str) -> str:
    """校验自定义重试计数头名称.

    Args:
        header (str): 头名称.

    Returns:
        str: 原头名称.

    Raises:
        ClientConfigError: 为空、含控制字符、过长，或与保留的 `x-death` 冲突.
    """
    text = require_text(header, "retry_header")
    if len(text) > _MAX_RETRY_HEADER_LENGTH:
        raise ClientConfigError(f"retry_header must be at most {_MAX_RETRY_HEADER_LENGTH} characters")
    # 头名称同样按 AMQP shortstr 编码，多字节字符必须再按字节数守住上限.
    if len(text.encode("utf-8")) > _MAX_RETRY_HEADER_BYTES:
        raise ClientConfigError(f"retry_header must be at most {_MAX_RETRY_HEADER_BYTES} UTF-8 bytes")
    if text == "x-death":
        raise ClientConfigError("retry_header cannot reuse the broker-managed x-death header")
    return text


def _x_death_attempts(headers: Mapping[str, Any]) -> int:
    """从 broker 的 `x-death` 头累计重试次数.

    RabbitMQ 会为每次死信附加一条 `x-death` 记录，其中 `count` 表示该原因下
    累计次数；这里对所有格式正确的记录求和. 格式错误的记录被忽略，
    避免一条畸形消息阻断整个重试流程.

    Args:
        headers (Mapping[str, Any]): 消息头.

    Returns:
        int: 累计次数；没有有效记录时为 0.
    """
    raw = headers.get("x-death")
    if not isinstance(raw, (list, tuple)):
        return 0
    total = 0
    for entry in raw:
        if not isinstance(entry, Mapping):
            continue
        count = entry.get("count")
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            continue
        total += count
    return total


class _RetryTopologyBase:
    """同步与异步重试拓扑共享的校验、队列参数与重试计数."""

    def __init__(
        self,
        *,
        queue: str,
        retry_queue: str | None,
        dead_letter_queue: str | None,
        retry_delay: float,
        max_retries: int,
        retry_header: str,
        durable: bool,
    ) -> None:
        """校验并保存拓扑参数.

        Args:
            queue (str): 主队列名.
            retry_queue (str | None): 重试队列名；`None` 时生成 `{queue}.retry`.
            dead_letter_queue (str | None): 死信队列名；`None` 时生成 `{queue}.dlq`.
            retry_delay (float): 复投延迟秒数，必须 `> 0` 且不超过 1 天.
            max_retries (int): 最大重试次数，`0` 表示首次失败直接进死信，最大 100.
            retry_header (str): 自定义重试计数字段名.
            durable (bool): 声明队列时是否持久化.

        Raises:
            ClientConfigError: 参数非法或三个队列名重复.
        """
        main = _validate_queue_name(queue, "queue")
        retry = _validate_queue_name(
            f"{main}.retry" if retry_queue is None else retry_queue,
            "retry_queue",
        )
        dead = _validate_queue_name(
            f"{main}.dlq" if dead_letter_queue is None else dead_letter_queue,
            "dead_letter_queue",
        )
        if main in (retry, dead) or retry == dead:
            raise ClientConfigError("queue, retry_queue and dead_letter_queue must be distinct")
        delay = require_number(
            retry_delay,
            "retry_delay",
            minimum=0,
            exclusive_min=True,
            maximum=_MAX_RETRY_DELAY_SECONDS,
        )
        self._queue = main
        self._retry_queue = retry
        self._dead_letter_queue = dead
        self._retry_ttl_ms = max(1, math.ceil(delay * 1000))
        self._max_retries = require_int(max_retries, "max_retries", minimum=0, maximum=_MAX_RETRIES)
        self._retry_header = _validate_retry_header(retry_header)
        self._durable = require_bool(durable, "durable")

    @property
    def queue(self) -> str:
        """主队列名."""
        return self._queue

    @property
    def retry_queue(self) -> str:
        """重试队列名."""
        return self._retry_queue

    @property
    def dead_letter_queue(self) -> str:
        """死信队列名."""
        return self._dead_letter_queue

    @property
    def max_retries(self) -> int:
        """最大重试次数."""
        return self._max_retries

    def _main_arguments(self) -> dict[str, Any]:
        """主队列参数：消费端 nack 不重投时进入死信队列."""
        return {
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": self._dead_letter_queue,
        }

    def _retry_arguments(self) -> dict[str, Any]:
        """重试队列参数：消息过期后经默认交换机回到主队列."""
        return {
            "x-message-ttl": self._retry_ttl_ms,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": self._queue,
        }

    def _build_retry_publish(self, message: RmqMessage) -> tuple[dict[str, Any], bool]:
        """计算本次复投的目标与头信息.

        Args:
            message (RmqMessage): 原始消息.

        Returns:
            tuple[dict[str, Any], bool]: 更新后的头信息，以及是否应进入死信队列.

        Raises:
            ClientConfigError: 消息类型错误.
        """
        self._require_message(message)
        headers = dict(message.headers)
        attempts = self._attempts(headers)
        next_attempts = attempts + 1
        headers[self._retry_header] = next_attempts
        return headers, next_attempts > self._max_retries

    def _attempts(self, headers: Mapping[str, Any]) -> int:
        """读取已重试次数；自定义头优先于 `x-death`.

        Args:
            headers (Mapping[str, Any]): 消息头.

        Returns:
            int: 已重试次数；自定义头缺失时回退到 `x-death`.

        设计逻辑：自定义头由外部生产者写入，可能是 shortstr、浮点或负数；
        畸形值按 0 处理并告警，让消息按正常重试流程走完并最终进入死信，
        而不是在 `publish_retry()` 里抛配置错误——consumer 默认
        `nack(requeue=True)` 会把同一条消息无限热重投.
        """
        value = headers.get(self._retry_header)
        if value is None:
            return _x_death_attempts(headers)
        attempts: int | None
        if isinstance(value, bool):
            attempts = None
        elif isinstance(value, int):
            attempts = value if value >= 0 else None
        elif isinstance(value, (str, bytes)):
            try:
                parsed = int(value)
            except ValueError:
                attempts = None
            else:
                attempts = parsed if parsed >= 0 else None
        else:
            attempts = None
        if attempts is None:
            logger.warning(
                "ignoring malformed retry header %r (type=%s); restarting the retry count",
                self._retry_header,
                type(value).__name__,
            )
            return 0
        return attempts

    @staticmethod
    def _require_message(message: RmqMessage) -> None:
        """校验入参确实是 `RmqMessage`."""
        if not isinstance(message, RmqMessage):
            raise ClientConfigError(f"expected RmqMessage; got {type(message).__name__}")


class RetryTopology(_RetryTopologyBase):
    """同步重试拓扑：主队列 + TTL/DLX 重试队列 + 死信队列.

    拓扑使用默认交换机，队列名即路由键：

    - 重试队列设置 `x-message-ttl` 与 DLX，消息过期后自动回到主队列；
    - 主队列设置 DLX 指向死信队列，`nack(requeue=False)` 的毒消息进入死信；
    - 死信队列不设置 TTL，保留消息等待人工处理.

    调用 `declare()` 前不会产生任何 I/O；已存在但参数不同的队列会被 broker 拒绝，
    因此部署时必须保证拓扑参数一致.
    组合方式：消费失败时调用 `publish_retry()` 后正常返回，让客户端 ack 原消息；
    返回 `False` 表示已进入死信队列，可额外告警.
    """

    def __init__(
        self,
        client: _SyncRmqClient,
        *,
        queue: str,
        retry_queue: str | None = None,
        dead_letter_queue: str | None = None,
        retry_delay: float = 5.0,
        max_retries: int = 5,
        retry_header: str = "x-retries",
        durable: bool = True,
    ) -> None:
        """初始化同步重试拓扑.

        Args:
            client (_SyncRmqClient): 提供 `declare_queue` / `publish` 的同步客户端，
                通常是 `RmqClient`.
            queue (str): 主队列名.
            retry_queue (str | None, optional): 重试队列名；默认 `{queue}.retry`.
            dead_letter_queue (str | None, optional): 死信队列名；默认 `{queue}.dlq`.
            retry_delay (float, optional): 复投延迟秒数，默认 5，最大 1 天.
            max_retries (int, optional): 最大重试次数，默认 5，最大 100.
            retry_header (str, optional): 自定义重试计数头，默认 `x-retries`.
            durable (bool, optional): 是否声明持久化队列，默认 `True`.

        Raises:
            ClientConfigError: 客户端接口缺失或拓扑参数非法.
        """
        if not callable(getattr(client, "declare_queue", None)) or not callable(getattr(client, "publish", None)):
            raise ClientConfigError("RetryTopology requires a client with declare_queue and publish")
        self._client = client
        super().__init__(
            queue=queue,
            retry_queue=retry_queue,
            dead_letter_queue=dead_letter_queue,
            retry_delay=retry_delay,
            max_retries=max_retries,
            retry_header=retry_header,
            durable=durable,
        )

    def declare(self) -> None:
        """声明主队列、重试队列与死信队列.

        Raises:
            ClientError: 连接失败或 broker 拒绝声明.
        """
        self._client.declare_queue(self._queue, durable=self._durable, arguments=self._main_arguments())
        self._client.declare_queue(self._retry_queue, durable=self._durable, arguments=self._retry_arguments())
        self._client.declare_queue(self._dead_letter_queue, durable=self._durable)

    def publish_retry(self, message: RmqMessage) -> bool:
        """把消息投递到重试队列；次数超限时改投死信队列.

        Args:
            message (RmqMessage): 处理失败的消息；使用其 `body` 与 `headers`.

        Returns:
            bool: `True` 表示已投递到重试队列；`False` 表示已投递到死信队列.

        Raises:
            ClientConfigError: 消息类型错误.
            ClientError: 发布失败.

        设计逻辑：发布使用默认交换机，路由键为拓扑持有的队列名；
        重试次数写入自定义头，下一轮优先读取该头，缺失时回退到 `x-death`.
        消息的持久化模式与其余 AMQP 属性（优先级、per-message TTL、
        content_encoding 等）按原样透传，避免复投改变下游语义.
        """
        headers, dead = self._build_retry_publish(message)
        target = self._dead_letter_queue if dead else self._retry_queue
        self._client.publish(
            message.body,
            exchange="",
            routing_key=target,
            headers=headers,
            persistent=message.persistent,
            content_type=message.content_type or "application/octet-stream",
            message_id=message.message_id or None,
            correlation_id=message.correlation_id or None,
            reply_to=message.reply_to or None,
            amqp_properties=dict(message.amqp_properties) or None,
            mandatory=True,
        )
        return not dead

    def publish_dead(self, message: RmqMessage) -> None:
        """把消息直接投递到死信队列，不增加重试次数.

        Args:
            message (RmqMessage): 待进入死信队列的消息.

        Raises:
            ClientConfigError: 消息类型错误.
            ClientError: 发布失败.
        """
        self._require_message(message)
        self._client.publish(
            message.body,
            exchange="",
            routing_key=self._dead_letter_queue,
            headers=dict(message.headers),
            persistent=message.persistent,
            content_type=message.content_type or "application/octet-stream",
            message_id=message.message_id or None,
            correlation_id=message.correlation_id or None,
            reply_to=message.reply_to or None,
            amqp_properties=dict(message.amqp_properties) or None,
            mandatory=True,
        )


class AsyncRetryTopology(_RetryTopologyBase):
    """异步重试拓扑，队列参数与重试语义与 `RetryTopology` 完全一致."""

    def __init__(
        self,
        client: _AsyncRmqClient,
        *,
        queue: str,
        retry_queue: str | None = None,
        dead_letter_queue: str | None = None,
        retry_delay: float = 5.0,
        max_retries: int = 5,
        retry_header: str = "x-retries",
        durable: bool = True,
    ) -> None:
        """初始化异步重试拓扑.

        Args:
            client (_AsyncRmqClient): 提供异步 `declare_queue` / `publish` 的客户端，
                通常是 `RmqAsyncClient`.
            queue (str): 主队列名.
            retry_queue (str | None, optional): 重试队列名；默认 `{queue}.retry`.
            dead_letter_queue (str | None, optional): 死信队列名；默认 `{queue}.dlq`.
            retry_delay (float, optional): 复投延迟秒数，默认 5，最大 1 天.
            max_retries (int, optional): 最大重试次数，默认 5，最大 100.
            retry_header (str, optional): 自定义重试计数头，默认 `x-retries`.
            durable (bool, optional): 是否声明持久化队列，默认 `True`.

        Raises:
            ClientConfigError: 客户端接口缺失或拓扑参数非法.
        """
        if not callable(getattr(client, "declare_queue", None)) or not callable(getattr(client, "publish", None)):
            raise ClientConfigError("AsyncRetryTopology requires a client with declare_queue and publish")
        self._client = client
        super().__init__(
            queue=queue,
            retry_queue=retry_queue,
            dead_letter_queue=dead_letter_queue,
            retry_delay=retry_delay,
            max_retries=max_retries,
            retry_header=retry_header,
            durable=durable,
        )

    async def declare(self) -> None:
        """异步声明主队列、重试队列与死信队列.

        Raises:
            ClientError: 连接失败或 broker 拒绝声明.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        await self._client.declare_queue(self._queue, durable=self._durable, arguments=self._main_arguments())
        await self._client.declare_queue(
            self._retry_queue,
            durable=self._durable,
            arguments=self._retry_arguments(),
        )
        await self._client.declare_queue(self._dead_letter_queue, durable=self._durable)

    async def publish_retry(self, message: RmqMessage) -> bool:
        """异步把消息投递到重试队列；次数超限时改投死信队列.

        Args:
            message (RmqMessage): 处理失败的消息.

        Returns:
            bool: `True` 表示已投递到重试队列；`False` 表示已投递到死信队列.

        Raises:
            ClientConfigError: 消息类型错误.
            ClientError: 发布失败.
            asyncio.CancelledError: 调用方取消，原样传播.

        设计逻辑：重试次数、持久化模式与其余 AMQP 属性都与同步实现一致.
        """
        headers, dead = self._build_retry_publish(message)
        target = self._dead_letter_queue if dead else self._retry_queue
        await self._client.publish(
            message.body,
            exchange="",
            routing_key=target,
            headers=headers,
            persistent=message.persistent,
            content_type=message.content_type or "application/octet-stream",
            message_id=message.message_id or None,
            correlation_id=message.correlation_id or None,
            reply_to=message.reply_to or None,
            amqp_properties=dict(message.amqp_properties) or None,
            mandatory=True,
        )
        return not dead

    async def publish_dead(self, message: RmqMessage) -> None:
        """异步把消息直接投递到死信队列，不增加重试次数.

        Args:
            message (RmqMessage): 待进入死信队列的消息.

        Raises:
            ClientConfigError: 消息类型错误.
            ClientError: 发布失败.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        self._require_message(message)
        await self._client.publish(
            message.body,
            exchange="",
            routing_key=self._dead_letter_queue,
            headers=dict(message.headers),
            persistent=message.persistent,
            content_type=message.content_type or "application/octet-stream",
            message_id=message.message_id or None,
            correlation_id=message.correlation_id or None,
            reply_to=message.reply_to or None,
            amqp_properties=dict(message.amqp_properties) or None,
            mandatory=True,
        )


__all__ = (
    "AsyncIdempotentHandler",
    "AsyncRetryTopology",
    "AsyncSeenStore",
    "DuplicateMessageError",
    "IdempotentHandler",
    "MemorySeenStore",
    "RetryTopology",
    "SeenStore",
)
