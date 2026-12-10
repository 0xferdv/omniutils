#!/usr/bin/python3

# @Author : 0xfe
# @File   : limit.py
# @Time   : 2026/12/05

"""基于 Redis Lua 的分布式限流实现.

同步与异步实现共享同一套参数校验、Lua 脚本与计数快照，只在命令调用方式上分开.
依赖方向：本模块依赖 `client.errors` / `client.meta` 与 Redis 客户端的公开
`eval` / `aeval`，不依赖 `infra` 的实现细节；协议位于 `omniutils.infra.limiter`.
关键取舍：令牌桶状态放在 Redis 内，由 Lua 原子执行“补充 + 判断 + 扣减”，
避免“先读后写”的竞态；时间由客户端传入毫秒时间戳，服务端不保存额外配置.
"""

from __future__ import annotations

import hashlib
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock
from typing import Any, Protocol, cast

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientPoolExhaustedError,
    ClientTimeoutError,
)
from omniutils.client.meta import require_bool, require_int, require_number, require_text

_DEFAULT_NAMESPACE = "omniutils:limit"
_MAX_CAPACITY = 1_000_000_000
_MAX_REFILL_RATE = 1_000_000_000.0
_MAX_TTL_MARGIN_SECONDS = 86_400.0
_MAX_KEY_TTL_SECONDS = 30 * 86_400
_MAX_KEY_LENGTH = 512
_MAX_NAMESPACE_LENGTH = 128
_FAIL_CLOSED_WAIT_SECONDS = 1.0

# 只有这些异常表示后端不可用，可以按 fail_open/fail_closed 降级；
# 配置、状态、脚本与命令错误是调用方或实现缺陷，不能伪装成“限流后端故障”.
_BACKEND_ERRORS = (ClientConnectionError, ClientTimeoutError, ClientCircuitOpenError)

# 脚本参数顺序：容量、补充速率（个/秒）、客户端毫秒时间戳、消耗量、键 TTL 毫秒.
# 返回值是需等待的毫秒数，0 表示放行；用毫秒而不是浮点秒，
# 是因为 Redis Lua 的数字回复会被截断为整数，浮点秒会丢失精度.
_RATE_LIMIT_SCRIPT = """
local tokens = tonumber(redis.call('HGET', KEYS[1], 'tokens'))
local ts = tonumber(redis.call('HGET', KEYS[1], 'ts'))
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
-- 令牌或时间戳任一缺失（旧格式、脏数据或并发写坏）都按全新桶初始化；
-- 只判断 tokens 会在 ts 为 nil 时比较 number 与 nil，导致该键永久报错.
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
-- 时钟回拨时不回填令牌，也不把 ts 往回写，避免后续按更早时间重复补充.
if now > ts then
  tokens = tokens + (now - ts) * rate / 1000.0
  if tokens > capacity then
    tokens = capacity
  end
  ts = now
end
local wait_ms = 0
if tokens >= cost then
  tokens = tokens - cost
else
  wait_ms = math.ceil((cost - tokens) * 1000.0 / rate)
  if wait_ms < 1 then
    wait_ms = 1
  end
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', ts)
redis.call('PEXPIRE', KEYS[1], ttl_ms)
return wait_ms
"""


class _SyncEvalClient(Protocol):
    """限流器依赖的最小同步客户端接口.

    只要求 `eval`，便于测试注入假客户端；生产环境通常传 `RdsClient`.
    """

    def eval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """执行 Lua 脚本，语义与 `RdsClient.eval` 一致."""
        ...


class _AsyncEvalClient(Protocol):
    """限流器依赖的最小异步客户端接口.

    只要求 `aeval`，便于测试注入假客户端；生产环境通常传 `RdsAsyncClient`.
    """

    async def aeval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """执行 Lua 脚本，语义与 `RdsAsyncClient.aeval` 一致."""
        ...


@dataclass(frozen=True)
class DistributedLimitStats:
    """分布式限流的不可变计数快照.

    计数从实例创建起累计，`stats()` 只读、不重置；
    后端故障与配额不足分开计数，便于区分“Redis 不可用”和“流量确实超限”.

    Attributes:
        allowed (int): 脚本判定放行的次数.
        denied (int): 脚本判定需要等待的次数；不包含故障降级.
        errors (int): 调用 Redis/Lua 失败的次数.
        fail_open (int): 失败后按 `fail_open` 放行的次数.
        fail_closed (int): 失败后按 `fail_closed` 拒绝的次数.
    """

    allowed: int
    denied: int
    errors: int
    fail_open: int
    fail_closed: int


class _LimitCounters:
    """线程安全的计数容器，同步与异步实现共用.

    设计逻辑：临界区只有整数自增与快照复制，没有 I/O 或 await，
    异步端即使在事件循环中调用也不会造成可观测阻塞.
    """

    def __init__(self) -> None:
        self._lock = Lock()
        self._allowed = 0
        self._denied = 0
        self._errors = 0
        self._fail_open = 0
        self._fail_closed = 0

    def record_allowed(self) -> None:
        """记录一次脚本放行."""
        with self._lock:
            self._allowed += 1

    def record_denied(self) -> None:
        """记录一次脚本判定需要等待."""
        with self._lock:
            self._denied += 1

    def record_error(self, *, fail_open: bool) -> None:
        """记录一次后端故障及其降级方向.

        Args:
            fail_open (bool): 故障后是否放行；决定计入 `fail_open` 还是 `fail_closed`.
        """
        with self._lock:
            self._errors += 1
            if fail_open:
                self._fail_open += 1
            else:
                self._fail_closed += 1

    def snapshot(self) -> DistributedLimitStats:
        """在同一把锁内读取全部计数，保证快照内部自洽.

        Returns:
            DistributedLimitStats: 当前累计计数.
        """
        with self._lock:
            return DistributedLimitStats(
                allowed=self._allowed,
                denied=self._denied,
                errors=self._errors,
                fail_open=self._fail_open,
                fail_closed=self._fail_closed,
            )


class _LimitBase:
    """同步与异步限流器共享的构造校验、键格式与故障策略."""

    def __init__(
        self,
        capacity: int,
        refill_rate: float,
        *,
        namespace: str,
        key_ttl_margin: float,
        fail_open: bool,
        clock: Callable[[], float] | None,
        logger: Any,
    ) -> None:
        """校验并保存令牌桶参数.

        Args:
            capacity (int): 桶容量，必须 `>= 1`.
            refill_rate (float): 每秒补充令牌数，必须 `> 0`.
            namespace (str): 键命名空间，不能为空；会拼在业务键之前.
            key_ttl_margin (float): 键 TTL 在“补满时间”之外的余量秒数，`>= 0`.
            fail_open (bool): 后端故障时是否放行；默认由具体实现传入.
            clock (Callable[[], float] | None): 返回 epoch 秒的时钟；`None` 用 `time.time`.
            logger (Any): 注入的 logger；`None` 时按类名创建.

        Raises:
            ClientConfigError: 任一参数类型、范围或组合非法，或推算出的键 TTL 超上限.
        """
        self._capacity = require_int(capacity, "capacity", minimum=1, maximum=_MAX_CAPACITY)
        self._refill_rate = require_number(
            refill_rate,
            "refill_rate",
            minimum=0,
            exclusive_min=True,
            maximum=_MAX_REFILL_RATE,
        )
        self._namespace = require_text(namespace, "namespace")
        if len(self._namespace) > _MAX_NAMESPACE_LENGTH:
            raise ClientConfigError(f"namespace must be at most {_MAX_NAMESPACE_LENGTH} characters")
        margin = require_number(
            key_ttl_margin,
            "key_ttl_margin",
            minimum=0,
            maximum=_MAX_TTL_MARGIN_SECONDS,
        )
        self._fail_open = require_bool(fail_open, "fail_open")
        if clock is not None and not callable(clock):
            raise ClientConfigError("clock must be callable")
        self._clock: Callable[[], float] = time.time if clock is None else clock
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        fill_seconds = self._capacity / self._refill_rate
        ttl_seconds = fill_seconds + margin
        if ttl_seconds > _MAX_KEY_TTL_SECONDS:
            raise ClientConfigError(
                f"computed key ttl {ttl_seconds:.0f}s exceeds the limit of {_MAX_KEY_TTL_SECONDS}s; "
                "increase refill_rate or lower capacity/key_ttl_margin"
            )
        self._ttl_ms = max(1, math.ceil(ttl_seconds * 1000))
        self._counters = _LimitCounters()

    def stats(self) -> DistributedLimitStats:
        """返回计数快照.

        Returns:
            DistributedLimitStats: 从实例创建起累计的放行、拒绝与故障计数.
        """
        return self._counters.snapshot()

    def _format_key(self, key: str) -> str:
        """校验业务键并拼上命名空间.

        Args:
            key (str): 业务键，同一配额必须完全一致.

        Returns:
            str: `namespace:key` 形式的完整逻辑键；Redis 客户端还会再叠加
                `RdsMeta.key_prefix`.

        Raises:
            ClientConfigError: 键为空、含控制字符或超过 512 字符.
        """
        text = require_text(key, "distributed limiter key")
        if len(text) > _MAX_KEY_LENGTH:
            raise ClientConfigError(f"distributed limiter key must be at most {_MAX_KEY_LENGTH} characters")
        return f"{self._namespace}:{text}"

    def _validate_cost(self, cost: int) -> int:
        """校验单次消耗量不超过桶容量.

        Args:
            cost (int): 本次令牌消耗量.

        Returns:
            int: 校验后的消耗量.

        Raises:
            ClientConfigError: 不是正整数，或大于桶容量.
        """
        return require_int(cost, "cost", minimum=1, maximum=self._capacity)

    def _now_ms(self) -> int:
        """把注入时钟的 epoch 秒转换成毫秒整数."""
        return int(self._clock() * 1000)

    def _handle_error(self, key: str, err: ClientError) -> float:
        """按故障策略计数并返回等待秒数.

        Args:
            key (str): 业务键；只在日志中记录摘要，避免用户标识进入日志.
            err (ClientError): 客户端层映射后的后端错误.

        Returns:
            float: `fail_open` 时为 0（放行）；`fail_closed` 时为固定正数，
                作为“拒绝并稍后重试”的提示.
        """
        self._counters.record_error(fail_open=self._fail_open)
        # 日志只写错误类型与键摘要，不展开可能包含地址、凭据或业务标识的原文.
        self._logger.warning(
            "distributed limiter backend failure: key_digest=%s fail_open=%s err=%s",
            _key_digest(key),
            self._fail_open,
            type(err).__name__,
        )
        return 0.0 if self._fail_open else _FAIL_CLOSED_WAIT_SECONDS

    def _handle_pool_exhausted(self, key: str, err: ClientError) -> float:
        """本地连接池耗尽时的降级：与后端故障同样按 fail_open/fail_closed 处理.

        Args:
            key (str): 业务键；日志只记录摘要.
            err (ClientError): 客户端层抛出的池耗尽异常.

        Returns:
            float: `fail_open` 时为 0（放行）；`fail_closed` 时为固定正数（拒绝）.

        设计逻辑：池耗尽说明本机无法在超时内取得连接，限流检查确实没有完成，
        因此仍要走失败策略；但它与后端健康无关，不能计入“后端故障”日志，
        否则排障会被误导为 Redis 不可用.
        """
        self._counters.record_error(fail_open=self._fail_open)
        self._logger.warning(
            "distributed limiter local pool exhausted: key_digest=%s fail_open=%s err=%s",
            _key_digest(key),
            self._fail_open,
            type(err).__name__,
        )
        return 0.0 if self._fail_open else _FAIL_CLOSED_WAIT_SECONDS


class RedisDistributedLimiter(_LimitBase):
    """同步 Redis 分布式令牌桶.

    多实例共享配额的前提是：同一业务键对应的所有实例使用相同的 `capacity` 与
    `refill_rate`，并且 `RdsMeta.key_prefix` / `namespace` 组合一致；
    脚本每次都以调用方参数为准，参数不一致会导致各实例按不同配额执行.
    桶状态存为 Redis Hash 的 `tokens` / `ts` 字段，键 TTL 为“补满时间 + 余量”，
    实例长期空闲后键自动回收，不会留下永久状态.

    时间由客户端传入 epoch 毫秒；时钟回拨时脚本不回填令牌，也不会把 `ts` 往回写，
    因此不会因回拨而重复补充；向前跳变会多补令牌，这是墙钟的固有风险，
    对配额敏感的场景应保证实例时钟同步.
    """

    def __init__(
        self,
        client: _SyncEvalClient,
        *,
        capacity: int,
        refill_rate: float,
        namespace: str = _DEFAULT_NAMESPACE,
        key_ttl_margin: float = 60.0,
        fail_open: bool = True,
        clock: Callable[[], float] | None = None,
        logger: Any = None,
    ) -> None:
        """初始化同步分布式限流器.

        Args:
            client (_SyncEvalClient): 提供 `eval` 的同步 Redis 客户端，通常是 `RdsClient`.
            capacity (int): 令牌桶容量，必须 `>= 1`.
            refill_rate (float): 每秒补充令牌数，必须 `> 0`；例如 10 表示 10 个/秒.
            namespace (str, optional): 键命名空间，默认 `omniutils:limit`.
            key_ttl_margin (float, optional): 补满时间之外的 TTL 余量秒数，默认 60.
            fail_open (bool, optional): 后端故障时是否放行，默认 `True`；
                `False` 时返回正等待值表示拒绝，并计入 `fail_closed`.
            clock (Callable[[], float] | None, optional): 返回 epoch 秒的时钟；
                `None` 使用 `time.time`，测试可注入假时钟.
            logger (Any, optional): 注入的 logger；`None` 时按类名创建.

        Raises:
            ClientConfigError: 参数非法，或推算出的键 TTL 超过 30 天.

        设计逻辑：构造期只做校验和算术，不触碰 Redis；
        默认 `fail_open` 让缓存故障不放大成业务故障，但每次都会计数并写 WARNING.
        """
        super().__init__(
            capacity,
            refill_rate,
            namespace=namespace,
            key_ttl_margin=key_ttl_margin,
            fail_open=fail_open,
            clock=clock,
            logger=logger,
        )
        self._client = client

    def try_acquire(self, key: str, *, cost: int = 1) -> float:
        """尝试获取令牌.

        Args:
            key (str): 业务配额键，会自动拼上 `namespace` 与客户端 `key_prefix`.
            cost (int, optional): 本次消耗量，必须 `>= 1` 且不超过桶容量，默认 1.

        Returns:
            float: `0.0` 表示放行；大于 `0` 表示建议等待秒数.
                `fail_closed` 下的后端故障返回固定正数（当前为 1.0 秒）作为拒绝信号.

        Raises:
            ClientConfigError: `key` 或 `cost` 非法.
            ClientError: 连接、超时与熔断以外的客户端错误（状态、命令或脚本错误）
                原样传播，不按限流状态降级.

        设计逻辑：只把连接、超时与熔断打开当作后端可用性故障并按策略降级；
        配置、状态与命令错误直接暴露，避免把编程错误伪装成限流状态.
        """
        full_key = self._format_key(key)
        amount = self._validate_cost(cost)
        try:
            result = self._client.eval(
                _RATE_LIMIT_SCRIPT,
                1,
                full_key,
                self._capacity,
                self._refill_rate,
                self._now_ms(),
                amount,
                self._ttl_ms,
                # 脚本不是幂等的：连接错误发生在服务端已扣减之后时，
                # 重试会用同一个时间戳再扣一次令牌，导致提前误拒绝.
                retry=False,
            )
        except ClientPoolExhaustedError as err:
            # 本地连接池耗尽不是后端故障：单独归类，避免 fail_closed 时
            # 把本机排队压力记录成“限流后端不可用”.
            return self._handle_pool_exhausted(key, err)
        except _BACKEND_ERRORS as err:
            return self._handle_error(key, err)
        wait_ms = int(cast("int | str | bytes", result))
        if wait_ms <= 0:
            self._counters.record_allowed()
            return 0.0
        self._counters.record_denied()
        return wait_ms / 1000.0


class AsyncRedisDistributedLimiter(_LimitBase):
    """异步 Redis 分布式令牌桶.

    参数、Lua 脚本与一致性语义与 `RedisDistributedLimiter` 完全一致；
    区别只在命令通过 `RdsAsyncClient.aeval` 执行，等待不阻塞事件循环.
    实例绑定调用时的事件循环，不应跨 loop 复用.
    """

    def __init__(
        self,
        client: _AsyncEvalClient,
        *,
        capacity: int,
        refill_rate: float,
        namespace: str = _DEFAULT_NAMESPACE,
        key_ttl_margin: float = 60.0,
        fail_open: bool = True,
        clock: Callable[[], float] | None = None,
        logger: Any = None,
    ) -> None:
        """初始化异步分布式限流器.

        Args:
            client (_AsyncEvalClient): 提供 `aeval` 的异步 Redis 客户端，
                通常是 `RdsAsyncClient`.
            capacity (int): 令牌桶容量，必须 `>= 1`.
            refill_rate (float): 每秒补充令牌数，必须 `> 0`.
            namespace (str, optional): 键命名空间，默认 `omniutils:limit`.
            key_ttl_margin (float, optional): 补满时间之外的 TTL 余量秒数，默认 60.
            fail_open (bool, optional): 后端故障时是否放行，默认 `True`.
            clock (Callable[[], float] | None, optional): 返回 epoch 秒的时钟；
                `None` 使用 `time.time`.
            logger (Any, optional): 注入的 logger；`None` 时按类名创建.

        Raises:
            ClientConfigError: 参数非法，或推算出的键 TTL 超过 30 天.
        """
        super().__init__(
            capacity,
            refill_rate,
            namespace=namespace,
            key_ttl_margin=key_ttl_margin,
            fail_open=fail_open,
            clock=clock,
            logger=logger,
        )
        self._client = client

    async def try_acquire(self, key: str, *, cost: int = 1) -> float:
        """异步尝试获取令牌.

        Args:
            key (str): 业务配额键，会自动拼上 `namespace` 与客户端 `key_prefix`.
            cost (int, optional): 本次消耗量，必须 `>= 1` 且不超过桶容量，默认 1.

        Returns:
            float: `0.0` 表示放行；大于 `0` 表示建议等待秒数.

        Raises:
            ClientConfigError: `key` 或 `cost` 非法.
            ClientError: 连接、超时与熔断以外的客户端错误（状态、命令或脚本错误）
                原样传播，不按限流状态降级.
            asyncio.CancelledError: 调用方取消，原样传播且不按故障计数.

        设计逻辑：`CancelledError` 在 Python 3.12 中属于 `BaseException`，
        不会被 `except _BACKEND_ERRORS` 捕获，取消不会被误判成后端故障；
        只有后端可用性错误才进入 `fail_open` / `fail_closed` 降级.
        """
        full_key = self._format_key(key)
        amount = self._validate_cost(cost)
        try:
            result = await self._client.aeval(
                _RATE_LIMIT_SCRIPT,
                1,
                full_key,
                self._capacity,
                self._refill_rate,
                self._now_ms(),
                amount,
                self._ttl_ms,
                # 脚本不是幂等的：连接错误发生在服务端已扣减之后时，
                # 重试会用同一个时间戳再扣一次令牌，导致提前误拒绝.
                retry=False,
            )
        except ClientPoolExhaustedError as err:
            # 本地连接池耗尽不是后端故障：单独归类，避免 fail_closed 时
            # 把本机排队压力记录成“限流后端不可用”.
            return self._handle_pool_exhausted(key, err)
        except _BACKEND_ERRORS as err:
            return self._handle_error(key, err)
        wait_ms = int(cast("int | str | bytes", result))
        if wait_ms <= 0:
            self._counters.record_allowed()
            return 0.0
        self._counters.record_denied()
        return wait_ms / 1000.0


def _key_digest(key: str) -> str:
    """返回业务键的短摘要，用于日志关联而不暴露原文.

    Args:
        key (str): 业务配额键.

    Returns:
        str: 前 16 位十六进制 SHA-256 摘要.

    设计逻辑：同一键在日志中仍可关联，但用户标识、邮箱等敏感内容不会落盘；
    截断到 64 bit 足以区分排障窗口内的多个键，碰撞风险可忽略.
    """
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


__all__ = (
    "AsyncRedisDistributedLimiter",
    "DistributedLimitStats",
    "RedisDistributedLimiter",
)
