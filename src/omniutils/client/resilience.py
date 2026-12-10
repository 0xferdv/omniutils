#!/usr/bin/python3

# @Author : 0xfe
# @File   : resilience.py
# @Time   : 2026/10/23

"""重试与熔断.

重试只覆盖调用方点名的可重试异常.
熔断器按“逻辑调用”计数，重试过程中的每一次失败不会单独累计，避免一次抖动就把熔断器打开.

依赖方向：本模块依赖 `errors` 与 `utils.log_safety`，不感知任何具体客户端或驱动.
设计取舍：重试与熔断分离，重试解决短时抖动，熔断解决持续故障；
只有连接与超时类错误同时进入两者，其余错误要么不重试，要么按“后端已响应”处理.
"""

from __future__ import annotations

import asyncio
import math
import random
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.infra._fork import register_fork_reset
from omniutils.utils.log_safety import escape_log_text

# 默认参与重试与熔断失败计数的异常集合.
# 只包含连接与超时：它们可能由瞬时网络抖动引起，重试有意义，也能反映后端健康.
DEFAULT_RETRY_ON: tuple[type[BaseException], ...] = (ClientConnectionError, ClientTimeoutError)

# 429 表示后端过载：`ClientResponseError` 里只有它按后端失败计数.
_TOO_MANY_REQUESTS: Final[int] = 429


class _GuardOutcome:
    """`guard()` 体内可选的显式结果标记.

    设计逻辑：正常退出默认记成功；后端以响应形式报告失败（例如
    `raise_for_status=False` 返回的 5xx）时，调用方在体内调用
    `mark_failure()`，退出时按失败记账，而不需要伪造并吞掉异常.
    """

    __slots__ = ("failed",)

    def __init__(self) -> None:
        self.failed = False

    def mark_failure(self) -> None:
        """把本次逻辑调用标记为后端失败.

        Returns:
            None: 无返回值.

        设计逻辑：只改本地标记，实际记账在 `guard()` 正常退出时统一完成，
        与异常路径共享同一张世代票据，跨状态迁移的在途调用仍会被忽略.
        """
        self.failed = True


@dataclass(frozen=True)
class RetryPolicy:
    """指数退避重试策略.

    Args:
        attempts (int, optional): 总尝试次数（含首次），必须 >= 1，默认 3.
        base_delay (float, optional): 首次重试等待秒数，必须非负，默认 0.2.
        backoff (float, optional): 退避倍数，必须 >= 1，默认 2.0.
        max_delay (float, optional): 单次等待上限秒数，必须非负，默认 5.0.
        jitter (float, optional): 抖动比例，取值 `[0, 1]`，默认 0.1.

    Attributes:
        attempts (int): 总尝试次数（含首次），`1` 表示不重试.
        base_delay (float): 首次重试等待秒数.
        backoff (float): 退避倍数，越大退避得越快.
        max_delay (float): 单次等待上限，防止退避时间无限增长.
        jitter (float): 抖动比例，用随机化避免大量客户端在同一时刻重试.

    设计逻辑：退避以乘法增长、以 `max_delay` 封顶，兼顾快速恢复与总等待上限；
    抖动在下界 `wait * (1 - jitter)` 与上界 `wait` 间取值，只会缩短等待而不会超过上限.
    """

    attempts: int = 3
    base_delay: float = 0.2
    backoff: float = 2.0
    max_delay: float = 5.0
    jitter: float = 0.1

    def __post_init__(self) -> None:
        """校验退避参数.
        非法组合在构造期报错.

        Raises:
            ClientConfigError: 尝试次数、倍数、抖动或延迟取值不合法.

        设计逻辑：在构造期一次性校验，避免在重试循环里反复判断；
        `bool` 被显式排除，防止 `attempts=True` 这类配置被当成整数接受.
        """
        if isinstance(self.attempts, bool) or not isinstance(self.attempts, int) or self.attempts < 1:
            raise ClientConfigError(f"RetryPolicy.attempts must be >= 1; got {self.attempts!r}")
        for name in ("base_delay", "backoff", "max_delay", "jitter"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ClientConfigError(f"RetryPolicy.{name} must be a number; got {type(value).__name__}")
            if not math.isfinite(value):
                raise ClientConfigError(f"RetryPolicy.{name} must be a finite number; got {value!r}")
            if value < 0:
                raise ClientConfigError(f"RetryPolicy.{name} must not be negative; got {value}")
        if self.backoff < 1:
            raise ClientConfigError(f"RetryPolicy.backoff must be >= 1; got {self.backoff}")
        if self.jitter > 1:
            raise ClientConfigError(f"RetryPolicy.jitter must be in [0, 1]; got {self.jitter}")

    def delay(self, attempt: int) -> float:
        """计算第 `attempt` 次失败后的等待秒数.

        Args:
            attempt (int): 失败的尝试序号，从 1 开始.

        Returns:
            float: 等待秒数.

        设计逻辑：浮点幂在超大尝试次数下会溢出，捕获后直接取 `max_delay`；
        先按上限封顶再抖动，保证抖动后的等待也不会超过 `max_delay`.
        """
        try:
            wait = self.base_delay * (self.backoff ** (attempt - 1))
        except OverflowError:
            # 超大 attempts（如 10_000 次）下浮点幂会溢出.
            # 直接按上限等待.
            wait = self.max_delay
        wait = min(wait, self.max_delay)
        if self.jitter:
            wait = random.uniform(wait * (1 - self.jitter), wait)  # noqa: S311 - 仅用于退避抖动
        return wait


@dataclass(frozen=True)
class CircuitConfig:
    """熔断器配置.

    Args:
        failure_threshold (int, optional): 连续失败多少次后打开，默认 5.
        recovery_timeout (float, optional): 打开后等待多少秒进入半开，默认 30.
        half_open_max_calls (int, optional): 半开状态允许的并发探测数，默认 1.
        success_threshold (int, optional): 半开状态连续成功多少次后闭合，默认 1.

    Attributes:
        failure_threshold (int): 连续失败阈值，越大越不敏感，代价是故障期间放行更多请求.
        recovery_timeout (float): 冷却时间，到期后只放行有限探测而不是立即全量恢复.
        half_open_max_calls (int): 半开并发上限，用于控制恢复期的探测流量.
        success_threshold (int): 半开连续成功阈值，达到后确认后端已恢复.

    设计逻辑：用“连续失败”而不是“单位时间失败率”，实现简单且不依赖时间窗口；
    冷却结束后先半开探测、再按成功次数闭合，避免后端刚恢复就被流量压垮.
    """

    failure_threshold: int = 5
    recovery_timeout: float = 30.0
    half_open_max_calls: int = 1
    success_threshold: int = 1

    def __post_init__(self) -> None:
        """校验熔断参数.
        非法组合在构造期报错.

        Raises:
            ClientConfigError: 阈值、超时或探测数不合法.

        设计逻辑：恢复超时必须为正，否则打开后立刻进入半开，等于没有熔断；
        其余计数字段都要求 >= 1，避免出现永远无法闭合或永远占满探测名额的配置.
        """
        if isinstance(self.failure_threshold, bool) or not isinstance(self.failure_threshold, int):
            raise ClientConfigError("CircuitConfig.failure_threshold must be an integer")
        if self.failure_threshold < 1:
            raise ClientConfigError(f"CircuitConfig.failure_threshold must be >= 1; got {self.failure_threshold}")
        if isinstance(self.recovery_timeout, bool) or not isinstance(self.recovery_timeout, (int, float)):
            raise ClientConfigError("CircuitConfig.recovery_timeout must be a number")
        if not math.isfinite(self.recovery_timeout):
            raise ClientConfigError(
                f"CircuitConfig.recovery_timeout must be a finite number; got {self.recovery_timeout!r}"
            )
        if self.recovery_timeout <= 0:
            raise ClientConfigError(f"CircuitConfig.recovery_timeout must be > 0; got {self.recovery_timeout}")
        if isinstance(self.half_open_max_calls, bool) or not isinstance(self.half_open_max_calls, int):
            raise ClientConfigError("CircuitConfig.half_open_max_calls must be an integer")
        if self.half_open_max_calls < 1:
            raise ClientConfigError(f"CircuitConfig.half_open_max_calls must be >= 1; got {self.half_open_max_calls}")
        if isinstance(self.success_threshold, bool) or not isinstance(self.success_threshold, int):
            raise ClientConfigError("CircuitConfig.success_threshold must be an integer")
        if self.success_threshold < 1:
            raise ClientConfigError(f"CircuitConfig.success_threshold must be >= 1; got {self.success_threshold}")


class CircuitState(StrEnum):
    """熔断器状态.

    CLOSED 正常放行，OPEN 快速失败，HALF_OPEN 只放行有限探测.

    设计逻辑：用字符串枚举直接写入指标与日志，消费方无需维护额外映射表.
    """

    # 正常状态：请求放行，连续失败累计到阈值后转 OPEN.
    CLOSED = "closed"
    # 打开状态：请求快速失败，冷却期满后转 HALF_OPEN.
    OPEN = "open"
    # 半开状态：只放行有限探测，根据结果回到 CLOSED 或 OPEN.
    HALF_OPEN = "half_open"


class CircuitBreaker:
    """线程安全熔断器.

    状态迁移：CLOSED 连续失败到阈值 → OPEN.
    打开满 `recovery_timeout` 秒后允许有限探测 → HALF_OPEN.
    探测成功到阈值 → CLOSED，探测失败 → OPEN.

    设计逻辑：状态与计数都在一把短锁内修改，日志放在锁外写，避免 handler 反向读取状态时死锁；
    按逻辑调用计数而非按尝试计数，使一次带重试的调用最多贡献一个失败.
    """

    def __init__(self, config: CircuitConfig, *, name: str = "", logger: Any = None) -> None:
        """初始化熔断器.

        Args:
            config (CircuitConfig): 熔断参数.
            name (str, optional): 日志里的客户端名，默认 `client`.
            logger (Any, optional): 可选 logger，不传则不打状态日志.

        Raises:
            ClientConfigError: `config` 不是 `CircuitConfig`.

        设计逻辑：`name` 只用于日志与错误消息，便于区分同进程内的多个客户端；
        不强制要求 logger，使熔断器可以在无日志设施的场景下独立使用.
        """
        if not isinstance(config, CircuitConfig):
            raise ClientConfigError(f"CircuitBreaker requires CircuitConfig; got {type(config).__name__}")
        self._config = config
        self._name = name or "client"
        self._logger = logger
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._successes = 0
        self._half_open_calls = 0
        self._opened_at = 0.0
        self._clock = time.monotonic
        # 状态世代：每次迁移自增，`before_call()` 发放的票据携带当时的世代.
        # 在途调用可能跨越状态迁移，旧世代的结果不能参与新状态的计数.
        self._epoch = 0
        register_fork_reset(self)

    def _reset_after_fork(self) -> None:
        """fork 后在子进程里重建锁并释放继承的半开探测名额.

        Returns:
            None: 无返回值.

        设计逻辑：父进程线程持有的锁不会随 fork 进入子进程，继续使用会永久阻塞；
        父进程在途的半开探测也不会返回，保留名额会让子进程再也无法探测，
        因此把名额清零并保留累计状态与当前熔断状态.
        """
        self._lock = threading.Lock()
        self._half_open_calls = 0

    @property
    def state(self) -> CircuitState:
        """当前状态.

        Returns:
            CircuitState: 状态枚举.

        设计逻辑：读取也走锁，确保健康检查看到的值不会与状态迁移交错；
        这是只读属性，调用方无法通过它绕过 `before_call()`.
        """
        with self._lock:
            return self._state

    def snapshot(self) -> dict[str, Any]:
        """返回可用于日志/指标的瞬时状态.

        Returns:
            dict[str, Any]: 状态、失败计数与打开时刻（`time.monotonic()` 时间戳）.

        设计逻辑：在锁内一次性复制字段，避免导出时状态和计数来自不同瞬间；
        `opened_at` 使用单调时钟，进程时间被校准时不会影响冷却计算.
        """
        with self._lock:
            return {
                "name": self._name,
                "state": self._state.value,
                "failures": self._failures,
                "successes": self._successes,
                "half_open_calls": self._half_open_calls,
                "opened_at": self._opened_at,
            }

    def before_call(self) -> int:
        """调用前检查，熔断打开时快速失败，并返回本次调用的世代票据.

        Raises:
            ClientCircuitOpenError: 仍处于冷却期，或半开探测名额已满.

        Returns:
            int: 入场票据（当前状态世代）. 调用结束后应把票据传给
                `record_success()` / `record_failure()` / `record_abandoned()`；
                不传票据的旧调用方式按“当前状态”记账，无法区分跨状态的在途调用.

        设计逻辑：冷却到期时在同一把锁内完成 OPEN → HALF_OPEN 的迁移，
        并发调用只有一个能拿到探测名额，避免多个线程同时涌入刚恢复的后端.
        每次状态迁移都自增世代：在 CLOSED 放行的长调用可能等熔断器
        打开、冷却并进入半开之后才返回，携带旧票据的结果会被 `record_*` 忽略，
        否则旧调用的成功会释放它并未占用的探测名额，旧失败会立刻重新打开熔断.
        """
        now = self._clock()
        entered_half_open = False
        with self._lock:
            if self._state is CircuitState.OPEN:
                remaining = self._config.recovery_timeout - (now - self._opened_at)
                if remaining > 0:
                    raise ClientCircuitOpenError(f"{self._name} circuit is open; probing allowed in {remaining:.1f}s")
                self._state = CircuitState.HALF_OPEN
                self._epoch += 1
                self._half_open_calls = 0
                self._successes = 0
                entered_half_open = True
            if self._state is CircuitState.HALF_OPEN:
                if self._half_open_calls >= self._config.half_open_max_calls:
                    raise ClientCircuitOpenError(f"{self._name} half-open probe slots are full")
                self._half_open_calls += 1
            epoch = self._epoch
        # 日志在锁外写：日志 handler 可能反过来读 state，锁内写日志会造成不可重入死锁.
        if entered_half_open:
            self._say("info", "circuit breaker entered half-open: %s", self._name)
        return epoch

    def record_success(self, ticket: int | None = None) -> None:
        """记录一次逻辑调用成功.

        半开状态下每次探测结束都要释放探测名额.
        否则 `success_threshold > 1` 时第一个成功会把半开名额占满，后续探测永远进不来.

        Args:
            ticket (int | None, optional): `before_call()` 返回的世代票据；
                传入时只在票据仍属于当前世代才记账，默认 None 表示按当前状态记账.

        设计逻辑：CLOSED 下任何成功都清零连续失败；HALF_OPEN 下释放名额并累计成功，
        只有连续成功达到阈值才闭合，避免一次偶发成功就恢复全量流量.
        旧世代的结果直接忽略：它可能来自熔断前放行的调用，
        把它当成一次半开探测成功会提前闭合熔断.
        """
        closed = False
        with self._lock:
            if ticket is not None and ticket != self._epoch:
                return
            if self._state is CircuitState.HALF_OPEN:
                if self._half_open_calls > 0:
                    self._half_open_calls -= 1
                self._successes += 1
                if self._successes >= self._config.success_threshold:
                    self._close_locked()
                    closed = True
            elif self._state is CircuitState.CLOSED:
                self._failures = 0
        if closed:
            self._say("info", "circuit breaker closed: %s", self._name)

    def record_failure(self, ticket: int | None = None) -> None:
        """记录一次逻辑调用失败.

        Args:
            ticket (int | None, optional): `before_call()` 返回的世代票据；
                传入时只在票据仍属于当前世代才记账，默认 None 表示按当前状态记账.

        设计逻辑：CLOSED 下累加连续失败，达到阈值即打开；
        HALF_OPEN 下任意失败都立即回到 OPEN，并重新开始完整冷却，
        因为恢复期失败说明后端仍不可用，不应继续放行探测.
        旧世代的结果直接忽略：熔断器进入半开后，熔断前放行的调用失败
        不应把刚恢复的探测名额和冷却时间重新清零.
        """
        opened = False
        with self._lock:
            if ticket is not None and ticket != self._epoch:
                return
            if self._state is CircuitState.HALF_OPEN:
                self._open_locked()
                opened = True
            elif self._state is CircuitState.CLOSED:
                self._failures += 1
                if self._failures >= self._config.failure_threshold:
                    self._open_locked()
                    opened = True
        if opened:
            self._say(
                "warning",
                "circuit breaker opened: %s (probing allowed in %gs)",
                self._name,
                self._config.recovery_timeout,
            )

    def record_abandoned(self, ticket: int | None = None) -> None:
        """放弃一次已进入半开状态但仍占着名额的探测：只释放名额，不计成功也不计失败.

        `asyncio.CancelledError` / `KeyboardInterrupt` 等 `BaseException`、以及调用方
        参数/状态错误，都不是后端结果.
        不释放名额会让 `half_open_max_calls` 被永久占满，熔断器再也没有探测机会.

        Args:
            ticket (int | None, optional): `before_call()` 返回的世代票据；
                传入时只在票据仍属于当前世代才释放名额，默认 None 表示按当前状态处理.

        设计逻辑：把“没有结论的调用”与成功/失败区分开，既不冤枉后端，也不让本地异常拖住恢复；
        CLOSED 状态没有名额概念，因此该方法几乎是无操作；
        旧世代的名额已在状态迁移时整体清零，旧票据不再重复释放.
        """
        with self._lock:
            if ticket is not None and ticket != self._epoch:
                return
            if self._state is CircuitState.HALF_OPEN and self._half_open_calls > 0:
                self._half_open_calls -= 1

    def reset(self) -> None:
        """恢复成闭合状态，供测试或人工恢复使用.

        设计逻辑：强制闭合只改本地状态，不会探测后端；
        生产环境人工恢复前应确认故障已排除，否则下一次调用会重新打开熔断.
        """
        closed = False
        with self._lock:
            if self._state is not CircuitState.CLOSED:
                self._close_locked()
                closed = True
        if closed:
            self._say("info", "circuit breaker closed: %s", self._name)

    @contextmanager
    def guard(self, *, failure_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON) -> Iterator[_GuardOutcome]:
        """同步调用的熔断上下文.

        只有 `failure_on` 里的异常计为后端失败.
        其余业务异常说明后端已经响应，按成功处理并原样抛出；
        其中 `ClientResponseError` 例外：429 表示后端过载，按失败计.
        调用方参数/状态错误不改变计数.
        `KeyboardInterrupt` / `SystemExit` / 取消只释放半开名额.
        正常退出时若体内调用过 `mark_failure()`，同样按失败记账.

        Args:
            failure_on (tuple[type[BaseException], ...], optional): 计入失败的异常类型.

        Yields:
            _GuardOutcome: 可选的结果标记；返回的 5xx（如关闭
                `raise_for_status` 时）应调用 `mark_failure()`.

        Raises:
            ClientCircuitOpenError: 熔断打开.

        设计逻辑：异常分类顺序刻意把 `ClientPoolExhaustedError` 放在 `failure_on` 之前，
        因为它同时是超时子类；按“本地资源压力”处理后，熔断器不会被本机排队误触.
        `ClientResponseError` 分支必须放在 `failure_on` 之后，因为
        `ClientServerError`（5xx）是它的子类，必须先把 5xx 归入失败.
        """
        ticket = self.before_call()
        outcome = _GuardOutcome()
        try:
            yield outcome
        except ClientPoolExhaustedError:
            # 本地池压力：不是后端结果，释放半开名额但不动计数（它同时是 Timeout 子类，
            # 必须排在 failure_on 之前）.
            self.record_abandoned(ticket)
            raise
        except failure_on:
            self.record_failure(ticket)
            raise
        except ClientResponseError as err:
            # 普通 4xx 说明后端已响应，不计失败；429 表示后端过载，按失败计，
            # 避免限流风暴被成功计数掩盖.
            if err.status_code == _TOO_MANY_REQUESTS:
                self.record_failure(ticket)
            else:
                self.record_success(ticket)
            raise
        except (ClientConfigError, ClientStateError, ClientCircuitOpenError):
            # 调用方参数/状态错误或嵌套探测被拒：不是后端结果，释放名额但不动计数.
            self.record_abandoned(ticket)
            raise
        except Exception:
            self.record_success(ticket)
            raise
        except BaseException:
            self.record_abandoned(ticket)
            raise
        else:
            if outcome.failed:
                self.record_failure(ticket)
            else:
                self.record_success(ticket)

    @asynccontextmanager
    async def async_guard(
        self, *, failure_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON
    ) -> AsyncIterator[_GuardOutcome]:
        """异步调用的熔断上下文，语义与 `guard()` 相同.

        Args:
            failure_on (tuple[type[BaseException], ...], optional): 计入失败的异常类型.

        Yields:
            _GuardOutcome: 可选的结果标记；返回的 5xx（如关闭
                `raise_for_status` 时）应调用 `mark_failure()`.

        Raises:
            ClientCircuitOpenError: 熔断打开.

        设计逻辑：状态修改与同步路径完全一致，只把上下文改成异步.
        这样两种客户端共享同一套计数语义，不会因同步/异步实现分叉.
        """
        ticket = self.before_call()
        outcome = _GuardOutcome()
        try:
            yield outcome
        except ClientPoolExhaustedError:
            # 本地池压力：不是后端结果，释放半开名额但不动计数（它同时是 Timeout 子类，
            # 必须排在 failure_on 之前）.
            self.record_abandoned(ticket)
            raise
        except failure_on:
            self.record_failure(ticket)
            raise
        except ClientResponseError as err:
            # 普通 4xx 说明后端已响应，不计失败；429 表示后端过载，按失败计，
            # 避免限流风暴被成功计数掩盖.
            if err.status_code == _TOO_MANY_REQUESTS:
                self.record_failure(ticket)
            else:
                self.record_success(ticket)
            raise
        except (ClientConfigError, ClientStateError, ClientCircuitOpenError):
            self.record_abandoned(ticket)
            raise
        except Exception:
            self.record_success(ticket)
            raise
        except BaseException:
            self.record_abandoned(ticket)
            raise
        else:
            if outcome.failed:
                self.record_failure(ticket)
            else:
                self.record_success(ticket)

    def _open_locked(self) -> None:
        """置为打开状态，调用方必须已持有锁.

        自增世代：旧世代放行的在途调用结果从此不再参与计数.
        """
        self._state = CircuitState.OPEN
        self._epoch += 1
        self._opened_at = self._clock()
        self._failures = 0
        self._successes = 0
        self._half_open_calls = 0

    def _close_locked(self) -> None:
        """置为闭合状态，调用方必须已持有锁.

        自增世代：闭合瞬间仍未返回的旧探测结果不能再改动新的闭合状态.
        """
        self._state = CircuitState.CLOSED
        self._epoch += 1
        self._failures = 0
        self._successes = 0
        self._half_open_calls = 0
        self._opened_at = 0.0

    def _say(self, level: str, message: str, *args: Any) -> None:
        if self._logger is None:
            return
        method = getattr(self._logger, level, None)
        if method is not None:
            # 日志是旁路：状态迁移已经完成，不能因 handler 异常改变调用结果或泄漏半开名额.
            with suppress(Exception):
                method(message, *args)


def retry_sync[T](
    func: Callable[[], T],
    *,
    policy: RetryPolicy,
    logger: Any,
    operation: str,
    retry_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """同步重试.

    Args:
        func (Callable[[], T]): 零参可调用对象.
        policy (RetryPolicy): 重试策略.
        logger (Any): logger.
        operation (str): 日志里的操作名.
        retry_on (tuple[type[BaseException], ...], optional): 允许重试的异常类型.
        on_retry (Callable[[int, BaseException, float], None] | None, optional):
            每次重试前的回调，参数为尝试序号、异常与本次尝试耗时.

    Returns:
        T: `func()` 的返回值.

    Raises:
        Exception: 最后一次尝试的原始异常.

    Note:
        `ClientPoolExhaustedError` 表示本地池压力，任何情况下都不重试（重试只会加剧排队）.

    设计逻辑：循环内只捕获 `retry_on` 列出的异常，其它异常立即向上抛出；
    每次等待前写日志并回调 `on_retry`，让调用方能在同一处生成重试观测事件.
    """
    attempt = 0
    while True:
        attempt += 1
        started = time.perf_counter()
        try:
            return func()
        except ClientPoolExhaustedError:
            raise
        except retry_on as err:
            duration = time.perf_counter() - started
            if attempt >= policy.attempts:
                raise
            delay = policy.delay(attempt)
            logger.warning(
                "%s failed on attempt %d/%d; retrying in %.3fs: %s: %s",
                operation,
                attempt,
                policy.attempts,
                delay,
                type(err).__name__,
                escape_log_text(err),
            )
            if on_retry is not None:
                on_retry(attempt, err, duration)
            time.sleep(delay)


async def retry_async[T](
    func: Callable[[], Awaitable[T]],
    *,
    policy: RetryPolicy,
    logger: Any,
    operation: str,
    retry_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """异步重试，等待期间不阻塞事件循环.

    Args:
        func (Callable[[], Awaitable[T]]): 返回 awaitable 的零参可调用对象.
        policy (RetryPolicy): 重试策略.
        logger (Any): logger.
        operation (str): 日志里的操作名.
        retry_on (tuple[type[BaseException], ...], optional): 允许重试的异常类型.
        on_retry (Callable[[int, BaseException, float], None] | None, optional):
            每次重试前的回调，参数为尝试序号、异常与本次尝试耗时.

    Returns:
        T: `await func()` 的返回值.

    Raises:
        Exception: 最后一次尝试的原始异常.

    Note:
        `ClientPoolExhaustedError` 表示本地池压力，任何情况下都不重试（重试只会加剧排队）.

    设计逻辑：等待使用 `asyncio.sleep()` 而不是阻塞调用，避免拖住整个事件循环；
    除等待方式外，异常筛选、日志与回调语义都与 `retry_sync()` 保持一致.
    """
    attempt = 0
    while True:
        attempt += 1
        started = time.perf_counter()
        try:
            return await func()
        except ClientPoolExhaustedError:
            raise
        except retry_on as err:
            duration = time.perf_counter() - started
            if attempt >= policy.attempts:
                raise
            delay = policy.delay(attempt)
            logger.warning(
                "%s failed on attempt %d/%d; retrying in %.3fs: %s: %s",
                operation,
                attempt,
                policy.attempts,
                delay,
                type(err).__name__,
                escape_log_text(err),
            )
            if on_retry is not None:
                on_retry(attempt, err, duration)
            await asyncio.sleep(delay)


__all__ = (
    "DEFAULT_RETRY_ON",
    "CircuitBreaker",
    "CircuitConfig",
    "CircuitState",
    "RetryPolicy",
    "retry_async",
    "retry_sync",
)
