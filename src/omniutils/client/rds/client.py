#!/usr/bin/python3

# @Author : 0xfe
# @File   : client.py
# @Time   : 2026/12/05

"""同步 Redis 客户端.

职责：提供 `RdsClient`，把常用 Redis 命令包装成稳定的客户端 API，
统一处理前缀、重试、熔断、错误映射与观测.
依赖方向：依赖 helpers / meta 与同步注册表；不依赖异步实现.
关键取舍：构造不建连；读命令默认可重试，写命令默认由 `retry_writes`
控制；分布式锁与 PubSub 直接返回驱动对象，不包裹重试.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Self, cast

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientError,
    ClientStateError,
)
from omniutils.client.meta import require_int, require_number
from omniutils.client.rds.helpers import (
    _FAILURE_ON,
    _check_value,
    _json_dumps,
    _json_loads,
    _load_redis,
)
from omniutils.client.rds.meta import RdsMeta, _RdsShared
from omniutils.client.registry import SyncClientRegistry
from omniutils.client.retry_runner import run_sync

if TYPE_CHECKING:
    import redis


class RdsClient(SyncClientRegistry, _RdsShared):
    """同步 Redis 客户端，可在线程间共享.

    设计逻辑：实例只持有不可变配置、线程安全熔断器与一个受 `RLock` 保护的
    redis-py 客户端；连接池在 `start()` 或首次命令时建立，构造阶段不做 I/O.
    `key` 前缀、写入类型校验与错误映射由共享基类统一处理，本类只负责
    同步执行、重试循环与观测事件.

    Args:
        meta (RdsMeta): 连接与策略配置.
        logger (Any, optional): 注入的 logger；未传时按类名创建.
        client (Any, optional): 测试时注入的 `redis.Redis`，生产路径通常为 `None`.

    Returns:
        RdsClient: 构造出的同步客户端实例.

    Raises:
        ClientConfigError: `meta` 不是 `RdsMeta`.
    """

    def __init__(self, meta: RdsMeta, *, logger: Any = None, client: Any = None) -> None:
        """初始化客户端，此时不建立连接.

        设计逻辑：构造只做内存赋值，满足注册表在锁内登记实例的约束；
        `redis.Redis` 延迟到 `start()` 或首次命令才创建，未安装驱动时仍可
        先完成配置校验.
        `client` 注入点用于测试与复用已有连接池.

        Args:
            meta (RdsMeta): 连接与策略配置，必须是 `RdsMeta`.
            logger (Any, optional): 注入的 logger；未传时按类名创建.
            client (Any, optional): 已构造的 `redis.Redis`，测试时可注入.

        Returns:
            无.

        Raises:
            ClientConfigError: `meta` 不是 `RdsMeta`.
        """
        super().__init__(meta, logger=logger)
        self._lock = threading.RLock()
        self._client = client
        self._closed = False
        self._closing = False
        self._generation = 0
        self._started = False

    @property
    def meta(self) -> RdsMeta:
        """构造时的配置对象.

        设计逻辑：配置不可变，直接返回同一对象；注册表据此判断同名客户端
        能否复用，调用方也可读取前缀与重试参数做上层决策.

        Args:
            无.

        Returns:
            RdsMeta: 构造时传入的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        设计逻辑：同时要求已启动、未关闭且属于当前进程；fork 子进程继承的
        连接池不应被报告为可用.

        Args:
            无.

        Returns:
            bool: 已建立且当前进程可用为 `True`.
        """
        return self._started and not self._closed and not self._is_foreign_process()

    def start(self) -> Self:
        """建立连接池，幂等.

        设计逻辑：注册表 `open()` 与上下文入口都走这里；已有连接池时直接返回，
        建池在实例锁内完成，避免多线程重复创建.

        Args:
            无.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            ClientStateError: 客户端已关闭或跨进程使用.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        self._ensure_client()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        设计逻辑：关闭标记在锁内切换，注册表据此拒绝复用；
        关闭失败时恢复为 `False` 以便重试.

        Args:
            无.

        Returns:
            bool: 已关闭为 `True`.
        """
        return self._closed

    def _ensure_client(self) -> redis.Redis:
        """返回可用连接池，必要时在锁内创建.

        设计逻辑：先绑定进程再取锁，fork 子进程会在建池前被拒绝；
        锁内二次检查关闭标记与客户端引用，避免并发关闭与建池交错.
        注入的客户端同样会被标记为已启动，健康检查不会误报.

        Args:
            无.

        Returns:
            redis.Redis: 已创建的同步客户端.

        Raises:
            ClientStateError: 客户端已关闭或实例在其它进程使用过.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        self._bind_process()
        with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("RdsClient is closed")
            if self._client is None:
                redis_mod = _load_redis()
                self._client = redis_mod.Redis(**self._redis_kwargs())
            self._started = True
            return cast("redis.Redis", self._client)

    @contextmanager
    def _operation(self) -> Iterator[int]:
        """为一次逻辑命令登记生命周期世代.

        Returns:
            Iterator[int]: 命令开始时的世代；关闭动作会递增世代，用于识别在途关闭竞态.

        Raises:
            ClientStateError: 客户端已关闭或正在关闭.
        """
        with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("RdsClient is closed")
            generation = self._generation
        yield generation

    def _check_operation(self, generation: int, cause: BaseException | None = None) -> None:
        """若命令期间发生关闭动作，转成不可重试的本地状态错误.

        Args:
            generation (int): `_operation()` 返回的世代.
            cause (BaseException | None): 触发检查的原始异常.

        Raises:
            ClientStateError: 命令与关闭动作重叠.
        """
        with self._lock:
            changed = self._generation != generation or self._closed or self._closing
        if changed:
            raise ClientStateError("RdsClient was closed during the operation") from cause

    def _run(
        self, operation: str, func: Callable[[Any], Any], *, write: bool = False, retry: bool | None = None
    ) -> Any:
        """执行一次 Redis 命令，统一处理熔断、重试与观测.

        设计逻辑：单次尝试内部先做异常映射，`run_sync` 只对映射后的
        `_FAILURE_ON` 重试；熔断器包住整个逻辑调用，重试中的单次失败不会
        重复累计.
        `ClientPoolExhaustedError` 既不是可重试错误也不计入熔断，
        避免本地排队压力被误判为后端故障.
        无论成功、失败还是熔断快速失败，`finally` 都发出最终观测事件.

        Args:
            operation (str): 命令名，用于日志与事件.
            func (Callable[[Any], Any]): 接收驱动客户端、返回命令结果的可调用对象.
            write (bool, optional): 是否为写命令，决定默认是否重试.
            retry (bool | None, optional): 显式覆盖重试策略；`None` 走配置默认.

        Returns:
            Any: `func()` 的返回值.

        Raises:
            ClientError: 映射后的命令失败.
            ClientCircuitOpenError: 熔断器打开.
            ClientStateError: 客户端已关闭或跨进程使用.
        """
        started = time.perf_counter()
        try:
            client = self._ensure_client()
        except BaseException as err:
            self._emit(operation, "failure", duration=time.perf_counter() - started, error=type(err).__name__)
            raise
        attempts = self._attempts(write=write, retry=retry)

        def invoke() -> Any:
            self._check_operation(generation)
            try:
                return func(client)
            except ClientError as err:
                self._check_operation(generation, err)
                raise
            except Exception as err:
                self._check_operation(generation, err)
                raise self._map_error(err, operation) from err

        outcome = "failure"
        error = ""
        try:
            with self._operation() as generation, self._breaker.guard(failure_on=_FAILURE_ON):
                result = run_sync(
                    invoke,
                    attempts=attempts,
                    policy=self._meta.retry,
                    logger=self._logger,
                    operation=f"Redis {operation}",
                    retry_on=_FAILURE_ON,
                    on_retry=lambda attempt, err, duration: self._emit(
                        operation, "retry", attempt=attempt, duration=duration, error=type(err).__name__
                    ),
                )
            outcome = "success"
            return result
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                outcome = "circuit_open"
            raise
        finally:
            self._emit(operation, outcome, duration=time.perf_counter() - started, error=error)

    def get(self, key: Any, default: Any = None) -> Any:
        """读取字符串缓存.

        设计逻辑：Redis 对不存在的键返回 `None`，这里统一替换为调用方给的
        `default`；无法区分“键不存在”和“键存在但值为空”，需要区分时先用
        `exists()` 判断.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            default (Any, optional): `key` 不存在时的返回值，默认 `None`.

        Returns:
            Any: 缓存值或 `default`.

        Raises:
            ClientError: 连接、超时或命令失败；熔断打开时为
                `ClientCircuitOpenError`.
        """
        value = self._run("GET", lambda client: client.get(self._prefixed(key)))
        return default if value is None else value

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
        """写入字符串缓存.

        设计逻辑：`expire` 直接映射到 Redis 的 `EX`，只接受整数秒；
        `nx` 与 `xx` 互斥，同时为真在本地报错，避免服务端语义不确定.
        写命令默认是否重试由 `retry_writes` 控制，因为重复写入可能产生副作用.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            value (Any): `str`/`bytes`/`int`/`float`；复杂对象请用 `set_json()`.
            expire (int | None, optional): 过期秒数，必须 `>= 1`；
                传 `None` 表示不过期.
            nx (bool, optional): 仅当 `key` 不存在时写入.
            xx (bool, optional): 仅当 `key` 存在时写入.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            bool: 驱动返回的成功标记；`nx`/`xx` 条件不满足时为 `False`.

        Raises:
            ClientConfigError: `value` 类型不支持、`nx` 与 `xx` 同时为真，
                或 `expire` 不是正整数.
            ClientError: 连接、超时或命令失败.
        """
        _check_value(value, "RdsClient.set value")
        if nx and xx:
            raise ClientConfigError("RdsClient.set nx and xx cannot both be True")
        if expire is not None:
            # Redis 的 `EX` 只接受整数秒.
            # 0.5 会被截断成 0，并在服务端报 invalid expire.
            require_int(expire, "RdsClient.set expire", minimum=1)
        return bool(
            self._run(
                "SET",
                lambda client: client.set(self._prefixed(key), value, ex=expire, nx=nx, xx=xx),
                write=True,
                retry=retry,
            )
        )

    def delete(self, *keys: Any, retry: bool | None = None) -> int:
        """删除一个或多个 `key`.

        设计逻辑：空参数直接返回 0，不发起无意义的服务端调用；
        所有键统一加前缀后再交给 `DEL`，保证前缀策略无法被绕过.
        删除是写命令，默认是否重试由 `retry_writes` 控制.

        Args:
            *keys (Any): 待删除的 `key`，至少一个才会发起命令.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            int: 实际删除的键数量.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        if not keys:
            return 0
        names = [self._prefixed(key) for key in keys]
        return int(self._run("DEL", lambda client: client.delete(*names), write=True, retry=retry))

    def exists(self, key: Any) -> bool:
        """判断 `key` 是否存在.

        设计逻辑：Redis 返回 0/1，这里转成 `bool`；读命令默认允许重试.
        需要同时读取值时改用 `get()`，可减少一次往返.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.

        Returns:
            bool: 存在为 `True`.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        return bool(self._run("EXISTS", lambda client: client.exists(self._prefixed(key))))

    def expire(self, key: Any, seconds: int, *, retry: bool | None = None) -> bool:
        """设置过期时间.

        设计逻辑：只接受正整数秒，避免浮点秒被服务端截断或拒绝；
        写命令默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            seconds (int): 过期秒数，必须 `>= 1`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            bool: 是否成功设置；键不存在时为 `False`.

        Raises:
            ClientConfigError: `seconds` 不是正整数.
            ClientError: 连接、超时或命令失败.
        """
        require_int(seconds, "RdsClient.expire seconds", minimum=1)
        return bool(
            self._run("EXPIRE", lambda client: client.expire(self._prefixed(key), seconds), write=True, retry=retry)
        )

    def incr(self, key: Any, amount: int = 1, *, retry: bool | None = None) -> int:
        """自增计数.

        设计逻辑：`INCRBY` 在连接中断时可能已执行但响应丢失，重试会导致
        重复累加，因此默认是否重试由 `retry_writes` 控制；调用方显式传
        `retry=True` 时应确认业务可接受重复计数.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            amount (int, optional): 增量，默认 1；可为负数.
            retry (bool | None, optional): 是否重试；
                `None` 按 `retry_writes` 决定.

        Returns:
            int: 自增后的值.

        Raises:
            ClientConfigError: `amount` 不是整数，或原值不是整数.
            ClientError: 连接、超时或命令失败.
        """
        require_int(amount, "RdsClient.incr amount")
        return int(
            self._run("INCRBY", lambda client: client.incrby(self._prefixed(key), amount), write=True, retry=retry)
        )

    def eval(
        self,
        script: str,
        numkeys: int,
        *args: Any,
        retry: bool | None = None,
    ) -> Any:
        """执行一段 Lua 脚本.

        前 `numkeys` 个参数被视为 Redis 键，统一加 `key_prefix`；其余参数原样
        传给脚本。键与参数都限制为标量，避免 `dict` 被驱动静默转成不可读字符串.
        脚本本身不做本地缓存，每次发送 `EVAL`；脚本内容由调用方负责，
        本客户端只统一前缀、重试、熔断与观测.

        Args:
            script (str): Lua 脚本源码，必须非空.
            numkeys (int): 脚本键数量，必须 `>= 0` 且不超过参数总数.
            *args (Any): 先跟 `numkeys` 个键，再跟任意脚本参数；
                只接受 `str`/`bytes`/`int`/`float`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.
                脚本可能有副作用，默认按写命令处理.

        Returns:
            Any: redis-py 返回的脚本结果；整数回复通常是 `int`.

        Raises:
            ClientConfigError: 脚本为空、`numkeys` 非法、参数数量不足，
                或任一键/参数类型不支持.
            ClientError: 连接、超时或命令失败；熔断打开时为
                `ClientCircuitOpenError`.

        设计逻辑：`numkeys` 与参数个数在本地先校验，避免 redis-py 在拼接命令时
        报出难以理解的错误；键类型在拼接前缀之前校验，避免 `key_prefix`
        把非字符串键转成字符串后绕过检查；`write=True` 让默认重试策略与
        其它写命令保持一致.
        """
        if not isinstance(script, str) or not script:
            raise ClientConfigError("RdsClient.eval script must be a non-empty string")
        require_int(numkeys, "RdsClient.eval numkeys", minimum=0)
        if numkeys > len(args):
            raise ClientConfigError(f"RdsClient.eval requires at least {numkeys} arguments; got {len(args)}")
        raw_keys = args[:numkeys]
        for key in raw_keys:
            _check_value(key, "RdsClient.eval key")
        keys = [self._prefixed(key) for key in raw_keys]
        script_args = args[numkeys:]
        for arg in script_args:
            _check_value(arg, "RdsClient.eval argument")
        return self._run(
            "EVAL",
            lambda client: client.eval(script, numkeys, *keys, *script_args),
            write=True,
            retry=retry,
        )

    def hget(self, name: Any, key: Any, default: Any = None) -> Any:
        """读取 Hash 的一个字段.

        设计逻辑：字段不存在时驱动返回 `None`，这里替换为 `default`；
        Hash 名加 `key_prefix`，字段名保持不变，避免字段级前缀污染业务数据.

        Args:
            name (Any): Hash 名，会自动加 `key_prefix`.
            key (Any): 字段名.
            default (Any, optional): 字段不存在时的返回值，默认 `None`.

        Returns:
            Any: 字段值或 `default`.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        value = self._run("HGET", lambda client: client.hget(self._prefixed(name), key))
        return default if value is None else value

    def hset(self, name: Any, key: Any, value: Any, *, retry: bool | None = None) -> int:
        """写入 Hash 的一个字段.

        设计逻辑：字段值只接受标量，复杂对象需先序列化；写命令默认是否重试
        由 `retry_writes` 控制，重复写入同一字段通常是幂等的，但仍按写命令策略处理.

        Args:
            name (Any): Hash 名，会自动加 `key_prefix`.
            key (Any): 字段名.
            value (Any): `str`/`bytes`/`int`/`float`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            int: 新增字段数，已存在字段被覆盖时不计数.

        Raises:
            ClientConfigError: `value` 类型不支持.
            ClientError: 连接、超时或命令失败.
        """
        _check_value(value, "RdsClient.hset value")
        return int(
            self._run(
                "HSET",
                lambda client: client.hset(self._prefixed(name), key, value),
                write=True,
                retry=retry,
            )
        )

    def hdel(self, name: Any, *keys: Any, retry: bool | None = None) -> int:
        """删除 Hash 的一个或多个字段.

        设计逻辑：空参数直接返回 0，不发起服务端调用；Hash 名加前缀，
        字段名保持原样.
        写命令默认是否重试由 `retry_writes` 控制.

        Args:
            name (Any): Hash 名，会自动加 `key_prefix`.
            *keys (Any): 待删除的字段名.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            int: 实际删除的字段数量.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        if not keys:
            return 0
        return int(
            self._run(
                "HDEL",
                lambda client: client.hdel(self._prefixed(name), *keys),
                write=True,
                retry=retry,
            )
        )

    def hgetall(self, name: Any) -> dict[Any, Any]:
        """读取整个 Hash.

        设计逻辑：驱动在 Hash 不存在时可能返回 `None`，这里统一转成空字典，
        调用方不必再判空；返回的是新字典，修改它不会影响驱动内部状态.

        Args:
            name (Any): Hash 名，会自动加 `key_prefix`.

        Returns:
            dict[Any, Any]: 字段到值的映射；Hash 不存在时为空字典.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        value = self._run("HGETALL", lambda client: client.hgetall(self._prefixed(name)))
        return dict(value or {})

    def lpush(self, key: Any, *values: Any, retry: bool | None = None) -> int:
        """从左侧入队.

        设计逻辑：空值列表直接返回 0，不发起服务端调用；所有值先做标量校验，
        避免写入不可读的对象字符串.
        写命令默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 列表 `key`，会自动加 `key_prefix`.
            *values (Any): 待入队的值，`str`/`bytes`/`int`/`float`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            int: 入队后列表的长度.

        Raises:
            ClientConfigError: 任一值类型不支持.
            ClientError: 连接、超时或命令失败.
        """
        if not values:
            return 0
        for value in values:
            _check_value(value, "RdsClient.lpush value")
        return int(
            self._run("LPUSH", lambda client: client.lpush(self._prefixed(key), *values), write=True, retry=retry)
        )

    def rpush(self, key: Any, *values: Any, retry: bool | None = None) -> int:
        """从右侧入队.

        设计逻辑：空值列表直接返回 0，不发起服务端调用；所有值先做标量校验，
        避免写入不可读的对象字符串.
        写命令默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 列表 `key`，会自动加 `key_prefix`.
            *values (Any): 待入队的值，`str`/`bytes`/`int`/`float`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            int: 入队后列表的长度.

        Raises:
            ClientConfigError: 任一值类型不支持.
            ClientError: 连接、超时或命令失败.
        """
        if not values:
            return 0
        for value in values:
            _check_value(value, "RdsClient.rpush value")
        return int(
            self._run("RPUSH", lambda client: client.rpush(self._prefixed(key), *values), write=True, retry=retry)
        )

    def lpop(self, key: Any, count: int | None = None, *, retry: bool | None = None) -> Any:
        """从左侧出队.

        设计逻辑：`count=None` 返回单个值或 `None`；指定 `count` 时返回列表，
        列表为空时返回 `None`，调用方需要按 Redis 语义区分两种返回形状.
        出队会修改列表，默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 列表 `key`，会自动加 `key_prefix`.
            count (int | None, optional): 一次弹出的元素个数，必须 `>= 1`；
                `None` 表示只弹一个.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            Any: 单个元素、元素列表，或列表为空时的 `None`.

        Raises:
            ClientConfigError: `count` 不是正整数.
            ClientError: 连接、超时或命令失败.
        """
        if count is not None:
            require_int(count, "RdsClient.lpop count", minimum=1)
        return self._run(
            "LPOP",
            lambda client: client.lpop(self._prefixed(key), count=count),
            write=True,
            retry=retry,
        )

    def rpop(self, key: Any, count: int | None = None, *, retry: bool | None = None) -> Any:
        """从右侧出队.

        设计逻辑：`count=None` 返回单个值或 `None`；指定 `count` 时返回列表，
        列表为空时返回 `None`，调用方需要按 Redis 语义区分两种返回形状.
        出队会修改列表，默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 列表 `key`，会自动加 `key_prefix`.
            count (int | None, optional): 一次弹出的元素个数，必须 `>= 1`；
                `None` 表示只弹一个.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            Any: 单个元素、元素列表，或列表为空时的 `None`.

        Raises:
            ClientConfigError: `count` 不是正整数.
            ClientError: 连接、超时或命令失败.
        """
        if count is not None:
            require_int(count, "RdsClient.rpop count", minimum=1)
        return self._run(
            "RPOP",
            lambda client: client.rpop(self._prefixed(key), count=count),
            write=True,
            retry=retry,
        )

    def llen(self, key: Any) -> int:
        """读取队列长度.

        设计逻辑：`LLEN` 是只读命令，默认允许重试；键不存在时 Redis 返回 0，
        这里直接透传，不区分“空列表”和“键不存在”.

        Args:
            key (Any): 列表 `key`，会自动加 `key_prefix`.

        Returns:
            int: 列表当前长度.

        Raises:
            ClientError: 连接、超时或命令失败.
        """
        return int(self._run("LLEN", lambda client: client.llen(self._prefixed(key))))

    def publish(self, channel: Any, message: Any, *, retry: bool | None = None) -> int:
        """发布消息.

        设计逻辑：频道名不套 `key_prefix`，因为 Pub/Sub 通道与键空间是两个
        命名空间，强行加前缀会让订阅方难以对接外部系统.
        发布不是幂等操作，默认是否重试由 `retry_writes` 控制；
        返回 0 只表示当前没有订阅者，不代表发布失败.

        Args:
            channel (Any): 频道名，原样传给 Redis.
            message (Any): `str`/`bytes`/`int`/`float`.
            retry (bool | None, optional): 是否重试；
                `None` 按 `retry_writes` 决定.

        Returns:
            int: 收到消息的订阅者数量.

        Raises:
            ClientConfigError: `message` 类型不支持.
            ClientError: 连接、超时或命令失败.
        """
        _check_value(message, "RdsClient.publish message")
        return int(self._run("PUBLISH", lambda client: client.publish(channel, message), write=True, retry=retry))

    def ping(self) -> bool:
        """检查连接可用.

        设计逻辑：健康检查接口不向上抛业务异常，否则批量探活会被单个坏连接
        中断；失败统一返回 `False`，真实原因仍会通过熔断状态与日志体现.

        Args:
            无.

        Returns:
            bool: 驱动返回 `True` 表示可用；熔断打开、关闭或连接失败时返回 `False`.

        Raises:
            无: 所有 `ClientError` 在此转换成 `False`.

        Note:
            探测失败会计入熔断失败统计；需要不影响熔断的探活请直接使用驱动客户端.
        """
        try:
            return bool(self._run("PING", lambda client: client.ping()))
        except ClientError:
            return False

    def get_json(self, key: Any, default: Any = None) -> Any:
        """读取 JSON 值.

        设计逻辑：先按普通字符串读取，再交给 `orjson` 反序列化；
        键不存在时直接返回 `default`，不会尝试解析 `None`.
        解析失败说明缓存内容被污染或版本不兼容，映射为 `ClientOperationError`.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            default (Any, optional): `key` 不存在时的返回值，默认 `None`.

        Returns:
            Any: 反序列化后的对象或 `default`.

        Raises:
            ClientOperationError: 缓存里的文本不是合法 JSON.
            ClientConfigError: 未安装 `orjson`.
            ClientError: 读取阶段的连接、超时或命令失败.
        """
        raw = self.get(key)
        if raw is None:
            return default
        return _json_loads(raw, key)

    def set_json(self, key: Any, value: Any, *, expire: int | None = None, retry: bool | None = None) -> bool:
        """以 JSON 文本写入对象.

        设计逻辑：先序列化再调用 `set()`，序列化失败不会触碰 Redis；
        写入的键值与普通字符串接口一致，读取时必须用 `get_json()` 或手动解析.
        写命令默认是否重试由 `retry_writes` 控制.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            value (Any): 可 JSON 序列化的对象.
            expire (int | None, optional): 过期秒数，必须 `>= 1`.
            retry (bool | None, optional): 是否重试；`None` 走 `retry_writes`.

        Returns:
            bool: 是否写入成功.

        Raises:
            ClientOperationError: 对象不可 JSON 序列化.
            ClientConfigError: 未安装 `orjson`，或 `expire` 不是正整数.
            ClientError: 写入阶段的连接、超时或命令失败.
        """
        text = _json_dumps(value)
        return self.set(key, text, expire=expire, retry=retry)

    def lock(
        self,
        name: Any,
        *,
        timeout: float = 10.0,
        blocking_timeout: float | None = None,
    ) -> Any:
        """获取分布式锁对象.

        设计逻辑：锁的获取、续期与释放由 redis-py 的 `Lock` 负责，
        本客户端只负责注入连接池与统一前缀；因此锁操作不经过重试与熔断，
        避免把锁语义包进另一层不可见的重试.
        返回的 `Lock` 是有状态的，不能跨线程共享，每个线程应各建一个实例.

        Args:
            name (Any): 锁名，会自动加 `key` 前缀.
            timeout (float, optional): 锁自动释放秒数，必须 `> 0`.
            blocking_timeout (float | None, optional): 获取锁的最长等待秒数，
                必须 `>= 0`；`None` 表示由驱动默认行为决定.

        Returns:
            Any: redis-py 的 `Lock` 对象，用 `with` 使用.

        Raises:
            ClientConfigError: 参数不合法，或缺少 `redis` 依赖.
            ClientStateError: 客户端已关闭或跨进程使用.
        """
        require_number(timeout, "RdsClient.lock timeout", minimum=0, exclusive_min=True)
        if blocking_timeout is not None:
            require_number(blocking_timeout, "RdsClient.lock blocking_timeout", minimum=0)
        with self._observed("lock"):
            return self._ensure_client().lock(
                self._prefixed(name),
                timeout=timeout,
                blocking_timeout=blocking_timeout,
            )

    def pubsub(self, **kwargs: Any) -> Any:
        """创建 `PubSub` 对象.

        设计逻辑：`PubSub` 会持有独立连接与内部状态，生命周期由调用方管理；
        本客户端只注入连接池与观测事件，不代理后续读写，所以消息异常不会
        经过统一错误映射与重试.
        频道名同样不套 `key_prefix`，与 `publish()` 保持一致.
        `PubSub` 不是线程安全的，一个对象只在一个线程里使用.

        Args:
            **kwargs: 传给 redis-py `PubSub` 构造器的参数.

        Returns:
            Any: redis-py 的 `PubSub` 对象.

        Raises:
            ClientStateError: 客户端已关闭或跨进程使用.
            ClientConfigError: 缺少 `redis` 依赖.
            ClientError: 创建对象时连接池初始化失败.

        Note:
            `PubSub` 的消息读取与关闭由调用方负责，异常是 redis-py 异常，
            不经过本客户端的重试与熔断.
            用完需自行调用 `close()`.
        """
        with self._observed("pubsub"):
            # redis-py 的 `pubsub` 没有类型桩；先转成可调用对象再调用，避免触发无类型调用检查.
            factory = cast("Callable[..., Any]", self._ensure_client().pubsub)
            return factory(**kwargs)

    def close(self) -> None:
        """关闭连接池，可重复调用.

        在 fork 出的子进程里只将引用置空，不关闭继承的连接池.
        子进程也不能先获取锁：fork 瞬间锁可能被父进程其它线程持有，
        子进程获取该锁会无限等待.

        设计逻辑：关闭失败时恢复 `_closed` 并把客户端放回，调用方可以重试；
        只有成功关闭后才清空引用，避免半关闭状态被误判为可用.

        Args:
            无.

        Returns:
            无.

        Raises:
            Exception: 驱动关闭连接池时抛出的异常；引用已恢复，可再次调用.
        """
        if self._is_foreign_process():
            self._closed = True
            self._client = None
            self._logger.debug("forked child detected; discarding inherited Redis client without closing")
            return
        with self._lock:
            if self._closed or self._closing:
                return
            self._closing = True
            self._generation += 1
            client = self._client
        if client is None:
            with self._lock:
                self._closed = True
                self._closing = False
            return
        try:
            client.close()
        except BaseException:
            with self._lock:
                if self._client is None:
                    self._client = client
                self._closed = False
                self._closing = False
            raise
        with self._lock:
            if self._client is client:
                self._client = None
            self._closed = True
            self._closing = False

    def __enter__(self) -> Self:
        """进入上下文时启动并返回资源.

        设计逻辑：上下文语义等价于显式 `start()`，让连接池生命周期与
        `with` 语句对齐；退出时必须调用 `close()` 释放连接.

        Args:
            无.

        Returns:
            Self: 已启动的自身.

        Raises:
            ClientStateError: 客户端已关闭或跨进程使用.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        self._ensure_client()
        return self

    def __exit__(self, *exc: object) -> None:
        """退出上下文时关闭资源.

        设计逻辑：无论 `with` 体内是否抛异常都关闭连接池；
        关闭异常会替换原始异常，这是上下文管理器的标准语义.

        Args:
            *exc: 上下文管理器协议传入的异常三元组，本实现不区分类型.

        Returns:
            无.

        Raises:
            Exception: 关闭连接池失败时原样抛出.
        """
        self.close()
