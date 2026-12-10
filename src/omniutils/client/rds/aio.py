#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步 Redis 客户端.

职责：提供 `RdsAsyncClient`，在事件循环内执行 Redis 命令，并统一处理
前缀、重试、熔断、错误映射与观测.
依赖方向：依赖 helpers / meta 与异步注册表；不依赖同步实现.
关键取舍：客户端绑定创建时的事件循环，跨 loop/进程直接报错；
重试等待使用 `asyncio.sleep`；写命令默认仍由 `retry_writes` 控制.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Callable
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
from omniutils.client.registry import AsyncClientRegistry
from omniutils.client.retry_runner import run_async

if TYPE_CHECKING:
    import redis


class RdsAsyncClient(AsyncClientRegistry, _RdsShared):
    """异步 Redis 客户端，绑定创建时的事件循环.

    设计逻辑：`redis.asyncio.Redis` 的连接池与后台任务绑定事件循环，
    本类在首次使用时记录 loop 与 pid，跨 loop 或跨进程复用直接报错.
    建池由 `asyncio.Lock` 单飞；重试等待用 `asyncio.sleep`，不阻塞事件循环；
    熔断器仍用线程锁，指标读取与同步端保持同样语义.

    Args:
        meta (RdsMeta): 连接与策略配置.
        logger (Any, optional): 注入的 logger；未传时按类名创建.
        client (Any, optional): 测试时注入的 `redis.asyncio.Redis`，
            生产路径通常为 `None`.

    Returns:
        RdsAsyncClient: 构造出的异步客户端实例.

    Raises:
        ClientConfigError: `meta` 不是 `RdsMeta`.
    """

    def __init__(self, meta: RdsMeta, *, logger: Any = None, client: Any = None) -> None:
        """初始化客户端，此时不建立连接.

        设计逻辑：构造只做内存赋值，不绑定事件循环也不创建异步客户端；
        这样允许在同步启动流程中登记配置，再在目标 loop 里 `start()` / `open()`.
        `client` 注入点用于测试与复用已有异步连接池.

        Args:
            meta (RdsMeta): 连接与策略配置，必须是 `RdsMeta`.
            logger (Any, optional): 注入的 logger；未传时按类名创建.
            client (Any, optional): 已构造的 `redis.asyncio.Redis`，测试时可注入.

        Returns:
            无.

        Raises:
            ClientConfigError: `meta` 不是 `RdsMeta`.
        """
        super().__init__(meta, logger=logger)
        self._lock = asyncio.Lock()
        self._client = client
        self._closed = False
        self._closing = False
        # 与同步实现一致：关闭动作推进世代，用于识别与关闭重叠的在途命令.
        self._generation = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._started = False

    @property
    def meta(self) -> RdsMeta:
        """构造时的配置对象.

        设计逻辑：配置不可变，直接返回同一对象；注册表与健康检查据此
        判断同名客户端能否复用、读取前缀与重试参数.

        Args:
            无.

        Returns:
            RdsMeta: 构造时传入的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        设计逻辑：要求已启动、未关闭，且创建时的 pid 与当前进程一致；
        fork 子进程继承的异步连接池不可用，必须重新初始化.

        Args:
            无.

        Returns:
            bool: 已建立且属于当前进程为 `True`.
        """
        return self._started and not self._closed and (self._pid is None or self._pid == os.getpid())

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        """客户端绑定的事件循环，尚未启动时为 `None`.

        设计逻辑：注册表据此判断实例能否在当前 loop 关闭或复用；
        绑定发生在首次 `_ensure_loop()`，之后不再改变.

        Args:
            无.

        Returns:
            asyncio.AbstractEventLoop | None: 绑定的事件循环.
        """
        return self._loop

    async def start(self) -> Self:
        """建立异步连接池，幂等.

        设计逻辑：首次调用时绑定当前事件循环并在 `asyncio.Lock` 内建池，
        后续并发调用看到已有客户端就直接返回；跨 loop 调用会报错，
        因为连接池不能迁移到另一个事件循环.

        Args:
            无.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            ClientStateError: 客户端已关闭，或跨事件循环/进程复用.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        await self._ensure_client()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        设计逻辑：关闭标记在锁内切换，注册表据此拒绝复用；
        关闭失败时恢复为 `False`，允许调用方重试释放资源.

        Args:
            无.

        Returns:
            bool: 已关闭为 `True`.
        """
        return self._closed

    def _ensure_loop(self) -> None:
        """绑定并校验当前事件循环与进程.

        设计逻辑：首次调用记录 loop 与 pid，之后每次操作都校验；
        异步连接池、锁与后台任务都不能跨 loop 复用，提前报错比在错误
        loop 上等待更安全.
        同 loop 的并发调用无竞争，不需要加锁.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientStateError: 当前 loop 或进程与绑定值不一致.
        """
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
            self._pid = os.getpid()
            return
        if loop is not self._loop or os.getpid() != self._pid:
            raise ClientStateError("RdsAsyncClient cannot be reused across event loops or processes")

    async def _ensure_client(self) -> redis.asyncio.Redis:
        """返回可用异步连接池，必要时在锁内创建.

        设计逻辑：已注入或已建好的客户端只做关闭检查并标记 `started`，
        避免健康检查误报未启动；未建池时在 `asyncio.Lock` 内二次检查，
        保证同一 loop 上的并发启动只创建一套连接池.
        建池前先校验 loop 绑定，跨 loop 调用不会创建出无法使用的客户端.

        Args:
            无.

        Returns:
            redis.asyncio.Redis: 已创建的异步客户端.

        Raises:
            ClientStateError: 客户端已关闭，或跨事件循环/进程复用.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        self._ensure_loop()
        client = self._client
        if client is not None:
            if self._closed or self._closing:
                raise ClientStateError(f"{type(self).__name__} is closed")
            # 注入或已建好的客户端也要标记 `started`，否则健康检查会误报未启动.
            self._started = True
            return cast("redis.asyncio.Redis", client)
        async with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("RdsAsyncClient is closed")
            if self._client is None:
                redis_mod = _load_redis()
                self._client = redis_mod.asyncio.Redis(**self._redis_kwargs())
            self._started = True
            return cast("redis.asyncio.Redis", self._client)

    def _check_operation(self, generation: int, cause: BaseException | None = None) -> None:
        """若命令期间发生关闭动作，转成不可重试的本地状态错误.

        与同步实现一致：`_generation` 只在事件循环线程内、`_lock` 下修改，
        命令也运行在同一循环，读取计数无需再加锁.

        Args:
            generation (int): 命令开始时记录的关闭世代.
            cause (BaseException | None): 触发检查的原始异常.

        Raises:
            ClientStateError: 命令与关闭动作重叠.
        """
        if self._generation != generation or self._closed or self._closing:
            raise ClientStateError("RdsAsyncClient was closed during the operation") from cause

    async def _run(
        self,
        operation: str,
        func: Callable[[Any], Any],
        *,
        write: bool = False,
        retry: bool | None = None,
    ) -> Any:
        """执行一次异步 Redis 命令，统一处理熔断、重试与观测.

        设计逻辑：单次尝试内部先做异常映射，`run_async` 只对映射后的
        `_FAILURE_ON` 重试；熔断器包住整个逻辑调用，重试中的单次失败不会
        重复累计.
        `ClientPoolExhaustedError` 既不是可重试错误也不计入熔断.
        等待用 `asyncio.sleep`，取消异常穿过重试层，不会被误判为可重试错误.

        Args:
            operation (str): 命令名，用于日志与事件.
            func (Callable[[Any], Any]): 接收驱动客户端、返回 awaitable 的可调用对象.
            write (bool, optional): 是否为写命令，决定默认是否重试.
            retry (bool | None, optional): 显式覆盖重试策略；`None` 走配置默认.

        Returns:
            Any: `await func()` 的结果.

        Raises:
            ClientError: 映射后的命令失败.
            ClientCircuitOpenError: 熔断器打开.
            ClientStateError: 客户端已关闭或跨事件循环/进程使用.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        started = time.perf_counter()
        try:
            client = await self._ensure_client()
            async with self._lock:
                if self._closed or self._closing:
                    # 在 try 内抛出是为了让 failure 事件与其它建连失败保持一致.
                    raise ClientStateError("RdsAsyncClient is closed")  # noqa: TRY301
                generation = self._generation
        except BaseException as err:
            self._emit(operation, "failure", duration=time.perf_counter() - started, error=type(err).__name__)
            raise
        attempts = self._attempts(write=write, retry=retry)

        async def invoke() -> Any:
            self._check_operation(generation)
            try:
                return await func(client)
            except ClientError as err:
                self._check_operation(generation, err)
                raise
            except Exception as err:
                self._check_operation(generation, err)
                raise self._map_error(err, operation) from err

        outcome = "failure"
        error = ""
        try:
            async with self._breaker.async_guard(failure_on=_FAILURE_ON):
                result = await run_async(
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

    async def get(self, key: Any, default: Any = None) -> Any:
        """读取字符串缓存.

        设计逻辑：Redis 对不存在的键返回 `None`，这里统一替换为 `default`；
        无法区分“键不存在”和“键存在但值为空”，需要区分时先用 `exists()`.

        Args:
            key (Any): 缓存 `key`，会自动加 `key_prefix`.
            default (Any, optional): `key` 不存在时的返回值，默认 `None`.

        Returns:
            Any: 缓存值或 `default`.

        Raises:
            ClientError: 连接、超时或命令失败；熔断打开时为
                `ClientCircuitOpenError`.
        """
        value = await self._run("GET", lambda client: client.get(self._prefixed(key)))
        return default if value is None else value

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
        _check_value(value, "RdsAsyncClient.set value")
        if nx and xx:
            raise ClientConfigError("RdsAsyncClient.set nx and xx cannot both be True")
        if expire is not None:
            # Redis 的 `EX` 只接受整数秒.
            # 0.5 会被截断成 0，并在服务端报 invalid expire.
            require_int(expire, "RdsAsyncClient.set expire", minimum=1)
        return bool(
            await self._run(
                "SET",
                lambda client: client.set(self._prefixed(key), value, ex=expire, nx=nx, xx=xx),
                write=True,
                retry=retry,
            )
        )

    async def delete(self, *keys: Any, retry: bool | None = None) -> int:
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
        return int(await self._run("DEL", lambda client: client.delete(*names), write=True, retry=retry))

    async def exists(self, key: Any) -> bool:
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
        return bool(await self._run("EXISTS", lambda client: client.exists(self._prefixed(key))))

    async def expire(self, key: Any, seconds: int, *, retry: bool | None = None) -> bool:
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
        require_int(seconds, "RdsAsyncClient.expire seconds", minimum=1)
        return bool(
            await self._run(
                "EXPIRE",
                lambda client: client.expire(self._prefixed(key), seconds),
                write=True,
                retry=retry,
            )
        )

    async def incr(self, key: Any, amount: int = 1, *, retry: bool | None = None) -> int:
        """自增计数，非幂等.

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
        require_int(amount, "RdsAsyncClient.incr amount")
        return int(
            await self._run(
                "INCRBY",
                lambda client: client.incrby(self._prefixed(key), amount),
                write=True,
                retry=retry,
            )
        )

    async def aeval(
        self,
        script: str,
        numkeys: int,
        *args: Any,
        retry: bool | None = None,
    ) -> Any:
        """异步执行一段 Lua 脚本.

        前 `numkeys` 个参数被视为 Redis 键，统一加 `key_prefix`；其余参数原样
        传给脚本。键与参数都限制为标量，避免 `dict` 被驱动静默转成不可读字符串.
        脚本本身不做本地缓存，每次发送 `EVAL`；等待由 `asyncio` 驱动，不阻塞事件循环.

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
            asyncio.CancelledError: 调用方取消，原样传播.

        设计逻辑：`numkeys` 与参数个数在本地先校验，避免驱动在拼接命令时
        报出难以理解的错误；键类型在拼接前缀之前校验，避免 `key_prefix`
        把非字符串键转成字符串后绕过检查；`write=True` 让默认重试策略与
        其它写命令保持一致.
        """
        if not isinstance(script, str) or not script:
            raise ClientConfigError("RdsAsyncClient.aeval script must be a non-empty string")
        require_int(numkeys, "RdsAsyncClient.aeval numkeys", minimum=0)
        if numkeys > len(args):
            raise ClientConfigError(f"RdsAsyncClient.aeval requires at least {numkeys} arguments; got {len(args)}")
        raw_keys = args[:numkeys]
        for key in raw_keys:
            _check_value(key, "RdsAsyncClient.aeval key")
        keys = [self._prefixed(key) for key in raw_keys]
        script_args = args[numkeys:]
        for arg in script_args:
            _check_value(arg, "RdsAsyncClient.aeval argument")
        return await self._run(
            "EVAL",
            lambda client: client.eval(script, numkeys, *keys, *script_args),
            write=True,
            retry=retry,
        )

    async def hget(self, name: Any, key: Any, default: Any = None) -> Any:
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
        value = await self._run("HGET", lambda client: client.hget(self._prefixed(name), key))
        return default if value is None else value

    async def hset(self, name: Any, key: Any, value: Any, *, retry: bool | None = None) -> int:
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
        _check_value(value, "RdsAsyncClient.hset value")
        return int(
            await self._run(
                "HSET",
                lambda client: client.hset(self._prefixed(name), key, value),
                write=True,
                retry=retry,
            )
        )

    async def hdel(self, name: Any, *keys: Any, retry: bool | None = None) -> int:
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
            await self._run(
                "HDEL",
                lambda client: client.hdel(self._prefixed(name), *keys),
                write=True,
                retry=retry,
            )
        )

    async def hgetall(self, name: Any) -> dict[Any, Any]:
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
        value = await self._run("HGETALL", lambda client: client.hgetall(self._prefixed(name)))
        return dict(value or {})

    async def lpush(self, key: Any, *values: Any, retry: bool | None = None) -> int:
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
            _check_value(value, "RdsAsyncClient.lpush value")
        return int(
            await self._run(
                "LPUSH",
                lambda client: client.lpush(self._prefixed(key), *values),
                write=True,
                retry=retry,
            )
        )

    async def rpush(self, key: Any, *values: Any, retry: bool | None = None) -> int:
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
            _check_value(value, "RdsAsyncClient.rpush value")
        return int(
            await self._run(
                "RPUSH",
                lambda client: client.rpush(self._prefixed(key), *values),
                write=True,
                retry=retry,
            )
        )

    async def lpop(self, key: Any, count: int | None = None, *, retry: bool | None = None) -> Any:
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
            require_int(count, "RdsAsyncClient.lpop count", minimum=1)
        return await self._run(
            "LPOP",
            lambda client: client.lpop(self._prefixed(key), count=count),
            write=True,
            retry=retry,
        )

    async def rpop(self, key: Any, count: int | None = None, *, retry: bool | None = None) -> Any:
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
            require_int(count, "RdsAsyncClient.rpop count", minimum=1)
        return await self._run(
            "RPOP",
            lambda client: client.rpop(self._prefixed(key), count=count),
            write=True,
            retry=retry,
        )

    async def llen(self, key: Any) -> int:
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
        return int(await self._run("LLEN", lambda client: client.llen(self._prefixed(key))))

    async def publish(self, channel: Any, message: Any, *, retry: bool | None = None) -> int:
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
        _check_value(message, "RdsAsyncClient.publish message")
        return int(await self._run("PUBLISH", lambda client: client.publish(channel, message), write=True, retry=retry))

    async def ping(self) -> bool:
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
            return bool(await self._run("PING", lambda client: client.ping()))
        except ClientError:
            return False

    async def get_json(self, key: Any, default: Any = None) -> Any:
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
        raw = await self.get(key)
        if raw is None:
            return default
        return _json_loads(raw, key)

    async def set_json(self, key: Any, value: Any, *, expire: int | None = None, retry: bool | None = None) -> bool:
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
        return await self.set(key, text, expire=expire, retry=retry)

    async def lock(
        self,
        name: Any,
        *,
        timeout: float = 10.0,  # noqa: ASYNC109 - 超时语义由调用方显式控制
        blocking_timeout: float | None = None,
    ) -> Any:
        """获取异步分布式锁对象.

        设计逻辑：锁的获取、续期与释放由 redis-py 异步 `Lock` 负责，
        本客户端只负责注入连接池与统一前缀；因此锁操作不经过重试与熔断.
        返回的 `Lock` 是有状态的，不能跨任务共享，每个任务应各建一个实例.
        `timeout` 是锁的自动释放时间，不是本次等待锁的最长时限.

        Args:
            name (Any): 锁名，会自动加 `key` 前缀.
            timeout (float, optional): 锁自动释放秒数，必须 `> 0`.
            blocking_timeout (float | None, optional): 获取锁的最长等待秒数，
                必须 `>= 0`；`None` 表示由驱动默认行为决定.

        Returns:
            Any: redis-py 的异步 `Lock` 对象，用 `async with` 使用.

        Raises:
            ClientConfigError: 参数不合法，或缺少 `redis` 依赖.
            ClientStateError: 客户端已关闭或跨事件循环/进程使用.
        """
        require_number(timeout, "RdsAsyncClient.lock timeout", minimum=0, exclusive_min=True)
        if blocking_timeout is not None:
            require_number(blocking_timeout, "RdsAsyncClient.lock blocking_timeout", minimum=0)
        async with self._aobserved("lock"):
            client = await self._ensure_client()
            return client.lock(
                self._prefixed(name),
                timeout=timeout,
                blocking_timeout=blocking_timeout,
            )

    async def pubsub(self, **kwargs: Any) -> Any:
        """创建异步 `PubSub` 对象.

        设计逻辑：`PubSub` 持有独立连接与内部状态，生命周期由调用方管理；
        本客户端只注入连接池与观测事件，不代理后续读写，所以消息异常不会
        经过统一错误映射与重试.
        频道名同样不套 `key_prefix`，与 `publish()` 保持一致.
        一个对象只在一个任务里使用，避免并发读写内部状态.

        Args:
            **kwargs: 传给 redis-py `PubSub` 构造器的参数.

        Returns:
            Any: redis-py 的异步 `PubSub` 对象.

        Raises:
            ClientStateError: 客户端已关闭或跨事件循环/进程使用.
            ClientConfigError: 缺少 `redis` 依赖.
            ClientError: 创建对象时连接池初始化失败.

        Note:
            消息读取与关闭由调用方负责，异常是 redis-py 异常，
            不经过本客户端的重试与熔断.
        """
        async with self._aobserved("pubsub"):
            client = await self._ensure_client()
            return client.pubsub(**kwargs)

    async def aclose(self) -> None:
        """关闭连接池，可重复调用.

        关闭被取消或失败时恢复可重试状态，不在资源尚未释放时清空引用.

        设计逻辑：先校验当前事件循环与进程，跨 loop 关闭会破坏驱动内部任务，
        直接拒绝；关闭在锁外执行，失败时把客户端放回并恢复 `_closed=False`，
        调用方可以重试，成功后才清空引用.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientStateError: 在当前 loop 之外调用，或实例跨进程使用.
            asyncio.CancelledError: 关闭过程被取消，引用保持可重试.
            Exception: 驱动关闭连接池时抛出的异常.
        """
        self._ensure_loop()
        if self._closed:
            return
        async with self._lock:
            if self._closed or self._closing:
                return
            # 先推进世代并标记关闭中：与本次关闭重叠的在途命令会收到
            # ClientStateError，而不是对已关闭的连接池重试.
            self._closing = True
            self._generation += 1
            client = self._client
        if client is None:
            async with self._lock:
                self._closed = True
                self._closing = False
            return
        try:
            await client.aclose()
        except BaseException:
            async with self._lock:
                if self._client is None:
                    self._client = client
                self._closed = False
                self._closing = False
            raise
        async with self._lock:
            if self._client is client:
                self._client = None
            self._closed = True
            self._closing = False

    async def __aenter__(self) -> Self:
        """进入异步上下文时启动并返回资源.

        设计逻辑：上下文语义等价于显式 `start()`，让连接池生命周期与
        `async with` 语句对齐；退出时必须调用 `aclose()` 释放连接.

        Args:
            无.

        Returns:
            Self: 已启动的自身.

        Raises:
            ClientStateError: 客户端已关闭或跨事件循环复用.
            ClientConfigError: 缺少 `redis` 依赖.
        """
        await self._ensure_client()
        return self

    async def __aexit__(self, *exc: object) -> None:
        """退出异步上下文时关闭资源.

        设计逻辑：无论 `async with` 体内是否抛异常都关闭连接池；
        取消与关闭异常按 Python 上下文管理器语义传播.

        Args:
            *exc: 上下文管理器协议传入的异常三元组，本实现不区分类型.

        Returns:
            无.

        Raises:
            ClientStateError: 在当前 loop 之外调用，或实例跨进程使用.
            asyncio.CancelledError: 关闭过程被取消，引用保持可重试.
            Exception: 关闭连接池失败时原样抛出.
        """
        await self.aclose()
