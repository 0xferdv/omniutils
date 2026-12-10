#!/usr/bin/python3

# @Author : 0xfe
# @File   : meta.py
# @Time   : 2026/12/05

"""Redis 连接配置与同步/异步共享逻辑.

职责：定义不可变的 `RdsMeta`，并提供 `_RdsShared`，集中 `key` 前缀、
写入尝试次数、驱动参数翻译与异常映射.
依赖方向：只依赖客户端基类、校验工具、helpers 与 resilience，
不依赖具体同步/异步客户端.
关键取舍：连接参数与策略在构造期一次校验；口令字段不进入 repr；
本地连接池耗尽单独归类，不重试也不计入熔断.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientPoolExhaustedError,
    ClientTimeoutError,
)
from omniutils.client.meta import MetaBase, require_bool, require_int, require_number, require_text
from omniutils.client.rds.helpers import _load_redis
from omniutils.client.resilience import CircuitBreaker, CircuitConfig, RetryPolicy


@dataclass(frozen=True)
class RdsMeta(MetaBase):
    """Redis 连接与策略配置.

    不可变 dataclass，所有校验在构造期完成，配置错误不会拖到第一次命令.
    `password` 标记 `repr=False`，`describe()` 与异常日志不会输出口令；
    `key_prefix` 在客户端层统一拼接，调用方无需在每个键上重复前缀.

    设计逻辑：连接参数与重试/熔断策略放在同一对象里，注册表可以用相等性
    判断同名客户端是否可复用；不可变对象也可安全地在线程或事件循环间共享.
    TLS 与 CA 路径在这里一次校验，避免驱动在第一次建连时才报模糊错误.

    Args:
        host (str): 主机名，必填且不能为空.
        port (int): 端口，必填，取值 `[1, 65535]`.
        db (int): 数据库编号，必填，必须 `>= 0`.
        password (str): 口令，必填；无认证时显式传空串.
        username (str | None, optional): ACL 用户名，默认 `None`.
        decode_responses (bool, optional): 响应是否解码成 `str`，默认 `True`.
        max_connections (int, optional): 连接池上限，默认 10，必须 `>= 1`.
        socket_timeout (float, optional): 单次命令超时秒数，默认 5.0，必须 `> 0`.
        socket_connect_timeout (float, optional): 建连超时秒数，默认 5.0，必须 `> 0`.
        health_check_interval (int, optional): 空闲连接健康检查间隔，默认 30，
            `0` 表示关闭.
        key_prefix (str, optional): 所有 `key` 的统一前缀，默认空串.
        ssl (bool, optional): 是否启用 TLS，默认 `False`.
        ssl_ca_certs (str, optional): CA 文件路径，默认空串；
            非空时必须同时设置 `ssl=True`.
        retry_writes (bool, optional): 写命令是否允许自动重试，默认 `False`.
        retry (RetryPolicy, optional): 重试策略，默认 `RetryPolicy()`.
        circuit (CircuitConfig, optional): 熔断策略，默认 `CircuitConfig()`.

    Returns:
        RdsMeta: 校验通过后构造出的不可变配置实例.

    Raises:
        ClientConfigError: 任一字段不合法.

    Attributes:
        host (str): 主机名.
        port (int): 端口.
        db (int): 数据库编号.
        password (str): 口令，无认证时显式传空串.
        username (str | None): ACL 用户名，无则 `None`.
        decode_responses (bool): 是否让驱动把响应解码成 `str`.
        max_connections (int): 连接池上限.
        socket_timeout (float): 单次命令超时秒数.
        socket_connect_timeout (float): 建连超时秒数.
        health_check_interval (int): 驱动空闲连接健康检查间隔秒数，0 关闭.
        key_prefix (str): 所有 `key` 的统一前缀.
        ssl (bool): 是否启用 TLS.
        ssl_ca_certs (str): CA 文件路径，空串用系统信任库.
        retry_writes (bool): 写命令是否允许自动重试.
        retry (RetryPolicy): 重试策略.
        circuit (CircuitConfig): 熔断策略.
    """

    host: str
    port: int
    db: int
    password: str = field(repr=False)
    username: str | None = None
    decode_responses: bool = True
    max_connections: int = 10
    socket_timeout: float = 5.0
    socket_connect_timeout: float = 5.0
    health_check_interval: int = 30
    key_prefix: str = ""
    ssl: bool = False
    ssl_ca_certs: str = ""
    retry_writes: bool = False
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    circuit: CircuitConfig = field(default_factory=CircuitConfig)

    def __post_init__(self) -> None:
        """校验连接、TLS 与重试/熔断参数.

        设计逻辑：frozen dataclass 只在构造期有机会校验，端口范围、超时正数、
        `ssl_ca_certs` 与 `ssl` 的依赖关系都必须在建连前失败，而不是等驱动
        抛出难以归因的错误.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientConfigError: 主机、端口、数据库、凭据、超时、连接数、
                TLS 配置或重试/熔断策略任一不合法.
        """
        require_text(self.host, "RdsMeta.host")
        require_int(self.port, "RdsMeta.port", minimum=1, maximum=65535)
        require_int(self.db, "RdsMeta.db", minimum=0)
        require_text(self.password, "RdsMeta.password", allow_empty=True)
        if self.username is not None:
            require_text(self.username, "RdsMeta.username", allow_empty=True)
        require_bool(self.decode_responses, "RdsMeta.decode_responses")
        require_int(self.max_connections, "RdsMeta.max_connections", minimum=1)
        require_number(self.socket_timeout, "RdsMeta.socket_timeout", minimum=0, exclusive_min=True)
        require_number(self.socket_connect_timeout, "RdsMeta.socket_connect_timeout", minimum=0, exclusive_min=True)
        require_int(self.health_check_interval, "RdsMeta.health_check_interval", minimum=0)
        require_text(self.key_prefix, "RdsMeta.key_prefix", allow_empty=True)
        require_bool(self.ssl, "RdsMeta.ssl")
        require_text(self.ssl_ca_certs, "RdsMeta.ssl_ca_certs", allow_empty=True)
        if self.ssl_ca_certs and not self.ssl:
            raise ClientConfigError("RdsMeta.ssl_ca_certs requires ssl=True")
        require_bool(self.retry_writes, "RdsMeta.retry_writes")
        if not isinstance(self.retry, RetryPolicy):
            raise ClientConfigError("RdsMeta.retry must be a RetryPolicy")
        if not isinstance(self.circuit, CircuitConfig):
            raise ClientConfigError("RdsMeta.circuit must be a CircuitConfig")


class _RdsShared:
    """同步/异步实现共用的配置、`key` 前缀与异常映射.

    设计逻辑：本类不持有连接，只持有不可变配置与线程安全熔断器；
    连接池由同步/异步子类各自创建，因此线程锁与事件循环锁不会混用.
    `key` 前缀、写入类型校验与错误映射放在这里，保证两端语义一致.
    """

    def __init__(self, meta: RdsMeta, *, logger: Any = None) -> None:
        if not isinstance(meta, RdsMeta):
            raise ClientConfigError(f"{type(self).__name__} requires RdsMeta; got {type(meta).__name__}")
        self._meta = meta
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        self._breaker = CircuitBreaker(meta.circuit, name=type(self).__name__, logger=self._logger)

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，便于观测.

        设计逻辑：返回内部同一实例而不是快照，健康检查与指标导出读取到的
        状态与命令路径一致；熔断器自身线程安全，异步端也可安全读取.

        Args:
            无.

        Returns:
            CircuitBreaker: 客户端构造时创建的熔断器.
        """
        return self._breaker

    def _prefixed(self, key: Any) -> Any:
        """给 `key` 加上配置的统一前缀.

        设计逻辑：前缀在客户端层统一拼接，避免每个调用点重复处理；
        `bytes` / `bytearray` / `memoryview` 键保持二进制类型，
        `str` / `int` / `float` 键保持文本表示，防止驱动在
        `decode_responses=True` 时出现类型混用.
        键类型不合法时无论是否配置前缀都立即报错：没有前缀时 redis-py 会对
        `None` / `dict` 抛 `DataError`，有前缀时 f-string 又会把它们静默变成
        `"None"` / `"{'a': 1}"`，导致同一段代码按配置不同而读写错误的键.

        Args:
            key (Any): 原始 `key`，允许 `str` / `bytes` / `bytearray` /
                `memoryview` / `int` / `float`（`bool` 除外）.

        Returns:
            Any: 加前缀后的同类型键；未配置前缀时原样返回.

        Raises:
            ClientConfigError: 键类型不受支持（含 `bool`）.
        """
        if isinstance(key, bool) or not isinstance(key, (str, bytes, bytearray, memoryview, int, float)):
            raise ClientConfigError(
                f"Redis key must be str/bytes/bytearray/memoryview/int/float; got {type(key).__name__}"
            )
        if isinstance(key, (bytearray, memoryview)):
            key = bytes(key)
        prefix = self._meta.key_prefix
        if not prefix:
            return key
        if isinstance(key, bytes):
            return prefix.encode("utf-8") + key
        return f"{prefix}{key}"

    def _attempts(self, *, write: bool, retry: bool | None) -> int:
        """计算一次逻辑命令允许的尝试次数.

        设计逻辑：读命令天然可重试；写命令是否重试由 `retry_writes` 控制，
        因为连接中断时无法确认服务端是否已执行，重复写入可能产生副作用.
        显式 `retry` 覆盖配置，由调用方承担幂等责任.

        Args:
            write (bool): 是否为写命令.
            retry (bool | None): 调用方显式覆盖；`None` 走配置默认.

        Returns:
            int: 总尝试次数，至少为 1.
        """
        should_retry = (self._meta.retry_writes if write else True) if retry is None else bool(retry)
        return self._meta.retry.attempts if should_retry else 1

    def _map_error(self, err: Exception, operation: str) -> ClientError:
        """把 redis-py 异常映射成稳定的 `ClientError` 子类.

        设计逻辑：本地连接池达到上限时 redis-py 抛 `MaxConnectionsError`
        （`ConnectionError` 子类），属于本地资源压力，必须先归类为
        `ClientPoolExhaustedError`，不能按后端故障重试或计入熔断.
        按异常类型而不是文案识别，驱动改错误消息不会把池耗尽误判成后端故障.
        其余超时与连接错误再按驱动类型映射，未知异常归为操作错误.

        Args:
            err (Exception): redis-py 抛出的原始异常.
            operation (str): 命令名，用于错误消息.

        Returns:
            ClientError: 对应的客户端异常.

        Raises:
            ClientConfigError: 未安装 `redis`，无法判断异常类型.
        """
        redis = _load_redis()
        if isinstance(err, redis.TimeoutError):
            return ClientTimeoutError(f"Redis {operation} timed out: {err}")
        if isinstance(err, redis.ConnectionError):
            # redis-py 在本地连接池达到 max_connections 时抛 MaxConnectionsError.
            # 这是本地资源压力，不能按后端故障重试或计入熔断.
            max_connections = getattr(redis, "MaxConnectionsError", None)
            if max_connections is not None and isinstance(err, max_connections):
                return ClientPoolExhaustedError(f"Redis {operation} connection pool exhausted: {err}")
            return ClientConnectionError(f"Redis {operation} connection failed: {err}")
        if isinstance(err, redis.RedisError):
            return ClientOperationError(f"Redis {operation} failed: {err}")
        return ClientOperationError(f"Redis {operation} unexpected error: {type(err).__name__}: {err}")

    def _redis_kwargs(self) -> dict[str, Any]:
        """把 `RdsMeta` 翻译成 redis-py 客户端构造参数.

        设计逻辑：空口令与空用户名转成 `None`，避免向服务端发送空认证；
        `ssl_ca_certs` 只在启用 TLS 时传入，未启用时忽略以贴合 redis-py 的参数约束.
        所有资源上限（连接数、超时、健康检查）都来自配置，不使用驱动默认值.

        Args:
            无.

        Returns:
            dict[str, Any]: 可直接展开给 `Redis` / `asyncio.Redis` 的参数.
        """
        kwargs: dict[str, Any] = {
            "host": self._meta.host,
            "port": self._meta.port,
            "db": self._meta.db,
            "password": self._meta.password or None,
            "username": self._meta.username or None,
            "decode_responses": self._meta.decode_responses,
            "max_connections": self._meta.max_connections,
            "socket_timeout": self._meta.socket_timeout,
            "socket_connect_timeout": self._meta.socket_connect_timeout,
            "health_check_interval": self._meta.health_check_interval,
        }
        if self._meta.ssl:
            kwargs["ssl"] = True
            if self._meta.ssl_ca_certs:
                kwargs["ssl_ca_certs"] = self._meta.ssl_ca_certs
        return kwargs
