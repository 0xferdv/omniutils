#!/usr/bin/python3

# @Author : 0xfe
# @File   : meta.py
# @Time   : 2026/12/05

"""SQL 连接与策略配置.

依赖方向：本模块依赖 `client.errors`、`client.meta` 与 `client.resilience`，
被同步池、异步后端与两端客户端引用，不反向依赖具体连接实现.
设计取舍：所有驱动共用一个不可变配置对象，sqlite / mysql / postgres 的字段约束
集中在 `__post_init__`，这样连接层只需读取字段，不必重复判断配置是否合法.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import parse_qs, unquote, urlsplit

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import MetaBase, require_bool, require_int, require_number, require_text
from omniutils.client.resilience import CircuitConfig, RetryPolicy

_DRIVERS = ("mysql", "sqlite", "postgres")
_SQLITE_JOURNAL_MODES = frozenset({"delete", "truncate", "persist", "memory", "wal", "off"})


def _is_private_sqlite_memory(database: str) -> bool:
    """判断 SQLite URI 是否指向需要共享缓存才能跨连接可见的内存库.

    Args:
        database (str): SQLite 数据库路径或 URI.

    Returns:
        bool: 未启用 `cache=shared` 的内存 URI 返回 True.
    """
    if not database.startswith("file:"):
        return False
    parsed = urlsplit(database)
    query = parse_qs(parsed.query, keep_blank_values=True)
    values = {key.lower(): value[-1].lower() for key, value in query.items()}
    is_memory = unquote(parsed.path).lstrip("/") == ":memory:" or values.get("mode") == "memory"
    return is_memory and values.get("cache") != "shared"


@dataclass(frozen=True)
class SqlMeta(MetaBase):
    """SQL 连接与策略配置.

    Args:
        构造参数与下方 Attributes 一一对应，所有字段都有默认值.
        驱动相关的必填语义（database/host/user/port）由 `__post_init__` 校验.

    Attributes:
        driver (Literal["mysql", "sqlite", "postgres"]): 驱动类型.
        database (str): 数据库名.
            sqlite 时是文件路径.
        host (str): MySQL/PostgreSQL 主机.
            sqlite 必须为空.
        port (int): MySQL/PostgreSQL 端口，需在 1..65535 内.
            sqlite 必须为 0.
        user (str): MySQL/PostgreSQL 用户.
            sqlite 必须为空.
        password (str): MySQL/PostgreSQL 口令.
            无口令时显式传入空串.
        charset (str): MySQL 字符集.
            PostgreSQL 接收该字段但不传给驱动；sqlite 必须为空.
        min_size (int): 连接池最小连接数.
            0 表示懒创建.
        max_size (int): 连接池最大连接数.
        connect_timeout (float): 建连超时秒数.
        read_timeout (float): 读写超时秒数.
            MySQL 使用驱动超时.
            SQLite 用作 `busy_timeout`.
            PostgreSQL 使用 `statement_timeout`.
        pool_timeout (float): 池满时等待空闲连接的超时秒数.
            与建连超时分开.
        ssl_ca (str): CA 文件路径.
            空串表示不指定.
        ssl_cert (str): 客户端证书路径.
            空串表示不指定.
        ssl_key (str): 客户端私钥路径.
            空串表示不指定.
        sqlite_journal_mode (str): SQLite `journal_mode`.
            空串保持驱动默认，可设为 `wal`.
        probe_on_checkout (bool): 借出空闲连接时是否先探活.
            默认 True，能把服务端已断开的连接挡在业务代码之前；
            关闭后每次借出可省去一次网络往返，但断连会以首次操作失败的形式暴露.
        retry (RetryPolicy): 重试策略，控制连接获取与读操作的重试次数与退避.
        circuit (CircuitConfig): 熔断策略，控制连续失败阈值与半开探测.

    设计逻辑：配置对象不可变，可以跨线程与事件循环安全共享；
    sqlite 与 mysql/postgres 的字段约束差异集中在 `__post_init__` 处理，
    避免各客户端重复判断，也让非法组合在构造期就失败.
    """

    driver: Literal["mysql", "sqlite", "postgres"] = "mysql"
    database: str = ""
    host: str = ""
    port: int = 0
    user: str = ""
    password: str = field(default="", repr=False)
    charset: str = "utf8mb4"
    min_size: int = 1
    max_size: int = 10
    connect_timeout: float = 10.0
    read_timeout: float = 30.0
    pool_timeout: float = 30.0
    ssl_ca: str = ""
    ssl_cert: str = ""
    ssl_key: str = ""
    sqlite_journal_mode: str = ""
    probe_on_checkout: bool = True
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    circuit: CircuitConfig = field(default_factory=CircuitConfig)

    def __post_init__(self) -> None:
        """校验驱动相关字段组合，sqlite 与 postgres 的约束在此集中处理.

        Raises:
            ClientConfigError: 字段组合不满足当前驱动的约束.

        设计逻辑：不同驱动的有效字段集合不同，集中校验可以给出统一的报错位置；
        sqlite 的 `:memory:` 连接彼此独立，因此这里禁止 `max_size > 1`，
        避免连接池借出后看到不同的内存库.
        """
        if self.driver not in _DRIVERS:
            raise ClientConfigError(f"SqlMeta.driver must be one of {_DRIVERS}; got {self.driver!r}")
        require_text(self.database, "SqlMeta.database")
        if self.driver == "mysql":
            require_text(self.host, "SqlMeta.host")
            require_text(self.user, "SqlMeta.user")
            require_int(self.port, "SqlMeta.port", minimum=1, maximum=65535)
            require_text(self.password, "SqlMeta.password", allow_empty=True)
            require_text(self.charset, "SqlMeta.charset")
        elif self.driver == "postgres":
            require_text(self.host, "SqlMeta.host")
            require_text(self.user, "SqlMeta.user")
            require_int(self.port, "SqlMeta.port", minimum=1, maximum=65535)
            require_text(self.password, "SqlMeta.password", allow_empty=True)
            require_text(self.charset, "SqlMeta.charset", allow_empty=True)
        else:
            require_text(self.host, "SqlMeta.host", allow_empty=True)
            require_text(self.user, "SqlMeta.user", allow_empty=True)
            require_text(self.password, "SqlMeta.password", allow_empty=True)
            require_int(self.port, "SqlMeta.port", minimum=0, maximum=0)
            require_text(self.charset, "SqlMeta.charset", allow_empty=True)
            if self.host or self.user or self.password:
                raise ClientConfigError("sqlite driver does not use host/port/user/password; leave them empty")
        require_int(self.min_size, "SqlMeta.min_size", minimum=0)
        require_int(self.max_size, "SqlMeta.max_size", minimum=1)
        if self.min_size > self.max_size:
            raise ClientConfigError(f"SqlMeta.min_size must not exceed max_size ({self.min_size} > {self.max_size})")
        require_number(self.connect_timeout, "SqlMeta.connect_timeout", minimum=0, exclusive_min=True)
        require_number(self.read_timeout, "SqlMeta.read_timeout", minimum=0, exclusive_min=True)
        require_number(self.pool_timeout, "SqlMeta.pool_timeout", minimum=0, exclusive_min=True)
        require_bool(self.probe_on_checkout, "SqlMeta.probe_on_checkout")
        for name in ("ssl_ca", "ssl_cert", "ssl_key"):
            require_text(getattr(self, name), f"SqlMeta.{name}", allow_empty=True)
        if self.ssl_key and not self.ssl_cert:
            raise ClientConfigError("SqlMeta.ssl_key requires ssl_cert")
        if self.driver == "sqlite" and any((self.ssl_ca, self.ssl_cert, self.ssl_key)):
            raise ClientConfigError("sqlite driver does not use ssl_ca/ssl_cert/ssl_key")
        require_text(self.sqlite_journal_mode, "SqlMeta.sqlite_journal_mode", allow_empty=True)
        journal_mode = self.sqlite_journal_mode.lower()
        if journal_mode:
            if self.driver != "sqlite":
                raise ClientConfigError("SqlMeta.sqlite_journal_mode only applies to the sqlite driver")
            if journal_mode not in _SQLITE_JOURNAL_MODES:
                raise ClientConfigError(
                    f"SqlMeta.sqlite_journal_mode must be one of {sorted(_SQLITE_JOURNAL_MODES)}; got {journal_mode!r}"
                )
            object.__setattr__(self, "sqlite_journal_mode", journal_mode)
        if self.driver == "sqlite" and self.database == ":memory:" and self.max_size > 1:
            raise ClientConfigError(
                "each sqlite :memory: connection is a separate database; set SqlMeta.max_size to 1 "
                "or use a file:...?mode=memory&cache=shared URI"
            )
        if self.driver == "sqlite" and _is_private_sqlite_memory(self.database):
            raise ClientConfigError(
                "private sqlite in-memory URI connections are isolated; use cache=shared for a multi-connection pool"
            )
        if not isinstance(self.retry, RetryPolicy):
            raise ClientConfigError("SqlMeta.retry must be a RetryPolicy")
        if not isinstance(self.circuit, CircuitConfig):
            raise ClientConfigError("SqlMeta.circuit must be a CircuitConfig")
