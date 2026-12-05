#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/10/23

# ruff: noqa: F401 - 本模块集中再导出公开名字，__all__ 由 `_EAGER_EXPORTS` 与 `_LAZY` 拼装.


"""通用客户端：HTTP / Redis / RabbitMQ / SQL.

具体客户端按需加载，`import omniutils.client` 不要求安装第三方驱动.
只有访问具体类或导入对应子模块时才会导入其依赖.
"""

from __future__ import annotations

from typing import Any

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientServerError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.meta import MetaBase
from omniutils.client.observe import ClientEvent, Observer, StatsObserver
from omniutils.client.registry import (
    AsyncClientRegistry,
    AsyncRegistryState,
    SyncClientRegistry,
    SyncRegistryState,
)
from omniutils.client.resilience import (
    CircuitBreaker,
    CircuitConfig,
    CircuitState,
    RetryPolicy,
)

# 非驱动类直接导入；驱动类走下方 `_LAZY`，避免 `import omniutils.client` 拉起第三方驱动.
_EAGER_EXPORTS = (
    "AsyncClientRegistry",
    "AsyncRegistryState",
    "CircuitBreaker",
    "CircuitConfig",
    "CircuitState",
    "ClientCircuitOpenError",
    "ClientConfigError",
    "ClientConnectionError",
    "ClientError",
    "ClientEvent",
    "ClientOperationError",
    "ClientPoolExhaustedError",
    "ClientResponseError",
    "ClientServerError",
    "ClientStateError",
    "ClientTimeoutError",
    "MetaBase",
    "Observer",
    "RetryPolicy",
    "StatsObserver",
    "SyncClientRegistry",
    "SyncRegistryState",
)

_LAZY = {
    "HttpxAsyncClient": "httpx",
    "HttpxClient": "httpx",
    "HttpxMeta": "httpx",
    "PgSqlAsyncClient": "sql",
    "PgSqlClient": "sql",
    "PgSqlMeta": "sql",
    "RdsAsyncClient": "rds",
    "RdsClient": "rds",
    "RdsMeta": "rds",
    "RmqAsyncClient": "rmq",
    "RmqClient": "rmq",
    "RmqMessage": "rmq",
    "RmqMeta": "rmq",
    "SqlAsyncClient": "sql",
    "SqlClient": "sql",
    "SqlMeta": "sql",
}

# 单一来源：新增驱动只改 `_LAZY`，`__all__` 与 `dir()` 自动跟上.
__all__ = tuple(sorted((*_EAGER_EXPORTS, *_LAZY)))


def __getattr__(name: str) -> Any:
    """按需载入具体客户端，避免顶层导入引入第三方驱动.

    Args:
        name (str): 属性名.

    Returns:
        Any: 对应的类或模块内容.

    Raises:
        AttributeError: 属性不存在.
    """
    module_name = _LAZY.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from importlib import import_module

    module = import_module(f"{__name__}.{module_name}")
    value = getattr(module, name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """让 `dir()` 也包含按需加载的名字.

    Returns:
        list[str]: 公开名字列表.
    """
    return sorted(__all__)
