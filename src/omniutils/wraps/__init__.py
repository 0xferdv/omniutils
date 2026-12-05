#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""omniutils.wraps 公共入口.

实现按职责拆在子模块里：共享类型与格式化助手、观测装饰器、
缓存装饰器、重试/超时/限流装饰器.
`CacheInfo` 与 `RateLimitError` 的规范路径仍是 `omniutils.infra`，
这里保留同名再导出，只为旧代码继续可用.
依赖方向：本包依赖 `omniutils.infra` 与 `omniutils.utils`，不依赖 `client`.
公开名字覆盖同步/异步装饰器与少量协议/类型别名，
调用方从本包导入即可，不必依赖子模块布局.
设计逻辑：同步与异步成对导出，调用方按函数类型选择；
运行期不猜测可调用对象形态，错误在装饰期直接暴露.
"""

from omniutils.infra.cache import CacheInfo
from omniutils.infra.rate_limit import RateLimitError
from omniutils.utils.callables import is_await_fun
from omniutils.utils.protocols import LoggerLike
from omniutils.wraps._shared import with_meta
from omniutils.wraps.cache import aio_memoize, clear_all_caches, memoize
from omniutils.wraps.observe import aio_catcher, aio_runtime, catcher, deprecated, runtime, singleton
from omniutils.wraps.resilience import aio_rate_limit, aio_retry, aio_timeout, rate_limit, retry, timeout

__all__ = (
    "CacheInfo",
    "LoggerLike",
    "RateLimitError",
    "aio_catcher",
    "aio_memoize",
    "aio_rate_limit",
    "aio_retry",
    "aio_runtime",
    "aio_timeout",
    "catcher",
    "clear_all_caches",
    "deprecated",
    "is_await_fun",
    "memoize",
    "rate_limit",
    "retry",
    "runtime",
    "singleton",
    "timeout",
    "with_meta",
)
