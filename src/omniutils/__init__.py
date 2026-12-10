#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/9/23

# ruff: noqa: F401 - 本模块集中再导出公开名字，__all__ 由元组拼装，静态检查看不到引用.


"""omniutils：面向业务场景的 Python 通用基础库.

模块划分：
    - `omniutils.enums`：带 `val` / `phrase` / `desc` 语义的 `str` / `int` 枚举基类.
    - `omniutils.singleton`：线程安全单例元类与支持序列化的单例基类.
    - `omniutils.wraps`：缓存、重试、限流、超时、异常捕获等装饰器.
    - `omniutils.profiler`：基于 `cProfile` 的性能采样与结果分析，首次访问时才导入.
    - `omniutils.utils`：参数校验与日志文本转义等纯函数工具.
    - `omniutils.infra`：TTL / LRU 缓存、令牌桶、并发隔离与分布式限流协议.
    - `omniutils.cache`：本地 + 远程两级缓存与单飞加载.
    - `omniutils.scheduler`：进程内周期/延时任务调度与重叠保护.
    - `omniutils.metrics`：把观测快照渲染成 Prometheus 文本.
    - `omniutils.config`：TOML + 环境变量配置加载与密钥脱敏.
    - `omniutils.files`：同目录临时文件 + 原子替换的文件写入.
    - `omniutils.testing`：假时钟、故障注入与重试测试助手.
    - `omniutils.client`：MySQL / PostgreSQL / SQLite / Redis / RabbitMQ / HTTP 客户端.
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _distribution_version
from typing import TYPE_CHECKING

from omniutils.enums import BaseIntEnum, BaseStrEnum
from omniutils.singleton import Singleton
from omniutils.wraps import (
    CacheInfo,
    LoggerLike,
    RateLimitError,
    aio_catcher,
    aio_memoize,
    aio_rate_limit,
    aio_retry,
    aio_runtime,
    aio_timeout,
    catcher,
    clear_all_caches,
    deprecated,
    is_await_fun,
    memoize,
    rate_limit,
    retry,
    runtime,
    timeout,
    with_meta,
)

if TYPE_CHECKING:
    # 仅供静态检查：运行期仍由 `__getattr__` 按需导入 profiler.
    # 使用 `as` 形式满足 strict 模式的显式再导出要求，真实名字获得精确类型.
    from omniutils.profiler import (
        ProfileResult as ProfileResult,
    )
    from omniutils.profiler import (
        ProfileSession as ProfileSession,
    )
    from omniutils.profiler import (
        ProfilingError as ProfilingError,
    )
    from omniutils.profiler import (
        analyze_profile as analyze_profile,
    )
    from omniutils.profiler import (
        profiled as profiled,
    )
    from omniutils.profiler import (
        profiling as profiling,
    )

try:
    __version__ = _distribution_version("omniutils-core")
except PackageNotFoundError:  # 直接从源码树导入（未安装）时退化为开发版本.
    __version__ = "0.1.0"

_EAGER_EXPORTS = (
    "BaseIntEnum",
    "BaseStrEnum",
    "CacheInfo",
    "LoggerLike",
    "RateLimitError",
    "Singleton",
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
    "timeout",
    "with_meta",
)

# `profiler` 会导入 `cProfile`；只在真正用到时加载，缩短 `import omniutils` 的启动路径.
_LAZY_PROFILER = (
    "ProfileResult",
    "ProfileSession",
    "ProfilingError",
    "analyze_profile",
    "profiled",
    "profiling",
)

__all__ = tuple(sorted((*_EAGER_EXPORTS, *_LAZY_PROFILER)))


def __getattr__(name: str) -> object:
    """按需加载 profiler 的公开名字.

    Args:
        name (str): 属性名.

    Returns:
        object: 对应的类或函数.

    Raises:
        AttributeError: 属性不存在.

    设计逻辑：返回类型声明为 `object` 而不是 `Any`，
    未声明的顶层属性名在 mypy 下会得到 `object`，调用拼错的属性会报错；
    `TYPE_CHECKING` 块为真实名字提供精确类型.
    模块级 `__getattr__` 无法让静态检查完全拒绝拼错的属性读取，
    需要最严格检查时请直接从 `omniutils.profiler` 导入.
    """
    if name not in _LAZY_PROFILER:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from importlib import import_module

    module = import_module(f"{__name__}.profiler")
    value = getattr(module, name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """让 `dir()` 也包含按需加载的名字.

    Returns:
        list[str]: 公开名字列表.
    """
    return sorted(__all__)
