#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""运行时基础设施层.

缓存、限流与并发隔离等与具体协议无关、且不依赖客户端错误体系的进程内设施.
重试策略与熔断器留在 `omniutils.client.resilience`：它们的配置错误与打开异常
需要映射成 `ClientConfigError` / `ClientCircuitOpenError`，放在本层会造成反向依赖.
本层只依赖标准库，`client` 依赖本层.
公开名字覆盖缓存统计、令牌桶限流、并发隔离与分布式限流协议，
调用方从 `omniutils.infra` 导入即可，不必依赖子模块布局.
设计逻辑：把与协议无关的设施下沉到本层，`client` 只负责组合，
避免每个客户端各自实现一套缓存、配额与并发上限.
"""

from __future__ import annotations

from omniutils.infra.bulkhead import AsyncBulkhead, Bulkhead, BulkheadFullError, BulkheadStats
from omniutils.infra.cache import CacheInfo, TTLCache
from omniutils.infra.limiter import DistributedLimiter
from omniutils.infra.rate_limit import RateLimitError, TokenBucket

__all__ = (
    "AsyncBulkhead",
    "Bulkhead",
    "BulkheadFullError",
    "BulkheadStats",
    "CacheInfo",
    "DistributedLimiter",
    "RateLimitError",
    "TTLCache",
    "TokenBucket",
)
