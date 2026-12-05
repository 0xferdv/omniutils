#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""两级缓存公共入口.

一级为进程内 `TTLCache`，二级为任意 `CacheStore` / `AsyncCacheStore` 实现.
本模块导出协议、统计快照与同步/异步缓存，调用方不必依赖子模块布局.
依赖方向：`cache` -> `infra`；`client.rds.cache` 再依赖 `cache` 与 `client.rds`，
因此 `cache` 本身不导入任何客户端，避免形成反向依赖.
设计逻辑：协议与实现分开，远程存储可以是 Redis、内存测试替身或其它后端，
两级缓存只关心字节值与 TTL，不承担业务对象序列化.
"""

from omniutils.cache.aio import AsyncTieredCache
from omniutils.cache.store import AsyncCacheStore, CacheStats, CacheStore
from omniutils.cache.tiered import TieredCache

__all__ = (
    "AsyncCacheStore",
    "AsyncTieredCache",
    "CacheStats",
    "CacheStore",
    "TieredCache",
)
