#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""Redis 客户端子包（规范导入路径 `omniutils.client.rds`）.

内部按职责拆成 helpers / meta / client / aio，以及可选的 cache / limit /
reliability / guard 适配器.
本模块导出配置、同步/异步客户端，以及两级缓存、分布式限流与去重存储的
Redis 实现；其余实现保持私有，避免调用方绕过注册表或直接依赖错误映射.
依赖方向：`__init__` 依赖各公开模块，底层模块不反向导入本模块；
`redis` 与 `orjson` 在首次使用对应能力时延迟导入，导入本包不需要安装驱动.
关键取舍：公开面只收敛到“客户端 + 适配器”，调用方通过注册表 `init()` /
`open()` 管理生命周期；直接构造实例也受支持，但不会被自动登记.
"""

from omniutils.client.rds.aio import RdsAsyncClient
from omniutils.client.rds.cache import AsyncRedisStore, RedisStore
from omniutils.client.rds.client import RdsClient
from omniutils.client.rds.limit import (
    AsyncRedisDistributedLimiter,
    DistributedLimitStats,
    RedisDistributedLimiter,
)
from omniutils.client.rds.meta import RdsMeta
from omniutils.client.rds.reliability import AsyncRedisSeenStore, RedisSeenStore

__all__ = (
    "AsyncRedisDistributedLimiter",
    "AsyncRedisSeenStore",
    "AsyncRedisStore",
    "DistributedLimitStats",
    "RdsAsyncClient",
    "RdsClient",
    "RdsMeta",
    "RedisDistributedLimiter",
    "RedisSeenStore",
    "RedisStore",
)
