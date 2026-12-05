#!/usr/bin/python3

# @Author : 0xfe
# @File   : limiter.py
# @Time   : 2026/12/05

"""分布式限流协议.

本模块只定义跨实例共享配额的协议，不依赖任何驱动；
Redis 实现放在 `omniutils.client.rds.limit`，`infra` 不导入 `client`，保持依赖方向.
关键取舍：协议只表达“放行 / 还需等待多久”，不承载具体算法；
令牌桶、滑动窗口等实现都可以满足该契约，调用方不必感知后端.
"""

from __future__ import annotations

from typing import Protocol


class DistributedLimiter(Protocol):
    """跨实例共享配额的限流器协议.

    实现必须保证 `try_acquire` 的原子性：同一 `key` 上的多线程、多进程、
    多实例同时调用时，成功放行的总量不得超过配置的配额.
    返回的等待秒数是提示值而不是承诺；调用方可以 sleep 后重试、直接拒绝，
    或把秒数换算成 HTTP `Retry-After`，由业务决定降级方式.
    设计逻辑：用简单浮点返回值而不是布尔或异常，避免限流器把“拒绝”与
    “后端故障”混在一起；调用方先看 `0.0` / 大于 0，再按业务策略处理.
    """

    def try_acquire(self, key: str, *, cost: int = 1) -> float:
        """尝试获取 `cost` 个令牌.

        Args:
            key (str): 配额键；同一逻辑配额的所有实例必须使用完全相同的键.
            cost (int, optional): 本次消耗的令牌数，必须 `>= 1`；默认 1.

        Returns:
            float: `0.0` 表示放行并已扣减令牌；大于 `0` 表示还需等待的秒数，
                此时不扣减令牌.

        Raises:
            ValueError: `cost` 非法等本地参数错误，由具体实现定义.
        """
        ...
