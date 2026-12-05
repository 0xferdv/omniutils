#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""测试支持工具.

公开可控时钟、故障注入与重试策略助手；这些代码只服务测试，
不进入生产调用路径，也不要求真实网络或 Redis.
依赖方向：`testing` 可以依赖 `client.resilience` 的纯数据策略，
但 `client` 不反向依赖本包，避免测试设施混入运行时代码.
"""

from omniutils.testing.clock import FakeClock
from omniutils.testing.faults import FaultInjector, RetryHarness, no_sleep_policy

__all__ = ("FakeClock", "FaultInjector", "RetryHarness", "no_sleep_policy")
