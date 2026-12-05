#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""进程内任务调度子包（规范导入路径 `omniutils.scheduler`）.

内部按职责拆成 schedule / guard / scheduler / aio：
`schedule` 只计算触发时刻，`guard` 定义互斥协议与进程内实现，
`scheduler` 提供同步调度器，`aio` 提供绑定事件循环的异步调度器.
本模块只再导出这些公开入口，跨进程 Redis 守卫保持
`omniutils.client.rds.guard.RedisTaskGuard` 导入路径，避免调度核心反向依赖 client.
"""

from omniutils.scheduler.aio import AsyncScheduler
from omniutils.scheduler.guard import MemoryTaskGuard, TaskGuard
from omniutils.scheduler.schedule import Cron, Delay, Interval, Schedule
from omniutils.scheduler.scheduler import Overlap, Scheduler, SchedulerStats

__all__ = (
    "AsyncScheduler",
    "Cron",
    "Delay",
    "Interval",
    "MemoryTaskGuard",
    "Overlap",
    "Schedule",
    "Scheduler",
    "SchedulerStats",
    "TaskGuard",
)
