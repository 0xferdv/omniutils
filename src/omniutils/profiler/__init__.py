#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""基于 cProfile 的函数级性能分析（规范导入路径 `omniutils.profiler`）.

实现按职责拆成 options / session / decorators / report.
公开名字覆盖上下文管理器、装饰器、结果类型与已有 `.prof` 报告读取；
调用方从本包导入即可，不必依赖子模块布局.
依赖方向：本包依赖 `omniutils.utils`，不依赖 `client` 与 `infra`.
设计逻辑：对外只暴露会话、装饰器与结果三个概念，
选项校验、线程槽位与文件写入都留在子模块，减少公共 API 面积.
"""

from omniutils.profiler.decorators import profiled, profiling
from omniutils.profiler.options import ProfileResult, ProfilingError
from omniutils.profiler.report import analyze_profile
from omniutils.profiler.session import ProfileSession

__all__ = (
    "ProfileResult",
    "ProfileSession",
    "ProfilingError",
    "analyze_profile",
    "profiled",
    "profiling",
)
