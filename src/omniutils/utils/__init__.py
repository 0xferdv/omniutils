#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""纯函数工具层.

只依赖标准库，不导入 `omniutils` 的其它层；`infra` 与 `client` 都依赖本层，
依赖方向始终由高层指向低层.
公开名字覆盖参数校验与日志转义两类能力，
调用方从 `omniutils.utils` 导入即可，不必依赖子模块布局.
设计逻辑：只导出稳定入口，子模块内部实现可调整而不破坏调用方；
本层不持有任何全局状态，所有函数都是纯函数.
"""

from __future__ import annotations

from omniutils.utils.log_safety import escape_log_text
from omniutils.utils.validation import (
    ValidationError,
    require_bool,
    require_int,
    require_number,
    require_text,
)

__all__ = (
    "ValidationError",
    "escape_log_text",
    "require_bool",
    "require_int",
    "require_number",
    "require_text",
)
