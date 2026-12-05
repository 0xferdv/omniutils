"""包级懒加载与公开导出的回归测试."""

from __future__ import annotations

import subprocess
import sys


def test_import_package_does_not_load_profiler() -> None:
    """`import omniutils` 不应拉起 cProfile, 顶层 profiler 名字仍可访问."""
    code = (
        "import sys\n"
        "import omniutils\n"
        "assert 'omniutils.profiler' not in sys.modules, 'profiler imported eagerly'\n"
        "assert 'cProfile' not in sys.modules, 'cProfile imported eagerly'\n"
        "from omniutils import profiled\n"
        "assert callable(profiled)\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)  # noqa: S603 - 固定参数，无外部输入
