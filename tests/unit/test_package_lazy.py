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


def test_import_testing_does_not_load_client_stack() -> None:
    """`import omniutils.testing` 不应连带导入整个 client 包并注册 fork 钩子."""
    code = (
        "import sys\n"
        "import omniutils.testing\n"
        "loaded = sorted(name for name in sys.modules if name.startswith('omniutils.client'))\n"
        "assert not loaded, loaded\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)  # noqa: S603 - 固定参数，无外部输入


def test_package_exposes_version_matching_installed_metadata() -> None:
    """包必须暴露 `__version__`, 并与安装元数据一致."""
    from importlib.metadata import version

    import omniutils

    assert omniutils.__version__ == version("omniutils-core")


def test_packaging_declares_license_and_windows_tzdata() -> None:
    """打包元数据必须声明 MIT 许可与 Windows 的 tzdata 依赖."""
    import tomllib
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["license"] == "MIT"
    assert (root / "LICENSE").is_file()
    assert any(dep.startswith("tzdata") and "win32" in dep for dep in project["dependencies"])
