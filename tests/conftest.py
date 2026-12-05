"""测试全局配置：集中处理 docker marker 的默认跳过."""

from __future__ import annotations

import os

import pytest


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """未显式开启 Docker 验证时，跳过标记为 docker 的用例.

    Args:
        config (pytest.Config): pytest 配置，当前实现不使用.
        items (list[pytest.Item]): 已收集的测试项.
    """
    if os.environ.get("OMNIUTILS_VERIFY_DOCKER") == "1":
        return
    skip = pytest.mark.skip(reason="需要先启动 docker compose 服务；设置 OMNIUTILS_VERIFY_DOCKER=1 后运行")
    for item in items:
        if "docker" in item.keywords:
            item.add_marker(skip)
