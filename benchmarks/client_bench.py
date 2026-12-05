#!/usr/bin/env python3

"""核心热路径微基准.

用法::

    uv run python benchmarks/client_bench.py --iterations 200000

只测库内的纯 CPU 路径，不依赖网络与外部服务.
结果用于优化前后对比；共享开发机噪声较大，不作为 CI 硬门禁.
"""

from __future__ import annotations

import argparse
import timeit
from collections.abc import Callable

from omniutils.client.observe import ClientEvent, StatsObserver
from omniutils.singleton import SingletonMeta
from omniutils.utils.log_safety import escape_log_text
from omniutils.wraps import memoize, rate_limit


def _measure(label: str, func: Callable[[], object], iterations: int) -> None:
    """执行一次基准并打印单次耗时.

    Args:
        label (str): 基准名称.
        func (Callable[[], object]): 无参、无副作用的被测函数.
        iterations (int): 重复次数.
    """
    elapsed = timeit.timeit(func, number=iterations)
    print(f"{label:<34} {elapsed / iterations * 1e9:8.1f} ns/op")


def main() -> None:
    """运行全部基准."""
    parser = argparse.ArgumentParser(description="omniutils 热路径微基准")
    parser.add_argument("--iterations", type=int, default=200_000, help="每个基准的重复次数")
    args = parser.parse_args()
    iterations = args.iterations

    class Service(metaclass=SingletonMeta):
        def __init__(self) -> None:
            pass

    Service()

    @memoize()
    def double(value: int) -> int:
        return value * 2

    double(1)

    @memoize(ttl=60)
    def double_ttl(value: int) -> int:
        return value * 2

    double_ttl(1)

    @rate_limit(10**9, 1.0)
    def unlimited() -> None:
        pass

    observer = StatsObserver()
    event = ClientEvent("bench", "op", "success", duration=0.001)

    _measure("singleton access", Service, iterations)
    _measure("memoize hit (no kwargs)", lambda: double(1), iterations)
    _measure("memoize hit (ttl)", lambda: double_ttl(1), iterations)
    _measure("rate_limit acquire", unlimited, iterations)
    _measure("stats observer event", lambda: observer(event), iterations)
    _measure("escape_log_text (clean)", lambda: escape_log_text("connection refused"), iterations)


if __name__ == "__main__":
    main()
