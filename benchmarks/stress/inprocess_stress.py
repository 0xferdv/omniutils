#!/usr/bin/env python3

# ruff: noqa: S311
# 压测使用固定种子的伪随机数，不涉及安全场景.

"""进程内热路径压力测试（默认每个基准 1 亿次操作）.

覆盖缓存、单例、令牌桶、日志转义与指标聚合这些不依赖外部服务的接口.
所有数字都是单进程、单线程（另加一个多线程段）在本机测得，
只用于容量评估与性能回归对比，不作为 CI 硬门禁.

用法::

    uv run python benchmarks/stress/inprocess_stress.py --iterations 100000000
"""

from __future__ import annotations

import argparse
import random
import threading
import time
from collections.abc import Callable

from omniutils.client.observe import ClientEvent, StatsObserver
from omniutils.infra import TokenBucket, TTLCache
from omniutils.singleton import SingletonMeta
from omniutils.utils.log_safety import escape_log_text


def _measure(label: str, func: Callable[[], object], iterations: int) -> float:
    """运行一次基准并打印吞吐，返回耗时秒数."""
    started = time.perf_counter()
    for _ in range(iterations):
        func()
    elapsed = time.perf_counter() - started
    print(f"{label:<46} {iterations / elapsed:>14,.0f} ops/s  ({elapsed:7.1f}s)", flush=True)
    return elapsed


def _measure_mixed_cache(iterations: int) -> None:
    """读写混合压测 TTLCache：80% 命中读取 + 20% 写入，容量 100 万，TTL 300 秒."""
    cache: TTLCache = TTLCache(maxsize=1_000_000, ttl=300.0)
    shuffle = random.Random(7)
    # 预生成 100 万个 key 的随机访问顺序，循环使用：避免为 1 亿次操作常驻数 GB 的键列表.
    keys = list(range(1_000_000))
    shuffle.shuffle(keys)
    get = cache.get
    set_ = cache.set
    started = time.perf_counter()
    for index in range(iterations):
        key = keys[index % 1_000_000]
        if index % 5:
            get(key)
        else:
            set_(key, index)
    elapsed = time.perf_counter() - started
    info = cache.info()
    print(
        f"{'TTLCache 80% get / 20% set (1M keys)':<46} {iterations / elapsed:>14,.0f} ops/s"
        f"  ({elapsed:7.1f}s, size={info.curr_size:,d})",
        flush=True,
    )


def _measure_threaded_cache(iterations: int, threads: int = 8) -> None:
    """多线程竞争同一缓存；每个线程平均分担操作次数."""
    cache: TTLCache = TTLCache(maxsize=1_000_000, ttl=300.0)
    per_thread = iterations // threads
    barrier = threading.Barrier(threads)
    errors: list[BaseException] = []
    order: list[int] = list(range(100_000))
    random.Random(11).shuffle(order)

    def worker(seed: int) -> None:
        offset = seed * 9_973
        barrier.wait()
        try:
            for index in range(per_thread):
                key = order[(index + offset) % 100_000]
                if index % 5:
                    cache.get(key)
                else:
                    cache.set(key, index)
        except BaseException as err:  # noqa: BLE001 - 压测线程收集任何异常
            errors.append(err)

    workers = [threading.Thread(target=worker, args=(seed,)) for seed in range(threads)]
    started = time.perf_counter()
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    elapsed = time.perf_counter() - started
    if errors:
        raise errors[0]
    total = per_thread * threads
    print(f"{'TTLCache 8 threads mixed':<46} {total / elapsed:>14,.0f} ops/s  ({elapsed:7.1f}s)", flush=True)


def main() -> None:
    """运行全部进程内压力基准."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100_000_000, help="每个基准的操作次数")
    args = parser.parse_args()
    iterations = args.iterations

    class Service(metaclass=SingletonMeta):
        def __init__(self) -> None:
            pass

    Service()
    access = Service

    cache_single: TTLCache = TTLCache(maxsize=None, ttl=None)
    cache_single.set("k", 1)
    hit = cache_single.get

    bucket = TokenBucket(10**12, 1.0)
    acquire = bucket.acquire

    observer = StatsObserver()
    event = ClientEvent("stress", "op", "success", duration=0.001)
    record = observer

    _measure("singleton fast path", access, iterations)
    _measure("TTLCache get hit (no TTL)", lambda: hit("k"), iterations)
    _measure("TokenBucket acquire", acquire, iterations)
    _measure("escape_log_text clean", lambda: escape_log_text("connection refused"), iterations)
    _measure("StatsObserver event", lambda: record(event), iterations)
    _measure_mixed_cache(iterations)
    _measure_threaded_cache(iterations)


if __name__ == "__main__":
    main()
