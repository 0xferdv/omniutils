#!/usr/bin/env python3

# ruff: noqa: S311
# 压测使用固定种子的伪随机数，不涉及安全场景.

"""SQLite 数据接口压力测试（默认 1 亿行）.

用真实的 `SqlClient` / `SqlAsyncClient` 走完整调用链（池、重试、熔断、行转换），
覆盖写入、计数、全表顺序扫描与随机点读，输出吞吐与内存峰值.

用法::

    uv run python benchmarks/stress/sqlite_stress.py --rows 100000000
    uv run python benchmarks/stress/sqlite_stress.py --calibrate

结果只用于容量评估与性能回归对比；共享开发机噪声较大，不作为 CI 硬门禁.
"""

from __future__ import annotations

import argparse
import asyncio
import ctypes
import random
import shutil
import sys
import time
from pathlib import Path

from omniutils.client.sql import SqlAsyncClient, SqlClient, SqlMeta

_DEFAULT_DB = Path(__file__).resolve().parent / "data" / "stress.sqlite"
_SCHEMA = """
CREATE TABLE stress (
    id INTEGER PRIMARY KEY,
    bucket INTEGER NOT NULL,
    payload TEXT NOT NULL
)
"""
_INSERT = "INSERT INTO stress (id, bucket, payload) VALUES (?, ?, ?)"


def _log(message: str) -> None:
    """立即输出进度，长时间运行的压测需要无缓冲日志."""
    print(message, flush=True)


def _peak_rss_mb() -> float:
    """读取进程峰值工作集：Windows 用 PSAPI，Linux 用 /proc，其它平台返回 0.

    不用 `tracemalloc`：它会给每次分配附加跟踪开销，足以把插入吞吐压低数倍，
    使压测结果失真；峰值 RSS 由操作系统统计，没有额外开销.
    """
    if sys.platform == "win32":

        class _Counters(ctypes.Structure):
            _fields_ = (
                ("cb", ctypes.c_ulong),
                ("PageFaultCount", ctypes.c_ulong),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            )

        counters = _Counters()
        counters.cb = ctypes.sizeof(counters)
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        # GetCurrentProcess 的伪句柄在部分 Windows 版本上会被 GetProcessMemoryInfo
        # 拒绝（ERROR_INVALID_HANDLE），因此显式打开真实句柄并在结束时关闭.
        access = 0x1000 | 0x0010  # PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ
        handle = kernel32.OpenProcess(access, False, kernel32.GetCurrentProcessId())
        if not handle:
            return 0.0
        try:
            ok = psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb)
        finally:
            kernel32.CloseHandle(handle)
        return counters.PeakWorkingSetSize / 2**20 if ok else 0.0
    try:
        with Path("/proc/self/status").open(encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        return 0.0
    return 0.0


def _meta(db: Path, *, max_size: int = 4) -> SqlMeta:
    """构造指向压测库的 SQLite 配置."""
    return SqlMeta(
        driver="sqlite",
        database=str(db),
        min_size=0,
        max_size=max_size,
        connect_timeout=10.0,
        read_timeout=60.0,
        pool_timeout=30.0,
    )


def _rows(batch: int, start: int) -> list[tuple[int, int, str]]:
    """生成一批插入行；id 从 1 开始，payload 长度代表真实业务的中等列."""
    return [(start + offset + 1, (start + offset) % 1000, f"payload-{start + offset:012d}") for offset in range(batch)]


def _insert_all(client: SqlClient, rows: int, batch: int, commit_every: int) -> float:
    """分批写入全部行，每 `commit_every` 行提交一次；返回耗时秒数."""
    started = time.perf_counter()
    written = 0
    while written < rows:
        chunk_end = min(written + commit_every, rows)
        with client.transaction() as tx:
            position = written
            while position < chunk_end:
                size = min(batch, chunk_end - position)
                tx.executemany(_INSERT, _rows(size, position))
                position += size
        written = chunk_end
        if written % (commit_every * 10) == 0 or written == rows:
            elapsed = time.perf_counter() - started
            _log(f"  inserted {written:>12,d} rows  {written / elapsed:>10,.0f} rows/s")
    return time.perf_counter() - started


def _scan(client: SqlClient, rows: int, batch: int, *, as_dict: bool) -> float:
    """按主键 keyset 分页扫描全表；返回耗时秒数."""
    started = time.perf_counter()
    last = 0
    scanned = 0
    sql = "SELECT id, bucket, payload FROM stress WHERE id > ? ORDER BY id LIMIT ?"
    while True:
        page = client.fetch_all(sql, (last, batch), as_dict=as_dict)
        if not page:
            break
        if as_dict:  # noqa: SIM108 - 显式分支比单行条件更易读
            last = int(page[-1]["id"])
        else:
            last = int(page[-1][0])
        if last != scanned + len(page):
            raise RuntimeError(f"scan gap detected: last={last} scanned={scanned} batch={len(page)}")
        scanned += len(page)
    elapsed = time.perf_counter() - started
    if scanned != rows:
        raise RuntimeError(f"scan row count mismatch: expected {rows}, got {scanned}")
    return elapsed


def _point_reads(client: SqlClient, count: int, rows: int) -> float:
    """随机主键点读；返回耗时秒数."""
    rng = random.Random(42)
    ids = [rng.randint(1, rows) for _ in range(count)]
    started = time.perf_counter()
    misses = 0
    for index, row_id in enumerate(ids):
        row = client.fetch_one("SELECT payload FROM stress WHERE id = ?", (row_id,), as_dict=index % 2 == 0)
        if row is None:
            misses += 1
    elapsed = time.perf_counter() - started
    if misses:
        raise RuntimeError(f"point reads missed {misses} rows")
    return elapsed


def _async_scan(db: Path, rows: int, batch: int) -> float:
    """异步客户端对同一张表做全表顺序扫描；返回耗时秒数."""

    async def run() -> float:
        client = await SqlAsyncClient.open(_meta(db))
        try:
            started = time.perf_counter()
            last = 0
            scanned = 0
            while True:
                page = await client.fetch_all(
                    "SELECT id, bucket, payload FROM stress WHERE id > ? ORDER BY id LIMIT ?",
                    (last, batch),
                    as_dict=False,
                )
                if not page:
                    break
                last = int(page[-1][0])
                scanned += len(page)
            elapsed = time.perf_counter() - started
            if scanned != rows:
                raise RuntimeError(f"async scan row count mismatch: expected {rows}, got {scanned}")
            return elapsed
        finally:
            await client.aclose()

    return asyncio.run(run())


def main() -> int:
    """运行全部阶段并打印报告."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000_000, help="写入行数，默认 1 亿")
    parser.add_argument("--batch", type=int, default=5_000, help="executemany 每批行数")
    parser.add_argument("--commit-every", type=int, default=1_000_000, help="每隔多少行提交一次")
    parser.add_argument("--point-reads", type=int, default=1_000_000, help="随机点读次数")
    parser.add_argument("--async-rows", type=int, default=0, help="异步扫描前 N 行，0 表示全表")
    parser.add_argument("--db", type=Path, default=_DEFAULT_DB, help="压测库路径")
    parser.add_argument("--keep", action="store_true", help="保留压测库")
    parser.add_argument("--calibrate", action="store_true", help="快速校准：1 万行")
    args = parser.parse_args()
    rows = 10_000 if args.calibrate else args.rows

    args.db.parent.mkdir(parents=True, exist_ok=True)
    if args.db.exists():
        args.db.unlink()
    client = SqlClient(_meta(args.db))
    try:
        client.start()
        client.execute(_SCHEMA)
        _log(f"[1/6] insert {rows:,d} rows")
        insert_seconds = _insert_all(client, rows, args.batch, args.commit_every)
        _log(f"      insert: {insert_seconds:.1f}s  {rows / insert_seconds:,.0f} rows/s")

        _log("[2/6] create index")
        started = time.perf_counter()
        client.execute("CREATE INDEX stress_bucket ON stress (bucket)")
        _log(f"      index: {time.perf_counter() - started:.1f}s")

        _log("[3/6] count + filtered count")
        count = client.fetch_value("SELECT COUNT(*) FROM stress")
        filtered = client.fetch_value("SELECT COUNT(*) FROM stress WHERE bucket = ?", (7,))
        _log(f"      count={count:,d} bucket7={filtered:,d}")

        _log("[4/6] tuple scan (keyset pagination)")
        scan_seconds = _scan(client, rows, args.batch, as_dict=False)
        _log(f"      scan: {scan_seconds:.1f}s  {rows / scan_seconds:,.0f} rows/s")

        _log("[5/6] dict scan (keyset pagination)")
        dict_seconds = _scan(client, rows, args.batch, as_dict=True)
        _log(f"      dict scan: {dict_seconds:.1f}s  {rows / dict_seconds:,.0f} rows/s")

        _log(f"[6/6] {args.point_reads:,d} random point reads")
        point_seconds = _point_reads(client, args.point_reads, rows)
        _log(f"      point reads: {point_seconds:.1f}s  {args.point_reads / point_seconds:,.0f} reads/s")
    finally:
        client.close()

    async_rows = args.async_rows or rows
    _log(f"[async] scan first {async_rows:,d} rows via SqlAsyncClient")
    async_seconds = (
        _async_scan(args.db, async_rows, args.batch)
        if async_rows == rows
        else _async_prefix_scan(args.db, async_rows, args.batch)
    )
    _log(f"      async scan: {async_seconds:.1f}s  {async_rows / async_seconds:,.0f} rows/s")

    peak = _peak_rss_mb()
    size_mb = args.db.stat().st_size / 2**20
    _log(f"db size: {size_mb:,.0f} MiB  peak rss: {peak:,.1f} MiB")

    if not args.keep:
        shutil.rmtree(args.db.parent, ignore_errors=True)
    return 0


async def _async_prefix_scan(db: Path, rows: int, batch: int) -> float:
    """异步扫描前 N 行（用于大表下只压测一段的可选模式）."""

    async def run() -> float:
        client = await SqlAsyncClient.open(_meta(db))
        try:
            started = time.perf_counter()
            last = 0
            scanned = 0
            while scanned < rows:
                size = min(batch, rows - scanned)
                page = await client.fetch_all(
                    "SELECT id, bucket, payload FROM stress WHERE id > ? ORDER BY id LIMIT ?",
                    (last, size),
                    as_dict=False,
                )
                if not page:
                    break
                last = int(page[-1][0])
                scanned += len(page)
            return time.perf_counter() - started
        finally:
            await client.aclose()

    return asyncio.run(run())


if __name__ == "__main__":
    sys.exit(main())
