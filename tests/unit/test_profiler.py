"""cProfile 封装的产物与嵌套约束."""

from __future__ import annotations

import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

from omniutils.profiler import (
    ProfileResult,
    ProfilingError,
    analyze_profile,
    profiled,
    profiling,
)


def test_profiled_reports_result() -> None:
    """装饰器通过 on_result 交付结果, 报告文本随结果返回."""
    results: list[ProfileResult] = []

    @profiled(output_dir=tempfile.mkdtemp(), dump=False, on_result=results.append)
    def work(value: int) -> int:
        return value + 1

    assert work(1) == 2
    assert len(results) == 1
    result = results[0]
    assert result.func_name is not None
    assert result.func_name.endswith("work")
    assert result.report_text
    assert result.errors == ()
    assert result.elapsed >= 0


def test_profiled_nested_uses_outermost() -> None:
    """互调的装饰函数只有最外层产生结果."""
    results: list[ProfileResult] = []
    directory = tempfile.mkdtemp()

    @profiled(output_dir=directory, dump=False, on_result=results.append)
    def inner() -> int:
        return 1

    @profiled(output_dir=directory, dump=False, on_result=results.append)
    def outer() -> int:
        return inner()

    assert outer() == 1
    names = [result.func_name for result in results]
    assert len(names) == 1
    assert names[0] is not None
    assert names[0].endswith("outer")


def test_profiling_context_writes_prof_and_report() -> None:
    """上下文管理器落盘 .prof 与 .txt, 且可再次读取分析."""
    directory = Path(tempfile.mkdtemp())
    with profiling(output_dir=directory, name="block", report=True) as session:
        sum(range(100))
    result = session.result
    assert result.prof_path is not None
    assert result.prof_path.exists()
    assert result.report_path is not None
    assert result.report_path.exists()
    assert "cumulative" in analyze_profile(result.prof_path)


def test_profiling_rejects_nesting() -> None:
    """同一线程嵌套 profiling() 直接报错, 不污染数据."""
    directory = tempfile.mkdtemp()
    with profiling(output_dir=directory), pytest.raises(ProfilingError), profiling(output_dir=directory):
        pass


def test_profiled_rejects_generator() -> None:
    """生成器函数在装饰期被拒绝."""
    with pytest.raises(TypeError):

        @profiled(dump=False)
        def gen() -> Iterator[int]:
            yield 1


def test_profiling_rejects_non_bool_dump_and_report() -> None:
    """字符串等真值不能被静默当成 True."""
    with pytest.raises(TypeError, match="dump"):
        profiling(dump="false")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="report"):
        profiling(report="false")  # type: ignore[arg-type]
