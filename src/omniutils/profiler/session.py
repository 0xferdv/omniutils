#!/usr/bin/python3

# @Author : 0xfe
# @File   : session.py
# @Time   : 2026/12/05

"""一次性能分析会话与结果汇总.

会话负责线程槽位、cProfile 启停与产物汇总；报告生成与文件写入委托给 report 模块.
依赖方向：session -> options / report，二者不反向导入 session.
关键取舍：cProfile 的钩子是线程级的，因此会话由进入线程独占；
产物失败只降级为 `errors`，不覆盖被分析代码的异常.
"""

from __future__ import annotations

import contextlib
import cProfile
import logging
import sys
import threading
import time
from pathlib import Path
from types import TracebackType
from typing import Any, Final, Literal, Self

from omniutils.profiler.options import ProfileResult, ProfilingError, _Options
from omniutils.profiler.report import _dump_profile, _file_base, _render_report, _write_report
from omniutils.utils.protocols import LoggerLike

_LOGGER: Final = logging.getLogger(__name__)

# 线程级活动分析器，作用域与 cProfile 一致.
_ACTIVE: Final = threading.local()


def _log_safe(logger: LoggerLike, level: str, message: str, *args: Any) -> None:
    """写一条日志.

    参数：`logger` 是调用方注入的日志器，`level` 是方法名，其余为消息与参数.
    原因：日志器自身失败时只记到模块 logger，不让诊断链路反过来抛异常.
    """
    try:
        getattr(logger, level)(message, *args)
    except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        try:
            detail = message % args if args else message
        except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            detail = message
        with contextlib.suppress(Exception):  # 备用日志也失败时不再处理
            _LOGGER.warning("failed to emit profiling log (level=%s): %s", level, detail)


class ProfileSession:
    """一次分析会话.

    由 `profiling()` 或 `profiled()` 构造，不应直接实例化.
    会话只能进入一次.
    `result` 需在 `with` 退出后才可读，分析未结束就取结果属于调用顺序错误，
    显式报错而不是返回不完整数据.
    会话由进入它的线程独占：cProfile 的 hook 是线程级的，
    跨线程退出会关掉另一条线程的钩子，因此 `__exit__` 在非 owner 线程调用时抛 `ProfilingError`.
    设计逻辑：把“线程槽位、启停、结果发布”集中在一个对象里，
    调用方只需 `with`，不需要手动处理 cProfile 的 enable/disable 配对.
    """

    def __init__(self, options: _Options) -> None:
        """初始化会话状态（不启动分析）.

        `cProfile.Profile` 在构造时创建但不 enable，真正启动在 `__enter__`；
        这样选项校验失败的装饰器不会留下活动分析器.
        `_token` 用于识别“当前线程槽位是否由本会话占用”，
        避免旧会话的清理误删后来者的槽位.
        设计逻辑：所有可变状态在构造期初始化，
        `__enter__` 只做状态迁移，便于失败时按明确分支回滚.

        Args:
            options (_Options): 已校验的分析选项，由 `profiling()` / `profiled()` 构造.

        Returns:
            None: 构造函数无返回值.
        """
        self._options = options
        self._label = options.name or "block"
        self._profiler = cProfile.Profile()
        self._token = object()
        self._started = 0.0
        self._guard = threading.Lock()
        self._owner: threading.Thread | None = None
        self._used = False
        self._exiting = False
        self._finished = False
        self._result: ProfileResult | None = None

    def __enter__(self) -> Self:
        """启动分析.

        设计逻辑：`_used` 与 `_owner` 在锁内更新，保证同一会话只能进入一次；
        线程槽位检查在锁外进行，因为它只与当前线程有关.
        发现已有分析时抛错而不是覆盖：cProfile 只能有一个活动分析器，
        覆盖会让外层数据丢失且退出时无法恢复.
        先占槽位再 enable；enable 失败时释放槽位，避免线程永久处于“分析中”.

        Args:
            无参数.

        Returns:
            Self: 已启动的会话，供 `with ... as session` 使用.

        Raises:
            RuntimeError: 同一个会话被重复进入.
            ProfilingError: 当前线程已有分析在进行，或已有第三方 profile 钩子.
        """
        me = threading.current_thread()
        with self._guard:
            if self._used:
                raise RuntimeError("the same ProfileSession can only be entered once")
            self._used = True
            self._owner = me
        active = getattr(_ACTIVE, "label", None)
        if active is not None:
            raise ProfilingError(
                f"thread is already profiling {active!r}; cProfile can only have one "
                "profiler active at a time, remove the nesting",
            )
        if sys.getprofile() is not None:
            # 已有 Python 级 profile 钩子：直接 enable 会覆盖第三方钩子，退出时只会清成 None，
            # 第三方分析数据因此中断.这里直接抛出 `ProfilingError`.
            raise ProfilingError(
                "the current thread already has another profile hook; close it before enabling this profiler"
            )
        _ACTIVE.label = self._label
        _ACTIVE.token = self._token
        try:
            self._profiler.enable()
        except BaseException:
            self._release_slot()
            raise
        self._started = time.perf_counter()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]:
        """停止分析并落盘，不吞被分析代码的异常.

        设计逻辑：先停表再 `disable()`，因为 disable 要收拢 cProfile 数据，
        这段收尾时间不能算进被分析代码的耗时.
        收尾失败时若业务本身没有异常，则把收尾异常抛出；
        若业务异常已存在，则只记录日志并返回不完整的 `ProfileResult`，
        保证原始业务异常不会被诊断代码覆盖.
        返回值固定为 False，异常继续向外传播.

        Args:
            exc_type (type[BaseException] | None): 业务异常类型，无异常时为 None.
            exc (BaseException | None): 业务异常实例，无异常时为 None.
            tb (TracebackType | None): 业务异常 traceback，无异常时为 None.

        Returns:
            Literal[False]: 不抑制被分析代码的异常.

        Raises:
            ProfilingError: 在非进入线程调用退出.
            Exception: 业务无异常但收尾失败时，原样抛出收尾异常.
        """
        me = threading.current_thread()
        with self._guard:
            if self._finished or self._exiting:
                return False
            if self._owner is not me:
                raise ProfilingError("ProfileSession must exit on the thread that entered it")
            self._exiting = True

        # 先停表再 disable：disable 要收拢 cProfile 数据，不能算进被分析代码的耗时.
        elapsed = time.perf_counter() - self._started
        problems: list[str] = []
        try:
            self._profiler.disable()
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            problems.append(f"failed to stop profiler: {err}")
        finally:
            self._release_slot()

        try:
            result = _build_result(self._profiler, self._options, self._label, elapsed, problems)
        except Exception as err:
            with self._guard:
                self._exiting = False
                self._finished = True
            if exc is None:
                raise
            _log_safe(
                self._options.logger,
                "error",
                "profiler finalization failed (business exception preserved): %s",
                err,
            )
            result = ProfileResult(
                func_name=self._options.name,
                prof_path=None,
                report_text="",
                report_path=None,
                elapsed=elapsed,
                errors=(f"profiler finalization failed: {err}",),
            )
        with self._guard:
            self._result = result
            self._exiting = False
            self._finished = True
        return False

    @property
    def result(self) -> ProfileResult:
        """分析结果.

        设计逻辑：结果只在 `with` 完全退出后对外可见；
        收尾中读取会抛错而不是返回半成品，避免调用方误用不完整数据.
        结果生成失败且没有业务异常时抛错，提示查看日志；
        业务异常已存在时返回带 `errors` 的降级结果，保证原始异常优先.

        Returns:
            ProfileResult: 已完成的分析产物，可能带 `errors` 降级信息.

        Raises:
            RuntimeError: `with` 尚未退出、正在收尾，或收尾失败且没有降级结果.
        """
        with self._guard:
            result = self._result
            finishing = self._exiting
            finished = self._finished
        if result is not None:
            return result
        if finishing:
            raise RuntimeError("profiling is still finishing; read result later")
        if finished:
            raise RuntimeError("profiling finished but result generation failed (see logs)")
        raise RuntimeError("profiling has not finished; read result after the with block exits")

    def _peek_result(self) -> ProfileResult | None:
        """线程安全地读取已生成的结果（供回调判断，不抛“尚未结束”）."""
        with self._guard:
            return self._result

    def _release_slot(self) -> None:
        """释放本线程的分析槽位（只释放当前调用占用的那个）."""
        if getattr(_ACTIVE, "token", None) is self._token:
            del _ACTIVE.token
            del _ACTIVE.label


def _build_result(
    profiler: cProfile.Profile,
    options: _Options,
    label: str,
    elapsed: float,
    problems: list[str],
) -> ProfileResult:
    """停止分析后的收尾：生成报告、写文件与汇总错误."""
    errors = list(problems)
    prof_path: Path | None = None
    report_path: Path | None = None
    text = ""
    directory: Path | None = None

    if options.dump or options.report:
        try:
            options.output_dir.mkdir(parents=True, exist_ok=True)
            directory = options.output_dir
        except OSError as err:
            errors.append(f"failed to create output directory: {err}")

    try:
        text = _render_report(profiler, options.sort_by, options.limit)
    except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        errors.append(f"failed to render report: {err}")

    base = _file_base(options.name or label) if directory is not None else ""
    if directory is not None and options.dump:
        try:
            prof_path = _dump_profile(profiler, directory, base)
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            errors.append(f"failed to write .prof: {err}")

    if directory is not None and options.report and text:
        target = prof_path.with_suffix(".txt") if prof_path is not None else None
        try:
            report_path = _write_report(text, directory, base, target)
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            errors.append(f"failed to write report: {err}")

    for message in errors:
        _log_safe(options.logger, "warning", "profiler: %s", message)
    landed = prof_path if prof_path is not None else report_path
    if landed is not None:
        _log_safe(options.logger, "info", "profiler output written to %s (elapsed %.3fs)", landed, elapsed)
    return ProfileResult(
        func_name=options.name,
        prof_path=prof_path,
        report_text=text,
        report_path=report_path,
        elapsed=elapsed,
        errors=tuple(errors),
    )
