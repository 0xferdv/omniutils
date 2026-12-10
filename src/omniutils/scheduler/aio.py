#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步任务调度器.

职责：与同步 `Scheduler` 相同的重叠保护、异常隔离、优雅关停与互斥守卫，
调度循环与异步任务执行运行在事件循环内，同步表达式计算移到工作线程.
依赖方向：只依赖标准库与同包 `schedule` / `guard` / `scheduler` 的统计类型.
关键取舍：用一个调度任务、有界 `asyncio.Queue` 与 `max_workers` 个工作任务；
每个工作项再包成子任务执行，`replace` 通过取消子任务实现可靠取消.
实例绑定创建它的事件循环，所有方法必须在同一个循环内调用.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
import math
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Final, Self, cast

from omniutils.scheduler.guard import TaskGuard
from omniutils.scheduler.schedule import Schedule
from omniutils.scheduler.scheduler import _MISFIRE_TOLERANCE, Overlap, SchedulerStats
from omniutils.utils.callables import is_generator_fun

logger = logging.getLogger(__name__)

# 调度循环与事件等待的最长真实时间，用于假时钟推进后的兜底重算.
_IDLE_WAIT: Final[float] = 0.05

# 一次性任务投递失败后的重试间隔，避免队列满时永久丢失 Delay.
_QUEUE_RETRY_DELAY: Final[float] = 1.0

# 墙钟回拨检测容差.
_CLOCK_EPSILON: Final[float] = 1e-9

# 关停超时取消调度循环后，等待其完成取消的最长真实秒数.
_LOOP_CANCEL_GRACE: Final[float] = 1.0

_OVERLAP_MODES: Final[frozenset[str]] = frozenset(("skip", "queue", "replace"))


def _consume_task_exception(task: asyncio.Future[Any]) -> None:
    """取走无人等待的任务异常，避免事件循环报告“异常未取回”."""
    if task.cancelled():
        return
    with contextlib.suppress(Exception):
        task.exception()


def _release_lease_if_acquired(guard: TaskGuard, name: str, acquire_task: asyncio.Future[Any]) -> None:
    """取消后收尾：线程里的 `acquire` 若已成功，立即在后台释放租约.

    Args:
        guard (TaskGuard): 任务互斥守卫.
        name (str): 任务名.
        acquire_task (asyncio.Future[Any]): 在线程池中执行 `guard.acquire` 的任务.

    Returns:
        None: 无返回值.

    设计逻辑：子任务在 `await to_thread(guard.acquire)` 处被取消时，
    线程仍会继续执行并可能已经拿到租约；协程里的 `acquired` 没来得及赋值，
    `finally` 无法释放. 等 acquire 任务结束后检查结果，成功则补一次释放，
    避免无 TTL 的 `MemoryTaskGuard` 永久占用该任务名.
    """
    if acquire_task.cancelled():
        return
    try:
        acquired = bool(acquire_task.result())
    except asyncio.CancelledError:
        return
    except Exception:  # noqa: BLE001 - acquire 失败时没有租约需要释放
        return
    if not acquired:
        return
    release = asyncio.ensure_future(asyncio.to_thread(guard.release, name))
    release.add_done_callback(_consume_task_exception)


@dataclass(eq=False)
class _AsyncTask:
    """异步调度器中的单个任务状态.

    Args:
        name (str): 唯一任务名.
        schedule (Schedule): 触发表达式.
        func (Callable[..., Any]): 任务函数，可以是同步或异步可调用对象.
        args (tuple[Any, ...]): 位置参数.
        kwargs (dict[str, Any]): 关键字参数.
        uses_wall_clock (bool): 是否使用墙钟.
        next_due (float): 下一次触发时刻.

    设计逻辑：`items` 跟踪排队与执行中的投递；`running_execs` 跟踪当前正在
    执行的子任务，`replace` 通过取消这些子任务实现可靠取消.
    """

    name: str
    schedule: Schedule
    func: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    uses_wall_clock: bool
    next_due: float
    in_flight: int = 0
    items: list[_AsyncWorkItem] = field(default_factory=list)
    running_execs: set[asyncio.Task[None]] = field(default_factory=set)


@dataclass(eq=False)
class _AsyncWorkItem:
    """一次异步投递.

    Args:
        task (_AsyncTask): 对应任务.

    设计逻辑：`cancelled` 标记尚未开始的排队项；`started` 表示工作线程
    已开始处理；`exec_task` 保存子任务引用，便于 `replace` 取消并保持强引用.
    """

    task: _AsyncTask
    cancelled: bool = False
    started: bool = False
    exec_task: asyncio.Task[None] | None = None


def _validate_positive_int(value: int, where: str) -> int:
    """校验正整数配置.

    Args:
        value (int): 待校验值.
        where (str): 报错里的字段位置.

    Returns:
        int: 原值.

    Raises:
        TypeError: 不是整数或为 `bool`.
        ValueError: 不是正整数.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{where} must be an integer; got {value!r}")
    if value < 1:
        raise ValueError(f"{where} must be a positive integer; got {value!r}")
    return value


def _validate_timeout(value: float) -> float:
    """校验关停超时参数.

    Args:
        value (float): 待校验值.

    Returns:
        float: 原值的浮点形式.

    Raises:
        TypeError: 不是数值或为 `bool`.
        ValueError: 不是有限非负数.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"timeout must be a number; got {value!r}")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ValueError(f"timeout must be a finite non-negative number; got {result!r}")
    return result


def _validate_overlap(value: str) -> Overlap:
    """校验重叠策略.

    Args:
        value (str): 待校验值.

    Returns:
        Overlap: 合法字面量.

    Raises:
        ValueError: 不在允许集合中.
    """
    if value not in _OVERLAP_MODES:
        raise ValueError(f"overlap must be one of {sorted(_OVERLAP_MODES)}; got {value!r}")
    return cast("Overlap", value)


class AsyncScheduler:
    """异步任务调度器，绑定创建时的事件循环.

    设计逻辑：`start()` 创建一个调度任务与 `max_workers` 个工作任务；
    调度任务只计算触发并投递；工作任务从有界队列取出工作项后，为每个工作项
    创建子任务执行. 这样 `replace` 可以取消上一轮子任务而不影响工作任务本身.
    用户任务异常被捕获、计数并交给 `on_error`，调度循环继续运行.

    重叠策略与同步版本一致；区别在于 `replace` 在异步实现中可以可靠取消
    正在执行与仍在排队的上一轮工作项（用户代码若吞掉 `CancelledError`，
    取消仍可能失效）.

    Args:
        max_workers (int, optional): 工作任务数，默认 4，必须 `>= 1`.
        queue_size (int, optional): 工作队列容量，默认 64，必须 `>= 1`.
        overlap (Overlap, optional): 重叠策略，默认 `queue`.
        on_error (Callable[[str, BaseException], None] | None, optional):
            任务异常回调，默认 `None`.
        guard (TaskGuard | None, optional): 任务互斥守卫，默认 `None`.
        monotonic (Callable[[], float], optional): 单调时钟函数，默认 `time.monotonic`.
        wall_time (Callable[[], float], optional): 墙钟函数，默认 `time.time`.

    Returns:
        AsyncScheduler: 构造出的调度器实例，此时尚未启动.

    Raises:
        ValueError: 数值配置越界或重叠策略非法.
        TypeError: 时钟参数不可调用.

    Note:
        实例绑定单个事件循环；不要把同一个实例跨循环或跨线程使用.
        同步任务函数会在事件循环线程内直接执行，长时间阻塞会拖住所有任务，
        需要阻塞 I/O 时应在任务内部使用 `asyncio.to_thread`.
        注册期的 `next_after` 由 `add()` 同步调用；运行期与墙钟回拨重算则在工作
        线程执行，自定义表达式阻塞不会拖住事件循环.
    """

    def __init__(
        self,
        *,
        max_workers: int = 4,
        queue_size: int = 64,
        overlap: Overlap = "queue",
        on_error: Callable[[str, BaseException], None] | None = None,
        guard: TaskGuard | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        wall_time: Callable[[], float] = time.time,
    ) -> None:
        """初始化异步调度器，不创建任务.

        Args:
            max_workers (int, optional): 工作任务数，默认 4.
            queue_size (int, optional): 工作队列容量，默认 64.
            overlap (Overlap, optional): 重叠策略，默认 `queue`.
            on_error (Callable[[str, BaseException], None] | None, optional):
                任务异常回调，默认 `None`.
            guard (TaskGuard | None, optional): 任务互斥守卫，默认 `None`.
            monotonic (Callable[[], float], optional): 单调时钟函数.
            wall_time (Callable[[], float], optional): 墙钟函数.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: 数值配置越界或重叠策略非法.
            TypeError: 时钟参数不可调用.
        """
        if not callable(monotonic) or not callable(wall_time):
            raise TypeError("monotonic and wall_time must be callables")
        if on_error is not None and not callable(on_error):
            raise TypeError("on_error must be callable or None")
        self._max_workers = _validate_positive_int(max_workers, "max_workers")
        self._queue_size = _validate_positive_int(queue_size, "queue_size")
        self._overlap = _validate_overlap(overlap)
        self._on_error = on_error
        self._guard = guard
        self._monotonic = monotonic
        self._wall_time = wall_time

        self._queue: asyncio.Queue[_AsyncWorkItem] = asyncio.Queue(maxsize=self._queue_size)
        self._wake = asyncio.Event()
        self._idle = asyncio.Event()
        self._idle.set()
        self._tasks: list[_AsyncTask] = []
        self._workers: list[asyncio.Task[None]] = []
        self._loop_task: asyncio.Task[None] | None = None
        # 专属单线程执行器：表达式计算不能与默认执行器里的业务阻塞 I/O 抢线程，
        # 否则自定义 `next_after` 会被长任务拖慢，触发时间整体后移.
        self._plan_executor: ThreadPoolExecutor | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._stopping = False
        self._last_wall: float | None = None

        self._running = 0
        self._in_flight = 0
        self._submitted = 0
        self._completed = 0
        self._failed = 0
        self._skipped = 0
        self._replaced = 0
        self._queue_full = 0
        self._guard_skipped = 0
        self._guard_errors = 0
        self._schedule_errors = 0
        self._stuck = 0
        self._misfires = 0

    def add(
        self,
        name: str,
        schedule: Schedule,
        func: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> None:
        """注册一个任务.

        Args:
            name (str): 唯一任务名，不允许重复.
            schedule (Schedule): 触发表达式.
            func (Callable[..., Any]): 任务函数，可返回可等待对象.
            *args (Any): 位置参数.
            **kwargs (Any): 关键字参数.

        Returns:
            None: 无返回值.

        Raises:
            ValueError: 名称为空或重复、`next_after` 返回非法值，
                或表达式在可预见范围内不会触发.
            TypeError: `schedule` 或 `func` 不可调用，或 `func` 是生成器/异步生成器函数.
            RuntimeError: 调度器已停止，或已启动后从其它事件循环调用.

        设计逻辑：首次触发时刻在注册时同步计算，因此 `add()` 可能被自定义表达式阻塞；
        已启动后运行期的表达式计算会转到工作线程，不阻塞事件循环.
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("task name must be a non-empty string")
        if not callable(getattr(schedule, "next_after", None)):
            raise TypeError("schedule must provide a callable next_after(now)")
        if not callable(func):
            raise TypeError("task func must be callable")
        if is_generator_fun(func):
            # 生成器/异步生成器调用后只得到未迭代的对象，任务体根本不会执行.
            raise TypeError("AsyncScheduler task func must not be a generator function")
        self._ensure_loop()
        if self._stopping:
            raise RuntimeError("scheduler is stopped; cannot add new tasks")
        if any(task.name == name for task in self._tasks):
            raise ValueError(f"task name already exists: {name!r}")
        uses_wall_clock = bool(getattr(schedule, "uses_wall_clock", False))
        now = self._wall_time() if uses_wall_clock else self._monotonic()
        next_due = self._coerce_due(schedule.next_after(now), name)
        if math.isinf(next_due):
            raise ValueError(f"schedule for task {name!r} will never trigger")
        task = _AsyncTask(
            name=name,
            schedule=schedule,
            func=func,
            args=tuple(args),
            kwargs=dict(kwargs),
            uses_wall_clock=uses_wall_clock,
            next_due=next_due,
        )
        self._tasks.append(task)
        self._wake.set()

    def start(self) -> Self:
        """在当前事件循环中创建调度任务与工作任务.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            RuntimeError: 不在事件循环中调用，或已经启动/停止.

        设计逻辑：所有任务都保存强引用，避免被垃圾回收；
        同时创建专属单线程执行器计算触发表达式，不占用默认执行器；
        调度任务与工作任务都不是 daemon 概念，事件循环关闭前必须 `await stop()`，
        否则在途任务会随循环关闭被取消.
        """
        loop = asyncio.get_running_loop()
        if self._started:
            raise RuntimeError("scheduler already started")
        if self._stopping:
            raise RuntimeError("scheduler is stopped and cannot be restarted")
        self._loop = loop
        self._started = True
        self._last_wall = self._wall_time()
        self._plan_executor = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="omniutils-scheduler-plan",
        )
        self._workers = [
            loop.create_task(self._worker(), name=f"omniutils-async-scheduler-worker-{index}")
            for index in range(self._max_workers)
        ]
        self._loop_task = loop.create_task(self._run_loop(), name="omniutils-async-scheduler")
        return self

    async def stop(self, *, timeout: float = 10.0) -> None:  # noqa: ASYNC109 - public API contract
        """停止投递新任务，并等待在途任务结束.

        Args:
            timeout (float, optional): 最长等待秒数，默认 10.0.

        Returns:
            None: 无返回值；超时后正常返回，不取消在途子任务.

        Raises:
            ValueError: `timeout` 非法.
            RuntimeError: 从其它事件循环调用.

        Note:
            1. 超时后 `stats().stuck` 记录仍未结束的条目数；这些任务不会被强制取消.
            2. 不要在用户任务内部调用 `stop()`：该任务本身属于在途条目，
               等待会持续到超时.
            3. 关停超时使用事件循环的真实时钟，不受注入的调度时钟影响.
            4. 可重复调用；调度任务已被外部取消（例如事件循环关停）时仍正常返回.

        设计逻辑：先设置停止标记并唤醒调度任务，再等待调度任务退出；
        之后等待 `in_flight` 归零，最后尽力等待工作任务自行结束.
        整个过程不取消用户的在途子任务，避免把“关停超时”变成“静默中断业务”.
        """
        wait_timeout = _validate_timeout(timeout)
        if not self._started:
            return
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            raise RuntimeError("AsyncScheduler is bound to another event loop")
        self._stopping = True
        self._wake.set()
        deadline = loop.time() + wait_timeout

        if self._loop_task is not None:
            remaining = max(0.0, deadline - loop.time())
            await self._await_loop_task(remaining)

        remaining = max(0.0, deadline - loop.time())
        if self._in_flight > 0 and remaining > 0:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._idle.wait(), timeout=remaining)
        self._stuck = self._in_flight

        remaining = max(0.0, deadline - loop.time())
        if self._in_flight == 0 and remaining > 0 and self._workers:
            await asyncio.wait(self._workers, timeout=remaining)
        self._shutdown_plan_executor()

    def _shutdown_plan_executor(self) -> None:
        """停止规划执行器；正在运行的表达式计算允许自然结束.

        Returns:
            None: 无返回值.

        设计逻辑：`wait=False` 避免事件循环等待可能阻塞的用户表达式；
        未提交的任务直接取消，已运行的任务在后台线程结束后自然退出.
        """
        executor = self._plan_executor
        self._plan_executor = None
        if executor is not None:
            executor.shutdown(wait=False, cancel_futures=True)

    async def _await_loop_task(self, remaining: float) -> None:
        """在期限内等待调度循环退出，超时或已被取消都不向调用方抛错.

        Args:
            remaining (float): 剩余等待秒数，非负.

        Returns:
            None: 无返回值；最多等待 `remaining + _LOOP_CANCEL_GRACE` 秒.

        设计逻辑：`asyncio.wait` 不会在超时时取消任务，也不会把已被取消的
        任务重新抛给等待者；原始 `wait_for` 在超时取消任务后，第二次
        `stop()` 会把 `CancelledError` 抛给调用方，破坏关停幂等性.
        超时仍取消调度任务以停止投递，并用有界宽限期等待取消落地.
        """
        loop_task = self._loop_task
        if loop_task is None:
            return
        done, _ = await asyncio.wait({loop_task}, timeout=remaining)
        if not done:
            loop_task.cancel()
            await asyncio.wait({loop_task}, timeout=_LOOP_CANCEL_GRACE)
            return
        try:
            loop_task.result()
        except asyncio.CancelledError:
            pass  # 外部取消（例如事件循环关停）不是 stop 的失败
        except Exception:  # 关停路径记录内部错误后继续
            logger.exception("scheduler loop failed during shutdown")

    def stats(self) -> SchedulerStats:
        """返回当前统计快照.

        Returns:
            SchedulerStats: 当前队列、运行数与累计计数.

        设计逻辑：异步状态只在事件循环线程内修改；从其它线程读取整数字段
        不保证多字段完全一致，统计应优先在事件循环内调用.
        """
        return SchedulerStats(
            queued=self._queue.qsize(),
            running=self._running,
            in_flight=self._in_flight,
            queue_capacity=self._queue_size,
            submitted=self._submitted,
            completed=self._completed,
            failed=self._failed,
            skipped=self._skipped,
            replaced=self._replaced,
            queue_full=self._queue_full,
            guard_skipped=self._guard_skipped,
            guard_errors=self._guard_errors,
            schedule_errors=self._schedule_errors,
            stuck=self._stuck,
            misfires=self._misfires,
        )

    def _ensure_loop(self) -> None:
        """确认已启动的实例从绑定的事件循环调用.

        Returns:
            None: 无返回值.

        Raises:
            RuntimeError: 已启动但不在事件循环中，或事件循环不一致.

        设计逻辑：未启动时允许在任何线程注册任务；启动后所有状态变更都走
        `asyncio.Event` 与队列，跨线程直接操作会破坏事件循环的线程约束.
        """
        if not self._started:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError as err:
            raise RuntimeError("AsyncScheduler must be used from its event loop") from err
        if loop is not self._loop:
            raise RuntimeError("AsyncScheduler is bound to another event loop")

    def _coerce_due(self, value: float, name: str) -> float:
        """把调度表达式返回值转成有限浮点时间戳.

        Args:
            value (float): `Schedule.next_after()` 的返回值.
            name (str): 任务名，仅用于报错.

        Returns:
            float: 浮点时间戳；允许 `inf` 表示永不触发.

        Raises:
            TypeError: 返回值不是数值.
            ValueError: 返回值为 `NaN`.
        """
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"schedule for task {name!r} returned a non-numeric next time: {value!r}")
        due = float(value)
        if math.isnan(due):
            raise ValueError(f"schedule for task {name!r} returned NaN")
        return due

    def _clock_now(self, task: _AsyncTask, monotonic: float, wall: float) -> float:
        """按任务类型选择当前时钟读数.

        Args:
            task (_AsyncTask): 目标任务.
            monotonic (float): 当前单调时钟读数.
            wall (float): 当前墙钟读数.

        Returns:
            float: 该任务使用的时钟读数.
        """
        return wall if task.uses_wall_clock else monotonic

    async def _run_loop(self) -> None:
        """异步调度循环：在后台计算触发、投递并等待唤醒."""
        while not self._stopping:
            now_wall = self._wall_time()
            await self._check_wall_rollback(now_wall)
            if self._stopping:
                break
            now_wall = self._wall_time()
            now_mono = self._monotonic()
            due = [
                (task, self._clock_now(task, now_mono, now_wall))
                for task in self._tasks
                if task.next_due <= self._clock_now(task, now_mono, now_wall)
            ]
            plans = await self._plan_in_executor(due) if due else []
            for task, now, next_due in plans:
                self._fire(task, now, next_due)
            if self._stopping:
                break
            now_mono = self._monotonic()
            now_wall = self._wall_time()
            wait = self._next_wait(now_mono, now_wall)
            self._wake.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), timeout=wait)

    async def _check_wall_rollback(self, now_wall: float) -> None:
        """检测墙钟回拨，并在工作线程重算墙钟任务.

        Args:
            now_wall (float): 本轮墙钟读数.

        Returns:
            None: 无返回值.

        设计逻辑：只在回拨时记录 WARNING 并重算，不补跑历史任务；
        回拨不会影响 `Interval` / `Delay`，因为它们使用单调时钟.
        自定义表达式可能阻塞，必须移到工作线程，不能卡住事件循环.
        """
        last = self._last_wall
        self._last_wall = now_wall
        if last is None or now_wall >= last - _CLOCK_EPSILON:
            return
        logger.warning(
            "scheduler wall clock moved backwards from %.3f to %.3f; recomputing wall-clock schedules without catch-up",
            last,
            now_wall,
        )
        wall_tasks = [(task, now_wall) for task in list(self._tasks) if task.uses_wall_clock]
        if not wall_tasks:
            return
        plans = await self._plan_in_executor(wall_tasks)
        for task, _now, next_due in plans:
            if math.isinf(next_due):
                # 回拨重算失败时同样移除任务，避免留下永久静默的僵尸条目.
                self._remove_task(task)
            else:
                task.next_due = next_due

    def _next_wait(self, now_mono: float, now_wall: float) -> float:
        """计算下一次等待时长.

        Args:
            now_mono (float): 当前单调时钟读数.
            now_wall (float): 当前墙钟读数.

        Returns:
            float: `[0, _IDLE_WAIT]` 范围内的等待秒数.
        """
        wait = _IDLE_WAIT
        for task in self._tasks:
            remaining = task.next_due - self._clock_now(task, now_mono, now_wall)
            if remaining < wait:
                wait = max(remaining, 0.0)
        return wait

    def _next_due(self, task: _AsyncTask, now: float) -> float:
        """计算下一次触发时刻，隔离表达式异常.

        Args:
            task (_AsyncTask): 目标任务.
            now (float): 当前时钟读数.

        Returns:
            float: 下一次触发时刻；失败或不再前进时返回 `inf` 并由调用方移除任务.
        """
        try:
            value = self._coerce_due(task.schedule.next_after(now), task.name)
        except BaseException:  # 自定义表达式异常不能终止调度循环
            self._schedule_errors += 1
            logger.exception("scheduler failed to compute next run for task %s", task.name)
            return math.inf
        if value <= now:
            self._schedule_errors += 1
            logger.error(
                "scheduler schedule for task %s did not advance past now; task removed",
                task.name,
            )
            return math.inf
        return value

    async def _plan_in_executor(
        self,
        entries: list[tuple[_AsyncTask, float]],
    ) -> list[tuple[_AsyncTask, float, float]]:
        """在专属工作线程批量计算下一次触发.

        Args:
            entries (list[tuple[_AsyncTask, float]]): 任务与计算时使用的时钟读数.

        Returns:
            list[tuple[_AsyncTask, float, float]]: 任务、时钟读数与下一轮触发时刻.

        Raises:
            RuntimeError: 调度器未启动时执行器不存在.

        设计逻辑：自定义 `next_after` 可能阻塞，必须离开事件循环；
        使用专属单线程执行器而不是默认执行器，避免与业务 `to_thread`、
        守卫阻塞 I/O 争抢线程，导致触发时间被无关任务拖后.
        """
        executor = self._plan_executor
        if executor is None:
            raise RuntimeError("AsyncScheduler is not started")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(executor, self._plan_tasks, entries)

    def _plan_tasks(self, entries: list[tuple[_AsyncTask, float]]) -> list[tuple[_AsyncTask, float, float]]:
        """在工作线程批量计算下一次触发，保持到期快照的计算顺序.

        Args:
            entries (list[tuple[_AsyncTask, float]]): 任务与计算时使用的时钟读数.

        Returns:
            list[tuple[_AsyncTask, float, float]]: 任务、时钟读数与下一轮触发时刻.

        设计逻辑：一次线程调用算完整批快照，避免逐个 await 让假时钟推进或新任务
        注册插入计算过程；表达式异常仍由 `_next_due` 隔离并转换为 `inf`.
        """
        return [(task, now, self._next_due(task, now)) for task, now in entries]

    def _fire(self, task: _AsyncTask, now: float, next_due: float) -> None:
        """把后台算好的下一轮时间落地并投递本轮任务.

        Args:
            task (_AsyncTask): 到期任务.
            now (float): 计算下一轮时使用的当前时刻.
            next_due (float): 已算好的下一次触发时刻；`inf` 表示不再触发.

        Returns:
            None: 无返回值.

        设计逻辑：只有成功入队才移除一次性任务，否则延迟重试，
        避免队列满导致 `Delay` 永久丢失.
        `now` 明显晚于原定触发时刻时只记 misfire，错过的周期不补跑：
        事件循环被长任务占用后，一轮触发合并为当前时刻的一次执行.
        本方法只在事件循环内调用，不再执行用户表达式.
        """
        if self._stopping:
            return
        if now - task.next_due > _MISFIRE_TOLERANCE:
            self._misfires += 1
        task.next_due = next_due
        submitted = self._submit(task)
        if math.isinf(next_due):
            if submitted:
                self._remove_task(task)
            else:
                task.next_due = now + _QUEUE_RETRY_DELAY

    def _submit(self, task: _AsyncTask) -> bool:
        """按重叠策略把一次触发放入异步队列.

        Args:
            task (_AsyncTask): 到期任务.

        Returns:
            bool: 成功进入工作队列为 `True`；被跳过或队列满为 `False`.

        设计逻辑：队列容量按活跃条目计算；取消项会先从队列移除，
        因此 `replace` 不会因旧项占位而丢弃本轮. 队列满只计数并返回失败，
        不阻塞调度循环.
        """
        if self._overlap == "skip" and task.in_flight > 0:
            self._skipped += 1
            return False
        if self._overlap == "replace":
            self._cancel_pending(task)
        if self._queue.qsize() >= self._queue_size:
            self._queue_full += 1
            logger.warning("scheduler queue is full; dropped task %s", task.name)
            return False
        item = _AsyncWorkItem(task=task)
        self._queue.put_nowait(item)
        task.items.append(item)
        task.in_flight += 1
        self._in_flight += 1
        self._submitted += 1
        self._idle.clear()
        return True

    def _cancel_pending(self, task: _AsyncTask) -> None:
        """取消任务上一轮的排队项与执行中子任务.

        Args:
            task (_AsyncTask): 目标任务.

        Returns:
            None: 无返回值.

        设计逻辑：排队项标记 `cancelled` 后立即从 `asyncio.Queue` 移除，
        释放容量给本轮；执行中的子任务调用 `cancel()`，其工作任务的
        `finally` 负责最终清理. 用户代码若吞掉 `CancelledError`，取消仍可能失效.
        """
        cancelled: set[_AsyncWorkItem] = set()
        for item in task.items:
            if not item.started and not item.cancelled:
                item.cancelled = True
                task.in_flight -= 1
                self._in_flight -= 1
                self._replaced += 1
                cancelled.add(item)
        if cancelled:
            task.items = [item for item in task.items if item not in cancelled]
            self._purge_cancelled_queue()
        for child in list(task.running_execs):
            if not child.done():
                child.cancel()
                self._replaced += 1

    def _purge_cancelled_queue(self) -> None:
        """把已取消的排队项从 `asyncio.Queue` 中移除并保留其余顺序.

        Returns:
            None: 无返回值.

        设计逻辑：`asyncio.Queue` 不提供按对象删除接口；调度循环与工作任务
        在同一事件循环内，且本方法不含 await，因此可以安全地取出全部条目、
        过滤后按原顺序放回. 容量在取出后已经释放，放回不会触发 `QueueFull`.
        """
        live: list[_AsyncWorkItem] = []
        while True:
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if not item.cancelled:
                live.append(item)
        for item in live:
            self._queue.put_nowait(item)

    def _remove_task(self, task: _AsyncTask) -> None:
        """按身份从任务表移除任务.

        Args:
            task (_AsyncTask): 要移除的任务.

        Returns:
            None: 无返回值.
        """
        self._tasks = [candidate for candidate in self._tasks if candidate is not task]

    async def _worker(self) -> None:
        """工作任务主循环：取出投递并等待其子任务完成."""
        while True:
            try:
                item = await asyncio.wait_for(self._queue.get(), timeout=_IDLE_WAIT)
            except TimeoutError:
                if self._stopping and self._in_flight == 0:
                    return
                continue
            child: asyncio.Task[None] | None = None
            try:
                if not item.cancelled:
                    item.started = True
                    self._running += 1
                    child = asyncio.create_task(self._execute(item))
                    item.exec_task = child
                    item.task.running_execs.add(child)
                    try:
                        await child
                    except asyncio.CancelledError:
                        if not child.cancelled():
                            child.cancel()
                            raise
            finally:
                if item.started:
                    self._running -= 1
                    item.task.in_flight -= 1
                    self._in_flight -= 1
                    if item in item.task.items:
                        item.task.items.remove(item)
                    if child is not None:
                        item.task.running_execs.discard(child)
                    item.exec_task = None
                    if self._in_flight == 0:
                        self._idle.set()
            if self._stopping and self._in_flight == 0:
                return

    async def _execute(self, item: _AsyncWorkItem) -> None:
        """执行一次工作项，包含互斥守卫与异常隔离.

        Args:
            item (_AsyncWorkItem): 待执行条目.

        Returns:
            None: 无返回值；用户任务异常不会向外传播，取消会向上传播.

        设计逻辑：守卫是同步协议，获取与释放都通过 `asyncio.to_thread`
        避免阻塞事件循环；用户函数可以是协程或普通函数，普通函数直接在
        事件循环线程执行，调用方需自行避免长时间阻塞.
        """
        task = item.task
        guard = self._guard
        acquired = False
        if guard is not None:
            acquire_task: asyncio.Future[Any] = asyncio.ensure_future(asyncio.to_thread(guard.acquire, task.name))
            acquire_task.add_done_callback(_consume_task_exception)
            try:
                acquired = bool(await asyncio.shield(acquire_task))
            except asyncio.CancelledError:
                # 线程中的 acquire 可能已经成功；等它结束后按结果补偿释放，
                # 否则取消与拿到租约之间的窗口会让任务名被永久占用.
                acquire_task.add_done_callback(functools.partial(_release_lease_if_acquired, guard, task.name))
                raise
            except BaseException:  # 守卫故障不能终止调度
                self._guard_errors += 1
                logger.exception("scheduler guard acquire failed for task %s", task.name)
                return
            if not acquired:
                self._guard_skipped += 1
                return
        try:
            try:
                result = task.func(*task.args, **task.kwargs)
                if inspect.isawaitable(result):
                    await result
            except asyncio.CancelledError:
                raise
            except BaseException as err:  # 任务异常必须隔离
                self._failed += 1
                logger.exception("scheduler task %s failed", task.name)
                await self._notify_error(task.name, err)
            else:
                self._completed += 1
        finally:
            if guard is not None and acquired:
                # 先确保释放任务被调度：即使当前子任务在进入 finally 后又被取消，
                # 释放动作仍会在独立任务中执行，不会把无 TTL 的守卫永久占住.
                release = asyncio.ensure_future(asyncio.to_thread(guard.release, task.name))
                release.add_done_callback(_consume_task_exception)
                try:
                    await asyncio.shield(release)
                except asyncio.CancelledError:
                    raise
                except BaseException:  # 释放失败只计数
                    self._guard_errors += 1
                    logger.exception("scheduler guard release failed for task %s", task.name)

    async def _notify_error(self, name: str, err: BaseException) -> None:
        """调用 `on_error`，并隔离回调自身异常.

        Args:
            name (str): 任务名.
            err (BaseException): 用户任务异常.

        Returns:
            None: 无返回值.

        Raises:
            asyncio.CancelledError: 通知期间被取消，原样传播.

        设计逻辑：异步调度器允许同步或异步回调；返回 awaitable 时直接等待，
        避免协程从未被 await 而静默丢失通知. 回调自身异常只记日志，
        不能终止调度，也不能覆盖传给回调的原始任务异常.
        """
        if self._on_error is None:
            return
        try:
            result = self._on_error(name, err)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except BaseException:  # on_error 失败不能终止调度
            logger.exception("scheduler on_error callback failed for task %s", name)


__all__ = ("AsyncScheduler",)
