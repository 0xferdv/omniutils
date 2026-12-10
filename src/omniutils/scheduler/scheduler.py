#!/usr/bin/python3

# @Author : 0xfe
# @File   : scheduler.py
# @Time   : 2026/12/05

"""进程内任务调度器：一个调度线程、有界工作队列与固定工作线程.

职责：按 `Schedule` 计算触发时刻，把任务投递到有界队列，由工作线程执行；
提供重叠保护、异常隔离、优雅关停与可选的跨进程互斥.
依赖方向：只依赖标准库与同包 `schedule` / `guard`；不依赖任何客户端实现.
关键取舍：调度线程只计算与投递，绝不执行用户任务；用户任务异常只记录与计数，
不会终止调度循环；队列满时按重叠策略丢弃并计数，不无限堆积.
生命周期一次性：`start()` 成功后只能 `stop()`，不能重新启动.
"""

from __future__ import annotations

import inspect
import logging
import math
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Final, Literal, Self, cast

from omniutils.scheduler.guard import TaskGuard
from omniutils.scheduler.schedule import Schedule
from omniutils.utils.callables import is_await_fun, is_generator_fun

logger = logging.getLogger(__name__)

# 重叠策略：queue 默认排队；skip 跳过本轮；replace 取消上一轮.
Overlap = Literal["skip", "queue", "replace"]

_OVERLAP_MODES: Final[frozenset[str]] = frozenset(("skip", "queue", "replace"))

# 调度线程与工作线程的最长真实等待时间.
# 假时钟推进后没有系统事件可以唤醒条件变量，因此用短超时兜底重新计算；
# 生产环境中的定时精度由此值与本轮计算耗时共同决定.
_IDLE_WAIT: Final[float] = 0.05

# 一次性任务投递失败后的重试间隔，避免队列满时永久丢失 Delay.
_QUEUE_RETRY_DELAY: Final[float] = 1.0

# 墙钟回拨检测的容差，避免浮点噪声导致误报.
_CLOCK_EPSILON: Final[float] = 1e-9

# 触发迟到超过该秒数记为一次 misfire：错过的周期不补跑，只在当前时刻触发一次.
_MISFIRE_TOLERANCE: Final[float] = 1.0


@dataclass(frozen=True)
class SchedulerStats:
    """调度器的不可变统计快照.

    Args:
        queued (int): 当前工作队列中的活跃条目数；取消项会立即移出队列.
        running (int): 当前正在执行用户任务的线程数.
        in_flight (int): 已投递但尚未结束的条目数（排队 + 执行中）.
        queue_capacity (int): 工作队列容量.
        submitted (int): 成功进入工作队列的总次数.
        completed (int): 正常返回的任务次数.
        failed (int): 用户任务抛出异常的次数.
        skipped (int): `overlap="skip"` 时因上一轮未结束而跳过的次数.
        replaced (int): `overlap="replace"` 时被取消的上一轮条目数.
        queue_full (int): 因工作队列已满而丢弃的投递次数.
        guard_skipped (int): 互斥守卫未获取到租约而跳过的次数.
        guard_errors (int): 守卫获取或释放失败的次数.
        schedule_errors (int): 计算下一次触发失败或返回非法值的次数.
        stuck (int): 最近一次 `stop()` 超时时仍未结束的条目数.
        misfires (int): 触发迟到超过 1 秒的次数；错过的周期不补跑，只记一次.

    设计逻辑：快照在同一把锁内复制，调用方拿到后可以安全跨线程读取；
    `queue_full` 与 `skipped` 分开计数，便于区分“背压”与“重叠保护”导致的丢弃.
    """

    queued: int
    running: int
    in_flight: int
    queue_capacity: int
    submitted: int
    completed: int
    failed: int
    skipped: int
    replaced: int
    queue_full: int
    guard_skipped: int
    guard_errors: int
    schedule_errors: int
    stuck: int
    misfires: int = 0


@dataclass(eq=False)
class _Task:
    """单个已注册任务的运行状态.

    Args:
        name (str): 唯一任务名，也用于互斥守卫的键.
        schedule (Schedule): 触发时间表达式.
        func (Callable[..., Any]): 用户任务.
        args (tuple[Any, ...]): 用户任务的位置参数.
        kwargs (dict[str, Any]): 用户任务的关键字参数.
        uses_wall_clock (bool): 是否使用墙钟计算触发时刻.
        next_due (float): 下一次触发的时刻，单位与所用时钟一致.

    设计逻辑：可变状态只在调度线程与工作线程之间通过 `Scheduler` 的条件变量保护；
    `eq=False` 让列表移除按身份而不是按字段比较，避免递归比较用户参数.
    """

    name: str
    schedule: Schedule
    func: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    uses_wall_clock: bool
    next_due: float
    in_flight: int = 0
    items: list[_WorkItem] = field(default_factory=list)


@dataclass(eq=False)
class _WorkItem:
    """一次待执行或执行中的任务投递.

    Args:
        task (_Task): 对应的任务定义.

    设计逻辑：`cancelled` 只在调度线程与工作线程的锁内读写；
    `started` 表示工作线程已开始执行，用于 `replace` 区分“可取消的排队项”
    与“同步实现无法取消的运行项”.
    """

    task: _Task
    cancelled: bool = False
    started: bool = False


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
        Overlap: 合法的字面量类型.

    Raises:
        ValueError: 不在 `skip` / `queue` / `replace` 中.
    """
    if value not in _OVERLAP_MODES:
        raise ValueError(f"overlap must be one of {sorted(_OVERLAP_MODES)}; got {value!r}")
    return cast("Overlap", value)


class Scheduler:
    """同步任务调度器.

    设计逻辑：`start()` 创建一个调度线程与 `max_workers` 个工作线程；
    调度线程只计算下一次触发并调用 `queue.put_nowait()`，工作线程从有界队列
    取任务执行. 用户任务的异常在 `_execute()` 内被捕获、计数并交给 `on_error`，
    不会冒泡到工作线程或调度循环.

    重叠策略：

    - `queue`（默认）：允许同一任务的多轮在队列中排队，受 `queue_size` 背压.
    - `skip`：上一轮（排队或执行中）未结束时跳过本轮，并累加 `skipped`.
    - `replace`：取消上一轮. 同步实现只能可靠取消尚未开始的排队项；
      正在运行的线程无法被安全终止，因此运行中的上一轮会继续执行，
      新一轮仍会入队. 需要可靠取消请使用 `AsyncScheduler`.

    时间：`Interval` / `Delay` 使用注入的单调时钟，`Cron` 使用注入的墙钟；
    调度器按每个任务的 `uses_wall_clock` 属性分别取时钟，因此可以混合运行.
    墙钟回拨时记录 WARNING 并重算墙钟任务的下一次触发，不补跑历史任务.

    Args:
        max_workers (int, optional): 工作线程数，默认 4，必须 `>= 1`.
        queue_size (int, optional): 工作队列容量，默认 64，必须 `>= 1`.
        overlap (Overlap, optional): 重叠策略，默认 `queue`.
        on_error (Callable[[str, BaseException], None] | None, optional):
            任务异常回调，接收任务名与原始异常；默认 `None`.
        guard (TaskGuard | None, optional): 跨进程互斥守卫；默认 `None`.
        monotonic (Callable[[], float], optional): 单调时钟函数，默认 `time.monotonic`.
        wall_time (Callable[[], float], optional): 墙钟函数，默认 `time.time`.

    Returns:
        Scheduler: 构造出的调度器实例，此时尚未创建线程.

    Raises:
        ValueError: 数值配置越界或重叠策略非法.
        TypeError: `monotonic` / `wall_time` 不可调用.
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
        """初始化调度器，不启动线程.

        Args:
            max_workers (int, optional): 工作线程数，默认 4.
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
        if on_error is not None and is_await_fun(on_error):
            raise TypeError("on_error must be synchronous; use AsyncScheduler for coroutine callbacks")
        self._max_workers = _validate_positive_int(max_workers, "max_workers")
        self._queue_size = _validate_positive_int(queue_size, "queue_size")
        self._overlap = _validate_overlap(overlap)
        self._on_error = on_error
        self._guard = guard
        self._monotonic = monotonic
        self._wall_time = wall_time

        self._condition = threading.Condition()
        self._queue: deque[_WorkItem] = deque()
        self._tasks: list[_Task] = []
        self._workers: list[threading.Thread] = []
        self._scheduler_thread: threading.Thread | None = None
        self._started = False
        self._stopping = False
        self._last_wall: float | None = None

        # 计数器全部由 `_condition` 保护.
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
            name (str): 唯一任务名，重复名称会拒绝.
            schedule (Schedule): 触发时间表达式.
            func (Callable[..., Any]): 任务函数.
            *args (Any): 传给 `func` 的位置参数.
            **kwargs (Any): 传给 `func` 的关键字参数.

        Returns:
            None: 无返回值.

        Raises:
            ValueError: 名称为空或重复、`schedule.next_after` 返回非法值，
                或表达式在可预见范围内不会触发.
            TypeError: `schedule` 没有可调用的 `next_after`、`func` 不可调用，
                或 `func` 是协程函数/生成器函数.
            RuntimeError: 调度器已经停止，不能再注册新任务.

        设计逻辑：第一次触发时刻在注册时计算，因此“从注册时刻开始计时”；
        `Delay` 的一次性状态也在此刻进入已计算状态.
        调度器已启动时注册同样安全，新任务会在下一次调度循环被看到.
        同步调度器不能 await，因此协程函数必须在注册期拒绝，而不是静默丢弃；
        生成器函数调用后只得到未迭代的生成器对象，同样在注册期拒绝.
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("task name must be a non-empty string")
        if not callable(getattr(schedule, "next_after", None)):
            raise TypeError("schedule must provide a callable next_after(now)")
        if not callable(func):
            raise TypeError("task func must be callable")
        if is_generator_fun(func):
            # 生成器函数调用后只得到未被迭代的生成器对象，任务体根本不会执行.
            raise TypeError("Scheduler task func must not be a generator function")
        if is_await_fun(func):
            raise TypeError("Scheduler task func must be synchronous; use AsyncScheduler")
        uses_wall_clock = bool(getattr(schedule, "uses_wall_clock", False))
        with self._condition:
            if self._stopping:
                raise RuntimeError("scheduler is stopped; cannot add new tasks")
            if any(task.name == name for task in self._tasks):
                raise ValueError(f"task name already exists: {name!r}")
        # 用户表达式在锁外执行：自定义 `next_after` 可能含 I/O 或阻塞，
        # 持锁调用会拖住调度线程、工作线程与 stop().
        now = self._wall_time() if uses_wall_clock else self._monotonic()
        next_due = self._coerce_due(schedule.next_after(now), name)
        if math.isinf(next_due):
            raise ValueError(f"schedule for task {name!r} will never trigger")
        task = _Task(
            name=name,
            schedule=schedule,
            func=func,
            args=tuple(args),
            kwargs=dict(kwargs),
            uses_wall_clock=uses_wall_clock,
            next_due=next_due,
        )
        with self._condition:
            # 计算期间调度器可能已被停止，或同名任务被另一个线程抢先注册.
            if self._stopping:
                raise RuntimeError("scheduler is stopped; cannot add new tasks")
            if any(existing.name == name for existing in self._tasks):
                raise ValueError(f"task name already exists: {name!r}")
            self._tasks.append(task)
            self._condition.notify_all()

    def start(self) -> Self:
        """启动调度线程与工作线程.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            RuntimeError: 已经启动或已经停止.

        设计逻辑：线程创建与 `start()` 都在条件锁内完成，`stop()` 因此不会
        观察到“已标记启动但线程尚未创建”的半启动状态（对未启动线程 join 会抛
        `RuntimeError`）. 目标线程启动后会先尝试获取同一把条件锁，
        阻塞到本方法释放锁为止，不会与持锁启动形成死锁.
        线程全部为 daemon，进程异常退出时不会因为调度器阻止退出.
        正常生命周期仍应显式调用 `stop()` 以排空在途任务.
        """
        with self._condition:
            if self._started:
                raise RuntimeError("scheduler already started")
            if self._stopping:
                raise RuntimeError("scheduler is stopped and cannot be restarted")
            self._started = True
            self._last_wall = self._wall_time()
            self._workers = [
                threading.Thread(
                    target=self._worker,
                    name=f"omniutils-scheduler-worker-{index}",
                    daemon=True,
                )
                for index in range(self._max_workers)
            ]
            self._scheduler_thread = threading.Thread(
                target=self._run_loop,
                name="omniutils-scheduler",
                daemon=True,
            )
            for worker in self._workers:
                worker.start()
            self._scheduler_thread.start()
        return self

    def stop(self, *, timeout: float = 10.0) -> None:
        """停止投递新任务，并等待在途任务结束.

        Args:
            timeout (float, optional): 最长等待秒数，默认 10.0；必须有限且非负.

        Returns:
            None: 无返回值；超时后也正常返回，不抛异常、不杀线程.

        Raises:
            ValueError: `timeout` 非法.

        Note:
            1. 超时后 `stats().stuck` 记录仍未结束的条目数；
               工作线程会继续执行，直到任务自行结束.
            2. 不要在用户任务内部调用 `stop()`：该任务本身属于在途条目，
               等待会一直持续到超时.
            3. 关停超时使用真实单调时钟，不受注入的调度时钟影响，
               保证假时钟测试不会无限等待.

        设计逻辑：先在锁内设置停止标记并唤醒调度线程，之后在锁外 join
        调度线程、在条件变量上等待 `in_flight` 归零；用户代码与线程 join
        都不在持锁状态执行.
        """
        wait_timeout = _validate_timeout(timeout)
        with self._condition:
            if not self._started:
                return
            self._stopping = True
            self._condition.notify_all()

        deadline = time.monotonic() + wait_timeout
        scheduler_thread = self._scheduler_thread
        current = threading.current_thread()
        if scheduler_thread is not None and scheduler_thread is not current:
            scheduler_thread.join(timeout=max(0.0, deadline - time.monotonic()))

        with self._condition:
            while self._in_flight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(timeout=remaining)
            self._stuck = self._in_flight
            self._condition.notify_all()

        for worker in self._workers:
            if worker is current:
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            worker.join(timeout=remaining)

    def stats(self) -> SchedulerStats:
        """返回当前统计快照.

        Returns:
            SchedulerStats: 同一把锁内读取的计数与队列状态.

        设计逻辑：队列长度与其它计数在同一把锁内读取，语义自洽；
        已取消条目会立即从队列移除，因此 `queued` 只表示活跃等待项.
        """
        with self._condition:
            return SchedulerStats(
                queued=len(self._queue),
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

        设计逻辑：`NaN` 无法参与比较，会让任务永久静默不触发；
        在注册期拒绝比运行期静默更可诊断. `inf` 是合法状态，表示不再触发.
        """
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"schedule for task {name!r} returned a non-numeric next time: {value!r}")
        due = float(value)
        if math.isnan(due):
            raise ValueError(f"schedule for task {name!r} returned NaN")
        return due

    def _clock_now(self, task: _Task, monotonic: float, wall: float) -> float:
        """按任务类型选择当前时钟读数.

        Args:
            task (_Task): 目标任务.
            monotonic (float): 当前单调时钟读数.
            wall (float): 当前墙钟读数.

        Returns:
            float: 该任务使用的时钟读数.
        """
        return wall if task.uses_wall_clock else monotonic

    def _run_loop(self) -> None:
        """调度线程主循环：计算到期任务、投递并等待下一次唤醒.

        设计逻辑：用户提供的 `Schedule.next_after` 在条件锁外执行；
        它可能是含 I/O 或阻塞的自定义实现，持锁执行会让 `add()` / `stop()`
        与工作线程的进出队全部等待，`stop(timeout)` 也就无法按超时返回.
        锁外计算结束后重新加锁，并按任务身份校验它仍在注册表中再落地结果；
        计算期间被取消的任务不会再被投递.
        """
        while True:
            with self._condition:
                if self._stopping:
                    return
                now_wall = self._wall_time()
                rollback_tasks = self._detect_wall_rollback_locked(now_wall)
            wall_plans = [(task, self._next_due(task, now_wall)) for task in rollback_tasks]
            with self._condition:
                if self._stopping:
                    return
                self._apply_wall_plans_locked(wall_plans)
                now_wall = self._wall_time()
                now_mono = self._monotonic()
                due = [
                    (task, self._clock_now(task, now_mono, now_wall))
                    for task in self._tasks
                    if task.next_due <= self._clock_now(task, now_mono, now_wall)
                ]
            plans = [(task, now, self._next_due(task, now)) for task, now in due]
            with self._condition:
                if self._stopping:
                    return
                for task, now, next_due in plans:
                    self._apply_fire_locked(task, now, next_due)
                now_wall = self._wall_time()
                now_mono = self._monotonic()
                wait = self._next_wait_locked(now_mono, now_wall)
                self._condition.wait(timeout=wait)

    def _detect_wall_rollback_locked(self, now_wall: float) -> list[_Task]:
        """检测墙钟回拨并返回需要重算的墙钟任务快照.

        Args:
            now_wall (float): 本轮墙钟读数.

        Returns:
            list[_Task]: 需要重新计算 `next_due` 的任务；未回拨时为空列表.

        设计逻辑：只在回拨时记录 WARNING；已错过的历史触发不会补跑.
        容差用于吸收浮点表示噪声. 必须在 `_condition` 内调用；
        真正的 `next_after` 由调用方在锁外执行.
        """
        last = self._last_wall
        self._last_wall = now_wall
        if last is None or now_wall >= last - _CLOCK_EPSILON:
            return []
        logger.warning(
            "scheduler wall clock moved backwards from %.3f to %.3f; recomputing wall-clock schedules without catch-up",
            last,
            now_wall,
        )
        return [task for task in self._tasks if task.uses_wall_clock]

    def _apply_wall_plans_locked(self, plans: list[tuple[_Task, float]]) -> None:
        """落地墙钟重算结果；计算失败（`inf`）的任务直接移除.

        Args:
            plans (list[tuple[_Task, float]]): 任务与重算后的触发时刻.

        Returns:
            None: 无返回值.

        设计逻辑：重算发生在锁外，期间任务可能已被取消或替换；
        按身份校验后再写入，避免复活已移除的任务.
        `inf` 表示表达式失败、返回 NaN 或不再前进，
        必须移除而不是留下永久静默的僵尸任务（同名注册会一直被拒绝）.
        """
        for task, next_due in plans:
            if task not in self._tasks:
                continue
            if math.isinf(next_due):
                self._remove_task_locked(task)
                continue
            task.next_due = next_due

    def _next_wait_locked(self, now_mono: float, now_wall: float) -> float:
        """计算下一次条件变量等待时长.

        Args:
            now_mono (float): 当前单调时钟读数.
            now_wall (float): 当前墙钟读数.

        Returns:
            float: `[0, _IDLE_WAIT]` 范围内的真实等待秒数.

        设计逻辑：取所有任务剩余时间的最小值，但不超过短轮询上限，
        使假时钟推进或外部状态变化能在有限时间内被重新计算.
        """
        wait = _IDLE_WAIT
        for task in self._tasks:
            remaining = task.next_due - self._clock_now(task, now_mono, now_wall)
            if remaining < wait:
                wait = max(remaining, 0.0)
        return wait

    def _next_due(self, task: _Task, now: float) -> float:
        """计算任务的下一次触发时刻，隔离表达式异常.

        Args:
            task (_Task): 目标任务.
            now (float): 该任务所用时钟的当前读数.

        Returns:
            float: 下一次触发时刻；表达式失败、返回 `NaN` 或不再前进时返回 `inf`.

        设计逻辑：自定义 `Schedule` 的异常不能终止调度线程；
        失败时计数并移除任务（返回 `inf` 由调用方移除），避免每个循环重复报错.
        返回不晚于 `now` 的值视为实现违反契约，直接移除任务；
        若改用 `now + MIN_RESCHEDULE` 会让坏表达式以微秒级反复触发.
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

    def _apply_fire_locked(self, task: _Task, now: float, next_due: float) -> None:
        """把锁外算好的下一轮时间落地并投递本轮任务.

        Args:
            task (_Task): 到期任务.
            now (float): 计算下一轮时使用的当前时刻.
            next_due (float): 已算好的下一次触发时刻；`inf` 表示不再触发.

        Returns:
            None: 无返回值.

        设计逻辑：`next_after` 在锁外执行，期间任务可能已被取消；
        先按身份校验再写入，避免复活已移除任务.
        `now` 明显晚于原定触发时刻时只记 misfire，错过的周期不补跑：
        调度线程阻塞或系统暂停后，一轮触发合并为当前时刻的一次执行.
        `inf` 表示一次性任务或永不触发；只有成功入队才移除一次性任务，
        否则在短暂延迟后重试，避免队列满时静默丢弃 `Delay`.
        """
        if task not in self._tasks:
            return
        if now - task.next_due > _MISFIRE_TOLERANCE:
            self._misfires += 1
        task.next_due = next_due
        submitted = self._submit_locked(task)
        if math.isinf(next_due):
            if submitted:
                self._remove_task_locked(task)
            else:
                task.next_due = now + _QUEUE_RETRY_DELAY

    def _submit_locked(self, task: _Task) -> bool:
        """按重叠策略把一次触发放入工作队列.

        Args:
            task (_Task): 到期任务.

        Returns:
            bool: 成功进入工作队列为 `True`；被跳过或队列满为 `False`.

        设计逻辑：所有状态在同一临界区内更新；队列按活跃条目计数，
        取消项会立即从队列移除，因此 `replace` 不会因旧项占位而丢弃新一轮.
        队列满只计数并返回失败，不阻塞调度线程.
        """
        if self._overlap == "skip" and task.in_flight > 0:
            self._skipped += 1
            return False
        if self._overlap == "replace":
            self._cancel_queued_locked(task)
        if len(self._queue) >= self._queue_size:
            self._queue_full += 1
            logger.warning("scheduler queue is full; dropped task %s", task.name)
            return False
        item = _WorkItem(task=task)
        self._queue.append(item)
        task.items.append(item)
        task.in_flight += 1
        self._in_flight += 1
        self._submitted += 1
        self._condition.notify()
        return True

    def _cancel_queued_locked(self, task: _Task) -> None:
        """取消任务尚未开始的排队条目并从队列移除.

        Args:
            task (_Task): 目标任务.

        Returns:
            None: 无返回值.

        设计逻辑：只标记 `started=False` 的条目并立即减少 `in_flight`；
        同步实现无法安全终止已开始的线程，因此这些条目继续执行.
        取消项必须从队列中移除，否则会占用 `queue_size` 并把新一轮挤掉.
        """
        cancelled: set[_WorkItem] = set()
        for item in task.items:
            if not item.started and not item.cancelled:
                item.cancelled = True
                task.in_flight -= 1
                self._in_flight -= 1
                self._replaced += 1
                cancelled.add(item)
        if cancelled:
            task.items = [item for item in task.items if item not in cancelled]
            self._queue = deque(item for item in self._queue if item not in cancelled)

    def _remove_task_locked(self, task: _Task) -> None:
        """按身份从任务表移除任务.

        Args:
            task (_Task): 要移除的任务.

        Returns:
            None: 无返回值.

        设计逻辑：用 `is` 比较而不是 dataclass 字段比较，避免比较用户参数；
        不在 `due` 列表迭代期间修改原列表（调用方在之后才移除）.
        """
        self._tasks = [candidate for candidate in self._tasks if candidate is not task]

    def _worker(self) -> None:
        """工作线程主循环：从队列取任务并执行."""
        while True:
            with self._condition:
                while not self._queue:
                    if self._stopping:
                        return
                    self._condition.wait(timeout=_IDLE_WAIT)
                item = self._queue.popleft()
                if item.cancelled:
                    continue
                item.started = True
                self._running += 1
            try:
                self._execute(item)
            except BaseException:  # 工作线程必须继续服务后续任务
                logger.exception(
                    "scheduler worker failed while running task %s",
                    item.task.name,
                )
            finally:
                with self._condition:
                    self._running -= 1
                    item.task.in_flight -= 1
                    self._in_flight -= 1
                    if item in item.task.items:
                        item.task.items.remove(item)
                    self._condition.notify_all()

    def _execute(self, item: _WorkItem) -> None:
        """执行一次任务投递，包含互斥守卫与异常隔离.

        Args:
            item (_WorkItem): 待执行条目.

        Returns:
            None: 无返回值；任务异常不会向外传播.

        设计逻辑：守卫获取失败或异常时跳过任务并计数；
        用户任务异常只记录、计数并调用 `on_error`，`on_error` 自身异常也被吞掉，
        保证任何任务失败都不会终止工作线程.
        """
        task = item.task
        guard = self._guard
        acquired = False
        if guard is not None:
            try:
                acquired = bool(guard.acquire(task.name))
            except BaseException:  # 守卫故障不能终止调度
                with self._condition:
                    self._guard_errors += 1
                logger.exception("scheduler guard acquire failed for task %s", task.name)
                return
            if not acquired:
                with self._condition:
                    self._guard_skipped += 1
                return
        try:
            result = task.func(*task.args, **task.kwargs)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError(  # noqa: TRY301 - 复用统一失败计数与 on_error 路径
                    "Scheduler task func returned awaitable; use AsyncScheduler",
                )
        except BaseException as err:  # 任务异常必须隔离
            with self._condition:
                self._failed += 1
            logger.exception("scheduler task %s failed", task.name)
            self._notify_error(task.name, err)
        else:
            with self._condition:
                self._completed += 1
        finally:
            if guard is not None and acquired:
                try:
                    guard.release(task.name)
                except BaseException:  # 释放失败只计数
                    with self._condition:
                        self._guard_errors += 1
                    logger.exception("scheduler guard release failed for task %s", task.name)

    def _notify_error(self, name: str, err: BaseException) -> None:
        """调用 `on_error`，并隔离回调自身的异常.

        Args:
            name (str): 任务名.
            err (BaseException): 用户任务抛出的原始异常.

        Returns:
            None: 无返回值.

        设计逻辑：回调是用户代码，不能因为它失败而终止调度；
        回调异常只记录日志，不与任务异常计数混在一起.
        """
        if self._on_error is None:
            return
        try:
            self._on_error(name, err)
        except BaseException:  # on_error 失败不能终止调度
            logger.exception("scheduler on_error callback failed for task %s", name)


__all__ = ("Overlap", "Scheduler", "SchedulerStats")
