#!/usr/bin/python3

# @Author : 0xfe
# @File   : singleton.py
# @Time   : 2026/12/05

"""线程安全单例：元类、支持序列化的基类与 fork 安全状态.

规范导入路径是 `omniutils.singleton`.
实现集中在单个模块：槽与生命周期助手在前，`SingletonMeta` / `Singleton` 在后.
只依赖标准库；`wraps.singleton` 是已废弃的类装饰器形式，不参与本模块实现.
关键取舍：首次构造用一把全局可重入锁串行化，以启动期并行度换取锁序反转不可能发生；
稳态访问走类槽上的无锁快路径，不付出锁成本.
"""

from __future__ import annotations

import abc
import asyncio
import atexit
import contextlib
import logging
import os
import threading
import weakref
from collections.abc import Callable
from typing import Any, Final, Self, cast

logger = logging.getLogger(__name__)


# 哨兵对象：区分"尚未创建"与"实例恰为 None 或 falsy"两种情况.
_MISSING: Final[object] = object()

# 存放私有槽的保留属性名.
# 有意与用户类常用属性（`_instances`、`_locks` 等）完全错开，因为元类 `__new__`
# 会向每个单例类写入该属性.
_SLOT_NAME: Final[str] = "_omniutils_singleton_slot"

# 异步初始化钩子的名称.
# 在类创建期探测一次，见 `SingletonMeta.__new__`.
_AINIT_NAME: Final[str] = "__ainit__"

# 所有单例类的弱集合，仅用于 `all_instances()` / `clear_all()` / `shutdown_all()` 枚举.
#
# 必须使用弱引用：强引用会使动态创建的类常驻内存.
# 实例不保存在此处，由类自身持有.
_CLASSES: weakref.WeakSet[type[Any]] = weakref.WeakSet()

# 只保护 `_CLASSES` 的结构（add、快照遍历），不保护任何实例状态.
_CLASSES_LOCK: threading.RLock = threading.RLock()

# 全进程唯一的"首次构造"保护锁.
#
# 不为每个类分配一把锁（粒度更细）：若两个单例的 `__init__` 互相构造对方，且两个
# 调用分属两个线程，会形成锁序反转：
#
#     线程 1：持 A 锁 -> 构造 B -> 等待 B 锁
#     线程 2：持 B 锁 -> 构造 A -> 等待 A 锁      => 永久死锁
#
# 该锁序在运行时才能确定（进入 `A.__init__` 之前无法得知它依赖 B），因此无法用
# "按地址排序取锁"一类方式预先约定顺序.
# `_Slot.creating` 守卫也无法覆盖该场景：它是每个槽自身的标志，只防同线程递归构造.
#
# 两种场景的测量结果：
#
#   - 构造链为纯 CPU 密集时，微秒级调用可在 GIL 默认 5ms 切换间隔内完成，
#     每类一把锁的方案 20 次均未死锁.
#   - `__init__` 含让出 GIL 的阻塞步骤（连接数据库、读取配置或文件）时，
#     每类一把锁的方案 10 次均死锁.
#
# 改用一把可重入全局锁后，锁序反转在结构上不可能发生（同线程嵌套构造直接重入）：
# 同样的阻塞场景 0 次死锁（共 10 次），且两侧都收到明确的 `SingletonError`.
# 代价是不同单例的首次构造互相串行.
# 稳态访问走无锁快路径，不受影响.
# 以启动期的并行度换取一类无法诊断的挂起，在多数生产环境中可以接受.
#
# 该代价的具体表现：在 `__init__` 中启动线程、该线程构造单例、随后 join 它时，
# 全局锁由发起 join 的一方持有，被等待的线程无法进入构造，形成死锁.
# 应避免此模式.
_CONSTRUCTION_LOCK: threading.RLock = threading.RLock()

# 进程代数：每次 fork 加 1.
# 用于区分"本进程创建的实例"与"从父进程继承的实例"（见 `_reset_after_fork` / `shutdown_all`）.
_GENERATION: int = 0

# 实例发布序号：每次 `_publish` 加 1（在 `_CONSTRUCTION_LOCK` 内）.
# `shutdown_all()` 按该序号的逆序关闭，使"构造期创建依赖"的常见写法先关依赖方.
_CREATION_SEQ: int = 0

_ATFORK_REGISTERED = False
_ATEXIT_REGISTERED = False


class _Slot:
    """单个单例类的私有状态：实例、在途异步任务及三个标志位.

    槽挂在类自身（`cls.__dict__[_SLOT_NAME]`），生命周期随类结束.
    类被回收时，槽与实例一并回收.
    此处不存放锁：构造由模块级 `_CONSTRUCTION_LOCK` 串行化.
    """

    __slots__ = (
        "aio_task",
        "closing",
        "created_seq",
        "creating",
        "epoch",
        "generation",
        "instance",
        "needs_ainit",
        "warned",
    )

    def __init__(self, needs_ainit: bool) -> None:
        """初始化为"尚未创建"状态.

        Args:
            needs_ainit (bool): 该类或任一基类定义了 `__ainit__`，必须通过 `aget` 创建.
                该值在类创建期计算并缓存.
                若改为运行时判断，无锁快路径会多一次 `hasattr`（约 50ns，
                约占该路径耗时的一半）.
        """
        self.needs_ainit = needs_ainit
        self.instance: Any = _MISSING
        # 实例所属的进程代数：fork 后用于区分本进程创建的实例与继承来的实例.
        self.generation = _GENERATION
        # 实例的发布序号：`shutdown_all()` 按逆序关闭，近似依赖收尾顺序.
        # 只在发布时写入，未创建实例时为 0.
        self.created_seq = 0
        # "创建尝试"的代数：每次 `_discard`（`reset_instance` / `clear_all`）递增.
        # 在途的异步初始化据此识别本次尝试是否已被作废，见 `_acreate_instance`.
        self.epoch = 0
        # 递归构造守卫：见 `_construct`.
        self.creating = False
        # "参数被忽略"只告警一次：见 `_warn_ignored_args`.
        self.warned = False
        # 在途的异步初始化任务（单飞）：见 `aget`.
        self.aio_task: asyncio.Task[Any] | None = None
        # `shutdown_all()` 的认领标记：为 True 时其它并发调用跳过该实例，
        # 避免同一个实例被重复 close.
        self.closing = False


class SingletonError(RuntimeError):
    """单例语义被破坏时抛出的异常.

    覆盖的场景包括：同步路径构造定义了 `__ainit__` 的类、在构造过程中递归构造自身、
    `__ainit__` 内 await 自身、跨事件循环使用同一在途初始化，
    以及反序列化时目标进程尚未创建实例.
    继承 `RuntimeError`：调用方通常无法就地恢复，但也不属于类型错误，
    因此在重试/降级边界上可与普通运行时故障一起处理.
    设计逻辑：不细分子类，调用方按消息定位具体场景；
    单例状态冲突都是程序结构问题，细分异常类型不会带来可操作的恢复分支.
    """


def _slot_of(cls: type[Any]) -> _Slot:
    """取类的私有槽.

    槽由 `SingletonMeta.__new__` 保证存在.
    此处用 `__dict__` 直取而非属性查找，以保证子类取得的始终是自身槽位，
    而非从父类继承的槽.

    Raises:
        SingletonError: 类不是由 `SingletonMeta` 创建，没有槽位.
    """
    slot = cls.__dict__.get(_SLOT_NAME)
    if slot is None:
        raise SingletonError(
            f"{cls.__qualname__} has no singleton slot: it must be created by SingletonMeta",
        )
    return cast("_Slot", slot)


def _snapshot_classes() -> list[type[Any]]:
    """创建 `_CLASSES` 的快照.

    不能直接遍历 WeakSet：迭代期间 GC 回收某个类会改变集合大小，抛出
    `RuntimeError: Set changed size during iteration`.

    Returns:
        list[type[Any]]: 当前所有单例类的快照.
    """
    with _CLASSES_LOCK:
        return list(_CLASSES)


def _discard(slot: _Slot) -> None:
    """把槽恢复为"尚未创建"状态.

    必须在 `_CONSTRUCTION_LOCK` 内调用.
    同时清除 `aio_task`：残留在槽中的旧 Task 会使后续 `aget` 等待一次已作废的初始化.

    推进 `epoch` 是本次清理的关键步骤：在途的异步初始化持有旧代数，
    完成时若发现代数不一致，就不再将其实例写回槽位（见 `_acreate_instance`）.

    Args:
        slot (_Slot): 目标槽.
    """
    slot.instance = _MISSING
    # 丢弃相当于回到起点，之前的"参数被忽略"告警应当重新计数.
    slot.warned = False
    slot.aio_task = None
    # 旧实例已被替换，后续新建的实例必须能再次被 `shutdown_all()` 认领.
    slot.closing = False
    slot.epoch += 1


def _close_quietly(cls: type[Any], instance: Any) -> None:
    """尽力关闭一个已作废的实例.
    失败时仅记录日志（不得持锁调用，close 中可能有 I/O）.

    Args:
        cls (type[Any]): 实例所属的类，仅用于日志.
        instance (Any): 要关闭的实例，没有 `close()` 时不执行任何操作.
    """
    close = getattr(instance, "close", None)
    if close is None:
        return
    try:
        close()
    except BaseException:
        logger.exception("failed to close discarded singleton %s", cls.__qualname__)


def _publish(cls: type[Any], slot: _Slot, instance: Any) -> None:
    """将构造完成的实例写入槽位（必须在 `_CONSTRUCTION_LOCK` 内调用）.

    写槽位与记录代数同时进行：fork 后的子进程依靠 `generation` 区分本进程创建的
    实例与继承来的实例，因此实例公开时必须已携带该代数.
    同时分配单调递增的发布序号，供 `shutdown_all()` 按逆创建序关闭.

    Args:
        cls (type[Any]): 目标类.
        slot (_Slot): 该类的私有槽.
        instance (Any): 已完整初始化（含 `__ainit__`）的实例.
    """
    global _CREATION_SEQ
    slot.instance = instance
    slot.generation = _GENERATION
    _CREATION_SEQ += 1
    slot.created_seq = _CREATION_SEQ
    _register_atexit()
    logger.debug("Singleton created: %s", cls.__qualname__)


def _construct(cls: type[Any], slot: _Slot, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    """调用 `type.__call__` 创建实例，带递归构造守卫.

    同步路径下调用方必须已持有 `_CONSTRUCTION_LOCK`.
    异步路径由单飞机制保证同一个类只有一个执行体（见 `_acreate_instance`）.

    Args:
        cls (type[Any]): 目标类.
        slot (_Slot): 该类的私有槽.
        args (tuple[Any, ...]): 构造位置参数.
        kwargs (dict[str, Any]): 构造关键字参数.

    Returns:
        Any: 新构造的实例（尚未写入槽位）.

    Raises:
        SingletonError: `__init__` 中再次构造了同一个单例.
    """
    if slot.creating:
        raise SingletonError(
            f"{cls.__qualname__} constructed itself during construction: "
            f"a singleton must not construct itself in __init__ / __ainit__; "
            f"initialize dependencies elsewhere",
        )
    slot.creating = True
    try:
        # 绕过元类的 `__call__` 直接调用 `type.__call__`，否则会无限递归.
        return type.__call__(cls, *args, **kwargs)
    finally:
        # 无论成败都复位：`__init__` 抛异常时实例不写入槽位，后续调用可以重试.
        slot.creating = False


def _create_instance(
    cls: type[Any],
    slot: _Slot,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """同步构造实例并写入槽位，调用方必须已持有 `_CONSTRUCTION_LOCK`.

    Args:
        cls (type[Any]): 目标类.
        slot (_Slot): 该类的私有槽.
        args (tuple[Any, ...]): 构造位置参数.
        kwargs (dict[str, Any]): 构造关键字参数.

    Returns:
        Any: 新构造的实例.

    Raises:
        SingletonError: 该类定义了 `__ainit__`（必须通过 `aget` 创建），或 `__init__`
            中递归构造了自身.
    """
    if slot.needs_ainit:
        raise SingletonError(
            f"{cls.__qualname__} defines __ainit__ and must be created with `await {cls.__qualname__}"
            f".aget()`: the sync path cannot drive coroutines and would return an uninitialized instance",
        )
    instance = _construct(cls, slot, args, kwargs)
    _publish(cls, slot, instance)
    return instance


async def _acreate_instance(
    cls: type[Any],
    slot: _Slot,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    epoch: int,
) -> Any:
    """`aget` 的单飞执行体：同步构造 -> `await __ainit__` -> 写入槽位.

    调用时不能持有构造锁（函数体含 await），同一个类同时只有一个执行体：
    获得发起权的协程创建该 Task，其余协程 await 它.

    收尾时清除 `slot.aio_task` 与写入槽位都在构造锁内，且只操作属于本次执行的内容：
    - 清除 `aio_task` 前须确认它仍是当前任务，否则会移除后来者新建的任务，破坏单飞；
    - 写入槽位前须确认 `epoch` 未变，否则本次结果已被 `reset_instance()` /
      `clear_all()` 作废.
    缺少上述判断时，作废路径上会出现两种结果：实例被 `clear_all()` 清除后又写回，
    以及 `reset_instance()` 刚创建的新实例被旧执行体覆盖且从未被 close.

    Args:
        cls (type[Any]): 目标类.
        slot (_Slot): 该类的私有槽.
        args (tuple[Any, ...]): 构造与 `__ainit__` 共用的位置参数.
        kwargs (dict[str, Any]): 构造与 `__ainit__` 共用的关键字参数.
        epoch (int): 发起时 `slot.epoch` 的取值，用来识别中途被作废.

    Returns:
        Any: 初始化完成后的实例.

    Raises:
        SingletonError: 本次初始化进行到一半时被 `reset_instance()` / `clear_all()` 作废.
    """
    instance: Any = _MISSING
    try:
        instance = _construct(cls, slot, args, kwargs)
        # `needs_ainit` 为假时不会到达此处（`aget` 已改走同步路径）；
        # 此处再次判断，使本函数不依赖调用点的判断.
        if slot.needs_ainit:
            await instance.__ainit__(*args, **kwargs)
    except BaseException:
        _clear_own_task(slot)
        # 构造已经成功但初始化失败/被取消：实例持有资源却不会写入槽位，必须关闭.
        if instance is not _MISSING:
            _close_quietly(cls, instance)
        raise
    superseded = False
    with _CONSTRUCTION_LOCK:
        if slot.aio_task is asyncio.current_task():
            slot.aio_task = None
        if slot.epoch != epoch:
            superseded = True
        else:
            _publish(cls, slot, instance)
    if superseded:
        # 构造（含 `__ainit__`）已经完成，但本次结果已作废：写回会覆盖调用方刚创建的
        # 新实例.
        # 实例本身完整，因此关闭它，避免留下一个无人持有且占用连接资源的实例.
        # 此时锁已释放，`close()` 可以执行 I/O.
        _close_quietly(cls, instance)
        raise SingletonError(
            f"{cls.__qualname__} async initialization was invalidated by reset_instance() / clear_all() "
            f"midway; this result was discarded and the instance closed; await aget() again",
        )
    return instance


def _clear_own_task(slot: _Slot) -> None:
    """初始化失败时清除槽中的在途任务，使下一次 `aget` 可以重试.

    只清除确实属于当前任务的项：若失败发生在已被 `_discard` 作废的旧执行体上，
    槽中可能已挂着后来者新建的任务.

    Args:
        slot (_Slot): 目标槽.
    """
    with _CONSTRUCTION_LOCK:
        if slot.aio_task is asyncio.current_task():
            slot.aio_task = None


def _consume_task_result(task: asyncio.Task[Any]) -> None:
    """消费共享初始化任务的结果，避免无人等待时产生 "exception was never retrieved".

    所有等待者都可能先被取消，而任务在后台继续执行；失败结果必须有地方读取.
    被取消的任务不读取 `exception()`.

    Args:
        task (asyncio.Task[Any]): 已完成的共享初始化任务.
    """
    if task.cancelled():
        return
    with contextlib.suppress(Exception):
        task.exception()


def _warn_ignored_args(
    cls: type[Any],
    slot: _Slot,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> None:
    """单例已存在时后续参数不生效，首次被忽略时发出告警.

    仅在首次记录 WARNING，之后降为 DEBUG：
    在热路径上反复调用 `Config("path")` 的调用方不应写满日志.

    Args:
        cls (type[Any]): 目标类.
        slot (_Slot): 该类的私有槽，`warned` 标志保存在其中.
        args (tuple[Any, ...]): 本次被忽略的位置参数.
        kwargs (dict[str, Any]): 本次被忽略的关键字参数.
    """
    if not (args or kwargs):
        return
    if slot.warned:
        logger.debug("Singleton %s already exists; ignored args again", cls.__qualname__)
        return
    # 有意不加锁写入 `warned`：最坏情况是并发首次调用产生两条 WARNING，
    # 代价远低于在快路径上取锁.
    slot.warned = True
    # 只记录参数数量与关键字名：构造参数可能包含 DSN / 口令 / token，值不能进入日志.
    logger.warning(
        "Singleton %s already exists; ignored %d positional arg(s) and keywords [%s]",
        cls.__qualname__,
        len(args),
        ", ".join(sorted(kwargs)) or "<none>",
    )


def _register_atexit() -> None:
    """注册退出钩子：进程正常退出时关闭单例.

    必须在构造锁内调用，避免重复注册.
    """
    global _ATEXIT_REGISTERED
    if not _ATEXIT_REGISTERED:
        _ATEXIT_REGISTERED = True
        atexit.register(_shutdown_at_exit)


def _shutdown_at_exit() -> None:
    """退出钩子：进程正常退出时关闭单例，不抛出异常.

    退出阶段抛出的异常会中断其余 handler 的清理（与日志写线程遵循同一原则）.
    """
    with contextlib.suppress(Exception):
        SingletonMeta.shutdown_all()


def _register_at_fork() -> None:
    """注册 fork 钩子，使子进程替换继承来的锁（见 `_reset_after_fork`）.

    Windows 没有 `os.register_at_fork`，但 Windows 使用 spawn 启动子进程：
    子进程会重新导入本模块，无法获得父进程的状态，因此不需要该钩子.
    """
    global _ATFORK_REGISTERED
    register = getattr(os, "register_at_fork", None)
    if not _ATFORK_REGISTERED and register is not None:
        _ATFORK_REGISTERED = True
        register(after_in_child=_reset_after_fork)


def _reset_after_fork() -> None:
    """在 fork 出的子进程中替换继承来的锁，并丢弃继承来的在途任务.

    子进程只保留执行 fork 的线程，父进程中的其余线程都不存在，但它们可能在 fork
    时正持有某把锁.
    继承来的锁因此停在"被持有"状态，子进程首次构造单例时即死锁.
    `_Slot.creating` 同样可能保持为 True，使子进程收到原因不明的递归构造异常.
    父进程事件循环中创建的 Task 无法在子进程中 await（该循环不会在子进程中运行），
    会永久挂起.

    因此此处更换新锁、复位标志位并清空在途任务，但保留实例：实例本身不依赖线程，
    丢弃会静默破坏父进程中已配置的状态，也与"单例身份跨 fork 不变"的约定冲突.
    代价在子进程中通过告警说明：实例背后的 socket / 连接池由父子进程共享，
    需要进程隔离时应使用 `omniutils.client` 的命名注册表，或在子进程启动时显式调用
    `clear_all()` / `reset_instance()`.

    `_CLASSES` 一并重建：父进程若在修改该 WeakSet 的过程中 fork，
    子进程拿到的副本可能包含未完成提交的待删除项.
    """
    global _CLASSES, _CLASSES_LOCK, _CONSTRUCTION_LOCK, _GENERATION
    _CLASSES = weakref.WeakSet(_CLASSES)
    _CLASSES_LOCK = threading.RLock()
    _CONSTRUCTION_LOCK = threading.RLock()
    _GENERATION += 1

    inherited: list[str] = []
    for cls in _snapshot_classes():
        slot = _slot_of(cls)
        slot.creating = False
        slot.aio_task = None
        if slot.instance is not _MISSING:
            inherited.append(cls.__qualname__)
    if inherited:
        logger.warning(
            "the forked child inherited %d singleton instances from the parent (%s): their "
            "handles are shared with the parent, so shutdown_all() skips them. For process "
            "isolation use the omniutils.client named registry, or call clear_all() when the child starts",
            len(inherited),
            ", ".join(inherited),
        )


def _resolve_singleton[T](cls: type[T]) -> T:
    """反序列化入口：取回当前进程内的既有单例实例.

    Args:
        cls (type[T]): 目标类.

    Returns:
        T: 当前进程内的既有实例.

    Raises:
        SingletonError: 该单例尚未在本进程内创建过.
    """
    instance = _slot_of(cls).instance
    if instance is _MISSING:
        raise SingletonError(
            f"Singleton {cls.__qualname__} has not been created in this process; "
            f"create it before unpickling (e.g. {cls.__qualname__}(...)).",
        )
    return cast("T", instance)


class SingletonMeta(abc.ABCMeta):
    """线程安全单例元类，与基于 `ABCMeta` 的基类（如 `ABC`）兼容.

    设计要点
    --------
    1. 双重检查锁定（Double-Checked Locking）：无锁快路径加锁内二次检查.
    2. 首次构造由一把全局 `_CONSTRUCTION_LOCK` 串行化，因此"两个单例的 `__init__`
       互相构造对方"不会死锁（锁序论证见该锁的说明）.
       实例创建后访问不取任何锁.
    3. 用哨兵对象判断"尚未创建"，不依赖 `__bool__`，避免 falsy 实例被误判.
    4. 首次创建失败（`__init__` 或 `__ainit__` 抛异常）时实例不写入槽位，后续可重试.
    5. 状态保存在类自身的私有槽中，目标类自定义同名属性（如 `_instances`）不会破坏
       单例语义，也不会被静默改写.
    6. 单例创建后再次构造时参数不生效，并记录一条 WARNING 日志
       （同一类只告警一次，之后降为 DEBUG，避免热路径写满日志）.
    7. 每个类（含子类）拥有独立的实例槽位.
    8. 类不由模块级注册表持有，动态创建的单例类在失去外部引用后可被 gc 回收.
    9. 在 `__init__` 中再次构造自身会抛出 `SingletonError`，不会无限递归至栈溢出
       （构造锁可重入，缺少守卫会栈溢出）.
    10. fork 出的子进程更换新锁并清除在途异步任务，但保留继承来的实例
        （见 `_reset_after_fork`）.
    11. `await Cls.aget()` 驱动可选的 `async def __ainit__`，并发 await 单飞.
    12. `SingletonMeta.shutdown_all()` 对本进程创建的实例调用 `close()`，
        并作废尚未发布的在途 `aget()` 初始化.

    用法
    ----
        class MyService(metaclass=SingletonMeta):
            def __init__(self, name: str) -> None:
                self.name = name

        a = MyService("a")
        b = MyService("b")
        assert a is b                 # 同一个实例，第二次的 "b" 被忽略并告警
        MyService.get_instance()      # 取当前实例（尚未创建返回 None）
        MyService.has_instance()      # 是否已创建
        MyService.reset_instance()    # 测试用：丢弃并重建

    需要 pickle / copy / deepcopy 支持时应继承 `Singleton`.
    """

    def __new__(
        mcls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> SingletonMeta:
        """创建类对象，并挂载该类专属的实例槽.

        槽写入类自身的 `__dict__` 而不是模块级注册表：
        每个类（含子类）因此拥有独立实例，且“类 -> 槽 -> 实例”引用环
        在类失去外部引用后可被 GC 回收.
        `needs_ainit` 在类创建期沿 MRO 探测一次并缓存，
        避免无锁快路径在每次访问时重复查找 `__ainit__`.

        Args:
            mcls: 元类自身，由 Python 调用机制传入.
            name (str): 新类名.
            bases (tuple[type, ...]): 基类元组.
            namespace (dict[str, Any]): 类体命名空间.
            **kwargs (Any): 其它类关键字参数，原样传给 `ABCMeta`.

        Returns:
            SingletonMeta: 新建的类对象.

        Raises:
            TypeError: 类体中定义了保留属性名 `_SLOT_NAME`，该属性会被本元类覆盖.
        """
        if _SLOT_NAME in namespace:
            raise TypeError(
                f"{name} must not define reserved attribute {_SLOT_NAME!r}: it is reserved for the singleton metaclass",
            )
        cls = super().__new__(mcls, name, bases, namespace, **kwargs)
        # 写入类自身的 `__dict__` 而非模块级注册表：每个类（含子类）因此拥有独立槽位，
        # 且"类 -> 槽 -> 实例"引用环在类失去外部引用后可被 gc 回收.
        needs_ainit = any(_AINIT_NAME in base.__dict__ for base in cls.__mro__)
        setattr(cls, _SLOT_NAME, _Slot(needs_ainit))
        with _CLASSES_LOCK:
            _CLASSES.add(cls)
        return cls

    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        """返回单例实例，必要时完成首次构造.

        设计逻辑：快路径不取锁，实例在完整构造后才写入槽位，
        因此读到非哨兵值即可安全返回；首次构造由全局可重入锁串行化，
        锁内二次检查保证同一个类只构造一次.
        已存在实例时传入的参数不会生效，只在首次被忽略时告警一次，
        避免热路径反复写日志.

        Args:
            *args (Any): 构造位置参数，仅首次构造生效.
            **kwargs (Any): 构造关键字参数，仅首次构造生效.

        Returns:
            Any: 该类的单例实例.

        Raises:
            SingletonError: 类定义了 `__ainit__`（必须改用 `await Cls.aget()`），
                或 `__init__` 中递归构造了自身.
            Exception: `__init__` 抛出的业务异常原样传播，实例不会写入槽位，
                后续调用可以重试.
        """
        # 用 `[]` 直接取槽而不调用 `_slot_of()`：`SingletonMeta.__new__` 会为每个使用本
        # 元类的类无条件设置槽，取不到槽不是有效状态.
        # 该路径在每次访问单例时执行：直接读取为 0.09µs/次，
        # 经由辅助函数（多一次调用、`.get` 与 None 判断）为 0.22µs.
        slot = cls.__dict__[_SLOT_NAME]
        # 快路径：不取锁.
        # 单键 dict 读取在 CPython 下是原子操作（GIL 构建与 free-threaded 构建均如此，
        # 后者使用 per-object lock 保护），且实例在完整构造之后才写入槽位，
        # 因此此处不会读到未完成构造的对象.
        instance = slot.instance
        if instance is not _MISSING:
            # 无参访问是最常见的热路径，直接跳过告警函数的调用开销.
            if args or kwargs:
                _warn_ignored_args(cls, slot, args, kwargs)
            return instance

        # 慢路径：取构造锁后二次检查，保证同一类只构造一次.
        with _CONSTRUCTION_LOCK:
            instance = slot.instance
            if instance is not _MISSING:
                _warn_ignored_args(cls, slot, args, kwargs)
                return instance
            return _create_instance(cls, slot, args, kwargs)

    async def aget[T](cls: type[T], *args: Any, **kwargs: Any) -> T:
        """异步获取实例，必要时驱动 `async def __ainit__`.

        设计逻辑：未完成初始化的实例不可用，因此把“构造 + `__ainit__`”作为一个单飞任务，
        实例只在全部完成后发布；等待者取消只结束自己的等待，不影响共享任务.

        与 `Cls(...)` 的关系：

        - 类没有 `__ainit__` 时，语义与 `Cls(...)` 完全一致（在锁内同步构造），
          仅多一层协程封装.
          并发 `aget` 由构造锁串行化.
        - 类有 `__ainit__` 时，只有本方法可以创建它：尚未创建时 `Cls(...)` 会抛出
          `SingletonError`（同步路径无法驱动协程，否则会得到未完成初始化的实例）；
          初始化完成后 `Cls(...)` 直接返回既有实例.

        单飞：多个协程并发 `aget` 时，只有一个协程执行初始化，其余协程 await 同一个
        Task，因此 `__init__` 与 `__ainit__` 各只执行一次.
        Task 外层再包一层 `shield`：某一个调用者被取消时，取消只结束它自己的等待，
        不会连带取消共享初始化，其余调用者仍会拿到实例.
        构造锁的临界区内没有 await，发起者创建 Task 后立即释放锁，
        等待发生在锁外，其他单例的构造不会被该 await 阻塞.

        Note:
            1. `__init__` 仍在调用线程中同步执行.
               阻塞式 I/O（连接数据库、读取配置）应放入 `__ainit__`，
               该部分不阻塞事件循环.
            2. 实例在 `__ainit__` 成功返回之后才写入槽位，因此 `has_instance()`
               为真表示初始化已完整完成.
               失败时槽位保持"尚未创建"，可以重试.
            3. 并发 await 时未获得发起权的协程不产生"参数被忽略"告警，
               它们与发起者属于同一次初始化，参数没有被忽略.

        Args:
            *args (Any): 构造与 `__ainit__` 共用的位置参数.
            **kwargs (Any): 构造与 `__ainit__` 共用的关键字参数.

        Returns:
            T: 初始化完成后的单例实例.

        Raises:
            SingletonError: 在 `__ainit__` 中又 `await` 了自身的 `aget()`（该调用会等待
                一个永远不会完成的 Task）.
                或者本单例的初始化正在另一个事件循环中执行，
                跨循环 await 原本只会抛出难以理解的 RuntimeError.
                或者初始化中途被 `reset_instance()` / `clear_all()` 作废.
            Exception: 首次构造或 `__ainit__` 抛出的业务异常原样传播，
                槽位保持“尚未创建”，后续调用可以重试.
        """
        slot = cls.__dict__[_SLOT_NAME]
        instance = slot.instance
        if instance is not _MISSING:
            if args or kwargs:
                _warn_ignored_args(cls, slot, args, kwargs)
            return cast("T", instance)

        with _CONSTRUCTION_LOCK:
            instance = slot.instance
            if instance is not _MISSING:
                _warn_ignored_args(cls, slot, args, kwargs)
                return cast("T", instance)
            if not slot.needs_ainit:
                # 不需要 await 的类走同步路径：整段构造保留在锁内，与 `__call__`
                # 语义一致，同时避免为它创建 Task.
                return cast("T", _create_instance(cls, slot, args, kwargs))
            task = slot.aio_task
            if task is None:
                # 记录"本次创建尝试"的代数，由 `_acreate_instance` 判断本次执行是否
                # 在进行到一半时被 `reset_instance()` / `clear_all()` 作废（见其说明）.
                epoch = slot.epoch
                task = slot.aio_task = asyncio.get_running_loop().create_task(
                    _acreate_instance(cls, slot, args, kwargs, epoch),
                )
                # 所有等待者都可能被取消，任务仍在后台完成；提前挂上消费者，
                # 避免失败结果触发 "Task exception was never retrieved".
                task.add_done_callback(_consume_task_result)
            elif task is asyncio.current_task():
                raise SingletonError(
                    f"{cls.__qualname__} awaited its own aget() inside __ainit__: "
                    f"that waits for a Task that never completes; initialize dependencies elsewhere",
                )
            elif not task.done() and task.get_loop() is not asyncio.get_running_loop():
                # 一个单例只维护一个在途初始化任务，它绑定在发起它的那个循环上.
                # 跨循环 await 会抛出 "got Future attached to a different loop"，
                # 该信息无法指向此处，排查成本高，因此提前替换为语义明确的异常.
                raise SingletonError(
                    f"{cls.__qualname__} async initialization is running on another event loop: "
                    f"a singleton keeps a single in-flight initialization task bound to the loop that started it; "
                    f"awaiting from another loop raises 'got Future attached to a different loop'. Use one fixed "
                    f"event loop to create it, then read it from other loops with get_instance() after it is built",
                )
        # 锁已释放：等待在锁外发生.
        # `shield` 让某一个等待者取消时只结束它自己的等待，共享初始化继续为其余调用者完成.
        return cast("T", await asyncio.shield(task))

    def get_instance[T](cls: type[T]) -> T | None:
        """返回当前实例.

        尚未创建时返回 None，不触发创建；这是只读观测接口，
        不会像 `Cls()` 那样产生副作用，因此可在健康检查或调试快照中安全调用.
        设计逻辑：只读槽位，不取构造锁；
        因此即使另一个线程正在首次构造，本方法也不会阻塞，只是可能返回 None.

        Note:
            返回值 `None` 同时表示“尚未创建”与“实例恰为 None”两种情况.
            两者可通过 `has_instance()` 区分：它为真表示槽位中确实存在实例.

        Returns:
            T | None: 当前实例，尚未创建时为 None.
        """
        instance = _slot_of(cls).instance
        return None if instance is _MISSING else cast("T", instance)

    def has_instance(cls) -> bool:
        """是否已创建实例.

        直接检查槽位哨兵而不比较 `None`，因此实例本身为 `None` 或 falsy 时
        仍返回 True；与 `get_instance()` 配合可区分“未创建”和“创建了空值”.
        设计逻辑：用模块哨兵而不是 `__bool__` 判断，
        实例无论真假值都不会影响“是否已创建”的答案.

        Returns:
            bool: 槽位中存在实例时返回 True.
        """
        return _slot_of(cls).instance is not _MISSING

    def reset_instance(cls, *args: Any, **kwargs: Any) -> Any:
        """丢弃已有实例，并在同一把构造锁内重建.

        仅用于测试或明确的重启场景，正常业务代码不应调用.
        设计逻辑：丢弃与重建放在同一临界区，避免并发调用在中间看到“无实例”状态；
        旧实例在锁外关闭，因为 `close()` 可能执行 I/O，不能持有构造锁.

        Args:
            *args (Any): 重建时的构造位置参数.
            **kwargs (Any): 重建时的构造关键字参数.

        Returns:
            Any: 重建后的实例.

        Raises:
            SingletonError: 该类必须通过 `aget()` 创建，或构造过程中递归构造了自身.
                必须通过 `aget()` 创建时会在改动任何状态之前失败，旧实例保持可用.
        """
        slot = _slot_of(cls)
        if slot.needs_ainit:
            # 先失败再动状态：旧实例仍然有效；异步单例应使用 clear_all() + aget() 重建.
            raise SingletonError(
                f"{cls.__qualname__} defines __ainit__ and cannot be rebuilt with reset_instance(); "
                f"use clear_all() and `await {cls.__qualname__}.aget()` instead",
            )
        logger.warning("Resetting singleton instance: %s", cls.__qualname__)
        old: Any = _MISSING
        try:
            with _CONSTRUCTION_LOCK:
                old = slot.instance
                _discard(slot)
                return _create_instance(cls, slot, args, kwargs)
        finally:
            # 构造锁已释放，close() 可以执行 I/O.
            # 旧实例在重建成功或失败时都要关闭，避免连接池/文件失去引用后泄漏.
            if old is not _MISSING:
                _close_quietly(cls, old)

    @staticmethod
    def clear_all() -> None:
        """清空所有已创建的单例实例，仅供测试.

        设计逻辑：本方法与正在进行的构造互斥，因为它获取的正是构造锁，
        不会出现实例刚被清掉又被随后的构造立即写回.
        构造锁可重入，在某个单例的 `__init__` 中调用也不会自锁.
        只重置身份、不调用 `close()`：资源释放交给 `shutdown_all()`.

        Returns:
            None: 无返回值.
        """
        logger.warning("Clearing ALL singleton instances (test-only).")
        classes = _snapshot_classes()
        with _CONSTRUCTION_LOCK:
            for cls in classes:
                _discard(_slot_of(cls))

    @staticmethod
    def shutdown_all() -> list[type[Any]]:
        """关闭本进程创建的实例：逐个调用其 `close()`，并清空槽位.

        只处理当前进程代数中创建的实例：fork 出的子进程会继承父进程的实例，
        但这些实例背后的 socket / 连接池由父子进程共享，在子进程中 close 会中断
        父进程的连接，因此跳过它们（见 `_reset_after_fork`）.
        尚未发布的在途 `aget()` 初始化同样被作废：快照时推进槽位 epoch 并尽力取消
        初始化任务，实例收尾时被关闭，等待者收到 `SingletonError`（自然完成）或
        `CancelledError`（被取消）. 因此本方法返回后，不会再有本进程实例在本方法
        之后发布并失去关闭机会.

        `close()` 在锁外调用：用户代码可能执行 I/O，本项目的约束是不在持锁状态下做 I/O.
        按实例发布序号的逆序关闭：依赖方通常在构造期先创建被依赖方，逆序能让
        依赖方先于被依赖方完成收尾；这只是可复现的尽力顺序，不是依赖保证——
        `close()` 必须幂等，且不得依赖其它单例仍处于打开状态.
        单个 `close()` 抛异常不影响其余实例，取舍与日志写线程一致：
        异常不向外传播.
        抛过异常的类仍会被清出槽位（不保留半关闭的实例），只是不计入返回值.
        清槽位时只清理本次关掉的那一个实例：若 `close()` 期间有调用方通过
        `reset_instance()` 创建了新实例，该新实例不应被清除.

        Returns:
            list[type[Any]]: 成功调用过 `close()` 的类.
                没有 `close()` 或 `close()` 抛错的类不在其中.

        设计逻辑：快照阶段在构造锁内给每个待关闭实例打上 `closing` 标记，
        并发调用会跳过已认领的实例，避免同一实例被 double-close.
        清理阶段放在 `finally` 中：`close()` 虽逐项吞异常，
        但线程仍可能被其它控制流中断，认领标记不能因此永久残留.
        """
        classes = _snapshot_classes()
        pending: list[tuple[type[Any], Any, int]] = []
        inflight: list[asyncio.Task[Any]] = []
        with _CONSTRUCTION_LOCK:
            for cls in classes:
                slot = _slot_of(cls)
                if slot.closing:
                    # 另一个 shutdown_all 已认领该实例，本次跳过.
                    continue
                if slot.instance is not _MISSING and slot.generation == _GENERATION:
                    slot.closing = True
                    pending.append((cls, slot.instance, slot.created_seq))
                elif slot.aio_task is not None:
                    # shutdown 与在途 `aget()` 并发：实例尚未发布，上面的快照看不到它.
                    # 推进 epoch 使 `_acreate_instance` 收尾时判定为 superseded：
                    # 实例在发布前就被本次 shutdown 作废，由初始化任务自行关闭，
                    # 不会出现"shutdown 返回之后才发布、且再无人关闭"的实例.
                    # 清空 `aio_task` 让后续 `aget()` 可以重新发起初始化.
                    task = slot.aio_task
                    slot.aio_task = None
                    slot.epoch += 1
                    inflight.append(task)
        # 在途初始化已无意义：尽力取消，让被阻塞的 `__ainit__` 尽快收尾.
        # 取消只是加速；即使事件循环已关闭或任务正运行在其它线程，
        # superseded 分支在任务完成时同样会关闭实例并让等待者收到异常.
        for task in inflight:
            if task.done():
                continue
            with contextlib.suppress(RuntimeError):
                task.get_loop().call_soon_threadsafe(task.cancel)
        # 逆创建序关闭：依赖方通常在构造期创建被依赖方，因此逆序让依赖方先收尾.
        # 这只是对依赖关系的最佳近似：若依赖方晚于被依赖方创建但先于其关闭才有问题，
        # 未声明依赖关系的实例间没有可推导的偏序.
        pending.sort(key=lambda item: item[2], reverse=True)
        closed: list[type[Any]] = []
        try:
            for cls, instance, _ in pending:
                close = getattr(instance, "close", None)
                if close is None:
                    continue
                try:
                    close()
                except BaseException:
                    # 退出或收尾阶段，单个 close 失败不应阻断其余实例的清理.
                    logger.exception("failed to close singleton %s", cls.__qualname__)
                else:
                    closed.append(cls)
        finally:
            with _CONSTRUCTION_LOCK:
                for cls, instance, _ in pending:
                    slot = _slot_of(cls)
                    # 只清理确实是本次关掉的那个实例：`close()` 在锁外执行，期间可能有
                    # 调用方通过 `reset_instance()` 创建新一代实例.
                    # 无条件 `_discard` 会将该新实例从槽中移除，而它从未被 `close()` 调用，
                    # 调用方只剩一个未被关闭的实例.
                    # 身份比较使这一步清理是有条件且幂等的.
                    if slot.instance is instance:
                        _discard(slot)
                    else:
                        slot.closing = False
        return closed

    @staticmethod
    def all_instances() -> dict[type, Any]:
        """返回类到实例映射的浅拷贝，避免外部篡改内部状态.

        遍历弱集合快照，只收集已创建的类；返回普通 dict，
        调用方增删条目不会影响单例注册表.
        实例本身仍按引用返回，修改实例状态会反映到单例上.
        设计逻辑：先取类快照再逐个读槽位，避免遍历弱集合时被 GC 改变大小；
        返回值是新字典，内部注册表不会暴露给调用方.

        Returns:
            dict[type, Any]: 类 -> 实例，只包含已经创建的类.
        """
        created: dict[type, Any] = {}
        for cls in _snapshot_classes():
            instance = _slot_of(cls).instance
            if instance is not _MISSING:
                created[cls] = instance
        return created


class Singleton(metaclass=SingletonMeta):
    """单例基类，在 `SingletonMeta` 之上补齐序列化、拷贝与关闭语义.

    元类无法为实例注入 `__reduce__` / `__deepcopy__`：实例的属性查找只沿类自身的
    MRO 进行，不经过元类.
    因此需要 pickle / copy / deepcopy 支持的单例应继承本类，
    而不是只声明 `metaclass=SingletonMeta`.
    设计逻辑：唯一性由元类保证，对象协议交给基类实现；
    反序列化、拷贝与关闭都围绕“同一实例”这一不变量展开，不复制实例状态.

    Note:
        反序列化不产生新实例，而是取回当前进程内的既有实例.
        目标进程若尚未创建该单例，反序列化会抛出 `SingletonError`.
        深拷贝与浅拷贝一律返回单例自身.
    """

    def close(self) -> None:
        """释放实例持有的资源.

        默认不执行任何操作，由子类按需覆写.
        设计逻辑：进程正常退出时由 atexit 钩子触发，也可显式调用
        `SingletonMeta.shutdown_all()`；本方法在锁外调用，因此允许执行 I/O.
        抛异常只影响当前实例（记录为一条 ERROR 日志，其余实例照常关闭）.
        持有连接池、文件或后台线程的单例应覆写本方法.
        覆写必须幂等，且不得依赖其它单例仍处于打开状态：
        `shutdown_all()` 的逆创建序只是尽力顺序，不是依赖保证.

        Returns:
            None: 无返回值；子类覆写时也应保持无返回值的契约.
        """

    def __copy__(self) -> Self:
        """浅拷贝返回单例自身.

        单例身份不应因拷贝而分裂：返回自身既满足 `copy.copy` 协议，
        也保证拷贝后仍是同一个对象.
        没有需要复制的状态，因此不需要额外参数.

        Returns:
            Self: 当前实例.
        """
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        """深拷贝返回单例自身.

        深拷贝若创建新对象会破坏“全进程唯一”的约定，也可能复制不可复制的资源
        （socket、线程、连接池），因此直接返回自身.
        `memo` 保留在签名中以符合 `copy.deepcopy` 协议，但本实现不会使用它.

        Args:
            memo (dict[int, Any]): 深拷贝记忆表，由 `copy` 模块维护，此处忽略.

        Returns:
            Self: 当前实例.
        """
        return self

    def __reduce__(self) -> tuple[Callable[[type[Any]], Any], tuple[type[Any]]]:
        """序列化为“取回既有单例”的调用，保证反序列化后仍是同一个对象.

        设计逻辑：不序列化实例状态，因为目标进程可能已经维护了自己的连接与配置，
        用父进程状态覆盖会静默破坏运行中的资源.
        反序列化时 `_resolve_singleton` 只取目标进程内已创建的实例，
        因此调用方需先构造单例；未构造时会抛 `SingletonError`.

        Returns:
            tuple[Callable[[type[Any]], Any], tuple[type[Any]]]:
                （解析函数，目标类）二元组，供 pickle 调用.
        """
        return (_resolve_singleton, (type(self),))


__all__ = ("Singleton", "SingletonError", "SingletonMeta")


# 模块加载完成后注册 fork 钩子：此时 `_register_at_fork` / `_reset_after_fork` 均已定义.
_register_at_fork()
