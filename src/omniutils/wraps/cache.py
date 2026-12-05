#!/usr/bin/python3

# @Author : 0xfe
# @File   : cache.py
# @Time   : 2026/12/05

"""wraps 子包：TTL / LRU 记忆化缓存装饰器.

依赖方向：cache -> infra.cache / utils / wraps._shared；
缓存淘汰与 TTL 语义由 `TTLCache` 负责，本模块只处理装饰器协议与缓存键.
关键取舍：每个被装饰函数持有独立缓存，函数被回收时缓存可一并回收；
参数不可哈希时跳过缓存而不是抛错，保证装饰器不改变原本的调用语义.
"""

from __future__ import annotations

import functools
import weakref
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, Final, cast

from omniutils.infra.cache import TTLCache
from omniutils.utils.callables import is_await_fun
from omniutils.utils.protocols import LoggerLike
from omniutils.utils.validation import require_int, require_number
from omniutils.wraps._shared import (
    P,
    R,
    _name_of,
    _reject_unsupported,
    _resolve_logger,
)

# 无关键字参数时复用的空元组，避免每次命中都构造 `tuple(sorted({}.items()))`.
_NO_KWARGS: Final[tuple[()]] = ()

# 所有 memoize 缓存，供 clear_all_caches 统一清理.
# 弱引用：装饰后的函数被回收时，其缓存也应随之可回收；强引用列表会永久累积.
_CACHES: Final[weakref.WeakSet[Any]] = weakref.WeakSet()


def memoize(
    maxsize: int | None = 128,
    *,
    ttl: float | None = None,
    key: Callable[..., Any] | None = None,
    logger: LoggerLike | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """结果缓存装饰器（进程内，支持 TTL 与 LRU 淘汰）.

    每个被装饰函数持有独立缓存，包装函数上会挂 `cache_clear()` 与
    `cache_info()`（与 functools.lru_cache 一致）.
    缓存不参与热更新：需要立即生效时调用 `cache_clear()` 或 `clear_all_caches()`.
    设计逻辑：默认键由位置参数元组与排序后的关键字项组成，
    因此关键字顺序不同仍命中同一项；自定义 `key` 可以覆盖这一规则.
    参数不可哈希时该次调用直接透传，只告警一次，
    避免同一个函数每次调用都刷日志.

    Args:
        maxsize (int | None): 缓存条目上限，默认 128；
            None 表示不限（会有内存增长风险，生产环境建议显式设值）.
        ttl (float | None): 条目存活秒数，默认 None 表示不过期.
        key (Callable[..., Any] | None): 自定义缓存键构造函数，默认
            用 `(args, sorted(kwargs))`；返回值必须可哈希，否则该次跳过缓存.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；被装饰函数额外获得 `cache_clear` / `cache_info`.

    Raises:
        ValueError: maxsize < 1 或 ttl <= 0.
        TypeError: 被装饰对象是协程或生成器函数时.
        Exception: 自定义 `key` 或原函数抛出的异常原样传播，结果不会写入缓存.

    Note:
        缓存值本身不做拷贝，调用方修改返回值会污染缓存；
        需要副本时自行 copy/deepcopy.
    """
    if maxsize is not None:
        require_int(maxsize, "memoize maxsize", minimum=1)
    if ttl is not None:
        require_number(ttl, "memoize ttl", minimum=0, exclusive_min=True)

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        _reject_unsupported(func, "memoize", "aio_memoize")
        cache: TTLCache = TTLCache(maxsize, ttl)
        _CACHES.add(cache)
        warned = False

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            nonlocal warned
            if key is not None:
                cache_key = key(*args, **kwargs)
            elif kwargs:
                cache_key = (args, tuple(sorted(kwargs.items())))
            else:
                # 无关键字参数是最常见的热路径，复用空元组省掉一次排序与分配.
                cache_key = (args, _NO_KWARGS)
            if not _is_hashable(cache_key):
                if not warned:
                    warned = True
                    _resolve_logger(logger).warning(
                        f"{_name_of(func)} has unhashable arguments and will not be cached",
                    )
                return func(*args, **kwargs)

            hit, value = cache.get(cache_key)
            if hit:
                return cast("R", value)
            result = func(*args, **kwargs)
            cache.set(cache_key, result)
            return result

        _attach_cache_api(wrapper, cache)
        return wrapper

    return decorator


def aio_memoize(
    maxsize: int | None = 128,
    *,
    ttl: float | None = None,
    key: Callable[..., Any] | None = None,
    logger: LoggerLike | None = None,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """协程结果缓存装饰器，语义与 memoize 相同.

    设计逻辑：缓存的是 `await` 之后的最终结果，而不是协程对象；
    协程对象不可重复 await，缓存它会让第二次调用直接失败.
    同一 key 的并发调用不会合并（没有 single-flight），
    会各自计算一次并后写覆盖，需要防击穿时在调用层加锁.
    包装器保持协程函数形态，`iscoroutinefunction` 判定不变，可与其他异步装饰器叠加.

    Args:
        maxsize (int | None): 缓存条目上限，默认 128，None 表示不限.
        ttl (float | None): 条目存活秒数，默认 None 表示不过期.
        key (Callable[..., Any] | None): 自定义缓存键构造函数，
            返回值必须可哈希，否则该次跳过缓存.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；被包装函数额外获得 `cache_clear` / `cache_info`.

    Raises:
        TypeError: 被装饰对象不是协程函数时报错.
        ValueError: maxsize < 1 或 ttl <= 0.
        Exception: 自定义 `key` 或原协程抛出的异常原样传播，结果不会写入缓存.

    Note:
        缓存值按引用保存；调用方修改返回对象会污染后续命中.
    """
    if maxsize is not None:
        require_int(maxsize, "aio_memoize maxsize", minimum=1)
    if ttl is not None:
        require_number(ttl, "aio_memoize ttl", minimum=0, exclusive_min=True)

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_memoize can only decorate coroutine functions: {func!r}")

        cache: TTLCache = TTLCache(maxsize, ttl)
        _CACHES.add(cache)
        warned = False

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            nonlocal warned
            if key is not None:
                cache_key = key(*args, **kwargs)
            elif kwargs:
                cache_key = (args, tuple(sorted(kwargs.items())))
            else:
                cache_key = (args, _NO_KWARGS)
            if not _is_hashable(cache_key):
                if not warned:
                    warned = True
                    _resolve_logger(logger).warning(
                        f"{_name_of(func)} has unhashable arguments and will not be cached",
                    )
                return await func(*args, **kwargs)

            hit, value = cache.get(cache_key)
            if hit:
                return cast("R", value)
            result = await func(*args, **kwargs)
            cache.set(cache_key, result)
            return result

        _attach_cache_api(wrapper, cache)
        return wrapper

    return decorator


def clear_all_caches() -> None:
    """清空本模块所有 memoize 缓存（测试或配置热更新后使用）.

    设计逻辑：注册表使用 `WeakSet`，被装饰函数失去外部引用后缓存可被回收；
    这里先复制成列表再遍历，避免清理过程中函数被 GC 导致集合大小变化.
    只清条目，不清零各缓存的命中统计；需要完整重置时重建被装饰函数.

    Returns:
        None: 无返回值.
    """
    for cache in list(_CACHES):
        cache.clear()


def _is_hashable(value: Any) -> bool:
    """判断对象是否可哈希，用于决定该次调用能否走缓存."""
    try:
        hash(value)
    except TypeError:
        return False
    return True


def _attach_cache_api(wrapper: Any, cache: TTLCache) -> None:
    """把 cache_clear/cache_info 挂到包装函数上（与 functools.lru_cache 一致）."""
    wrapper.cache_clear = cache.clear
    wrapper.cache_info = cache.info
