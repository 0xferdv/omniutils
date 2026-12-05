#!/usr/bin/python3

# @Author : 0xfe
# @File   : callables.py
# @Time   : 2026/12/05

"""可调用对象的运行时判定，供各层复用而不引入高层依赖.

`functools.partial` 与实现 `__call__` 的对象会让
`inspect.iscoroutinefunction` / `inspect.isgeneratorfunction` 判定失真，
本模块统一补齐这两类包装，装饰器据此在装饰期拒绝错误用法.
依赖方向：只依赖标准库，`wraps` 与 `profiler` 依赖本模块.
设计逻辑：装饰器只依赖“是否协程/生成器”的判定结果，
不关心具体包装形态，因此把兼容逻辑集中在这一层.
"""

from __future__ import annotations

import functools
import inspect
from typing import Any


def is_await_fun(func: Any) -> bool:
    """判断对象是否为协程函数.

    除普通函数与方法外，还兼容 functools.partial 包装的协程函数与
    __call__ 为协程函数的可调用对象（inspect.iscoroutinefunction 对后两者判定
    不可靠）.
    设计逻辑：先走标准库快路径，命中后立即返回；
    partial 递归检查其 `.func`，可调用对象检查 `__call__`，
    因此 `partial(async_fn, ...)` 与带异步 `__call__` 的实例都能被识别.
    非可调用对象返回 False 而不抛异常，便于装饰器在装饰期直接调用.

    Args:
        func (Any): 待判断对象；可以是函数、方法、partial、可调用实例或任意值.

    Returns:
        bool: 调用后需要 await 则为 True.
    """
    if inspect.iscoroutinefunction(func):
        return True
    if isinstance(func, functools.partial):
        return is_await_fun(func.func)
    if not callable(func):
        return False
    return inspect.iscoroutinefunction(func.__call__)


def is_generator_fun(func: Any) -> bool:
    """判断对象是否为生成器/异步生成器函数（含 partial 与可调用对象）.

    设计逻辑：生成器函数体在迭代前不会执行，装饰器若把它当普通函数包装，
    只能看到生成器对象的创建时间，拿不到真实执行耗时与异常.
    因此在装饰期统一识别并拒绝，而不是运行期给出误导性数据.
    识别路径与 `is_await_fun` 对称：标准库快路径、partial 递归、`__call__` 兜底.

    Args:
        func (Any): 待判断对象；可以是函数、方法、partial、可调用实例或任意值.

    Returns:
        bool: 返回生成器或异步生成器则为 True.
    """
    if inspect.isgeneratorfunction(func) or inspect.isasyncgenfunction(func):
        return True
    if isinstance(func, functools.partial):
        return is_generator_fun(func.func)
    if callable(func):
        return inspect.isgeneratorfunction(func.__call__) or inspect.isasyncgenfunction(func.__call__)
    return False


__all__ = ("is_await_fun", "is_generator_fun")
