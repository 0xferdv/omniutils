#!/usr/bin/python3

# @Author : 0xfe
# @File   : files.py
# @Time   : 2026/12/05

"""原子文件写入：同目录临时文件 + `os.replace`.

写入流程：在目标目录创建临时文件，写入并可选 `fsync`，设置权限后用
`os.replace()` 原子替换目标；任一步失败都会清理临时文件，不留下半截产物.
原子性只保证“读者看到旧文件或新文件”，不保证跨文件系统：
临时文件与目标必须位于同一目录，因此两者天然在同一文件系统.
`fsync=True` 会在替换前同步文件内容，并在 POSIX 上额外同步父目录；
成本是每次写入多出同步系统调用，热路径应默认关闭，仅在崩溃恢复有要求时开启.
安全边界：拒绝 Windows 保留设备名与符号链接 / reparse point 目标；
符号链接检查与替换之间存在固有竞态，`os.replace()` 替换的是链接本身而不是
链接指向的文件，因此不会写入链接目标，但本模块不声称抵御恶意并发替换.
"""

from __future__ import annotations

import os
import stat
import tempfile
from contextlib import suppress
from pathlib import Path

# Windows 设备名不区分大小写，且“名称.扩展名”与“名称:流名”同样保留.
_WINDOWS_RESERVED = frozenset(
    {
        "CON",
        "CONIN$",
        "CONOUT$",
        "PRN",
        "AUX",
        "NUL",
        "CLOCK$",
        *(f"COM{index}" for index in range(1, 10)),
        *(f"LPT{index}" for index in range(1, 10)),
    }
)

_FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)

_MAX_MODE = 0o7777


def atomic_write_bytes(
    path: str | os.PathLike[str],
    data: bytes,
    *,
    mode: int = 0o600,
    fsync: bool = False,
    create_parents: bool = False,
) -> None:
    """原子写入二进制内容.

    Args:
        path (str | os.PathLike[str]): 目标文件路径.
        data (bytes): 要写入的字节；也接受 `bytearray` / `memoryview`.
        mode (int, optional): 新文件权限，默认 `0o600`；在 Windows 上仅部分生效.
        fsync (bool, optional): 是否在替换前同步文件内容，并在 POSIX 上同步父目录，
            默认 False；开启后每次写入会增加同步系统调用开销.
        create_parents (bool, optional): 父目录不存在时是否递归创建，
            默认 False，此时抛 `FileNotFoundError`.

    Returns:
        None.

    Raises:
        TypeError: `data` 不是字节类对象，或 `mode` 不是整数.
        ValueError: 文件名为空、Windows 保留名、目标是符号链接 / reparse point，
            或 `mode` 越界.
        IsADirectoryError: 目标已存在且是目录.
        FileNotFoundError: 父目录不存在且 `create_parents=False`.
        OSError: 临时文件创建、写入、同步、替换或清理失败.

    设计逻辑：临时文件放在目标目录而不是系统临时目录，确保 `os.replace()` 是同设备
    原子重命名；失败清理放在 `finally`，即使 `os.replace()` 抛错也不会遗留 `.tmp`.
    """
    _validate_mode(mode)
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError(f"data must be bytes-like; got {type(data).__name__}")
    target = _target_path(path)
    _atomic_write(
        target,
        bytes(data),
        mode=mode,
        fsync=fsync,
        create_parents=create_parents,
    )


def atomic_write_text(
    path: str | os.PathLike[str],
    text: str,
    *,
    encoding: str = "utf-8",
    errors: str = "strict",
    mode: int = 0o600,
    fsync: bool = False,
    create_parents: bool = False,
) -> None:
    """原子写入文本内容.

    Args:
        path (str | os.PathLike[str]): 目标文件路径.
        text (str): 要写入的文本.
        encoding (str, optional): 编码，默认 UTF-8.
        errors (str, optional): 编码错误处理策略，默认 `strict`.
        mode (int, optional): 新文件权限，默认 `0o600`.
        fsync (bool, optional): 是否同步文件与父目录，默认 False.
        create_parents (bool, optional): 父目录不存在时是否递归创建，默认 False.

    Returns:
        None.

    Raises:
        TypeError: `text` 不是字符串，或 `data` / `mode` 类型不合法.
        ValueError: 文件名为空、Windows 保留名、目标是符号链接 / reparse point，
            或 `mode` 越界.
        UnicodeError: 文本无法按指定编码与错误策略编码.
        IsADirectoryError: 目标已存在且是目录.
        FileNotFoundError: 父目录不存在且 `create_parents=False`.
        OSError: 底层文件操作失败.

    设计逻辑：先按指定编码得到完整字节串，再复用二进制写入路径；
    这样编码失败发生在创建临时文件之前，不会留下任何文件系统痕迹.
    """
    if not isinstance(text, str):
        raise TypeError(f"text must be a string; got {type(text).__name__}")
    payload = text.encode(encoding, errors)
    atomic_write_bytes(
        path,
        payload,
        mode=mode,
        fsync=fsync,
        create_parents=create_parents,
    )


def _atomic_write(
    target: Path,
    data: bytes,
    *,
    mode: int,
    fsync: bool,
    create_parents: bool,
) -> None:
    """执行原子写入的共享实现.

    Args:
        target (Path): 已校验非空的文件名.
        data (bytes): 待写入字节.
        mode (int): 文件权限.
        fsync (bool): 是否同步文件内容与 POSIX 父目录项.
        create_parents (bool): 父目录缺失时是否创建.

    Returns:
        None.

    Raises:
        ValueError: 目标是 Windows 保留名或符号链接 / reparse point.
        IsADirectoryError: 目标已存在且是目录.
        FileNotFoundError: 父目录不存在且未要求创建.
        OSError: 临时文件或替换操作失败.

    设计逻辑：先做父目录与目标检查，再创建临时文件；替换成功后不再删除临时路径，
    因为此时该路径已经变为目标文件.
    """
    _reject_windows_reserved(target.name)
    parent = _ensure_parent(target, create_parents)
    _reject_reparse_target(target)
    if target.is_dir():
        raise IsADirectoryError(f"target is a directory: {target}")

    descriptor, temp_name = tempfile.mkstemp(
        dir=parent,
        prefix=".omniutils-",
        suffix=".tmp",
    )
    temp_path = Path(temp_name)
    replaced = False
    try:
        try:
            stream = os.fdopen(descriptor, "wb")
        except OSError:
            os.close(descriptor)
            raise
        with stream:
            stream.write(data)
            stream.flush()
            if fsync:
                os.fsync(stream.fileno())
        os.chmod(temp_path, mode)
        os.replace(temp_path, target)
        replaced = True
        if fsync:
            _fsync_directory(parent)
    finally:
        if not replaced:
            _remove_temp_file(temp_path)


def _remove_temp_file(path: Path) -> None:
    """尽力删除未替换成功的临时文件.

    Args:
        path (Path): 临时文件路径.

    Returns:
        None: 无返回值.

    设计逻辑：Windows 上只读文件不能直接删除，而 `os.chmod(temp_path, mode)`
    可能在替换失败前已把临时文件置为只读（调用方要求 `0o400` 之类权限时）.
    删除失败时先恢复写权限再试一次，避免失败路径累积 `.omniutils-*.tmp`.
    文件本就不存在时直接返回，不对调用方报错.
    """
    try:
        path.unlink()
    except FileNotFoundError:
        return
    except OSError:
        with suppress(OSError):
            os.chmod(path, stat.S_IWRITE)
        with suppress(OSError):
            path.unlink()


def _target_path(path: str | os.PathLike[str]) -> Path:
    """把路径转换为 `Path` 并拒绝空文件名.

    Args:
        path (str | os.PathLike[str]): 调用方传入的路径.

    Returns:
        Path: 目标路径.

    Raises:
        ValueError: 路径没有文件名部分，例如空串或目录分隔符.

    设计逻辑：空文件名无法生成有意义的临时文件前缀，也通常意味着调用方漏传路径，
    在触碰文件系统前失败更安全.
    """
    target = Path(path)
    if not target.name:
        raise ValueError("path must name a file")
    return target


def _validate_mode(mode: int) -> None:
    """校验权限位范围.

    Args:
        mode (int): 权限位.

    Returns:
        None.

    Raises:
        TypeError: `mode` 不是整数或为布尔值.
        ValueError: `mode` 超出 `0` 到 `0o7777`.

    设计逻辑：`bool` 是 `int` 子类，但 `True` 作为权限没有意义；
    上界取 `0o7777`，保留 setuid / setgid / sticky 位，但拒绝任意大整数.
    """
    if isinstance(mode, bool) or not isinstance(mode, int):
        raise TypeError(f"mode must be an integer; got {type(mode).__name__}")
    if mode < 0 or mode > _MAX_MODE:
        raise ValueError(f"mode must be between 0 and {_MAX_MODE:#o}; got {mode:#o}")


def _reject_windows_reserved(name: str) -> None:
    """拒绝 Windows 保留设备名，包含带扩展名与尾随点/空格的写法.

    Args:
        name (str): 目标文件名，不含目录.

    Returns:
        None.

    Raises:
        ValueError: 主文件名是保留设备名.

    设计逻辑：Windows 会忽略扩展名并把 `CON.txt` 解释为设备，
    也会把 `CON:stream` 解释为设备上的备用数据流；
    尾随点与空格同样会被系统剥离，因此先去掉 `:` 之后的数据流名与首个点之后
    的扩展名，再剥离尾随点/空格，统一转大写后与保留集合比较.
    在所有平台都执行，保证产物可跨平台使用.
    """
    stem = name.split(":", 1)[0].split(".", 1)[0].rstrip(" .").upper()
    if stem in _WINDOWS_RESERVED:
        raise ValueError(f"refusing to write to Windows reserved name: {name}")


def _ensure_parent(target: Path, create_parents: bool) -> Path:
    """确认父目录可用，按需递归创建.

    Args:
        target (Path): 目标文件路径.
        create_parents (bool): 父目录缺失时是否创建.

    Returns:
        Path: 可用的父目录路径.

    Raises:
        FileNotFoundError: 父目录不存在且未要求创建.
        NotADirectoryError: 父路径存在但不是目录.
        OSError: 创建父目录失败.

    设计逻辑：默认不自动创建目录，避免拼错路径时悄悄生成整棵目录；
    需要创建时必须显式传入 `create_parents=True`.
    """
    parent = target.parent
    if create_parents:
        parent.mkdir(parents=True, exist_ok=True)
        return parent
    if not parent.exists():
        raise FileNotFoundError(f"parent directory does not exist: {parent}")
    if not parent.is_dir():
        raise NotADirectoryError(f"parent path is not a directory: {parent}")
    return parent


def _reject_reparse_target(target: Path) -> None:
    """拒绝符号链接与 Windows reparse point 目标.

    Args:
        target (Path): 目标文件路径；不存在时视为普通文件.

    Returns:
        None.

    Raises:
        ValueError: 目标是符号链接或 reparse point.
        OSError: 读取目标元数据失败（非“文件不存在”）.

    设计逻辑：使用 `lstat()` 读取链接自身而不是跟随链接；
    Windows 的 junction / mount point 不一定报告为符号链接，因此额外检查
    `st_file_attributes` 的 reparse point 标志. 检查与替换之间仍有竞态，
    详见模块文档.
    """
    try:
        info = target.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode):
        raise ValueError(f"refusing to write to a symbolic link: {target}")
    attributes = getattr(info, "st_file_attributes", 0)
    if attributes & _FILE_ATTRIBUTE_REPARSE_POINT:
        raise ValueError(f"refusing to write to a reparse point: {target}")


def _fsync_directory(directory: Path) -> None:
    """在 POSIX 上同步目录项，其他平台直接返回.

    Args:
        directory (Path): 需要同步的目录.

    Returns:
        None.

    Raises:
        OSError: 打开或同步目录失败.

    设计逻辑：`os.replace()` 的目录项持久化需要同步父目录；
    Windows 不支持以这种方式打开目录，因此按平台跳过.
    该操作只用于 `fsync=True`，成本是一次额外文件描述符与同步调用.
    """
    if os.name != "posix":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(directory, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


__all__ = ("atomic_write_bytes", "atomic_write_text")
