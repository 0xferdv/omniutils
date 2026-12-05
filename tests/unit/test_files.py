"""原子文件写入的成功路径、失败清理与路径安全."""

from __future__ import annotations

import os
import stat
from pathlib import Path
from typing import cast

import pytest

from omniutils.files import atomic_write_bytes, atomic_write_text


def _assert_no_temp_files(directory: Path) -> None:
    """确认目标目录没有遗留本模块的临时文件."""
    names = [path.name for path in directory.iterdir()]
    assert not [name for name in names if name.startswith(".omniutils-")]


def test_atomic_write_bytes_creates_file(tmp_path: Path) -> None:
    """新文件写入后内容完整."""
    target = tmp_path / "payload.bin"

    atomic_write_bytes(target, b"hello")

    assert target.read_bytes() == b"hello"
    _assert_no_temp_files(tmp_path)


def test_atomic_write_bytes_replaces_existing_file(tmp_path: Path) -> None:
    """已有文件被原子替换，内容与模式生效."""
    target = tmp_path / "payload.bin"
    target.write_bytes(b"old")

    atomic_write_bytes(target, b"new")

    assert target.read_bytes() == b"new"
    if os.name == "posix":
        assert stat.S_IMODE(target.stat().st_mode) == 0o600


def test_atomic_write_text_uses_requested_encoding(tmp_path: Path) -> None:
    """文本按指定编码写入，可读回相同内容."""
    target = tmp_path / "message.txt"

    atomic_write_text(target, "中文内容", encoding="utf-8")

    assert target.read_text(encoding="utf-8") == "中文内容"


def test_atomic_write_fsync_succeeds(tmp_path: Path) -> None:
    """fsync=True 在支持与不支持目录同步的平台上都能完成写入."""
    target = tmp_path / "durable.bin"

    atomic_write_bytes(target, b"durable", fsync=True)

    assert target.read_bytes() == b"durable"


def test_missing_parent_is_rejected_by_default(tmp_path: Path) -> None:
    """默认不创建父目录，避免拼错路径时静默生成目录树."""
    target = tmp_path / "missing" / "payload.bin"

    with pytest.raises(FileNotFoundError):
        atomic_write_bytes(target, b"x")
    assert not target.parent.exists()


def test_create_parents_opt_in(tmp_path: Path) -> None:
    """显式要求时才递归创建父目录."""
    target = tmp_path / "a" / "b" / "payload.bin"

    atomic_write_bytes(target, b"x", create_parents=True)

    assert target.read_bytes() == b"x"


@pytest.mark.parametrize(
    "name",
    [
        "CON",
        "con.txt",
        "NUL.tar.gz",
        "COM1",
        "lpt9.log",
        "AUX .txt",
        "CONIN$",
        "conout$.log",
        "CLOCK$",
    ],
)
def test_windows_reserved_names_are_rejected(tmp_path: Path, name: str) -> None:
    """Windows 保留设备名及其带扩展名形式都拒绝."""
    with pytest.raises(ValueError, match="reserved name"):
        atomic_write_bytes(tmp_path / name, b"x")


@pytest.mark.parametrize("name", ["CON:stream", "NUL:ads", "conin$:x"])
def test_windows_reserved_stream_names_are_rejected(name: str) -> None:
    """设备名后的备用数据流写法同样解释为设备，必须在触碰文件系统前拒绝."""
    with pytest.raises(ValueError, match="reserved name"):
        atomic_write_bytes(name, b"x")


def test_directory_target_is_rejected(tmp_path: Path) -> None:
    """目标已是目录时报 IsADirectoryError."""
    with pytest.raises(IsADirectoryError):
        atomic_write_bytes(tmp_path, b"x")


def test_symlink_target_is_rejected(tmp_path: Path) -> None:
    """符号链接目标被拒绝，且不会写入链接指向的文件."""
    real = tmp_path / "real.txt"
    real.write_bytes(b"old")
    link = tmp_path / "link.txt"
    try:
        link.symlink_to(real)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are not available in this environment")

    with pytest.raises(ValueError, match="symbolic link"):
        atomic_write_bytes(link, b"new")

    assert real.read_bytes() == b"old"
    assert link.is_symlink()


def test_failed_replace_cleans_up_temp_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """替换失败时临时文件被清理，目标保持不存在."""
    target = tmp_path / "payload.bin"

    def fail_replace(source: object, destination: object) -> None:
        raise OSError("replace failed")

    monkeypatch.setattr(os, "replace", fail_replace)

    with pytest.raises(OSError, match="replace failed"):
        atomic_write_bytes(target, b"x")

    assert not target.exists()
    _assert_no_temp_files(tmp_path)


@pytest.mark.skipif(os.name != "nt", reason="只有 Windows 的只读属性会阻止删除")
def test_failed_replace_removes_read_only_temp_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Windows 上只读临时文件也要在替换失败后被清理，不能逐次累积."""
    target = tmp_path / "payload.bin"

    def fail_replace(source: object, destination: object) -> None:
        raise PermissionError("replace failed")

    monkeypatch.setattr(os, "replace", fail_replace)

    with pytest.raises(PermissionError, match="replace failed"):
        atomic_write_bytes(target, b"x", mode=0o444)

    assert not target.exists()
    _assert_no_temp_files(tmp_path)


def test_empty_path_is_rejected() -> None:
    """空路径没有文件名，直接拒绝."""
    with pytest.raises(ValueError, match="must name a file"):
        atomic_write_bytes("", b"x")


def test_non_bytes_payload_is_rejected(tmp_path: Path) -> None:
    """二进制写入只接受字节类对象."""
    with pytest.raises(TypeError, match="bytes-like"):
        atomic_write_bytes(tmp_path / "x.bin", cast("bytes", "text"))


def test_invalid_mode_is_rejected(tmp_path: Path) -> None:
    """权限位必须在合法范围内，bool 不算整数."""
    with pytest.raises(TypeError, match="mode must be an integer"):
        atomic_write_bytes(tmp_path / "x.bin", b"x", mode=True)
    with pytest.raises(ValueError, match="mode must be between"):
        atomic_write_bytes(tmp_path / "x.bin", b"x", mode=0o10000)


def test_non_string_text_is_rejected(tmp_path: Path) -> None:
    """文本写入只接受 str."""
    with pytest.raises(TypeError, match="text must be a string"):
        atomic_write_text(tmp_path / "x.txt", cast("str", b"bytes"))
