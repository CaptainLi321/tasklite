"""tasklite.backend：持久化后端公开配置值对象模块。

仅导出纯不可变配置值对象 ``SQLiteBackend`` 与 ``MemoryBackend``，不导入
``sqlite3``，也不暴露底层有状态后端句柄或事务协议（由 ``TaskLite`` 内部创建
并管理生命周期）。

命名约定：
- 不带 ``State`` 的 ``*Backend`` 为公开配置值对象；
- 带 ``State`` 的 ``*StateBackend`` 为内部运行时后端实现。
"""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, final

from ..exceptions import TaskLiteError
from ..utils.artifact import derive_protected_paths

if TYPE_CHECKING:
    from .base import AbstractStateBackend


def _validate_sqlite_path(path: str | Path) -> Path:
    """校验 SQLite 状态库路径（拒绝空值、纯空白字符串或含空字节的路径）。"""
    if not isinstance(path, (str, os.PathLike)):
        raise TaskLiteError(
            f"SQLiteBackend path must be a str or Path, got {type(path).__name__}"
        )
    raw = os.fspath(path)
    if not isinstance(raw, str) or not raw.strip() or "\x00" in raw:
        raise TaskLiteError(
            f"SQLiteBackend path must be a non-empty path without null bytes, got {path!r}"
        )
    return Path(raw)


@final
@dataclass(frozen=True)
class SQLiteBackend:
    """SQLite ACID 持久化后端配置值对象（不持有连接状态）。

    相对路径按 ``TaskLite`` 构造时捕获的 ``base_dir`` 解析。
    """

    path: Path

    def __init__(self, path: str | Path, /) -> None:
        object.__setattr__(self, "path", _validate_sqlite_path(path))

    def _resolve_path(self, base_dir: Path) -> Path:
        if self.path.is_absolute():
            return self.path.resolve()
        return (base_dir / self.path).resolve()

    def _protected_paths(self, base_dir: Path) -> tuple[Path, ...]:
        return derive_protected_paths(self._resolve_path(base_dir))

    def _open(self, base_dir: Path) -> AbstractStateBackend:
        from .sqlite_backend import SQLiteStateBackend

        return SQLiteStateBackend(self._resolve_path(base_dir))

    def _snapshot_source(
        self,
        backend: AbstractStateBackend,
        base_dir: Path,
    ) -> tuple[Literal["sqlite", "memory"], Path | dict[str, Any]]:
        return ("sqlite", self._resolve_path(base_dir))


@final
@dataclass(frozen=True)
class MemoryBackend:
    """纯内存状态后端配置值对象（不持有状态；每次传入 ``TaskLite`` 独立建库）。"""

    def __init__(self) -> None:
        pass

    def _protected_paths(self, base_dir: Path) -> tuple[Path, ...]:
        return ()

    def _open(self, base_dir: Path) -> AbstractStateBackend:
        from .memory import InMemoryStateBackend

        return InMemoryStateBackend()

    def _snapshot_source(
        self,
        backend: AbstractStateBackend,
        base_dir: Path,
    ) -> tuple[Literal["sqlite", "memory"], Path | dict[str, Any]]:
        return ("memory", backend.load_consistent_snapshot())


__all__ = [
    "MemoryBackend",
    "SQLiteBackend",
]
