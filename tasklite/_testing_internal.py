"""仓库内部测试辅助工具（不构成公开 API，不保证跨版本兼容）。

提供直接触碰引擎内部资源管理器或后端运行态写入的受控测试接缝，供本仓库测试套件复用；
公开测试入口统一由 ``tasklite.testing`` 暴露。
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

__all__ = [
    "get_resource",
    "inject_resource",
    "seed_running_job",
]


def _resolve_resource_manager(target: Any) -> Any:
    """从 TaskLite / EngineRuntime / ResourceManager 解析内部资源管理器。"""
    manager = getattr(target, "_resources", None)
    if manager is None:
        rt = getattr(target, "_runtime", target)
        config = getattr(rt, "config", None)
        manager = getattr(config, "resources", rt)
    if not (hasattr(manager, "__getitem__") and hasattr(manager, "__setitem__")):
        raise TypeError(
            f"target has no ResourceManager: {type(target).__name__}"
        )
    return manager


def get_resource(target: Any, name: str) -> Any:
    """受控获取 TaskLite / EngineRuntime / ResourceManager 中的内部资源实例。"""
    manager = _resolve_resource_manager(target)
    return manager[name]


@contextmanager
def inject_resource(target: Any, name: str, resource: Any) -> Iterator[Any]:
    """受控注入测试用内部资源并在退出上下文时自动恢复原状态。"""
    manager = _resolve_resource_manager(target)
    existed = name in manager
    previous = manager[name] if existed else None
    manager[name] = resource
    try:
        yield resource
    finally:
        if existed:
            manager[name] = previous
        elif name in manager:
            del manager[name]


def seed_running_job(
    target: Any,
    job_uid: str,
    *,
    execution_id: str,
    run_id: str,
    started_at: str,
) -> int:
    """受控将已入队作业标记为遗留 running 状态（供恢复、编辑与快照测试复用）。"""
    rt = getattr(target, "_runtime", target)
    store = getattr(rt, "store", rt)
    backend = getattr(store, "backend", store)
    mark_running = getattr(backend, "mark_job_running", None)
    if not callable(mark_running):
        raise TypeError(
            f"seed_running_job target has no backend.mark_job_running: {type(target).__name__}"
        )
    return int(
        mark_running(
            job_uid,
            execution_id=execution_id,
            run_id=run_id,
            started_at=started_at,
        )
    )
