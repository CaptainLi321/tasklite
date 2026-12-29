"""TaskLite 门面：用户唯一入口与标准调用顺序。

标准调用顺序：初始化 → ``register_resource`` →
``register_task`` / ``register_trigger`` →
``enqueue`` → ``run`` → ``stop``；管理 API 仅限 ``run()`` 外调用。
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Callable, Literal, final

from .backend import MemoryBackend, SQLiteBackend
from .backend.base import AbstractStateBackend
from .edit import EditTransaction
from .engine.admission import TriggerRegistry
from .models.trigger import BUILTIN_TRIGGER_FUNCTIONS, TriggerContext
from .engine.channel import ExecutionChannel
from .engine.config import RunConfig
from .engine.governor import DeadlockGovernor
from .engine.resource import CapacityLimiter, ResourceManager
from .resource import (
    Resource,
    ResourceRuntime,
    _validate_resource_name,
)
from .engine.runtime import EngineRuntime
from .engine.types import ExecutionOptions, is_importing_mp_main
from .exceptions import TaskLiteError
from .models.job import Job, WORKER_RESOURCE
from .models.records import AuthorizationRecord
from .models.task import Task, TaskRegistry
from .selection import Exclude
from .utils.artifact import PathPolicy

logger = logging.getLogger("tasklite")

# 内部 worker 资源：每个 job 默认占用 1 个 worker 槽位。经
# CapacityLimiter 实现，复用资源调度逻辑控制并发度；常量本体在
# models/job.py（全仓库唯一定义点）。
_DEFAULT_MAX_WORKERS = 4


@final
class TaskLite:
    """管线编排门面（Task/Job/Attempt 三层模型，标准调用契约）。

    Args:
        backend: 后端配置值对象（``SQLiteBackend(path)`` 或 ``MemoryBackend()``）。
        max_workers: 最大并发子进程数（默认 4）。
    """

    def __init__(
        self,
        backend: SQLiteBackend | MemoryBackend,
        /,
        *,
        max_workers: int = _DEFAULT_MAX_WORKERS,
    ) -> None:
        if type(backend) not in (SQLiteBackend, MemoryBackend):
            raise TaskLiteError(
                "backend must be a SQLiteBackend or MemoryBackend instance, "
                f"got {type(backend).__name__} ({backend!r})"
            )

        if (
            not isinstance(max_workers, int)
            or isinstance(max_workers, bool)
            or max_workers < 1
        ):
            raise TaskLiteError(
                f"max_workers must be an int >= 1, got {max_workers!r}"
            )

        self._closed: bool = False
        self._editing: bool = False
        self._base_dir: Path = Path(os.path.abspath(os.getcwd()))
        self._backend_spec: SQLiteBackend | MemoryBackend = backend
        self._backend_type: str = type(backend).__name__
        self._backend_handle: AbstractStateBackend | None = None
        self._path_policy: PathPolicy = PathPolicy(
            base_dir=self._base_dir,
            protected_roots=backend._protected_paths(self._base_dir),
        )

        try:
            self._backend_handle = backend._open(self._base_dir)
            self._tasks = TaskRegistry()
            self._triggers = TriggerRegistry(functions=BUILTIN_TRIGGER_FUNCTIONS)
            self._resources = self._build_resources(self._tasks, max_workers)
            self._channel = ExecutionChannel()
            self._runtime_config = self._build_run_config(self._backend_handle)
            self._runtime = EngineRuntime(config=self._runtime_config)
        except BaseException:
            self._cleanup_failed_init()
            raise

    def _cleanup_failed_init(self) -> None:
        """初始化失败时释放本次创建的资源，不删除原有数据库文件。"""
        self._closed = True
        if hasattr(self, "_resources") and self._resources is not None:
            try:
                self._resources.close_all()
            except Exception:
                pass
        if hasattr(self, "_channel") and self._channel is not None:
            try:
                self._channel.close()
            except Exception:
                pass
        if hasattr(self, "_runtime") and self._runtime is not None:
            try:
                self._runtime.close()
            except Exception:
                pass
        if self._backend_handle is not None:
            try:
                self._backend_handle.close()
            except Exception:
                pass

    def __enter__(self) -> TaskLite:
        if self._closed:
            raise TaskLiteError("Cannot enter context of a closed TaskLite instance.")
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """释放资源且运行期或图修整事务期间拒绝调用，重复关闭无操作。"""
        if self.is_running:
            raise TaskLiteError("Cannot close TaskLite while run() is in progress.")
        if self._editing:
            raise TaskLiteError(
                "Cannot close TaskLite while an edit() transaction is active "
                "(concurrent operations on the same TaskLite instance are forbidden)."
            )
        if self._closed:
            return
        self._closed = True
        if hasattr(self, "_resources") and self._resources is not None:
            try:
                self._resources.close_all()
            except Exception:
                pass
        if hasattr(self, "_channel") and self._channel is not None:
            try:
                self._channel.close()
            except Exception:
                pass
        if hasattr(self, "_runtime") and self._runtime is not None:
            try:
                self._runtime.close()
            except Exception:
                pass
        if self._backend_handle is not None:
            try:
                self._backend_handle.close()
            except Exception:
                pass

    # ── 构造期装配分区 ────────────────────────────────────────────

    @staticmethod
    def _build_resources(tasks: TaskRegistry, max_workers: int) -> ResourceManager:
        """资源管理器装配：注入 Task 默认资源读口与 worker 容量资源。"""
        resources = ResourceManager(tasks=tasks)
        resources[WORKER_RESOURCE] = CapacityLimiter(
            WORKER_RESOURCE,
            capacity=float(max_workers),
            wake=resources.make_wake_callback(),
        )
        return resources

    def _build_run_config(
        self,
        backend: AbstractStateBackend,
    ) -> RunConfig:
        """RunConfig 静态装配快照。"""
        return RunConfig.resolve(
            path_policy=self._path_policy,
            backend=backend,
            resources=self._resources,
            tasks=self._tasks,
            channel=self._channel,
            governor=DeadlockGovernor(),
            trigger_registry=self._triggers,
        )

    # ── 运行期只读接缝 ─────────────────────────────────────────────

    @property
    def closed(self) -> bool:
        """当前管线实例是否已关闭。"""
        return self._closed

    @property
    def is_running(self) -> bool:
        """当前管线是否正在执行中。"""
        return self._runtime.is_running

    def _open_snapshot_source(self) -> tuple[Literal["sqlite", "memory"], Path | dict[str, Any]]:
        """受控包内快照源接缝：在门面内完成关闭校验与后端快照源分发。"""
        if self._closed:
            raise TaskLiteError(
                "Cannot open StateSnapshot from a closed TaskLite instance."
            )
        backend = self._backend_handle
        if backend is None:
            raise TaskLiteError("TaskLite backend is unavailable")
        return self._backend_spec._snapshot_source(backend, self._base_dir)

    def _set_editing(self, active: bool) -> None:
        """受控事务态切换回调，仅由 EditTransaction.__enter__ / __exit__ 成对维护。"""
        self._editing = active

    def _ensure_active(self, api_name: str) -> None:
        """管理/入队/注册 API 的状态守卫（关闭、运行或图修整事务期间拒绝）。"""
        if self._closed:
            raise TaskLiteError(
                f"Cannot call {api_name}() on a closed TaskLite instance."
            )
        if self.is_running:
            raise TaskLiteError(
                f"{api_name}() is only allowed outside run(); "
                f"current run is in progress."
            )
        if self._editing:
            raise TaskLiteError(
                f"Cannot call {api_name}() while an edit() transaction is active "
                f"(concurrent operations on the same TaskLite instance are forbidden)."
            )

    # ── 注册面（六步之二/三）───────────────────────────────────────

    def register_resource(
        self,
        resource: Resource,
        /,
    ) -> None:
        """注册一个资源配置（内置或自定义 Resource 子类）。

        所有前置校验在调用 ``open()`` 之前完成以防泄漏；同名资源重复注册明确拒绝，
        内部 worker 容量不能通过资源注册覆盖，最大并发只通过 max_workers 配置。
        """
        self._ensure_active("register_resource")
        if not isinstance(resource, Resource):
            raise TaskLiteError(
                f"register_resource expects a Resource instance, "
                f"got {type(resource).__name__}"
            )
        name = _validate_resource_name(resource.name)
        if name.startswith("__"):
            if name == WORKER_RESOURCE:
                raise TaskLiteError(
                    f"Cannot register internal worker resource {WORKER_RESOURCE!r}; "
                    f"worker concurrency must be configured via max_workers."
                )
            raise TaskLiteError(
                f"Cannot register resource {name!r}: "
                f"resource names starting with '__' are reserved for framework internals."
            )
        if name in self._resources:
            raise TaskLiteError(f"Resource {name!r} already registered")
        runtime = resource.open(wake=self._resources.make_wake_callback())
        if not isinstance(runtime, ResourceRuntime):
            raise TaskLiteError(
                f"Resource {name!r} open() must return a ResourceRuntime instance, "
                f"got {type(runtime).__name__}"
            )
        self._resources[name] = runtime

    def register_task(self, task: Task, /) -> None:
        """注册一个 Task 规格。"""
        self._ensure_active("register_task")
        self._tasks.register(task)

    def register_trigger(self, name: str, fn: Callable[["TriggerContext"], bool], /) -> None:
        """注册主进程触发条件；内置名称与重复名称不允许覆盖。"""
        self._ensure_active("register_trigger")
        self._triggers.register(name, fn)

    # ── 入队（六步之四）──────────────────────────────────────────

    def enqueue(self, job: Job, /) -> bool:
        """入队单个作业，捕获独立快照并校验同 UID 幂等/冲突。

        首次加入队列返回 True；同 UID 已排队且有效配置相同返回 False，
        不同配置抛出 TaskLiteError。
        """
        self._ensure_active("enqueue")
        if not isinstance(job, Job):
            raise TaskLiteError(
                f"enqueue() expects a Job, got {type(job).__name__}"
            )
        with self._runtime.store.exclusive_access():
            inserted = self._runtime.store.enqueue_job(job)
            if inserted:
                logger.info("Enqueued 1 job(s).")
            else:
                logger.info("Enqueued 0 job(s), skipped 1 duplicate(s).")
            return inserted

    # ── 管理面（run() 外运维委托）──────────────────────────────────

    def edit(
        self,
        *,
        apply: bool,
        note: str | None = None,
    ) -> EditTransaction:
        """进入 Run 外原子图修整事务上下文（必填 apply=False 预览或 apply=True 落盘）。"""
        self._ensure_active("edit")
        if type(apply) is not bool:
            raise TaskLiteError(f"apply must be a bool, got {type(apply).__name__}")
        if note is not None and not isinstance(note, str):
            raise TaskLiteError(f"note must be a str or None, got {type(note).__name__}")
        return EditTransaction._create(
            self._runtime.store,
            apply=apply,
            note=note,
            ensure_active=self._ensure_active,
            set_editing=self._set_editing,
        )

    def get_cursor(self, key: str, /) -> str | None:
        """读取指定游标键的最新已提交值，限 Run 外。"""
        self._ensure_active("get_cursor")
        return self._runtime.store.get_cursor(key)

    def set_cursor(self, key: str, value: str | None, /) -> None:
        """设置或删除游标键值，写入直接持久化提交，限 Run 外。"""
        self._ensure_active("set_cursor")
        with self._runtime.store.exclusive_access():
            self._runtime.store.set_cursor(key, value)

    def grant_authorization(
        self,
        path: str | Path,
        /,
        *,
        target_type: Literal["file", "directory"],
    ) -> AuthorizationRecord:
        """在 Run 外显式预授权单个文件或目录路径；同路径同类型幂等返回已有记录，类型或父子冲突抛 TaskLiteError。"""
        self._ensure_active("grant_authorization")
        with self._runtime.store.exclusive_access():
            return self._runtime.store.grant_authorization(path, target_type=target_type)

    def list_authorizations(self) -> list[AuthorizationRecord]:
        """只读查询全部已持久化的授权记录，限 Run 外。"""
        self._ensure_active("list_authorizations")
        return self._runtime.store.list_authorizations()

    def revoke_authorization(self, path: str | Path, /) -> bool:
        """按规范绝对路径精确撤销授权，限 Run 外。"""
        self._ensure_active("revoke_authorization")
        with self._runtime.store.exclusive_access():
            return self._runtime.store.revoke_authorization(path)

    # ── 运行与停机（六步之五/六）───────────────────────────────────

    def stop(self) -> None:
        """请求管线停止当前 Run。

        只发出停止当前 Run 新派发的请求，由 run() 等待在途结算，
        重复调用幂等，无活跃 Run 时无操作，不影响下一次 Run。
        """
        if self._closed:
            raise TaskLiteError("Cannot call stop() on a closed TaskLite instance.")
        self._runtime.request_stop()

    def run(
        self,
        *,
        exclude: Exclude | None = None,
        install_signals: bool = True,
    ) -> None:
        """运行管线直到队列排空（或收到排空请求）。"""
        if is_importing_mp_main():
            raise RuntimeError(
                "TaskLite.run() cannot be called while bootstrapping a worker process. "
                "Wrap top-level execution in `if __name__ == '__main__':`."
            )
        self._ensure_active("run")
        if exclude is not None and not isinstance(exclude, Exclude):
            raise TaskLiteError(
                f"exclude must be an Exclude instance or None, got {type(exclude).__name__}"
            )
        logger.info(f"=== Starting Pipeline (Backend: {self._backend_type}) ===")
        self._runtime.execute(
            ExecutionOptions(
                install_signals=install_signals,
                exclude=exclude,
            )
        )


__all__ = [
    "TaskLite",
]
