"""Job 逻辑实例：业务身份与有效配置。

身份不变式：uid 仅由 task_type 与 job_id 确定；不携带执行期账目
（执行编号属于 Attempt 层，由 JobContext.attempt_no 暴露）。
"""
from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from typing import Any, final

from ..exceptions import TaskLiteError
from ..utils.encoding import make_job_uid
from .artifact import FileSpec, coerce_file_spec, parse_job_files_config
from .result import validate_strict_json_object
from .task import (
    validate_resource_amounts,
    validate_retry_budget,
    validate_task_type,
    validate_timeout_seconds,
    validate_trigger,
)
from .trigger import BUILTIN_TRIGGERS

WORKER_RESOURCE = "__workers__"


def inject_worker_resource(job_snapshot: dict) -> None:
    """给 job_snapshot 的 resources 注入默认 worker 槽位。"""
    resources = dict(job_snapshot.get("resources") or {})
    if WORKER_RESOURCE not in resources:
        resources[WORKER_RESOURCE] = 1.0
    job_snapshot["resources"] = resources


def _validate_job_id(job_id: Any) -> None:
    """job_id 入口校验：非空 str。

    拒绝非 str——str 强转会使数值与字符串字面量静默碰撞，混合
    数值/字符串 job_id 的管线静默合并不同任务（successes 去重吞掉后者），
    与 task_type 的 str 校验对称。
    """
    if not isinstance(job_id, str):
        raise TaskLiteError(
            f"job_id must be a str, got {type(job_id).__name__} ({job_id!r})"
        )
    if not job_id:
        raise TaskLiteError(f"job_id must be a non-empty str, got {job_id!r}")
    try:
        job_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise TaskLiteError(
            f"job_id must be valid UTF-8 str, got {job_id!r}"
        ) from exc


def _normalize_payload(payload: Any) -> dict[str, Any]:
    """按严格 JSON 对象契约捕获 payload，拒绝隐式转换并隔离外部变异。"""
    return validate_strict_json_object(payload, field_name="payload")


def _normalize_files(
    files: Any, *, allow_dict: bool = False
) -> dict[str, FileSpec]:
    """files 入口校验与规范化：仅接受 dict[str, FileSpec] 或 None，构造独立映射。"""
    return parse_job_files_config(files, allow_dict=allow_dict)


def _normalize_resources(resources: Any) -> dict[str, float]:
    """resources 入口校验与规范化。

    非 dict 类型（str 等可迭代）会在迭代处抛原始 AttributeError
    （不可读），入口显式拒绝；数值规则委托模型层共享校验单点。
    """
    if resources is not None and not isinstance(resources, dict):
        raise TaskLiteError(
            f"resources must be a dict or None, got {type(resources).__name__} ({resources!r})"
        )
    normalized = dict(resources) if resources else {}
    validate_resource_amounts(normalized, "resources")
    return normalized


def _normalize_depends_on(depends_on: Any) -> list[str]:
    """depends_on 入口校验与规范化：list/tuple 且元素全为 str。

    先校验外层类型再迭代——str 可迭代出 str，若直接 all(isinstance)
    检查会把 "parent::id" 静默肢解为字符列表，作业以依赖死锁死亡。
    """
    if depends_on is not None and not isinstance(depends_on, (list, tuple)):
        raise TaskLiteError(
            f"depends_on must be a list of strings, got {type(depends_on).__name__}"
        )
    normalized = list(depends_on) if depends_on is not None else []
    if not all(isinstance(d, str) for d in normalized):
        raise TaskLiteError(
            f"depends_on must contain only strings, got {normalized!r}"
        )
    return normalized


@final
class Job:
    """具有稳定身份的逻辑实例（uid = make_job_uid(task_type, job_id) 身份不变）。

    Args:
        task_type: 任务类型名（须匹配已注册 Task 的 task_type）。非空 str。
        job_id: 任务类型内的唯一标识。非空 str。
        payload: 传给 handler 的业务数据 dict（须可 JSON 序列化，完整
            序列化预检在 enqueue/spawn 侧执行，构造期先做 dict 类型门卫）。
        depends_on: 上游 job uid 列表。失败的上游会级联阻断本 job。
        files: 文件角色到文件规格的映射（默认空 dict）。
        resources: None 继承 Task 默认资源；显式映射按键合并并覆盖同名资源。
        max_retries_per_run: None 继承 Task 重试预算；显式值覆盖模板。重试许可
            由本 Run 已消耗的重试次数判定；0 表示不允许消耗预算的重试。
        timeout_seconds: None 继承 Task；显式秒数须为有限正数。
        trigger: 首次尝试的触发器名称；None 继承 Task。
    """

    def __init__(
        self,
        task_type: str,
        job_id: str,
        *,
        payload: dict[str, Any] | None = None,
        depends_on: Sequence[str] | None = None,
        files: dict[str, FileSpec] | None = None,
        resources: dict[str, float] | None = None,
        max_retries_per_run: int | None = None,
        timeout_seconds: float | None = None,
        trigger: str | None = None,
    ) -> None:
        # 身份校验链：类型 → 非空 → 构造规范 uid（身份字段只读，防止构造后与 uid/to_dict 分裂）
        validate_task_type(task_type)
        self._task_type = task_type
        _validate_job_id(job_id)
        self._job_id = job_id
        self._uid = make_job_uid(task_type, job_id)

        self._payload: dict[str, Any] = _normalize_payload(payload)
        self._depends_on: list[str] = _normalize_depends_on(depends_on)
        self._files: dict[str, FileSpec] = _normalize_files(files, allow_dict=False)
        self._resources: dict[str, float] | None = (
            None if resources is None else _normalize_resources(resources)
        )
        if max_retries_per_run is not None:
            validate_retry_budget(max_retries_per_run)
        self._max_retries_per_run: int | None = max_retries_per_run
        self._timeout_seconds: float | None = (
            None if timeout_seconds is None else validate_timeout_seconds(timeout_seconds)
        )
        if trigger is not None:
            validate_trigger(trigger)
        self._trigger: str | None = trigger

    @classmethod
    def _restore(
        cls,
        task_type: str,
        job_id: str,
        *,
        payload: dict[str, Any] | None = None,
        depends_on: Sequence[str] | None = None,
        files: dict[str, Any] | None = None,
        resources: dict[str, float] | None = None,
        max_retries_per_run: int | None = None,
        timeout_seconds: float | None = None,
        trigger: str | None = None,
    ) -> Job:
        """内部恢复入口：允许从字典形式文件快照重建逻辑实例。"""
        restored_files = _normalize_files(files, allow_dict=True)
        return cls(
            task_type,
            job_id,
            payload=payload,
            depends_on=depends_on,
            files=restored_files,
            resources=resources,
            max_retries_per_run=max_retries_per_run,
            timeout_seconds=timeout_seconds,
            trigger=trigger,
        )

    def to_dict(self) -> dict[str, Any]:
        """捕获独立配置快照。"""
        return {
            "task_type": self._task_type,
            "job_id": self._job_id,
            "payload": copy.deepcopy(self._payload),
            "depends_on": list(self._depends_on),
            "files": {
                name: coerce_file_spec(spec, allow_dict=True).to_dict()
                for name, spec in _normalize_files(self._files, allow_dict=True).items()
            },
            "resources": None if self._resources is None else dict(self._resources),
            "max_retries_per_run": self._max_retries_per_run,
            "timeout_seconds": self._timeout_seconds,
            "trigger": self._trigger,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Job:
        """反序列化 job（缺键回默认值；trigger 缺键/None = 未指定哨兵）。"""
        if "rerun" in data:
            raise TaskLiteError("Job snapshot does not accept legacy field 'rerun'; use 'trigger'")
        if "timeout" in data:
            raise TaskLiteError("Job snapshot does not accept legacy field 'timeout'; use 'timeout_seconds'")
        if "max_retries" in data:
            raise TaskLiteError("Job snapshot does not accept legacy field 'max_retries'; use 'max_retries_per_run'")
        if "timeout_is_transient" in data:
            raise TaskLiteError("Job snapshot does not accept removed field 'timeout_is_transient'")
        return cls._restore(
            data["task_type"],
            data["job_id"],
            payload=data.get("payload", {}),
            depends_on=data.get("depends_on", []),
            files=data.get("files", {}),
            resources=data.get("resources"),
            max_retries_per_run=data.get("max_retries_per_run"),
            timeout_seconds=data.get("timeout_seconds"),
            trigger=data.get("trigger"),
        )

    @property
    def task_type(self) -> str:
        """任务类型名（构造后只读）。"""
        return self._task_type

    @property
    def job_id(self) -> str:
        """任务类型内业务标识（构造后只读）。"""
        return self._job_id

    @property
    def uid(self) -> str:
        """唯一标识：make_job_uid(task_type, job_id)。"""
        return self._uid

    @property
    def payload(self) -> dict[str, Any]:
        """业务数据字典（构造后只读，返回深拷贝防止外部就地变异）。"""
        return copy.deepcopy(self._payload)

    @property
    def depends_on(self) -> list[str]:
        """上游 job uid 列表（构造后只读，返回独立列表副本）。"""
        return list(self._depends_on)

    @property
    def files(self) -> dict[str, FileSpec]:
        """文件角色映射（构造后只读，返回独立字典副本）。"""
        return dict(self._files)

    @property
    def resources(self) -> dict[str, float] | None:
        """资源需求覆盖映射（构造后只读，非 None 时返回独立字典副本）。"""
        return None if self._resources is None else dict(self._resources)

    @property
    def max_retries_per_run(self) -> int | None:
        """单 Run 重试预算覆盖值（构造后只读）。"""
        return self._max_retries_per_run

    @property
    def timeout_seconds(self) -> float | None:
        """单次尝试超时秒数覆盖值（构造后只读）。"""
        return self._timeout_seconds

    @property
    def trigger(self) -> str | None:
        """首次尝试触发器名称覆盖值（构造后只读）。"""
        return self._trigger

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Job):
            return NotImplemented
        return self.uid == other.uid

    def __hash__(self) -> int:
        return hash(self.uid)


__all__ = [
    "Job",
    "BUILTIN_TRIGGERS",
    "WORKER_RESOURCE",
    "inject_worker_resource",
]
