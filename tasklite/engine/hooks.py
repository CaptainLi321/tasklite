"""引擎三角色窄 Hook Protocol、强类型不可变决策值对象与零开销 Null 实现。

本模块属于引擎内部架构接缝，不导出至公开根包。按调用者角色拆分为三个独立窄协议：
1. ``DispatchHook``：注入 ``DispatchMachine``，承接派发前授权复查、准入前解析、
   派发前授权检查与屏障 3 启动前准备（严禁在屏障 3 返回暂挂或停机）；
2. ``SettlementHook``：注入 ``CompletionMachine``，承接收尾前置纯校验、清理授权
   评估与成败物理清理、暂挂读写（不持有 ``ExecutionChannel`` 引用）；
3. ``RuntimeControlHook``：注入 ``EngineRuntime``，承接动态声明轮询与 IPC 处理、
   停机句柄收敛、等待态查询、可收割句柄过滤、超时截止计算与通道回调桥接。

配套提供 ``NullDispatchHook`` / ``NullSettlementHook`` / ``NullRuntimeControlHook``，
支持无 FileSpec 的纯引擎状态机隔离单测与端到端运行。
"""

from __future__ import annotations

import enum
import time
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, TYPE_CHECKING

from ..exceptions import _ArtifactIOError
from ..models.artifact import FileSpec
from ..models.job import Job
from .in_flight import InFlightJob
from .types import AuthorizationOutcome, AuthorizationStatus, JobHandle

if TYPE_CHECKING:
    from .channel import ExecutionResult


def format_exception_record(exc: BaseException) -> dict[str, str]:
    """将异常打包为可持久化的结构化异常字典。"""
    return {
        "type": type(exc).__name__,
        "message": str(exc),
        "traceback": traceback.format_exc(),
    }


class SettlementAction(str, enum.Enum):
    """收尾钩子返回给完成机器的显式结算动作。"""

    COMMIT = "commit"
    DEFERRED = "deferred"
    REQUEUE_PENDING = "requeue_pending"


@dataclass(frozen=True)
class DispatchAuthorizationPoll:
    """派发前挂起授权复查决策（队列出队、失败提交与链排除由调用方执行）。"""

    status: AuthorizationStatus
    job_uid: str | None = None
    error: dict[str, str] | None = None


@dataclass(frozen=True)
class DeclarationAction:
    """动态文件声明仲裁或轮询产出的一条通道执行指令。"""

    handle: JobHandle
    reply: dict[str, Any] | None = None
    terminate: bool = False


@dataclass(frozen=True)
class LaunchPreparation:
    """派发屏障 3（获取资源后、冷启动前）的前置准备结论。"""

    resolved_files: Mapping[str, FileSpec] = field(default_factory=dict)
    artifact_descriptions: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    error: dict[str, str] | None = None


@dataclass(frozen=True)
class ValidatedCompletion:
    """收尾前置校验结论（纯校验，不涉及授权暂挂与物理删除）。"""

    active_files: Mapping[str, FileSpec] = field(default_factory=dict)
    authorization_outcome: AuthorizationOutcome | None = None


@dataclass(frozen=True)
class SettledFileRecords:
    """结算提交所需的不可变文件与产物投影（保持领域强类型）。"""

    files: dict[str, Any] | None = None
    declared_outputs: Mapping[str, FileSpec] = field(default_factory=dict)
    declared_inputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class SettlementDecision:
    """收尾清理授权与物理清理后的不可变结算决策（不持有通道引用）。"""

    action: SettlementAction
    file_records: SettledFileRecords = field(default_factory=SettledFileRecords)
    clear_side_effects: bool = False
    outcome: AuthorizationOutcome | None = None
    files: Mapping[str, Any] = field(default_factory=dict)
    terminate_handle: JobHandle | None = None


@dataclass(frozen=True)
class PendingSettlement:
    """一次收尾清理待决授权（或等待受阻进程退出）的暂挂项。"""

    entry: InFlightJob
    result: ExecutionResult
    state: Any


@dataclass(frozen=True)
class HookWaitState:
    """运行期控制钩子的原子等待态快照。"""

    has_pending_wait: bool = False
    pauses_dispatch: bool = False


@dataclass(frozen=True)
class ChannelAuthQueries:
    """向 ExecutionChannel 注入的三项只读授权/超时查询回调。"""

    is_timeout_paused: Callable[[JobHandle], bool]
    is_aborted: Callable[[JobHandle], bool]
    get_timeout_at: Callable[[JobHandle], float]


class DispatchHook(Protocol):
    """派发机器窄契约（4 方法；屏蔽派发前文件解析、授权与屏障 3 前置清理）。"""

    def poll_dispatch(
        self,
        *,
        resolve_job: Callable[[str], Job | None],
    ) -> DispatchAuthorizationPoll:
        """复查上拍挂起的派发前授权决策。"""
        ...

    def prepare_admit(self, job: Job) -> dict[str, FileSpec]:
        """在 Trigger 准入求值之前解析作业预声明文件；异常原样上抛供派发器拒绝提交。"""
        ...

    def authorize_dispatch(
        self,
        job_uid: str,
        resolved_files: Mapping[str, FileSpec],
    ) -> AuthorizationStatus:
        """派发前逐项检查预声明文件的删除授权。"""
        ...

    def prepare_launch(
        self,
        job: Job,
        resolved_files: Mapping[str, FileSpec],
    ) -> LaunchPreparation:
        """屏障 3 前置准备：严禁返回暂挂/停机，清理错误转为 LaunchPreparation.error。"""
        ...


class SettlementHook(Protocol):
    """完成机器窄契约（收尾校验、授权与清理决策及暂挂队列，零 ExecutionChannel 依赖）。"""

    def validate_completion(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
    ) -> ValidatedCompletion:
        """收尾前置纯校验（声明终态覆盖、产物写异常与 output 严格在场校验）。"""
        ...

    def evaluate_settlement(
        self,
        entry: InFlightJob | None,
        result: ExecutionResult,
        *,
        validated: ValidatedCompletion,
        is_handle_alive: Callable[[JobHandle], bool],
    ) -> SettlementDecision:
        """纯授权与存活进程就绪评估（不执行物理文件删除，不持有 ExecutionChannel）。"""
        ...

    def execute_cleanup(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
        *,
        validated: ValidatedCompletion,
    ) -> SettlementDecision:
        """在 apply_result() 受保护块内执行成败物理清理并投影产物记录。"""
        ...

    def defer_settlement(
        self,
        entry: InFlightJob,
        result: ExecutionResult,
        state: Any,
    ) -> None:
        """暂挂等待授权或受阻进程退出的收尾项。"""
        ...

    def pending_settlements(self) -> list[PendingSettlement]:
        """返回当前全部暂挂收尾项的快照列表。"""
        ...


class RuntimeControlHook(Protocol):
    """运行期事件泵控制窄契约（动态声明、停机收敛、等待态与通道查询桥接）。"""

    def poll_in_flight(self) -> list[DeclarationAction]:
        """轮询等待中的运行期动态声明，返回需由通道执行的指令列表。"""
        ...

    def handle_worker_message(
        self,
        handle: JobHandle,
        payload: dict[str, Any],
    ) -> DeclarationAction:
        """处理子进程同步发来的运行期消息（同步内联超时暂停与中止登记）。"""
        ...

    def notify_stop(self) -> list[JobHandle]:
        """停机请求释锁后同步收敛等待态并返回待终止句柄列表。"""
        ...

    def wait_state(self) -> HookWaitState:
        """返回是否处于授权等待以及是否应暂停新派发的原子快照。"""
        ...

    def filter_reapable(self, handles: Sequence[JobHandle]) -> list[JobHandle]:
        """过滤掉已暂挂收尾清理的句柄，返回本轮允许收割的句柄列表。"""
        ...

    def next_timeout_wait(self, handles: Sequence[JobHandle]) -> float | None:
        """扣除授权暂停与暂挂清理后计算距离最近执行超时的等待秒数。"""
        ...

    def channel_queries(self) -> ChannelAuthQueries:
        """返回供 ExecutionChannel 使用的三项只读授权/超时查询回调。"""
        ...


class NullDispatchHook:
    """无 FileSpec 模式的零开销派发钩子默认实现。"""

    def poll_dispatch(
        self,
        *,
        resolve_job: Callable[[str], Job | None],
    ) -> DispatchAuthorizationPoll:
        return DispatchAuthorizationPoll(status=AuthorizationStatus.APPROVED)

    def prepare_admit(self, job: Job) -> dict[str, FileSpec]:
        return {}

    def authorize_dispatch(
        self,
        job_uid: str,
        resolved_files: Mapping[str, FileSpec],
    ) -> AuthorizationStatus:
        return AuthorizationStatus.APPROVED

    def prepare_launch(
        self,
        job: Job,
        resolved_files: Mapping[str, FileSpec],
    ) -> LaunchPreparation:
        return LaunchPreparation(resolved_files=dict(resolved_files))


class NullSettlementHook:
    """无 FileSpec 模式的零开销收尾钩子默认实现。"""

    def validate_completion(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
    ) -> ValidatedCompletion:
        if result.artifact_error is not None:
            raise _ArtifactIOError(result.artifact_error)
        return ValidatedCompletion()

    def evaluate_settlement(
        self,
        entry: InFlightJob | None,
        result: ExecutionResult,
        *,
        validated: ValidatedCompletion,
        is_handle_alive: Callable[[JobHandle], bool],
    ) -> SettlementDecision:
        return SettlementDecision(action=SettlementAction.COMMIT)

    def execute_cleanup(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
        *,
        validated: ValidatedCompletion,
    ) -> SettlementDecision:
        return SettlementDecision(action=SettlementAction.COMMIT)

    def defer_settlement(
        self,
        entry: InFlightJob,
        result: ExecutionResult,
        state: Any,
    ) -> None:
        return None

    def pending_settlements(self) -> list[PendingSettlement]:
        return []


class NullRuntimeControlHook:
    """无 FileSpec 模式的零开销运行期控制钩子默认实现。"""

    def poll_in_flight(self) -> list[DeclarationAction]:
        return []

    def handle_worker_message(
        self,
        handle: JobHandle,
        payload: dict[str, Any],
    ) -> DeclarationAction:
        raw_req_id = payload.get("request_id")
        req_id = raw_req_id if isinstance(raw_req_id, str) else ""
        return DeclarationAction(
            handle=handle,
            reply={
                "request_id": req_id,
                "status": "error",
                "error": "Dynamic file declarations are disabled",
            },
        )

    def notify_stop(self) -> list[JobHandle]:
        return []

    def wait_state(self) -> HookWaitState:
        return HookWaitState(has_pending_wait=False, pauses_dispatch=False)

    def filter_reapable(self, handles: Sequence[JobHandle]) -> list[JobHandle]:
        return list(handles)

    def next_timeout_wait(self, handles: Sequence[JobHandle]) -> float | None:
        if not handles:
            return None
        return max(
            0.0,
            min(handle.timeout_at_monotonic for handle in handles) - time.monotonic(),
        )

    def channel_queries(self) -> ChannelAuthQueries:
        return ChannelAuthQueries(
            is_timeout_paused=lambda _handle: False,
            is_aborted=lambda _handle: False,
            get_timeout_at=lambda handle: handle.timeout_at_monotonic,
        )


__all__ = [
    "ChannelAuthQueries",
    "DeclarationAction",
    "DispatchAuthorizationPoll",
    "DispatchHook",
    "HookWaitState",
    "LaunchPreparation",
    "NullDispatchHook",
    "NullRuntimeControlHook",
    "NullSettlementHook",
    "PendingSettlement",
    "RuntimeControlHook",
    "SettledFileRecords",
    "SettlementAction",
    "SettlementDecision",
    "SettlementHook",
    "ValidatedCompletion",
    "format_exception_record",
]
