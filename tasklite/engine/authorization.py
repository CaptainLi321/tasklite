"""主进程文件声明、交互授权策略、受控清理与三类授权等待统一协调器。

统一收敛主进程侧全部文件授权与清理职责：
1. 运行期交互授权策略（authorizer 回调、自动同意环境变量与 TOCTOU 范围复核）；
2. 主进程预声明文件解析与受授权删除（单点归集清理错误族）；
3. 三类授权等待生命周期：派发前等待、运行期动态声明、收尾清理等待。

核心不变式：
- 不持有 ``ExecutionChannel`` 引用，所有进程终止与管道回复以显式决策/动作对象返回，
  由 ``EngineRuntime`` / ``CompletionMachine`` 统一驱动通道；
- 不跨 seam 原地篡改 ``JobHandle.timeout_at_monotonic``、``ExecutionResult.authorization_outcome``
  或 ``store.state.queue``；
- ``StopMode != NONE`` -> ``AuthorizationStatus.STOPPED`` 在本模块单点收敛；
- 内部短临界区锁（``self._lock``）仅保护内存状态跃迁与停机态二次复核，严禁持锁执行
  外部 authorizer 回调、文件系统 I/O、进程终止或管道回复，避免跨线程 ``request_stop()`` 死锁。
"""

from __future__ import annotations

import enum
import logging
import os
import threading
import time
import traceback
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TYPE_CHECKING

from ..exceptions import TaskLiteError, _ArtifactIOError
from ..models.artifact import (
    FileSpec,
    merge_named_file_spec,
    validate_file_name,
)
from ..models.job import Job
from .events import EngineEventBus, ExecutionSettled, RunAborted, RunStarted
from .hooks import (
    ChannelAuthQueries,
    DeclarationAction,
    DispatchAuthorizationPoll,
    HookWaitState,
    LaunchPreparation,
    PendingSettlement,
    SettledFileRecords,
    SettlementAction,
    SettlementDecision,
    ValidatedCompletion,
)
from .in_flight import InFlightJob, InFlightTracker
from .session import RunSession
from .types import AuthorizationOutcome, AuthorizationStatus, JobHandle, StopMode

if TYPE_CHECKING:
    from .channel import ExecutionResult
    from .store import StateStore

logger = logging.getLogger("tasklite")

_CLEANUP_ERRORS = (OSError, ValueError, NotImplementedError)


class CleanupAuthorizationDecision(str, enum.Enum):
    """收尾清理授权评估的显式结论（替代控制流异常）。"""

    READY = "ready"
    PENDING = "pending"


PendingCleanup = PendingSettlement


@dataclass(frozen=True)
class CleanupEvaluation:
    """收尾清理授权评估的不可变决策（不原地改写结果对象，不直接操作通道）。"""

    decision: CleanupAuthorizationDecision
    outcome: AuthorizationOutcome | None = None
    terminate_handle: JobHandle | None = None


@dataclass
class PendingDeclaration:
    """一次等待主进程决定的动态文件声明。"""

    request_id: str
    name: str
    source: FileSpec
    bound: FileSpec
    resolved_path: str
    status: AuthorizationStatus = AuthorizationStatus.PENDING


@dataclass(frozen=True)
class _AuthorizationCheckResult:
    """一次授权查询与询问的结构化结论。"""

    decision: bool | None
    newly_granted: bool = False


@dataclass(frozen=True)
class _PendingDispatchAuthorization:
    """一次派发前待决授权的追踪键。"""

    run_id: str | None
    job_uid: str
    file_name: str
    path: str = ""


class AuthorizationCoordinator:
    """统一承接交互授权策略、受授权清理与三类授权等待协调器。"""

    def __init__(
        self,
        *,
        store: "StateStore",
        in_flight: InFlightTracker | None = None,
        session: RunSession | None = None,
    ) -> None:
        self._store = store
        self._in_flight = in_flight if in_flight is not None else InFlightTracker()
        self._session = session if session is not None else RunSession()
        self.authorizer: Callable[[str, str], bool | None] | None = None
        # 短临界区锁：仅保护状态字段原子跃迁与停机复核，绝不包裹外部回调或 I/O。
        self._lock = threading.RLock()

        # 三类授权等待与按 execution_id 追踪的运行期授权/超时状态
        self._dispatch_pending: _PendingDispatchAuthorization | None = None
        self._pending_declarations: dict[str, tuple[JobHandle, PendingDeclaration]] = {}
        self._declaration_outcomes: dict[str, AuthorizationOutcome] = {}
        self._paused_remaining: dict[str, float] = {}
        self._effective_deadlines: dict[str, float] = {}
        self._pending_cleanups: dict[str, PendingSettlement] = {}

    def bind_events(self, bus: EngineEventBus) -> None:
        """订阅引擎核心只读生命周期事件（严禁订阅 RunStopping，停机收敛由 notify_stop 同步驱动）。"""
        bus.subscribe(RunStarted, self._on_run_started)
        bus.subscribe(ExecutionSettled, self._on_execution_settled)
        bus.subscribe(RunAborted, self._on_run_aborted)

    def _on_run_started(self, _event: RunStarted) -> None:
        self.clear_all()

    def _on_execution_settled(self, event: ExecutionSettled) -> None:
        self.clear_execution(event.execution_id, job_uid=event.job_uid)

    def _on_run_aborted(self, _event: RunAborted) -> None:
        self.clear_all()

    # ── 统一查询、交互策略与受控清理 ─────────────────────────────────

    @staticmethod
    def format_error(exc: BaseException) -> dict[str, str]:
        """将异常打包为可持久化的结构化异常字典。"""
        return {
            "type": type(exc).__name__,
            "message": str(exc),
            "traceback": traceback.format_exc(),
        }

    def _evaluate_authorization(
        self,
        path: str | Path,
        *,
        on_authorizer_call: Callable[[str, str], None] | None = None,
    ) -> _AuthorizationCheckResult:
        """按实际目标范围查询、询问并持久化授权；None 表示等待决策。

        不变式：不得在持有 ``self._lock`` 期间调用，避免外部 ``authorizer`` 回调阻塞停机。
        仅在真正调用外部 ``self.authorizer`` 之前触发 ``on_authorizer_call``（按
        ``(canonical_path, target_type)`` 去重），已预授权、受保护、自动同意与无 authorizer
        路径均不触发等待回调。
        """
        if self._store.is_path_protected(path):
            return _AuthorizationCheckResult(decision=False)
        newly_granted = False
        notified: set[tuple[str, str]] = set()
        while True:
            inspected = self._store.inspect_lookup(path)
            norm_path = inspected.canonical_path
            effective_type = inspected.target_type
            if self._store.is_path_authorized(norm_path, effective_type, canonical=True):
                return _AuthorizationCheckResult(
                    decision=True,
                    newly_granted=newly_granted,
                )
            if os.environ.get("TASKLITE_DANGEROUS_AUTO_APPROVE") == "1":
                decision: bool | None = True
            elif self.authorizer is not None:
                scope = (norm_path, effective_type)
                if on_authorizer_call is not None and scope not in notified:
                    notified.add(scope)
                    on_authorizer_call(norm_path, effective_type)
                decision = self.authorizer(norm_path, effective_type)
            else:
                return _AuthorizationCheckResult(decision=False)
            if decision is not True:
                return _AuthorizationCheckResult(
                    decision=None if decision is None else False,
                    newly_granted=newly_granted,
                )
            self._store.record_authorization(norm_path, effective_type, canonical=True)
            newly_granted = True
            # 询问期间文件可能变成目录，保存的文件授权不能扩大为目录树。
            after = self._store.inspect_lookup(path)
            if effective_type == "directory" or after.target_type != "directory":
                return _AuthorizationCheckResult(decision=True, newly_granted=True)

    def check_or_request_authorization(self, path: str | Path) -> bool | None:
        """按实际目标范围查询、询问并持久化授权；None 表示等待决策。

        不变式：不得在持有 ``self._lock`` 期间调用，避免外部 ``authorizer`` 回调阻塞停机。
        """
        return self._evaluate_authorization(path).decision

    def resolve_job_files(self, job: Job) -> dict[str, FileSpec]:
        """按统一 PathPolicy 单次原子解析作业的全部预声明文件。"""
        return {
            name: self._store.resolve_file_spec(spec, depends_on=job.depends_on)
            for name, spec in job.files.items()
        }

    def delete_authorized_path(
        self,
        path: str,
        *,
        allow_broken_leaf_symlink: bool = False,
    ) -> dict[str, str] | None:
        """主进程受授权删除的单一受控出口；命中清理错误族返回结构化异常字典，成功返回 None。"""
        try:
            self._store.path_policy.delete(
                path,
                allow_broken_leaf_symlink=allow_broken_leaf_symlink,
                authorize=self._store.backend.is_path_authorized,
            )
        except _CLEANUP_ERRORS as exc:
            return self.format_error(exc)
        return None

    @property
    def has_pending_authorization(self) -> bool:
        """是否存在任意一类等待外部 authorizer 或受阻退出的授权暂挂。"""
        with self._lock:
            return (
                self._dispatch_pending is not None
                or bool(self._pending_declarations)
                or bool(self._pending_cleanups)
            )

    @property
    def has_in_flight_authorization_wait(self) -> bool:
        """是否存在在途作业的动态声明或收尾清理授权等待（用于暂停新派发）。"""
        with self._lock:
            return bool(self._pending_declarations) or bool(self._pending_cleanups)

    @property
    def has_dispatch_pending(self) -> bool:
        """是否存在派发前授权等待。"""
        with self._lock:
            return self._dispatch_pending is not None

    def has_pending_cleanup(self, job_uid: str) -> bool:
        """指定作业是否已收割并暂挂于收尾清理授权队列。"""
        with self._lock:
            return job_uid in self._pending_cleanups

    def pending_cleanups(self) -> list[PendingSettlement]:
        """返回当前全部收尾清理暂挂项的快照列表。"""
        with self._lock:
            return list(self._pending_cleanups.values())

    def pending_settlements(self) -> list[PendingSettlement]:
        """返回当前全部收尾暂挂项的快照列表。"""
        return self.pending_cleanups()

    def wait_state(self) -> HookWaitState:
        """返回授权等待与是否暂停新派发的原子快照。"""
        with self._lock:
            has_in_flight_wait = (
                bool(self._pending_declarations) or bool(self._pending_cleanups)
            )
            has_pending_wait = self._dispatch_pending is not None or has_in_flight_wait
            return HookWaitState(
                has_pending_wait=has_pending_wait,
                pauses_dispatch=has_in_flight_wait,
            )

    def filter_reapable(self, handles: Sequence[JobHandle]) -> list[JobHandle]:
        """剔除已暂挂收尾清理的句柄，返回本轮允许通道收割的句柄列表。"""
        with self._lock:
            pending = self._pending_cleanups
            return [h for h in handles if h.job_uid not in pending]

    def next_timeout_wait(self, handles: Sequence[JobHandle]) -> float | None:
        """扣除授权暂停与暂挂清理后计算最近执行超时等待秒数。"""
        with self._lock:
            deadlines: list[float] = []
            for handle in handles:
                if handle.job_uid in self._pending_cleanups:
                    continue
                key = self._execution_key(handle)
                if key in self._paused_remaining:
                    continue
                deadlines.append(
                    self._effective_deadlines.get(key, handle.timeout_at_monotonic)
                )
        if not deadlines:
            return None
        return max(0.0, min(deadlines) - time.monotonic())

    def channel_queries(self) -> ChannelAuthQueries:
        """返回供 ExecutionChannel 使用的三项只读授权/超时查询回调。"""
        return ChannelAuthQueries(
            is_timeout_paused=self.is_timeout_paused,
            is_aborted=self.has_declaration_outcome,
            get_timeout_at=self.effective_timeout_at,
        )

    def handle_worker_message(
        self,
        handle: JobHandle,
        payload: dict[str, Any],
    ) -> DeclarationAction:
        """运行期控制钩子入口：同步仲裁子进程动态文件声明消息。"""
        return self.handle_declaration(handle, payload)

    def poll_in_flight(self) -> list[DeclarationAction]:
        """运行期控制钩子入口：轮询等待中的运行期动态文件声明。"""
        return self.poll_pending_declarations()

    def is_waiting_declaration(self, handle: JobHandle) -> bool:
        """指定在途句柄是否正等待动态文件声明授权。"""
        with self._lock:
            item = self._pending_declarations.get(self._execution_key(handle))
            return item is not None and item[1].status is AuthorizationStatus.PENDING

    def get_declaration_outcome(self, handle: JobHandle) -> AuthorizationOutcome | None:
        """查询指定在途句柄是否已产出动态声明终态授权结果。"""
        with self._lock:
            return self._declaration_outcomes.get(self._execution_key(handle))

    def has_declaration_outcome(self, handle: JobHandle) -> bool:
        """判断指定在途句柄是否已因动态声明授权失败/停止而进入中止态。"""
        return self.get_declaration_outcome(handle) is not None

    def is_timeout_paused(self, handle: JobHandle) -> bool:
        """指定在途句柄是否因授权等待而暂停执行超时计时。"""
        with self._lock:
            return self._execution_key(handle) in self._paused_remaining

    def effective_timeout_at(self, handle: JobHandle) -> float:
        """查询指定句柄扣除授权暂停补偿后的有效超时截止时刻（不原地篡改 JobHandle）。"""
        with self._lock:
            key = self._execution_key(handle)
            return self._effective_deadlines.get(key, handle.timeout_at_monotonic)

    def _pause_timeout_locked(self, handle: JobHandle) -> None:
        key = self._execution_key(handle)
        if key not in self._paused_remaining:
            current_deadline = self._effective_deadlines.get(
                key, handle.timeout_at_monotonic
            )
            self._paused_remaining[key] = max(0.0, current_deadline - time.monotonic())

    def _resume_timeout_locked(self, handle: JobHandle) -> None:
        key = self._execution_key(handle)
        remaining = self._paused_remaining.pop(key, None)
        if remaining is not None:
            self._effective_deadlines[key] = time.monotonic() + remaining

    def clear_execution(
        self,
        execution_id: str | None,
        *,
        job_uid: str | None = None,
    ) -> None:
        """在途执行结算完成后清理对应授权与超时暂停状态。"""
        with self._lock:
            for key in (execution_id, job_uid):
                if key:
                    self._pending_declarations.pop(key, None)
                    self._declaration_outcomes.pop(key, None)
                    self._paused_remaining.pop(key, None)
                    self._effective_deadlines.pop(key, None)
            if job_uid:
                self._pending_cleanups.pop(job_uid, None)

    def clear_all(self) -> None:
        """清空全部三类授权等待与暂停状态（用于异常中止或新一轮重置）。"""
        with self._lock:
            self._dispatch_pending = None
            self._pending_declarations.clear()
            self._declaration_outcomes.clear()
            self._paused_remaining.clear()
            self._effective_deadlines.clear()
            self._pending_cleanups.clear()

    def notify_stop(self) -> list[JobHandle]:
        """停机请求到达时在短锁内原子清零派发前等待并收敛动态声明为 STOPPED，返回待终止句柄列表。"""
        to_terminate: list[tuple[JobHandle, str, str]] = []
        stopped_dispatch: _PendingDispatchAuthorization | None = None
        with self._lock:
            stopped_dispatch = self._dispatch_pending
            self._dispatch_pending = None
            for _key, (handle, request) in list(self._pending_declarations.items()):
                entry = self._in_flight.get(handle.job_uid)
                if entry is None:
                    continue
                message = self._stopped_message(request.resolved_path)
                if self._transition_declaration_terminal_locked(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.STOPPED,
                    message,
                ):
                    to_terminate.append((handle, request.resolved_path, message))
        if stopped_dispatch is not None:
            dispatch_path = stopped_dispatch.path or stopped_dispatch.file_name
            dispatch_msg = self._stopped_message(dispatch_path)
            logger.info(
                f"FILE AUTHORIZATION STOPPED: "
                f"{stopped_dispatch.job_uid} {dispatch_path} ({dispatch_msg})"
            )
        handles: list[JobHandle] = []
        for handle, path, message in to_terminate:
            logger.info(
                f"FILE AUTHORIZATION STOPPED: {handle.job_uid} {path} ({message})"
            )
            handles.append(handle)
        return handles

    @staticmethod
    def _execution_key(handle: JobHandle) -> str:
        return handle.execution_id if handle.execution_id else handle.job_uid

    def _is_stopping(self) -> bool:
        """停机态判定的唯一真相源。"""
        return self._session.stop_mode is not StopMode.NONE

    @staticmethod
    def _stopped_message(path: str) -> str:
        return f"authorization wait stopped for {path}"

    @staticmethod
    def _denied_message(path: str) -> str:
        return f"authorization denied for {path}"

    def _stopped_outcome(self, path: str) -> AuthorizationOutcome:
        return AuthorizationOutcome(
            status=AuthorizationStatus.STOPPED,
            message=self._stopped_message(path),
            path=path,
        )

    def _denied_outcome(self, path: str) -> AuthorizationOutcome:
        return AuthorizationOutcome(
            status=AuthorizationStatus.DENIED,
            message=self._denied_message(path),
            path=path,
        )

    def _set_dispatch_pending_if_allowed(
        self,
        pending: _PendingDispatchAuthorization,
    ) -> bool:
        """短锁内二次复核停机态后再写入派发前等待，杜绝与 notify_stop 竞态产生幽灵等待。"""
        with self._lock:
            if self._is_stopping():
                self._dispatch_pending = None
                return False
            self._dispatch_pending = pending
            return True

    # ── 类型 1：派发前清理授权等待 ────────────────────────────────────

    def poll_dispatch_authorization(
        self,
        *,
        resolve_job: Callable[[str], Job | None],
    ) -> DispatchAuthorizationPoll:
        """复查上拍挂起的派发前授权（只返回决策，不越权修改队列或提交失败）。

        返回 ``DispatchAuthorizationPoll``：
        - ``APPROVED``：无挂起或已放行，可继续扫描派发；
        - ``PENDING``：仍在等待外部决策；
        - ``DENIED``：已拒绝，携带 ``job_uid`` 供派发器执行本 Run 链排除；
        - ``PREPARATION_FAILED``：重校验失败，携带 ``job_uid`` 与结构化 ``error`` 供派发器出队提交失败；
        - ``STOPPED``：已进入停机态，结束派发。
        """
        stopped_pending: _PendingDispatchAuthorization | None = None
        pending: _PendingDispatchAuthorization | None = None
        with self._lock:
            if self._is_stopping():
                stopped_pending = self._dispatch_pending
                self._dispatch_pending = None
                stopping = True
            else:
                stopping = False
                pending = self._dispatch_pending
                if pending is None:
                    return DispatchAuthorizationPoll(status=AuthorizationStatus.APPROVED)
                self._dispatch_pending = None

        if stopping:
            if stopped_pending is not None:
                dispatch_path = stopped_pending.path or stopped_pending.file_name
                logger.info(
                    f"FILE AUTHORIZATION STOPPED: "
                    f"{stopped_pending.job_uid} {dispatch_path} "
                    f"({self._stopped_message(dispatch_path)})"
                )
            return DispatchAuthorizationPoll(status=AuthorizationStatus.STOPPED)

        assert pending is not None
        if pending.run_id != self._session.run_id:
            return DispatchAuthorizationPoll(status=AuthorizationStatus.APPROVED)

        job = resolve_job(pending.job_uid)
        if job is None:
            return DispatchAuthorizationPoll(status=AuthorizationStatus.APPROVED)

        try:
            pending_files = self.resolve_job_files(job)
            path = pending_files[pending.file_name].path
            assert path is not None
        except Exception as exc:
            return DispatchAuthorizationPoll(
                status=AuthorizationStatus.PREPARATION_FAILED,
                job_uid=pending.job_uid,
                error=self.format_error(exc),
            )

        check = self._evaluate_authorization(path)
        if check.decision is None:
            refreshed = _PendingDispatchAuthorization(
                run_id=pending.run_id,
                job_uid=pending.job_uid,
                file_name=pending.file_name,
                path=path,
            )
            if self._set_dispatch_pending_if_allowed(refreshed):
                return DispatchAuthorizationPoll(status=AuthorizationStatus.PENDING)
            logger.info(
                f"FILE AUTHORIZATION STOPPED: {pending.job_uid} {path} "
                f"({self._stopped_message(path)})"
            )
            return DispatchAuthorizationPoll(status=AuthorizationStatus.STOPPED)
        if self._is_stopping():
            logger.info(
                f"FILE AUTHORIZATION STOPPED: {pending.job_uid} {path} "
                f"({self._stopped_message(path)})"
            )
            return DispatchAuthorizationPoll(status=AuthorizationStatus.STOPPED)
        if check.decision is False:
            logger.warning(
                f"FILE AUTHORIZATION DENIED: {pending.job_uid} {path} "
                f"({self._denied_message(path)})"
            )
            return DispatchAuthorizationPoll(
                status=AuthorizationStatus.DENIED,
                job_uid=pending.job_uid,
            )
        logger.info(f"FILE AUTHORIZATION APPROVED: {pending.job_uid} {path}")
        return DispatchAuthorizationPoll(status=AuthorizationStatus.APPROVED)

    def authorize_dispatch_files(
        self,
        job_uid: str,
        resolved_files: Mapping[str, FileSpec],
    ) -> AuthorizationStatus:
        """派发前逐项检查预声明文件的删除授权，未决则在短锁停机复核后登记等待槽。"""
        def _log_wait(path: str, _target_type: str) -> None:
            logger.info(f"FILE AUTHORIZATION WAIT: {job_uid} {path}")

        for fname, fspec in resolved_files.items():
            if not (fspec.delete_existing or fspec.delete_on_success or fspec.delete_on_failure):
                continue
            assert fspec.path is not None
            check = self._evaluate_authorization(
                fspec.path,
                on_authorizer_call=_log_wait,
            )
            if check.decision is None:
                pending = _PendingDispatchAuthorization(
                    run_id=self._session.run_id,
                    job_uid=job_uid,
                    file_name=fname,
                    path=fspec.path,
                )
                if self._set_dispatch_pending_if_allowed(pending):
                    return AuthorizationStatus.PENDING
                logger.info(
                    f"FILE AUTHORIZATION STOPPED: {job_uid} {fspec.path} "
                    f"({self._stopped_message(fspec.path)})"
                )
                return AuthorizationStatus.STOPPED
            if self._is_stopping():
                logger.info(
                    f"FILE AUTHORIZATION STOPPED: {job_uid} {fspec.path} "
                    f"({self._stopped_message(fspec.path)})"
                )
                return AuthorizationStatus.STOPPED
            if check.decision is False:
                logger.warning(
                    f"FILE AUTHORIZATION DENIED: {job_uid} {fspec.path} "
                    f"({self._denied_message(fspec.path)})"
                )
                return AuthorizationStatus.DENIED
            if check.newly_granted:
                logger.info(f"FILE AUTHORIZATION APPROVED: {job_uid} {fspec.path}")
        return AuthorizationStatus.APPROVED

    def poll_dispatch(
        self,
        *,
        resolve_job: Callable[[str], Job | None],
    ) -> DispatchAuthorizationPoll:
        """派发钩子入口：复查上拍挂起的派发前授权。"""
        return self.poll_dispatch_authorization(resolve_job=resolve_job)

    def prepare_admit(self, job: Job) -> dict[str, FileSpec]:
        """在 Trigger 准入求值之前解析作业的全部预声明文件；异常原样上抛供派发器拒绝提交。"""
        if not job.files:
            return {}
        return self.resolve_job_files(job)

    def authorize_dispatch(
        self,
        job_uid: str,
        resolved_files: Mapping[str, FileSpec],
    ) -> AuthorizationStatus:
        """派发钩子入口：逐项检查预声明文件的删除授权。"""
        return self.authorize_dispatch_files(job_uid, resolved_files)

    def prepare_launch(
        self,
        job: Job,
        resolved_files: Mapping[str, FileSpec],
    ) -> LaunchPreparation:
        """派发屏障 3 前置准备：执行受授权 delete_existing 前删并收集直接依赖产物描述。

        严禁在此返回暂挂或停机；仅捕获清理错误族转为 ``LaunchPreparation.error``，
        非清理框架异常原样上抛以触发派发阶段守卫的故障清理。
        """
        bound_files = dict(resolved_files)
        for fspec in bound_files.values():
            if fspec.delete_existing and fspec.path:
                pre_delete_error = self.delete_authorized_path(
                    fspec.path,
                    allow_broken_leaf_symlink=True,
                )
                if pre_delete_error is not None:
                    return LaunchPreparation(
                        resolved_files=bound_files,
                        error=pre_delete_error,
                    )
        state = self._store.state
        artifact_descriptions = {
            uid: state.successes[uid].get("artifacts", {})
            for uid in job.depends_on
            if uid in state.success_uids
        }
        return LaunchPreparation(
            resolved_files=bound_files,
            artifact_descriptions=artifact_descriptions,
            error=None,
        )

    # ── 类型 2：运行期动态文件声明授权 ────────────────────────────────

    def handle_declaration(
        self,
        handle: JobHandle,
        payload: dict[str, Any],
    ) -> DeclarationAction:
        """主进程动态文件声明仲裁出口：验证引用、授权检查、前置清理并返回通道执行指令。"""
        raw_req_id = payload.get("request_id")
        if not isinstance(raw_req_id, str) or not raw_req_id:
            return DeclarationAction(
                handle=handle,
                reply={
                    "request_id": "",
                    "status": "error",
                    "error": "request_id must be a non-empty str",
                },
            )
        req_id = raw_req_id
        name = payload.get("name", "")
        spec_data = payload.get("spec", {})
        entry = self._in_flight.get(handle.job_uid)
        if entry is None or not self._declaration_identity_matches(handle, entry):
            return DeclarationAction(
                handle=handle,
                reply={
                    "request_id": req_id,
                    "status": "error",
                    "error": f"Job {handle.job_uid} not in flight",
                },
            )
        exec_key = self._execution_key(handle)
        with self._lock:
            if exec_key in self._declaration_outcomes:
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": req_id,
                        "status": "error",
                        "error": f"Job {handle.job_uid} execution is no longer accepting declarations",
                    },
                )
            if exec_key in self._pending_declarations:
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": req_id,
                        "status": "error",
                        "error": f"Job {handle.job_uid} already has a pending declaration",
                    },
                )

        try:
            spec = FileSpec.from_dict(spec_data)
            validated_name = validate_file_name(name)
        except Exception as exc:
            return DeclarationAction(
                handle=handle,
                reply={"request_id": req_id, "status": "error", "error": str(exc)},
            )

        # 1. 幂等与冲突检查
        try:
            with self._lock:
                existing_sources = dict(entry.active_file_sources)
                existing_files = dict(entry.active_files)
            merged, is_new = merge_named_file_spec(
                existing_sources,
                validated_name,
                spec,
                base_dir=self._store.base_dir,
                depends_on=handle.job.depends_on,
            )
        except Exception as exc:
            return DeclarationAction(
                handle=handle,
                reply={"request_id": req_id, "status": "error", "error": str(exc)},
            )
        source_spec = merged[validated_name]
        if not is_new:
            existing = existing_files.get(validated_name)
            if existing is None or existing.path is None:
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": req_id,
                        "status": "error",
                        "error": f"File declaration {validated_name!r} has no resolved path",
                    },
                )
            return DeclarationAction(
                handle=handle,
                reply={
                    "request_id": req_id,
                    "status": "ok",
                    "resolved_path": existing.path,
                },
            )

        # 2. 单次原子解析（上游引用、安全边界、存在性判定与路径绑定）
        needs_authorization = (
            source_spec.delete_existing
            or source_spec.delete_on_success
            or source_spec.delete_on_failure
        )
        if not needs_authorization:
            try:
                bound_spec = self._store.resolve_file_spec(
                    source_spec,
                    depends_on=handle.job.depends_on,
                    enforce_safety=False,
                )
            except Exception as exc:
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": req_id,
                        "status": "error",
                        "error": str(exc),
                    },
                )
            assert bound_spec.path is not None
            resolved_path = bound_spec.path
            logger.debug(
                f"FILE DECLARATION: {handle.job_uid} requested "
                f"{validated_name!r} at {resolved_path}"
            )
            request = PendingDeclaration(
                request_id=req_id,
                name=validated_name,
                source=source_spec,
                bound=bound_spec,
                resolved_path=resolved_path,
                status=AuthorizationStatus.APPROVED,
            )
            with self._lock:
                self._record_declaration(entry, request)
            logger.debug(
                f"FILE DECLARATION APPROVED: {handle.job_uid} {resolved_path}"
            )
            return DeclarationAction(handle=handle, reply=self._declaration_reply(request))

        try:
            bound_spec = self._store.resolve_file_spec(
                source_spec,
                depends_on=handle.job.depends_on,
                enforce_safety=True,
            )
        except (TaskLiteError, FileNotFoundError) as exc:
            return DeclarationAction(
                handle=handle,
                reply={
                    "request_id": req_id,
                    "status": "error",
                    "error": str(exc),
                },
            )
        except _CLEANUP_ERRORS as exc:
            error = self.format_error(exc)
            fallback_path, fallback_bound = self._resolve_fallback_declaration_target(source_spec)
            request = PendingDeclaration(
                request_id=req_id,
                name=validated_name,
                source=source_spec,
                bound=fallback_bound,
                resolved_path=fallback_path,
            )
            with self._lock:
                if exec_key in self._declaration_outcomes or exec_key in self._pending_declarations:
                    return DeclarationAction(handle=handle)
                self._pending_declarations[exec_key] = (handle, request)
                self._pause_timeout_locked(handle)
            terminated = self._finish_declaration(
                handle,
                entry,
                request,
                AuthorizationStatus.PREPARATION_FAILED,
                error["message"],
                error,
            )
            return DeclarationAction(handle=handle, terminate=terminated)

        assert bound_spec.path is not None
        validated_path = bound_spec.path
        logger.debug(
            f"FILE DECLARATION: {handle.job_uid} requested "
            f"{validated_name!r} at {validated_path}"
        )
        request = PendingDeclaration(
            request_id=req_id,
            name=validated_name,
            source=source_spec,
            bound=bound_spec,
            resolved_path=validated_path,
        )
        with self._lock:
            if exec_key in self._declaration_outcomes or exec_key in self._pending_declarations:
                return DeclarationAction(handle=handle)
            self._pending_declarations[exec_key] = (handle, request)
            self._pause_timeout_locked(handle)
            stopping = self._is_stopping()
        if stopping:
            terminated = self._finish_declaration(
                handle,
                entry,
                request,
                AuthorizationStatus.STOPPED,
                self._stopped_message(validated_path),
            )
            return DeclarationAction(handle=handle, terminate=terminated)

        def _log_wait(path: str, _target_type: str) -> None:
            logger.info(f"FILE AUTHORIZATION WAIT: {handle.job_uid} {path}")

        check = self._evaluate_authorization(
            validated_path,
            on_authorizer_call=_log_wait,
        )
        if check.decision is None:
            if self._is_stopping():
                terminated = self._finish_declaration(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.STOPPED,
                    self._stopped_message(validated_path),
                )
                return DeclarationAction(handle=handle, terminate=terminated)
            return DeclarationAction(handle=handle)
        return self._apply_declaration_decision(
            handle,
            entry,
            request,
            check.decision,
            log_approval_at_info=check.newly_granted,
        )

    def poll_pending_declarations(self) -> list[DeclarationAction]:
        """轮询处于等待中的动态文件声明授权，返回需由通道执行的指令列表。"""
        actions: list[DeclarationAction] = []
        with self._lock:
            snapshot = list(self._pending_declarations.items())
        for exec_key, (handle, request) in snapshot:
            with self._lock:
                current = self._pending_declarations.get(exec_key)
                if (
                    current is None
                    or current[1] is not request
                    or request.status is not AuthorizationStatus.PENDING
                ):
                    continue
                entry = self._in_flight.get(handle.job_uid)
                if entry is None or not self._declaration_identity_matches(handle, entry):
                    self._pending_declarations.pop(exec_key, None)
                    continue
                stopping = self._is_stopping()
                current_path = request.resolved_path
                delete_existing = request.bound.delete_existing

            if stopping:
                if self._finish_declaration(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.STOPPED,
                    self._stopped_message(current_path),
                ):
                    actions.append(DeclarationAction(handle=handle, terminate=True))
                continue

            validated_path, error = self._validate_declaration_target(
                current_path, delete_existing=delete_existing
            )
            if error is not None:
                if self._finish_declaration(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.PREPARATION_FAILED,
                    error["message"],
                    error,
                ):
                    actions.append(DeclarationAction(handle=handle, terminate=True))
                continue
            if validated_path != current_path:
                rebound = request.bound._bind_output_path(validated_path)
                with self._lock:
                    current = self._pending_declarations.get(exec_key)
                    if (
                        current is None
                        or current[1] is not request
                        or request.status is not AuthorizationStatus.PENDING
                    ):
                        continue
                    request.bound = rebound
                    request.resolved_path = validated_path

            check = self._evaluate_authorization(validated_path)
            if check.decision is not None:
                action = self._apply_declaration_decision(
                    handle,
                    entry,
                    request,
                    check.decision,
                    log_approval_at_info=True,
                )
                if action.terminate or action.reply is not None:
                    actions.append(action)
            elif self._is_stopping():
                if self._finish_declaration(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.STOPPED,
                    self._stopped_message(validated_path),
                ):
                    actions.append(DeclarationAction(handle=handle, terminate=True))
        return actions

    def _resolve_fallback_declaration_target(
        self,
        source_spec: FileSpec,
    ) -> tuple[str, FileSpec]:
        if source_spec.is_output_ref and source_spec.producer_uid and source_spec.output_name:
            desc = (
                self._store.state.successes.get(source_spec.producer_uid, {})
                .get("artifacts", {})
                .get(source_spec.output_name, {})
            )
            fallback_path = str(desc.get("path", "")) if isinstance(desc, dict) else ""
        else:
            fallback_path = source_spec.path or ""
        fallback_bound = source_spec
        if fallback_path:
            try:
                fallback_path = self._store.path_policy.inspect(
                    fallback_path, mode="lookup"
                ).canonical_path
            except _CLEANUP_ERRORS:
                pass
            try:
                fallback_bound = source_spec._bind_output_path(fallback_path)
            except (TaskLiteError, ValueError):
                fallback_bound = source_spec
        return fallback_path, fallback_bound

    def _declaration_identity_matches(self, handle: JobHandle, entry: InFlightJob) -> bool:
        """请求句柄必须与当前在飞执行使用同一 job、run、attempt 与 execution 身份。"""
        if entry.handle is not handle or entry.job_uid != handle.job_uid:
            return False
        if not handle.execution_id or entry.execution_id != handle.execution_id:
            return False
        if handle.run_id is not None and entry.run_id != handle.run_id:
            return False
        if handle.attempt_no is not None and entry.attempt_no != handle.attempt_no:
            return False
        if self._session.run_id is not None and entry.run_id != self._session.run_id:
            return False
        return True

    @staticmethod
    def _record_declaration(entry: InFlightJob, request: PendingDeclaration) -> None:
        entry.active_file_sources[request.name] = request.source
        entry.active_files[request.name] = request.bound

    def _validate_declaration_target(
        self,
        resolved_path: str,
        *,
        delete_existing: bool,
    ) -> tuple[str, dict[str, str] | None]:
        try:
            return (
                self._store.path_policy.inspect(
                    resolved_path,
                    mode="pre_delete" if delete_existing else "strict",
                ).canonical_path,
                None,
            )
        except _CLEANUP_ERRORS as exc:
            return resolved_path, self.format_error(exc)

    def _apply_declaration_decision(
        self,
        handle: JobHandle,
        entry: InFlightJob,
        request: PendingDeclaration,
        authorized: bool,
        *,
        log_approval_at_info: bool = True,
    ) -> DeclarationAction:
        exec_key = self._execution_key(handle)
        with self._lock:
            pending = self._pending_declarations.get(exec_key)
            if (
                pending is None
                or pending[1] is not request
                or request.status is not AuthorizationStatus.PENDING
                or exec_key in self._declaration_outcomes
            ):
                return DeclarationAction(handle=handle)
            stopping = self._is_stopping()
            resolved_path = request.resolved_path
            delete_existing = request.bound.delete_existing

        if stopping:
            message = self._stopped_message(resolved_path)
            if self._finish_declaration(
                handle, entry, request, AuthorizationStatus.STOPPED, message
            ):
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": request.request_id,
                        "status": "stopped",
                        "error": message,
                    },
                    terminate=True,
                )
            return DeclarationAction(handle=handle)

        if authorized is False:
            message = self._denied_message(resolved_path)
            if self._finish_declaration(
                handle, entry, request, AuthorizationStatus.DENIED, message
            ):
                return DeclarationAction(
                    handle=handle,
                    reply={
                        "request_id": request.request_id,
                        "status": "denied",
                        "error": message,
                    },
                    terminate=True,
                )
            return DeclarationAction(handle=handle)

        if delete_existing:
            error = self.delete_authorized_path(
                resolved_path, allow_broken_leaf_symlink=True
            )
            if error is not None:
                message = f"Artifact preparation failed for {resolved_path}: {error['message']}"
                terminated = self._finish_declaration(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.PREPARATION_FAILED,
                    message,
                    error,
                )
                return DeclarationAction(handle=handle, terminate=terminated)

        # 短锁内二次复核：若锁外 I/O 期间 notify_stop() 已中止或已进入停机态，绝不覆盖为 APPROVED。
        approved_reply: dict[str, Any] | None = None
        approved_path = ""
        stopped_transition = False
        stopped_path = ""
        stopped_msg = ""
        with self._lock:
            pending = self._pending_declarations.get(exec_key)
            if (
                pending is None
                or pending[1] is not request
                or request.status is not AuthorizationStatus.PENDING
                or exec_key in self._declaration_outcomes
            ):
                return DeclarationAction(handle=handle)
            if self._is_stopping():
                stopped_path = request.resolved_path
                stopped_msg = self._stopped_message(stopped_path)
                stopped_transition = self._transition_declaration_terminal_locked(
                    handle,
                    entry,
                    request,
                    AuthorizationStatus.STOPPED,
                    stopped_msg,
                )
            else:
                request.status = AuthorizationStatus.APPROVED
                self._pending_declarations.pop(exec_key, None)
                self._resume_timeout_locked(handle)
                self._record_declaration(entry, request)
                approved_path = request.resolved_path
                approved_reply = self._declaration_reply(request)

        if approved_reply is not None:
            log_fn = logger.info if log_approval_at_info else logger.debug
            log_fn(
                f"FILE AUTHORIZATION APPROVED: {handle.job_uid} {approved_path}"
            )
            return DeclarationAction(handle=handle, reply=approved_reply)
        if stopped_transition:
            logger.info(
                f"FILE AUTHORIZATION STOPPED: "
                f"{handle.job_uid} {stopped_path} ({stopped_msg})"
            )
            return DeclarationAction(handle=handle, terminate=True)
        return DeclarationAction(handle=handle)

    def _transition_declaration_terminal_locked(
        self,
        handle: JobHandle,
        entry: InFlightJob,
        request: PendingDeclaration,
        status: AuthorizationStatus,
        message: str,
        exception: dict[str, str] | None = None,
    ) -> bool:
        """短锁内原子完成动态声明向终态的一次性跃迁（防双线程撕裂与双写）。"""
        exec_key = self._execution_key(handle)
        pending = self._pending_declarations.get(exec_key)
        if (
            pending is None
            or pending[1] is not request
            or request.status is not AuthorizationStatus.PENDING
            or exec_key in self._declaration_outcomes
        ):
            return False
        request.status = status
        self._pending_declarations.pop(exec_key, None)
        self._declaration_outcomes[exec_key] = AuthorizationOutcome(
            status=status,
            message=message,
            path=request.resolved_path,
            exception=exception,
        )
        self._resume_timeout_locked(handle)
        self._record_declaration(entry, request)
        return True

    def _finish_declaration(
        self,
        handle: JobHandle,
        entry: InFlightJob,
        request: PendingDeclaration,
        status: AuthorizationStatus,
        message: str,
        exception: dict[str, str] | None = None,
    ) -> bool:
        with self._lock:
            transitioned = self._transition_declaration_terminal_locked(
                handle, entry, request, status, message, exception
            )
            resolved_path = request.resolved_path
        if not transitioned:
            return False
        log_fn = (
            logger.info
            if status is AuthorizationStatus.STOPPED
            else logger.warning
        )
        log_fn(
            f"FILE AUTHORIZATION {status.value.upper()}: "
            f"{handle.job_uid} {resolved_path} ({message})"
        )
        return True

    @staticmethod
    def _declaration_reply(request: PendingDeclaration) -> dict[str, Any]:
        return {
            "request_id": request.request_id,
            "status": "ok",
            "resolved_path": request.resolved_path,
        }

    # ── 类型 3：收尾清理期授权等待 ────────────────────────────────────

    def evaluate_cleanup(
        self,
        entry: InFlightJob | None,
        *,
        result_success: bool,
        existing_outcome: AuthorizationOutcome | None,
        active_files: Mapping[str, FileSpec],
        is_handle_alive: Callable[[JobHandle], bool] | None = None,
    ) -> CleanupEvaluation:
        """评估执行收尾清理所需的全部路径授权；返回不可变决策，不原地改写结果或操作通道。"""
        handle = entry.handle if entry is not None else None
        waiting = entry is not None and self.has_pending_cleanup(entry.job_uid)
        if existing_outcome is not None:
            if (
                waiting
                and handle is not None
                and is_handle_alive is not None
                and is_handle_alive(handle)
            ):
                return CleanupEvaluation(
                    decision=CleanupAuthorizationDecision.PENDING,
                    outcome=existing_outcome,
                )
            return CleanupEvaluation(
                decision=CleanupAuthorizationDecision.READY,
                outcome=existing_outcome,
            )

        job_uid = entry.job_uid if entry is not None else "<unknown>"

        def _log_wait(path: str, _target_type: str) -> None:
            logger.info(f"FILE AUTHORIZATION WAIT: {job_uid} {path}")

        on_wait: Callable[[str, str], None] | None = None if waiting else _log_wait

        policy = self._store.path_policy
        for spec in active_files.values():
            requested = spec.delete_on_success if result_success else spec.delete_on_failure
            if not requested or spec.path is None:
                continue
            try:
                if not policy.inspect(spec.path, mode="strict", verify_unchanged=True).exists:
                    continue
            except _CLEANUP_ERRORS:
                continue

            if self._is_stopping() and waiting:
                outcome = self._stopped_outcome(spec.path)
            else:
                check = self._evaluate_authorization(
                    spec.path,
                    on_authorizer_call=on_wait,
                )
                if self._is_stopping() and (waiting or check.decision is None):
                    outcome = self._stopped_outcome(spec.path)
                elif check.decision is True:
                    if check.newly_granted:
                        logger.info(
                            f"FILE AUTHORIZATION APPROVED: {job_uid} {spec.path}"
                        )
                    continue
                elif check.decision is None:
                    return CleanupEvaluation(decision=CleanupAuthorizationDecision.PENDING)
                else:
                    outcome = self._denied_outcome(spec.path)

            if outcome.status is AuthorizationStatus.STOPPED:
                logger.info(
                    f"FILE AUTHORIZATION STOPPED: {job_uid} {spec.path} ({outcome.message})"
                )
            else:
                logger.warning(
                    f"FILE AUTHORIZATION DENIED: {job_uid} {spec.path} ({outcome.message})"
                )
            return CleanupEvaluation(
                decision=CleanupAuthorizationDecision.READY,
                outcome=outcome,
                terminate_handle=handle,
            )

        # 后续询问回调可能改变此前目标，整组复核通过后再交付实际清理。
        for spec in active_files.values():
            requested = spec.delete_on_success if result_success else spec.delete_on_failure
            if requested and spec.path and not self._store.is_path_authorized(spec.path):
                try:
                    present = policy.inspect(spec.path, mode="strict", verify_unchanged=True).exists
                except _CLEANUP_ERRORS:
                    continue
                if present:
                    return CleanupEvaluation(decision=CleanupAuthorizationDecision.PENDING)
        return CleanupEvaluation(decision=CleanupAuthorizationDecision.READY)

    @staticmethod
    def _attach_cleanup_failure(
        result: ExecutionResult,
        details: dict[str, str],
    ) -> None:
        result.annotations["cleanup_error"] = details["message"]
        result.annotations["cleanup_exception"] = details
        if result.exception is None:
            result.exception = details

    @classmethod
    def _record_failure_cleanup_error(
        cls,
        result: ExecutionResult,
        details: dict[str, str],
    ) -> None:
        cls._attach_cleanup_failure(result, details)
        err_msg = details["message"]
        if result.retry_requested:
            original_message = result.message
            if original_message:
                result.annotations["cleanup_original_message"] = original_message
            result.retry_requested = False
            result.message = f"Retry cleanup failed: {err_msg}"
            if original_message:
                result.message = f"{result.message} (original: {original_message})"
            return
        if result.message:
            result.message = f"{result.message} (cleanup failed: {err_msg})"
        else:
            result.message = f"Cleanup failed: {err_msg}"

    @staticmethod
    def _build_settled_file_records(
        active_files: Mapping[str, FileSpec],
    ) -> SettledFileRecords:
        if not active_files:
            return SettledFileRecords()
        files_dict = {k: v.to_dict() for k, v in active_files.items()}
        outputs: dict[str, FileSpec] = {}
        inputs: list[str] = []
        for fname, fspec in active_files.items():
            if fspec.role == "output" and fspec.path is not None:
                outputs[fname] = fspec
            elif fspec.role == "input" and fspec.path is not None:
                inputs.append(fspec.path)
        return SettledFileRecords(
            files=files_dict,
            declared_outputs=outputs,
            declared_inputs=tuple(inputs),
        )

    def validate_completion(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
    ) -> ValidatedCompletion:
        """收尾前置纯校验：动态声明终态覆盖短路、产物写异常上抛与 output 严格在场校验。"""
        active_files: dict[str, FileSpec] = {}
        if entry is not None and getattr(entry, "active_files", None):
            active_files = dict(entry.active_files)
        elif job.files:
            active_files = {
                k: v._resolve_against(self._store.base_dir) if not v.is_output_ref else v
                for k, v in job.files.items()
            }

        declaration_outcome = (
            self.get_declaration_outcome(entry.handle)
            if entry is not None and entry.handle is not None
            else None
        )
        if declaration_outcome is not None:
            result.success = False
            result.message = declaration_outcome.message
            result.exception = declaration_outcome.exception
            return ValidatedCompletion(
                active_files=active_files,
                authorization_outcome=declaration_outcome,
            )
        if result.artifact_error is not None:
            raise _ArtifactIOError(result.artifact_error)
        if result.success:
            policy = self._store.path_policy
            for fname, spec in active_files.items():
                if spec.role != "output":
                    continue
                if spec.path is None:
                    result.success = False
                    result.message = f"Missing output path for {fname!r}"
                    break
                try:
                    present = policy.inspect(
                        spec.path, mode="strict", verify_unchanged=True
                    ).exists
                except _CLEANUP_ERRORS as exc:
                    result.success = False
                    result.message = f"Output verification failed: {exc}"
                    self._attach_cleanup_failure(result, self.format_error(exc))
                    break
                if not present:
                    # strict inspect 已执行根、受保护路径与符号链接边界防护。若声明了成功删除，
                    # 契约允许工作进程在返回前原子 rename 移走该临时输出，缺失视为已移除。
                    if not spec.delete_on_success:
                        result.success = False
                        result.message = f"Missing output {spec.path}"
                        break

        return ValidatedCompletion(
            active_files=active_files,
            authorization_outcome=None,
        )

    def finalize_settlement(
        self,
        entry: InFlightJob | None,
        job: Job,
        result: ExecutionResult,
        *,
        validated: ValidatedCompletion,
        is_handle_alive: Callable[[JobHandle], bool],
    ) -> SettlementDecision:
        """评估清理授权、执行成败物理清理并投影产物记录；不持有 ExecutionChannel 引用。"""
        active_files = validated.active_files
        evaluation = self.evaluate_cleanup(
            entry,
            result_success=result.success,
            existing_outcome=validated.authorization_outcome,
            active_files=active_files,
            is_handle_alive=is_handle_alive,
        )
        outcome = evaluation.outcome
        if evaluation.decision is CleanupAuthorizationDecision.PENDING:
            return SettlementDecision(
                action=SettlementAction.DEFERRED,
                outcome=outcome,
            )
        if outcome is not None and outcome.status in (
            AuthorizationStatus.DENIED,
            AuthorizationStatus.STOPPED,
        ):
            return SettlementDecision(
                action=SettlementAction.REQUEUE_PENDING,
                outcome=outcome,
                files={k: v.to_dict() for k, v in active_files.items()},
                terminate_handle=evaluation.terminate_handle,
            )

        clear_side_effects = False
        if active_files:
            if result.success:
                for _fname, spec in active_files.items():
                    if not (spec.delete_on_success and spec.path):
                        continue
                    err = self.delete_authorized_path(spec.path)
                    if err is not None:
                        result.success = False
                        result.message = f"Success cleanup failed: {err['message']}"
                        self._attach_cleanup_failure(result, err)
                        break
                if not result.success:
                    clear_side_effects = True
            else:
                for _fname, spec in active_files.items():
                    if not (spec.delete_on_failure and spec.path):
                        continue
                    err = self.delete_authorized_path(spec.path)
                    if err is not None:
                        self._record_failure_cleanup_error(result, err)

        return SettlementDecision(
            action=SettlementAction.COMMIT,
            file_records=self._build_settled_file_records(active_files),
            clear_side_effects=clear_side_effects,
        )

    def defer_cleanup(
        self,
        entry: InFlightJob,
        result: ExecutionResult,
        prepared: Any,
    ) -> None:
        """将尚未完成授权或待进程退出的收尾项暂挂，并暂停其执行超时计时。"""
        with self._lock:
            self._pending_cleanups[entry.job_uid] = PendingSettlement(
                entry=entry,
                result=result,
                state=prepared,
            )
            if entry.handle is not None:
                self._pause_timeout_locked(entry.handle)

    def defer_settlement(
        self,
        entry: InFlightJob,
        result: ExecutionResult,
        state: Any,
    ) -> None:
        """收尾钩子入口：将待授权或待进程退出的收尾项暂挂并暂停超时计时。"""
        self.defer_cleanup(entry, result, state)


__all__ = [
    "AuthorizationCoordinator",
    "CleanupAuthorizationDecision",
    "CleanupEvaluation",
    "DeclarationAction",
    "DispatchAuthorizationPoll",
    "LaunchPreparation",
    "PendingCleanup",
    "PendingSettlement",
    "SettledFileRecords",
    "SettlementAction",
    "SettlementDecision",
    "ValidatedCompletion",
]
