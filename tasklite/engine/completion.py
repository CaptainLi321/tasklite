"""完成机器：结果提交、输出清理、资源释放与在飞结算。

``complete_job`` 是已进入 running 的执行结果的唯一收尾入口，``apply_result`` 承载
retry/success/failure 三态事务提交。重试预算只统计本 Run 中显式
``TaskResult.retry`` 的消耗；候选来源与累计数量分开登记。

收尾清理期授权等待由 ``AuthorizationCoordinator`` 统一承接，本模块不自建
暂挂队列或控制流异常，亦不穿透访问底层进程句柄。
"""

from __future__ import annotations

import copy
import logging
import time
from dataclasses import dataclass
from typing import Any, Sequence, TYPE_CHECKING

if TYPE_CHECKING:
    from .channel import ExecutionChannel
    from .resource import ResourceManager
    from .session import RunSession
    from .store import StateStore

from ..exceptions import TaskLiteError
from ..models.job import Job
from ..models.records import build_result_record, extract_effective_job_config
from .channel import ExecutionResult, JobHandle
from .events import EngineEventBus, ExecutionSettled, RunAborted
from .hooks import (
    NullSettlementHook,
    SettledFileRecords,
    SettlementAction,
    SettlementDecision,
    SettlementHook,
    ValidatedCompletion,
)
from .in_flight import InFlightJob, InFlightTracker
from .types import AuthorizationStatus

logger = logging.getLogger("tasklite")


@dataclass(frozen=True)
class _DeferredSettlement:
    """收尾暂挂重入状态：保留前置校验结果与已校验子任务快照，重入时跳过前置校验。"""

    validated: ValidatedCompletion
    spawned_job_snapshots: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class _ResolvedSettlement:
    """收尾决策就绪快照（不可变，消除 cleanup_authorized 布尔标志）。"""

    decision: SettlementDecision
    spawned_job_snapshots: tuple[dict[str, Any], ...]


class CompletionMachine:
    """结果提交 / 输出清理 / 资源释放 / 在飞结算的完成侧机器。"""

    def __init__(
        self,
        *,
        store: "StateStore",
        channel: "ExecutionChannel",
        resources: "ResourceManager",
        in_flight: "InFlightTracker",
        session: "RunSession",
        settlement_hook: SettlementHook | None = None,
        events: EngineEventBus | None = None,
    ) -> None:
        self._store = store
        self._channel = channel
        self._resources = resources
        self._in_flight = in_flight
        self._session = session
        self._settlement_hook: SettlementHook = (
            settlement_hook if settlement_hook is not None else NullSettlementHook()
        )
        self._events = events if events is not None else EngineEventBus()

    # ── 唯一收尾出口 ──────────────────────────────────────────────────

    def complete_job(
        self,
        entry: InFlightJob,
        result: ExecutionResult,
        *,
        _resolved: _ResolvedSettlement | None = None,
    ) -> bool:
        """处理一个在飞作业的完成结果（唯一收尾出口）。

        事务性提交与内存 apply 见 ``apply_result``；本方法在提交成功后注销在途
        条目并清除授权状态，资源释放在结算受保护块内恰好执行一次（提交前或异常兜底）。

        身份非真空：在飞注销下推到 ``apply_result`` 内部分支（retry 在重入队前、
        success 在 mark_success 后、failure 在 mark_failed 后），保证
        uid 在状态流转可达的代码段内始终属于至少一个集合。
        """
        uid = entry.job_uid
        exec_id = (
            entry.execution_id
            if entry.execution_id is not None
            else (entry.handle.execution_id if entry.handle is not None else None)
        )
        settled = self.apply_result(
            uid,
            entry.job,
            entry.job_snapshot,
            result,
            started_monotonic=entry.started_monotonic,
            expect_in_flight=(entry.handle is not None),
            execution_id=exec_id,
            attempt_no=entry.attempt_no,
            run_id=entry.run_id or self._session.run_id,
            started_at=entry.started_at,
            entry=entry,
            _resolved=_resolved,
        )
        if settled:
            self._in_flight.settle(uid, state=self._store.state)
            self._events.emit(ExecutionSettled(execution_id=exec_id, job_uid=uid))
        return settled

    def _resolve_settlement(
        self,
        uid: str,
        job: Job,
        result: ExecutionResult,
        entry: InFlightJob | None,
        *,
        deferred_state: _DeferredSettlement | None = None,
    ) -> _ResolvedSettlement | None:
        """收尾前置校验 → 子任务/游标校验 → 清理授权与物理清理的单一编排入口。

        暂挂重入（``deferred_state is not None``）跳过前置校验与子任务/游标校验，
        直接进入 ``finalize_settlement``；异常时兜底释放资源（幂等）并原样上抛。
        """
        try:
            if deferred_state is None:
                validated = self._settlement_hook.validate_completion(entry, job, result)
                spawned_job_snapshots: list[dict[str, Any]] = []
                if result.success and result.spawned_jobs:
                    try:
                        spawned_job_snapshots = self._collect_spawned_job_snapshots(
                            uid, result.spawned_jobs, entry=entry
                        )
                    except Exception as err:
                        logger.error(f"Spawned jobs validation failed for {uid}: {err}")
                        result.success = False
                        result.message = f"Invalid spawned job: {err}"
                        spawned_job_snapshots = []

                if result.success and result.cursor_updates:
                    for k, v in result.cursor_updates.items():
                        if not isinstance(k, str) or not k or (v is not None and not isinstance(v, str)):
                            result.success = False
                            result.message = f"Invalid cursor update: {k!r}={v!r}"
                            break
                saved_snapshots = tuple(spawned_job_snapshots)
            else:
                validated = deferred_state.validated
                saved_snapshots = deferred_state.spawned_job_snapshots

            decision = self._settlement_hook.finalize_settlement(
                entry,
                job,
                result,
                validated=validated,
                is_handle_alive=self._channel.is_handle_alive,
            )
            if decision.action is SettlementAction.DEFERRED:
                if entry is not None:
                    self._settlement_hook.defer_settlement(
                        entry,
                        result,
                        _DeferredSettlement(
                            validated=validated,
                            spawned_job_snapshots=saved_snapshots,
                        ),
                    )
                return None

            if (
                decision.action is SettlementAction.REQUEUE_PENDING
                and decision.terminate_handle is not None
            ):
                # 锁外终止存活受阻进程；若终止后已退出则同拍完成回退，否则暂挂等退出。
                self._channel.terminate_process(decision.terminate_handle)
                if self._channel.is_handle_alive(decision.terminate_handle):
                    if entry is not None:
                        self._settlement_hook.defer_settlement(
                            entry,
                            result,
                            _DeferredSettlement(
                                validated=ValidatedCompletion(
                                    active_files=validated.active_files,
                                    authorization_outcome=decision.outcome,
                                ),
                                spawned_job_snapshots=saved_snapshots,
                            ),
                        )
                    return None

            if decision.clear_side_effects:
                saved_snapshots = ()
                result.cursor_updates = {}

            return _ResolvedSettlement(
                decision=decision,
                spawned_job_snapshots=saved_snapshots,
            )
        except BaseException:
            if entry is not None:
                entry.release_resources(self._resources)
            raise

    def apply_result(
        self,
        uid: str,
        job: Job,
        job_snapshot: dict[str, Any],
        result: ExecutionResult,
        *,
        started_monotonic: float | None = None,
        expect_in_flight: bool = True,
        execution_id: str | None = None,
        attempt_no: int = 1,
        run_id: str | None = None,
        started_at: str | None = None,
        entry: InFlightJob | None = None,
        deferred_state: _DeferredSettlement | None = None,
        _resolved: _ResolvedSettlement | None = None,
    ) -> bool:
        """事务性提交一个执行结果到后端并同步内存；若清理授权仍待决返回 False。

        先提交后端（唯一真相源），commit 成功后才 apply 到内存 state。
        三态分发：
          - retry_requested -> ``_apply_retry``
          - success -> ``_apply_success``
          - 其余 -> ``_apply_failure``
        """
        store = self._store
        if expect_in_flight:
            assert uid in store.state.in_flight_uids, (
                f"identity vacuity violation: {uid} not in-flight "
                f"at apply_result entry"
            )

        released = False
        try:
            resolved = (
                _resolved
                if _resolved is not None
                else self._resolve_settlement(
                    uid, job, result, entry, deferred_state=deferred_state
                )
            )
            if resolved is None:
                return False

            decision = resolved.decision
            if decision.action is SettlementAction.REQUEUE_PENDING:
                outcome = decision.outcome
                assert outcome is not None
                # 不变式：资源释放先于 running 回退事务，Release 回调仍须观察 running。
                if entry is not None:
                    released = True
                    entry.release_resources(self._resources)
                self._store.apply_pending(
                    job_uid=uid,
                    job_snapshot=job_snapshot,
                    attempt_no=attempt_no,
                    execution_id=execution_id,
                    run_id=run_id or self._session.run_id,
                    started_at=started_at,
                    error_message=outcome.message,
                    files=dict(decision.files),
                    result=build_result_record(
                        message=outcome.message,
                        annotations={
                            "authorization_status": outcome.status.value,
                            "path": outcome.path,
                        },
                    ),
                )
                if outcome.status is AuthorizationStatus.DENIED:
                    self._session.temporarily_exclude_chain(uid, store.state)
                return True

            # 释放资源（必须在事务提交之前完成）
            if entry is not None:
                released = True
                entry.release_resources(self._resources)
        except BaseException:
            if entry is not None and not released:
                entry.release_resources(self._resources)
            raise

        file_records = decision.file_records
        spawned_job_snapshots = resolved.spawned_job_snapshots

        # 2. 状态分发
        if result.retry_requested:
            self._apply_retry(
                uid,
                job,
                job_snapshot,
                result,
                execution_id=execution_id,
                attempt_no=attempt_no,
                run_id=run_id,
                started_at=started_at,
                file_records=file_records,
            )
        elif result.success:
            self._apply_success(
                uid,
                job_snapshot,
                result,
                started_monotonic=started_monotonic,
                execution_id=execution_id,
                attempt_no=attempt_no,
                run_id=run_id,
                started_at=started_at,
                spawned_job_snapshots=spawned_job_snapshots,
                file_records=file_records,
            )
        else:
            self._apply_failure(
                uid,
                job_snapshot,
                result,
                started_monotonic=started_monotonic,
                execution_id=execution_id,
                attempt_no=attempt_no,
                run_id=run_id,
                started_at=started_at,
                file_records=file_records,
            )
        return True

    # ── 三态分支 ──────────────────────────────────────────────────────

    def _apply_retry(
        self,
        uid: str,
        job: Job,
        job_snapshot: dict[str, Any],
        result: ExecutionResult,
        *,
        execution_id: str | None = None,
        attempt_no: int = 1,
        run_id: str | None = None,
        started_at: str | None = None,
        file_records: SettledFileRecords | None = None,
    ) -> None:
        """重试分支：预算判定、快照推进与来源登记。

        ``consume_budget=True`` 时消耗本 Run 的 uid 级预算；耗尽则转为失败。
        新执行编号仅在下次进入 running 时分配。
        """
        consume_budget = result.consume_budget
        retry_error = result.message
        max_retries = job.max_retries_per_run if job.max_retries_per_run is not None else 3

        if consume_budget:
            consumed = self._session.get_retry_count(uid)
            if consumed >= max_retries:
                logger.error(
                    f"FAIL: {uid} exceeded max retries ({max_retries}). "
                    f"Sent to failure archive."
                )
                failure_metadata: dict[str, Any] = {
                    "error_message": "Retry budget exhausted",
                }
                if result.message is not None:
                    failure_metadata["message"] = result.message
                self._apply_failure(
                    uid,
                    job_snapshot,
                    result,
                    execution_id=execution_id,
                    attempt_no=attempt_no,
                    run_id=run_id,
                    started_at=started_at,
                    failure_record_override=failure_metadata,
                    file_records=file_records,
                )
                return
            self._session.record_retry(uid)

        retry_job_snapshot = copy.deepcopy(job_snapshot)
        files_dict = (
            file_records.files
            if file_records is not None and file_records.files is not None
            else job_snapshot.get("files")
        )
        logger.info(f"RETRY: {uid} (attempt {attempt_no})")
        self._store.apply_retry(
            uid,
            job_snapshot,
            retry_job_snapshot,
            execution_id=execution_id,
            attempt_no=attempt_no,
            run_id=run_id or self._session.run_id,
            started_at=started_at,
            error_message=retry_error,
            files=files_dict,
            result=build_result_record(
                message=result.message,
                exception=result.exception,
                metadata=result.result_metadata,
                annotations=result.annotations,
            ),
        )
        self._session.mark_retry_candidate(uid)

    def _apply_success(
        self,
        uid: str,
        job_snapshot: dict[str, Any],
        result: ExecutionResult,
        *,
        started_monotonic: float | None = None,
        execution_id: str | None = None,
        attempt_no: int = 1,
        run_id: str | None = None,
        started_at: str | None = None,
        spawned_job_snapshots: Sequence[dict[str, Any]] = (),
        file_records: SettledFileRecords | None = None,
    ) -> None:
        """成功分支：子任务去重规范化、successes 记录与 cursor 推进。"""
        duration = (time.monotonic() - started_monotonic) if started_monotonic is not None else 0.0
        logger.info(f"SUCCESS: {uid} (duration {duration:.2f}s)")

        records = file_records if file_records is not None else SettledFileRecords()
        files_dict = (
            records.files if records.files is not None else job_snapshot.get("files")
        )

        self._store.apply_success(
            uid,
            spawned_job_snapshots=spawned_job_snapshots,
            cursor_updates=result.cursor_updates,
            declared_inputs=records.declared_inputs,
            declared_artifacts=records.declared_outputs,
            run_id=run_id or self._session.run_id,
            job_snapshot=job_snapshot,
            execution_id=execution_id,
            attempt_no=attempt_no,
            started_at=started_at,
            files=files_dict,
            result=build_result_record(
                message=result.message,
                metadata=result.result_metadata,
                annotations=result.annotations,
            ),
        )
        self._session.clear_retry_candidate(uid)

    def _collect_spawned_job_snapshots(
        self,
        parent_uid: str,
        spawned_jobs: Sequence[Job],
        *,
        entry: InFlightJob | None = None,
    ) -> list[dict[str, Any]]:
        """动态子任务声明顺序校验、去重与规范化。"""
        store = self._store
        spawned_job_snapshots: list[dict[str, Any]] = []
        if not spawned_jobs:
            return spawned_job_snapshots

        # 依赖引用校验：只能引用派发时已知的 Job、当前父 Job，以及本次先前声明的 Job
        if entry is not None:
            allowed_uids: set[str] = set(entry.known_job_uids)
        elif store.state is not None:
            allowed_uids = (
                set(store.state.queue_uids)
                | set(store.state.in_flight_uids)
                | set(store.state.success_uids)
                | set(store.state.failed_uids)
            )
        else:
            allowed_uids = set()
        allowed_uids.add(parent_uid)

        for spawned_job in spawned_jobs:
            for dep in spawned_job.depends_on:
                if dep not in allowed_uids:
                    raise ValueError(
                        f"Spawned job {spawned_job.uid!r} references non-existent, future, "
                        f"or cross-worker dependency {dep!r}"
                    )
            allowed_uids.add(spawned_job.uid)

        busy_snapshots = {
            Job.from_dict(snapshot).uid: snapshot for snapshot in store.state.queue
        }
        busy_snapshots.update({
            uid: active.job_snapshot for uid, active in self._in_flight.items()
        })
        accepted: dict[str, dict[str, Any]] = {}
        for spawned_job in spawned_jobs:
            spawned_uid = spawned_job.uid
            snapshot = store.normalize_new_job_snapshot(spawned_job, caller="spawn")
            previous = accepted.get(spawned_uid, busy_snapshots.get(spawned_uid))
            if previous is not None:
                if extract_effective_job_config(previous) != extract_effective_job_config(snapshot):
                    raise TaskLiteError(
                        f"Spawned job {spawned_uid!r} conflicts with existing effective configuration"
                    )
                continue
            accepted[spawned_uid] = snapshot
            spawned_job_snapshots.append(snapshot)
        logger.debug(f"Spawned {len(spawned_job_snapshots)} jobs for {parent_uid}.")
        return spawned_job_snapshots

    def _apply_failure(
        self,
        uid: str,
        job_snapshot: dict[str, Any],
        result: ExecutionResult,
        *,
        started_monotonic: float | None = None,
        execution_id: str | None = None,
        attempt_no: int | None = None,
        run_id: str | None = None,
        started_at: str | None = None,
        failure_record_override: dict[str, Any] | None = None,
        file_records: SettledFileRecords | None = None,
    ) -> None:
        """永久失败分支：写入失败档案与级联阻断下游（不污染 result.result_metadata）。"""
        duration = (time.monotonic() - started_monotonic) if started_monotonic is not None else 0.0
        logger.error(
            f"FAIL: {uid} (duration {duration:.2f}s, sent to failure archive). "
            f"Message: {result.message}, Meta: {result.result_metadata}"
        )
        failure_record: dict[str, Any] = (
            copy.deepcopy(failure_record_override)
            if failure_record_override is not None
            else {}
        )
        if failure_record_override is None and result.message is not None:
            failure_record["error_message"] = result.message

        files_dict = (
            file_records.files
            if file_records is not None and file_records.files is not None
            else job_snapshot.get("files")
        )

        self._store.apply_failure(
            uid,
            failure_record,
            job_snapshot=job_snapshot,
            cascade=True,
            execution_id=execution_id,
            attempt_no=attempt_no,
            run_id=run_id or self._session.run_id,
            started_at=started_at,
            files=files_dict,
            result=build_result_record(
                message=result.message,
                exception=result.exception,
                metadata=result.result_metadata,
                annotations=result.annotations,
            ),
        )
        self._session.clear_retry_candidate(uid)

    # ── 批量结算与异常清扫 ────────────────────────────────────────────

    def settle_reaped(
        self,
        reaped: Sequence[tuple[JobHandle | InFlightJob, ExecutionResult]],
    ) -> int:
        """统一结算通道结果与未启动 worker 的执行失败。

        无 worker 的条目直接携带执行身份，不制造句柄或启动超时计时。
        清理授权待决或受阻进程待退出时统一交由收尾钩子暂挂，
        待放行或进程退出后仅执行一次收尾提交。
        """
        settled_count = 0
        pending_results = [
            (item.entry, item.result, item.state)
            for item in self._settlement_hook.pending_settlements()
        ]
        candidates: list[
            tuple[JobHandle | InFlightJob, ExecutionResult, _DeferredSettlement | None]
        ] = [
            *pending_results,
            *((h, r, None) for h, r in reaped),
        ]
        for source, result, deferred_state in candidates:
            entry = self._in_flight.get(source.job_uid)
            if entry is None:
                continue
            resolved = self._resolve_settlement(
                entry.job_uid,
                entry.job,
                result,
                entry,
                deferred_state=deferred_state,
            )
            if resolved is None:
                continue
            # 框架异常立即上抛，未提交条目保留归属，由异常回收统一处理。
            self.complete_job(entry, result, _resolved=resolved)
            settled_count += 1
        return settled_count

    def discard_in_flight(self) -> None:
        """异常退出单口径清扫：统一释放资源、同步注销在途并广播 RunAborted，不补提交结果。"""
        cleanup_error: BaseException | None = None
        for entry in list(self._in_flight.values()):
            try:
                entry.release_resources(self._resources)
            except BaseException as error:
                cleanup_error = cleanup_error or error
            finally:
                self._in_flight.settle(entry.job_uid, state=self._store.state)
        try:
            self._events.emit(RunAborted())
        except BaseException as error:
            cleanup_error = cleanup_error or error
        if cleanup_error is not None:
            raise cleanup_error


__all__ = [
    "CompletionMachine",
]
