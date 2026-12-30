"""派发预检、资源租约与当前 running 身份分配测试。"""

from __future__ import annotations

from tasklite.models.trigger import BUILTIN_TRIGGER_FUNCTIONS

from typing import Any

import pytest

from tasklite.backend.memory import InMemoryStateBackend
from tasklite.engine.admission import TriggerRegistry
from tasklite.engine.authorization import AuthorizationCoordinator
from tasklite.engine.channel import ExecutionChannel, WorkerLaunchSpec
from tasklite.engine.completion import CompletionMachine
from tasklite.engine.dispatch import (
    DispatchKind,
    DispatchMachine,
    DispatchOutcome,
)
from tasklite.engine.events import EngineEventBus
from tasklite.engine.in_flight import InFlightTracker
from tasklite.engine.resource import (
    CapacityLimiter,
    IntervalLimiter,
    ResourceManager,
)
from tasklite.engine.scheduler import JobScheduler
from tasklite.engine.session import RunSession
from tasklite.engine.store import StateStore
from tasklite.engine.types import StopMode
from tasklite.models.artifact import FileSpec
from tasklite.testing import patch_authorizer
from tasklite.models.job import Job
from tasklite.models.state import PipelineState
from tasklite.models.task import Task, TaskRegistry


class FakeProcess:
    def __init__(self, pid: int = 12345):
        self.pid = pid


class DispatchEnv:
    """派发机器窄依赖装配（字段即依赖清单）。"""

    def __init__(self, tmp_path, *, capacity: float = 2.0, extra_resources=None, backend=None):

        resources_map = {
            "__workers__": CapacityLimiter("__workers__", capacity=capacity),
        }
        if extra_resources:
            resources_map.update(extra_resources)
        self.resources = ResourceManager(resources_map)
        self.backend = backend if backend is not None else InMemoryStateBackend()
        self.store = StateStore(
            self.backend,
            PipelineState({}, {}, {}, []),
        )
        self.session = RunSession()
        self.session.begin("a" * 32)
        self.in_flight = InFlightTracker()
        self.channel = ExecutionChannel()
        self.tasks = TaskRegistry()
        self.events = EngineEventBus()
        self.authorization = AuthorizationCoordinator(
            store=self.store,
            in_flight=self.in_flight,
            session=self.session,
        )
        self.authorization.bind_events(self.events)
        spawn_jobs = self.store.state.spawn_jobs
        def enqueue_pending(snapshots, *, front=False):
            snapshots = list(snapshots)
            self.backend.enqueue_jobs(snapshots, front=front)
            return spawn_jobs(snapshots, front=front)
        self.store.state.spawn_jobs = enqueue_pending
        self.dispatch = DispatchMachine(
            store=self.store,
            scheduler=JobScheduler(self.resources),
            trigger_registry=TriggerRegistry(functions=BUILTIN_TRIGGER_FUNCTIONS),
            resources=self.resources,
            channel=self.channel,
            in_flight=self.in_flight,
            session=self.session,
            completion=CompletionMachine(
                store=self.store, channel=self.channel, resources=self.resources,
                in_flight=self.in_flight, session=self.session,
                settlement_hook=self.authorization,
                events=self.events,
            ),
            tasks=self.tasks,
            dispatch_hook=self.authorization,
            events=self.events,
        )

    def register(self, task_type: str) -> None:
        self.tasks.register(Task(
            task_type=task_type,
            handler=lambda job, ctx: True,
        ))

    def spawn_handle(self, uid: str, execution_id: str):
        from tasklite.engine.types import JobHandle

        return JobHandle(
            job_uid=uid,
            process=FakeProcess(),
            timeout_at_monotonic=1e18,
            timeout_seconds=60.0,
            job=Job(*uid.split("::", 1)),
            execution_id=execution_id,
        )

    def stub_channel_spawn(self, monkeypatch, on_spawn=None) -> None:
        """在派发单测中以最小两阶段桩替换 channel.prepare_spawn/release_spawn。"""
        from tasklite.engine.channel import PreparedLaunch

        def fake_prepare(spec: WorkerLaunchSpec) -> PreparedLaunch:
            return PreparedLaunch(spec=spec, session_key=spec.execution_id)

        def fake_release(prepared: PreparedLaunch):
            spec = prepared.spec
            if on_spawn is not None:
                return on_spawn(spec)
            return self.spawn_handle(spec.job.uid, spec.execution_id)

        monkeypatch.setattr(self.channel, "prepare_spawn", fake_prepare)
        monkeypatch.setattr(self.channel, "release_spawn", fake_release)
        monkeypatch.setattr(self.channel, "abort_spawn", lambda _prepared: None)


class TestDispatchOutcomeKind:
    """dispatch_next 的单一 kind 枚举判据。"""

    def test_empty_queue_is_no_candidate(self, tmp_path):
        env = DispatchEnv(tmp_path, capacity=1)
        outcome = env.dispatch.dispatch_next()
        assert isinstance(outcome, DispatchOutcome)
        assert outcome.kind is DispatchKind.NO_CANDIDATE
        assert outcome.entry is None
        assert outcome.standstill.min_wait == float("inf")

    def test_workers_exhausted_is_worker_saturated(self, tmp_path):
        env = DispatchEnv(tmp_path, capacity=0)
        env.store.state.spawn_jobs([Job("t", "j1").to_dict()])
        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.WORKER_SATURATED
        assert outcome.entry is None

    def test_missing_dependency_settles_without_worker_slot(self, tmp_path):
        env = DispatchEnv(tmp_path, capacity=0)
        env.store.state.spawn_jobs([
            Job("t", "gap", depends_on=["t::missing"]).to_dict(),
            Job("t", "downstream", depends_on=["t::gap"]).to_dict(),
        ])

        outcome = env.dispatch.dispatch_next()

        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert set(env.backend.load_failed()) == {"t::gap", "t::downstream"}
        assert env.backend.load_failed()["t::gap"]["missing_dependency"] == "t::missing"
        assert [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] in ("t::gap", "t::downstream")] == []

    def test_stop_keeps_missing_dependency_pending(self, tmp_path):
        env = DispatchEnv(tmp_path)
        env.session.stop_mode = StopMode.DRAINING
        missing = Job("t", "gap", depends_on=["t::missing"]).to_dict()
        env.store.state.spawn_jobs([missing])

        outcome = env.dispatch.dispatch_next()

        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert env.backend.load_failed() == {}
        assert env.store.state.queue == [missing]

    def test_authorization_pending_precedes_missing_dependency(self, tmp_path):
        env = DispatchEnv(tmp_path)
        env.register("t")
        target = tmp_path / "out" / "result.txt"
        target.parent.mkdir()
        target.write_text("stale", encoding="utf-8")
        env.store.state.spawn_jobs([
            Job(
                "t",
                "authorized",
                files={
                    "result": FileSpec(
                        target,
                        role="output",
                        delete_existing=True,
                    ),
                },
            ).to_dict(),
            Job("t", "gap", depends_on=["t::missing"]).to_dict(),
        ])

        with patch_authorizer(env.authorization, lambda *_args: None):
            first = env.dispatch.dispatch_next()
            second = env.dispatch.dispatch_next()

        assert first.kind is DispatchKind.AUTHORIZATION_PENDING
        assert second.kind is DispatchKind.AUTHORIZATION_PENDING
        assert set(env.store.state.queue_uids) == {"t::authorized", "t::gap"}
        assert env.backend.load_failed() == {}
        assert [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == "t::gap"] == []

    def test_spawned_entry_carries_running_identity(self, tmp_path, monkeypatch):
        env = DispatchEnv(tmp_path)
        env.register("t")
        env.store.state.spawn_jobs([Job("t", "j1").to_dict()])

        spawned_specs: list[WorkerLaunchSpec] = []
        env.stub_channel_spawn(
            monkeypatch,
            on_spawn=lambda spec: spawned_specs.append(spec)
            or env.spawn_handle(spec.job.uid, spec.execution_id),
        )

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.SPAWNED
        entry = outcome.entry
        assert entry is not None
        assert entry.job_uid == "t::j1"
        assert entry.attempt_no == 1
        assert [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == "t::j1"] == []
        assert "t::j1" in env.in_flight
        assert "t::j1" in env.store.state.in_flight_uids

        (row,) = env.backend.load_queue_jobs()
        assert row["status"] == "running"
        assert row["execution_id"] == f"{env.session.run_id}.1"
        assert row["run_id"] == env.session.run_id
        assert row["attempt_no"] == 1
        assert spawned_specs[0].execution_id == row["execution_id"]
        dispatched_ctx = spawned_specs[0].job_context
        assert not hasattr(dispatched_ctx, "_success_job_uids")
        assert not hasattr(dispatched_ctx, "_failed_job_uids")
        assert dispatched_ctx._known_job_uids is None

    def test_dispatch_keeps_known_uids_on_master_without_broadcasting_to_worker(
        self, tmp_path, monkeypatch
    ):
        env = DispatchEnv(tmp_path)
        env.register("t")
        env.store.state.mark_success("other::done", {})
        env.store.state.mark_failed("other::bad", {"error_message": "boom"})
        env.store.state.spawn_jobs([Job("t", "j1").to_dict(), Job("t", "j2").to_dict()])

        spawned_specs: list[WorkerLaunchSpec] = []
        env.stub_channel_spawn(
            monkeypatch,
            on_spawn=lambda spec: spawned_specs.append(spec)
            or env.spawn_handle(spec.job.uid, spec.execution_id),
        )

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.SPAWNED
        assert outcome.entry is not None
        assert outcome.entry.known_job_uids == frozenset(
            {"other::done", "other::bad", "t::j2"}
        )
        dispatched_ctx = spawned_specs[0].job_context
        assert not hasattr(dispatched_ctx, "_success_job_uids")
        assert not hasattr(dispatched_ctx, "_failed_job_uids")
        assert dispatched_ctx._known_job_uids is None


class TestDedupGate:
    """预检关 1——去重与 trigger 放行。"""

    def test_wall_hit_without_rerun_skips(self, tmp_path):
        from tasklite.backend.base import GraphEditCommit

        env = DispatchEnv(tmp_path)
        env.register("t")
        env.store.state.spawn_jobs([Job("t", "j1").to_dict()])
        env.store.state.pop_job(0)
        env.store.apply_graph_edit(
            GraphEditCommit(
                queue_writes={"t::j1": None},
                success_writes={"t::j1": {"job_snapshot": Job("t", "j1").to_dict()}},
            )
        )
        env.store.state.spawn_jobs([Job("t", "j1").to_dict()])

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert "t::j1" not in env.store.state.queue_uids
        assert [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == "t::j1"] == []


class TestRejectGates:
    """预检关 2/3 与载荷校验拒绝路径。"""

    def test_no_handler_gate_archives_failure_without_attempt(self, tmp_path):
        env = DispatchEnv(tmp_path)
        env.store.state.spawn_jobs([Job("ghost", "j1").to_dict()])

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert "ghost::j1" in env.store.state.failed
        assert env.store.state.failed["ghost::j1"]["error_message"] == 'No registered handler for task type'
        records = [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == "ghost::j1"]
        assert records == []

    def test_dep_failed_gate_cascades_downstream(self, tmp_path):
        env = DispatchEnv(tmp_path)
        env.register("child")
        env.store.state.spawn_jobs([
            Job("child", "b", depends_on=["parent::a"]).to_dict(),
            Job("child", "c", depends_on=["child::b"]).to_dict(),
        ])
        from tasklite.engine.scheduler import ScheduleResult

        sched = ScheduleResult(
            runnable_idx=0, pending_dep_failure="parent::a", kind="dep_failed"
        )
        outcome = env.dispatch.dispatch_job(sched)
        assert outcome is None
        assert env.store.state.failed["child::b"]["error_message"] == 'Dependency failed or has no record'
        assert env.store.state.failed["child::b"]["failed_dependency"] == "parent::a"
        assert env.store.state.failed["child::c"]["error_message"] == 'Dependency failed or has no record'

    def test_valid_payload_proceeds_to_spawn(self, tmp_path, monkeypatch):
        env = DispatchEnv(tmp_path)
        env.register("t")
        env.store.state.spawn_jobs([Job("t", "j1", payload={"name": "x"}).to_dict()])
        env.stub_channel_spawn(monkeypatch)
        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.SPAWNED


class TestPreSubmitCleanupAndActiveSignals:
    """声明式前删与在途信号排空。"""

    def test_authorization_approval_rechecks_all_resources(self, tmp_path, monkeypatch):
        env = DispatchEnv(tmp_path, capacity=1)
        env.register("t")
        target = tmp_path / "out" / "result.txt"
        target.parent.mkdir()
        target.write_text("stale", encoding="utf-8")

        def approve_after_consuming_slot(path, target_type):
            env.resources["__workers__"].acquire(1.0)
            return True

        env.store.state.spawn_jobs([
            Job(
                "t",
                "j1",
                resources={"__workers__": 1.0},
                files={
                    "result": FileSpec(
                        target,
                        role="output",
                        delete_existing=True,
                    ),
                },
            ).to_dict(),
        ])
        spawned: list[WorkerLaunchSpec] = []
        env.stub_channel_spawn(
            monkeypatch,
            on_spawn=lambda spec: spawned.append(spec)
            or env.spawn_handle(spec.job.uid, spec.execution_id),
        )

        with patch_authorizer(env.authorization, approve_after_consuming_slot):
            outcome = env.dispatch.dispatch_next()

        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert spawned == []
        assert "t::j1" in env.store.state.queue_uids
        assert target.read_text(encoding="utf-8") == "stale"
        assert env.resources["__workers__"].used == 1.0
        env.resources["__workers__"].release(1.0)

    def test_declared_delete_existing_runs_once_before_spawn(self, tmp_path, monkeypatch):
        env = DispatchEnv(tmp_path)
        env.register("t")
        target = tmp_path / "out" / "result.txt"
        target.parent.mkdir()
        target.write_text("stale", encoding="utf-8")
        env.store.state.spawn_jobs([
            Job(
                "t",
                "j1",
                files={
                    "result": FileSpec(
                        target,
                        role="output",
                        delete_existing=True,
                    ),
                },
            ).to_dict(),
        ])
        spawn_observed: list[bool] = []
        env.stub_channel_spawn(
            monkeypatch,
            on_spawn=lambda spec: spawn_observed.append(target.exists())
            or env.spawn_handle(spec.job.uid, spec.execution_id),
        )

        with patch_authorizer(env.authorization, lambda *_args: True):
            outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.SPAWNED
        assert spawn_observed == [False]

    def test_interval_resource_defers_without_burning_budget(
        self, tmp_path
    ):
        """IntervalLimiter 处于间隔窗内：作业留队，不消耗派发失败预算。"""
        rate_limit = IntervalLimiter("api", interval_seconds=3600.0)
        env = DispatchEnv(tmp_path, extra_resources={"api": rate_limit})
        env.register("t")
        rate_limit.acquire(1.0)  # 消费时间片
        job = Job("t", "j1", resources={"api": 1.0})
        env.store.state.spawn_jobs([job.to_dict()])

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.NO_CANDIDATE
        assert "t::j1" in env.store.state.queue_uids
        snap = env.backend.load_consistent_snapshot()
        assert snap["job_sequences"].get(job.uid, 0) == 0
        assert [a for a in snap["attempts"] if a["job_uid"] == job.uid] == []




class TestGateOrderContract:
    """顺序契约：dep-failed 先于 dedup。"""

    def test_dep_failed_takes_precedence_over_dedup(self, tmp_path):
        """带失败依赖的作业优先判定为依赖失败，不得借旧成功跳过。"""
        from tasklite.backend.base import GraphEditCommit

        env = DispatchEnv(tmp_path)
        env.register("t")
        env.backend.commit_job_failures([("dead::parent", {"error_message": "dead"})])
        env.store.state.mark_failed("dead::parent", {"error_message": "dead"})
        env.store.state.spawn_jobs([Job("t", "j1").to_dict()])
        env.store.state.pop_job(0)
        env.store.apply_graph_edit(
            GraphEditCommit(
                queue_writes={"t::j1": None},
                success_writes={"t::j1": {"job_snapshot": Job("t", "j1").to_dict()}},
            )
        )
        env.store.state.spawn_jobs([
            Job("t", "j1", depends_on=["dead::parent"]).to_dict()
        ])

        outcome = env.dispatch.dispatch_next()
        assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
        assert "t::j1" in env.store.state.failed




class TestAdmissionEvaluationTiming:
    """求值时序契约：求值前不 pop 丢队，来源只覆盖显式 retry。"""

    def test_evaluation_exception_preserves_candidate_in_queue(self, tmp_path, monkeypatch):
        """准入求值异常时候选原位保留在队列中，不 pop 丢队。"""
        env = DispatchEnv(tmp_path)
        env.register("t")
        job = Job("t", "j1")
        env.store.state.spawn_jobs([job.to_dict()])

        def broken_admit(*args, **kwargs):
            raise ValueError("bad trigger evaluation")

        monkeypatch.setattr(env.dispatch._trigger_registry, "admit", broken_admit)

        with pytest.raises(ValueError, match="bad trigger evaluation"):
            env.dispatch.dispatch_next()

        assert "t::j1" in env.store.state.queue_uids
        assert env.store.state.queue[0]["job_id"] == "j1"
        assert "t::j1" not in env.store.state.in_flight_uids

    @pytest.mark.parametrize("registered_as_retry", [False, True])
    def test_trigger_evaluation_depends_on_retry_source_not_budget(
        self, tmp_path, monkeypatch, registered_as_retry
    ):
        """累计预算不为普通候选提供准入豁免；显式来源才跳过求值。"""
        env = DispatchEnv(tmp_path)
        env.register("t")
        env.store.state.mark_success("t::j1", {})
        retry_job = Job("t", "j1")
        env.store.state.spawn_jobs([retry_job.to_dict()])
        env.session.record_retry("t::j1")
        if registered_as_retry:
            env.session.mark_retry_candidate("t::j1")
        env.stub_channel_spawn(monkeypatch)

        outcome = env.dispatch.dispatch_next()
        if registered_as_retry:
            assert outcome.kind is DispatchKind.SPAWNED
            assert outcome.entry.attempt_no == 1
        else:
            assert outcome.kind is DispatchKind.HANDLED_NO_SUBPROCESS
            assert "t::j1" not in env.store.state.queue_uids


@pytest.mark.parametrize("backend_kind", ["memory", "sqlite"])
@pytest.mark.parametrize("outcome", ["success", "failure", "retry"])
def test_dispatch_and_settlement_use_current_protocol_only(tmp_path, monkeypatch, backend_kind, outcome):
    """真实 running 编号与追加结算不读取格式，也不调用旧写协议。"""
    from tasklite.backend.sqlite_backend import SQLiteStateBackend
    from tasklite.engine.channel import ExecutionResult

    raw_backend = (
        SQLiteStateBackend(tmp_path / "state.db")
        if backend_kind == "sqlite"
        else InMemoryStateBackend()
    )

    class CurrentBackend:
        def __getattr__(self, name):
            if name in {
                "schema_version", "append_attempt", "update_attempt",
                "commit_job_success", "commit_retry",
            }:
                raise AssertionError(f"引擎访问已删除的执行协议：{name}")
            return getattr(raw_backend, name)

    env = DispatchEnv(tmp_path, backend=CurrentBackend())
    env.register("t")
    env.store.state.spawn_jobs([Job("t", "one", max_retries_per_run=1).to_dict()])
    env.stub_channel_spawn(monkeypatch)
    entry = env.dispatch.dispatch_next().entry
    assert entry is not None
    snap = env.backend.load_consistent_snapshot()
    assert snap["job_sequences"].get(entry.job_uid, 0) == 1
    assert [a for a in snap["attempts"] if a["job_uid"] == entry.job_uid] == []
    env.dispatch._completion.complete_job(entry, ExecutionResult(
        success=outcome == "success", retry_requested=outcome == "retry",
    ))
    (attempt,) = [a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == entry.job_uid]
    assert attempt["outcome"] == outcome
    assert attempt["run_id"] == entry.run_id
    assert attempt["attempt_no"] == entry.attempt_no == 1
    assert env.resources["__workers__"].used == 0
    if outcome == "retry":
        second = env.dispatch.dispatch_next().entry
        assert second is not None
        assert second.attempt_no == 2
        assert second.execution_id != entry.execution_id
        assert len([a for a in env.backend.load_consistent_snapshot()["attempts"] if a["job_uid"] == entry.job_uid]) == 1
        env.dispatch._completion.complete_job(second, ExecutionResult(success=True))
        assert [row["attempt_no"] for row in env.backend.load_consistent_snapshot()["attempts"] if row["job_uid"] == entry.job_uid] == [1, 2]
    env.backend.close()
