"""EngineEventBus 五类内部事件与 Null*Hook 纯引擎状态机端到端测试。

覆盖：
1. ``EngineEventBus`` 不可变事件、按类型精确路由、多订阅者保序、快照迭代安全、
   防短路遍历与首个 ``BaseException`` 保留；
2. ``AuthorizationCoordinator.bind_events`` 与外部异常观察者的防短路隔离，以及
   不重复订阅 ``RunStopping`` 契约；
3. ``NullDispatchHook`` / ``NullSettlementHook`` / ``NullRuntimeControlHook`` 驱动
   ``DispatchMachine`` + ``CompletionMachine`` + ``EngineRuntime`` 脱离 ``FileSpec``
   完成执行、重试、失败、优雅停机与异常清扫。
"""

from __future__ import annotations

import threading
import time
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import Any

import pytest

from tasklite.backend.memory import InMemoryStateBackend
from tasklite.engine.admission import ImmediateRequeuePolicy, TriggerRegistry
from tasklite.engine.authorization import AuthorizationCoordinator
from tasklite.engine.channel import ExecutionChannel, ExecutionResult, PreparedLaunch, WorkerLaunchSpec
from tasklite.engine.completion import CompletionMachine
from tasklite.engine.config import RunConfig
from tasklite.engine.dispatch import DispatchKind, DispatchMachine
from tasklite.engine.events import (
    EngineEventBus,
    ExecutionSettled,
    JobSpawned,
    RunAborted,
    RunStarted,
    RunStopping,
)
from tasklite.engine.governor import DeadlockGovernor
from tasklite.engine.hooks import (
    NullDispatchHook,
    NullRuntimeControlHook,
    NullSettlementHook,
)
from tasklite.engine.in_flight import InFlightJob, InFlightTracker
from tasklite.engine.resource import CapacityLimiter, ResourceManager
from tasklite.engine.runtime import EngineRuntime
from tasklite.engine.scheduler import JobScheduler
from tasklite.engine.session import RunSession
from tasklite.engine.store import StateStore
from tasklite.engine.types import ExecutionOptions, JobHandle, StopMode
from tasklite.exceptions import _ArtifactIOError
from tasklite.models.job import Job
from tasklite.models.result import TaskResult
from tasklite.models.state import PipelineState
from tasklite.models.task import Task, TaskRegistry
from tasklite.models.trigger import BUILTIN_TRIGGER_FUNCTIONS
from tasklite.testing import in_process_workers


class _StubProcess:
    def __init__(self, pid: int = 43210) -> None:
        self.pid = pid


class _CustomFatal(BaseException):
    """用于验证非 Exception 的 BaseException 同样遵守防短路铁律。"""


# ── 可 pickle 的端到端测试 handler ────────────────────────────────────


def _spawn_and_cursor_handler(job: Job, ctx: Any) -> TaskResult:
    ctx.set_cursor("stage", "parent_done")
    ctx.spawn(Job("child", "leaf", depends_on=[job.uid]))
    return TaskResult.success(message="parent ok")


def _simple_success_handler(job: Job, ctx: Any) -> TaskResult:
    return TaskResult.success(message=f"done:{job.job_id}")


def _retry_once_handler(job: Job, ctx: Any) -> TaskResult:
    if ctx.attempt_no == 1:
        return TaskResult.retry(message="transient hiccup")
    return TaskResult.success(message="recovered")


def _always_fail_handler(job: Job, ctx: Any) -> TaskResult:
    return TaskResult.failure(message="permanent failure")


def _gate_wait_handler(job: Job, ctx: Any) -> TaskResult:
    started_flag = Path(job.payload["started_flag"])
    release_flag = Path(job.payload["release_flag"])
    started_flag.write_text("started", encoding="utf-8")
    deadline = time.monotonic() + 10.0
    while not release_flag.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    return TaskResult.success(message="gate released")


def _make_runtime_config(
    *,
    max_workers: int = 2,
    extra_resources: dict[str, Any] | None = None,
) -> tuple[RunConfig, InMemoryStateBackend, TaskRegistry]:
    backend = InMemoryStateBackend()
    tasks = TaskRegistry()
    resources_map: dict[str, Any] = {
        "__workers__": CapacityLimiter("__workers__", capacity=float(max_workers)),
    }
    if extra_resources:
        resources_map.update(extra_resources)
    config = RunConfig.resolve(
        backend=backend,
        tasks=tasks,
        trigger_registry=TriggerRegistry(functions=BUILTIN_TRIGGER_FUNCTIONS),
        resources=ResourceManager(resources_map),
        channel=ExecutionChannel(),
        governor=DeadlockGovernor(),
        requeue_policy=ImmediateRequeuePolicy(),
    )
    return config, backend, tasks


def _make_handle(uid: str, execution_id: str, *, timeout_at: float = 1e18) -> JobHandle:
    return JobHandle(
        job_uid=uid,
        process=_StubProcess(),
        timeout_at_monotonic=timeout_at,
        timeout_seconds=60.0,
        job=Job(*uid.split("::", 1)),
        execution_id=execution_id,
    )


# ── 1. EngineEventBus 单元契约 ───────────────────────────────────────


class TestEngineEventBus:
    """五类只读事件不可变性、路由保序、快照安全与防短路异常聚合。"""

    def test_five_events_are_immutable(self) -> None:
        entry = InFlightJob(
            job_uid="t::one",
            job_snapshot=Job("t", "one").to_dict(),
            job=Job("t", "one"),
        )
        events = [
            RunStarted(run_id="run-alpha"),
            RunStopping(stop_mode=StopMode.DRAINING),
            JobSpawned(entry=entry),
            ExecutionSettled(execution_id="run-alpha.1", job_uid="t::one"),
            RunAborted(),
        ]
        with pytest.raises(FrozenInstanceError):
            events[0].run_id = "mutated"  # type: ignore[misc]
        with pytest.raises(FrozenInstanceError):
            events[1].stop_mode = StopMode.NONE  # type: ignore[misc]
        with pytest.raises(FrozenInstanceError):
            events[2].entry = entry  # type: ignore[misc]
        with pytest.raises(FrozenInstanceError):
            events[3].job_uid = "other"  # type: ignore[misc]

    def test_exact_type_routing_and_subscriber_order(self) -> None:
        bus = EngineEventBus()
        trace: list[tuple[str, object]] = []

        bus.subscribe(RunStarted, lambda ev: trace.append(("first", ev)))
        bus.subscribe(RunStarted, lambda ev: trace.append(("second", ev)))
        bus.subscribe(RunAborted, lambda ev: trace.append(("aborted", ev)))

        started = RunStarted(run_id="run-one")
        aborted = RunAborted()
        bus.emit(started)
        bus.emit(RunStopping(stop_mode=StopMode.DRAINING))
        bus.emit(aborted)

        assert trace == [
            ("first", started),
            ("second", started),
            ("aborted", aborted),
        ]

    def test_emit_never_short_circuits_and_preserves_first_error(self) -> None:
        bus = EngineEventBus()
        executed: list[str] = []
        first_exc = ValueError("first observer boom")
        second_exc = RuntimeError("second observer boom")

        def sub_first(_ev: RunAborted) -> None:
            executed.append("first")
            raise first_exc

        def sub_second(_ev: RunAborted) -> None:
            executed.append("second")
            raise second_exc

        def sub_cleanup(_ev: RunAborted) -> None:
            executed.append("cleanup")

        bus.subscribe(RunAborted, sub_first)
        bus.subscribe(RunAborted, sub_second)
        bus.subscribe(RunAborted, sub_cleanup)

        with pytest.raises(ValueError) as caught:
            bus.emit(RunAborted())

        assert caught.value is first_exc
        assert executed == ["first", "second", "cleanup"]

    def test_emit_never_short_circuits_on_base_exception(self) -> None:
        bus = EngineEventBus()
        executed: list[str] = []
        fatal = _CustomFatal("fatal signal")

        def sub_fatal(_ev: ExecutionSettled) -> None:
            executed.append("fatal")
            raise fatal

        def sub_core(_ev: ExecutionSettled) -> None:
            executed.append("core_cleanup")

        bus.subscribe(ExecutionSettled, sub_fatal)
        bus.subscribe(ExecutionSettled, sub_core)

        with pytest.raises(_CustomFatal) as caught:
            bus.emit(ExecutionSettled(execution_id="run.1", job_uid="t::one"))

        assert caught.value is fatal
        assert executed == ["fatal", "core_cleanup"]

    def test_emit_iterates_immutable_snapshot_safely(self) -> None:
        bus = EngineEventBus()
        calls: list[str] = []

        def dynamic_registrar(_ev: RunStarted) -> None:
            calls.append("first")
            bus.subscribe(RunStarted, lambda _inner: calls.append("late"))

        bus.subscribe(RunStarted, dynamic_registrar)
        bus.emit(RunStarted(run_id="first-run"))
        assert calls == ["first"]

        bus.emit(RunStarted(run_id="second-run"))
        assert calls == ["first", "first", "late"]

    def test_authorization_binding_survives_throwing_observer_and_skips_run_stopping(self) -> None:
        backend = InMemoryStateBackend()
        session = RunSession()
        session.begin("run-auth")
        store = StateStore(backend, PipelineState({}, {}, {}, []), session=session)
        in_flight = InFlightTracker()
        coord = AuthorizationCoordinator(store=store, in_flight=in_flight, session=session)
        bus = EngineEventBus()

        observer_error = RuntimeError("observer failed")
        bus.subscribe(RunStarted, lambda _ev: (_ for _ in ()).throw(observer_error))
        bus.subscribe(ExecutionSettled, lambda _ev: (_ for _ in ()).throw(observer_error))
        bus.subscribe(RunAborted, lambda _ev: (_ for _ in ()).throw(observer_error))
        coord.bind_events(bus)

        entry = InFlightJob(
            job_uid="t::alpha",
            job_snapshot=Job("t", "alpha").to_dict(),
            job=Job("t", "alpha"),
            execution_id="run-auth.1",
            run_id="run-auth",
        )
        coord.defer_settlement(entry, ExecutionResult(success=True), state=None)
        assert coord.has_pending_authorization

        # RunStopping 不应由 AuthorizationCoordinator 订阅处理（停机收敛归 notify_stop）
        bus.emit(RunStopping(stop_mode=StopMode.DRAINING))
        assert coord.has_pending_authorization

        # ExecutionSettled 即使前置观察者抛异常，核心 clear_execution 仍必须执行
        with pytest.raises(RuntimeError) as caught:
            bus.emit(ExecutionSettled(execution_id="run-auth.1", job_uid="t::alpha"))
        assert caught.value is observer_error
        assert not coord.has_pending_authorization

        # RunAborted 同样防短路清理
        coord.defer_settlement(entry, ExecutionResult(success=True), state=None)
        assert coord.has_pending_authorization
        with pytest.raises(RuntimeError):
            bus.emit(RunAborted())
        assert not coord.has_pending_authorization

        # RunStarted 同样防短路清理
        coord.defer_settlement(entry, ExecutionResult(success=True), state=None)
        assert coord.has_pending_authorization
        with pytest.raises(RuntimeError):
            bus.emit(RunStarted(run_id="run-next"))
        assert not coord.has_pending_authorization


# ── 2. Null*Hook 脱离 FileSpec 的状态机隔离测试 ───────────────────────


class TestNullHooksIsolation:
    """不注入 AuthorizationCoordinator，仅靠默认 Null*Hook 驱动 Dispatch/Completion。"""

    def _make_pure_machines(self) -> dict[str, Any]:
        resources = ResourceManager(
            {"__workers__": CapacityLimiter("__workers__", capacity=2.0)}
        )
        backend = InMemoryStateBackend()
        tasks = TaskRegistry()
        trigger_registry = TriggerRegistry(functions=BUILTIN_TRIGGER_FUNCTIONS)
        session = RunSession()
        session.begin("pure-run")
        store = StateStore(
            backend,
            PipelineState({}, {}, {}, []),
            tasks=tasks,
            trigger_registry=trigger_registry,
            session=session,
        )
        in_flight = InFlightTracker()
        channel = ExecutionChannel()
        events = EngineEventBus()
        completion = CompletionMachine(
            store=store,
            channel=channel,
            resources=resources,
            in_flight=in_flight,
            session=session,
            events=events,
        )
        dispatch = DispatchMachine(
            store=store,
            scheduler=JobScheduler(resources=resources, session=session),
            trigger_registry=trigger_registry,
            resources=resources,
            channel=channel,
            in_flight=in_flight,
            session=session,
            completion=completion,
            tasks=tasks,
            events=events,
        )
        return {
            "resources": resources,
            "backend": backend,
            "tasks": tasks,
            "session": session,
            "store": store,
            "in_flight": in_flight,
            "channel": channel,
            "events": events,
            "completion": completion,
            "dispatch": dispatch,
        }

    def test_dispatch_and_completion_with_default_null_hooks_and_events(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = self._make_pure_machines()
        env["tasks"].register(Task("work", _simple_success_handler))
        env["store"].enqueue_job(Job("work", "alpha"))
        env["store"].enqueue_job(Job("work", "beta", depends_on=["work::alpha"]))

        recorded: list[object] = []
        env["events"].subscribe(JobSpawned, recorded.append)
        env["events"].subscribe(ExecutionSettled, recorded.append)

        def fake_prepare(spec: WorkerLaunchSpec) -> PreparedLaunch:
            return PreparedLaunch(spec=spec, session_key=spec.execution_id)

        def fake_release(prepared: PreparedLaunch) -> JobHandle:
            spec = prepared.spec
            return _make_handle(spec.job.uid, spec.execution_id)

        monkeypatch.setattr(env["channel"], "prepare_spawn", fake_prepare)
        monkeypatch.setattr(env["channel"], "release_spawn", fake_release)

        # 1. 派发 alpha → 重试一次 → 再次派发 → 成功
        first = env["dispatch"].dispatch_next()
        assert first.kind is DispatchKind.SPAWNED and first.entry is not None
        assert first.entry.job_uid == "work::alpha"
        first_exec_id = first.entry.execution_id

        env["completion"].settle_reaped(
            [(first.entry.handle, ExecutionResult(retry_requested=True, message="retry me"))]
        )

        second = env["dispatch"].dispatch_next()
        assert second.kind is DispatchKind.SPAWNED and second.entry is not None
        assert second.entry.job_uid == "work::alpha"
        assert second.entry.execution_id != first_exec_id

        env["completion"].settle_reaped([(second.entry.handle, ExecutionResult(success=True))])

        # 2. 派发 beta → 失败
        third = env["dispatch"].dispatch_next()
        assert third.kind is DispatchKind.SPAWNED and third.entry is not None
        assert third.entry.job_uid == "work::beta"
        env["completion"].settle_reaped(
            [(third.entry.handle, ExecutionResult(success=False, message="failed"))]
        )

        assert "work::alpha" in env["store"].state.success_uids
        assert "work::beta" in env["store"].state.failed_uids
        assert env["resources"]["__workers__"].used == 0.0
        assert [type(ev) for ev in recorded] == [
            JobSpawned,
            ExecutionSettled,
            JobSpawned,
            ExecutionSettled,
            JobSpawned,
            ExecutionSettled,
        ]
        settled_events = [ev for ev in recorded if isinstance(ev, ExecutionSettled)]
        assert settled_events[0].execution_id == first_exec_id
        assert settled_events[1].execution_id == second.entry.execution_id
        assert settled_events[2].job_uid == "work::beta"

    def test_discard_in_flight_emits_run_aborted_and_preserves_first_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = self._make_pure_machines()
        env["tasks"].register(Task("work", _simple_success_handler))
        job = Job("work", "abort_case")
        env["store"].enqueue_job(job)
        env["store"].state.pop_job(0)
        env["store"].mark_job_running(
            job.uid,
            execution_id="pure-run.1",
            run_id="pure-run",
            started_at="2026-01-01T00:00:00Z",
        )
        acquired = env["resources"].acquire_all(
            job.task_type, {"__workers__": 1.0}, job_uid=job.uid
        )
        assert acquired
        entry = InFlightJob(
            job_uid=job.uid,
            job_snapshot=job.to_dict(),
            job=job,
            acquired=acquired,
            execution_id="pure-run.1",
            attempt_no=1,
            run_id="pure-run",
        )
        env["in_flight"].track(entry, state=env["store"].state)

        release_err = OSError("release failed")
        observer_err = RuntimeError("aborted observer failed")
        aborted_seen: list[str] = []

        def broken_release(*_args: Any, **_kwargs: Any) -> None:
            raise release_err

        monkeypatch.setattr(env["resources"], "release_all", broken_release)
        env["events"].subscribe(
            RunAborted,
            lambda _ev: (aborted_seen.append("throwing"), (_ for _ in ()).throw(observer_err)),
        )
        env["events"].subscribe(RunAborted, lambda _ev: aborted_seen.append("cleanup"))

        with pytest.raises(OSError) as caught:
            env["completion"].discard_in_flight()

        assert caught.value is release_err
        assert not env["in_flight"]
        assert aborted_seen == ["throwing", "cleanup"]

    def test_null_hooks_contract_details(self) -> None:
        settlement_hook = NullSettlementHook()
        with pytest.raises(_ArtifactIOError, match="disk write error"):
            settlement_hook.validate_completion(
                None,
                Job("work", "io"),
                ExecutionResult(artifact_error="disk write error"),
            )

        control_hook = NullRuntimeControlHook()
        assert control_hook.poll_in_flight() == []
        assert control_hook.notify_stop() == []
        assert not control_hook.wait_state().has_pending_wait
        assert not control_hook.wait_state().pauses_dispatch
        assert control_hook.next_timeout_wait([]) is None

        soon = time.monotonic() + 2.5
        later = time.monotonic() + 10.0
        handle_soon = _make_handle("work::soon", "run.1", timeout_at=soon)
        handle_later = _make_handle("work::later", "run.2", timeout_at=later)
        assert control_hook.filter_reapable([handle_soon, handle_later]) == [
            handle_soon,
            handle_later,
        ]
        wait_seconds = control_hook.next_timeout_wait([handle_soon, handle_later])
        assert wait_seconds is not None and 0.0 < wait_seconds <= 2.6

        queries = control_hook.channel_queries()
        assert not queries.is_timeout_paused(handle_soon)
        assert not queries.is_aborted(handle_soon)
        assert queries.get_timeout_at(handle_soon) == soon

        reply_action = control_hook.handle_worker_message(
            handle_soon, {"request_id": "req-1"}
        )
        assert reply_action.terminate is False
        assert reply_action.reply is not None
        assert reply_action.reply["status"] == "error"
        assert reply_action.reply["request_id"] == "req-1"


# ── 3. 纯引擎 EngineRuntime（Null*Hook）端到端测试 ────────────────────


class TestPureEngineRuntimeEndToEnd:
    """EngineRuntime 注入三组 Null*Hook 脱离 FileSpec 完整运行主循环。"""

    def _build_pure_runtime(
        self,
        *,
        max_workers: int = 2,
    ) -> tuple[EngineRuntime, InMemoryStateBackend, TaskRegistry]:
        config, backend, tasks = _make_runtime_config(max_workers=max_workers)
        runtime = EngineRuntime(
            config,
            dispatch_hook=NullDispatchHook(),
            settlement_hook=NullSettlementHook(),
            control_hook=NullRuntimeControlHook(),
        )
        return runtime, backend, tasks

    def test_end_to_end_execution_spawn_cursor_and_event_order(self) -> None:
        runtime, backend, tasks = self._build_pure_runtime()
        tasks.register(Task("parent", _spawn_and_cursor_handler))
        tasks.register(Task("child", _simple_success_handler))
        runtime.store.enqueue_job(Job("parent", "root"))

        events: list[object] = []
        for event_type in (
            RunStarted,
            JobSpawned,
            ExecutionSettled,
            RunStopping,
            RunAborted,
        ):
            runtime.events.subscribe(event_type, events.append)

        with in_process_workers(runtime):
            runtime.execute(ExecutionOptions(install_signals=False))

        assert [type(ev) for ev in events] == [
            RunStarted,
            JobSpawned,
            ExecutionSettled,
            JobSpawned,
            ExecutionSettled,
        ]
        started = events[0]
        assert isinstance(started, RunStarted)
        assert isinstance(started.run_id, str) and started.run_id

        parent_spawn = events[1]
        parent_settled = events[2]
        child_spawn = events[3]
        child_settled = events[4]
        assert isinstance(parent_spawn, JobSpawned)
        assert isinstance(parent_settled, ExecutionSettled)
        assert isinstance(child_spawn, JobSpawned)
        assert isinstance(child_settled, ExecutionSettled)
        assert parent_spawn.entry.job_uid == "parent::root"
        assert parent_settled.job_uid == "parent::root"
        assert parent_settled.execution_id == parent_spawn.entry.execution_id
        assert child_spawn.entry.job_uid == "child::leaf"
        assert child_settled.job_uid == "child::leaf"

        snap = backend.load_consistent_snapshot()
        assert set(snap["successes"]) == {"parent::root", "child::leaf"}
        assert snap["cursors"] == {"stage": "parent_done"}
        runtime.close()

    def test_end_to_end_retry_and_failure_cascade(self) -> None:
        runtime, backend, tasks = self._build_pure_runtime(max_workers=2)
        tasks.register(Task("flaky", _retry_once_handler))
        tasks.register(Task("broken", _always_fail_handler))
        tasks.register(Task("downstream", _simple_success_handler))
        for job in (
            Job("flaky", "one"),
            Job("broken", "two"),
            Job("downstream", "three", depends_on=["broken::two"]),
        ):
            runtime.store.enqueue_job(job)

        settled: list[ExecutionSettled] = []
        runtime.events.subscribe(ExecutionSettled, settled.append)

        with in_process_workers(runtime):
            runtime.execute(ExecutionOptions(install_signals=False))

        snap = backend.load_consistent_snapshot()
        assert "flaky::one" in snap["successes"]
        assert "broken::two" in snap["failed"]
        assert "downstream::three" in snap["failed"]

        flaky_settled = [ev for ev in settled if ev.job_uid == "flaky::one"]
        assert len(flaky_settled) == 2
        assert flaky_settled[0].execution_id != flaky_settled[1].execution_id
        runtime.close()

    def test_end_to_end_graceful_stop_emits_run_stopping_and_wakes_loop_on_observer_error(
        self, tmp_path: Path
    ) -> None:
        runtime, backend, tasks = self._build_pure_runtime(max_workers=1)
        tasks.register(Task("gate", _gate_wait_handler))
        tasks.register(Task("follow", _simple_success_handler))

        started_flag = tmp_path / "started.flag"
        release_flag = tmp_path / "release.flag"
        runtime.store.enqueue_job(
            Job(
                "gate",
                "first",
                payload={
                    "started_flag": str(started_flag),
                    "release_flag": str(release_flag),
                },
            )
        )
        runtime.store.enqueue_job(Job("follow", "second"))

        stopping_events: list[RunStopping] = []
        observer_error = RuntimeError("stopping observer error")

        def bad_stopping_observer(_ev: RunStopping) -> None:
            raise observer_error

        runtime.events.subscribe(RunStopping, bad_stopping_observer)
        runtime.events.subscribe(RunStopping, stopping_events.append)

        run_errors: list[BaseException] = []

        def run_engine() -> None:
            try:
                runtime.execute(ExecutionOptions(install_signals=False))
            except BaseException as exc:
                run_errors.append(exc)

        with in_process_workers(runtime):
            worker = threading.Thread(target=run_engine)
            worker.start()
            try:
                deadline = time.monotonic() + 5.0
                while not started_flag.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert started_flag.exists()

                # 即使 RunStopping 观察者抛异常，后续订阅者仍执行且 finally 保底唤醒循环
                with pytest.raises(RuntimeError) as caught:
                    runtime.request_stop()
                assert caught.value is observer_error
                assert stopping_events == [RunStopping(stop_mode=StopMode.DRAINING)]

                release_flag.write_text("go", encoding="utf-8")
                worker.join(10.0)
                assert not worker.is_alive()
            finally:
                release_flag.write_text("go", encoding="utf-8")
                worker.join(5.0)
                runtime.close()

        assert run_errors == []
        snap = backend.load_consistent_snapshot()
        assert "gate::first" in snap["successes"]
        assert [row["job_uid"] for row in snap["queue_jobs"] if row["status"] == "pending"] == [
            "follow::second"
        ]

    def test_end_to_end_crash_abort_emits_run_aborted_and_releases_resources(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        runtime, backend, tasks = self._build_pure_runtime(max_workers=1)
        tasks.register(Task("work", _simple_success_handler))
        runtime.store.enqueue_job(Job("work", "boom"))

        aborted: list[RunAborted] = []
        runtime.events.subscribe(RunAborted, aborted.append)
        crash = RuntimeError("backend commit fault")

        def fail_commit(*_args: Any, **_kwargs: Any) -> None:
            raise crash

        monkeypatch.setattr(backend, "commit_job_settlement", fail_commit)

        with in_process_workers(runtime):
            with pytest.raises(RuntimeError) as caught:
                runtime.execute(ExecutionOptions(install_signals=False))

        assert caught.value is crash
        assert len(aborted) == 1
        assert not runtime.in_flight
        assert runtime.config.resources["__workers__"].used == 0.0
        snap = backend.load_consistent_snapshot()
        assert [row["job_uid"] for row in snap["queue_jobs"] if row["status"] == "running"] == [
            "work::boom"
        ]
        runtime.close()

    def test_default_runtime_aborted_observer_error_does_not_block_authorization_clear(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config, backend, tasks = _make_runtime_config(max_workers=1)
        events = EngineEventBus()
        observer_err = ValueError("aborted observer boom")
        observer_called: list[bool] = []

        def throwing_aborted_observer(_ev: RunAborted) -> None:
            observer_called.append(True)
            raise observer_err

        # 在 AuthorizationCoordinator.bind_events 之前注册异常观察者，验证绝不短路核心清理
        events.subscribe(RunAborted, throwing_aborted_observer)
        runtime = EngineRuntime(config, events=events)
        tasks.register(Task("work", _simple_success_handler))
        runtime.store.enqueue_job(Job("work", "boom"))

        dummy_entry = InFlightJob(
            job_uid="dummy::pending",
            job_snapshot=Job("dummy", "pending").to_dict(),
            job=Job("dummy", "pending"),
            execution_id="active.1",
            run_id="active",
        )
        runtime.events.subscribe(
            JobSpawned,
            lambda _ev: runtime.authorization.defer_settlement(
                dummy_entry, ExecutionResult(success=True), state=None
            ),
        )
        crash = RuntimeError("backend commit fault")
        monkeypatch.setattr(
            backend,
            "commit_job_settlement",
            lambda *_a, **_kw: (_ for _ in ()).throw(crash),
        )

        with in_process_workers(runtime):
            with pytest.raises(RuntimeError) as caught:
                runtime.execute(ExecutionOptions(install_signals=False))

        assert caught.value is crash
        assert observer_called == [True]
        assert not runtime.authorization.has_pending_authorization
        runtime.close()
