"""执行通道两阶段批量回收、lingering 软上限背压与通道级健康监视测试。"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from tasklite.backend import MemoryBackend
from tasklite.engine.admission import TriggerRegistry
from tasklite.engine.channel import ExecutionChannel, WorkerLaunchSpec
from tasklite.engine.config import RunConfig
from tasklite.engine.governor import DeadlockGovernor
from tasklite.engine.launcher import (
    PreparedWorker,
    SubprocessWorkerLauncher,
    WorkerLauncher,
    _WorkerLaunchCancelled,
)
from tasklite.engine.resource import CapacityLimiter, ResourceManager
from tasklite.engine.runtime import EngineRuntime
from tasklite.engine.types import ExecutionOptions, StopMode
from tasklite.engine.wait import (
    LINGERING_RECHECK_SECONDS,
    LoopFacts,
    decide_wait,
)
from tasklite.models.context import JobContext
from tasklite.models.job import WORKER_RESOURCE, Job
from tasklite.models.result import TaskResult
from tasklite.models.state import job_uid_from_snapshot
from tasklite.models.task import Task, TaskRegistry
from tasklite.utils.ipc import (
    WorkerPipeSender,
    create_worker_pipe,
    create_worker_reply_pipe,
)


def _dummy_handler(job: Job, ctx: JobContext) -> TaskResult:
    return TaskResult.success(metadata={"uid": job.uid})


class _StuckWorkerHandle:
    """模拟强杀后仍拒绝退出的进程句柄，用于验证两阶段批量回收与超时上限。"""

    def __init__(
        self,
        name: str,
        events: list[tuple[str, str, Any]],
        *,
        alive: bool = True,
    ) -> None:
        self.name = name
        self._events = events
        self._alive = alive
        self._closed = False
        self._was_force_killed = False
        self.join_timeouts: list[float | None] = []
        self.kill_count = 0
        self.close_count = 0

    @property
    def pid(self) -> int | None:
        return None

    @property
    def exitcode(self) -> int | None:
        return None if self._alive else 0

    @property
    def was_force_killed(self) -> bool:
        return self._was_force_killed

    @property
    def is_closed(self) -> bool:
        return self._closed

    def is_alive(self) -> bool:
        return self._alive and not self._closed

    def kill_tree(self) -> None:
        self.kill_count += 1
        self._was_force_killed = True
        self._events.append(("kill_tree", self.name, None))

    def join(self, timeout: float | None = None) -> None:
        self.join_timeouts.append(timeout)
        self._events.append(("join", self.name, timeout))
        if self._alive and timeout is not None and timeout > 0:
            time.sleep(timeout)

    def close(self) -> None:
        self.close_count += 1
        self._closed = True
        self._alive = False
        self._events.append(("close", self.name, None))


class _SlowCloseReceiver:
    """模拟写端卡住时 close(timeout) 耗尽传入超时的接收端替身。"""

    def __init__(self, name: str, events: list[tuple[str, str, Any]]) -> None:
        self.name = name
        self._events = events
        self.close_timeouts: list[float] = []
        self._closed = False

    @property
    def eof(self) -> bool:
        return False

    def take_messages(self) -> list[Any]:
        return []

    def drain_to_eof(self, timeout: float = 5.0) -> list[Any]:
        return []

    def close(self, timeout: float = 3.0) -> None:
        self.close_timeouts.append(timeout)
        self._events.append(("receiver_close", self.name, timeout))
        self._closed = True
        if timeout > 0:
            time.sleep(timeout)


class _StuckLauncher(WorkerLauncher):
    """为每个作业注入卡死进程句柄与慢关闭接收端的测试启动器。"""

    def __init__(
        self,
        events: list[tuple[str, str, Any]],
        *,
        use_slow_receiver: bool = True,
    ) -> None:
        self._events = events
        self._use_slow_receiver = use_slow_receiver
        self.handles: list[_StuckWorkerHandle] = []
        self.receivers: list[Any] = []

    def prepare(
        self,
        spec: WorkerLaunchSpec,
        *,
        on_message: Callable[[], None] | None,
        cancel_event: threading.Event,
    ) -> PreparedWorker:
        if cancel_event.is_set():
            raise _WorkerLaunchCancelled("cancelled before prepare")
        handle = _StuckWorkerHandle(spec.job.uid, self._events, alive=True)
        self.handles.append(handle)
        if self._use_slow_receiver:
            receiver: Any = _SlowCloseReceiver(spec.job.uid, self._events)
            reply_sender: Any = None
        else:
            receiver, sender = create_worker_pipe(
                job_uid=spec.job.uid,
                execution_id=spec.execution_id,
                run_id=spec.run_id or None,
                attempt_no=spec.attempt_no,
                on_message=on_message,
            )
            sender.close()
            _, reply_sender = create_worker_reply_pipe(
                job_uid=spec.job.uid,
                execution_id=spec.execution_id,
                run_id=spec.run_id or None,
                attempt_no=spec.attempt_no,
            )
        self.receivers.append(receiver)
        return PreparedWorker(
            handle=handle,
            receiver=receiver,
            reply_sender=reply_sender,
            on_release=lambda: None,
        )


class _ControllableLingeringHandle:
    """可由测试精确控制结果发送后仍存活、再手动退出的进程句柄。"""

    def __init__(
        self,
        job_uid: str,
        pipe_sender: WorkerPipeSender,
        reply_receiver: Any,
    ) -> None:
        self.job_uid = job_uid
        self._pipe_sender = pipe_sender
        self._reply_receiver = reply_receiver
        self._alive = True
        self._closed = False
        self._exitcode: int | None = None
        self._was_force_killed = False

    def send_success_and_linger(self) -> None:
        self._pipe_sender.send_result(
            {
                "status": "success",
                "message": None,
                "metadata": {"uid": self.job_uid},
                "spawned_jobs": [],
                "cursor_updates": {},
            }
        )

    def mark_exited(self) -> None:
        self._alive = False
        self._exitcode = 0
        self._close_pipes()

    def _close_pipes(self) -> None:
        try:
            self._pipe_sender.close()
        except OSError:
            pass
        try:
            self._reply_receiver.close()
        except OSError:
            pass

    @property
    def pid(self) -> int | None:
        return None

    @property
    def exitcode(self) -> int | None:
        return self._exitcode

    @property
    def was_force_killed(self) -> bool:
        return self._was_force_killed

    @property
    def is_closed(self) -> bool:
        return self._closed

    def is_alive(self) -> bool:
        return self._alive and not self._closed

    def kill_tree(self) -> None:
        self._was_force_killed = True
        self._alive = False
        self._exitcode = -9
        self._close_pipes()

    def join(self, timeout: float | None = None) -> None:
        if not self._alive:
            self._close_pipes()

    def close(self) -> None:
        self._closed = True
        self._alive = False
        self._close_pipes()


class _ControllableLingeringLauncher(WorkerLauncher):
    """每次放行后自动发送成功结果但保持进程存活（进入 lingering）的启动器。"""

    def __init__(self, *, linger_uids: set[str]) -> None:
        self._linger_uids = linger_uids
        self.handles_by_uid: dict[str, _ControllableLingeringHandle] = {}
        self.spawned_uids: list[str] = []
        self.spawned_event = threading.Event()

    def prepare(
        self,
        spec: WorkerLaunchSpec,
        *,
        on_message: Callable[[], None] | None,
        cancel_event: threading.Event,
    ) -> PreparedWorker:
        if cancel_event.is_set():
            raise _WorkerLaunchCancelled("cancelled before prepare")
        receiver, sender = create_worker_pipe(
            job_uid=spec.job.uid,
            execution_id=spec.execution_id,
            run_id=spec.run_id or None,
            attempt_no=spec.attempt_no,
            on_message=on_message,
        )
        reply_receiver, reply_sender = create_worker_reply_pipe(
            job_uid=spec.job.uid,
            execution_id=spec.execution_id,
            run_id=spec.run_id or None,
            attempt_no=spec.attempt_no,
        )
        handle = _ControllableLingeringHandle(spec.job.uid, sender, reply_receiver)

        def _on_release() -> None:
            self.handles_by_uid[spec.job.uid] = handle
            self.spawned_uids.append(spec.job.uid)
            handle.send_success_and_linger()
            if spec.job.uid not in self._linger_uids:
                handle.mark_exited()
            self.spawned_event.set()

        return PreparedWorker(
            handle=handle,
            receiver=receiver,
            reply_sender=reply_sender,
            on_release=_on_release,
        )


def _make_spec(job: Job, idx: int) -> WorkerLaunchSpec:
    return WorkerLaunchSpec(
        handler=_dummy_handler,
        job=job,
        job_context=JobContext._create(job, {}),
        execution_id=f"0123456789abcdef0123456789abcdef.{idx}",
        timeout_seconds=30.0,
    )


def _build_runtime(
    launcher: WorkerLauncher,
    *,
    lingering_soft_limit: int,
    base_dir: Path,
    max_workers: int = 4,
) -> tuple[EngineRuntime, ExecutionChannel]:
    tasks = TaskRegistry()
    tasks.register(Task("work", _dummy_handler))
    resources = ResourceManager(tasks=tasks)
    resources[WORKER_RESOURCE] = CapacityLimiter(WORKER_RESOURCE, capacity=float(max_workers))
    channel = ExecutionChannel(
        launcher=launcher,
        lingering_soft_limit=lingering_soft_limit,
    )
    backend = MemoryBackend()._open(base_dir)
    config = RunConfig.resolve(
        backend=backend,
        resources=resources,
        tasks=tasks,
        channel=channel,
        governor=DeadlockGovernor(),
        trigger_registry=TriggerRegistry(),
    )
    runtime = EngineRuntime(config=config)
    return runtime, channel


class TestBatchCleanupInFlight:
    """两阶段批量回收：先并发发 kill_tree，再在共享 deadline 内统一 join 与关管道。"""

    def test_cleanup_in_flight_two_phase_parallel_and_shared_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[tuple[str, str, Any]] = []
        launcher = _StuckLauncher(events, use_slow_receiver=True)
        channel = ExecutionChannel(launcher=launcher)
        monkeypatch.setattr(channel, "_JOIN_REAP_TIMEOUT", 0.25)

        try:
            handles = []
            # 创建 5 个在途会话 + 1 个 lingering 会话，共计 6 个卡死会话
            for i in range(6):
                job = Job("stuck", f"item-{i}")
                prepared = channel.prepare_spawn(_make_spec(job, i + 1))
                handles.append(channel.release_spawn(prepared))

            lingering_session = channel._find_session(handles[0])
            assert lingering_session is not None
            channel._transition_to_lingering(lingering_session)
            in_flight_handles = handles[1:]

            t0 = time.monotonic()
            channel.cleanup_in_flight(in_flight_handles, receiver_timeout=0.25)
            elapsed = time.monotonic() - t0

            # 1. 第一阶段：全部 6 个进程的 kill_tree 必须先于任何 join 发生
            kill_indices = [i for i, e in enumerate(events) if e[0] == "kill_tree"]
            join_indices = [i for i, e in enumerate(events) if e[0] == "join"]
            assert len(kill_indices) == 6
            assert join_indices, "expected at least one join call"
            assert max(kill_indices) < min(join_indices)

            # 2. 第二阶段：共享 deadline，总耗时远小于串行 6 * (0.25 + 0.25) = 3.0s
            assert elapsed < 1.2, f"batch cleanup took too long: {elapsed:.3f}s"

            # 3. 全部进程句柄与接收端均已关闭，透传 receiver_timeout 在共享预算内收口
            for h in launcher.handles:
                assert h.kill_count == 1
                assert h.close_count == 1
                assert h.is_closed
            for r in launcher.receivers:
                assert len(r.close_timeouts) == 1
                assert r.close_timeouts[0] <= 0.26
            assert not channel.has_active_workers
        finally:
            channel.close()


class TestWaitForLingeringWorkersTimeout:
    """wait_for_lingering_workers 总 deadline 耗尽后不再叠加第二轮完整 join。"""

    def test_wait_for_lingering_does_not_stack_second_full_join(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[tuple[str, str, Any]] = []
        launcher = _StuckLauncher(events, use_slow_receiver=False)
        channel = ExecutionChannel(launcher=launcher)
        monkeypatch.setattr(channel, "_JOIN_REAP_TIMEOUT", 0.25)
        monkeypatch.setattr(channel, "_LINGERING_TIMEOUT_JOIN_GRACE", 0.05)

        try:
            for i in range(3):
                job = Job("linger", f"item-{i}")
                prepared = channel.prepare_spawn(_make_spec(job, i + 1))
                handle = channel.release_spawn(prepared)
                session = channel._find_session(handle)
                assert session is not None
                channel._transition_to_lingering(session)

            assert channel.lingering_count == 3

            t0 = time.monotonic()
            channel.wait_for_lingering_workers()
            elapsed = time.monotonic() - t0

            # 串行或双轮会达到 0.75s~1.5s；共享总 deadline + 短收尾应远快于 0.6s
            assert elapsed < 0.65, f"wait_for_lingering_workers took too long: {elapsed:.3f}s"
            for h in launcher.handles:
                assert h.kill_count == 1
                assert h.close_count == 1
                assert h.is_closed
                # 绝不能出现以完整 _JOIN_REAP_TIMEOUT 发起的第二轮单次 join
                assert all(
                    (t is None or t < 0.2) for t in h.join_timeouts
                ), f"unexpected full join timeout: {h.join_timeouts}"
            assert channel.lingering_count == 0
            assert not channel.has_active_workers
        finally:
            channel.close()


class TestLingeringSoftLimitBackpressure:
    """lingering 达到软上限时暂停派发、不误判死锁，并可恢复派发或正常 stop()。"""

    def test_is_lingering_backpressured_is_pure_read_only(self) -> None:
        launcher = _ControllableLingeringLauncher(linger_uids={"work::j1"})
        channel = ExecutionChannel(launcher=launcher, lingering_soft_limit=1)
        try:
            handle = channel.release_spawn(
                channel.prepare_spawn(_make_spec(Job("work", "j1"), 1))
            )
            session = channel._find_session(handle)
            assert session is not None
            channel._transition_to_lingering(session)
            assert channel.lingering_count == 1
            assert channel.is_lingering_backpressured is True

            # 进程退出但尚未显式回收时，只读属性不得产生回收副作用
            launcher.handles_by_uid["work::j1"].mark_exited()
            assert channel.lingering_count == 1
            assert channel.is_lingering_backpressured is True

            # 显式调用 reap_lingering_workers() 后完成回收并解除背压
            channel.reap_lingering_workers()
            assert channel.lingering_count == 0
            assert channel.is_lingering_backpressured is False
        finally:
            channel.close()

    def test_lingering_soft_limit_validation(self) -> None:
        with pytest.raises(TypeError):
            ExecutionChannel(lingering_soft_limit=True)
        with pytest.raises(TypeError):
            ExecutionChannel(lingering_soft_limit="2")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            ExecutionChannel(lingering_soft_limit=0)
        with pytest.raises(ValueError):
            ExecutionChannel(lingering_soft_limit=-3)

    def test_decide_wait_returns_bounded_recheck_on_lingering_backpressure(self) -> None:
        decision = decide_wait(
            LoopFacts(
                stop_mode=StopMode.NONE,
                has_in_flight=False,
                store_empty=False,
                dispatched=0,
                settled=0,
                lingering_backpressure=True,
            )
        )
        assert decision.should_wait is True
        assert decision.wait_time == LINGERING_RECHECK_SECONDS

    def test_backpressure_pauses_dispatch_without_deadlock_and_resumes_after_exit(
        self, tmp_path: Path
    ) -> None:
        launcher = _ControllableLingeringLauncher(linger_uids={"work::j1"})
        runtime, channel = _build_runtime(
            launcher, lingering_soft_limit=1, base_dir=tmp_path
        )
        try:
            runtime.store.enqueue_job(Job("work", "j1"))
            runtime.store.enqueue_job(Job("work", "j2"))
            runtime.prepare_run_state()

            # 第 1 步仅派发 j1（避免同拍把 j2 也派发出去）
            step1 = runtime.step(max_dispatch=1)
            assert step1.dispatched_count == 1
            assert launcher.spawned_uids == ["work::j1"]

            # 第 2 步收割 j1 的成功结果，j1 进入 lingering，触及软上限 1 -> 暂停派发 j2
            step2 = runtime.step()
            assert step2.settled_count == 1
            assert step2.dispatched_count == 0
            assert step2.deadlock_detected is False
            assert step2.should_terminate is False
            assert channel.lingering_count == 1
            assert channel.is_lingering_backpressured is True
            assert "work::j1" in runtime.state.successes
            assert launcher.spawned_uids == ["work::j1"]

            # 连续推进多拍：背压持续暂停派发，不触发死锁，且返回有界复查等待时间
            for _ in range(3):
                paused_step = runtime.step()
                assert paused_step.dispatched_count == 0
                assert paused_step.settled_count == 0
                assert paused_step.deadlock_detected is False
                assert paused_step.should_terminate is False
                assert paused_step.should_wait is True
                assert paused_step.wait_time == LINGERING_RECHECK_SECONDS
            assert launcher.spawned_uids == ["work::j1"]

            # 让 j1 进程退出 -> 下一拍自动回收 lingering 并恢复派发 j2
            launcher.handles_by_uid["work::j1"].mark_exited()
            resumed_step = runtime.step()
            assert channel.lingering_count == 0
            assert resumed_step.dispatched_count == 1
            assert launcher.spawned_uids == ["work::j1", "work::j2"]

            # 结算 j2，管线自然完成
            final_step = runtime.step()
            assert final_step.settled_count == 1
            assert "work::j2" in runtime.state.successes
            assert runtime.state.is_empty
        finally:
            runtime.close()

    def test_stop_succeeds_cleanly_while_backpressured(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        launcher = _ControllableLingeringLauncher(linger_uids={"work::j1"})
        runtime, channel = _build_runtime(
            launcher,
            lingering_soft_limit=1,
            base_dir=tmp_path,
            max_workers=1,
        )
        monkeypatch.setattr(channel, "_JOIN_REAP_TIMEOUT", 0.2)
        monkeypatch.setattr(channel, "_LINGERING_TIMEOUT_JOIN_GRACE", 0.05)

        try:
            runtime.store.enqueue_job(Job("work", "j1"))
            runtime.store.enqueue_job(Job("work", "j2"))

            errors: list[BaseException] = []

            def _run() -> None:
                try:
                    runtime.execute(ExecutionOptions(install_signals=False))
                except BaseException as exc:
                    errors.append(exc)

            worker = threading.Thread(target=_run, daemon=True)
            worker.start()

            assert launcher.spawned_event.wait(timeout=3.0)
            # 等待 j1 完成结算并进入 lingering 背压状态
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if "work::j1" in runtime.state.successes and channel.lingering_count == 1:
                    break
                time.sleep(0.01)

            assert "work::j1" in runtime.state.successes
            assert channel.lingering_count == 1
            # 稍等片刻确认背压期间 j2 不会被派发
            time.sleep(0.15)
            assert launcher.spawned_uids == ["work::j1"]
            assert worker.is_alive()

            # 发起优雅停机：背压期间应立即唤醒并退出 run_loop，不死锁
            runtime.request_stop()
            worker.join(timeout=3.0)
            assert not worker.is_alive(), "run_loop deadlocked under lingering backpressure"
            assert not errors
            assert "work::j1" in runtime.state.successes
            assert "work::j2" not in runtime.state.failed
            assert any(
                job_uid_from_snapshot(j) == "work::j2"
                for j in runtime.state.queue
            )
            assert channel.lingering_count == 0
        finally:
            runtime.close()


class TestSharedChannelHealthThread:
    """单条通道级共享健康监视线程：懒启动、覆盖活跃与 lingering、关闭无泄漏。"""

    def test_single_shared_health_thread_for_multiple_workers_and_clean_close(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[tuple[str, str, Any]] = []
        launcher = _StuckLauncher(events, use_slow_receiver=False)
        channel = ExecutionChannel(launcher=launcher)
        monkeypatch.setattr(channel, "_JOIN_REAP_TIMEOUT", 0.1)
        channel_thread_name = f"tasklite-channel-health-{id(channel):x}"
        try:
            # 1. 懒启动：放行首个 worker 前不创建健康监视线程
            assert all(t.name != channel_thread_name for t in threading.enumerate())

            # 2. 并发放行 5 个活跃 worker，并将其中 1 个转入 lingering
            handles = []
            for i in range(5):
                job = Job("health", f"w-{i}")
                prepared = channel.prepare_spawn(_make_spec(job, i + 1))
                handles.append(channel.release_spawn(prepared))
            linger_session = channel._find_session(handles[0])
            assert linger_session is not None
            channel._transition_to_lingering(linger_session)

            alive_threads = [t for t in threading.enumerate() if t.is_alive()]
            per_worker_health = [
                t for t in alive_threads if t.name.startswith("tasklite-worker-health-")
            ]
            channel_health = [
                t for t in alive_threads if t.name == channel_thread_name
            ]
            assert per_worker_health == []
            assert len(channel_health) == 1
            health_thread = channel_health[0]
            assert health_thread.is_alive()

            # 3. close() 后共享健康线程干净停止并 join 退出，无线程泄漏
            channel.close()
            assert not health_thread.is_alive()
            assert all(
                t.name != channel_thread_name
                for t in threading.enumerate()
                if t.is_alive()
            )
        finally:
            channel.close()

    def test_shared_health_thread_probes_active_and_lingering_and_wakes_loop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        events: list[tuple[str, str, Any]] = []
        launcher = _StuckLauncher(events, use_slow_receiver=False)
        channel = ExecutionChannel(launcher=launcher)
        monkeypatch.setattr(channel, "_JOIN_REAP_TIMEOUT", 0.1)
        wakeup_count = 0
        wakeup_event = threading.Event()

        def _on_wakeup() -> None:
            nonlocal wakeup_count
            wakeup_count += 1
            wakeup_event.set()

        try:
            active_handle = channel.release_spawn(
                channel.prepare_spawn(_make_spec(Job("health", "active-1"), 1))
            )
            lingering_handle = channel.release_spawn(
                channel.prepare_spawn(_make_spec(Job("health", "linger-1"), 2))
            )
            lingering_session = channel._find_session(lingering_handle)
            assert lingering_session is not None
            channel._transition_to_lingering(lingering_session)

            # 等待测试桩关闭写端产生的初始 EOF 通知落稳后再绑定唤醒回调
            time.sleep(0.05)
            channel.set_wakeup_callback(_on_wakeup)

            # 确认活跃状态下不会误唤醒
            time.sleep(0.12)
            assert wakeup_count == 0

            # 1. 活跃会话进程退出 -> 共享健康线程探测并触发唤醒
            launcher.handles[0]._alive = False
            assert wakeup_event.wait(timeout=1.0), "active worker exit did not trigger wakeup"
            first_count = wakeup_count
            assert first_count >= 1
            assert active_handle is not None

            # 2. lingering 会话进程退出 -> 同样被共享健康线程探测并触发唤醒
            wakeup_event.clear()
            launcher.handles[1]._alive = False
            assert wakeup_event.wait(timeout=1.0), "lingering worker exit did not trigger wakeup"
            assert wakeup_count > first_count
        finally:
            channel.close()


class TestChannelCloseReleasesLauncher:
    """channel.close() 必须显式关闭底层 launcher，立即清理 POSIX 私有 socket 目录。"""

    def test_channel_close_removes_posix_socket_dir_immediately(self) -> None:
        launcher = SubprocessWorkerLauncher()
        channel = ExecutionChannel(launcher=launcher)
        try:
            sock_dir = launcher._ensure_posix_socket_dir()
            if os.name != "nt":
                assert sock_dir is not None
                assert os.path.isdir(sock_dir)
            else:
                assert sock_dir is None

            # 保留 launcher 与 channel 强引用，确认清理来自 channel.close() 而非 __del__
            channel.close()
            if sock_dir is not None:
                assert not os.path.exists(sock_dir)
            assert launcher._socket_dir is None

            # 幂等重复关闭不抛错
            channel.close()
        finally:
            channel.close()
