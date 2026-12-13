"""ExecutionChannel 超时收割顺序与强杀终止注解的确定性单元测试。"""

from __future__ import annotations

import threading
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

from tasklite.engine.channel import ExecutionChannel, WorkerLaunchSpec
from tasklite.engine.launcher import (
    PreparedWorker,
    WorkerLauncher,
    _WorkerLaunchCancelled,
)
from tasklite.engine.types import JobHandle
from tasklite.models.context import JobContext
from tasklite.models.job import Job
from tasklite.models.result import TaskResult
from tasklite.utils.ipc import (
    WorkerPipeSender,
    create_worker_pipe,
    create_worker_reply_pipe,
)

_EXECUTION_ID = "abcdef01abcdef01abcdef01abcdef01.1"


class _RecordingWorkerHandle:
    """记录生命周期调用顺序的受控进程句柄。"""

    def __init__(
        self,
        *,
        pipe_sender: WorkerPipeSender | None = None,
        reply_receiver: Any = None,
        alive: bool = True,
        die_on_kill: bool = True,
        die_on_join_after_kill: bool = False,
    ) -> None:
        self._pipe_sender = pipe_sender
        self._reply_receiver = reply_receiver
        self._alive = alive
        self._die_on_kill = die_on_kill
        self._die_on_join_after_kill = die_on_join_after_kill
        self._exitcode: int | None = None
        self._was_force_killed = False
        self._closed = False
        self.calls: list[tuple[str, Any]] = []
        self.kill_tree_count = 0

    def _close_pipes(self) -> None:
        if self._pipe_sender is not None:
            try:
                self._pipe_sender.close()
            except OSError:
                pass
            self._pipe_sender = None
        if self._reply_receiver is not None:
            try:
                self._reply_receiver.close()
            except OSError:
                pass
            self._reply_receiver = None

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
        self.calls.append(("kill_tree", None))
        self.kill_tree_count += 1
        self._was_force_killed = True
        if self._die_on_kill:
            self._alive = False
            self._exitcode = -9
            self._close_pipes()

    def join(self, timeout: float | None = None) -> None:
        self.calls.append(("join", timeout))
        if self._was_force_killed and self._die_on_join_after_kill:
            self._alive = False
            self._exitcode = -9
        if not self._alive:
            self._close_pipes()

    def close(self) -> None:
        self.calls.append(("close", None))
        self._closed = True
        self._alive = False
        self._close_pipes()


class _RecordingLauncher(WorkerLauncher):
    """仅用于注入 _RecordingWorkerHandle 的最小 WorkerLauncher 实现。"""

    def __init__(
        self,
        *,
        die_on_kill: bool = True,
        die_on_join_after_kill: bool = False,
    ) -> None:
        self._die_on_kill = die_on_kill
        self._die_on_join_after_kill = die_on_join_after_kill
        self.handles: list[_RecordingWorkerHandle] = []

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
        handle = _RecordingWorkerHandle(
            pipe_sender=sender,
            reply_receiver=reply_receiver,
            alive=True,
            die_on_kill=self._die_on_kill,
            die_on_join_after_kill=self._die_on_join_after_kill,
        )
        self.handles.append(handle)

        return PreparedWorker(
            handle=handle,
            receiver=receiver,
            reply_sender=reply_sender,
            on_release=lambda: None,
        )


def _make_timeout_spec(job: Job) -> WorkerLaunchSpec:
    return WorkerLaunchSpec(
        handler=lambda j, c: TaskResult.success(),
        job=job,
        job_context=JobContext._create(job, {}),
        execution_id=_EXECUTION_ID,
        timeout_seconds=-1.0,
    )


class TestTimeoutReapNoPreJoin:
    """超时收割应直接走统一终止链，不再前置 500ms join 或重复强杀。"""

    def test_timeout_skips_half_second_pre_join_and_kills_once(self) -> None:
        job = Job("timeout_task", "hang")
        launcher = _RecordingLauncher(die_on_kill=True)
        channel = ExecutionChannel(launcher=launcher)
        try:
            prepared = channel.prepare_spawn(_make_timeout_spec(job))
            handle = channel.release_spawn(prepared)

            completed = channel.reap_completed([handle])
            assert len(completed) == 1
            reaped_handle, result = completed[0]
            assert reaped_handle is handle
            assert result.success is False
            assert result.annotations["timed_out"] is True
            assert "timed out" in (result.message or "")

            worker_handle = launcher.handles[0]
            assert worker_handle.kill_tree_count == 1
            assert worker_handle.calls[0] == ("kill_tree", None)
            assert ("join", 0.5) not in worker_handle.calls
            assert worker_handle.calls[-1] == ("close", None)
            assert not channel.has_active_workers
        finally:
            channel.close()

    def test_timeout_async_exit_during_join_still_kills_once(self) -> None:
        """强杀后进程在 join 期间才退出时，仍仅触发一次 kill_tree。"""
        job = Job("timeout_task", "async_exit")
        launcher = _RecordingLauncher(die_on_kill=False, die_on_join_after_kill=True)
        channel = ExecutionChannel(launcher=launcher)
        try:
            prepared = channel.prepare_spawn(_make_timeout_spec(job))
            handle = channel.release_spawn(prepared)

            completed = channel.reap_completed([handle])
            assert len(completed) == 1
            result = completed[0][1]
            assert result.success is False
            assert result.annotations["timed_out"] is True

            worker_handle = launcher.handles[0]
            assert worker_handle.kill_tree_count == 1
            assert worker_handle.calls[0] == ("kill_tree", None)
            assert worker_handle.calls[1] == ("join", ExecutionChannel._JOIN_REAP_TIMEOUT)
            assert ("join", 0.5) not in worker_handle.calls
            assert worker_handle.calls[-1] == ("close", None)
        finally:
            channel.close()


class TestForceKilledAnnotationsParity:
    """跨平台强杀结果应统一写入 terminated 标记，并与外部信号终止区分。"""

    @staticmethod
    def _dummy_handle() -> JobHandle:
        return JobHandle(
            job_uid="parity_task::item",
            process=SimpleNamespace(exitcode=None),
            timeout_at_monotonic=1.0,
            timeout_seconds=5.0,
            job=Job("parity_task", "item"),
        )

    @staticmethod
    def _expected_sig9_name() -> str:
        import signal

        try:
            return signal.Signals(9).name
        except ValueError:
            return "SIGNO9"

    def test_posix_force_kill_sets_both_signal_and_terminated(self) -> None:
        result = ExecutionChannel._build_terminal_failure(
            SimpleNamespace(exitcode=-9, was_force_killed=True),
            self._dummy_handle(),
            is_timeout=False,
        )
        assert result.success is False
        assert result.annotations["signal"] == self._expected_sig9_name()
        assert result.annotations["terminated"] is True
        assert result.annotations["exitcode"] == -9

    def test_external_posix_signal_does_not_set_terminated(self) -> None:
        result = ExecutionChannel._build_terminal_failure(
            SimpleNamespace(exitcode=-9, was_force_killed=False),
            self._dummy_handle(),
            is_timeout=False,
        )
        assert result.success is False
        assert result.annotations["signal"] == self._expected_sig9_name()
        assert "terminated" not in result.annotations
        assert result.annotations["exitcode"] == -9

    def test_windows_force_kill_sets_terminated_without_signal(self) -> None:
        result = ExecutionChannel._build_terminal_failure(
            SimpleNamespace(exitcode=1, was_force_killed=True),
            self._dummy_handle(),
            is_timeout=False,
        )
        assert result.success is False
        assert result.annotations["terminated"] is True
        assert "signal" not in result.annotations
        assert result.annotations["exitcode"] == 1
