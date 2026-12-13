"""Windows 进程树句柄与启动路径加固的确定性单元测试。"""

from __future__ import annotations

import threading
import time

from tasklite.engine.launcher import WindowsManagedWorkerHandle


class _FakePopen:
    def __init__(self, pid: int = 9001, returncode: int | None = None) -> None:
        self.pid = pid
        self.returncode = returncode

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        if self.returncode is None:
            self.returncode = 1
        return self.returncode

    def kill(self) -> None:
        self.returncode = 1


def test_windows_handle_kill_tree_after_close_does_not_terminate_closed_handle() -> None:
    """句柄关闭后再调用 kill_tree 不得对已释放的 Job 句柄调用 TerminateJobObject。"""
    events: list[tuple[str, int]] = []

    class _FakeKernel:
        def TerminateJobObject(self, h_job: int, code: int) -> int:
            events.append(("terminate", h_job))
            return 1

        def CloseHandle(self, h_job: int) -> int:
            events.append(("close", h_job))
            return 1

    handle = WindowsManagedWorkerHandle(_FakePopen(), [101, 202], _FakeKernel())  # type: ignore[arg-type]
    handle.close()
    handle.kill_tree()

    assert handle.is_closed is True
    assert handle.was_force_killed is True
    assert events == [("close", 101), ("close", 202)]


def test_windows_handle_kill_tree_serializes_terminate_against_concurrent_close() -> None:
    """并发调用 kill_tree 与 close 时，CloseHandle 必须严格晚于正在进行的 TerminateJobObject。"""
    events: list[tuple[str, int]] = []
    events_lock = threading.Lock()
    entered_terminate = threading.Event()
    allow_terminate_finish = threading.Event()
    close_started = threading.Event()
    close_finished = threading.Event()

    class _FakeKernel:
        def TerminateJobObject(self, h_job: int, code: int) -> int:
            with events_lock:
                events.append(("terminate_start", h_job))
            if h_job == 101:
                entered_terminate.set()
                assert allow_terminate_finish.wait(timeout=5.0)
            with events_lock:
                events.append(("terminate_end", h_job))
            return 1

        def CloseHandle(self, h_job: int) -> int:
            with events_lock:
                events.append(("close", h_job))
            return 1

    handle = WindowsManagedWorkerHandle(_FakePopen(), [101, 202], _FakeKernel())  # type: ignore[arg-type]

    def _run_kill() -> None:
        handle.kill_tree()

    def _run_close() -> None:
        close_started.set()
        handle.close()
        close_finished.set()

    kill_thread = threading.Thread(target=_run_kill)
    kill_thread.start()
    assert entered_terminate.wait(timeout=5.0)

    close_thread = threading.Thread(target=_run_close)
    close_thread.start()
    assert close_started.wait(timeout=5.0)
    # 给予 close 线程时间尝试抢锁，验证其不会提前执行 CloseHandle
    time.sleep(0.03)
    assert not close_finished.is_set()
    with events_lock:
        assert all(kind != "close" for kind, _ in events)

    allow_terminate_finish.set()
    kill_thread.join(timeout=5.0)
    close_thread.join(timeout=5.0)
    assert not kill_thread.is_alive()
    assert not close_thread.is_alive()

    assert events == [
        ("terminate_start", 101),
        ("terminate_end", 101),
        ("terminate_start", 202),
        ("terminate_end", 202),
        ("close", 101),
        ("close", 202),
    ]
