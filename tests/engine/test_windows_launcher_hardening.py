"""Windows 进程树句柄与启动路径加固的确定性单元测试。"""

from __future__ import annotations

import ctypes
import logging
import threading
import time
from typing import Any

import pytest

from tasklite.engine import launcher as launcher_mod
from tasklite.engine.launcher import (
    WindowsManagedWorkerHandle,
    WindowsProcessTreeAdapter,
    _win_os_error,
)
from tasklite.utils.ipc import WorkerPipeReceiver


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


def test_win_os_error_uses_winerror_when_available(monkeypatch: pytest.MonkeyPatch) -> None:
    """存在 ctypes.WinError 时须以真实 Win32 错误码构造异常，避免错误码落入 POSIX errno。"""
    captured: list[tuple[int, str]] = []

    def _fake_format_error(code: int) -> str:
        return f"Access denied ({code})"

    def _fake_win_error(code: int, descr: str) -> OSError:
        captured.append((code, descr))
        err = PermissionError(descr)
        err.winerror = code  # type: ignore[attr-defined]
        return err

    monkeypatch.setattr(ctypes, "FormatError", _fake_format_error, raising=False)
    monkeypatch.setattr(ctypes, "WinError", _fake_win_error, raising=False)

    exc = _win_os_error("OpenProcess", 5)
    assert isinstance(exc, PermissionError)
    assert getattr(exc, "winerror", None) == 5
    assert "OpenProcess failed: Access denied (5)" in str(exc)
    assert captured == [(5, "OpenProcess failed: Access denied (5)")]


def test_win_os_error_fallback_without_winerror(monkeypatch: pytest.MonkeyPatch) -> None:
    """非 Windows 回退分支不得将 Win32 错误码写入 POSIX errno 槽位。"""
    monkeypatch.delattr(ctypes, "WinError", raising=False)
    monkeypatch.delattr(ctypes, "FormatError", raising=False)

    exc = _win_os_error("CreateJobObjectW", 5)
    assert isinstance(exc, OSError)
    assert exc.errno is None
    assert "CreateJobObjectW failed: error 5" in str(exc)


def test_windows_handle_logs_warning_when_terminate_or_close_returns_zero(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """TerminateJobObject 与 CloseHandle 返回 0 时必须记录 warning 日志并附带错误码。"""
    error_codes = iter([5, 6])
    monkeypatch.setattr(launcher_mod, "_win_get_last_error", lambda: next(error_codes))

    class _FailingBoolKernel:
        def TerminateJobObject(self, h_job: int, code: int) -> int:
            return 0

        def CloseHandle(self, h_job: int) -> int:
            return 0

    handle = WindowsManagedWorkerHandle(_FakePopen(pid=4321), [303], _FailingBoolKernel())  # type: ignore[arg-type]
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        handle.kill_tree()
        handle.close()

    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any("TerminateJobObject returned 0" in msg and "winerror=5" in msg for msg in warnings)
    assert any("CloseHandle(hJob) returned 0" in msg and "winerror=6" in msg for msg in warnings)


def test_windows_job_object_sets_kill_on_close_and_die_on_unhandled_exception() -> None:
    """Job Object LimitFlags 必须同时启用 KILL_ON_JOB_CLOSE 与 DIE_ON_UNHANDLED_EXCEPTION，且禁用 BREAKAWAY。"""
    captured_flags: list[int] = []

    class _FakeBasicLimit(ctypes.Structure):
        _fields_ = [("LimitFlags", ctypes.c_uint32)]

    class _FakeExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", _FakeBasicLimit)]

    class _FakeKernel:
        def CreateJobObjectW(self, sec: Any, name: Any) -> int:
            return 777

        def SetInformationJobObject(self, h_job: int, info_class: int, ptr: Any, size: int) -> int:
            assert h_job == 777
            assert info_class == 9
            assert size == ctypes.sizeof(_FakeExtendedLimit)
            # ptr 由 ctypes.byref(info) 传入，可通过 _obj 读取底层结构体字段
            captured_flags.append(int(ptr._obj.BasicLimitInformation.LimitFlags))
            return 1

        def CloseHandle(self, h_job: int) -> int:
            return 1

    h_job = WindowsProcessTreeAdapter._create_kill_on_close_job(_FakeKernel(), _FakeExtendedLimit)
    assert h_job == 777
    assert captured_flags == [0x2000 | 0x0400]
    assert (captured_flags[0] & 0x0800) == 0  # 严禁 JOB_OBJECT_LIMIT_BREAKAWAY_OK
    assert (captured_flags[0] & 0x1000) == 0  # 严禁 JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK


@pytest.mark.parametrize("winerror_code", [109, 232, 233])
@pytest.mark.parametrize("stage", ["poll", "recv_bytes"])
def test_worker_pipe_receiver_treats_windows_pipe_eof_errors_as_clean_eof(
    winerror_code: int,
    stage: str,
) -> None:
    """Windows 管道断开错误码 109/232/233 在 poll 或 recv_bytes 阶段均收敛为正常 EOF。"""

    def _make_win_os_error() -> OSError:
        err: OSError = BrokenPipeError(f"pipe closed (winerror={winerror_code})") if winerror_code == 109 else OSError(f"pipe closed (winerror={winerror_code})")
        err.winerror = winerror_code  # type: ignore[attr-defined]
        return err

    class _FakePipeConn:
        def send_bytes(self, buf: bytes, /) -> None:
            raise NotImplementedError

        def poll(self, timeout: float, /) -> bool:
            if stage == "poll":
                raise _make_win_os_error()
            return True

        def recv_bytes(self) -> bytes:
            raise _make_win_os_error()

        def close(self) -> None:
            pass

    receiver = WorkerPipeReceiver(
        _FakePipeConn(),
        job_uid="job::win-eof",
        execution_id="exec-win-eof",
    )
    try:
        items = receiver.drain_to_eof(timeout=2.0)
        assert items == []
        assert receiver.eof is True
    finally:
        receiver.close(timeout=2.0)


def test_worker_pipe_receiver_propagates_non_eof_windows_os_error() -> None:
    """非 EOF 类的 Windows OSError 必须作为异常向调用方暴露，不得被静默吞掉。"""

    class _FakeErrorPipeConn:
        def send_bytes(self, buf: bytes, /) -> None:
            raise NotImplementedError

        def poll(self, timeout: float, /) -> bool:
            return True

        def recv_bytes(self) -> bytes:
            err = OSError("access denied")
            err.winerror = 5  # type: ignore[attr-defined]
            raise err

        def close(self) -> None:
            pass

    receiver = WorkerPipeReceiver(
        _FakeErrorPipeConn(),
        job_uid="job::win-err",
        execution_id="exec-win-err",
    )
    try:
        items = receiver.drain_to_eof(timeout=2.0)
        assert len(items) == 1
        assert isinstance(items[0], OSError)
        assert getattr(items[0], "winerror", None) == 5
    finally:
        receiver.close(timeout=2.0)
