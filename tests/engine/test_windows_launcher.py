"""Windows 进程树句柄、Job Object 与启动路径的单元测试与真机集成测试。"""

from __future__ import annotations

import ctypes
import logging
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from tasklite.engine import _worker_bootstrap as bootstrap_mod
from tasklite.engine import launcher as launcher_mod
from tasklite.engine.launcher import (
    WindowsManagedWorkerHandle,
    WindowsProcessTreeAdapter,
    _resolve_worker_executable,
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


def test_resolve_worker_executable_bypasses_windows_venv_launcher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Windows venv 下应以 _base_executable 直启并注入 __PYVENV_LAUNCHER__。"""
    monkeypatch.setattr(launcher_mod.os, "name", "nt")
    monkeypatch.setattr(sys, "executable", "/venv/Scripts/python.exe")
    monkeypatch.setattr(sys, "_base_executable", "/python312/python.exe", raising=False)

    env: dict[str, str] = {}
    exe = _resolve_worker_executable(env)
    assert exe == "/python312/python.exe"
    assert env["__PYVENV_LAUNCHER__"] == "/venv/Scripts/python.exe"


def test_resolve_worker_executable_skips_non_venv_and_posix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Windows 非 venv（路径一致）或 POSIX 平台不应改写解释器或注入 __PYVENV_LAUNCHER__。"""
    monkeypatch.setattr(launcher_mod.os, "name", "nt")
    monkeypatch.setattr(sys, "executable", "/python312/python.exe")
    monkeypatch.setattr(sys, "_base_executable", "/python312/./python.exe", raising=False)
    env_same: dict[str, str] = {}
    assert _resolve_worker_executable(env_same) == "/python312/python.exe"
    assert "__PYVENV_LAUNCHER__" not in env_same

    monkeypatch.setattr(launcher_mod.os, "name", "posix")
    monkeypatch.setattr(sys, "executable", "/venv/bin/python")
    monkeypatch.setattr(sys, "_base_executable", "/usr/bin/python3", raising=False)
    env_posix: dict[str, str] = {}
    assert _resolve_worker_executable(env_posix) == "/venv/bin/python"
    assert "__PYVENV_LAUNCHER__" not in env_posix


def test_worker_bootstrap_pops_pyvenv_launcher_early(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """子进程引导早期必须从 os.environ 弹出 __PYVENV_LAUNCHER__，避免泄漏给孙进程。"""
    monkeypatch.setenv("__PYVENV_LAUNCHER__", "/venv/Scripts/python.exe")
    monkeypatch.delenv("TASKLITE_IPC_ADDR", raising=False)
    monkeypatch.delenv("TASKLITE_IPC_FAMILY", raising=False)
    monkeypatch.delenv("TASKLITE_IPC_AUTHKEY", raising=False)

    with pytest.raises(SystemExit) as exc_info:
        bootstrap_mod._bootstrap_main()

    assert exc_info.value.code == 2
    assert "__PYVENV_LAUNCHER__" not in os.environ


def test_windows_adapter_nested_job_fallback_logs_warning_and_attaches_both(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """当 worker_pid != proc.pid 命中嵌套 Job 兜底路径时，须记录 warning 并绑定双 Job。"""
    assigned: list[tuple[int, int]] = []
    next_job = iter([501, 502])

    class _FakeBasicLimit(ctypes.Structure):
        _fields_ = [("LimitFlags", ctypes.c_uint32)]

    class _FakeExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", _FakeBasicLimit)]

    class _FakeKernel:
        def OpenProcess(self, access: int, inherit: bool, pid: int) -> int:
            assert pid == 8888
            return 999

        def CreateJobObjectW(self, sec: Any, name: Any) -> int:
            return next(next_job)

        def SetInformationJobObject(self, h_job: int, info_class: int, ptr: Any, size: int) -> int:
            return 1

        def AssignProcessToJobObject(self, h_job: int, h_proc: int) -> int:
            assigned.append((h_job, h_proc))
            return 1

        def CloseHandle(self, handle: int) -> int:
            return 1

    class _FakePopenWithHandle(_FakePopen):
        _handle = 777

    adapter = WindowsProcessTreeAdapter(
        kernel=_FakeKernel(),
        extended_limit_cls=_FakeExtendedLimit,
    )
    proc = _FakePopenWithHandle(pid=1234)
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        handle = adapter.attach_and_wrap(proc, worker_pid=8888)  # type: ignore[arg-type]
    try:
        assert assigned == [(501, 999), (502, 777)]
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert any("worker_pid=8888" in msg and "proc.pid=1234" in msg for msg in warnings)
    finally:
        handle.close()


def test_windows_handle_join_polls_until_active_processes_reaches_zero(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """join() 须在主进程退出后按 0.05s 固定步长轮询 QueryInformationJobObject 直至 ActiveProcesses 归零。"""

    class _FakeBasicAccounting(ctypes.Structure):
        _fields_ = [("ActiveProcesses", ctypes.c_uint32)]

    # 模拟两个 Job：第 1 轮 (1, 1)，第 2 轮 (0, 1)，第 3 轮 (0, 0)
    per_job_counts = {
        101: iter([1, 0, 0]),
        202: iter([1, 1, 0]),
    }
    queried: list[tuple[int, int]] = []
    sleep_calls: list[float] = []
    monkeypatch.setattr(launcher_mod.time, "sleep", sleep_calls.append)

    class _FakeKernel:
        def QueryInformationJobObject(
            self,
            h_job: int,
            info_class: int,
            ptr: Any,
            size: int,
            ret_len: Any,
        ) -> int:
            assert size == ctypes.sizeof(_FakeBasicAccounting)
            assert ret_len is None
            queried.append((h_job, info_class))
            ptr._obj.ActiveProcesses = next(per_job_counts[h_job])
            return 1

        def CloseHandle(self, h_job: int) -> int:
            return 1

    handle = WindowsManagedWorkerHandle(
        _FakePopen(pid=5555),  # type: ignore[arg-type]
        [101, 202],
        _FakeKernel(),
        basic_accounting_cls=_FakeBasicAccounting,
    )
    try:
        with caplog.at_level(logging.WARNING, logger="tasklite"):
            handle.join(timeout=2.0)
        assert handle.exitcode == 1
        assert queried == [(101, 1), (202, 1), (101, 1), (202, 1), (101, 1), (202, 1)]
        assert sleep_calls == [0.05, 0.05]
        assert not [r for r in caplog.records if r.levelno == logging.WARNING]
    finally:
        handle.close()


def test_windows_handle_join_warns_and_returns_on_active_processes_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """若超时后 Job Object 仍有残留活跃进程，join() 须记录 warning 并有界返回，不得无限阻塞。"""

    class _FakeBasicAccounting(ctypes.Structure):
        _fields_ = [("ActiveProcesses", ctypes.c_uint32)]

    query_calls = 0

    class _FakeKernel:
        def QueryInformationJobObject(
            self,
            h_job: int,
            info_class: int,
            ptr: Any,
            size: int,
            ret_len: Any,
        ) -> int:
            nonlocal query_calls
            query_calls += 1
            ptr._obj.ActiveProcesses = 2
            return 1

        def CloseHandle(self, h_job: int) -> int:
            return 1

    handle = WindowsManagedWorkerHandle(
        _FakePopen(pid=6666),  # type: ignore[arg-type]
        [101],
        _FakeKernel(),
        basic_accounting_cls=_FakeBasicAccounting,
    )
    try:
        start = time.monotonic()
        with caplog.at_level(logging.WARNING, logger="tasklite"):
            handle.join(timeout=0.05)
        elapsed = time.monotonic() - start
        assert elapsed < 1.0
        assert query_calls >= 1
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert any("still has 2 active process" in msg and "pid=6666" in msg for msg in warnings)
    finally:
        handle.close()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows 真机 Job Object 集成测试")
def test_windows_real_job_kills_grandchild_and_drains_active_processes(
    tmp_path: Path,
) -> None:
    """Windows 真机：组长派生持锁孙进程后终止 Job，ActiveProcesses 归零且文件句柄立即释放。"""
    go_file = tmp_path / "go.flag"
    pid_file = tmp_path / "grandchild.pid"
    held_file = tmp_path / "held.lock"

    grandchild_code = (
        "import pathlib, sys, time; "
        "p = pathlib.Path(sys.argv[1]); "
        "f = p.open('wb'); "
        "f.write(b'held'); f.flush(); "
        "time.sleep(60)"
    )
    child_code = (
        "import pathlib, subprocess, sys, time; "
        "go, pid_f, held = map(pathlib.Path, sys.argv[1:4]); "
        "deadline = time.monotonic() + 10.0; "
        "exec('while not go.exists() and time.monotonic() < deadline: time.sleep(0.02)'); "
        f"gc = subprocess.Popen([sys.executable, '-c', {grandchild_code!r}, str(held)]); "
        "pid_f.write_text(str(gc.pid), encoding='utf-8'); "
        "time.sleep(0.05)"
    )

    adapter = WindowsProcessTreeAdapter()
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(go_file), str(pid_file), str(held_file)],
        **adapter.popen_kwargs(),
    )
    handle = adapter.attach_and_wrap(proc)
    assert isinstance(handle, WindowsManagedWorkerHandle)
    try:
        go_file.write_text("go", encoding="utf-8")
        deadline = time.monotonic() + 10.0
        while (not pid_file.exists() or not held_file.exists()) and time.monotonic() < deadline:
            time.sleep(0.02)
        assert pid_file.exists() and held_file.exists()

        handle.kill_tree()
        handle.join(timeout=5.0)

        grandchild_pid = int(pid_file.read_text(encoding="utf-8").strip())
        with handle._lock:
            assert handle._query_active_processes_locked() == 0

        # 确认孙进程已真正退出，且在 Windows 异步关闭内核句柄后文件可删除（存活孙进程会 sleep 60s）
        from tests.engine.test_subprocess_isolation import _is_pid_alive

        assert not _is_pid_alive(grandchild_pid)
        unlink_deadline = time.monotonic() + 2.0
        while True:
            try:
                held_file.unlink()
                break
            except PermissionError:
                if time.monotonic() >= unlink_deadline:
                    raise
                time.sleep(0.02)
        assert not held_file.exists()
    finally:
        handle.close()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows 真机 venv 跳板绕过集成测试")
def test_windows_real_venv_bypasses_launcher_trampoline(tmp_path: Path) -> None:
    """Windows 真机：真实 venv 下 _resolve_worker_executable 绕过跳板直启并保留虚拟环境前缀。"""
    venv_dir = tmp_path / "venv"
    subprocess.run(
        [sys.executable, "-m", "venv", "--without-pip", str(venv_dir)],
        check=True,
        timeout=30,
    )
    venv_python = venv_dir / "Scripts" / "python.exe"
    assert venv_python.exists()

    repo_root = str(Path(__file__).resolve().parents[2])
    probe_code = (
        "import json, os, subprocess, sys; "
        f"sys.path.insert(0, {repo_root!r}); "
        "from tasklite.engine.launcher import _resolve_worker_executable; "
        "env = os.environ.copy(); "
        "resolved = _resolve_worker_executable(env); "
        "child_code = 'import json, os, sys; print(json.dumps({\"pid\": os.getpid(), \"prefix\": sys.prefix}))'; "
        "p = subprocess.Popen([resolved, '-c', child_code], env=env, stdout=subprocess.PIPE, text=True); "
        "out, _ = p.communicate(timeout=15); "
        "data = json.loads(out.strip()); "
        "print(json.dumps({'popen_pid': p.pid, 'child_pid': data['pid'], 'prefix': data['prefix'], 'resolved': resolved}))"
    )
    res = subprocess.run(
        [str(venv_python), "-c", probe_code],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    import json

    payload = json.loads(res.stdout.strip().splitlines()[-1])
    assert payload["popen_pid"] == payload["child_pid"]
    assert Path(payload["prefix"]).resolve() == venv_dir.resolve()
