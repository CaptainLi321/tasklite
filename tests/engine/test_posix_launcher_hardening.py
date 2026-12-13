"""POSIX 进程树清扫、父死联动与 IPC 隔离加固的确定性测试。"""

from __future__ import annotations

import json
import logging
import os
import signal
import stat
import subprocess
import sys
import time
from multiprocessing import AuthenticationError
from multiprocessing.connection import Client, Listener
from pathlib import Path
from typing import Any

import pytest

from tasklite.engine import _worker_bootstrap as bootstrap_mod
from tasklite.engine import launcher as launcher_mod
from tasklite.engine.launcher import (
    _MAX_HANDSHAKE_AUTH_RETRIES,
    _POSIX_SOCKET_PATH_LIMIT,
    PosixManagedWorkerHandle,
    PosixProcessTreeAdapter,
    SubprocessWorkerLauncher,
    _HandshakeAcceptor,
    _make_ipc_address,
)
from tasklite.engine.types import ENV_PARENT_SENTINEL_FD
from tasklite.utils.ipc import (
    HANDSHAKE_ROLE_DOWNLINK,
    HANDSHAKE_ROLE_UPLINK,
    encode_handshake_frame,
)


def _pid_is_alive(pid: int) -> bool:
    """检查目标 PID 是否仍存活（忽略已退出或无权探测的进程）。"""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_pid_gone(pid: int, timeout: float = 5.0) -> bool:
    """在限定时间内等待目标 PID 彻底消失。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_is_alive(pid):
            return True
        time.sleep(0.02)
    return not _pid_is_alive(pid)


class _FakePosixPopen:
    def __init__(self, pid: int = 54321, returncode: int | None = None) -> None:
        self.pid = pid
        self.returncode = returncode
        self.kill_calls = 0
        self.wait_calls: list[float | None] = []
        self._wait_raises: BaseException | None = None

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        self.wait_calls.append(timeout)
        if self._wait_raises is not None:
            raise self._wait_raises
        if self.returncode is None:
            self.returncode = -9
        return self.returncode

    def kill(self) -> None:
        self.kill_calls += 1
        self.returncode = -9


@pytest.mark.skipif(os.name != "posix", reason="POSIX 进程组清扫仅适用于 POSIX 平台")
def test_posix_handle_sweeps_surviving_grandchild_when_leader_exits_first(
    tmp_path: Path,
) -> None:
    """组长进程派生孙进程后自己先退出，调用 is_alive() 后存活孙进程必须被立即清扫。"""
    grandchild_pid_file = tmp_path / "grandchild.pid"
    leader_script = (
        "import pathlib, subprocess, sys; "
        "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        f"pathlib.Path({str(grandchild_pid_file)!r}).write_text(str(gc.pid), encoding='utf-8')"
    )

    proc = subprocess.Popen(
        [sys.executable, "-c", leader_script],
        start_new_session=True,
        stdin=subprocess.DEVNULL,
    )
    handle = PosixManagedWorkerHandle(proc)
    grandchild_pid: int | None = None
    try:
        # 等待组长写出孙进程 PID 并退出
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if grandchild_pid_file.exists():
                raw = grandchild_pid_file.read_text(encoding="utf-8").strip()
                if raw:
                    grandchild_pid = int(raw)
                    break
            time.sleep(0.02)

        assert grandchild_pid is not None, "未能获取到孙进程 PID"

        # 轮询 is_alive() 直到组长退出触发统一清扫
        exited = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not handle.is_alive():
                exited = True
                break
            time.sleep(0.02)

        assert exited is True
        assert handle.exitcode == 0
        # 组长退出时已通过 os.killpg 清扫进程组，存活孙进程必须迅速终止
        assert _wait_pid_gone(grandchild_pid, timeout=3.0), (
            f"孙进程 pid={grandchild_pid} 未在组长退出后被清扫"
        )
    finally:
        handle.close()
        if grandchild_pid is not None and _pid_is_alive(grandchild_pid):
            try:
                os.kill(grandchild_pid, 9)
            except OSError:
                pass


def test_posix_handle_sweeps_on_exit_and_close_without_infinite_repeats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """组长退出或关闭时各最多清扫一次进程组，且关闭后 kill_tree 不再发信号。"""
    killpg_calls: list[int] = []

    def fake_killpg(pgid: int, sig: int) -> None:
        killpg_calls.append(pgid)

    monkeypatch.setattr(launcher_mod.os, "killpg", fake_killpg, raising=False)

    # 场景 1：组长退出后通过 is_alive 触发清扫，后续重复探测与 close 不再重复发信号
    proc1 = _FakePosixPopen(pid=11111, returncode=0)
    handle1 = PosixManagedWorkerHandle(proc1)  # type: ignore[arg-type]
    assert handle1.is_alive() is False
    assert handle1.exitcode == 0
    handle1.kill_tree()
    handle1.close()
    assert killpg_calls == [11111]

    # 场景 2：未经 is_alive / kill_tree 直接 close() 时，释放前清扫一次进程组
    killpg_calls.clear()
    proc2 = _FakePosixPopen(pid=22222, returncode=None)
    handle2 = PosixManagedWorkerHandle(proc2)  # type: ignore[arg-type]
    handle2.close()
    handle2.kill_tree()
    assert killpg_calls == [22222]


def test_posix_handle_sweep_handles_esrch_and_eperm_fallback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """killpg 遇 ESRCH 视作已清空；遇 PermissionError 记录告警并回退单进程 kill。"""
    # ESRCH 静默视作进程组已清空
    def raise_esrch(pgid: int, sig: int) -> None:
        raise ProcessLookupError("No such process")

    monkeypatch.setattr(launcher_mod.os, "killpg", raise_esrch, raising=False)
    proc_esrch = _FakePosixPopen(pid=33333, returncode=None)
    handle_esrch = PosixManagedWorkerHandle(proc_esrch)  # type: ignore[arg-type]
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        handle_esrch.kill_tree()
    assert proc_esrch.kill_calls == 0
    assert not caplog.records

    # PermissionError 记 warning 并回退 proc.kill()
    def raise_eperm(pgid: int, sig: int) -> None:
        raise PermissionError("Operation not permitted")

    monkeypatch.setattr(launcher_mod.os, "killpg", raise_eperm, raising=False)
    proc_eperm = _FakePosixPopen(pid=44444, returncode=None)
    handle_eperm = PosixManagedWorkerHandle(proc_eperm)  # type: ignore[arg-type]
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        handle_eperm.kill_tree()
    assert proc_eperm.kill_calls == 1
    assert any("PermissionError" in rec.message for rec in caplog.records)


def test_posix_adapter_kill_unattached_handles_running_reaped_eperm_and_timeout(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """kill_unattached 对未回收进程先 killpg 再 wait；已回收进程仅清扫不重复 wait。"""
    adapter = PosixProcessTreeAdapter()
    killpg_calls: list[int] = []

    def fake_killpg(pgid: int, sig: int) -> None:
        killpg_calls.append(pgid)

    monkeypatch.setattr(launcher_mod.os, "killpg", fake_killpg, raising=False)

    # 1. 未回收进程：killpg + wait(timeout=5.0)
    running = _FakePosixPopen(pid=50001, returncode=None)
    adapter.kill_unattached(running)  # type: ignore[arg-type]
    assert killpg_calls == [50001]
    assert running.wait_calls == [5.0]

    # 2. 已提前被 poll() 回收的进程：仍执行一次 killpg 清扫孙进程，不重复 wait
    killpg_calls.clear()
    reaped = _FakePosixPopen(pid=50002, returncode=0)
    adapter.kill_unattached(reaped)  # type: ignore[arg-type]
    assert killpg_calls == [50002]
    assert reaped.wait_calls == []

    # 3. PermissionError 记 warning 并回退 proc.kill()；wait 超时记 warning
    def raise_eperm(pgid: int, sig: int) -> None:
        raise PermissionError("denied")

    monkeypatch.setattr(launcher_mod.os, "killpg", raise_eperm, raising=False)
    stuck = _FakePosixPopen(pid=50003, returncode=None)
    stuck._wait_raises = subprocess.TimeoutExpired(cmd="worker", timeout=5.0)
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        adapter.kill_unattached(stuck)  # type: ignore[arg-type]
    assert stuck.kill_calls == 1
    assert stuck.wait_calls == [5.0]
    messages = [rec.message for rec in caplog.records]
    assert any("PermissionError" in m for m in messages)
    assert any("timed out" in m for m in messages)


@pytest.mark.skipif(os.name != "posix", reason="POSIX Sentinel Pipe 仅适用于 POSIX 平台")
def test_posix_adapter_sentinel_pipe_cloexec_and_lifecycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sentinel Pipe 写端必须不可继承且在 lingering 期间保活，读端在 Popen 返回后立即关闭。"""
    monkeypatch.setattr(launcher_mod.os, "killpg", lambda pgid, sig: None, raising=False)
    adapter = PosixProcessTreeAdapter()

    # 1. 正常移交路径：prepare -> on_popen_returned -> attach_and_wrap -> kill_tree -> close
    env: dict[str, str] = {}
    popen_kwargs, ctx = adapter.prepare_launch_context(env)
    assert ctx is not None
    r_fd = ctx.read_fd
    w_fd = ctx.write_fd
    assert isinstance(r_fd, int) and isinstance(w_fd, int)
    assert env[ENV_PARENT_SENTINEL_FD] == str(r_fd)
    assert r_fd in popen_kwargs["pass_fds"]
    assert os.get_inheritable(w_fd) is False

    # 模拟 Popen 返回，父侧读端必须立刻关闭，写端保持打开
    ctx = adapter.on_popen_returned(ctx)
    with pytest.raises(OSError):
        os.fstat(r_fd)
    os.fstat(w_fd)

    proc = _FakePosixPopen(pid=60001, returncode=None)
    handle = adapter.attach_and_wrap(proc, launch_context=ctx)  # type: ignore[arg-type]
    # kill_tree 不提前关闭写端（lingering 期间保活）
    handle.kill_tree()
    os.fstat(w_fd)

    # close() 完成清扫后才关闭写端（且幂等）
    handle.close()
    handle.close()
    with pytest.raises(OSError):
        os.fstat(w_fd)

    # 2. 失败取消路径：未走到 attach_and_wrap 时 discard_launch_context 立即关闭写端
    env2: dict[str, str] = {}
    _, ctx2 = adapter.prepare_launch_context(env2)
    assert ctx2 is not None
    w_fd2 = ctx2.write_fd
    assert isinstance(w_fd2, int)
    ctx2 = adapter.on_popen_returned(ctx2)
    adapter.discard_launch_context(ctx2)
    with pytest.raises(OSError):
        os.fstat(w_fd2)


def test_worker_bootstrap_parent_death_self_check_guards_killpg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """父死自清仅在 os.getpgrp() == os.getpid() 时 killpg，否则仅 os._exit(1)。"""

    class _StopExit(BaseException):
        def __init__(self, code: int) -> None:
            self.code = code

    killpg_calls: list[tuple[int, int]] = []
    exit_codes: list[int] = []

    def fake_killpg(pgid: int, sig: int) -> None:
        killpg_calls.append((pgid, sig))

    def fake_exit(code: int) -> None:
        exit_codes.append(code)
        raise _StopExit(code)

    monkeypatch.setattr(bootstrap_mod.os, "killpg", fake_killpg, raising=False)
    monkeypatch.setattr(bootstrap_mod.os, "_exit", fake_exit)
    monkeypatch.setattr(bootstrap_mod.signal, "SIGKILL", 9, raising=False)
    monkeypatch.setattr(bootstrap_mod.os, "getpid", lambda: 7777)

    # 情形 1：已是独立进程组组长 -> 调用 killpg(7777, SIGKILL)
    monkeypatch.setattr(bootstrap_mod.os, "getpgrp", lambda: 7777, raising=False)
    with pytest.raises(_StopExit):
        bootstrap_mod._terminate_on_parent_death()
    assert killpg_calls == [(7777, 9)]
    assert exit_codes == [1]

    # 情形 2：非进程组组长（降级路径）-> 严禁调用 killpg，仅 os._exit(1)
    killpg_calls.clear()
    exit_codes.clear()
    monkeypatch.setattr(bootstrap_mod.os, "getpgrp", lambda: 1234, raising=False)
    with pytest.raises(_StopExit):
        bootstrap_mod._terminate_on_parent_death()
    assert killpg_calls == []
    assert exit_codes == [1]


@pytest.mark.skipif(os.name != "posix", reason="POSIX Sentinel Pipe 父死联动仅适用于 POSIX 平台")
def test_posix_sentinel_pipe_cleans_worker_and_grandchild_on_parent_sigkill(
    tmp_path: Path,
) -> None:
    """中间父进程被 SIGKILL 后，Sentinel Pipe 必须自动清扫真实 Worker 及其存活孙进程。"""
    ready_file = tmp_path / "worker_ready.json"
    worker_mod = tmp_path / "sentinel_worker_mod.py"
    worker_mod.write_text(
        "import json, os, pathlib, subprocess, sys, time\n"
        "from tasklite.models.result import TaskResult\n"
        "from tasklite.engine.types import ENV_PARENT_SENTINEL_FD\n"
        "\n"
        "def spawn_grandchild_and_sleep(job, ctx):\n"
        "    gc = subprocess.Popen(\n"
        "        [sys.executable, '-c', 'import time; time.sleep(60)'],\n"
        "        stdin=subprocess.DEVNULL,\n"
        "    )\n"
        f"    target = pathlib.Path({str(ready_file)!r})\n"
        "    tmp = target.with_suffix('.tmp')\n"
        "    tmp.write_text(\n"
        "        json.dumps({\n"
        "            'worker_pid': os.getpid(),\n"
        "            'grandchild_pid': gc.pid,\n"
        "            'env_leaked': ENV_PARENT_SENTINEL_FD in os.environ,\n"
        "        }),\n"
        "        encoding='utf-8',\n"
        "    )\n"
        "    tmp.replace(target)\n"
        "    time.sleep(60)\n"
        "    return TaskResult.success()\n",
        encoding="utf-8",
    )

    repo_root = str(Path(__file__).resolve().parents[2])
    parent_script = tmp_path / "mid_parent.py"
    parent_script.write_text(
        "import sys, threading, time\n"
        f"sys.path.insert(0, {repo_root!r})\n"
        f"sys.path.insert(0, {str(tmp_path)!r})\n"
        "from sentinel_worker_mod import spawn_grandchild_and_sleep\n"
        "from tasklite.engine._worker_runtime import WorkerLaunchSpec\n"
        "from tasklite.engine.launcher import SubprocessWorkerLauncher\n"
        "from tasklite.models.job import Job\n"
        "from tasklite.testing import fake_ctx\n"
        "\n"
        "launcher = SubprocessWorkerLauncher()\n"
        "job = Job('sentinel_test', 'running')\n"
        "ctx = fake_ctx(job=job)\n"
        "spec = WorkerLaunchSpec(\n"
        "    handler=spawn_grandchild_and_sleep,\n"
        "    job=job,\n"
        "    job_context=ctx,\n"
        "    execution_id='run-sentinel.1',\n"
        "    timeout_seconds=60.0,\n"
        "    run_id='run-sentinel',\n"
        "    attempt_no=1,\n"
        ")\n"
        "prepared = launcher.prepare(spec, on_message=None, cancel_event=threading.Event())\n"
        "launched = prepared.release()\n"
        "time.sleep(60)\n",
        encoding="utf-8",
    )

    parent_env = os.environ.copy()
    existing_pp = parent_env.get("PYTHONPATH", "")
    parent_env["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root
    )
    mid_proc = subprocess.Popen(
        [sys.executable, str(parent_script)],
        env=parent_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    worker_pid: int | None = None
    grandchild_pid: int | None = None
    try:
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if ready_file.exists():
                info = json.loads(ready_file.read_text(encoding="utf-8"))
                worker_pid = int(info["worker_pid"])
                grandchild_pid = int(info["grandchild_pid"])
                assert info["env_leaked"] is False
                break
            if mid_proc.poll() is not None:
                out, err = mid_proc.communicate(timeout=2.0)
                pytest.fail(
                    f"中间父进程提前退出 code={mid_proc.returncode}, "
                    f"stdout={out.decode(errors='replace')!r}, "
                    f"stderr={err.decode(errors='replace')!r}"
                )
            time.sleep(0.05)

        assert worker_pid is not None and grandchild_pid is not None, "未能等到 Worker 与孙进程就绪"
        assert _pid_is_alive(worker_pid)
        assert _pid_is_alive(grandchild_pid)

        # 对中间父进程发送 SIGKILL，模拟主进程暴毙/OOM
        os.kill(mid_proc.pid, signal.SIGKILL)
        mid_proc.wait(timeout=5.0)

        # Worker 及其孙进程均应在短时间内经 Sentinel Pipe 自动清扫退出
        assert _wait_pid_gone(worker_pid, timeout=5.0), (
            f"Worker pid={worker_pid} 未在父进程 SIGKILL 后自动退出"
        )
        assert _wait_pid_gone(grandchild_pid, timeout=5.0), (
            f"孙进程 pid={grandchild_pid} 未在父进程 SIGKILL 后随进程组清扫退出"
        )
    finally:
        if mid_proc.poll() is None:
            mid_proc.kill()
            mid_proc.wait(timeout=5.0)
        for pid in (worker_pid, grandchild_pid):
            if pid is not None and _pid_is_alive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass


@pytest.mark.skipif(os.name != "posix", reason="POSIX AF_UNIX 私有目录权限仅适用于 POSIX 平台")
def test_posix_launcher_private_socket_dir_mode_and_cleanup() -> None:
    """SubprocessWorkerLauncher 懒创建 0o700 私有目录存放 socket，并在 close() 时彻底移除。"""
    launcher = SubprocessWorkerLauncher()
    assert launcher._socket_dir is None

    sock_dir = launcher._ensure_posix_socket_dir()
    assert sock_dir is not None
    assert os.path.isdir(sock_dir)
    assert stat.S_IMODE(os.stat(sock_dir).st_mode) == 0o700
    # 复用同一私有目录
    assert launcher._ensure_posix_socket_dir() == sock_dir

    addr, family = _make_ipc_address(socket_dir=sock_dir)
    assert family == "AF_UNIX"
    assert os.path.dirname(addr) == sock_dir
    assert len(addr.encode("utf-8")) <= _POSIX_SOCKET_PATH_LIMIT

    launcher.close()
    assert not os.path.exists(sock_dir)
    # 幂等关闭
    launcher.close()


@pytest.mark.skipif(os.name != "posix", reason="POSIX TMPDIR 超长回退仅适用于 POSIX 平台")
def test_posix_launcher_long_tmpdir_falls_back_to_tmp_private_dir(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """当 TMPDIR 导致 socket 路径超过 95 字节上限时，回退在 /tmp 下建 0o700 私有目录。"""
    long_tmpdir = "/tmp/" + ("x" * 75)
    monkeypatch.setattr(launcher_mod.tempfile, "gettempdir", lambda: long_tmpdir)

    launcher = SubprocessWorkerLauncher()
    sock_dir: str | None = None
    try:
        sock_dir = launcher._ensure_posix_socket_dir()
        assert sock_dir is not None
        assert os.path.dirname(sock_dir) == "/tmp"
        assert stat.S_IMODE(os.stat(sock_dir).st_mode) == 0o700

        addr, family = _make_ipc_address(socket_dir=sock_dir)
        assert family == "AF_UNIX"
        assert os.path.dirname(addr) == sock_dir
        assert len(addr.encode("utf-8")) <= _POSIX_SOCKET_PATH_LIMIT
    finally:
        launcher.close()
        if sock_dir is not None:
            assert not os.path.exists(sock_dir)


@pytest.mark.skipif(os.name != "posix", reason="AF_UNIX 握手测试仅适用于 POSIX 平台")
def test_handshake_acceptor_tolerates_auth_error_probes_and_completes_handshake(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """非法认证探测连接记录 warning 并重试，不得打断正常 Worker 的 uplink/downlink 握手。"""
    launcher = SubprocessWorkerLauncher()
    sock_dir = launcher._ensure_posix_socket_dir()
    addr, family = _make_ipc_address(socket_dir=sock_dir)
    real_authkey = os.urandom(32)
    wrong_authkey = os.urandom(32)

    listener = Listener(address=addr, family=family, authkey=real_authkey)
    acceptor = _HandshakeAcceptor(
        listener,
        address=str(listener.address),
        family=family,
        authkey=real_authkey,
    )
    client_up = None
    client_down = None
    try:
        with caplog.at_level(logging.WARNING, logger="tasklite"):
            acceptor.start()
            # 模拟同机 2 次非法 authkey 探测连接
            for _ in range(2):
                with pytest.raises((AuthenticationError, EOFError, OSError)):
                    Client(address=str(listener.address), family=family, authkey=wrong_authkey)

            # 正常 Worker 使用正确 authkey 完成双连接握手
            client_up = Client(address=str(listener.address), family=family, authkey=real_authkey)
            client_up.send_bytes(encode_handshake_frame(HANDSHAKE_ROLE_UPLINK, pid=os.getpid()))
            client_down = Client(address=str(listener.address), family=family, authkey=real_authkey)
            client_down.send_bytes(encode_handshake_frame(HANDSHAKE_ROLE_DOWNLINK, pid=os.getpid()))

            assert acceptor.wait_done(timeout=5.0) is True
            acceptor.join(timeout=2.0)

        assert acceptor.error is None
        assert acceptor.uplink is not None
        assert acceptor.downlink is not None
        assert acceptor.worker_pid == os.getpid()
        auth_warnings = [
            rec.message
            for rec in caplog.records
            if "Rejected unauthorized handshake connection" in rec.message
        ]
        assert len(auth_warnings) >= 2
    finally:
        for conn in (client_up, client_down, acceptor.uplink, acceptor.downlink):
            if conn is not None:
                try:
                    conn.close()
                except OSError:
                    pass
        acceptor.cancel_and_join(timeout=2.0)
        listener.close()
        SubprocessWorkerLauncher._cleanup_socket_file(addr, family)
        launcher.close()


def test_handshake_acceptor_stops_after_max_auth_error_retries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """连续非法认证失败达到重试上限后立即中止并暴露 AuthenticationError，防死循环。"""

    class _AlwaysRejectListener:
        def __init__(self) -> None:
            self.calls = 0

        def accept(self) -> Any:
            self.calls += 1
            raise AuthenticationError("digest received was wrong")

    fake_listener = _AlwaysRejectListener()
    acceptor = _HandshakeAcceptor(
        fake_listener,  # type: ignore[arg-type]
        address="/tmp/fake.sock",
        family="AF_UNIX",
        authkey=b"secret",
    )
    with caplog.at_level(logging.WARNING, logger="tasklite"):
        acceptor.start()
        assert acceptor.wait_done(timeout=5.0) is True
        acceptor.join(timeout=2.0)

    assert fake_listener.calls == _MAX_HANDSHAKE_AUTH_RETRIES
    assert isinstance(acceptor.error, AuthenticationError)
    warnings = [
        rec.message
        for rec in caplog.records
        if "Rejected unauthorized handshake connection" in rec.message
    ]
    assert len(warnings) == _MAX_HANDSHAKE_AUTH_RETRIES


