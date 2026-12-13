"""文件锁加固与无控制台引导 stderr 判空确定性回归测试。"""
from __future__ import annotations

import errno
import os
import sys
from pathlib import Path
from typing import Any

import pytest

from tasklite.engine import _worker_bootstrap
from tasklite.engine.types import (
    ENV_IPC_ADDR,
    ENV_IPC_AUTHKEY,
    ENV_IPC_FAMILY,
    LAUNCH_GO_TOKEN,
)
from tasklite.utils import lockfile
from tasklite.utils.lockfile import lock_path_for, release_lock, try_acquire_lock


class TestLockfilePosixHardening:
    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX 专用标志与符号链接测试")
    def test_posix_open_sets_cloexec_and_nofollow_flags(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observed_flags: list[int] = []
        real_open = os.open

        def tracked_open(path: Any, flags: int, mode: int = 0o777) -> int:
            observed_flags.append(flags)
            return real_open(path, flags, mode)

        monkeypatch.setattr(lockfile.os, "open", tracked_open)

        fd = try_acquire_lock(tmp_path / "state.db")
        assert fd is not None
        try:
            assert len(observed_flags) == 1
            expected = getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
            assert (observed_flags[0] & expected) == expected
        finally:
            release_lock(fd)

    @pytest.mark.skipif(
        sys.platform == "win32" or not hasattr(os, "O_NOFOLLOW"),
        reason="需要 POSIX O_NOFOLLOW 支持",
    )
    def test_posix_lock_refuses_symlink_target(self, tmp_path: Path) -> None:
        state_db = tmp_path / "state.db"
        real_target = tmp_path / "outside.txt"
        real_target.write_text("keep", encoding="utf-8")
        lock_file = lock_path_for(state_db)
        lock_file.symlink_to(real_target)

        with pytest.raises(OSError) as exc_info:
            try_acquire_lock(state_db)
        assert exc_info.value.errno == errno.ELOOP

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX flock inode 复核测试")
    def test_posix_retries_when_lockfile_replaced_between_open_and_flock(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import fcntl

        state_db = tmp_path / "state.db"
        lock_file = lock_path_for(state_db)
        real_flock = fcntl.flock
        real_close = os.close
        flock_calls = 0
        closed_fds: list[int] = []

        def flock_with_replacement(fd: int, op: int) -> None:
            nonlocal flock_calls
            real_flock(fd, op)
            if (op & fcntl.LOCK_EX) and flock_calls == 0:
                flock_calls += 1
                # 模拟打开到加锁间隙锁文件被删除并重建为新 inode
                lock_file.unlink()
                lock_file.write_bytes(b"recreated")
            elif op & fcntl.LOCK_EX:
                flock_calls += 1

        def tracked_close(fd: int) -> None:
            closed_fds.append(fd)
            real_close(fd)

        monkeypatch.setattr(fcntl, "flock", flock_with_replacement)
        monkeypatch.setattr(lockfile.os, "close", tracked_close)

        fd = try_acquire_lock(state_db, timeout=1.0)
        assert fd is not None
        try:
            assert flock_calls == 2, "首次 inode 失配后必须关闭旧 fd 并重试一次"
            assert len(closed_fds) == 1, "失配的旧 fd 必须被及时关闭"
            fd_st = os.fstat(fd)
            path_st = os.stat(lock_file)
            assert (fd_st.st_dev, fd_st.st_ino) == (path_st.st_dev, path_st.st_ino)
        finally:
            release_lock(fd)

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX flock inode 复核测试")
    def test_posix_retries_when_lockfile_unlinked_before_stat_verify(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import fcntl

        state_db = tmp_path / "state.db"
        lock_file = lock_path_for(state_db)
        real_flock = fcntl.flock
        unlinked_once = False

        def flock_with_unlink(fd: int, op: int) -> None:
            nonlocal unlinked_once
            real_flock(fd, op)
            if (op & fcntl.LOCK_EX) and not unlinked_once:
                unlinked_once = True
                lock_file.unlink()

        monkeypatch.setattr(fcntl, "flock", flock_with_unlink)

        fd = try_acquire_lock(state_db)
        assert fd is not None
        try:
            assert unlinked_once is True
            fd_st = os.fstat(fd)
            path_st = os.stat(lock_file)
            assert (fd_st.st_dev, fd_st.st_ino) == (path_st.st_dev, path_st.st_ino)
        finally:
            release_lock(fd)

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX flock inode 复核测试")
    def test_posix_persistent_inode_mismatch_respects_deadline(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        state_db = tmp_path / "state.db"
        now = 100.0
        closed_fds: list[int] = []
        sleep_calls: list[float] = []
        real_close = os.close

        def fake_monotonic() -> float:
            return now

        def fake_sleep(seconds: float) -> None:
            nonlocal now
            sleep_calls.append(seconds)
            now += seconds

        def tracked_close(fd: int) -> None:
            closed_fds.append(fd)
            real_close(fd)

        monkeypatch.setattr(lockfile.time, "monotonic", fake_monotonic)
        monkeypatch.setattr(lockfile.time, "sleep", fake_sleep)
        monkeypatch.setattr(lockfile.os, "close", tracked_close)
        monkeypatch.setattr(lockfile, "_verify_posix_lock_inode", lambda _fd, _p: False)

        result = try_acquire_lock(state_db, timeout=0.08)
        assert result is None
        assert len(closed_fds) >= 2
        assert all(0.0 <= s <= 0.05 for s in sleep_calls)
        assert pytest.approx(now, abs=1e-9) == 100.08


class TestLockfileTimeoutTruncation:
    def test_short_timeout_does_not_oversleep(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        state_db = tmp_path / "short_timeout.db"
        now = 50.0
        sleep_calls: list[float] = []

        def fake_monotonic() -> float:
            return now

        def fake_sleep(seconds: float) -> None:
            nonlocal now
            sleep_calls.append(seconds)
            now += seconds

        monkeypatch.setattr(lockfile.time, "monotonic", fake_monotonic)
        monkeypatch.setattr(lockfile.time, "sleep", fake_sleep)
        monkeypatch.setattr(lockfile, "_try_lock_fd", lambda _fd: False)

        result = try_acquire_lock(state_db, timeout=0.015)
        assert result is None
        assert len(sleep_calls) == 1
        assert sleep_calls[0] == pytest.approx(0.015, abs=1e-9)

    def test_longer_timeout_caps_each_sleep_and_truncates_final_slice(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        state_db = tmp_path / "long_timeout.db"
        now = 10.0
        sleep_calls: list[float] = []

        def fake_monotonic() -> float:
            return now

        def fake_sleep(seconds: float) -> None:
            nonlocal now
            sleep_calls.append(seconds)
            now += seconds

        monkeypatch.setattr(lockfile.time, "monotonic", fake_monotonic)
        monkeypatch.setattr(lockfile.time, "sleep", fake_sleep)
        monkeypatch.setattr(lockfile, "_try_lock_fd", lambda _fd: False)

        result = try_acquire_lock(state_db, timeout=0.12)
        assert result is None
        assert len(sleep_calls) == 3
        assert sleep_calls[0] == pytest.approx(0.05, abs=1e-9)
        assert sleep_calls[1] == pytest.approx(0.05, abs=1e-9)
        assert sleep_calls[2] == pytest.approx(0.02, abs=1e-9)


class TestWorkerBootstrapWithoutConsole:
    def test_missing_env_vars_with_none_stderr_exits_cleanly(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv(ENV_IPC_ADDR, raising=False)
        monkeypatch.delenv(ENV_IPC_FAMILY, raising=False)
        monkeypatch.delenv(ENV_IPC_AUTHKEY, raising=False)
        monkeypatch.setattr(_worker_bootstrap.sys, "stderr", None)

        with pytest.raises(SystemExit) as exc_info:
            _worker_bootstrap._bootstrap_main()
        assert exc_info.value.code == 2

    def test_invalid_authkey_with_none_stderr_exits_cleanly(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(ENV_IPC_ADDR, "127.0.0.1:0")
        monkeypatch.setenv(ENV_IPC_FAMILY, "AF_INET")
        monkeypatch.setenv(ENV_IPC_AUTHKEY, "not-valid-hex")
        monkeypatch.setattr(_worker_bootstrap.sys, "stderr", None)
        monkeypatch.setattr(_worker_bootstrap, "ignore_worker_stop_signals", lambda: None)

        with pytest.raises(SystemExit) as exc_info:
            _worker_bootstrap._bootstrap_main()
        assert exc_info.value.code == 2

    def test_invalid_prep_data_with_none_stderr_exits_cleanly(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        closed_count = 0

        class _FakeConn:
            def __init__(self, frames: list[bytes]) -> None:
                self._frames = list(frames)

            def send_bytes(self, _data: bytes) -> None:
                return None

            def recv_bytes(self) -> bytes:
                return self._frames.pop(0)

            def close(self) -> None:
                nonlocal closed_count
                closed_count += 1

        conns = [
            _FakeConn([]),
            _FakeConn([b"not-valid-json", b"payload", LAUNCH_GO_TOKEN]),
        ]

        def fake_client(*, address: str, family: str, authkey: bytes) -> _FakeConn:
            return conns.pop(0)

        monkeypatch.setenv(ENV_IPC_ADDR, "127.0.0.1:0")
        monkeypatch.setenv(ENV_IPC_FAMILY, "AF_INET")
        monkeypatch.setenv(ENV_IPC_AUTHKEY, "00112233")
        monkeypatch.setattr(_worker_bootstrap.sys, "stderr", None)
        monkeypatch.setattr(_worker_bootstrap, "ignore_worker_stop_signals", lambda: None)
        monkeypatch.setattr(_worker_bootstrap, "Client", fake_client)

        with pytest.raises(SystemExit) as exc_info:
            _worker_bootstrap._bootstrap_main()
        assert exc_info.value.code == 2
        assert closed_count == 2
