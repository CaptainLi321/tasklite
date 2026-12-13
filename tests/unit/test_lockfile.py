"""跨平台单文件锁互斥回归测试（flock / msvcrt 成功、冲突、偏移归零、IO 故障区分、不删锁文件）。"""
from __future__ import annotations

import errno
import os
import sys
import time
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


class TestFlockMutex:
    def test_lock_path_for_derivation_and_idempotency(self, tmp_path):
        state_db = tmp_path / "state.db"
        derived = lock_path_for(state_db)
        assert derived == Path(f"{state_db}.lock")
        assert lock_path_for(derived) == derived

    def test_second_acquire_while_held_fails(self, tmp_path):
        state_db = tmp_path / "pipeline_run_test.db"
        other_db = tmp_path / "pipeline_run_other.db"
        fd_first = try_acquire_lock(state_db)
        assert fd_first is not None, "无竞争时首次加锁必须成功"
        try:
            fd_other = try_acquire_lock(other_db)
            assert fd_other is not None, "不同状态库路径加锁不得被无关持锁者阻塞"
            release_lock(fd_other)
            fd_second = try_acquire_lock(state_db)
            assert fd_second is None, "持锁期间同路径二次加锁必须失败（锁互斥）"
        finally:
            release_lock(fd_first)
        fd_third = try_acquire_lock(state_db)
        assert fd_third is not None, "释放后必须能重新获取锁"
        release_lock(fd_third)

    def test_acquire_timeout_returns_none_while_held(self, tmp_path):
        state_db = tmp_path / "render_timeout.db"
        fd = try_acquire_lock(state_db)
        assert fd is not None
        try:
            started_at = time.monotonic()
            got = try_acquire_lock(state_db, timeout=0.4)
            elapsed = time.monotonic() - started_at
            assert got is None, "持锁期间带超时加锁必须超时返回 None"
            assert elapsed >= 0.3, "deadline 前不得提前返回"
        finally:
            release_lock(fd)

    def test_lock_file_never_unlinked_after_release(self, tmp_path):
        state_db = tmp_path / "keep_file.db"
        fd = try_acquire_lock(state_db)
        assert fd is not None
        release_lock(fd)
        assert lock_path_for(state_db).exists()

    def test_lock_env_fault_raises_not_none(self, tmp_path):
        state_db = tmp_path / "keep_file.db"
        lock_path_for(state_db).mkdir()
        with pytest.raises(OSError):
            try_acquire_lock(state_db)

    def test_try_lock_fd_propagates_non_contention_oserror(self, tmp_path, monkeypatch):
        """非争用类 OSError（如 EIO / EBADF）必须原样向上传播，绝不伪装为锁被占用。"""
        closed_fds: list[int] = []
        real_close = os.close

        def tracked_close(fd: int) -> None:
            closed_fds.append(fd)
            real_close(fd)

        monkeypatch.setattr(os, "close", tracked_close)

        if sys.platform == "win32":
            import msvcrt

            def raise_io_error(fd: int, mode: int, nbytes: int) -> None:
                raise OSError(errno.EIO, "simulated disk I/O error")

            monkeypatch.setattr(msvcrt, "locking", raise_io_error)
        else:
            import fcntl

            def raise_io_error(fd: int, operation: int) -> None:
                raise OSError(errno.EIO, "simulated disk I/O error")

            monkeypatch.setattr(fcntl, "flock", raise_io_error)

        with pytest.raises(OSError) as exc_info:
            try_acquire_lock(tmp_path / "state.db")
        assert exc_info.value.errno == errno.EIO
        assert len(closed_fds) == 1, "异常路径不得泄漏已打开的文件描述符"

    def test_windows_lseek_resets_offset_before_locking(self, tmp_path):
        """Windows 下即使文件偏移不在 0，_try_lock_fd 也会先归零再加锁，确保始终锁第 0 字节。"""
        if sys.platform != "win32":
            pytest.skip("仅在 Windows 验证 msvcrt.locking 偏移归零行为")
        lock_file = tmp_path / "offset_test.lock"
        fd1 = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o644)
        fd2 = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            os.write(fd1, b"abcdef")
            assert os.lseek(fd1, 0, os.SEEK_CUR) == 6
            assert lockfile._try_lock_fd(fd1) is True
            assert os.lseek(fd1, 0, os.SEEK_CUR) == 0

            os.lseek(fd2, 4, os.SEEK_SET)
            assert lockfile._try_lock_fd(fd2) is False
            assert os.lseek(fd2, 0, os.SEEK_CUR) == 0
        finally:
            release_lock(fd1)
            try:
                os.close(fd2)
            except OSError:
                pass

    def test_contention_error_classification_win32_vs_posix(self, monkeypatch):
        monkeypatch.setattr(lockfile.sys, "platform", "win32")
        assert lockfile._is_lock_contention(OSError(errno.EACCES, "locked")) is True
        assert lockfile._is_lock_contention(OSError(errno.EDEADLK, "deadlock")) is True
        win_lock_err = OSError("lock violation")
        win_lock_err.winerror = 33  # type: ignore[attr-defined]
        assert lockfile._is_lock_contention(win_lock_err) is True
        win_share_err = OSError("sharing violation")
        win_share_err.winerror = 32  # type: ignore[attr-defined]
        assert lockfile._is_lock_contention(win_share_err) is True
        assert lockfile._is_lock_contention(OSError(errno.EBADF, "bad fd")) is False
        assert lockfile._is_lock_contention(OSError(errno.EIO, "disk fault")) is False

        monkeypatch.setattr(lockfile.sys, "platform", "linux")
        assert lockfile._is_lock_contention(OSError(errno.EACCES, "locked")) is True
        assert lockfile._is_lock_contention(OSError(errno.EAGAIN, "again")) is True
        assert lockfile._is_lock_contention(OSError(errno.EWOULDBLOCK, "would block")) is True
        assert lockfile._is_lock_contention(OSError(errno.EBADF, "bad fd")) is False
        assert lockfile._is_lock_contention(OSError(errno.EIO, "disk fault")) is False


class TestLockfilePosixGuards:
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
