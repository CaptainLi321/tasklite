"""信号处理器无锁重入安全与跨平台有界切片等待测试。

锁定行为：
- 持有 RunNotifier._lock、logging 锁及不可重入 handler 锁期间调用 _handle_signal 绝不死锁，
  且不触发 logger 写入、Event.set() 或锁获取；
- 主循环在无限等待（timeout=None）或长超时等待期间收到无锁信号标志后，
  能经有界切片等待在安全点迅速消费并进入 DRAINING；
- 重复信号（单拍内多次及消费后再次触发）保持幂等 DRAINING，不升级强停；
- execute() 启动新 Run 时复位残留的待处理信号标志；
- RunNotifier.wait() 跨平台统一采用有界切片，超时分支持锁核验避免遗漏并发通知。
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from typing import Any

import pytest

from tasklite import MemoryBackend, StateSnapshot, Task
from tasklite.engine.resource import RunNotifier
from tasklite.engine.types import StopMode
from tasklite.models.job import Job
from tasklite.models.result import TaskResult
from tasklite.pipeline import TaskLite
from tasklite.testing import in_process_workers, running


_EVENT_REGISTRY: dict[str, tuple[threading.Event, threading.Event]] = {}


def _ok_handler(job: Any, ctx: Any) -> TaskResult:
    return TaskResult.success()


def _wait_on_event_handler(job: Any, ctx: Any) -> TaskResult:
    started, release = _EVENT_REGISTRY[job.payload["token"]]
    started.set()
    release.wait(timeout=10.0)
    return TaskResult.success()


class _NonReentrantLockHandler(logging.Handler):
    """使用不可重入 Lock 的日志处理器，用于确定性捕获信号重入日志死锁。"""

    def __init__(self) -> None:
        super().__init__()
        self.non_reentrant_lock = threading.Lock()
        self.emitted: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        if not self.non_reentrant_lock.acquire(blocking=False):
            raise AssertionError("信号处理器在持有日志锁期间重入触发了 logger")
        try:
            self.emitted.append(self.format(record))
        finally:
            self.non_reentrant_lock.release()


def test_handle_signal_is_lock_free_while_holding_notifier_and_logging_locks() -> None:
    """持有 RunNotifier._lock、logging._lock 与不可重入日志锁时调用 _handle_signal 不死锁。"""
    p = TaskLite(MemoryBackend())
    runtime = p._runtime
    notifier = runtime._notifier

    tasklite_logger = logging.getLogger("tasklite")
    original_level = tasklite_logger.level
    guard_handler = _NonReentrantLockHandler()
    tasklite_logger.setLevel(logging.INFO)
    tasklite_logger.addHandler(guard_handler)

    event_set_called = False
    original_set = notifier._event.set

    def fail_on_event_set() -> None:
        nonlocal event_set_called
        event_set_called = True
        original_set()

    notifier._event.set = fail_on_event_set  # type: ignore[method-assign]
    logging_internal_lock = getattr(logging, "_lock", None)

    try:
        with running(p):
            with notifier._lock:
                with guard_handler.non_reentrant_lock:
                    if logging_internal_lock is not None:
                        logging_internal_lock.acquire()
                    try:
                        # 模拟主线程正持有全部不可重入锁时被异步信号打断
                        runtime._handle_signal(signal.SIGINT, None)
                        runtime._handle_signal(signal.SIGTERM, None)
                    finally:
                        if logging_internal_lock is not None:
                            logging_internal_lock.release()

            # 信号处理器本身不得修改 stop_mode、不得触发 Event.set() 或写日志
            assert runtime.stop_mode is StopMode.NONE
            assert event_set_called is False
            assert guard_handler.emitted == []
            assert runtime._has_pending_signal() is True

            # 锁全部释放后，安全点消费才进入 DRAINING 并落盘日志
            notifier._event.set = original_set  # type: ignore[method-assign]
            assert runtime._consume_pending_signal() is True
            assert runtime.stop_mode is StopMode.DRAINING
            assert runtime._has_pending_signal() is False
            assert any("收到信号" in msg for msg in guard_handler.emitted)
            assert any("再次收到信号" in msg for msg in guard_handler.emitted)
    finally:
        notifier._event.set = original_set  # type: ignore[method-assign]
        tasklite_logger.removeHandler(guard_handler)
        tasklite_logger.setLevel(original_level)


def test_main_loop_consumes_pending_signal_promptly_during_unbounded_wait() -> None:
    """主循环处于无限等待（timeout=None）期间收到无锁信号标志后迅速在安全点进入 DRAINING。"""
    p = TaskLite(MemoryBackend(), max_workers=1)
    started = threading.Event()
    release = threading.Event()

    token = "hold-unbounded-wait"
    _EVENT_REGISTRY[token] = (started, release)

    p.register_task(Task("hold", _wait_on_event_handler, timeout_seconds=3600.0))
    p.register_task(Task("after", _ok_handler))
    p.enqueue(Job("hold", "j1", payload={"token": token}))
    p.enqueue(Job("after", "j2"))

    runtime = p._runtime
    draining_observed = threading.Event()
    signal_sent_at: list[float] = []
    draining_seen_at: list[float] = []

    def trigger_signal_and_observe() -> None:
        assert started.wait(timeout=5.0), "首个任务未按预期启动"
        # 留出极短窗口让主循环进入 _wait(timeout=None)
        time.sleep(0.05)
        signal_sent_at.append(time.monotonic())
        # 直接注入无锁信号标志（不调用 _notifier.notify()）
        runtime._handle_signal(signal.SIGINT, None)

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if runtime.stop_mode is StopMode.DRAINING:
                draining_seen_at.append(time.monotonic())
                draining_observed.set()
                break
            time.sleep(0.01)
        release.set()

    observer = threading.Thread(target=trigger_signal_and_observe, daemon=True)
    observer.start()
    try:
        with in_process_workers(p):
            p.run(install_signals=False)
    finally:
        release.set()
        observer.join(timeout=5.0)
        _EVENT_REGISTRY.pop(token, None)

    assert draining_observed.is_set(), "主循环未能在长等待期间于安全点消费待处理信号"
    assert draining_seen_at[0] - signal_sent_at[0] < 1.0

    with StateSnapshot.open(p) as snap:
        assert (snap.get_job("hold::j1") or {}).get("status") == "succeeded"
        assert (snap.get_job("after::j2") or {}).get("status") == "pending"


def test_runtime_unbounded_wait_wakes_promptly_on_pending_signal() -> None:
    """EngineRuntime._wait(timeout=None) 无限等待期间收到无锁信号标志后迅速返回并由安全点消费。"""
    p = TaskLite(MemoryBackend())
    runtime = p._runtime

    with running(p):
        seq = runtime._notifier.snapshot()
        sent_at: list[float] = []

        def inject_signal() -> None:
            time.sleep(0.05)
            sent_at.append(time.monotonic())
            runtime._handle_signal(signal.SIGINT, None)

        t = threading.Thread(target=inject_signal, daemon=True)
        t.start()
        try:
            runtime._wait(None, last_seq=seq)
            elapsed = time.monotonic() - sent_at[0]
        finally:
            t.join(timeout=2.0)

        assert elapsed < 1.0
        assert runtime.stop_mode is StopMode.NONE
        assert runtime._consume_pending_signal() is True
        assert runtime.stop_mode is StopMode.DRAINING


def test_repeat_signals_are_idempotent_and_do_not_escalate_to_force_stop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """首次信号进入 DRAINING，后续重复信号仅记录提示日志，绝不升级强制终止。"""
    p = TaskLite(MemoryBackend())
    runtime = p._runtime

    with caplog.at_level(logging.INFO, logger="tasklite"):
        with running(p):
            assert runtime.stop_mode is StopMode.NONE

            # 首次信号 -> 消费后进入 DRAINING
            runtime._handle_signal(signal.SIGINT, None)
            assert runtime._consume_pending_signal() is True
            assert runtime.stop_mode is StopMode.DRAINING

            # 已在 DRAINING 期间再次收到多次信号 -> 仍为 DRAINING，且仅记提示日志
            runtime._handle_signal(signal.SIGINT, None)
            runtime._handle_signal(signal.SIGTERM, None)
            assert runtime._consume_pending_signal() is True
            assert runtime.stop_mode is StopMode.DRAINING

            # 无待处理信号时消费为 no-op
            assert runtime._consume_pending_signal() is False
            assert runtime.stop_mode is StopMode.DRAINING

    first_logs = [r.message for r in caplog.records if "停止新派发" in r.message]
    repeat_logs = [r.message for r in caplog.records if "不强制终止" in r.message]
    assert len(first_logs) == 1
    assert len(repeat_logs) == 2


def test_execute_resets_stale_pending_signal_before_new_run() -> None:
    """execute() 开始新 Run 前复位历史残留的待处理信号标志，不影响新 Run 正常完成。"""
    p = TaskLite(MemoryBackend())
    p.register_task(Task("t", _ok_handler))
    p.enqueue(Job("t", "j1"))

    # 在新 Run 启动前人为遗留信号标志
    p._runtime._handle_signal(signal.SIGINT, None)
    assert p._runtime._has_pending_signal() is True

    with in_process_workers(p):
        p.run(install_signals=False)

    assert p._runtime._has_pending_signal() is False
    assert p._runtime.stop_mode is StopMode.NONE
    with StateSnapshot.open(p) as snap:
        assert (snap.get_job("t::j1") or {}).get("status") == "succeeded"


def test_run_notifier_sliced_wait_wakes_on_predicate_and_timeout_checks_seq() -> None:
    """RunNotifier.wait() 全平台按有界切片响应谓词，超时返回前持锁核验 seq/event。"""
    notifier = RunNotifier()

    # 1. 无限等待期间通过无锁谓词在 <= 0.1s 切片内唤醒（无需 notify）
    flag = [False]
    seq = notifier.snapshot()

    def flip_flag() -> None:
        time.sleep(0.05)
        flag[0] = True

    flipper = threading.Thread(target=flip_flag, daemon=True)
    flipper.start()
    try:
        t0 = time.monotonic()
        woken = notifier.wait(seq, timeout=None, should_wake=lambda: flag[0])
        elapsed = time.monotonic() - t0
    finally:
        flipper.join(timeout=2.0)

    assert woken is True
    assert elapsed < 1.0

    # 2. 长超时切片到期时若并发发生 notify（seq 递增），超时分支必须返回 True
    seq_timeout = notifier.snapshot()
    original_event_wait = notifier._event.wait
    calls = 0

    def wait_then_notify_on_last_slice(timeout: float | None = None) -> bool:
        nonlocal calls
        calls += 1
        # 模拟在最后一次切片刚超时返回 False 瞬间，另一线程完成了 notify()
        res = original_event_wait(timeout=timeout)
        if calls >= 2:
            notifier.notify()
        return res

    notifier._event.wait = wait_then_notify_on_last_slice  # type: ignore[method-assign]
    try:
        assert notifier.wait(seq_timeout, timeout=0.15) is True
        assert calls >= 2
    finally:
        notifier._event.wait = original_event_wait  # type: ignore[method-assign]
