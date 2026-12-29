"""自定义 Resource 扩展协议核心、边界与并发契约测试。

覆盖范围：
1. Availability 值对象三态构造、禁止直接实例化、不可变性、值相等/哈希与参数校验；
2. register_resource 前置校验顺序（拒绝时不调用 open()）与 open() 返回值类型校验；
3. 同一 Resource 配置实例注册到多个 TaskLite 时独立运行时隔离；
4. 自定义 Resource 完整三态流转（available / 定时单截止点无轮询 / 无限等待不误判死锁 / impossible 级联失败无 Attempt）；
5. wake() 后台早醒、check-to-wait 防丢唤醒、Run 外安全 no-op 与跨 Run 通知隔离；
6. 多资源复合等待语义（任意 wait_seconds=None 取 inf 不提前空醒，wake 后按剩余定时推进）；
7. 主线程串行调用断言与异常/非法返回触发 Run 级框架故障；
8. 跨 Run 保持运行时状态与 TaskLite.close() 统一关闭（含单资源 close 异常不阻塞其余关闭）。
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Any

import pytest

from tasklite import (
    Job,
    MemoryBackend,
    StateSnapshot,
    Task,
    TaskLite,
    TaskLiteError,
    TaskResult,
)
from tasklite.engine.resource import ResourceManager, RunNotifier
from tasklite.resource import (
    Availability,
    CapacityResource,
    IntervalResource,
    Resource,
    ResourceRuntime,
)
from tasklite.testing import in_process_workers, observe_wait, running


def _ok_handler(job: Job, ctx: Any) -> TaskResult:
    return TaskResult.success(metadata={"job_id": job.job_id})


# ── 1. Availability 与协议基类契约 ────────────────────────────────────


class TestAvailabilityContract:
    """Availability 三态值对象契约与边界校验。"""

    def test_three_states_and_readonly_properties(self):
        avail = Availability.available()
        assert avail.is_available is True
        assert avail.is_impossible is False
        assert avail.wait_seconds is None
        assert avail.reason is None

        unavail_indef = Availability.unavailable()
        assert unavail_indef.is_available is False
        assert unavail_indef.is_impossible is False
        assert unavail_indef.wait_seconds is None
        assert unavail_indef.reason is None

        unavail_timed = Availability.unavailable(wait_seconds=2)
        assert unavail_timed.is_available is False
        assert unavail_timed.is_impossible is False
        assert type(unavail_timed.wait_seconds) is float
        assert unavail_timed.wait_seconds == 2.0
        assert unavail_timed.reason is None

        imp_no_reason = Availability.impossible()
        assert imp_no_reason.is_available is False
        assert imp_no_reason.is_impossible is True
        assert imp_no_reason.wait_seconds is None
        assert imp_no_reason.reason is None

        imp_pos = Availability.impossible("quota exceeded")
        assert imp_pos.is_available is False
        assert imp_pos.is_impossible is True
        assert imp_pos.wait_seconds is None
        assert imp_pos.reason == "quota exceeded"

        imp_kw = Availability.impossible(reason="over limit")
        assert imp_kw.reason == "over limit"

    def test_direct_instantiation_forbidden(self):
        with pytest.raises(TaskLiteError, match="cannot be instantiated directly"):
            Availability()
        with pytest.raises(TaskLiteError, match="cannot be instantiated directly"):
            Availability(is_available=True)  # type: ignore[call-arg]

    def test_immutability(self):
        avail = Availability.available()
        with pytest.raises(AttributeError):
            avail.is_available = False  # type: ignore[misc]
        with pytest.raises(AttributeError):
            avail.wait_seconds = 1.0  # type: ignore[misc]
        with pytest.raises(AttributeError):
            del avail.reason  # type: ignore[misc]

    def test_equality_hash_and_repr(self):
        a1 = Availability.available()
        a2 = Availability.available()
        u1 = Availability.unavailable(wait_seconds=1)
        u2 = Availability.unavailable(wait_seconds=1.0)
        u3 = Availability.unavailable()
        i1 = Availability.impossible("no gpu")
        i2 = Availability.impossible(reason="no gpu")

        assert a1 == a2
        assert hash(a1) == hash(a2)
        assert u1 == u2
        assert hash(u1) == hash(u2)
        assert u1 != u3
        assert i1 == i2
        assert hash(i1) == hash(i2)
        assert a1 != u3
        assert u3 != i1
        assert (a1 == "available") is False
        assert len({a1, a2, u1, u2, u3, i1, i2}) == 4

        assert repr(a1) == "Availability.available()"
        assert "1.0" in repr(u1)
        assert "None" in repr(u3)
        assert "'no gpu'" in repr(i1)

    @pytest.mark.parametrize(
        "bad_wait",
        [0, 0.0, -0.001, -5, float("nan"), float("inf"), float("-inf"), True, False, "1.0"],
    )
    def test_unavailable_invalid_wait_seconds_rejected(self, bad_wait: Any):
        with pytest.raises(TaskLiteError, match="wait_seconds"):
            Availability.unavailable(wait_seconds=bad_wait)

    def test_unavailable_requires_keyword_only_wait_seconds(self):
        with pytest.raises(TypeError):
            Availability.unavailable(1.0)  # type: ignore[misc]

    @pytest.mark.parametrize("bad_reason", [123, True, ["err"], {"msg": "x"}])
    def test_impossible_invalid_reason_rejected(self, bad_reason: Any):
        with pytest.raises(TaskLiteError, match="reason"):
            Availability.impossible(bad_reason)

    def test_resource_runtime_has_no_hidden_notifier_protocol(self):
        for forbidden in ("notify", "bind_notifier", "unbind_notifier", "_notifier"):
            assert not hasattr(ResourceRuntime, forbidden)


# ── 2. register_resource 校验顺序与防泄漏 ─────────────────────────────


class _SpyRuntime(ResourceRuntime):
    def __init__(self, wake: Callable[[], None]) -> None:
        self.wake = wake
        self.closed = False

    def can_acquire(self, amount: float) -> Availability:
        return Availability.available()

    def acquire(self, amount: float) -> None:
        pass

    def release(self, amount: float) -> None:
        pass

    def close(self) -> None:
        self.closed = True


class _SpyResource(Resource):
    def __init__(self, name: str, /) -> None:
        super().__init__(name)
        self.open_calls = 0
        self.runtimes: list[_SpyRuntime] = []

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        self.open_calls += 1
        rt = _SpyRuntime(wake)
        self.runtimes.append(rt)
        return rt


class TestRegisterResourceValidationOrder:
    """register_resource 前置校验必须在调用 open() 之前执行以防资源泄漏。"""

    def test_rejects_non_resource_and_bare_runtime(self):
        with TaskLite(MemoryBackend()) as p:
            with pytest.raises(TaskLiteError, match="Resource instance"):
                p.register_resource("not_a_resource")  # type: ignore[arg-type]
            with pytest.raises(TaskLiteError, match="Resource instance"):
                p.register_resource(_SpyRuntime(lambda: None))  # type: ignore[arg-type]

    def test_rejects_reserved_names_without_calling_open(self):
        worker_res = _SpyResource("__workers__")
        reserved_res = _SpyResource("__internal__")

        with TaskLite(MemoryBackend()) as p:
            with pytest.raises(TaskLiteError, match="internal worker resource"):
                p.register_resource(worker_res)
            with pytest.raises(TaskLiteError, match="reserved"):
                p.register_resource(reserved_res)

        assert worker_res.open_calls == 0
        assert reserved_res.open_calls == 0

    @pytest.mark.parametrize("bad_name", ["", None, 42])
    def test_rejects_subclass_overridden_invalid_name_without_calling_open(
        self, bad_name: Any
    ):
        class BadNameResource(Resource):
            def __init__(self) -> None:
                super().__init__("valid_init")
                self.open_calls = 0

            @property
            def name(self) -> str:
                return bad_name  # type: ignore[return-value]

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.open_calls += 1
                return _SpyRuntime(wake)

        res = BadNameResource()
        with TaskLite(MemoryBackend()) as p:
            with pytest.raises(TaskLiteError, match="Resource name"):
                p.register_resource(res)
        assert res.open_calls == 0

    def test_rejects_duplicate_name_without_calling_open(self):
        first = _SpyResource("shared")
        second = _SpyResource("shared")

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(first)
            with pytest.raises(TaskLiteError, match="already registered"):
                p.register_resource(second)

        assert first.open_calls == 1
        assert second.open_calls == 0

    def test_rejects_while_running_or_closed_without_calling_open(self):
        res_running = _SpyResource("during_run")
        res_closed = _SpyResource("after_close")

        p = TaskLite(MemoryBackend())
        with running(p):
            with pytest.raises(TaskLiteError, match="register_resource"):
                p.register_resource(res_running)
        p.close()
        with pytest.raises(TaskLiteError, match="closed"):
            p.register_resource(res_closed)

        assert res_running.open_calls == 0
        assert res_closed.open_calls == 0

    @pytest.mark.parametrize("bad_return", [None, object(), {"not": "runtime"}])
    def test_open_returning_non_runtime_raises_tasklite_error(self, bad_return: Any):
        class BrokenOpenResource(Resource):
            def open(self, *, wake: Callable[[], None]) -> Any:
                return bad_return

        with TaskLite(MemoryBackend()) as p:
            with pytest.raises(TaskLiteError, match="ResourceRuntime"):
                p.register_resource(BrokenOpenResource("broken"))


# ── 3. 同配置实例注册到多个 TaskLite 隔离 ──────────────────────────────


class _QuotaRuntime(ResourceRuntime):
    def __init__(self, limit: float, wake: Callable[[], None]) -> None:
        self._limit = limit
        self._wake = wake
        self.used = 0.0
        self.total_acquired = 0.0

    def can_acquire(self, amount: float) -> Availability:
        if amount > self._limit:
            return Availability.impossible(f"amount {amount} > limit {self._limit}")
        if self.used + amount <= self._limit:
            return Availability.available()
        return Availability.unavailable()

    def acquire(self, amount: float) -> None:
        self.used += amount
        self.total_acquired += amount

    def release(self, amount: float) -> None:
        self.used = max(0.0, self.used - amount)
        self._wake()


class _QuotaResource(Resource):
    def __init__(self, name: str, /, *, limit: float) -> None:
        super().__init__(name)
        self._limit = limit
        self.runtimes: list[_QuotaRuntime] = []

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        rt = _QuotaRuntime(self._limit, wake)
        self.runtimes.append(rt)
        return rt


def test_same_resource_config_isolated_across_pipelines():
    """同一 Resource 配置注册到两个 TaskLite 实例时，两次 open() 产出独立账目。"""
    shared_custom = _QuotaResource("quota", limit=1.0)
    shared_cap = CapacityResource("cap", capacity=1.0)
    shared_interval = IntervalResource("rate", interval_seconds=0.01)

    with TaskLite(MemoryBackend()) as p1, TaskLite(MemoryBackend()) as p2:
        for pipe in (p1, p2):
            pipe.register_resource(shared_custom)
            pipe.register_resource(shared_cap)
            pipe.register_resource(shared_interval)
            pipe.register_task(
                Task("work", _ok_handler, resources={"quota": 1.0, "cap": 1.0, "rate": 1.0})
            )

        assert len(shared_custom.runtimes) == 2
        rt1, rt2 = shared_custom.runtimes
        assert rt1 is not rt2

        # 仅在 p1 执行作业，验证 p2 的运行时账目不受任何影响
        p1.enqueue(Job("work", "j1"))
        with in_process_workers(p1):
            p1.run(install_signals=False)

        assert rt1.total_acquired == 1.0
        assert rt1.used == 0.0
        assert rt2.total_acquired == 0.0
        assert rt2.used == 0.0

        # p2 独立运行作业也完全正常
        p2.enqueue(Job("work", "j2"))
        with in_process_workers(p2):
            p2.run(install_signals=False)

        assert rt2.total_acquired == 1.0
        assert rt1.total_acquired == 1.0


# ── 4. 自定义 Resource 完整三态流转 ───────────────────────────────────


class TestCustomResourceThreeStates:
    """自定义资源三态：available / 定时无轮询 / 无限等待不死锁 / impossible 级联无 Attempt。"""

    def test_timed_unavailable_uses_single_deadline_without_polling(self):
        class TimedRuntime(ResourceRuntime):
            def __init__(self) -> None:
                self.queries = 0
                self.queried = threading.Event()

            def can_acquire(self, amount: float) -> Availability:
                self.queries += 1
                self.queried.set()
                return Availability.unavailable(wait_seconds=3600.0)

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class TimedResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: TimedRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = TimedRuntime()
                return self.rt

        res = TimedResource("cooldown")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(res)
            p.register_task(Task("work", _ok_handler, resources={"cooldown": 1.0}))
            p.enqueue(Job("work", "j1"))

            wait_entered = threading.Event()
            observed_timeouts: list[float | None] = []

            def _run() -> None:
                with observe_wait(p, lambda _t: wait_entered.set()) as observed:
                    p.run(install_signals=False)
                    observed_timeouts.extend(observed)

            t = threading.Thread(target=_run)
            t.start()
            try:
                assert res.rt is not None
                assert res.rt.queried.wait(5.0)
                assert wait_entered.wait(5.0)
                assert res.rt.queries == 1
            finally:
                p.stop()
            t.join(timeout=5.0)

            assert not t.is_alive()
            assert observed_timeouts and observed_timeouts[-1] is not None
            assert observed_timeouts[-1] > 3000.0
            assert res.rt is not None and res.rt.queries == 1

    def test_indefinite_unavailable_waits_for_wake_without_deadlock(self):
        class GateRuntime(ResourceRuntime):
            def __init__(self, wake: Callable[[], None]) -> None:
                self._wake = wake
                self._ready = False

            def can_acquire(self, amount: float) -> Availability:
                if self._ready:
                    return Availability.available()
                return Availability.unavailable()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

            def open_gate(self) -> None:
                self._ready = True
                self._wake()

        class GateResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: GateRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = GateRuntime(wake)
                return self.rt

        gate = GateResource("gate")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(gate)
            p.register_task(Task("work", _ok_handler, resources={"gate": 1.0}))
            p.enqueue(Job("work", "j1"))

            wait_entered = threading.Event()

            def _on_wait(timeout: float | None) -> None:
                if timeout is None:
                    wait_entered.set()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, _on_wait):
                    p.run(install_signals=False)

            t = threading.Thread(target=_run)
            t.start()
            assert wait_entered.wait(5.0)
            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j1")
                assert rec is not None and rec["status"] == "pending"

            assert gate.rt is not None
            gate.rt.open_gate()
            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j1")
                assert rec is not None and rec["status"] == "succeeded"

    def test_impossible_fails_without_attempt_and_cascades_downstream(self):
        class MaxCapRuntime(ResourceRuntime):
            def can_acquire(self, amount: float) -> Availability:
                if amount > 5.0:
                    return Availability.impossible("requested amount exceeds hard ceiling")
                return Availability.available()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class MaxCapResource(Resource):
            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                return MaxCapRuntime()

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(MaxCapResource("vram"))
            p.register_task(Task("work", _ok_handler))
            p.enqueue(Job("work", "root", resources={"vram": 10.0}))
            p.enqueue(Job("work", "child", depends_on=["work::root"]))
            p.enqueue(Job("work", "ok_job", resources={"vram": 2.0}))

            with in_process_workers(p):
                p.run(install_signals=False)

            with StateSnapshot.open(p) as snap:
                root = snap.get_job("work::root")
                child = snap.get_job("work::child")
                ok_job = snap.get_job("work::ok_job")
                assert root is not None and root["status"] == "failed"
                assert child is not None and child["status"] == "failed"
                assert ok_job is not None and ok_job["status"] == "succeeded"
                assert list(snap.iter_attempts(job_uid="work::root")) == []
                assert list(snap.iter_attempts(job_uid="work::child")) == []


# ── 5. wake() 并发唤醒、check-to-wait 与跨 Run 隔离 ───────────────────


class TestWakeCallbackSemantics:
    """wake() 早醒、check-to-wait 不丢唤醒、Run 外安全 no-op 与跨 Run 隔离。"""

    def test_background_wake_interrupts_long_timer_early(self):
        class EarlyWakeRuntime(ResourceRuntime):
            def __init__(self, wake: Callable[[], None]) -> None:
                self._wake = wake
                self._ready = False

            def can_acquire(self, amount: float) -> Availability:
                if self._ready:
                    return Availability.available()
                return Availability.unavailable(wait_seconds=60.0)

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

            def trigger_ready(self) -> None:
                self._ready = True
                self._wake()

        class EarlyWakeResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: EarlyWakeRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = EarlyWakeRuntime(wake)
                return self.rt

        res = EarlyWakeResource("early")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(res)
            p.register_task(Task("work", _ok_handler, resources={"early": 1.0}))
            p.enqueue(Job("work", "j1"))

            wait_entered = threading.Event()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, lambda _t: wait_entered.set()):
                    p.run(install_signals=False)

            start = time.monotonic()
            t = threading.Thread(target=_run)
            t.start()
            assert wait_entered.wait(5.0)
            assert res.rt is not None
            res.rt.trigger_ready()
            t.join(timeout=5.0)
            elapsed = time.monotonic() - start

            assert not t.is_alive()
            assert elapsed < 5.0
            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j1")
                assert rec is not None and rec["status"] == "succeeded"

    def test_check_to_wait_race_never_loses_wake(self):
        """在 can_acquire 返回暂不可用之前由后台线程触发 wake()，主循环必须立即重查而不死等。"""

        class RaceRuntime(ResourceRuntime):
            def __init__(self, wake: Callable[[], None]) -> None:
                self._wake = wake
                self._ready = False
                self._triggered = False

            def can_acquire(self, amount: float) -> Availability:
                if self._ready:
                    return Availability.available()
                if not self._triggered:
                    self._triggered = True
                    # 模拟 check 与进入 wait 之间的窗口竞态：
                    # 后台线程在 can_acquire 返回前把状态切为就绪并调用 wake()，
                    # 但本次 can_acquire 仍返回旧快照 unavailable(wait_seconds=None)。
                    done = threading.Event()

                    def _bg_flip() -> None:
                        self._ready = True
                        self._wake()
                        done.set()

                    bg = threading.Thread(target=_bg_flip)
                    bg.start()
                    assert done.wait(5.0)
                    bg.join(timeout=5.0)
                return Availability.unavailable()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class RaceResource(Resource):
            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                return RaceRuntime(wake)

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(RaceResource("race"))
            p.register_task(Task("work", _ok_handler, resources={"race": 1.0}))
            p.enqueue(Job("work", "j1"))

            start = time.monotonic()
            with in_process_workers(p):
                p.run(install_signals=False)
            elapsed = time.monotonic() - start

            assert elapsed < 5.0
            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j1")
                assert rec is not None and rec["status"] == "succeeded"

    def test_wake_outside_run_is_safe_noop_and_does_not_leak_to_next_run(self):
        """Run 外调用 wake() 安全无操作，且旧 Run 后的通知不泄漏至新 Run。"""
        mgr = ResourceManager()
        wake = mgr.make_wake_callback()

        # 未绑定任何 RunNotifier 时安全 no-op
        wake()

        n1 = RunNotifier()
        mgr.bind_notifier(n1)
        assert n1.snapshot() == 0
        wake()
        assert n1.snapshot() == 1
        mgr.unbind_notifier()

        # 解绑后（Run 之间）调用 wake() 既不影响旧通知器，也不缓冲给新通知器
        wake()
        assert n1.snapshot() == 1

        n2 = RunNotifier()
        mgr.bind_notifier(n2)
        assert n2.snapshot() == 0
        mgr.unbind_notifier()

        # 端到端验证：Run1 结束后的多次 wake() 不会导致 Run2 的无限等待被提前误唤醒
        class TwoRunGateRuntime(ResourceRuntime):
            def __init__(self, wake_fn: Callable[[], None]) -> None:
                self.wake = wake_fn
                self.ready = True
                self.queries = 0

            def can_acquire(self, amount: float) -> Availability:
                self.queries += 1
                if self.ready:
                    return Availability.available()
                return Availability.unavailable()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class TwoRunGateResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: TwoRunGateRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = TwoRunGateRuntime(wake)
                return self.rt

        gate = TwoRunGateResource("two_run_gate")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(gate)
            p.register_task(Task("work", _ok_handler, resources={"two_run_gate": 1.0}))
            assert gate.rt is not None

            # Run 之前调用 wake() 安全 no-op
            gate.rt.wake()

            # Run 1 正常完成
            p.enqueue(Job("work", "j1"))
            with in_process_workers(p):
                p.run(install_signals=False)

            # Run 1 结束后多次调用 wake() 应安全 no-op 且不泄漏到 Run 2
            gate.rt.ready = False
            gate.rt.queries = 0
            for _ in range(5):
                gate.rt.wake()

            # Run 2 启动时处于 unavailable(None)，必须只查一次即安稳进入等待
            p.enqueue(Job("work", "j2"))
            wait_entered = threading.Event()

            def _run2() -> None:
                with in_process_workers(p), observe_wait(p, lambda _t: wait_entered.set()):
                    p.run(install_signals=False)

            t = threading.Thread(target=_run2)
            t.start()
            assert wait_entered.wait(5.0)
            assert gate.rt.queries == 1

            # 此时再唤醒，j2 顺利完成
            gate.rt.ready = True
            gate.rt.wake()
            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j2")
                assert rec is not None and rec["status"] == "succeeded"


# ── 6. 多资源复合等待语义 ─────────────────────────────────────────────


class TestCompositeWaitSemantics:
    """单作业依赖多个资源时的复合等待计算与端到端推进。"""

    def test_evaluate_composite_wait_rules(self):
        class FixedAvailabilityRuntime(ResourceRuntime):
            def __init__(self, result: Availability) -> None:
                self.result = result

            def can_acquire(self, amount: float) -> Availability:
                return self.result

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        # 两个定时资源 -> 取 max
        mgr_timed = ResourceManager(
            {
                "fast": FixedAvailabilityRuntime(Availability.unavailable(wait_seconds=1.5)),
                "slow": FixedAvailabilityRuntime(Availability.unavailable(wait_seconds=4.0)),
            }
        )
        ev_timed = mgr_timed.evaluate("t", {"fast": 1.0, "slow": 1.0})
        assert ev_timed.is_available is False
        assert ev_timed.is_impossible is False
        assert ev_timed.wait_time == 4.0

        # 定时 + 无限等待（两种顺序）-> 统一取 inf，避免无意义提前空醒
        for order in (("timed", "event"), ("event", "timed")):
            mgr_mix = ResourceManager(
                {
                    "timed": FixedAvailabilityRuntime(Availability.unavailable(wait_seconds=0.5)),
                    "event": FixedAvailabilityRuntime(Availability.unavailable()),
                }
            )
            declared = [(name, 1.0) for name in order]
            ev_mix = mgr_mix.evaluate("t", declared)
            assert ev_mix.is_available is False
            assert ev_mix.is_impossible is False
            assert ev_mix.wait_time == float("inf")

        # 暂不可用 + impossible -> 立即短路返回 impossible
        mgr_imp = ResourceManager(
            {
                "event": FixedAvailabilityRuntime(Availability.unavailable()),
                "broken": FixedAvailabilityRuntime(Availability.impossible("bad")),
            }
        )
        ev_imp = mgr_imp.evaluate("t", {"event": 1.0, "broken": 1.0})
        assert ev_imp.is_available is False
        assert ev_imp.is_impossible is True
        assert ev_imp.reason == "bad"

    def test_composite_timed_and_indefinite_end_to_end(self):
        """单作业同时依赖定时资源与事件资源时先无限等待不空醒，wake 后按剩余定时推进。"""

        class TimedGateRuntime(ResourceRuntime):
            def __init__(self, initial_wait: float) -> None:
                self._deadline = time.monotonic() + initial_wait
                self.queries = 0

            def set_remaining(self, seconds: float) -> None:
                self._deadline = time.monotonic() + seconds

            def can_acquire(self, amount: float) -> Availability:
                self.queries += 1
                remaining = self._deadline - time.monotonic()
                if remaining <= 0:
                    return Availability.available()
                return Availability.unavailable(wait_seconds=remaining)

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class EventGateRuntime(ResourceRuntime):
            def __init__(self, wake: Callable[[], None]) -> None:
                self._wake = wake
                self._ready = False

            def can_acquire(self, amount: float) -> Availability:
                if self._ready:
                    return Availability.available()
                return Availability.unavailable()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

            def signal_ready(self) -> None:
                self._ready = True
                self._wake()

        class TimedGateResource(Resource):
            def __init__(self, name: str, initial_wait: float) -> None:
                super().__init__(name)
                self._initial_wait = initial_wait
                self.rt: TimedGateRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = TimedGateRuntime(self._initial_wait)
                return self.rt

        class EventGateResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: EventGateRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = EventGateRuntime(wake)
                return self.rt

        timed = TimedGateResource("timed", initial_wait=0.05)
        event = EventGateResource("event")

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(timed)
            p.register_resource(event)
            p.register_task(Task("work", _ok_handler, resources={"timed": 1.0, "event": 1.0}))
            p.enqueue(Job("work", "j1"))

            first_wait_entered = threading.Event()
            observed_waits: list[float | None] = []

            def _on_wait(timeout: float | None) -> None:
                observed_waits.append(timeout)
                if len(observed_waits) == 1:
                    first_wait_entered.set()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, _on_wait):
                    p.run(install_signals=False)

            t = threading.Thread(target=_run)
            t.start()

            # 第一阶段：因 event 处于 wait_seconds=None，综合等待必为 None (inf)；
            # 即使超过 timed 初始的 0.05s，也不得无意义提前空醒重查。
            assert first_wait_entered.wait(5.0)
            assert observed_waits[0] is None
            time.sleep(0.12)
            assert timed.rt is not None and timed.rt.queries == 1

            # 设定 timed 剩余等待为 0.25s，释放 event 并 wake；主循环须按剩余定时推进并最终完成
            timed.rt.set_remaining(0.25)
            assert event.rt is not None
            event.rt.signal_ready()

            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                rec = snap.get_job("work::j1")
                assert rec is not None and rec["status"] == "succeeded"
            # 第二次等待（wake 后重查）必须为有限剩余定时，而非无限等待或作业执行超时
            assert len(observed_waits) >= 2
            second_wait = observed_waits[1]
            assert second_wait is not None and 0.0 < second_wait <= 0.30


# ── 7. 主线程串行调用断言与框架级故障 ─────────────────────────────────


class TestSerialMainThreadAndFaultHandling:
    """主线程串行调用不变式与非法返回值/异常触发 Run 级故障。"""

    def test_protocol_methods_run_serially_on_control_thread(self):
        class ThreadAuditRuntime(ResourceRuntime):
            def __init__(self, wake: Callable[[], None]) -> None:
                self._wake = wake
                self._used = 0.0
                self._active_calls = 0
                self.overlap_detected = False
                self.thread_ids: list[int] = []

            def _enter(self) -> None:
                self.thread_ids.append(threading.get_ident())
                self._active_calls += 1
                if self._active_calls > 1:
                    self.overlap_detected = True

            def _exit(self) -> None:
                self._active_calls -= 1

            def can_acquire(self, amount: float) -> Availability:
                self._enter()
                try:
                    if self._used + amount <= 2.0:
                        return Availability.available()
                    return Availability.unavailable()
                finally:
                    self._exit()

            def acquire(self, amount: float) -> None:
                self._enter()
                try:
                    self._used += amount
                finally:
                    self._exit()

            def release(self, amount: float) -> None:
                self._enter()
                try:
                    self._used = max(0.0, self._used - amount)
                    self._wake()
                finally:
                    self._exit()

        class ThreadAuditResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.rt: ThreadAuditRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = ThreadAuditRuntime(wake)
                return self.rt

        audit = ThreadAuditResource("audit")
        control_tid = threading.get_ident()
        with TaskLite(MemoryBackend(), max_workers=2) as p:
            p.register_resource(audit)
            p.register_task(Task("work", _ok_handler, resources={"audit": 1.0}))
            for idx in range(5):
                p.enqueue(Job("work", f"j{idx}"))

            with in_process_workers(p):
                p.run(install_signals=False)

        assert audit.rt is not None
        assert audit.rt.overlap_detected is False
        assert audit.rt.thread_ids
        assert set(audit.rt.thread_ids) == {control_tid}

    @pytest.mark.parametrize("bad_return", [True, None, {"is_available": True}, 1])
    def test_can_acquire_returning_non_availability_fails_run(self, bad_return: Any):
        class InvalidReturnRuntime(ResourceRuntime):
            def can_acquire(self, amount: float) -> Any:
                return bad_return

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class InvalidReturnResource(Resource):
            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                return InvalidReturnRuntime()

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(InvalidReturnResource("bad_ret"))
            p.register_task(Task("work", _ok_handler, resources={"bad_ret": 1.0}))
            p.enqueue(Job("work", "j1"))
            with pytest.raises(TaskLiteError, match="Availability"):
                p.run(install_signals=False)

    @pytest.mark.parametrize("phase", ["can_acquire", "acquire", "release"])
    def test_custom_resource_exceptions_propagate_as_run_fault(self, phase: str):
        class ExplodingRuntime(ResourceRuntime):
            def can_acquire(self, amount: float) -> Availability:
                if phase == "can_acquire":
                    raise ValueError("can_acquire boom")
                return Availability.available()

            def acquire(self, amount: float) -> None:
                if phase == "acquire":
                    raise ValueError("acquire boom")

            def release(self, amount: float) -> None:
                if phase == "release":
                    raise ValueError("release boom")

        class ExplodingResource(Resource):
            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                return ExplodingRuntime()

        with TaskLite(MemoryBackend()) as p:
            p.register_resource(ExplodingResource("boom"))
            p.register_task(Task("work", _ok_handler, resources={"boom": 1.0}))
            p.enqueue(Job("work", "j1"))
            with in_process_workers(p):
                with pytest.raises(ValueError, match=f"{phase} boom"):
                    p.run(install_signals=False)


# ── 8. 跨 Run 状态保持与 close() 生命周期 ─────────────────────────────


class TestLifecycleAcrossRunsAndClose:
    """跨 Run 保持运行时实例与状态；close() 统一清理且容错。"""

    def test_runtime_state_persists_across_runs_without_reopen(self):
        class StatefulRuntime(ResourceRuntime):
            def __init__(self) -> None:
                self.acquire_count = 0
                self.release_count = 0

            def can_acquire(self, amount: float) -> Availability:
                return Availability.available()

            def acquire(self, amount: float) -> None:
                self.acquire_count += 1

            def release(self, amount: float) -> None:
                self.release_count += 1

        class StatefulResource(Resource):
            def __init__(self, name: str) -> None:
                super().__init__(name)
                self.open_count = 0
                self.rt: StatefulRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.open_count += 1
                self.rt = StatefulRuntime()
                return self.rt

        res = StatefulResource("stateful")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(res)
            p.register_task(Task("work", _ok_handler, resources={"stateful": 1.0}))

            p.enqueue(Job("work", "run1_job"))
            with in_process_workers(p):
                p.run(install_signals=False)

            p.enqueue(Job("work", "run2_job"))
            with in_process_workers(p):
                p.run(install_signals=False)

        assert res.open_count == 1
        assert res.rt is not None
        assert res.rt.acquire_count == 2
        assert res.rt.release_count == 2

    def test_close_invokes_all_custom_resources_idempotently_and_isolates_errors(self):
        events: list[str] = []

        class ClosingRuntime(ResourceRuntime):
            def __init__(self, label: str, *, fail: bool = False) -> None:
                self._label = label
                self._fail = fail
                self.close_calls = 0

            def can_acquire(self, amount: float) -> Availability:
                return Availability.available()

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

            def close(self) -> None:
                self.close_calls += 1
                events.append(self._label)
                if self._fail:
                    raise RuntimeError(f"{self._label} close failed")

        class ClosingResource(Resource):
            def __init__(self, name: str, *, fail: bool = False) -> None:
                super().__init__(name)
                self._fail = fail
                self.rt: ClosingRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = ClosingRuntime(self.name, fail=self._fail)
                return self.rt

        r1 = ClosingResource("r1", fail=True)
        r2 = ClosingResource("r2", fail=False)

        p = TaskLite(MemoryBackend())
        p.register_resource(r1)
        p.register_resource(r2)

        # 第一次 close()：即使 r1.close() 抛异常，r2.close() 与 TaskLite 关闭仍须完成
        p.close()
        assert p.closed is True
        assert events == ["r1", "r2"]
        assert r1.rt is not None and r1.rt.close_calls == 1
        assert r2.rt is not None and r2.rt.close_calls == 1

        # 重复 close() 幂等，不得重复调用资源 close()
        p.close()
        assert r1.rt.close_calls == 1
        assert r2.rt.close_calls == 1

    def test_context_manager_exit_closes_custom_resource(self):
        spy = _SpyResource("ctx_res")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(spy)
            assert len(spy.runtimes) == 1
            assert spy.runtimes[0].closed is False

        assert spy.runtimes[0].closed is True


# ── 9. 资源等待与下游依赖 / Exclude / 依赖环交互 ────────────────────────


class _EventGateRuntime(ResourceRuntime):
    """测试辅助：初始暂不可用（wait_seconds=None），调用 signal_ready() 后变为可用并 wake()。"""

    def __init__(self, wake: Callable[[], None]) -> None:
        self._wake = wake
        self._ready = False
        self.queries = 0

    def can_acquire(self, amount: float) -> Availability:
        self.queries += 1
        if self._ready:
            return Availability.available()
        return Availability.unavailable()

    def acquire(self, amount: float) -> None:
        pass

    def release(self, amount: float) -> None:
        pass

    def signal_ready(self) -> None:
        self._ready = True
        self._wake()


class _EventGateResource(Resource):
    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.rt: _EventGateRuntime | None = None

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        self.rt = _EventGateRuntime(wake)
        return self.rt


class TestResourceWaitWithDownstreamDependencies:
    """上游等待事件型或复合资源且存在下游依赖时，不得误触 0.5s 缺口轮询或全队列熔断。"""

    def test_event_wait_with_downstream_dependency_does_not_deadlock_or_poll(self):
        gate = _EventGateResource("gate")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(gate)
            p.register_task(Task("upstream", _ok_handler, resources={"gate": 1.0}))
            p.register_task(Task("downstream", _ok_handler))
            p.enqueue(Job("upstream", "a"))
            p.enqueue(Job("downstream", "b", depends_on=["upstream::a"]))

            first_wait = threading.Event()
            observed_waits: list[float | None] = []

            def _on_wait(timeout: float | None) -> None:
                observed_waits.append(timeout)
                first_wait.set()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, _on_wait):
                    p.run(install_signals=False)

            t = threading.Thread(target=_run)
            t.start()
            assert first_wait.wait(5.0)
            # 必须直接进入无限等待（None），而非 0.5s 缺口重试轮询
            assert observed_waits[0] is None
            assert gate.rt is not None and gate.rt.queries == 1
            with StateSnapshot.open(p) as snap:
                up_rec = snap.get_job("upstream::a")
                dn_rec = snap.get_job("downstream::b")
                assert up_rec is not None and up_rec["status"] == "pending"
                assert dn_rec is not None and dn_rec["status"] == "pending"

            gate.rt.signal_ready()
            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                up_rec = snap.get_job("upstream::a")
                dn_rec = snap.get_job("downstream::b")
                assert up_rec is not None and up_rec["status"] == "succeeded"
                assert dn_rec is not None and dn_rec["status"] == "succeeded"

    def test_composite_inf_wait_with_downstream_dependency_zero_spurious_wake(self):
        class TimedRuntime(ResourceRuntime):
            def __init__(self, initial_wait: float) -> None:
                self._deadline = time.monotonic() + initial_wait
                self.queries = 0

            def set_remaining(self, seconds: float) -> None:
                self._deadline = time.monotonic() + seconds

            def can_acquire(self, amount: float) -> Availability:
                self.queries += 1
                remaining = self._deadline - time.monotonic()
                if remaining <= 0:
                    return Availability.available()
                return Availability.unavailable(wait_seconds=remaining)

            def acquire(self, amount: float) -> None:
                pass

            def release(self, amount: float) -> None:
                pass

        class TimedResource(Resource):
            def __init__(self, name: str, initial_wait: float) -> None:
                super().__init__(name)
                self._initial_wait = initial_wait
                self.rt: TimedRuntime | None = None

            def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
                self.rt = TimedRuntime(self._initial_wait)
                return self.rt

        timed = TimedResource("timed", initial_wait=0.05)
        event = _EventGateResource("event")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(timed)
            p.register_resource(event)
            p.register_task(
                Task("upstream", _ok_handler, resources={"timed": 1.0, "event": 1.0})
            )
            p.register_task(Task("downstream", _ok_handler))
            p.enqueue(Job("upstream", "a"))
            p.enqueue(Job("downstream", "b", depends_on=["upstream::a"]))

            first_wait = threading.Event()
            observed_waits: list[float | None] = []

            def _on_wait(timeout: float | None) -> None:
                observed_waits.append(timeout)
                first_wait.set()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, _on_wait):
                    p.run(install_signals=False)

            t = threading.Thread(target=_run)
            t.start()
            assert first_wait.wait(5.0)
            assert observed_waits[0] is None
            # 超过 timed 初始 0.05s 仍不提前空醒，也不落入 0.5s 缺口轮询
            time.sleep(0.12)
            assert timed.rt is not None and timed.rt.queries == 1

            timed.rt.set_remaining(0.15)
            assert event.rt is not None
            event.rt.signal_ready()
            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                assert (snap.get_job("upstream::a") or {}).get("status") == "succeeded"
                assert (snap.get_job("downstream::b") or {}).get("status") == "succeeded"
            assert len(observed_waits) >= 2
            second_wait = observed_waits[1]
            assert second_wait is not None and 0.0 < second_wait <= 0.25

    def test_event_wait_with_downstream_coexists_with_exclude_and_real_cycle(self):
        from tasklite.selection import Exclude

        gate = _EventGateResource("gate")
        with TaskLite(MemoryBackend()) as p:
            p.register_resource(gate)
            p.register_task(Task("upstream", _ok_handler, resources={"gate": 1.0}))
            p.register_task(Task("downstream", _ok_handler))
            p.register_task(Task("excluded", _ok_handler))
            p.register_task(Task("cyc", _ok_handler))

            p.enqueue(Job("upstream", "a"))
            p.enqueue(Job("downstream", "b", depends_on=["upstream::a"]))
            p.enqueue(Job("excluded", "e"))
            # 经公开 API 构造独立依赖环（cyc::c1 <-> cyc::c2）：
            # 必须被立即熔断，同时不得破坏等待中的 upstream->downstream 链
            p.enqueue(Job("cyc", "c1"))
            p.enqueue(Job("cyc", "c2", depends_on=["cyc::c1"]))
            with p.edit(apply=True) as tx:
                tx.replace("cyc::c1", Job("cyc", "c1"), status="succeeded")
            p.enqueue(Job("cyc", "c1", depends_on=["cyc::c2"]))

            wait_entered = threading.Event()
            observed_waits: list[float | None] = []

            def _on_wait(timeout: float | None) -> None:
                observed_waits.append(timeout)
                wait_entered.set()

            def _run() -> None:
                with in_process_workers(p), observe_wait(p, _on_wait):
                    p.run(exclude=Exclude(task_type="excluded"), install_signals=False)

            t = threading.Thread(target=_run)
            t.start()
            assert wait_entered.wait(5.0)
            assert observed_waits[0] is None

            # 真实依赖环已被熔断，而等待资源的链与被排除作业均保持 pending
            with StateSnapshot.open(p) as snap:
                assert (snap.get_job("cyc::c1") or {}).get("status") == "failed"
                assert (snap.get_job("cyc::c2") or {}).get("status") == "failed"
                assert (snap.get_job("upstream::a") or {}).get("status") == "pending"
                assert (snap.get_job("downstream::b") or {}).get("status") == "pending"
                assert (snap.get_job("excluded::e") or {}).get("status") == "pending"

            assert gate.rt is not None
            gate.rt.signal_ready()
            t.join(timeout=5.0)
            assert not t.is_alive()

            with StateSnapshot.open(p) as snap:
                assert (snap.get_job("upstream::a") or {}).get("status") == "succeeded"
                assert (snap.get_job("downstream::b") or {}).get("status") == "succeeded"
                assert (snap.get_job("excluded::e") or {}).get("status") == "pending"
