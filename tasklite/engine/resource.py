"""内部资源体系：CapacityLimiter / IntervalLimiter / ResourceManager 与事件等待。

ResourceManager 是统一资源管理器深模块：资源注册表（Dict-like）、
Task 默认资源单点合并、三态可用性评估（可用、暂不可用、明确不可满足）、
串行连续获取与释放、每 Run 通知器绑定与线程安全唤醒闭包分发。
"""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, MutableMapping
from dataclasses import dataclass
from typing import Any

from ..exceptions import TaskLiteError
from ..models.job import WORKER_RESOURCE
from ..models.task import TaskRegistry
from ..resource import (
    Availability,
    ResourceRuntime,
    _validate_capacity,
    _validate_interval_seconds,
    _validate_resource_name,
)

logger = logging.getLogger("tasklite")


class IntervalLimiter(ResourceRuntime):
    """控制操作频率，每次获准后下次至少等待 interval_seconds * amount。

    本次获取获准后，下次获取至少等待 interval_seconds * amount，任务结束不返还时间配额。
    首次可立即获取；用量影响后续等待。
    """

    def __init__(self, name: str, *, interval_seconds: float) -> None:
        self.name = _validate_resource_name(name)
        self.interval_seconds = _validate_interval_seconds(interval_seconds)
        self.next_available = time.monotonic()

    def can_acquire(self, amount: float) -> Availability:
        if amount < 0:
            raise TaskLiteError(f"amount must be non-negative, got {amount}")
        now = time.monotonic()
        if now >= self.next_available:
            return Availability.available()
        return Availability.unavailable(wait_seconds=self.next_available - now)

    def acquire(self, amount: float) -> None:
        if amount < 0:
            raise TaskLiteError(f"amount must be non-negative, got {amount}")
        now = time.monotonic()
        base_time = max(now, self.next_available)
        self.next_available = base_time + (self.interval_seconds * amount)

    def release(self, amount: float) -> None:
        """时间片消费不可撤销，完成不退时间配额（no-op）。"""

    def __repr__(self) -> str:
        return f"IntervalLimiter(name={self.name!r}, interval_seconds={self.interval_seconds})"


class CapacityLimiter(ResourceRuntime):
    """控制并发量，如最多 4 个并发 worker 或 8000 MB 显存。"""

    def __init__(
        self,
        name: str,
        *,
        capacity: float,
        wake: Callable[[], None] | None = None,
    ) -> None:
        self.name = _validate_resource_name(name)
        self.capacity = _validate_capacity(capacity)
        self._wake = wake
        self.used = 0.0
        self.release_overruns = 0

    def can_acquire(self, amount: float) -> Availability:
        if amount < 0:
            raise TaskLiteError(f"amount must be non-negative, got {amount}")
        if amount > self.capacity:
            return Availability.impossible(
                f"amount {amount} exceeds resource capacity {self.capacity}"
            )
        if self.used + amount <= self.capacity:
            return Availability.available()
        # 容量不足，等待其他任务释放通知（无周期轮询）
        return Availability.unavailable()

    def acquire(self, amount: float) -> None:
        if amount < 0:
            raise TaskLiteError(f"amount must be non-negative, got {amount}")
        if amount > self.capacity:
            raise TaskLiteError(
                f"amount {amount} exceeds resource capacity {self.capacity}"
            )
        if self.used + amount > self.capacity:
            raise TaskLiteError(
                f"Resource '{self.name}' capacity exceeded: {self.used} + {amount} > {self.capacity}"
            )
        self.used += amount

    def release(self, amount: float) -> None:
        if amount < 0:
            raise TaskLiteError(f"amount must be non-negative, got {amount}")
        if amount > self.used:
            self.release_overruns += 1
            logger.warning(
                f"Resource '{self.name}' underflow: release({amount}) > used({self.used}). "
                f"Possible double-release. Clamping to 0."
            )
        self.used = max(0.0, self.used - amount)
        if self._wake is not None:
            self._wake()

    def __repr__(self) -> str:
        return (
            f"CapacityLimiter(name={self.name!r}, used={self.used}, "
            f"capacity={self.capacity})"
        )


@dataclass(frozen=True)
class ResourceEvaluation:
    """资源可用性与死锁归因评估结果（不可变值对象）。"""

    is_available: bool
    wait_time: float
    is_unknown: bool = False
    is_impossible: bool = False
    unknown_name: str | None = None
    reason: str | None = None


class RunNotifier:
    """内部运行期唤醒通知器。

    保证 check-to-wait 间通知不丢失：版本序号（generation counter）与 threading.Event。
    """

    def __init__(self) -> None:
        self._event = threading.Event()
        self._seq = 0
        self._lock = threading.Lock()

    def notify(self) -> None:
        """从任意线程安全调用，唤醒主控制线程。"""
        with self._lock:
            self._seq += 1
            self._event.set()

    def snapshot(self) -> int:
        """在开始检查调度/资源条件前记录当前通知序号。"""
        with self._lock:
            return self._seq

    _WAIT_SLICE_SECONDS: float = 0.1

    def wait(self, last_seq: int, timeout: float | None = None) -> bool:
        """如果快照后已有新通知，立即返回 True；否则进入有界切片等待。

        POSIX 与 Windows 统一按 <= 0.1s 切片循环等待，确保长超时或无限等待期间
        也能在 100ms 内交回控制权以响应信号或外部唤醒。
        """
        with self._lock:
            if self._seq != last_seq:
                return True
            self._event.clear()
        if timeout is not None and timeout <= self._WAIT_SLICE_SECONDS:
            if timeout > 0 and self._event.wait(timeout=timeout):
                return True
            with self._lock:
                return self._seq != last_seq or self._event.is_set()
        if timeout is None:
            while True:
                if self._event.wait(timeout=self._WAIT_SLICE_SECONDS):
                    return True
                with self._lock:
                    if self._seq != last_seq or self._event.is_set():
                        return True
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                with self._lock:
                    return self._seq != last_seq or self._event.is_set()
            if self._event.wait(timeout=min(self._WAIT_SLICE_SECONDS, remaining)):
                return True
            with self._lock:
                if self._seq != last_seq or self._event.is_set():
                    return True

    def clear(self) -> None:
        with self._lock:
            self._event.clear()


class ResourceManager(MutableMapping[str, ResourceRuntime]):
    """统一资源管理器深模块。

    统一负责：
    1. 资源注册表与生命周期管理（Dict-like 访问与统一关闭）；
    2. Task 默认资源与 Job 声明资源的单点合并；
    3. 三态可用性与合法性评估（可用、暂不可用、明确不可满足）；
    4. 串行连续获取与异常安全释放；
    5. 每 Run 通知机制绑定与线程安全唤醒闭包分发。
    """

    def __init__(
        self,
        resources: Mapping[str, ResourceRuntime] | None = None,
        tasks: TaskRegistry | Mapping[str, Any] | None = None,
    ) -> None:
        self._resources: dict[str, ResourceRuntime] = (
            dict(resources) if resources is not None else {}
        )
        self.tasks: TaskRegistry | Mapping[str, Any] = (
            tasks if tasks is not None else {}
        )
        self._notifier: RunNotifier | None = None
        self._notifier_lock = threading.Lock()

    def bind_notifier(self, notifier: RunNotifier) -> None:
        """按 Run 绑定通知器，旧通知不作用于新 Run。"""
        with self._notifier_lock:
            self._notifier = notifier

    def unbind_notifier(self) -> None:
        """解除通知器绑定（不清空资源内部状态）。"""
        with self._notifier_lock:
            self._notifier = None

    def notify(self) -> None:
        """主动触发主进程唤醒（仅在活跃 Run 绑定通知器时生效，Run 外安全空操作）。"""
        # 在 _notifier_lock 内调用叶子锁 RunNotifier.notify()，保证 unbind_notifier()
        # 返回后不会有在途旧唤醒泄漏到下一次 Run。
        with self._notifier_lock:
            if self._notifier is not None:
                self._notifier.notify()

    def make_wake_callback(self) -> Callable[[], None]:
        """返回供资源运行时使用的线程安全唤醒闭包。"""
        def _wake() -> None:
            self.notify()

        return _wake

    def close_all(self) -> None:
        """遍历已注册资源统一调用 close()，单资源异常不阻塞其余资源关闭。"""
        for name, res in list(self._resources.items()):
            try:
                res.close()
            except Exception as exc:
                logger.warning(f"Resource '{name}' close() failed: {exc}")

    def __getitem__(self, key: str) -> ResourceRuntime:
        return self._resources[key]

    def __setitem__(self, key: str, value: ResourceRuntime) -> None:
        self._resources[key] = value

    def __delitem__(self, key: str) -> None:
        del self._resources[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._resources)

    def __len__(self) -> int:
        return len(self._resources)

    def __contains__(self, key: object) -> bool:
        return key in self._resources

    def effective_resources(
        self,
        task_type: str,
        declared_resources: Mapping[str, float]
        | Iterable[tuple[str, float]]
        | None = None,
    ) -> dict[str, float]:
        """合并 Task 默认资源与 Job 声明资源（声明值覆盖默认值）。"""
        if declared_resources is None or isinstance(declared_resources, Mapping):
            base: dict[str, float] = dict(declared_resources or {})
        else:
            base = dict(declared_resources)
        task = self.tasks.get(task_type)
        defaults = (
            getattr(task, "resources", None) if task is not None else None
        )
        if not defaults:
            return base
        return {**defaults, **base}

    def _resolve_runtime_resources(
        self,
        task_type: str,
        declared_resources: Mapping[str, float]
        | Iterable[tuple[str, float]]
        | None = None,
    ) -> dict[str, float]:
        if declared_resources is None or isinstance(declared_resources, Mapping):
            base: dict[str, float] = dict(declared_resources or {})
        else:
            base = dict(declared_resources)
        if WORKER_RESOURCE in base:
            return base
        return self.effective_resources(task_type, base)

    def evaluate(
        self,
        task_type: str,
        declared_resources: Mapping[str, float]
        | Iterable[tuple[str, float]]
        | None = None,
    ) -> ResourceEvaluation:
        """评估作业所需资源的可用性与合法性（三态：可用、暂不可用、明确不可满足）。"""
        eff = self._resolve_runtime_resources(task_type, declared_resources)
        max_wait = 0.0
        has_waiting = False
        has_indefinite_wait = False
        for res_name, amount in eff.items():
            res = self._resources.get(res_name)
            if res is None:
                return ResourceEvaluation(
                    is_available=False,
                    wait_time=float("inf"),
                    is_unknown=True,
                    is_impossible=True,
                    unknown_name=res_name,
                    reason=f"Resource '{res_name}' is not registered",
                )
            query = res.can_acquire(amount)
            if not isinstance(query, Availability):
                raise TaskLiteError(
                    f"Resource '{res_name}' can_acquire() must return an Availability instance, "
                    f"got {type(query).__name__}"
                )
            if query.is_impossible:
                return ResourceEvaluation(
                    is_available=False,
                    wait_time=float("inf"),
                    is_impossible=True,
                    reason=query.reason or f"Resource '{res_name}' impossible",
                )
            if not query.is_available:
                has_waiting = True
                if query.wait_seconds is None:
                    has_indefinite_wait = True
                else:
                    max_wait = max(max_wait, query.wait_seconds)

        if has_waiting:
            # 只要任一暂不可用资源在等外部事件唤醒（wait_seconds=None），整体等待取 inf，
            # 避免被同作业的其他定时资源无意义提前空醒；全为有限等待时取最大值。
            wait_time = float("inf") if has_indefinite_wait else max_wait
            return ResourceEvaluation(
                is_available=False,
                wait_time=wait_time,
            )
        return ResourceEvaluation(
            is_available=True,
            wait_time=0.0,
        )

    def acquire_all(
        self,
        task_type: str,
        declared_resources: Mapping[str, float]
        | Iterable[tuple[str, float]]
        | None = None,
        *,
        job_uid: str | None = None,
    ) -> list[tuple[str, float]]:
        """主控制线程连续逐项获取资源（异常属 Run 级框架故障直接上抛）。"""
        eff = self._resolve_runtime_resources(task_type, declared_resources)
        acquired: list[tuple[str, float]] = []
        for res_name, amount in eff.items():
            res = self._resources.get(res_name)
            if res is None:
                raise KeyError(f"Resource '{res_name}' not registered")
            res.acquire(amount)
            acquired.append((res_name, amount))
        return acquired

    def release_all(
        self,
        acquired: Iterable[tuple[str, float]],
        *,
        job_uid: str | None = None,
    ) -> None:
        """主控制线程连续释放已获取资源（异常属 Run 级框架故障直接上抛）。"""
        for item in acquired:
            try:
                res_name, amount = item
            except (TypeError, ValueError):
                continue
            res = self._resources.get(res_name)
            if res is None:
                continue
            res.release(amount)

    def can_acquire_worker(self, amount: float = 1.0) -> Availability:
        """检查工作者槽位可用性。"""
        worker_res = self._resources.get(WORKER_RESOURCE)
        if worker_res is None:
            return Availability.available()
        return worker_res.can_acquire(amount)


__all__ = [
    "Availability",
    "ResourceRuntime",
    "IntervalLimiter",
    "CapacityLimiter",
    "ResourceEvaluation",
    "ResourceManager",
    "RunNotifier",
]
