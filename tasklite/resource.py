"""tasklite.resource: 公开资源协议与内置资源模块。

导出 ``Availability``（三态查询结果值对象）、``Resource``（配置基类）、
``ResourceRuntime``（运行时协议基类）以及内置资源配置
``CapacityResource`` 与 ``IntervalResource``。
"""
from __future__ import annotations

import math
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any, final

from .exceptions import TaskLiteError

_AVAILABILITY_CONSTRUCT_TOKEN = object()


def _validate_resource_name(name: str) -> str:
    if not isinstance(name, str) or not name:
        raise TaskLiteError(f"Resource name must be a non-empty string, got {name!r}")
    return name


def _validate_interval_seconds(interval_seconds: float) -> float:
    if not isinstance(interval_seconds, (int, float)) or isinstance(interval_seconds, bool):
        raise TaskLiteError(
            f"interval_seconds must be a number, got {type(interval_seconds).__name__}"
        )
    if not math.isfinite(interval_seconds) or interval_seconds <= 0:
        raise TaskLiteError(
            f"interval_seconds must be finite and > 0, got {interval_seconds!r}"
        )
    return float(interval_seconds)


def _validate_capacity(capacity: float) -> float:
    if not isinstance(capacity, (int, float)) or isinstance(capacity, bool):
        raise TaskLiteError(
            f"capacity must be a number, got {type(capacity).__name__} ({capacity!r})"
        )
    if not math.isfinite(capacity) or capacity < 0:
        raise TaskLiteError(f"capacity must be finite and >= 0, got {capacity!r}")
    return float(capacity)


def _validate_wait_seconds(wait_seconds: float | None) -> float | None:
    if wait_seconds is None:
        return None
    if not isinstance(wait_seconds, (int, float)) or isinstance(wait_seconds, bool):
        raise TaskLiteError(
            f"wait_seconds must be a number or None, got {type(wait_seconds).__name__}"
        )
    if not math.isfinite(wait_seconds) or wait_seconds <= 0:
        raise TaskLiteError(
            f"wait_seconds must be finite and > 0, got {wait_seconds!r}"
        )
    return float(wait_seconds)


def _validate_reason(reason: str | None) -> str | None:
    if reason is None:
        return None
    if not isinstance(reason, str):
        raise TaskLiteError(
            f"reason must be a str or None, got {type(reason).__name__}"
        )
    return reason


@final
class Availability:
    """资源可用性三态查询结果（不可变值对象）。

    禁止直接调用 ``Availability(...)`` 构造，必须经以下类方法创建：
    - ``Availability.available()``：当前可用；
    - ``Availability.unavailable(wait_seconds=...)``：暂不可用（定时等待或等待 ``wake()``）；
    - ``Availability.impossible(reason=...)``：明确不可满足（作业直接失败且不产生 Attempt）。
    """

    __slots__ = ("_is_available", "_is_impossible", "_wait_seconds", "_reason")

    _is_available: bool
    _is_impossible: bool
    _wait_seconds: float | None
    _reason: str | None

    def __init__(
        self,
        _token: object = None,
        *,
        is_available: bool = False,
        is_impossible: bool = False,
        wait_seconds: float | None = None,
        reason: str | None = None,
    ) -> None:
        if _token is not _AVAILABILITY_CONSTRUCT_TOKEN:
            raise TaskLiteError(
                "Availability cannot be instantiated directly; "
                "use Availability.available(), Availability.unavailable(), "
                "or Availability.impossible()"
            )
        object.__setattr__(self, "_is_available", is_available)
        object.__setattr__(self, "_is_impossible", is_impossible)
        object.__setattr__(self, "_wait_seconds", wait_seconds)
        object.__setattr__(self, "_reason", reason)

    @classmethod
    def available(cls) -> Availability:
        """构造「当前可用」结果。"""
        return cls(
            _AVAILABILITY_CONSTRUCT_TOKEN,
            is_available=True,
            is_impossible=False,
            wait_seconds=None,
            reason=None,
        )

    @classmethod
    def unavailable(cls, *, wait_seconds: float | None = None) -> Availability:
        """构造「暂不可用」结果。

        ``wait_seconds`` 为正有限数时按单截止点定时等待；为 ``None`` 时等待
        ``wake()`` 主动唤醒且不触发周期轮询或死锁误判。
        """
        validated_wait = _validate_wait_seconds(wait_seconds)
        return cls(
            _AVAILABILITY_CONSTRUCT_TOKEN,
            is_available=False,
            is_impossible=False,
            wait_seconds=validated_wait,
            reason=None,
        )

    @classmethod
    def impossible(cls, reason: str | None = None) -> Availability:
        """构造「明确不可满足」结果。"""
        validated_reason = _validate_reason(reason)
        return cls(
            _AVAILABILITY_CONSTRUCT_TOKEN,
            is_available=False,
            is_impossible=True,
            wait_seconds=None,
            reason=validated_reason,
        )

    @property
    def is_available(self) -> bool:
        """资源当前是否可用。"""
        return self._is_available

    @property
    def is_impossible(self) -> bool:
        """资源请求是否永久不可满足。"""
        return self._is_impossible

    @property
    def wait_seconds(self) -> float | None:
        """预计可再次检查的等待秒数（仅暂不可用且已知恢复时刻时为正浮点数）。"""
        return self._wait_seconds

    @property
    def reason(self) -> str | None:
        """不可满足时的可选说明。"""
        return self._reason

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("Availability is immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("Availability is immutable")

    def __eq__(self, other: object) -> bool:
        if type(other) is not Availability:
            return NotImplemented
        return (
            self._is_available == other._is_available
            and self._is_impossible == other._is_impossible
            and self._wait_seconds == other._wait_seconds
            and self._reason == other._reason
        )

    def __hash__(self) -> int:
        return hash(
            (
                self._is_available,
                self._is_impossible,
                self._wait_seconds,
                self._reason,
            )
        )

    def __repr__(self) -> str:
        if self._is_available:
            return "Availability.available()"
        if self._is_impossible:
            return f"Availability.impossible(reason={self._reason!r})"
        return f"Availability.unavailable(wait_seconds={self._wait_seconds!r})"


class ResourceRuntime(ABC):
    """公开资源运行时协议基类。

    由 ``Resource.open(wake=...)`` 返回并绑定到单个 ``TaskLite`` 实例。
    ``can_acquire``、``acquire``、``release`` 均由主控制线程串行调用；
    外部状态变化可通过 ``open()`` 注入的 ``wake`` 回调从任意线程安全唤醒主循环。
    """

    @abstractmethod
    def can_acquire(self, amount: float) -> Availability:
        """查询当前是否可获取 ``amount`` 个单位的资源，返回三态 ``Availability``。"""

    @abstractmethod
    def acquire(self, amount: float) -> None:
        """占用 ``amount`` 个单位的资源。"""

    @abstractmethod
    def release(self, amount: float) -> None:
        """归还 ``amount`` 个单位的资源（作业终结时由框架调用）。"""

    def close(self) -> None:
        """释放运行时持有的外部资源（默认无操作，由 ``TaskLite.close()`` 统一调用）。"""


class Resource(ABC):
    """公开资源配置基类。

    配置对象本身应保持无状态或只读，每次注册到 ``TaskLite`` 时通过
    ``open(wake=...)`` 构造独立的 ``ResourceRuntime`` 实例。
    """

    def __init__(self, name: str, /) -> None:
        self._name = _validate_resource_name(name)

    @property
    def name(self) -> str:
        """资源唯一名称。"""
        return self._name

    @abstractmethod
    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        """创建绑定到单次注册生命周期的独立运行时实例。"""


@final
class IntervalResource(Resource):
    """间隔限流资源规格：每次获准后，下次获取至少等待 ``interval_seconds * amount``。"""

    def __init__(self, name: str, /, *, interval_seconds: float) -> None:
        super().__init__(name)
        self._interval_seconds = _validate_interval_seconds(interval_seconds)

    @property
    def interval_seconds(self) -> float:
        return self._interval_seconds

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        # 延迟导入避免顶层公开模块与引擎内部模块循环依赖。
        from .engine.resource import IntervalLimiter

        return IntervalLimiter(self._name, interval_seconds=self._interval_seconds)

    def __repr__(self) -> str:
        return (
            f"IntervalResource(name={self._name!r}, "
            f"interval_seconds={self._interval_seconds})"
        )


@final
class CapacityResource(Resource):
    """容量并发资源规格：控制最大同时占用上限（如并发数或显存配额）。"""

    def __init__(self, name: str, /, *, capacity: float) -> None:
        super().__init__(name)
        self._capacity = _validate_capacity(capacity)

    @property
    def capacity(self) -> float:
        return self._capacity

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        # 延迟导入避免顶层公开模块与引擎内部模块循环依赖。
        from .engine.resource import CapacityLimiter

        return CapacityLimiter(self._name, capacity=self._capacity, wake=wake)

    def __repr__(self) -> str:
        return (
            f"CapacityResource(name={self._name!r}, "
            f"capacity={self._capacity})"
        )


__all__ = [
    "Availability",
    "CapacityResource",
    "IntervalResource",
    "Resource",
    "ResourceRuntime",
]
