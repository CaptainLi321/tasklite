"""tasklite.resource: 内置资源公开模块。

导出 CapacityResource 与 IntervalResource 配置规格。
内部调度协议（can_acquire/acquire/release 与通知机制）由引擎内部管理，
不作为公开接口暴露。
"""
from __future__ import annotations

import math
from typing import final

from .exceptions import TaskLiteError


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


@final
class IntervalResource:
    """间隔限流资源规格：每次获准后，下次获取至少等待 ``interval_seconds * amount``。"""

    def __init__(self, name: str, /, *, interval_seconds: float) -> None:
        self._name = _validate_resource_name(name)
        self._interval_seconds = _validate_interval_seconds(interval_seconds)

    @property
    def name(self) -> str:
        return self._name

    @property
    def interval_seconds(self) -> float:
        return self._interval_seconds

    def __repr__(self) -> str:
        return (
            f"IntervalResource(name={self._name!r}, "
            f"interval_seconds={self._interval_seconds})"
        )


@final
class CapacityResource:
    """容量并发资源规格：控制最大同时占用上限（如并发数或显存配额）。"""

    def __init__(self, name: str, /, *, capacity: float) -> None:
        self._name = _validate_resource_name(name)
        self._capacity = _validate_capacity(capacity)

    @property
    def name(self) -> str:
        return self._name

    @property
    def capacity(self) -> float:
        return self._capacity

    def __repr__(self) -> str:
        return (
            f"CapacityResource(name={self._name!r}, "
            f"capacity={self._capacity})"
        )


__all__ = [
    "CapacityResource",
    "IntervalResource",
]
