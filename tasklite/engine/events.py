"""引擎内部事件总线：五类不可变只读生命周期通知。

本模块属于引擎内部架构接缝，不导出至公开根包。设计铁律：
1. 仅承载单向只读通知事件，严禁返回值控制流与运行态查询聚合；
2. ``emit()`` 始终遍历当前事件类型的全部订阅者快照，绝不中途短路；
   若多个订阅者抛出异常，保留首个 ``BaseException`` 并在全部订阅者执行完毕后再上抛，
   确保任何观察者异常都不会阻断核心清理订阅者（如 ``clear_all`` / ``clear_execution``）；
3. 订阅表按事件类型存放不可变 ``tuple`` 快照，保证跨线程 ``RunStopping`` 广播无遍历竞态。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from .in_flight import InFlightJob
from .types import StopMode

E = TypeVar("E")


@dataclass(frozen=True)
class RunStarted:
    """运行循环启动通知（携带本轮分配的 run_id，裸调用 run_loop 时可为 None）。"""

    run_id: str | None = None


@dataclass(frozen=True)
class RunStopping:
    """停机请求生效后的只读通知（停机收敛句柄终止已由控制钩子同步完成）。"""

    stop_mode: StopMode


@dataclass(frozen=True)
class JobSpawned:
    """在途作业已完成放行与在飞原子登记后的只读通知。"""

    entry: InFlightJob


@dataclass(frozen=True)
class ExecutionSettled:
    """在途执行完成事务提交并注销在飞索引后的只读通知。"""

    execution_id: str | None
    job_uid: str


@dataclass(frozen=True)
class RunAborted:
    """异常退出清扫完成资源释放与在飞注销后的只读通知。"""


class EngineEventBus:
    """引擎内部同步单向只读事件总线（零返回值控制流，防短路异常聚合）。"""

    def __init__(self) -> None:
        self._subscribers: dict[type[object], tuple[Callable[[Any], None], ...]] = {}

    def subscribe(
        self,
        event_type: type[E],
        handler: Callable[[E], None],
    ) -> None:
        """为指定事件类型追加订阅回调（装配期在主线程调用，写时复制为不可变 tuple）。"""
        existing = self._subscribers.get(event_type, ())
        self._subscribers[event_type] = (*existing, handler)

    def emit(self, event: object) -> None:
        """向该事件类型的全部订阅者广播事件；遍历完所有订阅者后再上抛首个异常。"""
        handlers = self._subscribers.get(type(event), ())
        first_error: BaseException | None = None
        for handler in handlers:
            try:
                handler(event)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error


__all__ = [
    "EngineEventBus",
    "ExecutionSettled",
    "JobSpawned",
    "RunAborted",
    "RunStarted",
    "RunStopping",
]
