"""派发 IPC 载荷体积预算测试：锁定 ``JobContext`` 不随历史档案规模线性膨胀。

历史 ``succeeded`` / ``failed`` / ``pending`` 作业数量增长到数千条时，
派发给单个工作子进程的 ``JobContext`` 序列化字节数必须保持常数级，
防止再次误将全量 UID 集合注入子进程执行上下文。
"""
from __future__ import annotations

import pickle
import threading
from typing import Any

from tasklite import Job, MemoryBackend, Task, TaskLite, TaskResult
from tasklite.engine.launcher import PreparedWorker, WorkerLaunchSpec
from tasklite.testing import InProcessWorkerLauncher, in_process_workers


_HISTORY_SIZE = 5_000
_MAX_GROWTH_BYTES = 512


def _noop_handler(job: Job, ctx: Any) -> TaskResult:
    return TaskResult.success()


class _RecordingLauncher(InProcessWorkerLauncher):
    """拦截 ``prepare`` 阶段尚未绑定 Pipe 的 ``JobContext`` 并记录其 pickle 字节数。"""

    def __init__(self) -> None:
        super().__init__()
        self.ctx_pickle_sizes: dict[str, int] = {}

    def prepare(
        self,
        spec: WorkerLaunchSpec,
        *,
        on_message: Any,
        cancel_event: threading.Event,
    ) -> PreparedWorker:
        self.ctx_pickle_sizes[spec.job.uid] = len(pickle.dumps(spec.job_context))
        return super().prepare(spec, on_message=on_message, cancel_event=cancel_event)


def _measure_dispatch_ctx_bytes(history_count: int) -> int:
    launcher = _RecordingLauncher()
    with TaskLite(MemoryBackend(), max_workers=1) as pipeline:
        pipeline.register_task(Task("work", _noop_handler))
        pipeline.register_task(Task("probe", _noop_handler))
        if history_count > 0:
            with pipeline.edit(apply=True, note="seed history") as tx:
                for i in range(history_count):
                    status = "succeeded" if i % 5 != 0 else "failed"
                    tx.add(Job("work", f"item_{i:06d}"), status=status)
        pipeline.enqueue(Job("probe", "single"))
        with in_process_workers(pipeline, launcher=launcher):
            pipeline.run()
    assert "probe::single" in launcher.ctx_pickle_sizes
    return launcher.ctx_pickle_sizes["probe::single"]


def test_dispatch_context_pickle_size_constant_with_archive_size() -> None:
    """5,000 条历史终态档案下，派发 ``JobContext`` pickle 体积相对空库保持常数级。"""
    baseline_bytes = _measure_dispatch_ctx_bytes(0)
    large_archive_bytes = _measure_dispatch_ctx_bytes(_HISTORY_SIZE)

    assert large_archive_bytes <= baseline_bytes + _MAX_GROWTH_BYTES, (
        f"JobContext 派发 pickle 体积疑似随历史档案线性膨胀："
        f"空库 {baseline_bytes} B vs {_HISTORY_SIZE} 条历史 {large_archive_bytes} B"
    )
