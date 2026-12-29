import sys
import tempfile
from pathlib import Path

# 确保仓库根目录在 sys.path 中
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# 1. 基础模块与类型求值验证
import tasklite
from tasklite import (
    TaskLite, SQLiteBackend, MemoryBackend, Task, Job, JobContext, FileSpec, TaskResult, StateSnapshot, TaskLiteError,
)
from tasklite.resource import (
    Availability,
    CapacityResource,
    IntervalResource,
    Resource,
    ResourceRuntime,
)
from tasklite.utils.encoding import (
    encode_identifier,
    encode_content_id,
)
from tasklite.engine.admission import TriggerRegistry, RequeuePolicy, RequeuePlan
from tasklite.engine.resource import ResourceManager, ResourceEvaluation
from tasklite.engine.in_flight import InFlightTracker, InFlightJob
from tasklite.models.state import PipelineState
from tasklite.backend.sqlite_backend import SQLiteStateBackend

def handler_a(job, ctx):
    val = job.payload.get("val")
    return TaskResult.success(metadata={"result": f"processed_{val}"})


def handler_retry(job, ctx):
    if ctx.attempt_no < 2:
        return TaskResult.retry(message="transient failure")
    return TaskResult.success()


class _MatrixQuotaRuntime(ResourceRuntime):
    def __init__(self, limit: float, wake) -> None:
        self._limit = limit
        self._used = 0.0
        self._wake = wake
        self.closed = False

    def can_acquire(self, amount: float) -> Availability:
        if amount > self._limit:
            return Availability.impossible("exceeds limit")
        if self._used + amount <= self._limit:
            return Availability.available()
        return Availability.unavailable()

    def acquire(self, amount: float) -> None:
        self._used += amount

    def release(self, amount: float) -> None:
        self._used = max(0.0, self._used - amount)
        self._wake()

    def close(self) -> None:
        self.closed = True


class _MatrixQuotaResource(Resource):
    def __init__(self, name: str, /, *, limit: float) -> None:
        super().__init__(name)
        self._limit = limit
        self.runtimes: list[_MatrixQuotaRuntime] = []

    def open(self, *, wake) -> ResourceRuntime:
        rt = _MatrixQuotaRuntime(self._limit, wake)
        self.runtimes.append(rt)
        return rt


def main():
    print(f"Executing with Python {sys.version}")

    # 1. 基础模块与类型求值验证
    import typing
    hints = typing.get_type_hints(TaskLite.run)
    assert "return" in hints
    print("✓ Type hints evaluated successfully.")

    # 2. 端到端管线运行验证（多进程、依赖拓扑、瞬态重试、内置与自定义资源管理、持久化）
    custom_res = _MatrixQuotaResource("custom_quota", limit=2.0)
    with tempfile.TemporaryDirectory() as tmpdir:
        with TaskLite(SQLiteBackend(Path(tmpdir) / "matrix.db"), max_workers=2) as pipeline:
            pipeline.register_resource(CapacityResource("gpu", capacity=2.0))
            pipeline.register_resource(IntervalResource("api", interval_seconds=0.05))
            pipeline.register_resource(custom_res)

            pipeline.register_task(Task("task_a", handler_a, resources={"gpu": 1.0, "custom_quota": 1.0}))
            pipeline.register_task(Task("task_retry", handler_retry))

            j1 = Job("task_a", "job_1", payload={"val": 42}, resources={"api": 1.0})
            j2 = Job(
                "task_retry",
                "job_2",
                payload={},
                max_retries_per_run=2,
                depends_on=["task_a::job_1"],
            )

            pipeline.enqueue(j1)
            pipeline.enqueue(j2)
            pipeline.run()

            with StateSnapshot.open(pipeline) as snap:
                job_a = snap.get_job("task_a::job_1")
                job_retry = snap.get_job("task_retry::job_2")
                assert job_a is not None
                assert job_a["status"] == "succeeded"
                assert job_a["result"]["metadata"]["result"] == "processed_42"
                assert job_retry is not None
                assert job_retry["status"] == "succeeded"
                assert list(snap.iter_jobs(status="failed")) == []

    assert len(custom_res.runtimes) == 1
    assert custom_res.runtimes[0].closed is True
    print("✓ End-to-end multi-process execution passed.")


if __name__ == "__main__":
    main()
