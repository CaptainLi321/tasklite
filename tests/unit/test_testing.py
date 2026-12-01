"""tasklite.testing 官方测试辅助工具单元测试。"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from tasklite import FileSpec, Job, JobContext, MemoryBackend, StateSnapshot, TaskLite, TaskLiteError, TaskResult, Task
from tasklite.backend.memory import InMemoryStateBackend
from tasklite.engine.admission import ImmediateRequeuePolicy, TriggerRegistry
from tasklite.engine.channel import ExecutionChannel
from tasklite.engine.config import RunConfig
from tasklite.engine.governor import DeadlockGovernor
from tasklite.engine.resource import CapacityLimiter, ResourceManager
from tasklite.engine.runtime import EngineRuntime
from tasklite.models.job import WORKER_RESOURCE
from tasklite.models.task import TaskRegistry
import tasklite.testing as testing_mod
from tasklite._testing_internal import (
    get_resource,
    inject_resource,
    seed_running_job,
)
from tasklite.testing import (
    FakeClock,
    InProcessWorkerLauncher,
    cursor_updates,
    fake_ctx,
    in_process_workers,
    monotonic_clock,
    observe_wait,
    patch_authorizer,
    patch_cleanup,
    running,
    spawned_jobs,
)
from tasklite.models.trigger import BUILTIN_TRIGGER_FUNCTIONS


def _job(task_type="fetch", job_id="j1"):
    return Job(task_type, job_id)


def _make_runtime() -> EngineRuntime:
    """最小 EngineRuntime 装配（InMemory 后端零 IO）。"""
    resources = ResourceManager()
    resources[WORKER_RESOURCE] = CapacityLimiter(WORKER_RESOURCE, capacity=2.0)
    return EngineRuntime(
        config=RunConfig.resolve(
            backend=InMemoryStateBackend(),
            resources=resources,
            tasks=TaskRegistry(),
            channel=ExecutionChannel(),
            governor=DeadlockGovernor(),
            trigger_registry=TriggerRegistry(functions=BUILTIN_TRIGGER_FUNCTIONS),
            requeue_policy=ImmediateRequeuePolicy(),
        )
    )


class TestFakeCtxBasics:
    """默认构造与游标语义。"""

    def test_default_state_empty(self):
        job = _job()
        ctx = fake_ctx(job)
        assert ctx.job is job
        assert ctx.attempt_no == 1
        assert not hasattr(ctx, "has_succeeded")
        assert not hasattr(ctx, "has_failed")
        assert not hasattr(ctx, "succeeded_or_failed_job_uids")
        assert ctx.get_cursor("any") is None

        ctx3 = fake_ctx(job, attempt_no=3, failures=["other::1"])
        assert ctx3.attempt_no == 3
        with pytest.raises(AttributeError):
            ctx3.attempt_no = 4  # type: ignore[misc]
        for bad_attempt in (0, -1, True, "2"):
            with pytest.raises(TaskLiteError, match="attempt_no"):
                fake_ctx(job, attempt_no=bad_attempt)  # type: ignore[arg-type]
        for removed_kw in ({"failed": ["a::1"]}, {"artifacts": {}}):
            with pytest.raises(TypeError):
                fake_ctx(job, **removed_kw)  # type: ignore[call-arg]

    def test_cursors_mapping_visible_and_isolated(self):
        ctx = fake_ctx(_job(), cursors={"high_water": "2026-01-01"})
        assert ctx.get_cursor("high_water") == "2026-01-01"
        ctx.set_cursor("high_water", "2026-02-01")
        updates = cursor_updates(ctx)
        assert updates["high_water"] == "2026-02-01"
        updates["mutated"] = "external"
        assert "mutated" not in cursor_updates(ctx)

    def test_spawn_appends_and_returns_shallow_copy(self):
        ctx = fake_ctx(_job())
        child = _job("fetch", "child")
        ctx.spawn(child)
        jobs = spawned_jobs(ctx)
        assert jobs == [child]
        jobs.append(_job("fetch", "extra"))
        assert spawned_jobs(ctx) == [child]

    def test_helper_type_guards(self):
        with pytest.raises(TypeError, match="JobContext"):
            spawned_jobs("not_ctx")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="JobContext"):
            cursor_updates("not_ctx")  # type: ignore[arg-type]


class TestFakeCtxTmpRootAndBaseDir:
    """tmp_root 与 base_dir 模式提供隔离临时基准路径。"""

    def test_tmp_root_creates_isolated_subdirs(self, tmp_path):
        ctx1 = fake_ctx(_job(), tmp_root=tmp_path)
        ctx2 = fake_ctx(_job(), tmp_root=tmp_path)
        p1 = ctx1.declare_file("out", FileSpec("out.json", role="output"))
        p2 = ctx2.declare_file("out", FileSpec("out.json", role="output"))
        assert p1.parent.parent == tmp_path
        assert p2.parent.parent == tmp_path
        assert p1.parent != p2.parent
        assert not (p1.parent / "ipc").exists()

    def test_resources_keyword_is_rejected(self):
        with pytest.raises(TypeError, match="resources"):
            fake_ctx(_job(), resources=["api_known"])  # type: ignore[call-arg]

    def test_direct_base_dir_forwarded(self, tmp_path):
        root = tmp_path / "root"
        ctx = fake_ctx(_job(), base_dir=str(root))
        assert ctx.declare_file("out", FileSpec("a.txt", role="output")) == root / "a.txt"


class TestRunningHandle:
    """running 句柄：置位/复位/目标解析。"""

    def test_sets_and_clears_flag_on_runtime(self):
        rt = _make_runtime()
        assert rt.is_running is False
        with running(rt) as yielded:
            assert yielded is rt
            assert rt.is_running is True
        assert rt.is_running is False

    def test_unwraps_wrapper_to_runtime(self):
        rt = _make_runtime()
        holder = SimpleNamespace(_runtime=rt, is_running=rt.is_running)
        with running(holder) as yielded:
            assert yielded is rt
            assert rt.is_running is True
        assert rt.is_running is False

    def test_flag_cleared_on_exception(self):
        rt = _make_runtime()
        with pytest.raises(RuntimeError, match="boom"):
            with running(rt):
                raise RuntimeError("boom")
        assert rt.is_running is False


class TestFakeCtxFilesAndResults:
    """文件声明、游标与结果测试支持。"""

    def test_predeclared_files_and_file_path(self, tmp_path):
        src_path = tmp_path / "input.txt"
        src_path.write_text("hello", encoding="utf-8")
        job = Job("t", "j1", files={"src": FileSpec("input.txt", role="input")})
        ctx = fake_ctx(job, base_dir=tmp_path)
        assert ctx.file_path("src") == src_path

    def test_declare_file_and_file_path(self, tmp_path):
        job = Job("t", "j1")
        ctx = fake_ctx(job, base_dir=tmp_path)
        p = ctx.declare_file("out", FileSpec("output.csv", role="output"))
        assert p == tmp_path / "output.csv"
        assert ctx.file_path("out") == p

    def test_minimal_handler_usage_with_fake_ctx(self, tmp_path):
        in_file = tmp_path / "source.json"
        in_file.write_text('{"records": 42}', encoding="utf-8")

        def sample_handler(j: Job, c: JobContext) -> TaskResult:
            f = c.file_path("input_data")
            cur = c.get_cursor("step")
            c.set_cursor("step", "2")
            return TaskResult.success(metadata={"file_size": f.stat().st_size, "prev_step": cur})

        job = Job("process", "1", files={"input_data": FileSpec(str(in_file), role="input")})
        ctx = fake_ctx(job, cursors={"step": "1"})
        result = sample_handler(job, ctx)
        assert result.metadata["file_size"] > 0
        assert result.metadata["prev_step"] == "1"
        assert cursor_updates(ctx)["step"] == "2"

    def test_missing_input_raises_file_not_found_error(self, tmp_path):
        job = Job("read", "1", files={"src": FileSpec(tmp_path / "missing.txt", role="input")})
        with pytest.raises(FileNotFoundError, match="Missing input file"):
            fake_ctx(job, base_dir=tmp_path)

        ctx = fake_ctx(Job("read", "2"), base_dir=tmp_path)
        with pytest.raises(FileNotFoundError, match="Missing input file"):
            ctx.declare_file("src", FileSpec("missing.txt", role="input"))


class TestFakeCtxAuthorizationAndInvariants:
    """测试 fake 不绕过授权与状态事实。"""

    def test_unauthorized_artifact_reference_rejected(self):
        spec = FileSpec.from_output(producer_uid="prod::1", output_name="report", role="input")
        job = Job("consume", "c1", depends_on=[])
        ctx = fake_ctx(job)
        with pytest.raises(TaskLiteError, match="not in explicit direct depends_on"):
            ctx.declare_file("input_art", spec)

    def test_predeclared_artifact_reference_without_depends_on_rejected(self, tmp_path):
        out_file = tmp_path / "report.txt"
        out_file.write_text("ok", encoding="utf-8")
        spec = FileSpec.from_output(producer_uid="prod::1", output_name="report", role="input")
        job = Job("consume", "c1", depends_on=[], files={"input_art": spec})
        with pytest.raises(TaskLiteError, match="not in explicit direct depends_on"):
            fake_ctx(
                job,
                successes=["prod::1"],
                files={"input_art": FileSpec(out_file, role="input")},
            )

    def test_test_context_does_not_delete_in_protected_roots(self, tmp_path):
        state_dir = tmp_path / "state"
        state_dir.mkdir(parents=True, exist_ok=True)
        target_file = state_dir / "db.sqlite"
        target_file.write_text("protected", encoding="utf-8")

        ctx = fake_ctx(Job("clean", "1"), protected_roots=(state_dir,))
        with pytest.raises(TaskLiteError, match="protected root"):
            ctx.declare_file(
                "del",
                FileSpec(target_file, role="output", delete_existing=True),
            )
        assert target_file.read_text(encoding="utf-8") == "protected"

        predeclared = Job(
            "clean",
            "2",
            files={"out": FileSpec(target_file, role="output")},
        )
        with pytest.raises(TaskLiteError, match="protected root"):
            fake_ctx(predeclared, protected_roots=(state_dir,))

        outside = tmp_path / "work" / "out.txt"
        allowed_ctx = fake_ctx(Job("clean", "3"), protected_roots=(state_dir,), base_dir=tmp_path)
        assert allowed_ctx.declare_file("out", FileSpec(outside, role="output")) == outside

    def test_unregistered_spawn_dependency_rejected(self):
        ctx = fake_ctx(Job("parent", "p1"))
        bad_child = Job("child", "c1", depends_on=["other::nonexistent"])
        with pytest.raises(TaskLiteError, match="non-existent, future, or cross-worker dependency"):
            ctx.spawn(bad_child)

    def test_unserializable_spawn_payload_rejected(self):
        ctx = fake_ctx(Job("parent", "p1"))
        bad_child = Job("child", "c1")
        object.__setattr__(bad_child, "_payload", {"func": lambda x: x})
        with pytest.raises(TaskLiteError, match="payload.func"):
            ctx.spawn(bad_child)


def _echo_worker_handler(job: Job, ctx: JobContext) -> TaskResult:
    return TaskResult.success(metadata={"job_id": job.job_id})


class TestTestingPublicSurface:
    """tasklite.testing 公开导出面收敛契约：仅 11 项且不留旧名或内部借道符号。"""

    def test_all_and_removed_symbols(self):
        expected = [
            "FakeClock",
            "InProcessWorkerLauncher",
            "cursor_updates",
            "fake_ctx",
            "in_process_workers",
            "monotonic_clock",
            "observe_wait",
            "patch_authorizer",
            "patch_cleanup",
            "running",
            "spawned_jobs",
        ]
        assert testing_mod.__all__ == expected
        for removed in (
            "authorizer",
            "cleanup_hook",
            "get_resource",
            "inject_resource",
            "seed_running_job",
        ):
            assert removed not in testing_mod.__all__
            assert not hasattr(testing_mod, removed), f"tasklite.testing 不应残留 {removed}"


class TestPatchAndInProcessWorkersHandles:
    """patch_authorizer、patch_cleanup 与 in_process_workers 官方测试句柄。"""

    def test_patch_authorizer_restores_original_on_exit_and_exception(self):
        with TaskLite(MemoryBackend()) as pipeline:
            initial = lambda p, k: False  # noqa: E731
            with patch_authorizer(pipeline, initial) as store:
                assert store.authorizer is initial
                with pytest.raises(RuntimeError, match="boom"):
                    with patch_authorizer(pipeline, lambda p, k: True):
                        assert store.authorizer("x", "file") is True
                        raise RuntimeError("boom")
                assert store.authorizer is initial
            with patch_authorizer(pipeline, None) as restored_store:
                assert restored_store.authorizer is None

    def test_in_process_workers_runs_and_restores_context(self):
        with TaskLite(MemoryBackend(), max_workers=1) as pipeline:
            assert not hasattr(pipeline, "_process_context")
            assert not hasattr(pipeline._channel, "_process_context")
            orig_launcher = pipeline._channel.launcher
            pipeline.register_task(Task("echo", _echo_worker_handler))
            pipeline.enqueue(Job("echo", "item"))
            with in_process_workers(pipeline):
                assert pipeline._channel.launcher is not orig_launcher
                pipeline.run(install_signals=False)
            assert pipeline._channel.launcher is orig_launcher
            with StateSnapshot.open(pipeline) as snap:
                record = snap.get_job("echo::item")
                assert record is not None
                assert record["status"] == "succeeded"

    def test_in_process_workers_accepts_custom_launcher_and_rejects_non_launcher(self):
        with TaskLite(MemoryBackend(), max_workers=1) as pipeline:
            orig_launcher = pipeline._channel.launcher
            custom = InProcessWorkerLauncher()
            with in_process_workers(pipeline, custom):
                assert pipeline._channel.launcher is custom
            assert pipeline._channel.launcher is orig_launcher

            with pytest.raises(TypeError, match="WorkerLauncher"):
                with in_process_workers(pipeline, object):  # type: ignore[arg-type]
                    pass
            assert pipeline._channel.launcher is orig_launcher

    def test_in_process_launcher_prepare_does_not_bind_pipe_sender_before_release(self):
        """prepare 阶段不得提前变异 job_context 绑定，保持与子进程启动器两阶段对称。"""
        import threading
        from tasklite.engine._worker_runtime import WorkerLaunchSpec

        job = Job("echo", "prepared")
        ctx = fake_ctx(job)
        assert ctx._pipe_sender is None
        spec = WorkerLaunchSpec(
            handler=_echo_worker_handler,
            job=job,
            job_context=ctx,
            execution_id="run.1",
            timeout_seconds=10.0,
            run_id="run",
            attempt_no=1,
        )
        launcher = InProcessWorkerLauncher()
        prepared = launcher.prepare(spec, on_message=None, cancel_event=threading.Event())
        try:
            assert ctx._pipe_sender is None
            assert ctx._reply_receiver is None
        finally:
            prepared.abort()

    def test_patch_cleanup_observes_and_restores_adapter(self, tmp_path):
        target = tmp_path / "temp.txt"
        target.write_text("data", encoding="utf-8")
        with TaskLite(MemoryBackend()) as pipeline:
            seen: list[str] = []

            def intercept(original, path, **kwargs):
                seen.append(path)
                return original(path, **kwargs)

            with patch_cleanup(pipeline, intercept):
                assert pipeline._runtime.store.path_policy.delete(target) is True
            assert seen == [str(target)]
            assert not target.exists()

            second = tmp_path / "second.txt"
            second.write_text("keep", encoding="utf-8")
            with patch_cleanup(pipeline, OSError("disk read-only")):
                with pytest.raises(OSError, match="disk read-only"):
                    pipeline._runtime.store.path_policy.delete(second)
            assert second.exists()
            assert pipeline._runtime.store.path_policy.delete(second) is True
            assert not second.exists()

    def test_observe_wait_and_monotonic_clock_restore_on_exit(self):
        import time

        rt = _make_runtime()
        original_wait = rt._wait
        events: list[float | None] = []
        with observe_wait(rt, events.append) as timeouts:
            rt._notifier.notify()
            rt._wait(0.01, last_seq=0)
        assert events == [0.01]
        assert timeouts == [0.01]
        assert rt._wait == original_wait

        before = time.monotonic()
        with monotonic_clock(start=500.0) as clock:
            assert isinstance(clock, FakeClock)
            assert time.monotonic() == 500.0
            assert clock.advance(2.5) == 502.5
            assert time.monotonic() == 502.5
            clock.set(600.0)
            assert time.monotonic() == 600.0
        assert time.monotonic() >= before

    def test_resource_and_seed_running_job_helpers(self):
        from tasklite.resource import CapacityResource as PublicCapacity

        with TaskLite(MemoryBackend()) as pipeline:
            pipeline.register_resource(PublicCapacity("disk", capacity=2.0))
            disk = get_resource(pipeline, "disk")
            assert disk.capacity == 2.0

            replacement = CapacityLimiter("disk", capacity=5.0)
            with inject_resource(pipeline, "disk", replacement) as injected:
                assert injected is replacement
                assert get_resource(pipeline, "disk") is replacement
            assert get_resource(pipeline, "disk") is disk

            extra = CapacityLimiter("ephemeral", capacity=1.0)
            with inject_resource(pipeline, "ephemeral", extra):
                assert get_resource(pipeline, "ephemeral") is extra
            with pytest.raises(KeyError):
                get_resource(pipeline, "ephemeral")

            pipeline.register_task(Task("echo", _echo_worker_handler))
            pipeline.enqueue(Job("echo", "r1"))
            attempt_no = seed_running_job(
                pipeline,
                "echo::r1",
                execution_id="run_seed.1",
                run_id="run_seed",
                started_at="2026-09-01T00:00:00Z",
            )
            assert attempt_no == 1
            with StateSnapshot.open(pipeline) as snap:
                row = snap.get_job("echo::r1")
                assert row is not None and row["status"] == "running"
                assert row["run_id"] == "run_seed"
                assert row["attempt_no"] == 1
