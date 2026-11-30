"""异常体系与传播契约测试：公开 TaskLiteError、已移除旧异常面与底层异常原样传播。"""
from __future__ import annotations

from pathlib import Path
import os
import sqlite3
import traceback

import pytest

import tasklite
from tasklite import FileSpec, Job, MemoryBackend, SQLiteBackend, StateSnapshot, TaskLite, TaskLiteError, TaskResult, Task
from tasklite.backend import sqlite_backend as sqlite_backend_module
from tasklite.backend.sqlite_backend import SQLiteStateBackend
import tasklite.exceptions as exc_mod
from tasklite.testing import fake_ctx


def _handle(job, ctx):
    return TaskResult.success()


def _assert_original_error(caught, original, last_frame):
    assert caught.value is original
    assert traceback.extract_tb(caught.value.__traceback__)[-1].name == last_frame
    assert caught.value.__cause__ is None


class TestPublicExceptionSurface:
    """公开异常仅保留 TaskLiteError，旧异常与错误分类已从公开面移除。"""

    def test_tasklite_error_is_exception_subclass(self):
        assert issubclass(TaskLiteError, Exception)
        assert TaskLiteError is tasklite.TaskLiteError
        assert exc_mod.__all__ == ["TaskLiteError"]

    @pytest.mark.parametrize(
        "removed_name",
        [
            "PipelineError",
            "RetryError",
            "FatalError",
            "RateLimitHit",
            "ErrorClassifier",
            "ErrorCategory",
            "ErrorClassification",
            "ERR_MAX_RETRIES",
            "ERR_NO_HANDLER",
            "FATAL_EXCEPTIONS",
            "TRANSIENT_EXCEPTIONS",
        ],
    )
    def test_removed_symbols_not_in_public_surface(self, removed_name: str):
        assert not hasattr(tasklite, removed_name)
        assert removed_name not in tasklite.__all__
        assert not hasattr(exc_mod, removed_name)

    def test_non_public_signals_inherit_base_exception_not_exception(self):
        """exceptions 模块内非公开信号均须逃逸 except Exception。"""
        internal_signals = [
            obj
            for name, obj in vars(exc_mod).items()
            if isinstance(obj, type)
            and issubclass(obj, BaseException)
            and name not in exc_mod.__all__
        ]
        assert internal_signals, "应存在内部崩溃信号类"
        for signal_cls in internal_signals:
            assert issubclass(signal_cls, BaseException)
            assert not issubclass(signal_cls, Exception)
            try:
                raise signal_cls("framework internal signal")
            except Exception:
                pytest.fail(f"内部信号 {signal_cls.__name__} 被 except Exception 误吞")
            except signal_cls:
                pass


class TestStrContract:
    """str(e) 消息透传契约。"""

    def test_str_passes_message_through(self):
        msg = "boom: 非法契约参数"
        assert str(TaskLiteError(msg)) == msg

    def test_raise_and_catch_roundtrip(self):
        with pytest.raises(TaskLiteError, match="invalid uid") as exc_info:
            raise TaskLiteError("invalid uid")
        assert str(exc_info.value) == "invalid uid"


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.parametrize("error_type", [TypeError, ValueError, KeyError])
def test_user_trigger_exception_keeps_identity_and_traceback(tmp_path, backend, error_type):
    original = error_type("用户触发器异常")

    def trigger(ctx):
        raise original

    with TaskLite(SQLiteBackend(tmp_path / "state.db") if backend == "sqlite" else MemoryBackend()) as pipeline:
        pipeline.register_trigger("test.custom", trigger)
        pipeline.register_task(Task("t", _handle, trigger="test.custom"))
        pipeline.enqueue(Job("t", "a"))
        with pytest.raises(error_type) as caught:
            pipeline.run(install_signals=False)
        _assert_original_error(caught, original, "trigger")
        with StateSnapshot.open(pipeline) as snapshot:
            assert snapshot.get_job("t::a")["status"] == "pending"
            assert list(snapshot.iter_attempts()) == []


@pytest.mark.parametrize("error_type", [sqlite3.OperationalError, RuntimeError])
@pytest.mark.parametrize("operation", ["connect", "schema"])
def test_snapshot_natural_exception_keeps_identity_and_traceback(tmp_path, monkeypatch, error_type, operation):
    path = tmp_path / "state.db"
    with TaskLite(SQLiteBackend(path)):
        pass
    original = error_type("读取故障")

    def fail(*args, **kwargs):
        raise original

    if operation == "connect":
        monkeypatch.setattr(sqlite3, "connect", fail)
    else:
        monkeypatch.setattr(sqlite_backend_module, "_check_schema", fail)
    with pytest.raises(error_type) as caught:
        StateSnapshot.open(path)
    _assert_original_error(caught, original, "fail")


def test_management_sqlite_exception_keeps_identity_and_traceback(tmp_path, monkeypatch):
    original = sqlite3.OperationalError("游标读取故障")

    def fail(self, key):
        raise original

    with TaskLite(SQLiteBackend(tmp_path / "state.db")) as pipeline:
        monkeypatch.setattr(SQLiteStateBackend, "get_cursor", fail)
        with pytest.raises(sqlite3.OperationalError) as caught:
            pipeline.get_cursor("watermark")
        _assert_original_error(caught, original, "fail")


def test_python_binding_path_conversion_and_mapping_errors_remain_natural():
    with pytest.raises(TypeError):
        Job("t", "a", unknown=True)
    with pytest.raises(TypeError):
        TaskLite(MemoryBackend(), unknown=True)  # type: ignore[call-arg]
    with TaskLite(MemoryBackend()) as pipeline:
        with pytest.raises(TypeError):
            pipeline.enqueue()  # type: ignore[call-arg]
        with pytest.raises(KeyError):
            Job.from_dict({})
    with pytest.raises(TypeError):
        Path(object())  # type: ignore[arg-type]


def test_snapshot_active_configuration_rejections_use_public_error(tmp_path):
    with pytest.raises(TaskLiteError):
        StateSnapshot.open(tmp_path)
    with pytest.raises(TaskLiteError):
        StateSnapshot.open(tmp_path / "missing.db")
    empty = tmp_path / "empty.db"
    sqlite3.connect(empty).close()
    with pytest.raises(TaskLiteError):
        StateSnapshot.open(empty)


def test_input_declaration_rejection_and_natural_filesystem_error_are_distinct(tmp_path, monkeypatch):
    ctx = fake_ctx(Job("t", "a"), base_dir=tmp_path)
    with pytest.raises(TaskLiteError, match="depends_on"):
        ctx.declare_file(
            "source",
            FileSpec.from_output("missing::job", "out", role="input"),
        )
    with pytest.raises(FileNotFoundError, match="Missing input file"):
        ctx.declare_file("source", FileSpec("missing", role="input"))

    original = PermissionError("文件系统读取故障")
    real_lstat = os.lstat

    def fail(path, *args, **kwargs):
        if Path(path).name == "missing":
            raise original
        return real_lstat(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", fail)
    with pytest.raises(PermissionError) as caught:
        ctx.declare_file("source", FileSpec("missing", role="input"))
    _assert_original_error(caught, original, "fail")


@pytest.mark.parametrize("error_type", [TypeError, ValueError, KeyError])
@pytest.mark.parametrize("callback", ["fetch", "group"])
def test_discovery_callback_exception_keeps_identity_and_traceback(tmp_path, error_type, callback):
    from tasklite.wrappers.discovery import DiscoveryHandler

    original = error_type("发现回调故障")

    def fail(*args):
        raise original

    handler = DiscoveryHandler(
        fetch=fail if callback == "fetch" else lambda *args: [],
        item_id=lambda item: item,
        process_item=lambda *args: None,
        process_task_type="process",
        group_key=fail if callback == "group" else None,
    )
    job = Job("discover", "a")
    with pytest.raises(error_type) as caught:
        handler(job, fake_ctx(job, base_dir=tmp_path))
    _assert_original_error(caught, original, "fail")


@pytest.mark.parametrize("error_type", [TypeError, ValueError, KeyError, TimeoutError])
def test_http_transport_exception_keeps_identity_and_traceback(error_type):
    from tasklite.wrappers.http import HttpExecutor

    original = error_type("请求故障")

    def fail(*args):
        raise original

    with pytest.raises(error_type) as caught:
        HttpExecutor(max_inline_retries=1, retry_delay_base_seconds=0).execute(fail)
    _assert_original_error(caught, original, "fail")
