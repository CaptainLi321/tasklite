"""包面静态契约与发布元数据测试：主公开面导出、分层单向依赖红线与 pyproject 一致性。

锁定契约：
1. ``tasklite`` 主公开面不吞并 wrappers（wrappers 经子包路径导入）；
2. 核心层源码（models/utils/backend/engine + 顶层模块）严禁 import
   ``tasklite/wrappers``，且 models 严禁 import engine、utils 严禁 import wrappers；
3. GUIDE 代码块中的 tasklite 导入语句逐条可导入；
4. pyproject.toml 元数据（支持版本、SPDX 许可证、动态版本）与运行期一致。
"""
from __future__ import annotations

import ast
import inspect
import os
import pathlib
import re
import subprocess
import sys
import textwrap

import pytest

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

import tasklite.wrappers as wrappers_pkg

PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE_ROOT = PROJECT_ROOT / "tasklite"
PYPROJECT = PROJECT_ROOT / "pyproject.toml"
SUPPORTED_PYTHONS = ["3.10", "3.11", "3.12", "3.13", "3.14"]

# 核心层源文件：顶层模块 + 四个核心子包（不含 wrappers 自身）
CORE_FILES = sorted(
    list(PACKAGE_ROOT.glob("*.py"))
    + list((PACKAGE_ROOT / "models").glob("*.py"))
    + list((PACKAGE_ROOT / "utils").glob("*.py"))
    + list((PACKAGE_ROOT / "backend").glob("*.py"))
    + list((PACKAGE_ROOT / "engine").glob("*.py"))
)

ADAPTER_FILES = sorted(list((PACKAGE_ROOT / "wrappers").glob("*.py")))


def _imported_module_names(path: pathlib.Path) -> set[str]:
    """AST 收集文件内全部 import 目标模块名（绝对/相对统一还原为全名）。"""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0:
                names.add(node.module or "")
            else:
                parts = path.relative_to(PROJECT_ROOT).with_suffix("").parts[:-1]
                base = ".".join(parts[: len(parts) - (node.level - 1)])
                names.add(f"{base}.{node.module}" if node.module else base)
    return names


def _load_pyproject() -> dict:
    with PYPROJECT.open("rb") as f:
        return tomllib.load(f)


class TestWrappersExportFace:
    """wrappers 子包导出面：仅子模块聚合，__all__ 与实际属性一一对应。"""

    def test_all_is_submodule_aggregation_only(self):
        assert wrappers_pkg.__all__ == ["discovery", "http"]

    def test_all_names_importable_and_equal(self):
        for name in wrappers_pkg.__all__:
            assert hasattr(wrappers_pkg, name), f"__all__ 成员 {name!r} 不可导入"
            assert getattr(wrappers_pkg, name) is not None

    def test_discovery_and_http_submodules_exposed(self):
        from tasklite.wrappers import discovery, http

        assert wrappers_pkg.discovery is discovery
        assert wrappers_pkg.http is http

    def test_main_all_excludes_wrappers_symbols(self):
        import tasklite as tasklite_pkg

        wrapper_only = {"register_discovery", "HttpExecutor", "urllib_fetch", "requests_fetch"}
        assert wrapper_only.isdisjoint(tasklite_pkg.__all__)


class TestLayeringRedLine:
    """分层单向依赖红线（AST 静态锁定）。"""

    def test_core_never_imports_wrappers(self):
        offenders = {}
        for path in CORE_FILES:
            banned = {
                name
                for name in _imported_module_names(path)
                if name.startswith("tasklite.wrappers")
            }
            if banned:
                offenders[path.name] = sorted(banned)
        assert not offenders, f"核心层出现反向依赖: {offenders}"

    def test_models_never_imports_engine(self):
        offenders = {}
        for path in sorted((PACKAGE_ROOT / "models").glob("*.py")):
            banned = {
                name
                for name in _imported_module_names(path)
                if name.startswith("tasklite.engine")
            }
            if banned:
                offenders[path.name] = sorted(banned)
        assert not offenders, f"模型层出现引擎依赖: {offenders}"

    def test_utils_never_imports_higher_layers(self):
        offenders = {}
        forbidden = (
            "tasklite.models",
            "tasklite.engine",
            "tasklite.backend",
            "tasklite.wrappers",
        )
        for path in sorted((PACKAGE_ROOT / "utils").glob("*.py")):
            banned = {
                name
                for name in _imported_module_names(path)
                if name.startswith(forbidden)
            }
            if banned:
                offenders[path.name] = sorted(banned)
        assert not offenders, f"工具层出现逆向依赖: {offenders}"


class TestMainSurfaceExports:
    """主公开面的核心导出（__all__ 同步且可导入）。"""

    _CORE_SYMBOLS = frozenset(
        {
            "TaskLite",
            "SQLiteBackend",
            "MemoryBackend",
            "Task",
            "Job",
            "JobContext",
            "TaskResult",
            "FileSpec",
            "StateSnapshot",
            "TaskLiteError",
            "make_job_uid",
            "parse_job_uid",
        }
    )

    def test_package_version(self):
        import tasklite

        assert tasklite.__version__ == "3.0.3"

    def test_export_names_in_all(self):
        import tasklite as tasklite_pkg

        assert set(tasklite_pkg.__all__) == self._CORE_SYMBOLS, (
            f"主公开面 __all__ 契约不一致: 差异 {set(tasklite_pkg.__all__) ^ self._CORE_SYMBOLS}"
        )

    def test_export_names_importable(self):
        from tasklite import (
            FileSpec,
            Job,
            JobContext,
            MemoryBackend,
            SQLiteBackend,
            StateSnapshot,
            Task,
            TaskLite,
            TaskLiteError,
            TaskResult,
            make_job_uid,
            parse_job_uid,
        )

        assert isinstance(TaskLite, type)
        assert isinstance(SQLiteBackend, type)
        assert isinstance(MemoryBackend, type)
        assert isinstance(Task, type)
        assert isinstance(Job, type)
        assert isinstance(JobContext, type)
        assert isinstance(TaskResult, type)
        assert isinstance(FileSpec, type)
        assert isinstance(StateSnapshot, type)
        assert issubclass(TaskLiteError, Exception)
        assert callable(make_job_uid)
        assert callable(parse_job_uid)

    def test_submodules_exports(self):
        from tasklite import backend, resource, selection

        assert backend.__all__ == ["MemoryBackend", "SQLiteBackend"]
        assert not hasattr(backend, "Backend")
        assert not hasattr(backend, "StateBackend")
        assert not hasattr(backend, "AbstractStateBackend")
        assert not hasattr(backend, "SQLiteStateBackend")
        assert not hasattr(backend, "InMemoryStateBackend")
        assert "sqlite3" not in _imported_module_names(PACKAGE_ROOT / "backend" / "__init__.py")
        assert resource.__all__ == [
            "Availability",
            "CapacityResource",
            "IntervalResource",
            "Resource",
            "ResourceRuntime",
        ]
        assert selection.__all__ == ["Exclude"]
        assert hasattr(resource, "Availability")
        assert hasattr(resource, "CapacityResource")
        assert hasattr(resource, "IntervalResource")
        assert hasattr(resource, "Resource")
        assert hasattr(resource, "ResourceRuntime")
        assert hasattr(selection, "Exclude")

    def test_resource_final_annotations(self):
        """Availability / CapacityResource / IntervalResource 为 @final，Resource / ResourceRuntime 可继承。"""
        from tasklite.resource import (
            Availability,
            CapacityResource,
            IntervalResource,
            Resource,
            ResourceRuntime,
        )

        # AST 检查确保在 Python 3.10+ 均锁定 @final 装饰器契约
        tree = ast.parse((PACKAGE_ROOT / "resource.py").read_text(encoding="utf-8"))
        class_decorators: dict[str, set[str]] = {}
        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                names = {
                    dec.id
                    for dec in node.decorator_list
                    if isinstance(dec, ast.Name)
                } | {
                    dec.attr
                    for dec in node.decorator_list
                    if isinstance(dec, ast.Attribute)
                }
                class_decorators[node.name] = names

        for final_name in ("Availability", "CapacityResource", "IntervalResource"):
            assert "final" in class_decorators[final_name], f"{final_name} 必须标注 @final"
        for base_name in ("Resource", "ResourceRuntime"):
            assert "final" not in class_decorators[base_name], f"{base_name} 不得标注 @final"

        if sys.version_info >= (3, 11):
            for cls in (Availability, CapacityResource, IntervalResource):
                assert getattr(cls, "__final__", False) is True
            for cls in (Resource, ResourceRuntime):
                assert getattr(cls, "__final__", False) is False

    def test_non_core_and_deleted_symbols_not_in_root(self):
        import tasklite as tasklite_pkg

        banned_from_root = [
            "Availability",
            "CapacityResource",
            "IntervalResource",
            "Resource",
            "ResourceRuntime",
            "Exclude",
            "Selection",
            "Skip",
            "RateLimitResource",
            "AttemptRecord",
            "FailureEntry",
            "SuspendEntry",
            "ImmediateRequeuePolicy",
            "RequeuePlan",
            "RequeuePolicy",
            "TriggerRegistry",
            "TriggerContext",
            "FifoOrderingPolicy",
            "OrderingPolicy",
            "AttemptOutcome",
            "ExitReason",
            "StopMode",
            "InMemoryStateBackend",
            "SQLiteStateBackend",
            "RunSummary",
            "RunStats",
            "ErrorClassifier",
            "ErrorCategory",
            "job_ref",
            "slice_list",
            "progress_hook",
            "jsonutil",
            "percent_encode",
            "encode_identifier",
            "encode_job_component",
            "encode_content_id",
            "content_fingerprint",
        ]
        for name in banned_from_root:
            assert name not in tasklite_pkg.__all__, f"{name} 不应在 tasklite.__all__ 中"
            assert not hasattr(tasklite_pkg, name), f"{name} 不应在 tasklite 根包中直接导出"

    def test_tasklite_facade_no_duplicate_query_or_deleted_methods(self):
        from tasklite import TaskLite

        assert not hasattr(TaskLite, "backend")
        deleted_methods = [
            "list_failures",
            "list_suspensions",
            "filter_jobs_without_success",
            "run_graceful",
            "retry_failure",
            "seed_successes",
            "clear_failures",
            "seed_cursor",
            "progress_hook",
            "stats",
            "on_run_start",
            "on_attempt_finished",
            "on_run_end",
            "set_job_status",
            "clear_history",
        ]
        for method_name in deleted_methods:
            assert not hasattr(TaskLite, method_name), f"TaskLite 不应暴露已删除方法 {method_name}"
        assert hasattr(TaskLite, "edit")
        from tasklite.edit import EditTransaction
        assert isinstance(EditTransaction, type)
        import tasklite as tasklite_pkg
        assert "EditTransaction" not in tasklite_pkg.__all__
        assert not hasattr(tasklite_pkg, "EditTransaction")

    def test_tasklite_internal_attributes_not_exposed(self):
        from tasklite import MemoryBackend, TaskLite

        tl = TaskLite(MemoryBackend())
        try:
            for attr in (
                "backend_type",
                "tasks",
                "resources",
                "runtime_config",
                "state_path",
                "base_dir",
                "output_roots",
                "authorizer",
            ):
                assert not hasattr(tl, attr), f"TaskLite 不应暴露内部属性 {attr}"
        finally:
            tl.close()

    def test_job_context_internal_attributes_not_exposed(self):
        """JobContext 禁止直接构造且仅暴露受控交互方法，不向外部暴露累积容器与内部路径配置属性。"""
        from tasklite import Job, JobContext, TaskLiteError
        from tasklite.testing import fake_ctx

        with pytest.raises(TaskLiteError, match="cannot be instantiated directly"):
            JobContext(Job("t", "1"))  # type: ignore[call-arg]
        ctx = fake_ctx(Job("t", "1"))
        assert ctx.attempt_no == 1
        for attr in ("spawned_jobs", "cursor_updates", "base_dir", "output_roots"):
            assert not hasattr(ctx, attr), f"JobContext 不应暴露内部属性 {attr}"

    def test_tasklite_facade_signatures(self):
        from tasklite import StateSnapshot, TaskLite

        init_params = inspect.signature(TaskLite).parameters
        assert list(init_params) == [
            "backend",
            "max_workers",
        ]
        assert init_params["backend"].kind is inspect.Parameter.POSITIONAL_ONLY
        assert init_params["backend"].default is inspect.Parameter.empty
        assert init_params["max_workers"].kind is inspect.Parameter.KEYWORD_ONLY

        edit_params = inspect.signature(TaskLite.edit).parameters
        assert list(edit_params) == ["self", "apply", "note"]
        assert edit_params["apply"].kind is inspect.Parameter.KEYWORD_ONLY
        assert edit_params["apply"].default is inspect.Parameter.empty
        assert edit_params["note"].kind is inspect.Parameter.KEYWORD_ONLY
        assert edit_params["note"].default is None

        grant_params = inspect.signature(TaskLite.grant_authorization).parameters
        assert list(grant_params) == ["self", "path", "target_type"]
        assert grant_params["target_type"].kind is inspect.Parameter.KEYWORD_ONLY
        assert grant_params["target_type"].default is inspect.Parameter.empty

        open_params = inspect.signature(StateSnapshot.open).parameters
        assert list(open_params) == ["source", "mode"]
        assert open_params["mode"].kind is inspect.Parameter.KEYWORD_ONLY
        assert open_params["mode"].default == "lazy"

        report_params = inspect.signature(StateSnapshot.report).parameters
        assert list(report_params) == ["self", "baseline"]
        assert report_params["baseline"].kind is inspect.Parameter.KEYWORD_ONLY
        assert report_params["baseline"].default is None

        get_cursor_params = inspect.signature(StateSnapshot.get_cursor).parameters
        assert list(get_cursor_params) == ["self", "key"]
        assert get_cursor_params["key"].kind is inspect.Parameter.POSITIONAL_ONLY

        attempts_params = inspect.signature(StateSnapshot.iter_attempts).parameters
        assert list(attempts_params) == ["self", "job_uid", "task_type", "outcome", "run_id"]
        for name in ("job_uid", "task_type", "outcome", "run_id"):
            assert attempts_params[name].kind is inspect.Parameter.KEYWORD_ONLY
            assert attempts_params[name].default is None

    def test_positional_only_and_resource_exclude_signatures(self):
        from tasklite import (
            FileSpec,
            JobContext,
            StateSnapshot,
            TaskLite,
            make_job_uid,
            parse_job_uid,
        )
        from tasklite.edit import EditTransaction
        from tasklite.resource import CapacityResource, IntervalResource, Resource
        from tasklite.selection import Exclude

        pos_only_cases = [
            (StateSnapshot.get_job, ["job_uid"]),
            (StateSnapshot.open, ["source"]),
            (EditTransaction.set_status, ["job_uid", "status"]),
            (EditTransaction.remove, ["job_uid"]),
            (EditTransaction.replace, ["job_uid", "new_job"]),
            (EditTransaction.replace_many, ["mapping"]),
            (EditTransaction.add, ["job"]),
            (TaskLite.enqueue, ["job"]),
            (JobContext.spawn, ["job"]),
            (JobContext.file_path, ["name"]),
            (JobContext.declare_file, ["name", "spec"]),
            (parse_job_uid, ["job_uid"]),
            (TaskLite.grant_authorization, ["path"]),
            (TaskLite.revoke_authorization, ["path"]),
            (TaskLite.get_cursor, ["key"]),
            (TaskLite.set_cursor, ["key", "value"]),
            (JobContext.get_cursor, ["key"]),
            (JobContext.set_cursor, ["key", "value"]),
            (TaskLite.register_resource, ["resource"]),
            (TaskLite.register_task, ["task"]),
            (TaskLite.register_trigger, ["name", "fn"]),
            (Resource.__init__, ["name"]),
            (CapacityResource.__init__, ["name"]),
            (IntervalResource.__init__, ["name"]),
        ]
        for fn, expected_pos_only in pos_only_cases:
            params = inspect.signature(fn).parameters
            for name in expected_pos_only:
                assert name in params, f"{fn} missing param {name}"
                assert params[name].kind is inspect.Parameter.POSITIONAL_ONLY, (
                    f"{fn} param {name} expected POSITIONAL_ONLY, got {params[name].kind}"
                )

        # 保持关键字形态不加 / 的接口
        for param_name in ("task_type", "job_id"):
            assert (
                inspect.signature(make_job_uid).parameters[param_name].kind
                is inspect.Parameter.POSITIONAL_OR_KEYWORD
            )
        for param_name in ("producer_uid", "output_name"):
            assert (
                inspect.signature(FileSpec.from_output).parameters[param_name].kind
                is inspect.Parameter.POSITIONAL_OR_KEYWORD
            )

        # CapacityResource.capacity 与 Exclude._matches
        cap = CapacityResource("slots", capacity=3)
        assert cap.capacity == 3.0
        assert not hasattr(cap, "max_capacity")
        assert not hasattr(Exclude, "matches_task_type")
        assert Exclude(task_type="work")._matches("work") is True

    def test_models_stable_type_exports(self):
        import tasklite.models as models_pkg

        expected = {
            "AuthorizationRecord",
            "FileRole",
            "FileSpec",
            "Job",
            "JobContext",
            "JobStatus",
            "Outcome",
            "Task",
            "TaskResult",
        }
        assert set(models_pkg.__all__) == expected
        for name in expected:
            assert hasattr(models_pkg, name), f"tasklite.models 缺少导出 {name}"

    def test_readonly_identity_and_construct_guards(self):
        from types import MappingProxyType
        from tasklite import Job, Task, TaskLiteError, TaskResult
        from tasklite.edit import EditTransaction
        from tasklite.resource import Availability
        from tasklite.testing import fake_ctx

        job = Job("work", "1", timeout_seconds=15)
        assert type(job.timeout_seconds) is float
        assert job.timeout_seconds == 15.0
        with pytest.raises(AttributeError):
            job.task_type = "other"  # type: ignore[misc]
        with pytest.raises(AttributeError):
            job.job_id = "2"  # type: ignore[misc]

        restored = Job.from_dict(MappingProxyType(job.to_dict()))
        assert restored.uid == job.uid
        assert type(restored.timeout_seconds) is float

        task_default = Task("work", lambda j, c: TaskResult.success())
        assert type(task_default.timeout_seconds) is float
        assert task_default.timeout_seconds == 3600.0
        task_int = Task("work", lambda j, c: TaskResult.success(), timeout_seconds=30)
        assert type(task_int.timeout_seconds) is float
        assert task_int.timeout_seconds == 30.0

        ctx = fake_ctx(job)
        with pytest.raises(AttributeError):
            ctx.job = Job("work", "2")  # type: ignore[misc]

        with pytest.raises(TaskLiteError, match="cannot be instantiated directly"):
            EditTransaction()

        with pytest.raises(TaskLiteError, match="cannot be instantiated directly"):
            Availability()

    def test_stable_public_signature_types_are_importable(self):
        """稳定公开签名中的所有非内置具名类型均可从某个稳定模块的 __all__ 导入。"""
        import builtins
        import collections.abc
        import pathlib
        import types
        import typing

        import tasklite
        import tasklite.backend
        import tasklite.edit
        import tasklite.exceptions
        import tasklite.models
        import tasklite.resource
        import tasklite.selection
        import tasklite.snapshot
        from tasklite.models.trigger import TriggerContext

        stable_modules = (
            tasklite,
            tasklite.backend,
            tasklite.models,
            tasklite.resource,
            tasklite.selection,
            tasklite.edit,
            tasklite.snapshot,
            tasklite.exceptions,
        )
        stable_exports: dict[str, Any] = {}
        stable_export_objs: set[int] = set()
        for mod in stable_modules:
            for name in mod.__all__:
                obj = getattr(mod, name)
                stable_exports[name] = obj
                stable_export_objs.add(id(obj))

        localns: dict[str, Any] = {
            **stable_exports,
            "TriggerContext": TriggerContext,
            "Path": pathlib.Path,
        }

        guarded_inits = {
            tasklite.TaskResult,
            tasklite.JobContext,
            tasklite.StateSnapshot,
            tasklite.edit.EditTransaction,
            tasklite.resource.Availability,
        }
        allowed_non_stable_types = {TriggerContext}

        def _extract_named_types(annotation: Any) -> list[Any]:
            origin = typing.get_origin(annotation)
            if origin is typing.Literal:
                return []
            if origin is not None:
                found: list[Any] = []
                for arg in typing.get_args(annotation):
                    found.extend(_extract_named_types(arg))
                return found
            if annotation in (
                typing.Any,
                type(None),
                None,
                ...,
                Ellipsis,
            ):
                return []
            if isinstance(annotation, type):
                if annotation is pathlib.Path or annotation.__module__ in (
                    builtins.__name__,
                    pathlib.__name__,
                    collections.abc.__name__,
                    types.__name__,
                    typing.__name__,
                ):
                    return []
                return [annotation]
            return []

        checked: list[str] = []
        missing: list[str] = []

        def _check_callable(label: str, fn: Any, *, allow_trigger_ctx: bool = False) -> None:
            hints = typing.get_type_hints(fn, localns=localns)
            checked.append(label)
            for param_name, ann in hints.items():
                for typ in _extract_named_types(ann):
                    if allow_trigger_ctx and typ in allowed_non_stable_types:
                        continue
                    if id(typ) not in stable_export_objs:
                        missing.append(
                            f"{label}({param_name}) -> {typ.__module__}.{typ.__qualname__}"
                        )

        seen_objs: set[int] = set()
        for mod in stable_modules:
            for name in mod.__all__:
                obj = getattr(mod, name)
                if id(obj) in seen_objs:
                    continue
                seen_objs.add(id(obj))
                if isinstance(obj, type):
                    if obj not in guarded_inits and "__init__" in obj.__dict__:
                        _check_callable(f"{obj.__name__}.__init__", obj.__init__)
                    for attr_name, raw_attr in obj.__dict__.items():
                        if attr_name.startswith("_"):
                            continue
                        if isinstance(raw_attr, property) and raw_attr.fget is not None:
                            _check_callable(f"{obj.__name__}.{attr_name}", raw_attr.fget)
                        elif isinstance(raw_attr, (classmethod, staticmethod)):
                            _check_callable(
                                f"{obj.__name__}.{attr_name}",
                                raw_attr.__func__,
                            )
                        elif callable(raw_attr):
                            _check_callable(
                                f"{obj.__name__}.{attr_name}",
                                raw_attr,
                                allow_trigger_ctx=(
                                    obj is tasklite.TaskLite
                                    and attr_name == "register_trigger"
                                ),
                            )
                elif inspect.isfunction(obj):
                    _check_callable(f"{mod.__name__}.{name}", obj)

        assert checked, "未扫描到任何公开签名"
        assert not missing, f"稳定公开签名引用了未从稳定模块 __all__ 导出的类型: {missing}"

    def test_stable_public_signature_snapshot(self):
        """锁定核心稳定公开类的关键方法参数名与参数种类（防止破坏性漂移）。"""
        from tasklite import (
            JobContext,
            MemoryBackend,
            SQLiteBackend,
            StateSnapshot,
            TaskLite,
        )
        from tasklite.edit import EditTransaction
        from tasklite.resource import (
            Availability,
            CapacityResource,
            IntervalResource,
            Resource,
            ResourceRuntime,
        )

        P_POS = inspect.Parameter.POSITIONAL_ONLY
        P_KW = inspect.Parameter.KEYWORD_ONLY
        P_POS_KW = inspect.Parameter.POSITIONAL_OR_KEYWORD

        expected_signatures: dict[Any, list[tuple[str, inspect._ParameterKind]]] = {
            TaskLite.__init__: [("backend", P_POS), ("max_workers", P_KW)],
            TaskLite.register_resource: [("resource", P_POS)],
            TaskLite.register_task: [("task", P_POS)],
            TaskLite.register_trigger: [("name", P_POS), ("fn", P_POS)],
            TaskLite.enqueue: [("job", P_POS)],
            TaskLite.edit: [("apply", P_KW), ("note", P_KW)],
            TaskLite.get_cursor: [("key", P_POS)],
            TaskLite.set_cursor: [("key", P_POS), ("value", P_POS)],
            TaskLite.grant_authorization: [("path", P_POS), ("target_type", P_KW)],
            TaskLite.list_authorizations: [],
            TaskLite.revoke_authorization: [("path", P_POS)],
            TaskLite.run: [("exclude", P_KW), ("install_signals", P_KW)],
            TaskLite.stop: [],
            TaskLite.close: [],
            SQLiteBackend.__init__: [("path", P_POS)],
            MemoryBackend.__init__: [],
            JobContext.file_path: [("name", P_POS)],
            JobContext.declare_file: [("name", P_POS), ("spec", P_POS)],
            JobContext.spawn: [("job", P_POS)],
            JobContext.get_cursor: [("key", P_POS)],
            JobContext.set_cursor: [("key", P_POS), ("value", P_POS)],
            StateSnapshot.open: [("source", P_POS), ("mode", P_KW)],
            StateSnapshot.get_job: [("job_uid", P_POS)],
            StateSnapshot.iter_jobs: [("status", P_KW), ("task_type", P_KW)],
            StateSnapshot.iter_attempts: [
                ("job_uid", P_KW),
                ("task_type", P_KW),
                ("outcome", P_KW),
                ("run_id", P_KW),
            ],
            StateSnapshot.get_cursor: [("key", P_POS)],
            StateSnapshot.report: [("baseline", P_KW)],
            StateSnapshot.close: [],
            EditTransaction.set_status: [
                ("job_uid", P_POS),
                ("status", P_POS),
                ("recursive", P_KW),
            ],
            EditTransaction.remove: [
                ("job_uid", P_POS),
                ("scope", P_KW),
                ("recursive", P_KW),
            ],
            EditTransaction.add: [
                ("job", P_POS),
                ("status", P_KW),
            ],
            EditTransaction.replace: [
                ("job_uid", P_POS),
                ("new_job", P_POS),
                ("status", P_KW),
            ],
            EditTransaction.replace_many: [
                ("mapping", P_POS),
                ("status", P_KW),
            ],
            EditTransaction.diff: [],
            Availability.available: [],
            Availability.unavailable: [("wait_seconds", P_KW)],
            Availability.impossible: [("reason", P_POS_KW)],
            Resource.__init__: [("name", P_POS)],
            Resource.open: [("wake", P_KW)],
            ResourceRuntime.can_acquire: [("amount", P_POS_KW)],
            ResourceRuntime.acquire: [("amount", P_POS_KW)],
            ResourceRuntime.release: [("amount", P_POS_KW)],
            ResourceRuntime.close: [],
            CapacityResource.__init__: [("name", P_POS), ("capacity", P_KW)],
            CapacityResource.open: [("wake", P_KW)],
            IntervalResource.__init__: [("name", P_POS), ("interval_seconds", P_KW)],
            IntervalResource.open: [("wake", P_KW)],
        }

        for fn, expected in expected_signatures.items():
            actual = [
                (p.name, p.kind)
                for p in inspect.signature(fn).parameters.values()
                if p.name != "self"
            ]
            assert actual == expected, f"{fn} 签名漂移: actual={actual!r}, expected={expected!r}"


class TestGuideImportContract:
    """GUIDE.md 代码块中的 tasklite 导入语句逐条可导入。"""

    def test_guide_tasklite_imports_resolve(self):
        doc = (PROJECT_ROOT / "docs" / "GUIDE.md").read_text(encoding="utf-8")
        blocks = re.findall(r"```python\n(.+?)```", doc, flags=re.DOTALL)
        assert blocks, "GUIDE.md 未捕获 python 代码块，围栏标记已漂移"
        stmts: list[str] = []
        for block in blocks:
            dedented = textwrap.dedent(block)
            for node in ast.walk(ast.parse(dedented)):
                if (
                    isinstance(node, ast.ImportFrom)
                    and node.level == 0
                    and (node.module or "").startswith("tasklite")
                ):
                    seg = ast.get_source_segment(dedented, node)
                    assert seg is not None
                    stmts.append(seg)
        assert stmts, "GUIDE.md 代码块未捕获任何 tasklite 导入语句"
        for stmt in stmts:
            exec(compile(stmt, "<GUIDE.md>", "exec"), {})


class TestMainSurfaceIsolation:
    """import tasklite 不触发 wrappers 加载（子进程净 env 验证）。"""

    def test_main_import_skips_wrappers(self):
        code = (
            "import sys; import tasklite; "
            "leaked = [m for m in sys.modules "
            "if m.startswith('tasklite.wrappers')]; "
            "sys.exit(1 if leaked else 0)"
        )
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            env=env,
            timeout=60,
        )
        assert result.returncode == 0, (
            f"import tasklite 不应加载 wrappers: {result.stderr}"
        )

    def test_wrappers_subpackage_importable_standalone(self):
        code = (
            "import tasklite.wrappers as w; "
            "assert w.__all__ == ['discovery', 'http']; "
            "from tasklite.wrappers.discovery import register_discovery; "
            "assert callable(register_discovery)"
        )
        env = dict(os.environ)
        env["PYTHONPATH"] = str(PROJECT_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            env=env,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr


class TestPackagingMetadata:
    """pyproject 元数据与支持面承诺一致性。"""

    def test_classifiers_declare_full_interpreter_support(self):
        classifiers = _load_pyproject()["project"]["classifiers"]
        declared = {
            c.rsplit(" ", 1)[-1]
            for c in classifiers
            if c.startswith("Programming Language :: Python :: 3.")
        }
        assert set(SUPPORTED_PYTHONS) <= declared

    def test_license_expression_excludes_license_classifier(self):
        project = _load_pyproject()["project"]
        assert project["license"] == "MIT"
        license_classifiers = [c for c in project["classifiers"] if c.startswith("License ::")]
        assert license_classifiers == []

    def test_runtime_version_matches_naming_contract(self):
        import tasklite

        assert tasklite.__version__ == "3.0.3"
        assert _load_pyproject()["tool"]["setuptools"]["dynamic"]["version"] == {
            "attr": "tasklite.__version__"
        }


def test_no_banned_vocabulary_in_adapter_layer():
    """适配层（wrappers）禁用词零出现。"""
    banned = ["sani" + "tize", "tax" + "onomy", "D" + "LQ", "back" + "off"]
    for path in ADAPTER_FILES:
        content = path.read_text(encoding="utf-8").lower()
        for word in banned:
            assert word.lower() not in content, (
                f"{path.name} 含禁用词碎片 {word!r}"
            )
