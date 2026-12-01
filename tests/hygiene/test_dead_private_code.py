"""包内私有死代码静态门禁（AST 全包写读对称与引用检查）。

专防跨文件、跨提交演进后遗留的“只写不读”死字段与零引用私有定义
（常规单文件 linter、mypy 与覆盖率工具均无法识别这类死数据流）：

1. 私有实例属性写读对称：类中写入的 ``self._attr``（含 ``object.__setattr__``）
   必须在包内存在至少一处读取/删除引用（``.attr`` 或 ``getattr``/``hasattr``/``delattr``）；
2. 模块级私有函数与类（``def _...`` / ``class _...``）必须在包内有引用；
3. 类内私有方法（``def _...``，排除双下划线魔术方法）必须在包内有引用；
4. 模块级私有常量/变量（``_NAME = ...`` / ``_NAME: T = ...``）必须在包内有引用。
"""
from __future__ import annotations

import ast
import pathlib
from dataclasses import dataclass

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
PACKAGE = ROOT / "tasklite"


def _is_private_name(name: str) -> bool:
    """单下划线前缀内部名（排除 ``_`` 占位符与 ``__dunder__`` 魔术名）。"""
    if not name.startswith("_") or name == "_":
        return False
    if name.startswith("__") and name.endswith("__"):
        return False
    return True


@dataclass(frozen=True)
class DeadCodeReport:
    write_only_attrs: tuple[str, ...]
    unused_private_methods: tuple[str, ...]
    unused_module_defs: tuple[str, ...]
    unused_module_vars: tuple[str, ...]

    @property
    def is_clean(self) -> bool:
        return not (
            self.write_only_attrs
            or self.unused_private_methods
            or self.unused_module_defs
            or self.unused_module_vars
        )


def _scan_sources(sources: dict[str, str]) -> DeadCodeReport:
    """对一组 ``{相对路径: 源码}`` 执行全包级私有死代码扫描。"""
    attr_writes: dict[tuple[str, str, str], list[int]] = {}
    private_methods: dict[tuple[str, str, str], int] = {}
    module_defs: dict[tuple[str, str], int] = {}
    module_vars: dict[tuple[str, str], int] = {}

    attr_reads: set[str] = set()
    name_reads: set[str] = set()

    for rel, source in sorted(sources.items()):
        tree = ast.parse(source, filename=rel)

        # 1. 模块顶层私有函数、类与常量/变量定义
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if _is_private_name(node.name):
                    module_defs[(rel, node.name)] = node.lineno
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and _is_private_name(target.id):
                        module_vars.setdefault((rel, target.id), node.lineno)
            elif isinstance(node, ast.AnnAssign):
                target = node.target
                if isinstance(target, ast.Name) and _is_private_name(target.id):
                    module_vars.setdefault((rel, target.id), node.lineno)

        # 2. 类内私有方法、self._attr 写入点及全文件所有读取/引用点
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        if _is_private_name(item.name):
                            private_methods[(rel, node.name, item.name)] = item.lineno
                for sub in ast.walk(node):
                    if (
                        isinstance(sub, ast.Attribute)
                        and isinstance(sub.ctx, ast.Store)
                        and isinstance(sub.value, ast.Name)
                        and sub.value.id == "self"
                        and _is_private_name(sub.attr)
                    ):
                        attr_writes.setdefault((rel, node.name, sub.attr), []).append(
                            sub.lineno
                        )
                    elif (
                        isinstance(sub, ast.Call)
                        and isinstance(sub.func, ast.Attribute)
                        and sub.func.attr == "__setattr__"
                        and len(sub.args) >= 2
                        and isinstance(sub.args[0], ast.Name)
                        and sub.args[0].id == "self"
                        and isinstance(sub.args[1], ast.Constant)
                        and isinstance(sub.args[1].value, str)
                        and _is_private_name(sub.args[1].value)
                    ):
                        attr_writes.setdefault(
                            (rel, node.name, sub.args[1].value), []
                        ).append(sub.lineno)

            if isinstance(node, ast.Attribute) and isinstance(
                node.ctx, (ast.Load, ast.Del)
            ):
                attr_reads.add(node.attr)
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                name_reads.add(node.id)
            elif isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    name_reads.add(alias.name)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in ("getattr", "hasattr", "delattr")
                and len(node.args) >= 2
                and isinstance(node.args[1], ast.Constant)
                and isinstance(node.args[1].value, str)
            ):
                attr_reads.add(node.args[1].value)

    all_refs = attr_reads | name_reads

    write_only_attrs = tuple(
        f"{rel}:{lines[0]} {cls}.{attr}"
        for (rel, cls, attr), lines in sorted(attr_writes.items())
        if attr not in attr_reads
    )
    unused_private_methods = tuple(
        f"{rel}:{lineno} {cls}.{method}"
        for (rel, cls, method), lineno in sorted(private_methods.items())
        if method not in all_refs
    )
    unused_module_defs = tuple(
        f"{rel}:{lineno} {name}"
        for (rel, name), lineno in sorted(module_defs.items())
        if name not in all_refs
    )
    unused_module_vars = tuple(
        f"{rel}:{lineno} {name}"
        for (rel, name), lineno in sorted(module_vars.items())
        if name not in all_refs
    )

    return DeadCodeReport(
        write_only_attrs=write_only_attrs,
        unused_private_methods=unused_private_methods,
        unused_module_defs=unused_module_defs,
        unused_module_vars=unused_module_vars,
    )


def _scan_package() -> DeadCodeReport:
    sources = {
        py.relative_to(ROOT).as_posix(): py.read_text(encoding="utf-8")
        for py in sorted(PACKAGE.rglob("*.py"))
    }
    return _scan_sources(sources)


def test_no_write_only_private_instance_attributes() -> None:
    """包内禁止出现只写不读的 ``self._*`` 私有实例属性。"""
    report = _scan_package()
    assert not report.write_only_attrs, (
        "发现只写不读的私有实例属性（请删除死字段或补齐使用点）：\n"
        + "\n".join(f"  - {item}" for item in report.write_only_attrs)
    )


def test_no_unused_private_methods() -> None:
    """包内禁止出现零引用的类内私有方法。"""
    report = _scan_package()
    assert not report.unused_private_methods, (
        "发现零引用的类内私有方法：\n"
        + "\n".join(f"  - {item}" for item in report.unused_private_methods)
    )


def test_no_unused_module_level_private_defs_and_vars() -> None:
    """包内禁止出现零引用的模块级私有函数、类与常量。"""
    report = _scan_package()
    offenders = (*report.unused_module_defs, *report.unused_module_vars)
    assert not offenders, (
        "发现零引用的模块级私有定义或变量：\n"
        + "\n".join(f"  - {item}" for item in offenders)
    )


# ── 检测器自测（防止门禁静默失效）──────────────────────────────────────────


def test_detector_catches_write_only_attr_and_unused_private_symbols() -> None:
    """合成死代码样本必须被四类检测规则全部检出，活跃符号不得误报。"""
    sample = {
        "pkg/mod_a.py": (
            "_DEAD_CONST = 42\n"
            "_LIVE_CONST = 1\n"
            "\n"
            "def _dead_func():\n"
            "    return _LIVE_CONST\n"
            "\n"
            "def _live_func():\n"
            "    return _LIVE_CONST\n"
            "\n"
            "class Sample:\n"
            "    def __init__(self):\n"
            "        self._dead_attr = 1\n"
            "        self._live_attr = 2\n"
            "        object.__setattr__(self, '_frozen_dead', 3)\n"
            "    def _dead_method(self):\n"
            "        return 0\n"
            "    def _live_method(self):\n"
            "        return self._live_attr + _live_func()\n"
            "    def public(self):\n"
            "        return self._live_method()\n"
        )
    }
    report = _scan_sources(sample)
    assert any("Sample._dead_attr" in x for x in report.write_only_attrs)
    assert any("Sample._frozen_dead" in x for x in report.write_only_attrs)
    assert not any("_live_attr" in x for x in report.write_only_attrs)

    assert any("Sample._dead_method" in x for x in report.unused_private_methods)
    assert not any("_live_method" in x for x in report.unused_private_methods)

    assert any("_dead_func" in x for x in report.unused_module_defs)
    assert not any("_live_func" in x for x in report.unused_module_defs)

    assert any("_DEAD_CONST" in x for x in report.unused_module_vars)
    assert not any("_LIVE_CONST" in x for x in report.unused_module_vars)
