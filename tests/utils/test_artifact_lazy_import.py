"""验证 worker 引导与 artifact 模块导入期不急切加载 lockfile 与 ctypes。"""
from __future__ import annotations

import json
import subprocess
import sys


def test_worker_bootstrap_import_does_not_load_lockfile() -> None:
    """子进程导入 tasklite.engine._worker_bootstrap 后，tasklite.utils.lockfile 不在 sys.modules 中。"""
    code = (
        "import json, sys\n"
        "import tasklite.engine._worker_bootstrap\n"
        "print(json.dumps({\n"
        "    'lockfile': 'tasklite.utils.lockfile' in sys.modules,\n"
        "    'artifact': 'tasklite.utils.artifact' in sys.modules,\n"
        "}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )
    loaded = json.loads(proc.stdout.strip())
    assert loaded["lockfile"] is False


def test_artifact_import_lazily_loads_lockfile_and_ctypes() -> None:
    """直接导入 artifact 不急切拉入 lockfile 与 ctypes；调用 derive_protected_paths 时按需加载。"""
    code = (
        "import json, sys\n"
        "from pathlib import Path\n"
        "import tasklite.utils.artifact as artifact\n"
        "before = {\n"
        "    'lockfile': 'tasklite.utils.lockfile' in sys.modules,\n"
        "    'ctypes': 'ctypes' in sys.modules,\n"
        "}\n"
        "paths = artifact.derive_protected_paths(Path('/tmp/demo.db'))\n"
        "after = {\n"
        "    'lockfile': 'tasklite.utils.lockfile' in sys.modules,\n"
        "    'has_lock': any(p.name == 'demo.db.lock' for p in paths),\n"
        "}\n"
        "print(json.dumps({'before': before, 'after': after}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )
    result = json.loads(proc.stdout.strip())
    assert result["before"]["lockfile"] is False
    assert result["before"]["ctypes"] is False
    assert result["after"]["lockfile"] is True
    assert result["after"]["has_lock"] is True
