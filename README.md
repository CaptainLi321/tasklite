# ⚡ TaskLite — 带持久状态的本地 DAG 任务编排引擎

> **A zero-dependency, SQLite-backed local DAG task runner with process isolation.**  
> 给 Python 批处理脚本加上**崩溃可续跑、依赖编排、并发限速与超时隔离**——零外部依赖、单机直接运行，无需 Redis 或常驻服务端。

[![Python Version](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![CI](https://github.com/CaptainLi321/tasklite/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CaptainLi321/tasklite/actions/workflows/ci.yml)

当前版本：**3.0.1**（[更新日志](CHANGELOG.md) · [公开 API 手册](docs/API.md)）。

---

## 🎯 适用场景与定位对比

适合 **AI Agent / 大模型批量调用、数据采集、音视频转码、离线 ETL** 等单机批处理脚本：跑到一半崩了重跑只跑未完成的；单个作业卡死只杀它自己不拖垮全局；调外部 API 按并发和速率限流。

| 维度 | 手写 `multiprocessing` | Celery | Prefect / Airflow | **TaskLite** |
| :--- | :---: | :---: | :---: | :---: |
| 外部依赖 / 服务端 | 无 | Broker + Worker 服务 | 数据库 + 调度服务 | **零依赖，单文件 SQLite** |
| 崩溃 / `Ctrl+C` 后断点续跑 | 需自写状态机 | 需配合结果后端 | 支持 | **原生事务落盘，重启跳过已成功** |
| 单作业超时强杀整棵子进程树 | 需自写进程组/Job | 有限 | 依赖执行器 | **POSIX 进程组 + Windows Job Object** |
| DAG 依赖与输入变更重算 | 无 | 需组合原语 | 支持 | **内置 `depends_on` + `on_input_change`** |
| 限速 / 容量配额 | 需自写 | 有限 | 支持 | **内置 `IntervalResource` / `CapacityResource`** |

> **不适合的场景**：多机分布式集群、高吞吐实时消息队列、常驻定时调度平台。

---

## ✨ 核心能力

1. **崩溃可续跑**：`Task / Job / Attempt` 三层持久化模型，已成功作业落盘 SQLite，重跑自动跳过；异常中断遗留的 `running` 按失败收敛，不悄悄续跑（[使用手册 §2](docs/GUIDE.md#2-task--job--attempt-三层模型)）。
2. **DAG 依赖与 Make 式重算**：通过 `depends_on` 编排拓扑依赖并在上游失败时自动级联熔断；四种 Trigger 中 `on_input_change` 可在上游输入变化时级联重算（[使用手册 §2](docs/GUIDE.md#2-task--job--attempt-三层模型)）。
3. **跨平台进程树隔离与防孤儿**：每个作业在独立子进程树中运行，超时、异常退出或主进程被强杀时整棵树原子回收（POSIX 进程组 / Windows Job Object），`Ctrl+C` / `SIGTERM` 优雅排空（[ADR-0012](docs/adr/0012-graph-edit-snapshot-preauth-and-platform-parity.md) · [ADR-0015](docs/adr/0015-process-lifecycle-hardening-and-parity.md)）。
4. **限速、容量与临时排除**：内置 `CapacityResource`（并发配额）与 `IntervalResource`（调用间隔限速），支持 `pipeline.run(exclude=Exclude(task_type=...))` 按类型安全留队（[使用手册 §6](docs/GUIDE.md#6-候选顺序重试节奏与运行排除)）。
5. **统一文件产物与安全清理**：`FileSpec` 声明 `output` / `input` / `cache`，支持 `FileSpec.from_output` 具名引用上游产物，清理操作仅在主进程按授权执行（[使用手册 §3](docs/GUIDE.md#3-标准调用顺序与最小示例) · [ADR-0009](docs/adr/0009-artifact-authorization-and-cleanup.md)）。
6. **运维闭环**：Run 外通过 `pipeline.edit(apply=False|True)` 预览 diff 后原子修图；通过 `StateSnapshot.report(baseline=...)` 查看耗时与 ETA 对比；内置 `tasklite status | set-status | remove` 运维 CLI（[使用手册 §4](docs/GUIDE.md#4-统一状态管理与图修整运维run-外-api) · [§5](docs/GUIDE.md#5-只读一致状态快照对比报告与运维-cli)）。
7. **可选扩展**：`tasklite.wrappers.discovery` 提供基于档案已见集合的增量分页扫描，`tasklite.wrappers.http` 提供可组合 HTTP 缓存与重试（[API 手册 §9](docs/API.md#9-可选扩展与测试辅助模块)）。

---

## 🏗️ 架构总览

```mermaid
flowchart LR
  U["你的代码：注册 Task 与 Handler"] --> P["TaskLite 门面"]
  P --> S["调度器：DAG 依赖 + Trigger + 限速容量"]
  S -->|"派发 Job"| W["隔离 Worker 进程树"]
  W -->|"TaskResult 结算"| S
  S <--> DB[("SQLite 状态库：Task / Job / Attempt")]
  W --> F["FileSpec 产物：output / input / cache"]
  F -->|"输入变更触发重算"| S
  DB --> O["只读观测：StateSnapshot / report / tasklite CLI"]
  E["pipeline.edit：Run 外原子修图"] -->|"预览 diff 后提交"| DB
```

- **主进程不跑业务代码**：调度器只在主进程运行，负责依赖判断、限速、事务结算与文件清理授权；同一状态库同时只允许一个活动调度实例。
- **单作业独立进程树**：每个 Job 隔离执行，超时、退出或中断时整棵进程树（含孙进程）原子回收。
- **Run 外观测与修图**：只读快照、CLI 与原子图修整均在 Run 外操作，不干扰运行中的调度。

---

## 🚀 快速上手

### 安装

要求 **Python ≥ 3.10**，零外部依赖（PyPI 包名为 `tasklite-engine`，Python 导入名为 `tasklite`）：

```bash
pip install tasklite-engine
```

### 最小示例

下面的示例用本地 `state.db` 编排两条带依赖的作业，并在 `fetch` 上施加调用间隔限速与超时保护：

```python
from tasklite import Job, SQLiteBackend, StateSnapshot, Task, TaskLite, TaskResult
from tasklite.resource import IntervalResource


def fetch(job, ctx):
    return TaskResult.success(metadata={"text": f"hello {job.payload['name']}"})


def summarize(job, ctx):
    return TaskResult.success(metadata={"done": True})


if __name__ == "__main__":
    with TaskLite(SQLiteBackend("./state.db"), max_workers=4) as pipeline:
        pipeline.register_resource(IntervalResource("api", interval_seconds=0.1))
        pipeline.register_task(Task("fetch", fetch, resources={"api": 1.0}, timeout_seconds=30.0))
        pipeline.register_task(Task("summarize", summarize))

        first = Job("fetch", "doc_1", payload={"name": "TaskLite"})
        second = Job("summarize", "doc_1", depends_on=[first.uid])
        pipeline.enqueue(first)
        pipeline.enqueue(second)

        pipeline.run()
        with StateSnapshot.open(pipeline) as state:
            print(state.get_job(second.uid))
```

再次运行同一脚本时，已落盘成功的作业会自动跳过；中途按 `Ctrl+C` 会优雅排空在途作业并保留队列，下次重启接着跑。

### 跑完之后：观测与安全修图

```python
from tasklite import SQLiteBackend, StateSnapshot, TaskLite

with StateSnapshot.open("./state.db", mode="eager") as snap:
    print(snap.report())

with TaskLite(SQLiteBackend("./state.db")) as pipeline:
    with pipeline.edit(apply=False) as tx:  # apply=False 仅预览，apply=True 才原子提交
        tx.set_status("fetch::doc_1", "pending", recursive=True)
        print(tx.diff())
```

也可直接在终端查看状态与 ETA，或执行状态运维：

```bash
tasklite status ./state.db
tasklite set-status ./state.db fetch::doc_1 pending --recursive --apply
```

---

## 🧪 示例与文档导航

仓库 `examples/` 提供 5 组零参数开箱即跑的自演示脚本（详见 [使用手册 §8](docs/GUIDE.md#8-常用场景可运行示例索引)）：

| 主题 | 示例脚本 |
| :--- | :--- |
| DAG 依赖链、具名产物传递与目录预授权 | [`examples/trigger_chain.py`](examples/trigger_chain.py) |
| 周期限速、并发配额与自动重试预算 | [`examples/rate_limit_and_retry.py`](examples/rate_limit_and_retry.py) |
| 动态派生子作业、事务游标与增量分页扫描 | [`examples/dynamic_spawn_and_cursor.py`](examples/dynamic_spawn_and_cursor.py) |
| 前后快照对比报告、`Exclude` 留队与 `on_input_change` | [`examples/snapshot_report_and_exclude.py`](examples/snapshot_report_and_exclude.py) |
| Run 外原子图迁移（换盘、纳管、改名、重跑、插层） | [`examples/edit_migrations/`](examples/edit_migrations/) |

**核心文档**：
- [**使用手册 (`docs/GUIDE.md`)**](docs/GUIDE.md)：三层模型、Trigger、文件授权、原子修图、只读快照与运维 CLI 完整指南
- [**API 参考手册 (`docs/API.md`)**](docs/API.md)：公开类/方法签名、环境变量、异常契约与可选扩展
- [**领域词典 (`CONTEXT.md`)**](CONTEXT.md)：标准术语与组件职责定义
- [**架构决策 (`docs/adr/`)**](docs/adr/) · [**演进路线图 (`docs/ROADMAP.md`)**](docs/ROADMAP.md) · [**更新日志 (`CHANGELOG.md`)**](CHANGELOG.md)

---

## 📦 兼容性与许可证

- **运行环境**：Python 3.10 – 3.14，原生支持 Linux、macOS 与 Windows。
- **状态库格式**：3.x 采用 SQLite Schema 6，旧库（Schema ≤ 5）不提供原地迁移，详见 [迁移指引](docs/GUIDE.md#7-破坏性调用迁移指引与旧库说明)。
- **许可证**：[MIT License](LICENSE)。
