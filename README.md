# TaskLite

> **A zero-dependency, SQLite-backed local DAG task runner with process isolation.**
>
> 为单机 Python 批处理脚本提供持久状态、DAG 依赖编排、并发与速率控制，以及作业级进程树隔离。纯标准库实现，全部状态保存在一个本地 SQLite 文件中，以库的形式直接嵌入你的脚本运行。

[![Python Version](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![CI](https://github.com/CaptainLi321/tasklite/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CaptainLi321/tasklite/actions/workflows/ci.yml)

当前版本 **3.0.3** · [使用手册](docs/GUIDE.md) · [公开 API 手册](docs/API.md) · [更新日志](CHANGELOG.md)

---

## TaskLite 是什么

一个长时间运行的批处理脚本，通常要成批处理成百上千个数据单元：调用大模型、抓取与清洗数据、转码音视频、跑离线 ETL。TaskLite 把每个数据单元建模为一个**作业（Job）**，由主进程统一调度，并把每次状态变化以事务形式写入 SQLite，从而为脚本带来四项确定的保证：

| 保证 | 机制 |
| :--- | :--- |
| **进度可持久、可续跑** | 每个作业的终态在结算时与执行记录同一事务提交；再次运行时，已成功的作业按触发规则跳过，未执行的作业继续排队 |
| **作业彼此隔离** | 每个作业运行在独立子进程树中；超时、异常退出或主进程中止时，整棵进程树（含孙进程）一并回收 |
| **依赖关系可编排** | 用 `depends_on` 声明 DAG，上游失败自动级联到下游；可按输入文件变化增量重算 |
| **资源用量可控** | `CapacityResource` 约束并发配额，`IntervalResource` 约束调用间隔，按作业声明用量 |

**设计边界**：TaskLite 专注于单机、嵌入式、单状态文件的批处理编排——一个状态库同一时刻由一个调度实例驱动，状态即文件，随脚本一起复制、备份与检查。多机分布式调度、实时消息流转与常驻定时调度不在它的设计目标之内。

---

## 快速上手

### 安装

要求 Python ≥ 3.10，仅依赖标准库。PyPI 包名为 `tasklite-engine`，导入名为 `tasklite`：

```bash
pip install tasklite-engine
```

### 最小示例

下面的脚本为两篇文档各建立一条 `fetch → summarize` 流水线：`fetch` 受调用间隔限速与超时保护，并把输出文件以具名产物 `raw` 交给下游；`summarize` 通过 `FileSpec.from_output` 引用该产物。

```python
from tasklite import FileSpec, Job, SQLiteBackend, StateSnapshot, Task, TaskLite, TaskResult
from tasklite.resource import IntervalResource


def fetch(job, ctx):
    out = ctx.file_path("raw")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(f"hello {job.payload['name']}", encoding="utf-8")
    return TaskResult.success()


def summarize(job, ctx):
    text = ctx.file_path("raw").read_text(encoding="utf-8")
    return TaskResult.success(metadata={"summary": text.upper()})


if __name__ == "__main__":
    with TaskLite(SQLiteBackend("./state.db"), max_workers=4) as pipeline:
        pipeline.register_resource(IntervalResource("api", interval_seconds=0.2))
        pipeline.register_task(Task("fetch", fetch, resources={"api": 1.0}, timeout_seconds=30.0))
        pipeline.register_task(Task("summarize", summarize))

        for doc in ("doc_1", "doc_2"):
            fetch_job = Job(
                "fetch",
                doc,
                payload={"name": doc},
                files={"raw": FileSpec(f"./out/{doc}.txt", role="output")},
            )
            summarize_job = Job(
                "summarize",
                doc,
                depends_on=[fetch_job.uid],  # uid 形如 "fetch::doc_1"
                files={"raw": FileSpec.from_output(fetch_job.uid, "raw", role="input")},
            )
            pipeline.enqueue(fetch_job)
            pipeline.enqueue(summarize_job)

        pipeline.run()

        with StateSnapshot.open(pipeline) as snap:
            info = snap.get_job("summarize::doc_1")
            print(info["status"], info["result"]["metadata"])
            # succeeded {'summary': 'HELLO DOC_1'}
```

handler 运行在独立子进程中，必须是模块顶层可导入的函数，并显式返回 `TaskResult.success()`、`TaskResult.failure()` 或 `TaskResult.retry()`。声明为 `role="output"` 的文件会在作业成功时由主进程核验其存在。

### 运行、中断与重跑

同一个脚本可以反复执行，每次运行的行为由状态库中的事实决定：

| 情形 | TaskLite 的处理 |
| :--- | :--- |
| 再次运行同一脚本 | 已成功的作业按默认触发规则 `trigger="once"` 跳过，只执行尚未完成的作业 |
| 运行中按 `Ctrl+C` 或收到 `SIGTERM` | 停止派发新作业，等待在途作业结算后退出；未执行的 `pending` 作业留在队列，下次运行继续 |
| 主进程被异常终止 | 下次启动时，遗留的 `running` 作业被收敛为 `failed`，并追加一条失败执行记录；`pending` 作业原样保留 |
| 需要自动重跑失败项 | 为任务配置 `trigger="until_success"`；默认的 `once` 会跳过失败档案中的作业。也可以在运行之外用 `pipeline.edit()` 或 CLI 将其重置为 `pending` |

> [!NOTE]
> 崩溃遗留的 `running` 作业结果未知，TaskLite 将其如实记为失败，交由触发规则或人工运维决定是否重跑。完整恢复边界见 [使用手册 §2](docs/GUIDE.md#2-task--job--attempt-三层模型)。

---

## 核心概念

TaskLite 用三层正交模型区分“规则”“数据”与“执行”：

| 层级 | 含义 | 生命周期 |
| :--- | :--- | :--- |
| **Task（任务）** | 一类工作的规格：handler、默认资源、重试预算、超时与触发规则 | 代码即规格，进程内注册，不落盘 |
| **Job（作业）** | 一个待处理的数据单元，身份为 `uid = "<task_type>::<job_id>"` | 持久化于状态库，身份不可变 |
| **Attempt（尝试）** | 一次实际的物理执行，记录起止时间、结果与错误信息 | 只追加，运维操作不删除 |

**Trigger** 决定一次运行中已入队的作业是否启动，内置四种：

| Trigger | 尚无终态 | 已成功 | 已失败 |
| :--- | :---: | :---: | :---: |
| `once`（默认） | 执行 | 跳过 | 跳过 |
| `until_success` | 执行 | 跳过 | 执行 |
| `always` | 执行 | 执行 | 执行 |
| `on_input_change` | 执行 | 输入文件更新时执行 | 执行 |

`on_input_change` 依据作业声明为 `role="input"` 的文件修改时间判断：输入未变则跳过，输入更新则重新执行。Trigger 只负责“本次是否启动”；启动后的故障重试由 `TaskResult.retry()` 与 `max_retries_per_run` 预算控制。

---

## 观测与运维

### 只读快照与报告

`StateSnapshot.open()` 以只读事务打开状态库，提供结构化查询（`get_job` / `iter_jobs` / `iter_attempts`）和面向人的进度报告：

```python
from tasklite import StateSnapshot

with StateSnapshot.open("./state.db") as snap:
    print(snap.report())  # 四态计数、各任务耗时统计、在途作业 ETA、排队与失败明细
```

需要对比一次运行带来的变化时，在运行前后各取一份 `mode="eager"` 快照（读取后立即释放连接），再以实例方法 `after.report(baseline=before)` 生成区间对比报告。

### 原子修改状态与依赖图

在运行之外，所有状态修改都经由 `pipeline.edit()` 事务完成。`apply` 为必填参数：`apply=False` 只校验并预览差异，`apply=True` 在全图校验通过后原子提交。

```python
from tasklite import SQLiteBackend, TaskLite

with TaskLite(SQLiteBackend("./state.db")) as pipeline:
    with pipeline.edit(apply=False) as tx:
        tx.set_status("fetch::doc_1", "pending", recursive=True)  # 连同下游一起重置
        print(tx.diff())
```

事务退出时统一校验依赖闭合、无环与产物契约，任一违规即整单回滚；执行记录（Attempt）始终完整保留。

### 命令行

安装后提供 `tasklite` 命令（等价于 `python -m tasklite`）。修改类子命令默认只打印预览，传入 `--apply` 才提交，并且必须显式选择 `--recursive` 或 `--no-recursive`：

```bash
tasklite status ./state.db                                                # 只读状态与 ETA 报告
tasklite set-status ./state.db fetch::doc_1 pending --recursive           # 预览
tasklite set-status ./state.db fetch::doc_1 pending --recursive --apply   # 提交
tasklite remove ./state.db summarize::doc_2 --scope failed --no-recursive # 预览移除失败档案条目
```

完整参数与退出码见 [API 手册 §7](docs/API.md#7-极简运维命令行入口)。

---

## 能力一览

- **持久化与恢复**：`Task / Job / Attempt` 三层模型，终态与执行记录同一事务提交；崩溃遗留状态按确定规则收敛（[使用手册 §2](docs/GUIDE.md#2-task--job--attempt-三层模型)）。
- **DAG 与增量重算**：`depends_on` 依赖、上游失败级联、四种内置 Trigger（[使用手册 §2](docs/GUIDE.md#2-task--job--attempt-三层模型)）。
- **进程树隔离**：POSIX 进程组与 Windows Job Object 回收整棵子进程树；主进程异常终止时 worker 进程树联动清理；`Ctrl+C` / `SIGTERM` 优雅排空（[使用手册 §3](docs/GUIDE.md#3-标准调用顺序与最小示例)）。
- **资源与运行筛选**：`CapacityResource` / `IntervalResource` 控制并发与速率；`pipeline.run(exclude=Exclude(task_type=...))` 让指定类型的作业本次留队（[使用手册 §6](docs/GUIDE.md#6-候选顺序重试节奏与运行排除)）。
- **文件声明与清理授权**：`FileSpec` 统一声明 `input` / `output` / `cache`，`FileSpec.from_output` 具名引用上游产物；删除类操作需显式请求，并由主进程按授权执行（[使用手册 §3](docs/GUIDE.md#3-标准调用顺序与最小示例)）。
- **动态派生与游标**：handler 内通过 `ctx.spawn` 派生子作业、`ctx.set_cursor` 记录进度，二者随作业成功原子提交（[使用手册 §3](docs/GUIDE.md#3-标准调用顺序与最小示例)）。
- **运维闭环**：`pipeline.edit()` 原子修图、`StateSnapshot` 只读观测与对比报告、`tasklite` CLI（[使用手册 §4](docs/GUIDE.md#4-统一状态管理与图修整运维run-外-api) · [§5](docs/GUIDE.md#5-只读一致状态快照对比报告与运维-cli)）。

---

## 架构

```mermaid
flowchart LR
  subgraph Runtime["运行期 · pipeline.run()"]
    direction TB
    S["主进程调度器<br/>依赖判断 · 资源配额 · 事务结算"] -->|"派发 Job"| W["Worker 子进程树<br/>执行 handler · 超时整树回收"]
    W -->|"TaskResult · 文件产物"| S
  end

  S <-->|"WAL 事务"| DB[("SQLite 状态库<br/>Task / Job / Attempt")]

  subgraph Offline["运行之外"]
    direction TB
    O["只读观测<br/>StateSnapshot · tasklite status"]
    E["原子修图<br/>pipeline.edit · tasklite set-status / remove"]
  end

  DB --> O
  E -->|"预览后提交"| DB
```

- **调度与执行分离**：主进程只负责依赖判断、资源仲裁、事务结算与文件清理授权，业务代码全部在 worker 子进程中执行。
- **单写者状态库**：通过 `<state_path>.lock` 文件锁保证同一状态库同一时刻只有一个调度实例写入。
- **观测与修改分道**：只读快照可随时打开；状态修改集中在运行之外的 `edit()` 事务中完成。

---

## 示例与文档

`examples/` 下的脚本均可零参数直接运行，在临时目录中自包含演示并断言结果（索引见 [使用手册 §8](docs/GUIDE.md#8-常用场景可运行示例索引)）：

| 主题 | 脚本 |
| :--- | :--- |
| DAG 依赖链、具名产物传递与目录预授权 | [`examples/trigger_chain.py`](examples/trigger_chain.py) |
| 调用间隔限速、并发配额与重试预算 | [`examples/rate_limit_and_retry.py`](examples/rate_limit_and_retry.py) |
| 动态派生子作业、事务游标与增量分页扫描 | [`examples/dynamic_spawn_and_cursor.py`](examples/dynamic_spawn_and_cursor.py) |
| 前后快照对比报告、`Exclude` 留队与 `on_input_change` | [`examples/snapshot_report_and_exclude.py`](examples/snapshot_report_and_exclude.py) |
| 运行之外的原子图迁移：换盘、纳管、改名、重跑、插层 | [`examples/edit_migrations/`](examples/edit_migrations/) |

**可选扩展**（本版不作稳定兼容承诺，详见 [API 手册 §9](docs/API.md#9-可选扩展与测试辅助模块)）：

- `tasklite.wrappers.discovery`：基于已见集合去重的增量分页扫描
- `tasklite.wrappers.http`：可组合的 HTTP 请求重试与响应缓存
- `tasklite.testing`：handler 单元测试辅助工具

**文档**：

- [使用手册 `docs/GUIDE.md`](docs/GUIDE.md)：三层模型、Trigger、文件授权、原子修图、只读快照与 CLI
- [API 手册 `docs/API.md`](docs/API.md)：公开签名、参数约束、异常契约与环境变量
- [领域词典 `CONTEXT.md`](CONTEXT.md)：标准术语与组件职责
- [架构决策 `docs/adr/`](docs/adr/) · [路线图 `docs/ROADMAP.md`](docs/ROADMAP.md) · [更新日志 `CHANGELOG.md`](CHANGELOG.md)

---

## 兼容性与许可证

- **Python**：3.10 – 3.14。
- **平台**：Linux 与 Windows 为主要验证平台；macOS 纳入 CI 测试矩阵。文件清理在各平台的安全边界见 [API 手册 §3.5](docs/API.md#35-filespec-统一文件声明与清理授权)。
- **状态库**：3.x 使用 SQLite Schema 6；Schema ≤ 5 的旧库不做原地迁移，请以新的状态库路径启动，详见 [迁移指引](docs/GUIDE.md#7-破坏性调用迁移指引与旧库说明)。
- **许可证**：[MIT](LICENSE)。
