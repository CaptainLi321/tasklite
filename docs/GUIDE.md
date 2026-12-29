# TaskLite 使用手册

> 本文档是 TaskLite 3.0.0 的官方使用手册，系统定义公开导入面、Task / Job / Attempt 三层模型与数据库 Schema 6、Trigger 与恢复边界、`JobContext` 与统一文件声明授权、原子图修整运维（`TaskLite.edit()`），以及只读一致状态快照（`StateSnapshot`）与极简运维 CLI。项目概览与快速上手见 [`README.md`](../README.md)，公开 API 权威参考手册见 [`docs/API.md`](API.md)，架构决策记录见 [`docs/adr/`](adr/)。

---

## 1. 公开导入面与架构边界

**唯一承诺稳定的顶层公开导入面**是 `tasklite/__init__.py` 导出的核心 12 个名称：

```python
from tasklite import (
    TaskLite, SQLiteBackend, MemoryBackend, Task, Job, JobContext, TaskResult,
    FileSpec, StateSnapshot, TaskLiteError, make_job_uid, parse_job_uid,
)
```

`SQLiteBackend(path, /)` 与 `MemoryBackend()` 是不可变的后端配置值对象，由 `TaskLite(backend, /, *, max_workers=4)` 的必填首参接收：`TaskLite(SQLiteBackend("./state.db"), max_workers=4)` 或 `TaskLite(MemoryBackend())`。传入字符串或其他对象抛出 `TaskLiteError`；`SQLiteBackend` 的相对路径按实例构造时固定的工作目录解析；同一个 `MemoryBackend()` 传给两个 `TaskLite` 得到两个互相独立的内存库。`Backend`、`StateBackend` 等后端扩展名字为 3.x 预留，3.0 不导出，详见 [ADR-0013](adr/0013-pre-3.0-api-naming-finalization.md)。

`JobContext` 不可直接构造，只由框架在 worker 内创建；测试请使用 `tasklite.testing.fake_ctx`。

**命名与参数约定**：
- 布尔状态属性沿用 stdlib 惯例，不强加 `is_` 前缀（如 `closed`、`is_running`、`HttpResponse.ok`）；
- **仅位置参数（`/`）规则**：门面（`TaskLite`）、事务（`EditTransaction`）、上下文（`JobContext`）、快照（`StateSnapshot`）和配置对象（`SQLiteBackend`、`Resource`、`CapacityResource`、`IntervalResource`）的身份与主对象参数一律使用仅位置参数（`/`），其形参名不属于契约，不可按关键字传入；字段同名的领域记录构造器与编解码器（`Task`、`Job`、`make_job_uid`、`FileSpec`、`FileSpec.from_output`）保持可用关键字传参。
- **三套词形对照**：状态（形容词）、单次物理执行事件（名词）与档案集合（复数）各司其职，互不混用：

| 维度 | 对应字段 / 参数 | 合法取值 | 含义与归属 |
| --- | --- | --- | --- |
| **Job 状态** | `status`（`JobStatus`） | `"pending"` \| `"running"` \| `"succeeded"` \| `"failed"` | 作业当前所处生命周期状态（形容词） |
| **单次结果** | `outcome`（`Outcome`） | `"success"` \| `"failure"` \| `"retry"` | `TaskResult.outcome` 与 `Attempt` 单次物理执行结果（名词） |
| **档案分区** | `scope` | `"queue"` \| `"successes"` \| `"failed"` | `EditTransaction.remove(scope=...)` 与 CLI `--scope` 目标分区集合（底层物理表 `failed`） |

资源协议、内置资源、运行排除规则与领域值类型别名从各自职责模块导入，不在根包重复导出：

```python
from tasklite.resource import (
    Availability,
    CapacityResource,
    IntervalResource,
    Resource,
    ResourceRuntime,
)
from tasklite.selection import Exclude
from tasklite.models import AuthorizationRecord, FileRole, JobStatus, Outcome
```

可选工具（HTTP 请求、Discovery 扫描、测试辅助等）保留在各自模块中，**本版暂不承诺稳定兼容**，完整导出清单与签名见 [`docs/API.md`](API.md#9-可选扩展与测试辅助模块)（其中 `tasklite.wrappers.http` 完整清单见 [`docs/API.md` §9.2](API.md#92-tasklitewrappershttp-http-工具集)）：

```python
from tasklite.wrappers.discovery import register_discovery
from tasklite.testing import fake_ctx, patch_authorizer, patch_cleanup
```

HTTP 工具返回 `HttpResponse`，4xx／5xx 响应保留状态、响应头和正文，传输异常原样抛出。handler 可显式 `return response.to_task_result()`：2xx／3xx 成功、`RETRYABLE_STATUSES` 中的状态码（408、425、429 及可恢复的 5xx）申请重试、其余非 2xx／3xx 失败（`501`／`505` 等确定性服务端错误不重试）；状态码与可得的 Retry-After 秒数放在业务 metadata 中，不隐式控制资源或等待。`HttpExecutor(store, max_inline_retries=...)` 仅在一次请求调用内进行有限本地重试（与核心的 `max_retries_per_run` 是两层不同的重试），且内部已自动通过 `store.cached()` 包装抓取函数，直接调用 `HttpExecutor(store, max_inline_retries=2).wrap(urllib_fetch)` 即可，无需在外层叠加 `store.cached(...)`；429 立即返回，本地耗尽返回最后响应或抛出原始传输异常。

### 保留命名空间

以下名字空间保留给框架，自定义名称须避开：

| 命名空间 | 规则 |
| --- | --- |
| 资源名 | 以 `__` 开头的名字保留给框架；`register_resource` 一律拒绝，`Task`/`Job` 的 `resources` 中只放行 `"__workers__"` |
| `__workers__` | 框架隐式注册 `CapacityResource("__workers__", capacity=max_workers)`，每个 Job 默认占 1 个槽位；写 `resources={"__workers__": n}` 表示占用 n 个 worker 槽位（单个作业内部自带多进程/多线程时使用），`n` 必须是 ≥ 1 的整数值 |
| 触发器名 | 不带点号的标识符属于内置触发器；自定义触发器名必须包含 `.`（如 `"myapp.business_hours"`） |
| 游标键 | 以 `__` 开头的键保留给框架，读写均抛出 `TaskLiteError`；官方 wrappers 约定使用 `tasklite.` 前缀（如 `CursorSeenIndex` 使用 `tasklite.discovery.seen.v1:`，SQLite 管线推荐改用 `state_path` / `ArchiveSeenIndex` 零游标推导），第三方库建议使用 `<包名>.` 前缀 |
| CLI 与环境变量 | `tasklite <子命令>` 名称与 `TASKLITE_*` 环境变量保留给框架 |

### 架构红线与分层依赖

- **分层单向依赖**：
  - `tasklite/models/` 严禁反向 import `tasklite/engine/`（IPC 声明读写下沉 `tasklite/utils/ipc.py`）；
  - `tasklite/utils/` 严禁反向 import `tasklite/wrappers/`；
  - 核心层（`tasklite/engine/`, `tasklite/backend/`, `tasklite/models/`, `tasklite/utils/`）严禁依赖 `tasklite/wrappers/`。
- **单射编码红线**：所有业务标识与复合 UID 派生，一律使用可逆单射编码（`make_job_uid` / `parse_job_uid`），禁止丢弃式净化。
- **单一出口原则**：Job 终结唯一经由 `CompletionMachine.complete_job` 收尾；失败终态登记唯一经由 `StateStore.apply_failure` 收敛。
- **数据库严格版本边界**：当前状态库格式为 Schema 6（`user_version=6`）。旧库（Schema ≤ 5、非空版本 0 库或异形库）在只读预检阶段 **fail-loud 拒绝启动**，不提供自动原地迁移。

---

## 2. Task / Job / Attempt 三层模型

TaskLite 采用规格、逻辑实例与物理轨迹正交的三层模型：

| 层级 | 职责与定义 | 持久化与生命周期 |
|---|---|---|
| **Task（任务 / 规格）** | 进程内静态规格模板：`task_type`、handler、默认 `resources`、`max_retries_per_run`、`timeout_seconds` | 进程内代码规格，不持久化；注册于 `TaskLite.register_task` |
| **Job（作业 / 逻辑实例）** | 一次有界激活的逻辑作业；`uid = make_job_uid(task_type, job_id)` 身份唯一且不变 | `queue` 行 `job_snapshot` JSON（`job_uid` 为主键） |
| **Attempt（尝试 / 物理轨迹）** | 单次物理进程执行的尝试记录：执行代号、起止时间、`outcome` 终态、结果与错误信息；序号 `attempt_no` 通过 `ctx.attempt_no` 在 handler 中读取（`Job` 上没有该属性） | **append-only** 物理记录于 `attempts` 表 |

### Task：规格层

`Task` 是不可变数据类，定义某类任务的处理逻辑与默认资源/预算约束：

```python
from tasklite import Task, TaskResult

def my_handler(job, ctx):
    return TaskResult.success(metadata={"processed": True})

task = Task(
    "download",                    # task_type（原始非空 str）
    my_handler,                    # handler 签名 Callable[[Job, JobContext], TaskResult]
    resources={"api": 1.0},        # 默认资源占用
    max_retries_per_run=3,         # 单次运行内最大重试预算（默认 3）
    timeout_seconds=3600.0,        # 执行超时秒数（默认 3600，必须为有限正数）
    trigger="once",                # 本次 Run 的启动规则（默认 once）
)
pipeline.register_task(task)  # 唯一形态：register_task(Task(...), /)
```

`TaskRegistry` 契约：`task_type` 一对一绑定；重复注册与未注册查询均抛出 `TaskLiteError`。

### Job：逻辑实例层

`Job` 表示具体的作业实例。未指定的规格参数（传 `None`）将在入队时自动继承对应 `Task` 模板的默认值：

```python
from tasklite import Job, FileSpec

job = Job(
    "download",
    "item_001",
    payload={"url": "https://example.com/file.zip"},  # 业务参数（须可 JSON 序列化）
    depends_on=["preprocess::batch_1"],              # DAG 依赖的上游 job_uid 列表
    files={                                          # 预声明文件规范
        "output_zip": FileSpec("data/file.zip", role="output", delete_existing=True),
    },
    resources={"api": 1.0},                          # 可覆盖 Task 默认值
    max_retries_per_run=3,                           # 可覆盖 Task 默认值
    timeout_seconds=1800.0,                          # 可覆盖 Task 默认值
)

print(job.uid)  # "download::item_001"
```

#### 身份与单射编码

`task_type` 与 `job_id` 接收原始非空字符串，允许包含冒号。框架通过 `make_job_uid` 将百分号、冒号和不可打印字符透明转义为可逆 UTF-8 `%XX`，以 `::` 分隔两个已转义组成部分生成 `job.uid`；`parse_job_uid` 还原原始字段。调用者无需预编码或手工拼接 UID。

#### Trigger：本次 Run 的启动判断

Trigger 只决定一次 Run 中已入队 Job 是否启动，不主动入队，也不控制一次启动后的故障重试。内置名称为 `once`、`until_success`、`always` 与 `on_input_change`；`until_success` 在已有失败终态时允许再次启动。

| Trigger | 无终态记录 | 当前成功档案 | 当前失败档案（含取消） |
| --- | --- | --- | --- |
| `once` | 执行 | 跳过 | 跳过 |
| `until_success` | 执行 | 跳过 | 执行 |
| `always` | 执行 | 执行 | 执行 |
| `on_input_change` | 执行 | 按输入变化契约判断 | 执行 |

同一 Run 内由 `TaskResult.retry` 产生的重试不重复求值 Trigger；新 Run 接续仍在 `pending` 的作业会重新求值。Trigger 返回 False 表示本次无需执行，不产生成功证据或 Attempt，也不等同于 `Exclude` 的留队。

> [!NOTE]
> **自定义 Trigger 扩展**：如需注册自定义 Trigger 判定函数，可通过 `pipeline.register_trigger` 注册。注意 `register_trigger` 与回调入参 `TriggerContext` 属于非稳定扩展接缝，不作稳定兼容承诺；详细签名与参数契约见 [`docs/API.md`](API.md#24-注册接口资源任务与触发规则)。

### Attempt：执行轨迹（append-only 旁路面）

派发时只将 Job 持久化为 `running` 并分配单调递增的 `attempt_no`（handler 内以 `ctx.attempt_no` 读取，跨 Run 单调递增，不是本轮重试计数），不插入 Attempt。执行结算时，Attempt 与 Job 状态、档案及暂存效果在同一事务中追加；已提交的 Attempt 不再更新。异常退出遗留的 `running` 在下次取得状态库执行权后按失败结算，未派发的 `pending` 保留并参与新 Run 的 Trigger 判断。

`outcome` 词汇表（`TaskResult.outcome` 与 Attempt、快照中的 `outcome` 使用同一词汇）：

- `success`：执行成功并结算；
- `failure`：本次执行失败；通常 Job 进入 `failed`，但动态文件授权拒绝或等待期间停止时，受阻 worker 结束后 Job 回到 `pending`，本 Run 临时排除；
- `retry`：执行失败但已安排重入队重试。

**旁路观测解耦**：`attempts` 表为仅追加表，不参与成功/失败集合的互斥。系统由此实现「当前终态唯一（`successes` / `failed`）」与「历史完全可追溯（`attempts`）」的彻底正交。

### SQLite Schema 6 物理结构

Schema 6 包含以下核心表：
1. `queue(job_uid TEXT PRIMARY KEY, queue_position INTEGER, job_snapshot TEXT, status TEXT, run_id TEXT, attempt_no INTEGER, started_at TEXT)`
2. `successes(job_uid TEXT PRIMARY KEY, metadata TEXT)`
3. `failed(job_uid TEXT PRIMARY KEY, metadata TEXT, payload TEXT)`
4. `attempts(attempt_id INTEGER PRIMARY KEY AUTOINCREMENT, job_uid TEXT, attempt_no INTEGER, run_id TEXT, outcome TEXT, started_at TEXT, settled_at TEXT, job_snapshot TEXT, files TEXT, result TEXT, error_message TEXT)`
5. `job_sequences(job_uid TEXT PRIMARY KEY, last_attempt_no INTEGER)`
6. `cursors(key TEXT PRIMARY KEY, value TEXT)`
7. `engine_metadata(key TEXT PRIMARY KEY, value TEXT)`
8. `authorizations(path TEXT PRIMARY KEY, target_type TEXT, authorized_at TEXT)`

`job_sequences` 是独立编号进度，不从当前队列、终态档案或 `attempts` 最大值推导。通过 `TaskLite.edit()` 的 `tx.remove()` 清除某 UID 的队列与终态档案后（`edit()` / CLI 永不删除 `attempts` 物理轨迹），重新入队相同 `job_uid`，`attempt_no` 仍从该 UID 已分配到的位置继续单调递增；人工状态修改不推进编号。

### 下次启动的恢复边界

取得状态库级执行权后，框架先收敛遗留状态，再开始新 Run 的 Trigger 判断和派发：

| 数据库事实 | 启动处理 |
| --- | --- |
| Job 为 `pending` | 保留，参与新 Run 启动判断，本次 Run 的重试预算从零开始 |
| Job 为 `running` | 按原 `run_id` 与 `attempt_no` 原子追加一条失败 Attempt，转为 `failed`，失败原因记录为“上次执行未完成结算，实际结果未知” |
| 本次终态已提交 | 保持 `succeeded` / `failed`，不受之后进程退出影响 |
| 终态档案与当前记录冲突 | 明确报错停止，不猜测哪条记录正确 |

恢复不根据残留产物或迟到 Pipe 消息补造成功，不自动接续旧执行，也不声称旧 worker 或它启动的外部程序已经停止。正常 Ctrl+C 或 `stop()` 的排空不属于异常退出恢复；只读 `StateSnapshot` 不执行恢复写入。

---

## 3. 标准调用顺序与最小示例

TaskLite 遵循确定性的调用顺序：

**初始化 → 注册（`register_resource` / `register_task`）→ `enqueue` → `run()` → `close()` / `with`**

> **注意**：管理类 API（`edit()` / `get_cursor` / `set_cursor` / `grant_authorization` / `list_authorizations` / `revoke_authorization`）必须在 `run()` 外调用。

### 最小可运行示例

```python
from tasklite import FileSpec, Job, SQLiteBackend, Task, TaskLite, TaskResult
from tasklite.resource import IntervalResource


def fetch_handler(job: Job, ctx) -> TaskResult:
    # 相对路径按 TaskLite 构造时固定的工作目录解析。
    out_file = ctx.declare_file(
        "dest",
        FileSpec(f"output/files/{job.job_id}.txt", role="output"),
    )
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(job.payload["content"], encoding="utf-8")
    return TaskResult.success()


if __name__ == "__main__":
    with TaskLite(SQLiteBackend("./state.db")) as pipeline:
        pipeline.register_resource(IntervalResource("net", interval_seconds=0.1))
        pipeline.register_task(Task("fetch", fetch_handler, resources={"net": 1.0}))
        pipeline.enqueue(Job("fetch", "item_1", payload={"content": "示例一"}))
        pipeline.enqueue(Job("fetch", "item_2", payload={"content": "示例二"}))
        pipeline.run()
```

#### 跨线程 / 信号停机（`stop()`）

`pipeline.run()` 正常返回时调度循环已经结束，无需再调用 `pipeline.stop()`。`stop()` 专用于**在 `run()` 执行期间**由其他线程或信号处理器请求优雅排空（立刻停止新派发，等待所有在途子进程自然结算后退出；`run(install_signals=True)` 默认已自动将 `SIGINT`/`SIGTERM`/Windows `SIGBREAK` 路由至 `stop()`）。在 `run()` 之外（包括 `run()` 启动前或正常返回后）调用 `stop()` 为无操作且**不会锁存**，不影响后续新启动的 `run()`。

- **不支持终端作业控制挂起（`Ctrl+Z` / `SIGTSTP`）**：主进程被挂起时单调时钟继续推进，`SIGCONT` 恢复后不补偿超时，可能触发在途作业超时；如需暂停请使用 `Ctrl+C` / `stop()` 优雅排空后重跑。
- **POSIX 父死联动回收边界**：POSIX 下主进程异常被 `SIGKILL`/OOM 终止时，框架通过每 Worker 独立管道联动清扫进程组（与 Windows `KILL_ON_JOB_CLOSE` 对等），但 C 扩展永久持有 GIL 卡死或业务代码主动调用 `setsid()` 脱离进程组的情形不在内核覆盖范围内。

实例构造时捕获主进程当前工作目录，作为该实例固定且统一的相对路径基准。`enqueue`、`ctx.spawn` 与运行期 `ctx.declare_file` 都使用该基准，不读取主进程或 worker 后来改变的工作目录；worker 改变自身 CWD 不改变子作业相对路径的含义。使用同一状态库接续执行时，应保持相同的实例路径基准；跨目录接续不在本版支持范围内。

### Handler 返回值与 TaskResult

Handler **必须显式返回 `TaskResult`**，严禁返回布尔值、元组或裸数据；返回值可通过 `result.outcome`（`"success"` | `"failure"` | `"retry"`）读取。`run()` 的返回值保留，当前为 `None`，调用方不应依赖：

- `TaskResult.success(*, message=None, metadata=None)`：执行成功，`metadata` 必须为严格合法的 JSON 对象；
- `TaskResult.failure(*, message=None, metadata=None)`：直接将 Job 结算为 `failed` 并写入失败档案，不消耗显式重试预算；
- `TaskResult.retry(*, message=None, metadata=None, consume_budget=True)`：请求重试，按当前重入队机制安排本次 Run 内的下一次执行；预算耗尽或 Run 已停止时不会自动开启下一次 Run。

### JobContext 运行时接口

传递给 handler 的 `ctx` 对象提供以下运行时能力：
- `ctx.job -> Job`：当前正在执行的作业逻辑实例（只读属性，禁止重新赋值）；
- `ctx.attempt_no -> int`：本次物理执行的全局序号（只读，跨 Run 单调递增）；
- `ctx.spawn(job: Job, /) -> None`：在子进程中动态派生子作业（父作业成功提交时原子入队，父作业失败则零发布）；
- `ctx.declare_file(name: str, spec: FileSpec, /) -> Path`：动态登记文件声明（`name`、`spec` 为仅位置参数），等待主进程完成必要授权及显式请求的前置删除后，返回规范绝对路径；不创建父目录；
- `ctx.file_path(name: str, /) -> Path`：查询已声明文件的绝对路径（`name` 为仅位置参数）；
- `ctx.get_cursor(key: str, /) -> str | None`：读取不早于派发时刻的已提交游标值（并保留本 worker 内 `set_cursor` 后的写后即读语义）；
- `ctx.set_cursor(key: str, value: str | None, /) -> None`：更新或删除游标（父作业成功提交时原子持久化，失败或重试丢弃）。

### 统一文件声明

预声明与运行期声明都使用同一个 `FileSpec`：

```text
FileSpec(
    path,
    *,
    role="input" | "output" | "cache",
    delete_existing=False,
    delete_on_failure=False,
    delete_on_success=False,
)
```

- 名称只由 `Job(files={...})` 的字典键或 `ctx.declare_file(name, spec)` 的参数指定，不写进 `FileSpec`；
- `role` 必填，仅支持 `input`、`output`、`cache`；`input` 禁止 `delete_existing=True`；
- 三项删除标记默认均为 False，只有显式请求时才可能由主进程执行清理；
- 框架不因声明自动创建文件、目录或父目录，handler 与外部程序负责实际业务写入；
- `ctx.file_path(name)` 与 `ctx.declare_file(name, spec)` 都返回规范绝对 `Path`，且统一使用实例构造时固定的路径基准。

### 文件操作授权管理

文件声明用于路径管理、依赖传递与清理请求，不是 handler 的写入沙箱。读取默认允许；当作业声明 `delete_existing`、`delete_on_failure` 或 `delete_on_success` 时，主进程拥有授权检查与清理执行职责：
- **Run 外显式预授权（推荐用于后台非交互流水线）**：
  ```python
  from tasklite import SQLiteBackend, TaskLite

  with TaskLite(SQLiteBackend("./state.db")) as pipeline:
      pipeline.grant_authorization("./output", target_type="directory")
      pipeline.grant_authorization("./output/report.csv", target_type="file")
      print(pipeline.list_authorizations())
      pipeline.revoke_authorization("./output/report.csv")  # path 为仅位置参数
  ```
  `grant_authorization(path, /, *, target_type=...)` 属于持久化预授权操作（跨 Run 复用，目标路径不要求已在磁盘存在）：对**规范化后完全相同路径**（含 Windows 大小写等价路径）且**相同 `target_type`** 的重复调用幂等返回已有记录（保留原 `authorized_at`）；同路径不同类型或存在父子 `file`/`directory` 类型矛盾时一律抛出 `TaskLiteError`；父子目录授权独立存取与撤销，互不隐式合并。
- 环境变量 `TASKLITE_DANGEROUS_AUTO_APPROVE=1`：危险开关，自动同意本进程实际请求且未命中硬性保护规则的框架文件操作，并记录实际授权路径；开启后框架不再逐项弹窗询问，请确保声明路径安全可控；
- 等待授权决策时暂停新派发，继续处理已派发执行；初始派发前的授权等待不占用业务资源、不消费配额，也不计执行超时；
- 运行中动态声明或结果清理的授权待决仍持有本次已获取的资源；动态声明等待期间暂停执行超时计时，收到有效结果后的清理不计执行超时；
- 初始派发前授权拒绝时，Job 保持 `pending`，不产生 Attempt；已进入 `running` 后授权拒绝或等待期间收到停止请求时，先结束受阻执行，再追加 `failure` Attempt、把 Job 回到 `pending`；两者均不写失败档案、不消耗重试预算；
- 授权拒绝将受影响依赖链加入本 Run 临时排除；`stop()`／Ctrl+C 则停止整个 Run 的新派发；
- **受保护 5 路径硬拦截**：状态库自身及自动派生的全部 5 项内部路径（SQLite 路径、`-wal`、`-shm`、`-journal` 与 `<state_path>.lock`）以及文件系统根 / 盘符根 / UNC 根绝对禁止声明、预授权或删除；
- **跨平台支持边界**：主进程物理文件/目录安全清理以 **Linux** 与 **Windows** 为主要 CI 验证平台：Linux 采用 `dir_fd` / `O_NOFOLLOW` / `O_DIRECTORY` 与 `/proc/self/mountinfo`；Windows 采用无特权 `kernel32` 钉锁父目录 + `st_reparse_tag` 重解析点分类（NTFS Junction / 卷挂载点一律 fail-closed 拒绝，不隐式清除只读位，文件占用错误原样传播）；非 Linux POSIX 平台的目录清理使用基于 `st_dev` 的跨设备挂载点校验（不检测同设备 bind mount）。完整契约见 [`docs/API.md`](API.md#35-filespec-统一文件声明与清理授权)。

授权等待是文件准备协议的一部分，不是资源挂起。`TaskResult.retry`、资源不足和授权等待具有不同语义，不共享重试或挂起入口。

---

## 4. 统一状态管理与图修整运维（Run 外 API）

所有运维与状态变更操作收敛在 `TaskLite` 门面，且**严格限于 `run()` 外部调用**。在 `run()` 执行期间调用公开管理 API 或再次调用 `run()`，框架主动抛出 `TaskLiteError`；底层库自然产生的异常保持原类型传播。

### 原子图修整事务：`pipeline.edit(apply=...)`

Run 外的作业新增、配置/路径演进替换、状态流转与条目移除统一经由 `with pipeline.edit(apply=..., note=...) as tx:` 完成（`apply` 为**必填关键字参数**，无默认值；CLI 仍保持缺省预览 + `--apply`）：

```python
from tasklite import Job, SQLiteBackend, Task, TaskLite

with TaskLite(SQLiteBackend("./state.db")) as pipeline:
    pipeline.register_task(Task("fetch", fetch_handler))

    # 显式传入 apply=False：仅校验并打印 diff 预览，零磁盘写入
    with pipeline.edit(apply=False, note="调大超时并重排") as tx:
        if "fetch::item_1" in tx:
            tx.set_status("fetch::item_1", "pending", recursive=True)
            tx.replace(
                "fetch::item_1",
                Job(
                    "fetch",
                    "item_1",
                    payload={"content": "示例一"},
                    timeout_seconds=7200,
                ),
            )
        print(tx.diff())

    # 确认 diff 无误后，显式传入 apply=True 原子落盘（与 CLI --apply 同词）
    with pipeline.edit(apply=True, note="清理废除分支") as tx:
        tx.remove("fetch::item_2", scope=("queue", "successes", "failed"), recursive=False)
```

常用原语与核心原则：
- **原语速览**：
  - `job_uid in tx`：查询工作图中是否存在该 `uid`；
  - `tx.add(job, /, *, status="pending"|"succeeded"|"failed")`：纯新增节点（已存在报错防误覆盖）；
  - `tx.replace(job_uid, new_job, /, *, status=None)` / `tx.replace_many(mapping, /, *, status=None)`：演进替换节点或批量编号顺移/互换，`status=None` 自动继承原状态（遗留 `running` 自动补写失败 `Attempt` 并收敛为 `failed`）；
  - `tx.set_status(job_uid, "pending"|"failed", /, *, recursive=...)`：沿用既有快照流转状态（`recursive` 必填；只接受 `pending` 与 `failed` 及其理由，刻意不包含 `"succeeded"`，人工成功见下节）；
  - `tx.remove(job_uid, /, *, scope=("queue", "successes", "failed"), recursive=...)`：按字面从指定分区（`scope`）移除条目（`recursive` 必填）；
  - `tx.before` / `tx.after` / `tx.diff()`：获取修改前后内存只读 `StateSnapshot` 与紧凑变更/告警/校验报告（`tx.diff()` 永不因校验错误中断渲染）。
- **提交期全量攒错与原子回滚**：退出 `with` 块时一次性校验防删出新孤儿、活跃/成功/触碰节点零孤儿与无环、`from_output` 契约闭合以及非执行 `succeeded` 物理产出在场；任一违规即汇总抛出单一 `TaskLiteError` 并整单回滚，杜绝半成品脏库。
- **人工成功**：见下节「人工成功（`completion_source="manual"`）」。
- **非执行 `succeeded` 与双管线拆分原则**：凡经 `tx.add` 或 `tx.replace` 置为 `"succeeded"` 且声明了保留型 `role="output"` 的节点，其产出文件必须在磁盘真实存在（零文件删除副作用、不伪造 `Attempt`、记录 `completion_source="manual"`）。若跨机仅拷贝中间层产物而不保留前段巨型文件，应在切割面拆分为两个独立 Pipeline（前段 `output` 在后段作为普通 `role="input"`），不在单库内制造无物理产物的伪成功状态。
- **审计不变式**：`edit()` / CLI 永不删除 `attempts` 物理执行轨迹，`job_sequences` 单调递增编号进度**永不重置**；`edit()` 绝不删除任何磁盘文件。完整规范见 [`docs/API.md`](API.md#26-run-外状态运维图修整与授权接口)。

#### 人工成功（`completion_source="manual"`）

不经执行就把 Job 记为成功（如纳管历史缓存、中间插层）称为人工成功：

- **入口只有** `tx.add(job, status="succeeded")` 与 `tx.replace(job_uid, job, status="succeeded")`；`set_status` 只接受 `pending` | `failed`，传入 `"succeeded"` 会报错并提示改用 `add`/`replace`。原因：`set_status` 是不依赖任务注册表的纯状态流转，而人工成功必须提供完整 `Job` 定义以核验产出，否则就是伪造成功；
- 提交时触发第 4 项校验：声明了保留型 `role="output"` 的节点，其产出文件必须在磁盘真实存在；不伪造 `Attempt`，记录 `completion_source="manual"`；
- 人工成功**不建立** `on_input_change` 的可信时间基线，之后该 Job 在该触发器下按无可信基线处理。

#### 常见图迁移参考脚本

仓库在 `examples/edit_migrations/` 提供了 5 个开箱即跑的原子图迁移参考脚本（默认不传 `--state-path` 可直接运行自包含演示，传入 `--state-path` 时默认仅预览、加 `--apply` 落盘）：

| 迁移场景 | 参考脚本 | 核心原语 |
| :--- | :--- | :--- |
| 1. 换盘符 / 多盘符目录搬迁 | [`01_relocate_paths.py`](../examples/edit_migrations/01_relocate_paths.py) | `if job.uid in tx: tx.replace(job.uid, job)` |
| 2. 历史游离缓存纳管 | [`02_adopt_legacy_cache.py`](../examples/edit_migrations/02_adopt_legacy_cache.py) | `tx.add(cache_job, status="succeeded")` |
| 3. 新增维度致老枝条改名与顺移 | [`03_rename_branch_dimension.py`](../examples/edit_migrations/03_rename_branch_dimension.py) | `tx.replace_many(mapping)` |
| 4. 局部调大 `timeout_seconds` 级联重跑 | [`04_bump_timeout_and_rerun.py`](../examples/edit_migrations/04_bump_timeout_and_rerun.py) | `tx.set_status(..., "pending", recursive=True)` + `tx.replace(..., status="pending")` |
| 5. 4 层拓扑中间插层扩为 5 层 | [`05_insert_middle_layer.py`](../examples/edit_migrations/05_insert_middle_layer.py) | `tx.add(mid_job, status="succeeded")` + `tx.replace(downstream, ...)` |

### 高水位游标读写

```python
pipeline.set_cursor("offset", "10050")  # key/value 均为仅位置参数；`__` 前缀键保留给框架
value = pipeline.get_cursor("offset")
```

---

## 5. 只读一致状态快照、对比报告与运维 CLI

`StateSnapshot` 是对状态库进行只读观察的单一权威入口。只有 `StateSnapshot.open(source, /, *, mode="lazy")` 一个入口（不可直接实例化），支持从数据库路径或 `TaskLite` 实例打开，并提供 `mode="lazy"`（默认流式只读事务）与 `mode="eager"`（单一事务加载后立即释放 SQLite 连接，零长期句柄占用）：

```python
from tasklite import StateSnapshot

# 方式一：从数据库路径只读打开（mode="lazy"，持有 SQLite 独立读事务）
with StateSnapshot.open("./state.db") as snap:
    job = snap.get_job("fetch::item_1")
    print(job["status"], job["result"])

# 方式二：运行前后零句柄对比（mode="eager" 立即关闭 SQLite 连接）
before = StateSnapshot.open("./state.db", mode="eager")
# ... 执行长耗时 pipeline.run() ...
after = StateSnapshot.open("./state.db", mode="eager")
print(after.report(baseline=before))  # 单快照直接 snap.report()
before.close()
after.close()
```

### 一致性保证

- `mode="lazy"` 下 SQLite 快照持有只读连接与独立事务，外部正在进行的写入与提交不会破坏快照打开时的一致性视图；
- `mode="eager"` 在单一只读事务内读取一致快照后立即关闭底层 SQLite 连接，避免长耗时 `run()` 期间持握句柄；
- 内存快照在打开瞬间捕获一致性版本；快照只读，不阻塞写入者。

### 极简运维 CLI 速览

终端排障与纯 `uid` 级轻量运维可直接调用 `tasklite`（安装后由 `console_scripts` 提供，亦等价于 `python -m tasklite`；所有子命令强制必填 `<state_path>`，修改类命令默认 dry-run 仅打印 `diff`，显式传入 `--apply` 才原子落盘）：

```bash
# 查看当前版本
tasklite --version

# 查看只读状态、各 task_type 耗时统计、总剩余 ETA 与在途/排队/失败明细（亦可用 python -m tasklite status）
tasklite status ./state.db

# 预览将指定作业及其下游重置为 pending（不写盘）
tasklite set-status ./state.db fetch::item_1 pending --recursive

# 确认 diff 后显式提交落盘
tasklite set-status ./state.db fetch::item_1 pending --recursive --apply

# 移除指定作业条目（--scope 默认 queue,successes,failed，edit/CLI 永不删 attempts）
tasklite remove ./state.db fetch::item_2 --scope failed --no-recursive --apply
```

完整 CLI 参数与退出码契约见 [`docs/API.md`](API.md#7-极简运维命令行入口)。

### 结构化 JSON 查询结果样本

`get_job(job_uid, /)` 与 `iter_jobs(...)` 返回标准规范字典：

```python
{
    "job_uid": "fetch::item_1",
    "status": "succeeded",              # "pending" | "running" | "succeeded" | "failed"
    "job": {                            # 静态配置快照
        "task_type": "fetch",
        "job_id": "item_1",
        "payload": {"url": "..."},
        "depends_on": [],
        "files": {
            "dest": {
                "path": "/abs/output/files/item_1.txt",
                "role": "output",
                "delete_existing": True,
                "delete_on_failure": False,
                "delete_on_success": False,
            }
        },
        "resources": {"net": 1.0, "__workers__": 1.0},  # 有效配置：含默认注入的 worker 槽位
        "max_retries_per_run": 2,
        "timeout_seconds": 1800.0,
        "trigger": "once",
    },
    "resolved_files": {                 # 外层解析后的文件实际路径映射（与 job["files"] 的声明态区分）
        "dest": {
            "path": "/abs/output/files/item_1.txt",
            "role": "output",
            "delete_existing": True,
            "delete_on_failure": False,
            "delete_on_success": False,
        }
    },
    "result": {                         # 终态结果（未完成时为 None）
        "message": None,
        "exception": None,
        "metadata": {"bytes": 1024},
        "annotations": {},
    },
    "run_id": "run_20261108_...",
    "attempt_no": 1,
    "started_at": "2026-11-08T10:00:00.123456Z",
    "settled_at": "2026-11-08T10:00:01.654321Z",
}
```

`record["job"]` 是有效态配置（含继承的默认值与 `"__workers__"`），`Job.to_dict()` 是声明态（未声明 `__workers__` 就不输出）。`snap.get_cursor(key, /)` 可在 Run 期间只读查询游标。

`iter_attempts(job_uid=..., task_type=..., outcome=..., run_id=...)`（均为关键字过滤参数）按 `attempt_no` 升序产出物理执行轨迹：

```python
{
    "job_uid": "fetch::item_1",
    "attempt_no": 1,
    "run_id": "run_20261108_...",
    "outcome": "success",               # "success" | "failure" | "retry"
    "started_at": "2026-11-08T10:00:00.123456Z",
    "settled_at": "2026-11-08T10:00:01.654321Z",
    "job": {...},
    "resolved_files": {...},
    "result": {...},
}
```

---

## 6. 候选顺序、重试节奏与运行排除

核心层不包含业务排序或退避计算。`OrderingPolicy` 与 `RequeuePolicy` 是当前内部实现接缝，本版不承诺其类名、方法签名或自定义子类兼容，也不属于公开导入面；需要冻结新的调度扩展协议时必须另立 ADR。

### Exclude：运行期临时排除

公开、稳定的运行期规则是 `run(exclude=Exclude(task_type="..."))`，其中 `Exclude` 从 `tasklite.selection` 导入，本版只接受单个规则或 `None`：
- 命中作业本次 run 不派发、不执行、不消耗重试预算，**原样保留在队列中**；
- 命中作业及受影响下游本次留队；规则不改变排序，也不终止已经派发的执行；
- 下次未指定排除规则的 `run()` 启动时，留队作业重新参与候选与 Trigger 判断。

### 自定义资源扩展（Resource / ResourceRuntime）

内置的 `CapacityResource` 与 `IntervalResource` 之外，TaskLite 通过 `tasklite.resource` 公开稳定的**配置 / 运行时分离**扩展协议（详见 [ADR-0016](adr/0016-custom-resource-extension-protocol.md) 与 [`docs/API.md` §6](API.md#6-资源协议内置资源与运行排除)）：

- **`Resource`**（不可变配置基类）：持有配置参数与只读 `name`，实现 `open(self, *, wake)`；每次注册到 `TaskLite` 时调用一次，产出独立的 `ResourceRuntime`，同一配置实例可安全复用于多个 `TaskLite`；
- **`ResourceRuntime`**（运行时协议基类，无隐藏状态）：由主控制线程串行调用 `can_acquire(amount) -> Availability`（纯查询，不预占）、`acquire(amount)`、`release(amount)`，并在 `TaskLite.close()` 时调用可选清理钩子 `close()`；
- **`Availability`**（不可变三态值对象）：经 `Availability.available()`、`Availability.unavailable(*, wait_seconds=None)` 与 `Availability.impossible(reason=None)` 构造。

编写自定义资源须遵守以下关键调度约束：
1. **Worker 与 Resource 彻底分离**：`ResourceRuntime` 仅存活于主进程，不跨子进程传递；
2. **主线程判定必须 O(1) 非阻塞**：`can_acquire` / `acquire` / `release` 严禁睡眠或执行阻塞 I/O；需要探测慢速外部状态时，应由后台线程更新内存快照并在状态恢复时调用 `wake()`，在 `close()` 中回收后台线程；
3. **事件驱动唤醒，禁止短超时轮询**：恢复时间未知时必须返回 `Availability.unavailable()`（`wait_seconds=None`）配合 `wake()`，严禁捏造短 `wait_seconds` 模拟轮询；单作业同时依赖定时资源与未知事件资源时引擎等待 `inf`（零提前空醒），待 `wake()` 后再精算剩余定时；
4. **故障与跨 Run 语义**：`can_acquire` 返回非 `Availability` 或任一协议方法抛异常均直接触发 Run 级框架故障；跨 Run 不重置 `ResourceRuntime` 内部状态。

#### 最小可运行示例：外部状态门控资源

下面演示一个基于后台监控线程与 `wake()` 门控唤醒的自定义外部状态资源：

```python
import threading
from collections.abc import Callable
from tasklite import Job, MemoryBackend, Task, TaskLite, TaskResult
from tasklite.resource import Availability, Resource, ResourceRuntime


class ExternalGateRuntime(ResourceRuntime):
    """基于内存快照与后台探测线程的外部开关资源运行时。"""

    def __init__(
        self,
        *,
        wake: Callable[[], None],
        check_ready: Callable[[], bool],
    ) -> None:
        self._wake = wake
        self._check_ready = check_ready
        self._lock = threading.Lock()
        self._ready = check_ready()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._probe_loop, daemon=True)
        self._thread.start()

    def _probe_loop(self) -> None:
        while not self._stop.wait(0.05):
            now_ready = self._check_ready()
            with self._lock:
                became_ready = now_ready and not self._ready
                self._ready = now_ready
            if became_ready:
                self._wake()  # 线程安全门控唤醒，仅在活跃 Run 期间生效

    def can_acquire(self, amount: float) -> Availability:
        if amount > 1.0:
            return Availability.impossible("gate resource supports amount <= 1.0")
        if amount <= 0:
            return Availability.available()
        with self._lock:
            if self._ready:
                return Availability.available()
        # 恢复时间未知：返回 wait_seconds=None，由后台线程调用 wake() 唤醒
        return Availability.unavailable()

    def acquire(self, amount: float) -> None:
        pass

    def release(self, amount: float) -> None:
        pass

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=1.0)


class ExternalGateResource(Resource):
    """不可变配置对象：可安全复用注册到多个 TaskLite 实例。"""

    def __init__(self, name: str, /, *, check_ready: Callable[[], bool]) -> None:
        super().__init__(name)
        self._check_ready = check_ready

    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime:
        return ExternalGateRuntime(wake=wake, check_ready=self._check_ready)


def work(job: Job, ctx) -> TaskResult:
    return TaskResult.success(metadata={"item": job.job_id})


if __name__ == "__main__":
    gate_open = threading.Event()
    threading.Timer(0.15, gate_open.set).start()

    with TaskLite(MemoryBackend()) as pipeline:
        pipeline.register_resource(
            ExternalGateResource("upstream", check_ready=gate_open.is_set)
        )
        pipeline.register_task(Task("work", work, resources={"upstream": 1.0}))
        pipeline.enqueue(Job("work", "1"))
        pipeline.run()
```

---

## 7. 破坏性调用迁移指引与旧库说明

### 接口变更对照表

| 历史用法 / 预 ADR-0011 接口 | ADR-0011 稳定基线标准 | 说明 |
|---|---|---|
| `TaskLite(name=..., state_dir=...)`、`TaskLite(backend="sqlite", state_path=...)` | `TaskLite(SQLiteBackend("./state.db"))` / `TaskLite(MemoryBackend())` | 后端必须显式选择，以不可变配置值对象传入 |
| `register_task("t", handler, ...)` | `register_task(Task("t", handler, ...))` | 单一注册形态 |
| `result.status`、`job.attempt_no` | `result.outcome`、`ctx.attempt_no` | 执行结果词汇统一为 `outcome`；序号归属 Attempt 层 |
| `edit(dry_run=False)`、`remove(entries=...)` | `edit(apply=True)`、`remove(scope=...)` | 与 CLI `--apply` / `--scope` 同词 |
| `StateSnapshot(...)`、`StateSnapshot.report(a, b)`、`mode="copy"` | `StateSnapshot.open(...)`、`after.report(baseline=before)`、`mode="eager"` | 单一入口与方向明确的对比 |
| `CapacityResource("x", max_capacity=2)` | `CapacityResource("x", capacity=2)` | 去除同义重复 |
| `SnapshotStore` 族、`HttpExecutor(max_retries=)` | `ResponseStore` 族、`HttpExecutor(max_inline_retries=)` | 避免与 `StateSnapshot` 词根及核心重试预算混淆 |
| `register_discovery(..., fetch_func=, id_func=, process_item_func=)` | `register_discovery(host, task_type, fetch=, item_id=, process_item=, process_task_type=)` | 回调参数去后缀 |
| `testing.authorizer` / `testing.cleanup_hook` | `testing.patch_authorizer` / `testing.patch_cleanup` | 打补丁的上下文管理器统一 `patch_` 前缀 |
| `return True, {"data": 1}` | `return TaskResult.success(metadata={"data": 1})` | handler 返回值统一收敛为显式 `TaskResult` 值对象 |
| `raise RetryError(...)` | `return TaskResult.retry(message=...)` | 显式重试返回，消除内部魔法异常 |
| `ctx.declare_output(path)` | `ctx.declare_file(name, FileSpec(path, role="output"))` | 统一文件声明对象，包含明确角色与清理权限 |
| `ctx.get_artifact_path(...)` | `ctx.file_path(name)` 或上游预声明 | 消除旧产物查找协议，规范为已声明文件路径解析 |
| `RateLimitResource(...)` | `IntervalResource(name, interval_seconds=...)` | `interval_seconds` 必须使用关键字参数，从 `tasklite.resource` 导入 |
| `list_failures` / `clear_failures` / `retry_failure` / `set_job_status` / `clear_history` | `pipeline.edit()` / `StateSnapshot` | 状态修改、节点演进与条目移除统一收敛至原子图修整事务 `edit()`（`edit()` / CLI 永不删除 `attempts`），只读观测收敛至 `StateSnapshot` |
| `pipeline.selection(...)` / `Skip` | `pipeline.run(exclude=Exclude(...))` | 删除复杂规则容器与 Skip 终态跳过，仅保留 Exclude 延迟留队 |
| `RunSummary` / `pipeline.stats` | `pipeline.run()` 返回值保留（当前为 `None`，调用方不应依赖），查询用 `StateSnapshot` | 移除易过期的统计快照，由一致只读快照提供权威观察 |

### 存量数据库说明与 3.x Schema 演进策略

**本引擎不提供 2.x 及更早旧版状态库的原地自动迁移**：
- SQLite Schema 6 为全新结构（新增 `job_sequences` 表与完整 `attempts` 记录）；
- 检测到 Schema ≤ 5、非空版本 0 库或不支持的结构时，引擎在只读预检阶段主动抛出 `TaskLiteError` 拒绝启动；文件系统、SQLite 等底层库自然产生的异常原样传播，保留原始 traceback 与异常链；
- 存量 2.x 生产业务请保留原状态数据库，使用匹配旧版本读取历史，升级时请通过新的 `state_path` 进行冷启动；
- **3.x 次版本演进**：3.x 后续次版本若演进 Schema 版本，会在 `TaskLite` 打开时尽力提供内置的**仅向前自动迁移**（`6 -> N`），`StateSnapshot` 与 CLI `status` 维持对旧 3.x Schema 的只读兼容；不支持降级，较旧版本打开更高 Schema 状态库时会明确报错 `created by newer tasklite`（详见 [`docs/API.md`](API.md#21-构造签名与初始化装配)）。

---

## 8. 常用场景可运行示例索引

仓库 `examples/` 提供覆盖高频场景的完整可运行脚本，均支持零参数在临时目录自包含运行与断言验收：

| 示例脚本 | 覆盖能力与场景 |
| :--- | :--- |
| [`examples/trigger_chain.py`](../examples/trigger_chain.py) | DAG 依赖链（`depends_on`）、具名产物传递（`FileSpec.from_output`）、`ctx.file_path`、Run 外显式预授权与 `StateSnapshot` 验收 |
| [`examples/rate_limit_and_retry.py`](../examples/rate_limit_and_retry.py) | `IntervalResource` 周期限速、`CapacityResource` 并发配额、`TaskResult.retry` 重试与 `max_retries_per_run` 预算耗尽、`iter_attempts` 轨迹观测 |
| [`examples/dynamic_spawn_and_cursor.py`](../examples/dynamic_spawn_and_cursor.py) | `ctx.spawn` 动态衍生、`ctx.get_cursor` / `ctx.set_cursor` 事务游标持久化、`register_discovery` 两轮增量分页扫描与整页命中刹车 |
| [`examples/snapshot_report_and_exclude.py`](../examples/snapshot_report_and_exclude.py) | `StateSnapshot.open(..., mode="eager")` 前后对比与 `after.report(baseline=before)`、`Exclude` 选择性留队与 `trigger="on_input_change"` |
| [`examples/edit_migrations/`](../examples/edit_migrations/) | 5 个 Run 外 `pipeline.edit()` 原子图迁移参考脚本（详见第 4 节迁移表） |
