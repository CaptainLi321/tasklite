# TaskLite 领域概念词典

嵌入式 Python 任务编排引擎，采用子进程隔离、单次执行 Pipe 通信、状态库级互斥与 ACID 事务持久化。核心模型为 Task / Job / Attempt 三层（ADR-0004 / ADR-0005 / ADR-0011 / ADR-0012 / ADR-0013）。

## Language

### Core Domain

> **中文译名约定**：核心三层模型统一采用 **Task = 任务**（静态规格）、**Job = 作业**（逻辑实例）、**Attempt = 尝试**（单次物理执行记录）。文档与注释在描述具体实例行为时使用“作业”或 `Job`，不将其混称为“任务”。

**Task（任务）**:
进程内静态规格模板：`task_type`、handler、`resources`、默认 `max_retries_per_run / timeout_seconds` 与默认 `trigger`；代码即规格，不落盘，注册于 `TaskRegistry`。
_Avoid_: Handler, JobTemplate, WorkType, Step

**Job（作业）**:
稳定身份为 `uid = make_job_uid(task_type, job_id)` 的逻辑实例（`task_type`、`job_id` 与 `uid` 均为只读属性，构造后不可改写）。未指定的预算、超时与 Trigger 继承 Task，资源按键合并且显式同名键覆盖。执行账目不属于业务构造字段，由框架在接纳与派发时维护。作业当前四态的公开字面量别名为 `JobStatus`（`from tasklite.models import JobStatus`）。
_Avoid_: Message, Item, Record, Execution

**Trigger**:
决定一次 Run 是否启动已入队 Job 的规则。内置 `once`、`until_success`、`always`、`on_input_change`；不主动入队，不控制单次启动后的故障重试。
_Avoid_: on_failure, RetryPolicy, SchedulerFlag

**TaskResult**:
任务 handler 的唯一合法显式返回类型：类方法构造器 `TaskResult.success`、`TaskResult.failure`、`TaskResult.retry`，字段 `outcome: Outcome`（`Literal["success", "failure", "retry"]`）与 Attempt 结算结果词汇统一。携带经过校验的严格 JSON `metadata` 与可选 `message`。
_Avoid_: ReturnTuple, BoolStatus, ExceptionRethrow, TaskResultStatus

**FileSpec**:
统一文件与产物声明值对象：携带 `path`（相对或绝对路径）、`role: FileRole`（`from tasklite.models import FileRole`，取值 `output`/`input`/`cache`）以及三项显式删除授权（`delete_existing`、`delete_on_failure`、`delete_on_success`）。路径授权记录的公开类型为 `AuthorizationRecord`（`from tasklite.models import AuthorizationRecord`）。
_Avoid_: ArtifactSpec, FileDecl, OutputPath

**StateSnapshot**:
统一只读一致状态快照、JSON 查询与可读报告入口：唯一入口为 `StateSnapshot.open(source, /, *, mode="lazy"|"eager")`（`"eager"` 模式于单一只读事务加载后立即释放 SQLite 句柄；禁止直接实例化）。提供 `get_job(job_uid, /)`、`iter_jobs(*, status=..., task_type=...)`、`iter_attempts(*, job_uid=..., task_type=..., outcome=..., run_id=...)`、`get_cursor(key, /)` 返回标准化 JSON 字典（外层已解析路径键为 `"resolved_files"`），以及实例方法 `snap.report(*, baseline=None)` 生成单快照状态/耗时/ETA 报告与双快照增量对比报告。
_Avoid_: StatusReader, StateInspector, DBViewer

**Attempt（尝试）**:
一次物理执行的严格 append-only 轨迹记录（运维操作不可删除）：`(attempt_id, job_uid, attempt_no, run_id, outcome, started_at, settled_at, job_snapshot, files, result, error_message)`。派发时只持久化 Job 的 running 与 attempt_no；结算时与 Job 状态在同一事务中追加 Attempt，不更新已提交记录。outcome 仅为 success/failure/retry；failure 描述一次执行结果，授权拒绝等情形允许 Job 回到 pending。旁路观测面，不参与集合互斥。
_Avoid_: Trial, ExecutionLog, RunRecord

**TaskRegistry**:
进程内 Task 规格注册表：按 `task_type` 一对一绑定，重复注册明确拒绝。
_Avoid_: HandlerMap, Registry, TaskStore

**TaskLite**:
主调度器与用户入口门面：负责组装调度循环、资源与任务注册、入队与执行，并提供 Run 外原子图修整（`edit()`）、路径预授权/查询/撤销（`grant_authorization` / `list_authorizations` / `revoke_authorization`）与游标读写 API。
_Avoid_: PipelineEngine, Runner, Master, Coordinator

**EditTransaction**:
`TaskLite.edit(*, apply, note=None)`（`apply` 为必填关键字参数，无默认值）返回的 Run 外原子图修整上下文对象：在状态库单写者互斥下基于内存三表工作图（`queue` / `successes` / `failed`）提供 `uid in tx`、`add`、`replace`、`replace_many`、`set_status`、`remove(..., scope=..., recursive=...)`、`before` / `after` 只读快照及 `diff()` 预览，退出时执行单次全量攒错闭环校验并在 `apply=True` 时原子提交；永不删除 `attempts` 或重置 `job_sequences`。
_Avoid_: StateMigrator, GraphPatch, HistoryEditor

**TaskLiteError**:
TaskLite 唯一自有公开异常，表示框架主动发现的调用条件不成立；底层 Python 或数据库异常保持原类型传播。
_Avoid_: TaskLiteException, ValidationError, RetryError, FatalError

**Successes（成功档案）**:
持久化成功完成作业集合及其最终元数据（`successes` 表）；按 `job_uid` 与失败档案互斥。
_Avoid_: SuccessTable, CompletedSet, HistoryStore

**Failures（失败档案）**:
持久化永久失败作业集合及其元数据与 payload 快照（底层物理表为 `failed`）；按 `job_uid` 与成功档案互斥。Run 外状态运维、节点演进与条目清理统一经由 `TaskLite.edit()`（永不删除 `attempts`），只读查询与报告统一经由 `StateSnapshot`。
_Avoid_: FailureLog, ErrorQueue, Trash, DLQ, DeadLetter

**encode_* family**:
可逆 `%XX` 单射编码族（`encode_identifier` / `encode_content_id` / `percent_encode` 以及 `make_job_uid` / `parse_job_uid`），保证标识符与路径转换无碰撞。
_Avoid_: Sanitizer, Slugger, Escaper, sanitize_*

**OrderingPolicy**:
队列访问序扩展接缝：默认 `FifoOrderingPolicy`（按 `queue_position` 升序访问），核心内部无调度排序计算。
_Avoid_: SortStrategy, PriorityScheme

**RequeuePolicy**:
重试节奏扩展接缝：默认 `ImmediateRequeuePolicy`（立即重入队），核心内部无退避计算。
_Avoid_: BackoffGovernor, RetryTimer, BackoffSchedule

**Exclude**:
流水线运行排除规则值对象：`Exclude(task_type=...)`，命中作业本次 Run 不派发、原样留队，后续未排除的 Run 重新参与候选判断。
_Avoid_: SkipRule, FilterRule, IgnoreSpec

**Resource（资源配置）**:
归属 `tasklite.resource` 的公开不可变资源配置抽象基类（非 `@final`），仅持有只读 `name` 与配置参数，经 `open(*, wake=...) -> ResourceRuntime` 在每次注册到 `TaskLite` 时产出独立运行时实例；内置 `@final` 子类为 `CapacityResource` 与 `IntervalResource`，同一配置实例可安全跨实例复用（ADR-0016）。
_Avoid_: ResourcePlugin, ResourceDriver, QuotaConfig, LimiterSpec

**ResourceRuntime（资源运行时）**:
归属 `tasklite.resource` 的公开运行时协议抽象基类（非 `@final`，无隐藏基类状态，无 `notify()`/`bind_notifier()`）：由主控制线程串行调用 `can_acquire`（纯查询）、`acquire`、`release`（严禁内部睡眠或阻塞 I/O），并在 `TaskLite.close()` 时调用可选 `close()` 清理钩子；仅存活于主进程，与 Worker 子进程彻底分离，跨 Run 不重置状态。
_Avoid_: ResourceInstance, ResourceState, ResourceHandler, LimiterRuntime

**Availability（资源可用性）**:
归属 `tasklite.resource` 的 `@final` 不可变三态值对象（禁止直接实例化），由 `Availability.available()`、`Availability.unavailable(*, wait_seconds=None)` 与 `Availability.impossible(reason=None)` 构造，表达资源当前可用、暂不可用（定时等待或事件唤醒）或明确不可满足。
_Avoid_: ResourceQueryResult, AcquireResult, QuotaStatus, AvailabilityState

### Engine Machines & Runtime

**DispatchMachine**:
负责检查依赖、分配单调递增 `attempt_no`、校验并申请所需资源、经 `DispatchHook` 协调派发前文件准入/授权/准备，并经 WorkerPipe 派发隔离子进程（不直接编排 `FileSpec` 物理操作）。
_Avoid_: Submitter, Launcher, DispatcherService

**CompletionMachine**:
负责接收子进程 Pipe 结果、经 `SettlementHook` 协调输出验盘与受控文件清理、校验派生与游标更新、释放资源并触发原子写事务提交。执行收尾的唯一收口出口（不直接编排 `FileSpec` 物理操作）。
_Avoid_: Collector, ResultHandler, Finalizer

**EngineEventBus**:
引擎内部单向只读生命周期通知总线（`tasklite/engine/events.py`，不对外导出）：仅提供 `subscribe` / `emit`，广播 5 类不可变事件（`RunStarted`、`RunStopping`、`JobSpawned`、`ExecutionSettled`、`RunAborted`）；零返回值控制流、零运行态查询聚合，`emit()` 遍历全部订阅者防短路（ADR-0017）。
_Avoid_: PublicEventBus, LifecycleCallback, HookBus, QueryBus

**Engine Hooks（DispatchHook / SettlementHook / RuntimeControlHook）**:
归属 `tasklite/engine/hooks.py`（不对外导出）的三个按调用者角色隔离的强类型内部窄 `Protocol`，分别服务 `DispatchMachine`、`CompletionMachine` 与 `EngineRuntime` 的强同步事务门控与运行态查询；配套 `NullDispatchHook` / `NullSettlementHook` / `NullRuntimeControlHook` 支持无 `FileSpec` 的纯状态机隔离单测（ADR-0017）。
_Avoid_: GenericHook, FileSpecHook, LifecyclePlugin, UniversalHook

**AuthorizationCoordinator**:
单一 `FileSpec` 运行期深模块：统一承接主进程文件声明、三类授权等待（派发前预声明、运行期动态声明、收尾清理）、`delete_existing` 前删、`output` 严检、成败物理清理与产物投影提取；直接实现三角色 `Engine Hooks` 并通过 `bind_events(bus)` 订阅 `RunStarted` / `ExecutionSettled` / `RunAborted`（ADR-0017）。
_Avoid_: AuthManager, PermissionService, CleanupWaiter, FileSpecHook

**StateStore**:
统一内存状态转移与数据库持久化事务的核心模块，负责四态与成功/失败档案互斥，收敛失败登记（`apply_failure`）。
_Avoid_: ErrorManager, DeadlockResolver, StateRepository

**RecoveryOrchestrator**:
负责装载持久状态，并按原执行身份把遗留 `running` 原子收敛为失败 Attempt 与 `failed`；保留 `pending`，不修复孤儿锁、不接续旧执行。进程内异常中止时也由其编排在途终止与统一结算。
_Avoid_: RepairService, AbortHandler, Rescuer

**JobContext**:
传递给 handler 的执行上下文，属于一次物理执行（禁止直接实例化，测试唯一入口为 `tasklite.testing.fake_ctx`）：提供只读 `job` 与只读 `attempt_no`（本次物理执行的全局单调序号）、`spawn`、`declare_file`、`file_path`、`get_cursor` 与 `set_cursor`。
_Avoid_: TaskContext, ExecContext, HandlerEnv

**Reserved Namespaces（保留命名空间）**:
全库统一「`__` 前缀归核心保留，带点号包名前缀归属各扩展方」：资源名 `__*` 归核心保留（`Task`/`Job.resources` 仅放行整数 `>= 1` 的 `"__workers__"` 公开多槽位，`register_resource` 拒绝所有 `__*`）；自定义触发器名必须含 `.`（无点号留给内置触发器）；游标键 `__*` 读写均被核心拒绝；**`tasklite.` 前缀的触发器名与游标键保留给官方扩展**（第三方使用自有包名前缀）；`tasklite <子命令>` 与 `TASKLITE_*` 环境变量保留给框架。

### Persistence

> **命名约定**：不带 `State` 的 `*Backend`（`SQLiteBackend`、`MemoryBackend`）为公开不可变配置值对象，归属 `tasklite.backend` 并在根包再导出；带 `State` 的 `*StateBackend`（`SQLiteStateBackend`、`InMemoryStateBackend`）为由 `TaskLite` 创建并持有的内部运行时实现。

**SQLiteBackend**:
公开不可变 SQLite 后端配置值对象 `SQLiteBackend(path, /)`，传给 `TaskLite(SQLiteBackend("./state.db"))`；不持有数据库连接，相对路径在 `TaskLite` 构造时相对实例固定基准目录解析。
_Avoid_: SQLite, DBConfig

**MemoryBackend**:
公开不可变内存后端配置值对象 `MemoryBackend()`，传给 `TaskLite(MemoryBackend())`；不持有状态，同一实例传入多个 `TaskLite` 各自得到相互独立的内存库。
_Avoid_: Memory, EphemeralBackend

**SQLiteStateBackend**:
默认内部 ACID 运行时后端，采用 SQLite WAL 模式与 immediate 写事务。状态库采用 Schema 6（`user_version=6`），核心表包括 `queue`、`successes`、`failed`、`attempts`、`job_sequences`、`cursors`、`engine_metadata` 与 `authorizations(path TEXT PRIMARY KEY, target_type TEXT, authorized_at TEXT)`。只读预检阶段 fail-loud 拒绝旧版本（Schema ≤ 5）与异形库。
_Avoid_: SQLiteDriver, DBBackend

**InMemoryStateBackend**:
纯内存零 IO 内部运行时后端，提供一致快照隔离，用于快速单测与内存管线。
_Avoid_: MockBackend, FakeDB, MemoryStorage

### Optional Wrappers & Utilities

**wrappers.http**:
可选网络请求与响应缓存工具（`ResponseStore` 族、`HttpExecutor`、`HttpResponse` 及 fetch 适配器，完整导出清单与签名见 [`docs/API.md`](docs/API.md#92-tasklitewrappershttp-http-工具集)）。本版不作稳定兼容承诺，文档须显式标注。
_Avoid_: SnapshotStore, SQLiteSnapshotStore, MemorySnapshotStore

**wrappers.discovery**:
可选增量分页扫描工具（`register_discovery`，游标前缀约定 `tasklite.discovery.seen.v1:`）。本版不作稳定兼容承诺，文档须显式标注。

**tasklite.testing**:
单元测试与受控接缝辅助工具（`fake_ctx` / `running` / `patch_authorizer` / `patch_cleanup` / `in_process_workers` / `InProcessWorkerLauncher` / `observe_wait` / `FakeClock` / `monotonic_clock` / `spawned_jobs` / `cursor_updates`）。本版不作稳定兼容承诺，文档须显式标注。
