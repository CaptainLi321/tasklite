# 0014 Discovery 档案推导式已见索引与派发上下文死字段清理

- **状态**：**已接受并实施**（作为对 [ADR-0003](0003-discovery-seen-no-op-placeholder.md)、[ADR-0011](0011-stable-interface-baseline.md) 与 [ADR-0013](0013-pre-3.0-api-naming-finalization.md) 的发布前架构修订）
- **适用版本基线**：`3.0.0.dev4` → `3.0.0`
- **数据库 Schema 影响**：**零表结构变更**（保持 `user_version = 6`；核心层对 `tasklite.wrappers` 零反向依赖红线不变）

---

## 1. 上下文与历史演进

### 1.1 历史脉络

1. **[ADR-0003](0003-discovery-seen-no-op-placeholder.md)**：早期 `tasklite.wrappers.discovery` 的已见集合直接定义为终态档案并集（推导事实），并明确警示：在核心档案之外另起一份独立已见标记会引入生命周期双源割裂（「标记残留时该 item 永判已见且无任何失败信号」）。
2. **[ADR-0011](0011-stable-interface-baseline.md)**：移除 `JobContext.has_succeeded`、`has_failed`、`succeeded_or_failed_job_uids`，确立「handler 不读取任务成败集合，调度依赖判断由主进程负责；可选工具适配这一边界」；同时明确游标语义为「用户自定义便捷状态记录，多任务写同键以最后提交为准，不做锁、合并或冲突重试」。
3. **演进落地（`f8852c4` → `f1b7124` → `25fbaf2`）**：
   - `f8852c4` 删除 `JobContext` 公开成败查询方法时，`discovery.py` 一度回退读取私有属性 `ctx._success_job_uids` / `ctx._failed_job_uids`；
   - `f1b7124` 为消除私有属性访问，将 `DiscoveryHandler` 改为把整个已见集合编码为 JSON 列表写入公开游标；
   - `25fbaf2`（[ADR-0013](0013-pre-3.0-api-naming-finalization.md)）核心开始拒绝 `__*` 保留游标键后，已见游标前缀改为 `tasklite.discovery.seen.v1:`（不保留旧前缀兼容读取）。

### 1.2 大规模生产管线暴露的系统性代价

在十万级已处理条目的大规模增量采集与摄取管线（存在多发现入口共享同一 `process` 子任务类型、海量分组增量任务与数千个业务游标）中，上述演进暴露出两类叠加问题：

1. **已见集合游标化的系统性隐患**：
   - **与 `TaskLite.edit()` 的双源割裂（静默漏数据）**：已见集合从「由核心档案推导的事实」退化为「独立持久化的副本」。当运维通过原生 `pipeline.edit(apply=True)` 删除或重置下游作业后，游标中仍残留对应 ID，导致该条目被永久跳过且没有任何失败信号——正是 ADR-0003 当初警告的隐患。
   - **游标整包写放大**：每次发现哪怕仅新增 1 个条目，都要对完整已见集合重新排序、JSON 序列化并整包覆盖写入 SQLite WAL；十万级条目的单条游标达数 MB，多批次扫描叠加产生 GB 级写入放大。
   - **每次派发的 IPC 与内存放大**：派发侧将 `dict(state.cursors)` 全量拷贝随 `JobContext` 序列化下发给每一个子进程（包含与 discovery 无关的普通工作任务），数 MB 的已见游标导致每次派发都要承担额外的 pickle 与跨进程传输开销。
   - **多 worker 并发丢更新**：遵循 ADR-0011 的「最后提交为准」游标语义，当 `max_workers > 1` 且多个并发发现任务共用同一无分组游标键时，各自基于派发快照全量覆写，导致先提交的新增已见 ID 被静默覆盖丢失，进而令后续扫描整页命中失效、翻页加深。
   - **多发现入口割裂与键格式升级脆性**：两个面向同一 `process_task_type` 的发现入口（如 `discover_a` 与 `discover_b`）各自维护独立游标，彼此无法共享已见事实；任何游标键前缀或编码格式变更都会使增量记忆失效并触发全量重扫。

2. **核心派发上下文遗留死字段与全量 UID 广播**：
   - `f1b7124` 之后，`JobContext._success_job_uids` 与 `JobContext._failed_job_uids` 已在全仓无任何读取方，但 `DispatchMachine._build_context` 仍在每次派发时构造并序列化 `frozenset(state.success_uids)`、`frozenset(state.failed_uids)` 以及全量 `known_job_uids`（队列、在途、成功与失败四集合并集）。
   - 在十万级作业规模下，每次派发额外序列化三份全量 UID 集合，与游标广播叠加造成显著的 CPU、IPC 与主进程峰值内存开销；而主进程侧 `InFlightJob.known_job_uids` 与 `CompletionMachine._collect_spawned_job_snapshots` 本就完整持有派发时刻的已知作业快照并执行依赖闭合校验。

---

## 2. 备选方案评估

在严格遵守「核心层（`engine/`、`backend/`、`models/`、`utils/`、`pipeline.py`、`snapshot.py`、`edit.py`）不得反向依赖 `tasklite.wrappers`」红线的前提下，评估了四条路径：

| 方案 | 优点 | 缺陷与取舍 |
| --- | --- | --- |
| ① 仅优化核心按需下发游标 | 缓解普通任务的游标 IPC 放大 | 无法消除双源割裂、游标整包写放大、并发覆盖与多入口分歧；属于通用性能优化，单独不足以解决发现问题 |
| ② `wrappers` 自建独立 SQLite SeenStore | 缓解 IPC 与整包写放大 | 独立数据库与父任务成功不在同一事务中，崩溃窗口下更易产生隐蔽已见漂移，且与 `edit()` 仍双源割裂（**不推荐**） |
| ③ 核心新增通用 G-Set 集合原语 | 事务原子且可交换合并 | 仍无法与 `edit()` 作业档案生命周期自动同步，且在 3.0 冻结前为单一消费方扩大核心稳定面违反最小闭环原则 |
| **④ 回归推导式已见（`ArchiveSeenIndex`，基于公开只读 `StateSnapshot`）+ 清理核心死字段（采纳）** | 单一真相源，彻底消除双源割裂、写放大、游标 IPC 放大、并发覆盖与跨入口分歧；严格单向依赖核心公开只读 API，核心零反向耦合 | 需由调用方提供可 pickle 的状态库路径；每次扫描短开短关只读快照；有意跳过不派生子任务的条目仍沿用 ADR-0003 原则 |

---

## 3. 裁决

### 3.1 澄清 ADR-0011 的状态读取边界

对 [ADR-0011](0011-stable-interface-baseline.md) 中「handler 不读取任务成败集合，调度依赖判断由主进程负责」补充明确界定：

- **调度与依赖决策**仍严格由主进程负责，`JobContext` 不恢复任何成败查询接口；
- **内容去重与增量早停类可选工具**（如 `tasklite.wrappers.discovery`）可通过核心公开只读接口 `StateSnapshot.open(source, mode="lazy")` 查询作业档案成员。该依赖严格单向（`wrappers` → 核心公开 API），不引入任何核心层对可选工具的反向引用或私有字段访问。

### 3.2 `tasklite.wrappers.discovery` 抽出 `SeenIndex` 协议并提供双实现

在 [`tasklite/wrappers/discovery.py`](../../tasklite/wrappers/discovery.py) 中新增并公开导出 `SeenIndex`、`SeenSession`、`ArchiveSeenIndex` 与 `CursorSeenIndex`：

1. **会话化索引协议（`SeenIndex` / `SeenSession`）**：
   - `SeenIndex.open(*, ctx, discovery_task_type, process_task_type, prefix) -> AbstractContextManager[SeenSession]`；
   - `SeenSession` 提供 `contains_many(content_ids, /) -> set[str]`、`record_many(content_ids, /) -> None`、`iter_seen() -> Iterator[str]`；
   - 索引对象自身不可变且可 pickle（满足 `spawn` 子进程隔离约束），仅在单次扫描的 `with` 块内打开并立即释放底层只读资源。
2. **`ArchiveSeenIndex(source: str | Path, /, *, process_task_type: str)`（SQLite 管线推荐）**：
   - 仅调用核心公开 API `StateSnapshot.open(source, mode="lazy")`、`make_job_uid` 与 `parse_job_uid`；
   - 构造时将 `source` 规范化为绝对路径字符串，不持有任何打开的连接，天然可 pickle；
   - `contains_many` 以 `snap.get_job(make_job_uid(process_task_type, content_id)) is not None` 做主键点查，覆盖 `pending`、`running`、`succeeded`、`failed` 全部四态（排队积压同样视为已见，防止积压期深翻页）；
   - `record_many` 为空操作：零游标写入、零写放大、零并发覆盖、与 `TaskLite.edit()` 删除/重置天然一致，共享同一 `process_task_type` 的多发现入口自动共享已见集合；
   - `iter_seen()` 在 `scan_mode="full"` + `on_missing` 场景下流式遍历 `snap.iter_jobs(task_type=process_task_type)`，结合 `group_key` 编码前缀过滤本分组的 `content_id`；
   - 状态库文件尚未落盘时返回空只读会话，避免初始化前只读单测报错；
   - 每次扫描在 `with` 结束（含异常退出）时立即关闭 `StateSnapshot`，不阻塞 SQLite WAL checkpoint。
3. **`CursorSeenIndex()`（默认兼容回退）**：
   - 保留既有 `tasklite.discovery.seen.v1:` 游标持久化行为，确保 `MemoryBackend`、轻量小规模管线及未提供 SQLite 路径的既有调用方零破坏兼容。
4. **`DiscoveryHandler` 与 `register_discovery` 参数扩展**：
   - 新增互斥仅关键字参数 `state_path: str | Path | None = None` 与 `seen_index: SeenIndex | None = None`（同时传入抛 `TaskLiteError`）；
   - 传入 `seen_index` 时直接使用（并在注册期校验可 pickle 性与 `ArchiveSeenIndex.process_task_type` 一致性）；传入 `state_path` 时自动构造 `ArchiveSeenIndex(state_path, process_task_type=process_task_type)`；二者均省略时默认 `CursorSeenIndex()`。
5. **多分组 `full` 模式与 `on_missing` 契约说明**：
   - 单分组场景下继续允许 `group_key=None` 搭配 `scan_mode="full"` 与 `on_missing`（保持既有单分组全量缺失检测契约）；
   - 文档与 docstring 明确警示：当同一 `DiscoveryHandler` 承载多个独立分组时，启用 `on_missing` **必须**提供非空 `group_key`，否则单分组全量扫描的差集会把其他分组的历史已见条目误报为缺失。
6. **「已见但不派生下游作业」的延续原则**：
   - 在 `ArchiveSeenIndex` 下，若 `process_item` 有意跳过某条目而不派生 `process_task_type` 子任务，该条目不会出现在档案中。此类场景延续 [ADR-0003](0003-discovery-seen-no-op-placeholder.md) 原则：优先在 `fetch` 侧以与新旧无关的稳定谓词过滤，无法前置过滤时派生轻量占位子任务。

### 3.3 清理 `JobContext` / `DispatchMachine` 死字段与全量 UID 广播

1. **彻底移除死字段**：从 `JobContext.__init__` / `JobContext._create` 中删除 `success_job_uids`、`failed_job_uids` 参数与 `_success_job_uids`、`_failed_job_uids` 属性；从 `DispatchMachine._build_context` 删除对应 `frozenset(state.success_uids)` 与 `frozenset(state.failed_uids)` 构造。
2. **停止向子进程广播全量 `known_job_uids`**：
   - 真实运行时 `DispatchMachine._build_context` 不再向 `JobContext` 传递全量 `known_job_uids`（`self._known_job_uids = None`）；
   - 派发时刻的全量 UID 快照仅保留于主进程内存的 `InFlightJob.known_job_uids`，由 `CompletionMachine._collect_spawned_job_snapshots` 在结算阶段统一裁决衍生作业依赖闭合（保持「不可引用派发后才出现或跨 worker 未来产出的依赖」的完整契约）；
   - `tasklite.testing.fake_ctx` 公开签名完全不变，仍根据 `known_job_uids` 或 `successes | failures` 注入 `_known_job_uids`，隔离单测中 `ctx.spawn()` 仍当场执行依赖闭合校验。
3. **3.x 通用游标作用域演进方向**：
   - 即使不含 discovery 已见游标，拥有数千个业务游标的管线仍受全量下发 `dict(state.cursors)` 影响；按任务声明键或前缀按需传输游标列为 3.x 的通用性能演进项（见 [ROADMAP](../ROADMAP.md)），本版本不扩大核心稳定 API 表面。

---

## 4. 后果、迁移与验证

- **数据库零迁移**：核心表结构与 `user_version = 6` 完全不变。
- **既有 SQLite 管线切换**：在调用 `register_discovery(..., state_path=db_path)` 或 `DiscoveryHandler(..., state_path=db_path)` 后，增量扫描立即基于现有 `queue / successes / failed` 作业档案实现首屏整页命中刹车；历史遗留的 `tasklite.discovery.seen.v1:*` 游标可通过公开 `TaskLite.set_cursor(key, None)` 安全清理。
- **零反向依赖验证**：静态分层红线测试持续确保核心层零 import `tasklite.wrappers`；类型检查与端到端回归测试覆盖 `ArchiveSeenIndex` 四态命中、多入口共享、`edit()` 删除后立即重发现、`full` 模式分组 `on_missing` 隔离以及 `JobContext` 死字段移除验证。
