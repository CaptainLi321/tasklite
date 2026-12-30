# 0017 引擎内部事件总线、三角色窄 Hook Protocol 与 FileSpec 单一深模块

- **状态**：**已接受**（作为 [ADR-0009](0009-artifact-authorization-and-cleanup.md) 与 [ADR-0011](0011-stable-interface-baseline.md) 引擎运行期内部解耦架构的正式立项，不改变任何稳定公开接口）
- **适用版本基线**：`3.1.x` 引擎内部架构演进（3.x 完全向后兼容）
- **公开 API 与数据库 Schema 影响**：**零公开 API 变更、零导出面扩张、零表结构变更**（保持 `user_version = 6`、3.0.0 稳定公开 API 与零外部依赖红线）

---

## 1. 上下文与问题

在 [ADR-0009](0009-artifact-authorization-and-cleanup.md)、[ADR-0011](0011-stable-interface-baseline.md) 与 [ADR-0012](0012-graph-edit-snapshot-preauth-and-platform-parity.md) 落地后，主进程侧三类路径授权等待（派发前预声明、运行期动态声明、收尾清理）已收敛至 `AuthorizationCoordinator`，但引擎运行期核心状态机与 `FileSpec` 编排之间仍残留三类结构性耦合：

1. **核心状态机硬编码具体实现并混编物理文件操作**：
   - `DispatchMachine`（`tasklite/engine/dispatch.py`）、`CompletionMachine`（`tasklite/engine/completion.py`）与 `EngineRuntime`（`tasklite/engine/runtime.py`）直接依赖具体类 `AuthorizationCoordinator`；
   - `dispatch.py` 直接遍历 `resolved_files` 执行 `delete_existing` 前置删除，`completion.py` 直接执行 `output` 严格验盘（`path_policy.inspect(..., mode="strict", verify_unchanged=True)`）、成功/失败物理清理及产物投影提取（`declared_inputs` / `declared_artifacts`）；
   - 上述混编导致核心调度状态机无法脱离 `FileSpec` 子系统开展纯状态机隔离单测，也让文件生命周期规则散落在三处模块中。
2. **单向生命周期通知与强同步事务门控混杂**：
   - `EngineRuntime` 通过具体方法调用把 `AuthorizationCoordinator` 的状态复位、停机收敛、通道声明回调、超时计算与清理暂挂织入事件泵，只读生命周期通知与强同步控制逻辑未作正交分离。
3. **公开面克制红线**：
   - [ADR-0011](0011-stable-interface-baseline.md) 已明确删除 `on_run_start` / `on_attempt_finished` / `on_run_end` 等公开生命周期回调；任何面向引擎解耦的事件或 Hook 抽象都必须严格停留在 `tasklite/engine/` 内部 Seam，绝不重新打开公开生命周期回调契约。

---

## 2. 备选方案评估与明确否决项

立项阶段首先评估了「**12 事件全能 Bus + `FileSpecHook` 包装层**」草案（将派发、运行、收尾全部 12 处调用点映射为带 `HookDecision` 返回值的同步事件，将 6 项运行态查询塞入 Bus 聚合，并在 `AuthorizationCoordinator` 外再包一层 `FileSpecHook` 适配器），最终予以**明确否决**：

| 评估维度 | 12 事件全能 Bus + `FileSpecHook` 包装层（**否决**） | 双 Seam 正交分离 + 单一深模块（**采纳**） |
| --- | --- | --- |
| **抽象深度与上下文连续性** | 仅是既有调用点的 1:1 浅映射；`resolved_files` 被切碎在多个事件之间，形成隐式时序耦合；通用 `HookDecision` 抹平了各阶段独有的事务屏障语义。 | 按调用者角色定义 3 个强类型窄 `Protocol`，每个方法只表达对应阶段的精确契约与决策类型，无跨事件隐式共享态。 |
| **运行态查询归属** | 将 `effective_timeout_at`、`is_timeout_paused`、`pending_settlements` 等 6 项运行态查询塞入 Bus 聚合，为单一实现虚构通用查询中介（违反 *“One adapter means a hypothetical seam”*）。 | `EngineEventBus` 彻底剥离运行态查询与返回值控制流；运行态查询直接归属强类型 `RuntimeControlHook` / `SettlementHook`。 |
| **模块层次（Deletion Test）** | `FileSpecHook` 套在 `AuthorizationCoordinator` 之外纯属方法名转手（Middle Man），经不起删除检验。 | 直接演进 `AuthorizationCoordinator` 为单一 `FileSpec` 深模块，收编散落的文件编排逻辑并直接实现 3 个 `Protocol`。 |
| **控制流与事务语义匹配度** | 将强同步事务门控伪装成松耦合事件广播，掩盖了因果顺序与锁/回滚边界。 | 单向只读广播归 `EngineEventBus`，强同步事务门控归三角色窄 Hook `Protocol`，语义边界一目了然。 |

**核心架构判断**：`FileSpec` 在运行期并非松耦合观察者，而是深度卡住三类强同步门控：
- 派发侧 3 处硬停机/事务屏障缝隙（出队前预声明解析与授权、屏障 1/2 跨落 `running` 与资源获取后的屏障 3 紧接 `delete_existing` 前删及失败转无 worker 唯一收尾出口）；
- 结算侧 4 次引擎与文件交替状态反转（声明结局/输出严检 → 引擎校验 `spawned_jobs` 与 `cursor_updates` → 清理授权评估与存活进程终止/暂挂 → 成功清理失败反转为 `failure` 并清空派生与游标）；
- 运行期子进程同步 IPC（`declare_file`）引发的即时超时暂停与管道回复。

因此必须将「单向只读通知」与「强同步事务门控」彻底正交分离。

---

## 3. 目标架构：双 Seam 正交分离 + 单一深模块

```mermaid
flowchart LR
    RT["EngineRuntime (四相事件泵)"]
    DM["DispatchMachine"]
    CM["CompletionMachine"]

    BUS["EngineEventBus (events.py: 5 类只读事件)"]
    DH["DispatchHook (hooks.py)"]
    SH["SettlementHook (hooks.py)"]
    RH["RuntimeControlHook (hooks.py)"]

    AC["AuthorizationCoordinator (单一 FileSpec 深模块)"]
    NH["Null*Hook (纯状态机隔离单测)"]

    RT -->|"emit(RunStarted / RunStopping)"| BUS
    DM -->|"emit(JobSpawned)"| BUS
    CM -->|"emit(ExecutionSettled / RunAborted)"| BUS

    DM --> DH
    CM --> SH
    RT --> RH

    AC -.->|"bind_events(bus): RunStarted / ExecutionSettled / RunAborted"| BUS
    AC -.->|"实现"| DH
    AC -.->|"实现"| SH
    AC -.->|"实现"| RH
    NH -.->|"空实现"| DH
    NH -.->|"空实现"| SH
    NH -.->|"空实现"| RH
```

### 3.1 纯净内部事件总线 `EngineEventBus`（`tasklite/engine/events.py`）

- **极简职责**：仅提供 `subscribe` 与 `emit` 两个原语，**零返回值控制流、零运行态查询聚合**，仅在 `tasklite/engine/` 内部使用，绝不对外导出。
- **精确 5 个不可变单向只读通知事件**：
  1. `RunStarted`：Run 会话复位并准备进入主循环时发出，供订阅者复位运行期临时状态；
  2. `RunStopping`：`request_stop()` 完成停机态推进、未放行启动取消与停机句柄终止后广播；
  3. `JobSpawned`：作业在放行门锁内登记在途（`InFlightTracker.track`）后发出；
  4. `ExecutionSettled`：作业在 `CompletionMachine.complete_job()` 完成结算提交并注销在途后发出，携带执行身份供订阅者清理该次执行关联状态；
  5. `RunAborted`：Run 异常承重网经 `CompletionMachine.discard_in_flight()` 清扫在途时发出，供订阅者彻底释放运行期暂挂状态（正常完成或优雅停机排空退出时，在途已全部结算并经 `ExecutionSettled` 逐项清理，不发射 `RunAborted`；新一轮进入 `run_loop()` 前由 `RunStarted` 统一复位）。
- **防短路铁律**：`emit()` 必须始终遍历该事件类型的全部订阅者，不得因某个订阅者抛异常而提前中止循环；遍历过程中仅捕获并保留**首个异常**，待全部订阅者执行完毕后再将该首个异常原样上抛，防止辅助订阅者异常阻断核心状态复位与清理。
- **`request_stop()` 严格执行序**：
  1. 先在 `dispatch_start_lock` 内检查运行状态并单调推进 `stop_mode`；
  2. 释放 `dispatch_start_lock` 后，依次执行 `channel.cancel_pending_launches()` 取消未放行启动、调用 `RuntimeControlHook.notify_stop()` 并终止返回句柄、向 `EngineEventBus` 广播 `RunStopping`；
  3. 在 `finally` 块中保底唤醒 `RunNotifier`，确保任何下游异常都不会导致事件泵永久失醒。

### 3.2 三角色强类型窄 Hook Protocol（`tasklite/engine/hooks.py`）

按调用者角色正交切分为 3 个独立 `Protocol`，并配套 `NullDispatchHook`、`NullSettlementHook`、`NullRuntimeControlHook` 三个零副作用空实现，支持不加载 `FileSpec` 逻辑的纯状态机隔离单测：

1. **`DispatchHook`（供 `DispatchMachine` 调用，4 方法）**：
   - `poll_dispatch`：复查派发前挂起的授权等待，返回显式阶段决策（无待决、仍待决、停机、批准、拒绝或准备失败），队列出队、失败提交与临时排除链仍由 `DispatchMachine` 统一执行；
   - `prepare_admit`：在依赖就绪后、Trigger 准入求值前解析并绑定本次作业的声明上下文（`resolved_files` 等）；
   - `authorize_dispatch`：在 Trigger 准入与 Task 存在性校验通过后执行派发前路径授权（未进入 `running` 不制造 `Attempt`，拒绝时交由 `DispatchMachine` 临时排除该作业及下游）；
   - `prepare_launch`：位于**屏障 3**（已持久化 `running` 且已获取全部资源之后、启动 Worker 之前），收编 `delete_existing` 前置删除等启动前准备逻辑。**屏障 3 严禁返回 `DEFER` 或 `STOP`**；若准备失败，必须封装为无 worker（`handle=None`）的 `InFlightJob` 交由 `CompletionMachine` 唯一收尾出口结算。

2. **`SettlementHook`（供 `CompletionMachine` 调用）**：
   - 阶段协作顺序固定为：
     `validate_completion`（合并运行期动态声明结局、执行 `output` 严格验盘并生成阶段结算上下文） → 引擎校验 `spawned_jobs` 与 `cursor_updates` → `evaluate_settlement`（纯授权与存活进程就绪评估，指示暂挂或存活进程终止，不执行物理删除） / `defer_settlement`（登记待决暂挂项） / `pending_settlements`（枚举待复查暂挂项） → 授权放行后仅调用一次 `complete_job()` 进入 `apply_result()` 单一 `try...except BaseException` 保护块，执行 `execute_cleanup`（成败物理清理并提取 `declared_inputs` / `declared_artifacts` 投影）与资源释放；
   - **单一异常保护块**：授权待决期间不进入 `complete_job()`、不执行物理删除、不释放资源；全部物理清理与兜底资源释放均收归 `CompletionMachine.apply_result()` 单一 `try...except BaseException` 保护块内且严格晚于 `expect_in_flight` 断言，保证资源释放恰好执行一次；
   - **暂挂重入跳过前置校验**：经 `defer_settlement` 暂挂并在后续事件泵节拍重入时，直接复用已验证上下文并跳过 `validate_completion` 与派生/游标前置校验，仅续行 `evaluate_settlement` 授权评估与最终结算；
   - **纯数据决策与同拍等价**：Hook 严禁持有或调用 `ExecutionChannel`；`evaluate_settlement` 返回纯数据决策 `SettlementDecision`，需终止存活进程时由 `CompletionMachine` 调用 `channel.terminate_process(...)`，并在同一节拍内保持与旧实现等价的存活判定与暂挂行为。

3. **`RuntimeControlHook`（供 `EngineRuntime` 主事件泵与通道装配调用，7 方法）**：
   - `poll_in_flight`：轮询在途待决动态文件声明，返回需由 `EngineRuntime` 落地的通道指令（终止句柄与/或下发管道回复）；
   - `handle_worker_message`：处理来自 Worker 管道的同步动态文件声明消息，返回通道指令；
   - `notify_stop`：响应停机请求，收敛运行期授权状态并返回需立即终止的在途句柄；
   - `wait_state`：向事件泵与 `decide_wait` 提供统一授权等待事实（是否阻塞新派发、是否存在待决授权等待）；
   - `filter_reapable`：过滤掉已进入收尾清理暂挂的活跃句柄，避免重复收割；
   - `next_timeout_wait`：结合暂停状态与有效超时截止点计算最近在途超时等待时长；
   - `channel_queries`：向 `ExecutionChannel` 导出 `is_timeout_paused`、`is_aborted`、`get_timeout_at` 只读查询绑定。

### 3.3 单一 `FileSpec` 深模块（演进 `AuthorizationCoordinator`）

- **收编散落的文件编排逻辑**：将原先散落在 `dispatch.py`（`delete_existing` 前删）与 `completion.py`（`output` 严格验盘、成败物理清理、产物投影提取）的逻辑统一收编至 `AuthorizationCoordinator`，使其成为运行期唯一的 `FileSpec` 深模块；
- **直接实现三 Protocol + 按需订阅事件**：`AuthorizationCoordinator` 直接实现 `DispatchHook`、`SettlementHook` 与 `RuntimeControlHook`，并在 `EngineRuntime` 装配期经 `bind_events(bus)` 订阅 `RunStarted`、`ExecutionSettled`、`RunAborted`（**不重复订阅 `RunStopping`**，因为停机态收敛已在 `request_stop()` 中由 `RuntimeControlHook.notify_stop()` 强同步完成）；
- **保持既有测试接缝兼容**：保留 `EngineRuntime.authorization` 只读属性指向该深模块实例，确保 `tasklite.testing.patch_authorizer`（依赖 `authorization.authorizer`）零破坏兼容。

---

## 4. 七条不可违背的硬不变式

1. **事件总线防短路与纯通知不变式**：`EngineEventBus` 仅承载 5 类不可变单向只读通知事件（`RunStarted`、`RunStopping`、`JobSpawned`、`ExecutionSettled`、`RunAborted`），严禁返回值控制流或运行态查询聚合；`emit()` 始终遍历全部订阅者并保留首个异常于遍历结束后上抛，杜绝观察者异常阻断核心复位与清理。
2. **停机锁序与保底唤醒不变式**：`request_stop()` 严格先在 `dispatch_start_lock` 内单调推进 `stop_mode`，释锁后按序取消未放行启动、调用 `RuntimeControlHook.notify_stop()` 终止返回句柄并广播 `RunStopping`，且必须在 `finally` 块保底唤醒 `RunNotifier`；`AuthorizationCoordinator` 不重复订阅 `RunStopping`。
3. **屏障 3 禁暂挂与唯一收尾出口不变式**：`DispatchHook.prepare_launch` 处于持久化 `running` 且获取全部资源之后的屏障 3，严禁返回 `DEFER` 或 `STOP`；任何启动前文件准备失败必须构造无 worker（`handle=None`）的 `InFlightJob` 交由 `CompletionMachine` 唯一收尾出口结算，确保已获取资源释放、在途注销与 Attempt 持久化完全同构。
4. **结算单一保护块与暂挂重入跳过不变式**：授权待决期间不进入 `complete_job()`、不执行物理删除、不释放资源；全部物理清理（`execute_cleanup`）与兜底资源释放统一收归 `CompletionMachine.apply_result()` 单一 `try...except BaseException` 保护块且严格晚于 `expect_in_flight` 断言，确保资源在提交前或异常兜底路径恰好释放一次；经 `defer_settlement` 暂挂后重入时必须跳过 `validate_completion` 与派生/游标前置校验，杜绝重复验盘或二次变更业务结果。
5. **零通道持锁调用与纯数据决策同拍等价不变式**：`SettlementHook` 与 `RuntimeControlHook` 严禁持有或调用 `ExecutionChannel`，且不得在内部状态锁内执行外部 `authorizer` 回调、文件系统 I/O 或进程终止；`evaluate_settlement` 返回纯数据 `SettlementDecision`，由 `CompletionMachine` 落地存活进程终止并在同一事件泵节拍内保持与旧实现等价的暂挂/收尾语义。
6. **公开面零扩张与测试接缝兼容不变式**：`EngineEventBus`、5 类事件与 3 个 Hook `Protocol` 严格限定为 `tasklite/engine/` 内部模块，绝不导出至 `tasklite` 根包或任何稳定公开模块，绝不恢复 [ADR-0011](0011-stable-interface-baseline.md) 移除的公开生命周期回调；保留 `EngineRuntime.authorization` 兼容 `tasklite.testing.patch_authorizer`。
7. **纯状态机隔离与离线领域边界不变式**：通过 `NullDispatchHook` / `NullSettlementHook` / `NullRuntimeControlHook` 注入，核心调度状态机必须可在无 `FileSpec` 编排下独立运行与单测；提交期、Run 外运维、持久化事务与恢复等离线领域契约严禁泛化或迁入运行期事件系统。

---

## 5. 离线与领域契约边界（不迁入运行期事件系统）

以下模块承载的是提交期校验、持久化真相源、离线运维或纯领域数据契约，不属于运行期事件泵编排范畴，**明确保持原位、不迁入 `EngineEventBus` 或 Hook Protocol**：

| 模块 / 契约 | 保留职责 | 不迁入原因 |
| --- | --- | --- |
| `tasklite/models/artifact.py` | `FileSpec` 值对象定义、参数校验与提交期路径快照解析 | 构造期与提交期纯值对象契约，独立于 `run()` 生命周期 |
| `tasklite/models/records.py` | Attempt / Job / Result 标准化记录组装 | 持久化与快照只读契约，不依赖运行期事件泵 |
| `tasklite/edit.py` | `FileSpec.from_output` 图闭合校验与手动 `succeeded` 物理验盘 | Run 外离线图修整事务，运行期事件总线此时不活跃 |
| `tasklite/engine/store.py` | ACID 单事务落盘与 Run 外路径授权管理（`grant_authorization` 等） | 状态库唯一真相源与离线授权管理入口，必须保持强事务边界 |
| `tasklite/engine/recovery.py` | 启动装载与遗留 `running` 原子收敛为失败 | 启动前静态恢复屏障，早于运行期事件泵 |
| `tasklite/models/trigger.py` | `on_input_change` 基于可信成功时间与输入 `mtime` 的准入规则 | 纯准入函数，与授权等待和物理清理正交 |

同时，**`InFlightJob.active_files`** 与 **`StateStore.apply_success(declared_inputs, declared_artifacts)`** 保持领域强类型签名，不退化为无类型的通用扩展字典，避免破坏静态类型检查与 ACID 落盘契约的可读性。

---

## 6. 公开 API 影响、兼容性与验证

- **公开 API 与 Schema 零变更**：
  - 根包 `tasklite.__all__`、全部稳定公开模块、`FileSpec`、`grant_authorization` / `list_authorizations` / `revoke_authorization`、`StateSnapshot`、`TaskLite.edit()` 与 SQLite Schema 6（`user_version = 6`）保持 **100% 不变**；
  - `tasklite.engine.events` 与 `tasklite.engine.hooks` 属于非稳定内部实现，不提供外部兼容性承诺。
- **验证与文档同步**：
  - **内部契约与隔离测试**：覆盖 `EngineEventBus` 5 类事件不可变性与 `emit()` 防短路语义、三组 `Null*Hook` 注入下的纯状态机隔离单测、`request_stop()` 锁序与 `finally` 保底唤醒、屏障 3 失败经无 worker `InFlightJob` 唯一收尾出口、结算暂挂重入跳过前置校验、存活进程终止同拍等价、`patch_authorizer` 兼容以及全量 `mypy` / `pytest` 验证；
  - **术语文档同步**：更新 [`CONTEXT.md`](../../CONTEXT.md) 的 `Engine Machines & Runtime` 章节，登记 `EngineEventBus` 与 `Engine Hooks` 术语及禁用同义词，并同步收口 `AuthorizationCoordinator`、`DispatchMachine`、`CompletionMachine` 的职责描述；因无公开 API 变更，[`docs/API.md`](../API.md) 与 [`docs/GUIDE.md`](../GUIDE.md) 的公开契约保持不动。
