# 0016 自定义 Resource 扩展协议

- **状态**：**已接受并实施**（落实 [ADR-0013](0013-pre-3.0-api-naming-finalization.md) §11 预留的自定义资源扩展协议，修订 [ADR-0011](0011-stable-interface-baseline.md) 中“不开放资源扩展”的基线边界）
- **适用版本基线**：`3.0.3` → `3.1.0`（3.x 向后兼容增量演进）
- **数据库 Schema 影响**：**零表结构变更**（保持 `user_version = 6`；`Task` / `Job` 持久化快照与序列格式不变；核心层零外部依赖红线不变）

---

## 1. 背景与问题

在 3.0 基线（[ADR-0011](0011-stable-interface-baseline.md) / [ADR-0013](0013-pre-3.0-api-naming-finalization.md)）中，公开模块 `tasklite.resource` 仅导出 `CapacityResource` 与 `IntervalResource` 两个 `@typing.final` 不可变配置类，所有运行时调度协议（`can_acquire` / `acquire` / `release`、三态查询结果 `ResourceQueryResult` 与通知器绑定）均封闭在引擎内部。

真实业务编排中存在大量超出静态并发数与固定调用间隔的资源门控需求，例如：

- 依据外部 API 响应头动态调整的配额窗口、令牌桶或熔断开关；
- 受外部硬件指标（如 GPU 显存水位、温度或磁盘可用空间）约束的准入门控；
- 依赖外部异步事件恢复的门控资源（恢复时间未知，需由后台监控线程驱动唤醒）。

[ADR-0013](0013-pre-3.0-api-naming-finalization.md) §11 与 §13.8 已提前将内部引擎运行时类改名并预留 `tasklite.resource.Resource` 与 `tasklite.resource.Availability`。本 ADR 正式冻结自定义 `Resource` 扩展协议的公开导入面、配置/运行时分离模型、门控唤醒机制、异常收敛语义与调度非阻塞不变式。

---

## 2. 备选方案评估与核心取舍

### 2.1 配置与运行时分离（`Resource` vs `ResourceRuntime`）

| 方案 | 评价 |
| --- | --- |
| 将 `can_acquire` / `acquire` / `release` 与可变运行状态直接放在 `Resource` 子类上 | **否决**。同一配置实例注册到多个 `TaskLite` 时会共享可变账目导致跨实例污染，破坏 `CapacityResource` / `IntervalResource` 既有的不可变、可复用契约，也破坏配置规格与运行时生命周期的边界。 |
| **沿用 `Backend` / `StateBackend` 分离模型：`Resource.open(*, wake=...) -> ResourceRuntime`**（采纳） | `Resource` 仅承载不可变配置与只读 `name`；每次调用 `TaskLite.register_resource()` 时调用一次 `open()` 产出独立运行时实例；同一 `Resource` 配置对象可安全复用注册到多个 `TaskLite` 实例且互不污染。 |

### 2.2 为什么用 `open(*, wake=...)` 替代基类 `notify()` / `bind_notifier()`

旧内部基类在 `ResourceRuntime` 上持有 `_notifier` 属性，并提供 `bind_notifier()` / `unbind_notifier()` / `notify()` 方法。将协议公开时，明确**放弃**该设计，改由 `Resource.open(self, *, wake: Callable[[], None]) -> ResourceRuntime` 注入受控唤醒回调：

1. **消除隐藏基类状态与 `super().__init__()` 陷阱**：公开的 `ResourceRuntime` 成为纯粹的抽象协议基类，不携带任何隐式实例属性。自定义子类无需记得调用 `super().__init__()`，不会因漏调父类构造器而在运行期静默丢通知或抛 `AttributeError`。
2. **隔离引擎内部通知器生命周期**：引擎内部的 `RunNotifier` 绑定/解绑属于调度运行期私有实现，不应暴露为公开协议的 `bind_notifier()` / `unbind_notifier()` 方法。
3. **集中强制门控唤醒不变式**：引擎在注册期为每个资源构造受控 `wake` 闭包，统一保证：
   - **线程安全**：可从任意后台监控线程或异步回调安全调用；
   - **Run 门控**：仅在当前 `TaskLite` 处于活跃 `run()` 期间唤醒主调度器；在 `run()` 之外调用为安全无操作；
   - **跨 Run 隔离**：旧 Run 结束后仍可能触发的迟到 `wake()` 不会泄漏到后续新启动的 Run 中（按 Run 代次隔离）。
4. **按需保存**：纯同步定时或容量型资源无需异步唤醒，可直接忽略 `wake` 参数。

### 2.3 为什么禁止直接实例化 `Availability`

与 `TaskResult` 一致，`Availability` 标注 `@typing.final` 并禁止直接调用 `Availability(...)`，强制经由 `Availability.available()`、`Availability.unavailable(*, wait_seconds=None)` 与 `Availability.impossible(reason=None)` 三个类方法构造。这在构造期即锁定三态互斥不变式，结构上杜绝 `is_available=True` 与 `is_impossible=True` 并存或携带非法 `wait_seconds` 的矛盾值对象。

### 2.4 导出面边界

根包 `tasklite.__all__` **保持不变**（仍为 12 个最小闭环核心符号，不导出资源类）；全部 5 个公开资源符号归属 `tasklite.resource.__all__`，维持既有职责模块归属与主包隔离原则。

---

## 3. 冻结的公开接口与行为契约

### 3.1 导出面与继承边界

- `tasklite.resource.__all__` 精确为：
  ```python
  ["Availability", "CapacityResource", "IntervalResource", "Resource", "ResourceRuntime"]
  ```
- 根包 `tasklite.__all__` 不变；上述 5 项均纳入稳定核心面兼容性承诺。
- `Availability`、`CapacityResource`、`IntervalResource` 标注 `@typing.final`，禁止外部继承；`Resource` 与 `ResourceRuntime` 为公开可扩展 `ABC`（非 `@final`）。

### 3.2 `Availability` 三态值对象

不可变、`@typing.final`，直接实例化抛出 `TaskLiteError`。

- **类方法构造器**：
  - `Availability.available() -> Availability`：`is_available=True`、`is_impossible=False`、`wait_seconds=None`、`reason=None`。
  - `Availability.unavailable(*, wait_seconds: float | None = None) -> Availability`：`wait_seconds` 为**仅关键字参数**，仅接受 `None` 或严格 `> 0` 的有限实数（拒绝 `bool`、`<= 0`、`NaN`、`inf` / `-inf`，违规抛出 `TaskLiteError`）；`is_available=False`、`is_impossible=False`、`reason=None`。
  - `Availability.impossible(reason: str | None = None) -> Availability`：`reason` 必须为 `str | None`（违规抛出 `TaskLiteError`）；`is_available=False`、`is_impossible=True`、`wait_seconds=None`。
- **只读属性**：`is_available: bool`、`is_impossible: bool`、`wait_seconds: float | None`、`reason: str | None`（赋值或删除抛 `AttributeError`）。

### 3.3 `Resource(ABC)` 不可变配置基类与内置子类

```text
class Resource(ABC):
    def __init__(self, name: str, /) -> None: ...

    @property
    def name(self) -> str: ...

    @abstractmethod
    def open(self, *, wake: Callable[[], None]) -> ResourceRuntime: ...
```

- `__init__(self, name: str, /) -> None`：`name` 为仅位置参数，校验非空字符串（否则抛 `TaskLiteError`），通过只读属性 `name: str` 暴露；
- `open(self, *, wake: Callable[[], None]) -> ResourceRuntime`：每次向 `TaskLite` 注册该资源时调用一次，返回独立运行时实例；
- `CapacityResource` 与 `IntervalResource` 改为继承 `Resource`，继续保持 `@typing.final`、不可变配置规格与原有构造签名；同一实例可安全注册到多个 `TaskLite` 实例且互不共享运行状态。

### 3.4 `ResourceRuntime(ABC)` 运行时协议基类

```text
class ResourceRuntime(ABC):
    @abstractmethod
    def can_acquire(self, amount: float) -> Availability: ...

    @abstractmethod
    def acquire(self, amount: float) -> None: ...

    @abstractmethod
    def release(self, amount: float) -> None: ...

    def close(self) -> None: ...
```

- 无隐藏基类状态，不提供 `notify()` 或 `bind_notifier()`；
- `can_acquire` / `acquire` / `release` 均仅在**主控制线程串行调用**，严禁内部睡眠或阻塞 I/O：
  - `can_acquire(amount)` 为纯查询，不得预占、扣减或修改配额状态；
  - `acquire(amount)` 仅在作业所需的全部资源均返回可用后，由主控制线程按序调用；
  - `release(amount)` 在作业结算收尾时由主控制线程调用（不可撤销的时间配额类资源可实现为空操作）；
- `close()` 为可选清理钩子（默认空操作），在 `TaskLite.close()` 时统一调用，用于停止后台探测线程或释放外部资源句柄；单个资源的 `close()` 异常会被框架隔离并记录日志，不阻断其余资源或状态后端的关闭。

### 3.5 `TaskLite.register_resource` 注册校验顺序与故障语义

```text
TaskLite.register_resource(resource: Resource, /) -> None
```

1. **仅位置参数与类型放宽**：参数注解放宽为 `Resource`。
2. **先全量校验、后调用 `open()`（防止资源泄漏）**：
   - 严格按序执行：活跃/非运行/非编辑/未关闭状态守卫 → `isinstance(resource, Resource)` 校验 → `resource.name` 非空字符串校验 → `__*` 保留前缀拦截（含 `"__workers__"`）→ 重名校验；
   - 仅当上述全部校验通过后，才调用 `resource.open(wake=...)`（避免因重名或非法名提前启动后台线程或分配外部句柄导致泄漏）；
   - 校验 `open()` 返回值必须为 `ResourceRuntime` 实例，否则抛出 `TaskLiteError`。
3. **运行期故障直接收敛为 Run 级框架故障**：
   - 调度循环中若 `can_acquire()` 返回非 `Availability` 对象，或 `can_acquire()` / `acquire()` / `release()` 抛出任何异常，直接触发 **Run 级框架故障**（终止本次 Run 并向上传播，不掩盖自定义扩展 bug）；
   - 当单作业声明多项资源且在连续 `acquire()` 中途抛异常时，框架**不承诺**对已获取资源执行自动回滚。
4. **跨 Run 生命周期**：
   - 框架不在 Run 边界自动重置 `ResourceRuntime` 的内部状态（例如跨 Run 保留时间间隔基准或自定义状态）；
   - `TaskLite.close()` 统一调用全部已注册 `ResourceRuntime.close()`。

---

## 4. 调度不阻塞原则与复合等待不变式

自定义 `Resource` 必须遵守以下调度与性能不变式：

1. **Worker 与 Resource 彻底分离**：
   - `ResourceRuntime` 实例仅存活于主调度进程内，绝不跨 `spawn` 子进程边界 pickle 传递，Worker 子进程不直接接触或操作任何资源对象。
2. **主线程判定必须 $O(1)$ 非阻塞**：
   - `can_acquire` / `acquire` / `release` 在主事件泵串行执行，严禁执行 `time.sleep()`、同步网络请求、阻塞磁盘探测或争用长耗时外部锁，避免拖慢其他作业的派发、结果收割与停机响应。
3. **慢速外部状态的后台快照模式**：
   - 若资源准入依赖外部服务健康度、远端配额接口或硬件监控指标，应在 `open()`（或惰性初始化）启动独立后台线程执行慢速探测并原子更新内存快照；当状态转为可能可用时调用注入的 `wake()` 通知主调度器，并在 `close()` 中通知并等待后台线程优雅退出。
4. **严禁使用短 `wait_seconds` 模拟轮询**：
   - 当资源暂不可用且恢复时间未知（例如等待其他作业释放或外部事件恢复）时，**必须**返回 `Availability.unavailable()`（即 `wait_seconds=None`）并配合 `wake()` 事件驱动唤醒；
   - 严禁返回人为捏造的短 `wait_seconds`（如 `0.05` / `0.1`）制造周期性空转唤醒。
5. **复合等待不变式（零提前空醒）**：
   - 若单个作业同时依赖定时恢复型资源（返回 `Availability.unavailable(wait_seconds=t)`，`t > 0`）与未知事件恢复型资源（返回 `Availability.unavailable()`，`wait_seconds=None`），由于该作业必须待全部依赖资源同时满足才可派发，在未知事件到来前即便定时器到期也必然无法派发；
   - 因此引擎对该作业的复合等待时间计算为 `inf`（**零提前空醒**）；待外部事件触发 `wake()` 唤醒主循环后，调度器再重新评估全部依赖资源并精算剩余的定时等待时长。

---

## 5. 后果、兼容性与验证

- **向后兼容**：对既有 3.0.x 用户零破坏。`CapacityResource`、`IntervalResource` 的构造签名、只读属性、行为与异常契约完全保持不变；`tasklite.__all__` 与 SQLite Schema 6 均不变。
- **文档同步**：同步更新 [`docs/API.md`](../API.md)、[`docs/GUIDE.md`](../GUIDE.md)、[`CONTEXT.md`](../../CONTEXT.md) 与 [`docs/ROADMAP.md`](../ROADMAP.md)，移出预留清单中已落地的 `Resource` 与 `Availability`，并补充自定义资源最小可运行示例。
- **核心验证覆盖**：
  - `tasklite.resource.__all__` 导出与稳定公开签名可导入性守卫；
  - `Availability` 禁止直接实例化、三态构造器参数校验（`bool` / `<= 0` / `NaN` / `inf` / 非 `str`）与属性只读性；
  - `register_resource` 先全量校验后调用 `open()` 的防泄漏顺序、`ResourceRuntime` 返回类型校验及内置资源跨 `TaskLite` 复用隔离；
  - 门控 `wake()` 线程安全、Run 外无操作、跨 Run 通知零泄漏及检查-等待窗口不丢唤醒；
  - 复合等待（定时 + 未知事件）返回 `inf` 零提前空醒，以及 `wake()` 后精算剩余等待；
  - `can_acquire` 非法返回或方法抛错触发 Run 级框架故障，以及 `TaskLite.close()` 隔离单资源关闭异常并完整清理其余资源。
