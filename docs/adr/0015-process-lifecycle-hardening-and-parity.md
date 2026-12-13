# 0015 跨平台进程生命周期加固与对等性修订

- **状态**：**已接受，实施中**（作为对 [ADR-0011](0011-stable-interface-baseline.md) 与 [ADR-0012](0012-graph-edit-snapshot-preauth-and-platform-parity.md) §3.5 的内部契约修订）
- **适用版本基线**：`3.0.1` → `3.1.0`
- **公开 API 与数据库 Schema 影响**：**零公开 API 变更、零表结构变更**（保持 `user_version = 6` 与零外部依赖红线）

---

## 1. 上下文与问题

[ADR-0012](0012-graph-edit-snapshot-preauth-and-platform-parity.md) §3.5 确立了基于双单向连接握手屏障、Windows 匿名 Job Object 与 POSIX 独立会话进程组的跨平台隔离基线。生产环境与深度并发审计进一步暴露出六类内部可靠性与跨平台不对等问题：

1. **信号处理器重入自死锁**：`EngineRuntime._handle_signal` 在主线程异步打断当前执行点时，直接调用 `logger.info`（持不可重入 `logging` 锁）与 `request_stop()`（依次获取 `_dispatch_start_lock`、`RunNotifier._lock` 等多把不可重入锁），高日志频度或繁忙调度下收到 `SIGINT`/`SIGTERM` 存在永久自死锁风险。
2. **POSIX 组长先死导致存活孙进程漏杀**：`is_alive()` 与主循环持续调用 `Popen.poll()`，一旦组长先退出即被回收并置 `_reaped = True`，后续 `kill_tree()` 跳过 `killpg`，导致残留孙进程脱管；而 Windows 在 `CloseHandle(hJob)` 时会自动清扫整棵树。
3. **POSIX 主进程暴毙（`SIGKILL`/OOM）孤儿写冲突**：主进程异常被杀后内核立即释放 `<state_path>.lock`，新 `run()` 可立刻重入调度同一作业；POSIX 侧缺乏与 Windows `KILL_ON_JOB_CLOSE` 对等的父死联动机制，孤儿 Worker 及其孙进程会与新 `run()` 并发写入同一产物目录。
4. **Windows venv 跳板绑定窗口、句柄竞态与清理 `WinError 32`**：
   - 直接启动 `sys.executable` 在 Windows venv 下会先起 `venvlauncher.exe` 跳板壳，握手前取消/超时只杀跳板壳会漏杀真实 `python.exe`；
   - `WindowsManagedWorkerHandle.kill_tree()` 与 `close()` 在锁外并发调用 `TerminateJobObject` 与 `CloseHandle`，存在句柄复用误杀风险；
   - `TerminateJobObject` 为异步终止，`join()` 仅等待跳板壳退出，不等待真实进程与孙进程释放文件句柄，导致失败清理易触发 `PermissionError (WinError 32)`；
   - 未设置 `JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION` 时，原生崩溃可能触发 WER 等待直至看门狗超时。
5. **通道阻塞与串行放大**：超时分支前置无意义 `p.join(timeout=0.5)` 白白阻塞主事件泵；`cleanup_in_flight` 逐个串行 `join(5s) + receiver.close(5s)` 呈 $O(10N)$ 放大；每活跃 Worker 常驻两条 50ms 轮询线程；`lingering` 列表无软上限控制。
6. **POSIX `AF_UNIX` 临时目录安全面与辅助细节**：`.sock` 直接建于公共 `/tmp` 或 `gettempdir()`，同机其他用户探测连接触发 `AuthenticationError` 即可打断正常握手；此外存在 Win32 错误码槽位错位、管道 EOF 错误码遗漏、`pythonw.exe` 下 `sys.stderr` 为 `None`、以及 Worker 冷启动误导入 `lockfile`/`ctypes` 等问题。

---

## 2. 备选方案评估与明确否决项

| 候选方向 | 裁决 | 依据 |
| --- | --- | --- |
| **捕获 `SIGTSTP`/`SIGCONT` 联动冻结 Worker** | **否决** | `SIGSTOP` 不可捕获；仅限 POSIX；网络型 Agent/HTTP 作业冻结后连接必然超时；`SIGCONT` 后 `time.monotonic()` 照常前进会触发成批误超时。仅在文档明确不支持终端作业控制挂起。 |
| **POSIX 单 `run()` Reaper 进程** | **否决** | 额外常驻进程与登记协议；主进程暴毙后 Reaper 无法获知哪些 `pgid` 已被回收，存在误杀复用进程风险。 |
| **Linux `prctl(PR_SET_PDEATHSIG)`** | **否决** | 仅限 Linux、不跨 `fork` 继承给孙进程，且绑定创建它的父线程而非父进程。 |
| **POSIX `os.waitid(WNOWAIT)` 非破坏探活** | **否决** | CPython 在 macOS 3.10–3.12 不提供 `os.waitid`（3.13+ 才启用），为单平台维护多版本分支得不偿失。 |
| **POSIX `socketpair` + `pass_fds` 替代 `Listener`** | **暂缓** | 会使 POSIX 与 Windows 传输建立层分叉，先以 `0o700` 私有目录加固即可根除 `/tmp` 同机 DoS。 |
| **`multiprocessing.connection.wait` 跨平台大一统** | **否决** | Windows Python 3.10–3.12 超过 63 个句柄会直接抛 `ValueError`（3.13+ 才自动分批）。 |
| **零污染预热空壳池 / 异步 `prepare`** | **否决** | 实测 Linux 热缓存冷启动仅 ~55ms，相对秒级业务负载可忽略；预热池与按作业动态准备环境/取消语义冲突，复杂度过高。 |

---

## 3. 核心裁决（修订 ADR-0012 §3.5）

### 3.1 信号重入安全与终端挂起边界

1. **无锁信号处理器**：`EngineRuntime._handle_signal` 严禁调用 `logger`、`threading.Event.set()` 或获取任何 Python 锁，仅记录无锁标志（如 `_pending_stop_signal`）。重复信号保持既有幂等排空语义（不升级强停）；退出 `run()` 时按 LIFO 逆序恢复原信号处理器。
2. **跨平台统一有界切片等待**：`RunNotifier.wait()` 在 POSIX 与 Windows 均采用 `<= 0.1s` 有界切片循环，由主事件泵在每拍安全点检查待处理信号标志并统一调用 `request_stop()` 与记录日志，彻底消除信号重入自死锁并统一两平台代码路径。
3. **作业控制边界**：正式文档明确说明不建议对运行中的 `TaskLite` 使用 `Ctrl+Z`（`SIGTSTP`）挂起，且 `SIGCONT` 恢复后不补偿已流逝的单调时钟超时。

### 3.2 POSIX 进程树清扫与父死联动回收

1. **统一收口 `_reap_and_sweep()`（修订 ADR-0012 §3.5 POSIX 回收条款）**：
   - 将所有 POSIX 进程退出探测与回收统一收口至 `_reap_and_sweep()`：一旦 `poll()` 观测到组长进程已退出，在同一调用内立即向 `pgid` 执行 `os.killpg(pgid, signal.SIGKILL)`，移除旧 `_reaped` 跳过 `killpg` 的分支。
   - **PGID 复用防护不变式**：
     - 只要进程组内仍存在存活孙进程，POSIX 内核保证绝不复用该 `pgid`；
     - 组长退出与孙进程清扫必须在槽位释放/下一次派发复用前（或与 `kill_tree` 同一把句柄锁内）完成；
     - `killpg` 遇到 `ProcessLookupError`（`ESRCH`）视作进程组已清空；遇到 `PermissionError`（`EPERM`）记录异常告警并按需回退单进程终止，绝不静默忽略。
   - **`lingering` 阶段清扫语义**：会话进入 `lingering` 时如组长已退出立即清扫一次残留孙进程，最终 `close()` 释放前再清扫一次，与 Windows 保活 `hJob` 至 `close()` 对称。
2. **每 Worker 独立 Sentinel Pipe 父死联动（对等 Windows `KILL_ON_JOB_CLOSE`）**：
   - **职责边界**：`<state_path>.lock`（`lockfile`）负责多进程单写者互斥；Sentinel Pipe 负责主进程暴毙（`SIGKILL`/OOM）后快速清扫孤儿进程树，二者互补，避免新 `run()` 抢锁后与旧孤儿并发写产物。
   - **句柄隔离不变式**：主进程为每个 POSIX Worker 创建独立匿名管道 `(r_fd, w_fd)`；写端 `w_fd` 严格保持 `O_CLOEXEC` 且仅挂在对应 `PosixManagedWorkerHandle` 上（绝不传递给任何子进程），在 `lingering` 期间持续保活，直到最终 `close()` 完成清扫后关闭（`close()` 关闭写端触发存活 Worker 自清属于预期语义）；父进程在 `Popen` 返回后立即关闭父侧读端 `r_fd`，子进程仅通过 `pass_fds=(r_fd,)` 继承自己的读端，fd 编号经环境变量传入（Windows 侧忽略）。
   - **自清前进程组自检**：`_worker_bootstrap.py` 在 POSIX 侧启动一条轻量 daemon 线程阻塞于 `os.read(sentinel_fd, 1)`（不复用 `downlink`，避免与 `declare_file` 授权回复争读）。一旦读到 EOF（或 `OSError`）：
     - 仅当 `os.getpgrp() == os.getpid()`（确认已处于独立新会话/进程组）时执行 `os.killpg(os.getpgrp(), signal.SIGKILL)`；
     - 否则仅执行 `os._exit(1)`，严防降级路径误杀主进程组。
   - **已知边界**：若 Worker 在 C 扩展中永久持有 GIL 导致监控线程无法调度，或用户业务代码主动调用 `setsid()` 脱离进程组，Sentinel 无法覆盖（POSIX 非 cgroup 环境固有边界，在文档如实声明）。

### 3.3 Windows 启动路径与 Job Object 加固（修订 ADR-0012 §3.5 Windows 条款）

1. **绕过 venv 跳板**：在 Windows 上参考 CPython `multiprocessing.popen_spawn_win32` 逻辑，通过 `getattr(sys, "_base_executable", None)` 检测 venv 跳板，直接以 base 解释器启动并设置 `env["__PYVENV_LAUNCHER__"] = sys.executable`；`_worker_bootstrap.py` 启动早期从 `os.environ` 弹出 `__PYVENV_LAUNCHER__` 防止泄漏给用户孙进程。原有基于 `worker_pid` 的嵌套 Job 补绑逻辑保留作为兜底（应对 Store Python / 特殊环境），命中时记 warning 日志。
2. **Job Object 限制标志修订**：`LimitFlags` 明确修订为 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION`（仍严禁 `BREAKAWAY_OK`），防止原生崩溃触发系统 WER 弹窗挂起到超时。
3. **句柄锁安全与错误语义**：`WindowsManagedWorkerHandle.kill_tree()` 将非阻塞的 `TerminateJobObject` 纳入 `self._lock` 保护，消除与 `close()` 的句柄复用 Use-After-Close 竞态；检查 `TerminateJobObject`/`CloseHandle` 的 `BOOL` 返回值；`_win_os_error` 改用 `ctypes.WinError(err_code, ...)` 还原真实 `winerror`；`WorkerPipeReceiver` 将 Windows `winerror` `109 / 232 / 233` 统一收敛为正常 EOF。
4. **等待真实进程树归零**：`WindowsManagedWorkerHandle.join(timeout)` 在等待主进程退出后，通过 `QueryInformationJobObject(JobObjectBasicAccountingInformation)` 在剩余 `timeout` 内短退避轮询直至 `ActiveProcesses == 0`；若达到 `timeout` 上限仍有残留活跃进程则记录 warning 并返回（不无限阻塞），显著消除强杀后产物清理的 `WinError 32`。

### 3.4 回收并发、通道线程与 IPC 隔离加固

1. **消除超时 500ms 盲等与强杀注解对齐**：删除 `ExecutionChannel.reap_completed` 超时分支前置的 `p.join(timeout=0.5)` 与重复 `_kill_process`；POSIX 侧 `exitcode < 0` 且 `was_force_killed=True` 时同步写入 `annotations["terminated"] = True`，与 Windows 对齐。
2. **两阶段批量并行中止与 `lingering` 软上限**：
   - `cleanup_in_flight` 改为两阶段：先对全部在途与 lingering 会话批量发出 `kill_tree()`，再在共享总 deadline 内统一 `join` 与关闭接收端（将 `receiver_timeout` 沿调用链完整透传），将停机耗时从 $O(10N)$ 降至约 $O(10\text{s})$；`wait_for_lingering_workers` 总 deadline 耗尽后关闭会话不再叠加第二轮 5s `join`。
   - 为 `lingering` 会话增设软上限：超限时仅暂停新作业派发（不拒绝作业、不改变 ADR-0011 结算语义），暂停期间 `stop()`、`close()` 与在途收割照常推进，绝不死锁。
3. **单条通道级健康监视线程**：将每 Worker 一条的 `worker-health` 线程合并为 `ExecutionChannel` 级单条共享健康线程（50ms 节拍遍历活跃会话触发 `_reap_and_sweep()` / `is_alive()`），总后台线程从 $2N$ 降至 $N + 1$。
4. **POSIX `AF_UNIX` 私有目录与其余局部加固**：
   - 每个 `SubprocessWorkerLauncher` 懒创建 `0o700` 私有临时目录存放 `.sock`（若 `gettempdir()` 路径导致 socket 超 95 字节上限，则回退到 `/tmp` 下创建 `0o700` 私有目录），并在关闭时清理整个目录（异常崩溃遗留的空目录接受自然残留）；`_accept_loop` 对单次 `AuthenticationError` 记 warning 并容忍重试（设上限防死循环）。
   - `lockfile.py` POSIX 侧显式传 `O_CLOEXEC | O_NOFOLLOW`、加锁后校验 `(st_dev, st_ino)` 一致性、双平台超时等待按剩余时间截断；`_worker_bootstrap.py` 写 `sys.stderr` 前判空（兼容 `pythonw.exe`）；`utils/artifact.py` 懒加载 `lockfile` 避免 Worker 启动拉入 `ctypes`。

---

## 4. 验收与文档同步要求

- **确定性回归测试**：
  1. 信号处理器仅置无锁标志、主循环安全点消费 `request_stop()`；
  2. POSIX 组长进程先退出、孙进程存活时立即被清扫；
  3. Linux 主进程被 `SIGKILL` 后，Sentinel Pipe 触发 Worker 进程组自清；
  4. 两阶段批量 `cleanup_in_flight` 耗时与 `lingering` 软上限暂停派发（且可正常 `stop()`）；
  5. `utils/artifact.py` 导入不再急切拉入 `lockfile`/`ctypes`；
  6. CI 增加 `macos-latest`（Python 3.12）运行进程隔离测试。
- **正式文档同步**：实施完毕后更新 [docs/GUIDE.md](../GUIDE.md) 与 [docs/API.md](../API.md)，补充终端 `SIGTSTP` 挂起边界与 POSIX 父死联动边界说明，并将本 ADR 状态切换为 **已接受并实施**。
