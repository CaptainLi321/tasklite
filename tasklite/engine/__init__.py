"""引擎层：调度 seam 与机器群。

本包不设再导出面——``tasklite/__init__.py`` 是唯一承诺稳定的导入面，
子模块一律经 ``tasklite.engine.<模块>`` 全路径导入。装配结构：

- 值对象与配置：types（引擎值对象/枚举）、config（RunConfig 装配快照）、
  admission（trigger 准入与 RequeuePolicy 重入队策略）；
- 调度与资源：scheduler（只读扫描选择点，OrderingPolicy seam）、
  resource（资源体系与两阶段租约）、wait（等待决策）；
- 内部接缝：events（五类只读生命周期事件总线）、hooks（三角色窄 Hook Protocol 与 Null 实现）；
- 机器群：authorization（文件声明与三类授权等待协调）、dispatch（预检与派发）、
  channel（子进程执行通道）、in_flight（在飞追踪）、completion（完成机器）、
  recovery（恢复编排）、store（状态仓库）、governor（死锁治理与排除停摆）；
- 运行期：session（run 生命周期与排除真相源）、runtime（EngineRuntime 事件泵）。

调度逻辑仅留 seam：选择点收敛在 scheduler 的 scan_next_runnable（访问
序经 OrderingPolicy），重试节奏收敛在 RequeuePolicy（默认立即重入队）。

分层红线：本包属核心层，严禁 import ``tasklite/wrappers/``；
可依赖 ``tasklite/{models,utils,backend}``。
"""
