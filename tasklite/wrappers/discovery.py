"""纯任务模型增量发现 —— ``register_discovery``（框架默认适配器）。

注意：本模块为可选工具，本版本暂不承诺向后兼容与冻结扩展协议。
增量发现通过任务派生与框架核心状态事务整体相容，不因坏子项而允许父任务成功或部分发布。

架构性质：本模块是依赖核心公开模型与工具面（``StateSnapshot``、``Task``、
``TaskResult``、``TaskLiteError``、``make_job_uid``、``parse_job_uid``、
``validate_trigger``、``encode_content_id``、``jsonutil``）的可选适配器；
``DiscoveryHandler`` 的扫描循环通过 ``DiscoveryJob`` / ``DiscoveryContext`` /
``SeenIndex`` 最小协议与运行时及已见索引交互，``register_discovery`` 只通过
``DiscoveryHost`` 公开协议把扫描器挂到宿主上（TaskLite 是其默认实现），不直接依赖
引擎内部实现。任何实现对应协议的宿主或测试桩均可直接复用。

「已见集合」策略由 ``SeenIndex`` 抽象承载，提供两种内置实现：
- ``ArchiveSeenIndex(state_path, process_task_type=...)``（SQLite 管线推荐）：
  每次扫描以 ``with StateSnapshot.open(source, mode="lazy")`` 短开短关只读快照，
  按 ``make_job_uid(process_task_type, content_id)`` 直接从核心状态库推导已见集合
  （覆盖 ``pending``、``running``、``succeeded``、``failed`` 全部四态）。零额外游标
  写放大、零 IPC 广播放大、与 ``TaskLite.edit()`` 删除/重置天然一致，且共享同一
  ``process_task_type`` 的多发现入口自动共享已见事实。
- ``CursorSeenIndex()``（默认兼容实现，适用于内存后端或未提供状态库路径的宿主）：
  通过公开游标 ``tasklite.discovery.seen.v1:...`` 持久化每个
  ``(discovery task_type, process task_type, group key)`` 的完整 seen 集合快照；
  游标更新只在 discovery 父任务成功时原子发布，失败或重试不会推进 seen。

参数与行为要点：
- ``process_task_type``（必填）：process 子任务的 task_type。在 ``ArchiveSeenIndex``
  下决定档案推导的目标任务类型；在 ``CursorSeenIndex`` 下与 ``group_key`` 共同确定
  独立的 seen 游标范围。
- ``state_path`` / ``seen_index``（可选，互斥）：传入 ``state_path`` 时自动构造
  ``ArchiveSeenIndex(state_path, process_task_type=process_task_type)``；传入自定义
  ``seen_index`` 时直接使用；二者均省略时默认使用 ``CursorSeenIndex()``。
- ``group_key``（可选）：作 job_id 命名空间前缀，同时隔离不同分组的已见归属与
  ``full`` 模式缺失报告。**多分组注意事项**：若同一 ``DiscoveryHandler`` 的不同作业
  扫描多个独立分组（如不同上游源/分区）且在 ``scan_mode="full"`` 下启用 ``on_missing``，
  **必须**提供非空 ``group_key``；否则所有分组共享同一无前缀域，单分组全量扫描的
  ``on_missing`` 差集会把其他分组的历史已见项误报为缺失。
- 坏 item 由 process 子任务的任务层重试/失败档案吸收；``process_item`` 成功处理后
  进入本轮内存已见集，不阻塞同页或跨页的其余条目。
- 同一内容本次 run 内跨页重复出现时只处理一次，后续重复由本次内存 seen 集合吸收。
- 达 ``max_pages`` 截断不报告缺失；本轮已成功处理的条目随父任务成功提交，
  下次 run 仍从第 1 页重扫。

回调与自定义 ``SeenIndex`` 必须为模块级可 pickle 对象（spawn 进程隔离约束，与普通
handler 一致）。

================================================================================
需求契约全文（REQUIREMENTS CONTRACT —— 任何实现/重构必须逐条满足）
================================================================================

------------------------------------------------------------------------------
数据前提（由业务方保证，框架据此设计）
------------------------------------------------------------------------------
前提 1. 内容源按**时间倒序**分页：最新内容在第 1 页，越翻越旧。
前提 2. 每个内容项有**全局唯一 id**（字符串），用于识别「已见」。
前提 3. id **不是单调递增的**（新内容的 id 不一定比旧内容大）——「高水位 /
    max-id 游标」方案**不可用**，必须用「完整已见 id 集合」做成员判定。
    禁止假设 id 可比大小。

------------------------------------------------------------------------------
终止条件（唯一的合法终止方式）—— 核心语义
------------------------------------------------------------------------------
T1. 发现扫描从第 1 页开始逐页推进，直至满足**任一**终止条件：
    a) fetch 返回空页（页尾）；
    b) 某一页的**所有**内容 id 都已在「已见集合」中（整页命中）。
T2. 当且仅当整页命中时，才说明「本页及以后全是旧内容」，扫描结束。
      - 单页**部分**命中不算终止：必须继续翻页（本页前半仍有新内容，
        后续页仍可能有新内容）。
T3. 仅「完整扫描」结束（整页命中或空页）才返回成功。中途停止（job 失败/
    重启、item_id 异常中断）**不得**视为完整——派生子任务与游标更新只在父任务
    成功时原子提交，未完成的扫描必须在下一次运行完整重扫（重不漏由确定性
    job_id + 提交去重吸收）。
    **退化路径例外**：max_pages 截断与 item_id 全失败早停两处实现返回
    **成功**并打醒目日志——语义上「未完整」由 discovery 默认
    trigger="always" 保证下一会话重扫；若用户将 trigger 覆盖为 once，截断后
    增量链静默死亡（漏内容且无失败信号），需自行权衡。
T4. **liveness 例外（max_pages 硬上限，默认 1000）**：持续更新源无法整页
    命中时按页数上限停止——这是对完整扫描的显式退化路径，**不算完整扫描**：
    未扫到的更深页内容仍在源上。退化路径**不得**触发 on_missing 差集
    （已见但本次未扫到 = 源端删除检测）——截断时更深页内容并未删除，误报会
    触发业务的破坏性动作。宁可跳过未扫页，不可无限翻页直到超时判死。

------------------------------------------------------------------------------
已见集合 —— 必须完整，禁止截断
------------------------------------------------------------------------------
S1. 已见集合是「自首次运行以来见过的所有内容 id 的并集」，**必须完整**。
S2. **禁止**把已见集合截断为「最旧 N 个」「最近 N 个」或任何滑动窗口：
    截断后窗口外的已见 id 下次被误判为「新内容」→ 重复处理，且破坏
    T2 的整页命中判定。
S3. 已见集合由 ``SeenIndex`` 承载：
    - ``ArchiveSeenIndex``：通过公开只读 ``StateSnapshot`` 从核心状态库推导
      ``process_task_type`` 的全部存在作业（``pending | running | succeeded | failed``），
      与档案编辑保持单一真相源；
    - ``CursorSeenIndex``：通过公开游标持久化的完整 JSON 快照，适合内存后端或
      无状态库路径的轻量宿主。
S4. 成员判定必须覆盖当前分组域内的全部已见 content_id。

------------------------------------------------------------------------------
去重与 job_id —— 必须确定性派生
------------------------------------------------------------------------------
- 同一内容项（同分组 + 内容 id）在**任何运行/重启**中必须生成
  **相同**的 job_id，使框架的提交去重能吸收重复 spawn（崩溃重跑、
  并发重复扫描）。
- **禁止**用随机后缀（uuid/时间戳）派生 job_id——随机 id 使去重失效，
  同一内容被重复执行。
- job_id 派生 = ``encode_content_id(prefix + content_id)``：content_id
  是框架编码后的单射转义形式（干净 id 原样、脏 id UTF-8 字节百分号转义、
  超长截断 + sha256 指纹，不含 ``::``），**直接**用作子任务 job_id。
  ``group_key`` 返回值作命名空间前缀（防跨组 id 碰撞）并隔离分组归属。
  派生必须与 ``process_task_type`` 的已见判定一致（同一 content_id）。

------------------------------------------------------------------------------
防源端删除/漂移语义
------------------------------------------------------------------------------
- 内容源删除某项记录后，其后续内容前移补位，页内容漂移。
- 基于「完整已见集合 + 整页命中终止」，源端删除天然免疫：
      - 已见内容即使换页也仍是「已见」→ 不会被当新内容；
      - 新内容总是「未见」→ 在整页命中之前一定会被扫描到。
- **禁止**用「历史边界 id 集合」代替完整集合做碰撞检测——边界可能被
  删除，导致后续内容永远无法触发终止 → 全量重扫或无限扫描。

------------------------------------------------------------------------------
重新发现（下一次运行的语义）
------------------------------------------------------------------------------
- 每次运行从第 1 页重新开始（不依赖上一次的页码——页内容已漂移，页码无意义）。
- 重新发现**不会漏新内容**：新内容总在较前页，整页命中之前必被扫描到；已见内容因完整集合被正确跳过。
- 重新发现**不会重复处理**：已见内容被集合吸收。

------------------------------------------------------------------------------
可验证性
------------------------------------------------------------------------------
V1. 契约正确性必须由回归测试固定，至少覆盖：首次全量扫描（空集合 → 逐页
    → 空页终止）；中间翻页运行（部分命中页继续翻，整页命中终止）；重新发现
    含新内容（新 id 被处理，旧 id 被跳过）；源端删除场景（删中间/删最旧/删最新
    → 不重不漏）；崩溃重跑（未提交 → 完整重扫 → 去重吸收）；
    max_pages 截断不触发 on_missing；item_id 全失败早停不触发
    on_missing；多分组共享 process_task_type 时 on_missing 只报本组；
    ``ArchiveSeenIndex`` 四态命中、跨发现入口共享及与 ``edit()`` 删改一致性。
"""
from __future__ import annotations

import logging
import os
import pickle
from collections.abc import Callable, Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Any, Literal, Protocol, final

from ..exceptions import TaskLiteError
from ..models.result import TaskResult
from ..models.task import Task, validate_task_type, validate_trigger
from ..snapshot import StateSnapshot
from ..utils.encoding import encode_content_id, make_job_uid, parse_job_uid
from ..utils.jsonutil import dumps as _json_dumps, loads as _json_loads

logger = logging.getLogger("tasklite")

_SEEN_CURSOR_VERSION = 1
_SEEN_CURSOR_PREFIX = "tasklite.discovery.seen.v1:"


# 宿主解耦协议：本模块仅依赖核心公开模型、快照与工具面，不直接依赖引擎内部实现。
#
# ``DiscoveryJob`` / ``DiscoveryContext`` / ``SeenIndex`` 是扫描循环对运行时的全部要求；
# ``DiscoveryHost`` 是注册适配器对宿主框架的全部要求。
#
# 任何实现这些协议的框架/测试桩都可以复用本模块：TaskLite 只是
# 框架提供的**默认宿主适配**，不是唯一宿主。


class DiscoveryJob(Protocol):
    """扫描任务的最小接口（框架无关）：payload 提供命名空间 key 的输入。"""

    @property
    def payload(self) -> dict[str, Any]: ...


class DiscoveryContext(Protocol):
    """扫描循环需要的最小上下文接口（框架无关）。

    语义契约（由宿主保证）：
    - ``get_cursor`` / ``set_cursor``：供 ``CursorSeenIndex`` 读取并暂存 seen 快照；
      使用 ``ArchiveSeenIndex`` 时不会读写游标。
    本模块不探测任何私有字段。
    """

    def get_cursor(self, key: str, /) -> str | None: ...
    def set_cursor(self, key: str, value: str | None, /) -> None: ...


class DiscoveryHost(Protocol):
    """``register_discovery`` 对宿主框架的全部要求（框架无关协议）。

    宿主只需提供 register_task(Task, /)。
    TaskLite 的实现是框架默认适配，但任何实现本协议的对象都可以
    直接使用 ``register_discovery``。
    """

    def register_task(self, task: Task, /) -> None: ...


class SeenSession(Protocol):
    """单次发现扫描期间的已见集合会话（按扫描周期打开与关闭）。"""

    def contains_many(self, content_ids: Iterable[str], /) -> set[str]: ...
    def record_many(self, content_ids: Iterable[str], /) -> None: ...
    def iter_seen(self) -> Iterator[str]: ...


class SeenIndex(Protocol):
    """可序列化已见集合索引协议（供 ``DiscoveryHandler`` 按单次扫描打开会话）。"""

    def open(
        self,
        *,
        ctx: DiscoveryContext,
        discovery_task_type: str,
        process_task_type: str,
        prefix: str,
    ) -> AbstractContextManager[SeenSession]: ...


def _build_group_prefix_matcher(prefix: str) -> Callable[[str], bool]:
    """构造编码后 ``content_id`` 的分组前缀判定函数（兼容直通域与超长截断域）。"""
    if not prefix:
        return lambda _cid: True
    enc_prefix = encode_content_id(prefix)
    if "%_" in enc_prefix:
        trunc_prefix = enc_prefix.split("%_", 1)[0] + "%_"
        return lambda cid: cid.startswith(trunc_prefix)
    probe_trunc = encode_content_id(prefix + ("x" * 120))
    trunc_head = probe_trunc.split("%_", 1)[0]
    if len(enc_prefix) <= len(trunc_head):
        return lambda cid: cid.startswith(enc_prefix)
    trunc_prefix = trunc_head + "%_"
    return lambda cid: cid.startswith(enc_prefix) or cid.startswith(trunc_prefix)


class _EmptySeenSession:
    """状态库尚未存在时的空只读会话。"""

    def contains_many(self, content_ids: Iterable[str], /) -> set[str]:
        return set()

    def record_many(self, content_ids: Iterable[str], /) -> None:
        return None

    def iter_seen(self) -> Iterator[str]:
        return iter(())


class _ArchiveSeenSession:
    """绑定单一只读 ``StateSnapshot`` 的档案推导式已见会话。"""

    def __init__(
        self,
        snapshot: StateSnapshot,
        *,
        process_task_type: str,
        prefix: str,
    ) -> None:
        self._snapshot = snapshot
        self._process_task_type = process_task_type
        self._prefix = prefix

    def contains_many(self, content_ids: Iterable[str], /) -> set[str]:
        hits: set[str] = set()
        for content_id in content_ids:
            uid = make_job_uid(self._process_task_type, content_id)
            if self._snapshot.get_job(uid) is not None:
                hits.add(content_id)
        return hits

    def record_many(self, content_ids: Iterable[str], /) -> None:
        # 已见事实直接由 process 子任务在状态库中的存在性推导，无需写入额外游标。
        return None

    def iter_seen(self) -> Iterator[str]:
        matcher = _build_group_prefix_matcher(self._prefix)
        for record in self._snapshot.iter_jobs(task_type=self._process_task_type):
            _, content_id = parse_job_uid(record["job_uid"])
            if matcher(content_id):
                yield content_id


@final
class ArchiveSeenIndex:
    """基于只读 ``StateSnapshot`` 推导的已见集合索引（SQLite 管线推荐）。

    仅调用核心公开只读快照 API ``StateSnapshot.open(source, mode="lazy")``：
    - 成员判定：``snap.get_job(make_job_uid(process_task_type, content_id)) is not None``，
      覆盖 ``pending``、``running``、``succeeded``、``failed`` 全部四态（排队积压同样视为已见）；
    - 写入行为：``record_many`` 为空操作——已见事实由核心状态库单一真相源推导，
      零游标写放大、零派发 IPC 广播放大、无并发覆盖风险、与 ``TaskLite.edit()`` 删除/重置
      天然一致，且共享同一 ``process_task_type`` 的多发现入口自动共享已见集合；
    - 资源生命周期：每次扫描在 ``with`` 块内打开并立即关闭快照，不阻塞 SQLite WAL checkpoint；
    - 可 pickle 性：仅保存构造时规范化的绝对路径与 ``process_task_type``，可直接跨
      ``spawn`` 子进程传输。
    """

    def __init__(
        self,
        source: str | Path,
        /,
        *,
        process_task_type: str,
    ) -> None:
        if not isinstance(source, (str, Path)):
            raise TaskLiteError(
                f"source must be a str or Path, got {type(source).__name__}"
            )
        source_str = os.fspath(source)
        if not source_str:
            raise TaskLiteError("source must be a non-empty path")
        try:
            validate_task_type(process_task_type)
        except TaskLiteError as exc:
            raise TaskLiteError(
                str(exc).replace("task_type", "process_task_type", 1)
            ) from exc
        self._source: str = os.path.abspath(source_str)
        self._process_task_type: str = process_task_type

    @property
    def source(self) -> Path:
        """目标 SQLite 状态库规范绝对路径。"""
        return Path(self._source)

    @property
    def process_task_type(self) -> str:
        """用于推导已见成员的 process 子任务类型名称。"""
        return self._process_task_type

    @contextmanager
    def open(
        self,
        *,
        ctx: DiscoveryContext,
        discovery_task_type: str,
        process_task_type: str,
        prefix: str,
    ) -> Iterator[SeenSession]:
        del ctx, discovery_task_type
        if process_task_type != self._process_task_type:
            raise TaskLiteError(
                f"ArchiveSeenIndex process_task_type {self._process_task_type!r} "
                f"does not match discovery process_task_type {process_task_type!r}"
            )
        if not Path(self._source).exists():
            yield _EmptySeenSession()
            return
        with StateSnapshot.open(self._source, mode="lazy") as snapshot:
            yield _ArchiveSeenSession(
                snapshot,
                process_task_type=self._process_task_type,
                prefix=prefix,
            )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ArchiveSeenIndex):
            return NotImplemented
        return (
            self._source == other._source
            and self._process_task_type == other._process_task_type
        )

    def __repr__(self) -> str:
        return (
            f"ArchiveSeenIndex({self._source!r}, "
            f"process_task_type={self._process_task_type!r})"
        )


class _CursorSeenSession:
    """基于公开游标快照的已见会话（仅在显式 ``record_many`` 新增成员时暂存写回）。"""

    def __init__(
        self,
        *,
        ctx: DiscoveryContext,
        cursor_key: str,
        known: set[str],
    ) -> None:
        self._ctx = ctx
        self._cursor_key = cursor_key
        self._known = known

    def contains_many(self, content_ids: Iterable[str], /) -> set[str]:
        return {cid for cid in content_ids if cid in self._known}

    def record_many(self, content_ids: Iterable[str], /) -> None:
        before = len(self._known)
        self._known.update(content_ids)
        if len(self._known) != before:
            payload = {
                "version": _SEEN_CURSOR_VERSION,
                "seen": sorted(self._known),
            }
            self._ctx.set_cursor(self._cursor_key, _json_dumps(payload))

    def iter_seen(self) -> Iterator[str]:
        return iter(self._known)


@final
class CursorSeenIndex:
    """基于公开游标持久化完整已见集合的兼容实现（默认回退）。

    适用于内存后端、无状态库路径的自定义宿主或小规模管线。每个
    ``(discovery_task_type, process_task_type, group_prefix)`` 使用独立游标，
    仅在发现父任务成功时随核心事务原子提交。
    """

    @staticmethod
    def cursor_key(
        *,
        discovery_task_type: str,
        process_task_type: str,
        prefix: str,
    ) -> str:
        """派生本组 seen 游标键；长度前缀保证三元组拼接单射。"""
        scope = (
            f"{len(discovery_task_type)}:{discovery_task_type}"
            f"{len(process_task_type)}:{process_task_type}"
            f"{len(prefix)}:{prefix}"
        )
        return _SEEN_CURSOR_PREFIX + scope

    @staticmethod
    def _load_seen(ctx: DiscoveryContext, key: str) -> set[str]:
        raw = ctx.get_cursor(key)
        if raw is None:
            return set()
        try:
            payload = _json_loads(raw)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid discovery seen cursor {key!r}: {exc}") from exc
        version = payload.get("version") if isinstance(payload, dict) else None
        if (
            not isinstance(payload, dict)
            or type(version) is not int
            or version != _SEEN_CURSOR_VERSION
            or not isinstance(payload.get("seen"), list)
        ):
            raise ValueError(f"invalid discovery seen cursor {key!r}")
        seen = payload["seen"]
        if any(not isinstance(item, str) or not item for item in seen):
            raise ValueError(f"invalid discovery seen cursor {key!r}")
        return set(seen)

    @contextmanager
    def open(
        self,
        *,
        ctx: DiscoveryContext,
        discovery_task_type: str,
        process_task_type: str,
        prefix: str,
    ) -> Iterator[SeenSession]:
        key = self.cursor_key(
            discovery_task_type=discovery_task_type,
            process_task_type=process_task_type,
            prefix=prefix,
        )
        known = self._load_seen(ctx, key)
        yield _CursorSeenSession(ctx=ctx, cursor_key=key, known=known)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CursorSeenIndex):
            return NotImplemented
        return True

    def __repr__(self) -> str:
        return "CursorSeenIndex()"


def _resolve_seen_index(
    *,
    process_task_type: str,
    state_path: str | Path | None,
    seen_index: SeenIndex | None,
) -> SeenIndex:
    """解析并校验已见集合索引（``state_path`` 与 ``seen_index`` 互斥）。"""
    if state_path is not None and seen_index is not None:
        raise TaskLiteError(
            "state_path and seen_index are mutually exclusive; specify at most one"
        )
    if seen_index is not None:
        if not callable(getattr(seen_index, "open", None)):
            raise TaskLiteError(
                f"seen_index must implement open(...), got {type(seen_index).__name__}"
            )
        if (
            isinstance(seen_index, ArchiveSeenIndex)
            and seen_index.process_task_type != process_task_type
        ):
            raise TaskLiteError(
                f"ArchiveSeenIndex process_task_type {seen_index.process_task_type!r} "
                f"does not match discovery process_task_type {process_task_type!r}"
            )
        return seen_index
    if state_path is not None:
        return ArchiveSeenIndex(state_path, process_task_type=process_task_type)
    return CursorSeenIndex()


class DiscoveryHandler:
    """按 REQUIREMENTS CONTRACT 实现的增量发现 handler（纯任务模型）。

    **宿主协议解耦**：本类及其扫描循环只依赖 ``DiscoveryJob`` / ``DiscoveryContext`` /
    ``SeenIndex`` 最小协议，不直接依赖引擎内部实现，可被任何实现这些协议的宿主直接复用；
    TaskLite 只是框架默认宿主。

    框架负责契约规定的全部语义：
      - 从第 1 页起逐页扫描，page 由框架传入，用户 fetch 只拉一页；
      - 「已见」判定委托给 ``seen_index``：传入 ``state_path`` 时使用
        ``ArchiveSeenIndex`` 通过公开只读 ``StateSnapshot`` 推导；省略时默认使用
        ``CursorSeenIndex`` 经公开游标维护；
      - 整页命中或空页才终止；崩溃即整轮重扫，派生子任务与游标更新只在父任务成功时
        原子发布；
      - 每个新 item 以编码后的 content_id 交给 ``process_item``，
        用户在其中 spawn 子任务，job_id 直接用框架传入的 content_id；
      - 防源端删除与记录漂移由「完整已见集合 + 整页命中」保证；
      - 若多个独立分组复用同一 handler 并在 ``scan_mode="full"`` 下启用 ``on_missing``，
        必须提供非空 ``group_key`` 隔离分组域，否则单分组扫描会把其他分组的已见项误报为缺失。

    可 pickle 性：本类是模块级类；回调与自定义 ``seen_index`` 必须为模块级可 pickle
    对象（与普通 handler 的 spawn 约束一致）。
    """

    def __init__(
        self,
        *,
        fetch: Callable[[DiscoveryJob, DiscoveryContext, int], list[Any]],
        item_id: Callable[[Any], str],
        process_item: Callable[[DiscoveryJob, DiscoveryContext, Any, str], None],
        process_task_type: str,
        group_key: Callable[[dict[str, Any]], str] | None = None,
        max_pages: int = 1000,
        scan_mode: Literal["incremental", "full"] = "incremental",
        on_missing: Callable[[DiscoveryJob, DiscoveryContext, list[str]], None] | None = None,
        discovery_task_type: str = "discovery",
        state_path: str | Path | None = None,
        seen_index: SeenIndex | None = None,
    ) -> None:
        self.fetch = fetch
        self.item_id = item_id
        self.process_item = process_item
        self.process_task_type = process_task_type
        self.discovery_task_type = discovery_task_type
        self.group_key = group_key
        # 单次扫描的页数硬上限。持续更新的内容源可能永远无法整页命中
        # （新内容不断把旧内容顶到后面）——无上限时扫描无限翻页，直到超时
        # 被强杀进失败档案导致发现链中断。
        self.max_pages = max_pages
        # 扫描模式："incremental"（默认，整页命中终止）/
        # "full"（跳过整页命中，一路扫到空页或 max_pages；已见内容仍逐条
        # 跳过，成本只在 fetch 不在处理）。
        if scan_mode not in ("incremental", "full"):
            raise TaskLiteError(
                f"scan_mode must be 'incremental' or 'full', got {scan_mode!r}"
            )
        self.scan_mode: Literal["incremental", "full"] = scan_mode
        # full 模式可选的 missing 检测回调——扫描结束后把
        # 「已见但本次未扫到」的 content_id 差集交给业务（= 源端删除/缺失检测）。
        # 多分组场景务必配合非空 group_key 使用，避免跨分组误报。
        # 模块级可 pickle（spawn 约束）。
        self.on_missing = on_missing
        self.seen_index: SeenIndex = _resolve_seen_index(
            process_task_type=process_task_type,
            state_path=state_path,
            seen_index=seen_index,
        )

    def _resolve_prefix(self, job: DiscoveryJob) -> str:
        """可选命名空间前缀（同时隔离 job_id、已见分组与缺失报告）。

        prefix 不能是 `key + "_"` 的裸拼接——`_` 属于干净字符集，
        `(key="ab", cid="c_d")` 与 `(key="ab_c", cid="d")` 派生相同 job_id
        → 跨组碰撞 → 提交去重静默吞内容（数据丢失）。采用 length-prefix
        （`{len(key)}:{key}`）：`:` 会被单射转义为 %3A，`%3A` 前的数字给出
        key 长度 → 拼接边界可复原 → 不同 (key, cid) 对永不派生相同字符串
        （单射保持）。
        """
        if self.group_key is None:
            return ""
        key = self.group_key(job.payload)
        if not isinstance(key, str) or not key:
            raise TaskLiteError(
                f"group_key must return a non-empty str, got {key!r}"
            )
        return f"{len(key)}:{key}"

    def _resolve_scan_options(self, job: DiscoveryJob) -> tuple[str, int]:
        """扫描模式与页数上限：job.payload 动态指定优先，否则用构造默认值。"""
        scan_mode = self.scan_mode
        if isinstance(job.payload, dict) and "scan_mode" in job.payload:
            payload_mode = job.payload["scan_mode"]
            if payload_mode not in ("incremental", "full"):
                raise TaskLiteError(
                    f"scan_mode in payload must be 'incremental' or 'full', "
                    f"got {payload_mode!r}"
                )
            scan_mode = payload_mode

        effective_max_pages = self.max_pages
        if isinstance(job.payload, dict) and "max_pages" in job.payload:
            payload_max = job.payload["max_pages"]
            if (
                not isinstance(payload_max, int)
                or isinstance(payload_max, bool)
                or payload_max < 1
            ):
                raise TaskLiteError(
                    f"max_pages in payload must be a positive int, got {payload_max!r}"
                )
            effective_max_pages = payload_max
        return scan_mode, effective_max_pages

    def _collect_page_entries(
        self,
        items: list[Any] | tuple[Any, ...],
        prefix: str,
        seen_this_run: set[str],
    ) -> tuple[list[tuple[Any, str]], bool]:
        """逐 item 提取 (item, content_id)；返回 (entries, 页完整)。

        item_id 逐 item 隔离——单个坏 item（抛异常/返回空串/非 str）跳过
        （不入任何集合、下次 run 重试），不崩整个扫描（否则该 discovery 链
        永久死）。页完整 = 本页无任何 item_id 失败；失败项无法归位进
        seen_this_run，是 on_missing 差集的不可信因素。

        所有成功提取的条目都进入 seen_this_run，供 full 模式缺失差集使用。
        """
        page_entries: list[tuple[Any, str]] = []
        page_intact = True
        for item in items:
            try:
                cid = self.item_id(item)
            except Exception as e:
                page_intact = False
                logger.error(
                    f"Discovery: item_id raised for an item; "
                    f"skipping (will retry next run): {e}"
                )
                continue
            if not isinstance(cid, str) or not cid:
                page_intact = False
                logger.error(
                    f"Discovery: item_id must return a non-empty str; "
                    f"{cid!r}; skipping (will retry next run)"
                )
                continue
            content_id = encode_content_id(prefix + cid)
            page_entries.append((item, content_id))
            seen_this_run.add(content_id)
        return page_entries, page_intact

    def _fetch_page(
        self, job: DiscoveryJob, ctx: DiscoveryContext, page: int
    ) -> list[Any] | tuple[Any, ...]:
        """拉取一页；类型校验先于判空——""/None/False 等 falsy 非 list 返回值
        不得被静默当空页终止（fail-loud：结构 bug 不伪装页尾）。"""
        items = self.fetch(job, ctx, page)
        if not isinstance(items, (list, tuple)):
            raise TaskLiteError(
                f"fetch must return a list of items, "
                f"got {type(items).__name__}"
            )
        return items

    def _scan_pages(
        self,
        job: DiscoveryJob,
        ctx: DiscoveryContext,
        prefix: str,
        scan_mode: str,
        effective_max_pages: int,
        session: SeenSession,
    ) -> tuple[set[str], set[str], bool]:
        """逐页扫描主循环；返回 (本次扫到的 content_id, 本次新处理成功的 content_id, 是否完整扫描)。

        不变式：on_missing 差集仅在完整扫描（空页终止）时语义成立。
        max_pages 截断与 item_id 部分失败都意味着源上仍有本轮无法归位的
        内容——失败 item 无法入 seen_this_run，差集会把它确定性误报为
        「已删除」。任何不完整因素必须使 completed_full=False（宁可不报，
        不可误报破坏性动作）。
        """
        seen_this_run: set[str] = set()
        newly_seen: set[str] = set()
        completed_full = True
        page = 1
        while True:
            if page > effective_max_pages:
                # 页数硬上限。无法整页命中的持续更新源或 full 模式指定页数
                # 在此停止——已成功处理的 content_id 随父任务成功提交；
                # 下次 run 从第 1 页重扫。
                completed_full = False
                logger.warning(
                    f"Discovery: reached max_pages={effective_max_pages} without "
                    f"full-page hit; stopping (next run rescans from page 1)."
                )
                break
            items = self._fetch_page(job, ctx, page)
            if not items:
                break  # T1a: 空页 → 页尾，终止

            page_entries, page_intact = self._collect_page_entries(
                items, prefix, seen_this_run
            )
            if not page_intact:
                completed_full = False

            # 整页 item_id 全失败 = 源结构异常：终止本轮扫描避免死循环
            # （每页都失败、已见零增长 → max_pages 前先止损），下轮重试。
            # 此早停也是不完整扫描——该页 item 及更深页内容仍在源上（只是
            # item_id 解析失败），差集会把这些内容误报为「已删除」。
            if not page_entries:
                logger.error(
                    f"Discovery: page {page} had {len(items)} items "
                    f"but ALL item_id failed; stopping (will retry next run)."
                )
                break

            page_cids = [content_id for _, content_id in page_entries]
            already_seen = newly_seen.intersection(page_cids)
            unchecked = [cid for cid in page_cids if cid not in already_seen]
            if unchecked:
                already_seen |= session.contains_many(unchecked)

            # 单页「部分命中」不算终止——整页命中才说明本页及以后全是旧内容。
            # scan_mode="full" 跳过整页命中 break——一路扫到空页或 max_pages
            # （全量成本只在 fetch，已见内容仍逐条跳过）。
            page_all_seen = all(cid in already_seen for cid in page_cids)
            if page_all_seen and scan_mode != "full":
                break  # 整页命中 → 终止（增量模式）

            self._process_page_entries(
                job, ctx, page_entries, page_all_seen, already_seen, newly_seen
            )
            page += 1
        return seen_this_run, newly_seen, completed_full

    def _process_page_entries(
        self,
        job: DiscoveryJob,
        ctx: DiscoveryContext,
        page_entries: list[tuple[Any, str]],
        page_all_seen: bool,
        already_seen: set[str],
        newly_seen: set[str],
    ) -> None:
        """处理本页新 item（process_item 逐 item 隔离——单个坏 item 不崩
        整轮扫描；跳过不入任何集合，下次 run 重试。达失败档案阈值由 process
        子任务的任务层重试/失败档案吸收，本层不计数）。整页已见时复用
        page_all_seen 短路；同页重复 id 在首次成功处理后由 newly_seen 吸收。
        """
        for item, content_id in page_entries:
            if page_all_seen or content_id in already_seen or content_id in newly_seen:
                continue
            try:
                self.process_item(job, ctx, item, content_id)
                newly_seen.add(content_id)
            except Exception as e:
                logger.error(
                    f"Discovery: process_item failed for content "
                    f"{content_id!r}; skipping, will retry next run: {e}"
                )

    def _report_missing(
        self,
        job: DiscoveryJob,
        ctx: DiscoveryContext,
        session: SeenSession,
        seen_this_run: set[str],
        on_missing: Callable[[DiscoveryJob, DiscoveryContext, list[str]], None],
    ) -> None:
        """full 模式差集报告：「已见但本次未扫到」= 源站删除检测。"""
        try:
            known = set(session.iter_seen())
            missing = sorted(known - seen_this_run)
            if missing:
                logger.warning(
                    f"Discovery full scan: {len(missing)} previously-seen "
                    f"content(s) not found this run (deleted on source?)."
                )
                on_missing(job, ctx, missing)
        except Exception as e:
            logger.error(f"Discovery: on_missing callback failed: {e}")

    def __call__(self, job: DiscoveryJob, ctx: DiscoveryContext) -> TaskResult:
        prefix = self._resolve_prefix(job)
        scan_mode, effective_max_pages = self._resolve_scan_options(job)
        with self.seen_index.open(
            ctx=ctx,
            discovery_task_type=self.discovery_task_type,
            process_task_type=self.process_task_type,
            prefix=prefix,
        ) as session:
            seen_this_run, newly_seen, completed_full = self._scan_pages(
                job, ctx, prefix, scan_mode, effective_max_pages, session
            )
            if newly_seen:
                session.record_many(newly_seen)
            if scan_mode == "full" and self.on_missing is not None and completed_full:
                self._report_missing(job, ctx, session, seen_this_run, self.on_missing)
        # 崩溃（fetch 抛异常）即整轮重扫；派生子任务与游标更新只在父成功时原子发布。
        return TaskResult.success()


def register_discovery(
    host: DiscoveryHost,
    task_type: str,
    /,
    *,
    fetch: Callable[[DiscoveryJob, DiscoveryContext, int], list[Any]],
    item_id: Callable[[Any], str],
    process_item: Callable[[DiscoveryJob, DiscoveryContext, Any, str], None],
    process_task_type: str,
    group_key: Callable[[dict[str, Any]], str] | None = None,
    resources: dict[str, float] | None = None,
    max_pages: int = 1000,
    trigger: str = "always",
    scan_mode: Literal["incremental", "full"] = "incremental",
    on_missing: Callable[[DiscoveryJob, DiscoveryContext, list[str]], None] | None = None,
    state_path: str | Path | None = None,
    seen_index: SeenIndex | None = None,
) -> None:
    """注册纯任务模型增量发现 handler（per REQUIREMENTS CONTRACT）。

    按 REQUIREMENTS CONTRACT（T/S/V 条款）实现。已见集合由 ``SeenIndex`` 承载：
    - 传入 ``state_path``（SQLite 管线推荐）：自动使用 ``ArchiveSeenIndex``，
      通过核心公开只读 ``StateSnapshot`` 按 ``process_task_type`` 推导已见集合；
    - 传入 ``seen_index``：使用自定义可 pickle 的 ``SeenIndex`` 实现；
    - 均不传入：默认使用 ``CursorSeenIndex`` 经公开游标持久化。

    Args:
        host: 实现 ``DiscoveryHost`` 协议的宿主（框架默认适配 = TaskLite；
            任何实现 register_task 并接纳 trigger 规格的对象
            亦可——本函数不依赖框架具体类型）。
        task_type: 发现任务的 task_type（handler 名）。
        fetch: ``(job, ctx, page) -> list[item]``。每次扫描从 page=1
            开始；返回空列表表示页尾（T1a）。
        item_id: ``(item) -> content_id: str``。内容项全局唯一 id（不要求
            单调递增）。返回非空 str，否则该 item 被隔离跳过。
        process_item: ``(job, ctx, item, content_id) -> None``。对每个
            新 item 的处理逻辑（通常 spawn 一个子任务）。content_id 已经
            单射转义编码（不含 "::"、长度受限），可直接用作 ``Job.job_id``；
            spawn 的 task_type 必须是 ``process_task_type``。
        process_task_type: process 子任务的 task_type。在 ``ArchiveSeenIndex`` 下
            决定推导已见集合的目标任务类型；在 ``CursorSeenIndex`` 下与
            ``task_type``、分组共同确定独立 seen 游标范围。
        group_key: 可选。``(payload) -> str``，作 job_id 命名空间前缀，
            同时隔离不同组的已见归属与缺失报告。若多个独立分组复用同一发现
            handler 并在 ``full`` 模式启用 ``on_missing``，必须提供非空 ``group_key``。
        resources: 发现任务自身的默认资源需求。
        max_pages: 单次扫描页数硬上限（活性保障条款，默认 1000）。
        trigger: discovery job 的默认跨会话重跑策略（默认 ``"always"``）
            ——enqueue 该 task_type 的 job 时自动注入（用户显式指定非默认
            策略则尊重）。发现任务用固定 uid 每会话重扫，无需时间戳后缀。
        scan_mode: 扫描模式：``"incremental"``（默认，整页命中终止）/
            ``"full"``（跳过整页命中，一路扫到空页或 max_pages——全量
            成本只在 fetch，已见内容仍逐条跳过不重复 spawn）。
        on_missing: 可选回调（仅 full 模式有意义）。
            ``(job, ctx, missing_content_ids) -> None``——扫描结束后把
            「已见但本次未扫到」的 content_id 差集交给业务（= 源端删除/
            缺失检测；增量模式原理上给不出该信息）。多分组场景必须配合
            ``group_key`` 使用。必须模块级可 pickle。
        state_path: 可选 SQLite 状态库路径（与 ``seen_index`` 互斥）。提供时
            自动构造 ``ArchiveSeenIndex(state_path, process_task_type=process_task_type)``，
            消除游标写放大、IPC 广播放大以及与 ``TaskLite.edit()`` 的双源割裂。
        seen_index: 可选自定义 ``SeenIndex`` 实例（与 ``state_path`` 互斥），
            必须可 pickle。

    回调与 ``seen_index`` 必须为模块级可 pickle 对象（spawn 进程隔离约束，与普通
    handler 一致——lambda/闭包在子进程 import 时失败）。
    """
    validate_task_type(task_type)
    try:
        validate_task_type(process_task_type)
    except TaskLiteError as exc:
        raise TaskLiteError(str(exc).replace("task_type", "process_task_type", 1)) from exc
    for name, fn in (
        ("fetch", fetch),
        ("item_id", item_id),
        ("process_item", process_item),
    ):
        if not callable(fn):
            raise TaskLiteError(f"{name} must be callable, got {type(fn).__name__}")
    if group_key is not None and not callable(group_key):
        raise TaskLiteError(
            f"group_key must be callable or None, "
            f"got {type(group_key).__name__}"
        )
    # 代码级强制：discovery 回调必须模块级可 pickle，否则 spawn 子进程
    # 必然失败——把文档约定变成注册期 fail-loud。
    picklable_checks: tuple[tuple[str, Callable[..., Any] | None], ...] = (
        ("fetch", fetch),
        ("item_id", item_id),
        ("process_item", process_item),
        ("group_key", group_key),
        ("on_missing", on_missing),
    )
    for check_name, check_fn in picklable_checks:
        if check_fn is None:
            continue
        try:
            pickle.dumps(check_fn)
        except Exception as e:
            raise TaskLiteError(
                f"{check_name} must be a module-level picklable function for "
                f"spawn subprocess propagation, got {check_fn!r}: {e}"
            ) from e
    if not isinstance(max_pages, int) or isinstance(max_pages, bool) or max_pages < 1:
        raise TaskLiteError(f"max_pages must be a positive int, got {max_pages!r}")
    validate_trigger(trigger)

    resolved_seen_index = _resolve_seen_index(
        process_task_type=process_task_type,
        state_path=state_path,
        seen_index=seen_index,
    )
    try:
        pickle.dumps(resolved_seen_index)
    except Exception as e:
        raise TaskLiteError(
            f"seen_index must be picklable for spawn subprocess propagation, "
            f"got {resolved_seen_index!r}: {e}"
        ) from e

    handler = DiscoveryHandler(
        fetch=fetch,
        item_id=item_id,
        process_item=process_item,
        process_task_type=process_task_type,
        group_key=group_key,
        max_pages=max_pages,
        scan_mode=scan_mode,
        on_missing=on_missing,
        discovery_task_type=task_type,
        seen_index=resolved_seen_index,
    )
    # 框架无关适配：只调用宿主公开注册协议，不触碰私有字段或内部注册表。
    host.register_task(
        Task(
            task_type,
            handler,
            resources=resources,
            trigger=trigger,
        )
    )


__all__ = [
    "ArchiveSeenIndex",
    "CursorSeenIndex",
    "DiscoveryContext",
    "DiscoveryHandler",
    "DiscoveryHost",
    "DiscoveryJob",
    "SeenIndex",
    "SeenSession",
    "encode_content_id",
    "register_discovery",
]
