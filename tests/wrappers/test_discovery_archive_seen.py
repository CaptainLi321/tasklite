"""Discovery 档案推导式已见索引（ArchiveSeenIndex / SeenIndex）回归测试。"""
from __future__ import annotations

import json
import pickle
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from tasklite import (
    Job,
    SQLiteBackend,
    StateSnapshot,
    Task,
    TaskLite,
    TaskLiteError,
    TaskResult,
    make_job_uid,
)
from tasklite.selection import Exclude
from tasklite.testing import cursor_updates, fake_ctx, in_process_workers
import tasklite.wrappers.discovery as discovery_mod
from tasklite.wrappers.discovery import (
    ArchiveSeenIndex,
    CursorSeenIndex,
    DiscoveryContext,
    DiscoveryHandler,
    SeenIndex,
    SeenSession,
    encode_content_id,
    register_discovery,
)


# ── 模块级可 pickle 回调（供真实 spawn 与进程内端到端测试共用）────────────────


def _payload_fetch(job: Any, ctx: Any, page: int) -> list[dict[str, Any]]:
    log_path = job.payload.get("page_log")
    if log_path:
        with Path(log_path).open("a", encoding="utf-8") as handle:
            handle.write(f"{page}\n")
    if job.payload.get("fail_on_page") == page:
        raise AssertionError(f"unexpected fetch of page {page}")
    if job.payload.get("crash_on_page") == page:
        raise RuntimeError(f"simulated fetch failure on page {page}")
    pages: list[list[dict[str, Any]]] = job.payload.get("pages", [])
    if page <= len(pages):
        return list(pages[page - 1])
    return []


def _item_id(item: dict[str, Any]) -> str:
    return str(item["id"])


def _spawn_process(job: Any, ctx: Any, item: dict[str, Any], content_id: str) -> None:
    ctx.spawn(Job("process", content_id, payload={"item": item}))


def _process_ok(job: Any, ctx: Any) -> TaskResult:
    return TaskResult.success(metadata={"id": job.job_id})


def _group_from_payload(payload: dict[str, Any]) -> str:
    return str(payload["group"])


def _record_missing_to_file(job: Any, ctx: Any, missing: list[str]) -> None:
    out_path = Path(job.payload["missing_out"])
    out_path.write_text(json.dumps(missing), encoding="utf-8")


class _MemoryStaticSeenSession:
    def __init__(self, initial: set[str]) -> None:
        self._items = set(initial)

    def contains_many(self, content_ids: Iterable[str], /) -> set[str]:
        return {cid for cid in content_ids if cid in self._items}

    def record_many(self, content_ids: Iterable[str], /) -> None:
        self._items.update(content_ids)

    def iter_seen(self) -> Iterator[str]:
        return iter(self._items)


class _MemoryStaticSeenIndex:
    """模块级可 pickle 的自定义 SeenIndex 实现，用于验证协议扩展性。"""

    def __init__(self, initial: tuple[str, ...]) -> None:
        self.initial = initial

    @contextmanager
    def open(
        self,
        *,
        ctx: DiscoveryContext,
        discovery_task_type: str,
        process_task_type: str,
        prefix: str,
    ) -> Iterator[SeenSession]:
        del ctx, discovery_task_type, process_task_type, prefix
        yield _MemoryStaticSeenSession(set(self.initial))


class _FakeHost:
    def __init__(self) -> None:
        self.registered: list[Task] = []

    def register_task(self, task: Task, /) -> None:
        self.registered.append(task)


# ── 1. 导出、参数校验与可 pickle 契约 ────────────────────────────────────


class TestSeenIndexSurfaceAndValidation:
    def test_exports_include_seen_index_symbols(self) -> None:
        for symbol in ("SeenIndex", "SeenSession", "ArchiveSeenIndex", "CursorSeenIndex"):
            assert symbol in discovery_mod.__all__
            assert hasattr(discovery_mod, symbol)

    def test_archive_and_cursor_seen_index_picklable_and_equal(self, tmp_path: Path) -> None:
        db_path = tmp_path / "state.db"
        archive_index = ArchiveSeenIndex(db_path, process_task_type="process")
        restored_archive = pickle.loads(pickle.dumps(archive_index))
        assert restored_archive == archive_index
        assert restored_archive.source == db_path.resolve()
        assert restored_archive.process_task_type == "process"

        cursor_index = CursorSeenIndex()
        restored_cursor = pickle.loads(pickle.dumps(cursor_index))
        assert restored_cursor == cursor_index

        handler = DiscoveryHandler(
            fetch=_payload_fetch,
            item_id=_item_id,
            process_item=_spawn_process,
            process_task_type="process",
            state_path=db_path,
        )
        restored_handler = pickle.loads(pickle.dumps(handler))
        assert restored_handler.seen_index == archive_index

    def test_state_path_and_seen_index_validation(self, tmp_path: Path) -> None:
        db_path = tmp_path / "state.db"
        host = _FakeHost()

        # state_path 与 seen_index 互斥
        with pytest.raises(TaskLiteError, match="mutually exclusive"):
            DiscoveryHandler(
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
                seen_index=CursorSeenIndex(),
            )
        with pytest.raises(TaskLiteError, match="mutually exclusive"):
            register_discovery(
                host,
                "discover",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
                seen_index=CursorSeenIndex(),
            )

        # ArchiveSeenIndex 的 process_task_type 不一致时立即报错
        with pytest.raises(TaskLiteError, match="process_task_type"):
            DiscoveryHandler(
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                seen_index=ArchiveSeenIndex(db_path, process_task_type="other"),
            )

        # 非法 source / process_task_type / seen_index
        with pytest.raises(TaskLiteError, match="source"):
            ArchiveSeenIndex(123, process_task_type="process")  # type: ignore[arg-type]
        with pytest.raises(TaskLiteError, match="non-empty path"):
            ArchiveSeenIndex("", process_task_type="process")
        with pytest.raises(TaskLiteError, match="process_task_type"):
            ArchiveSeenIndex(db_path, process_task_type="")
        with pytest.raises(TaskLiteError, match="seen_index"):
            DiscoveryHandler(
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                seen_index=object(),  # type: ignore[arg-type]
            )

        # 注册期校验自定义 seen_index 可 pickle 性
        class _LocalUnpicklableIndex:
            @contextmanager
            def open(self, **kwargs: Any) -> Iterator[SeenSession]:
                del kwargs
                yield _MemoryStaticSeenSession(set())

        with pytest.raises(TaskLiteError, match="picklable"):
            register_discovery(
                host,
                "discover",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                seen_index=_LocalUnpicklableIndex(),
            )

    def test_missing_db_file_behaves_as_empty_seen_set(self, tmp_path: Path) -> None:
        missing_db = tmp_path / "does_not_exist.db"
        handler = DiscoveryHandler(
            fetch=_payload_fetch,
            item_id=_item_id,
            process_item=_spawn_process,
            process_task_type="process",
            state_path=missing_db,
        )
        job = Job("discover", "seed", payload={"pages": [[{"id": "alpha"}]]})
        ctx = fake_ctx(job)
        assert handler(job, ctx) == TaskResult.success()
        assert cursor_updates(ctx) == {}


# ── 2. ArchiveSeenIndex 与真实 SQLiteBackend 端到端语义 ──────────────────


class TestArchiveSeenIndexEndToEnd:
    def test_four_states_early_stop_and_zero_cursor_writes(self, tmp_path: Path) -> None:
        """succeeded / failed / pending 均视为已见，首屏整页命中立即刹车且零游标写入。"""
        db_path = tmp_path / "state.db"
        page_log = tmp_path / "pages.log"

        with TaskLite(SQLiteBackend(db_path), max_workers=2) as pipeline:
            register_discovery(
                pipeline,
                "discover_main",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
            )
            pipeline.register_task(Task("process", _process_ok))

            with pipeline.edit(apply=True) as tx:
                tx.add(Job("process", "item_ok"), status="succeeded")
                tx.add(Job("process", "item_fail"), status="failed")
                tx.add(Job("process", "item_pending"), status="pending")

            pipeline.enqueue(
                Job(
                    "discover_main",
                    "seed",
                    payload={
                        "page_log": str(page_log),
                        "fail_on_page": 2,
                        "pages": [
                            [{"id": "item_ok"}, {"id": "item_fail"}, {"id": "item_pending"}],
                            [{"id": "should_never_fetch"}],
                        ],
                    },
                )
            )
            # 排除 process 执行，确保 pending 项在发现扫描时仍处于排队积压态
            pipeline.run(exclude=Exclude(task_type="process"), install_signals=False)

            assert page_log.read_text(encoding="utf-8").splitlines() == ["1"]
            seen_key = CursorSeenIndex.cursor_key(
                discovery_task_type="discover_main",
                process_task_type="process",
                prefix="",
            )
            assert pipeline.get_cursor(seen_key) is None
            with StateSnapshot.open(pipeline) as snap:
                uids = {row["job_uid"] for row in snap.iter_jobs(task_type="process")}
                assert uids == {
                    "process::item_ok",
                    "process::item_fail",
                    "process::item_pending",
                }

    def test_shared_seen_across_two_discovery_task_types(self, tmp_path: Path) -> None:
        """两个共享同一 process_task_type 的发现入口自动共享已见集合，不重复扫描。"""
        db_path = tmp_path / "state.db"
        log_b = tmp_path / "pages_b.log"

        with TaskLite(SQLiteBackend(db_path), max_workers=2) as pipeline:
            register_discovery(
                pipeline,
                "discover_alpha",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
            )
            register_discovery(
                pipeline,
                "discover_beta",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
            )
            pipeline.register_task(Task("process", _process_ok))

            with in_process_workers(pipeline):
                pipeline.enqueue(
                    Job(
                        "discover_alpha",
                        "run_alpha",
                        payload={"pages": [[{"id": "101"}, {"id": "102"}]]},
                    )
                )
                pipeline.run(install_signals=False)

                # 第二入口遇到同一页内容时应首屏直接整页命中，绝不翻到第 2 页
                pipeline.enqueue(
                    Job(
                        "discover_beta",
                        "run_beta",
                        payload={
                            "page_log": str(log_b),
                            "fail_on_page": 2,
                            "pages": [
                                [{"id": "101"}, {"id": "102"}],
                                [{"id": "old_99"}],
                            ],
                        },
                    )
                )
                pipeline.run(install_signals=False)

            assert log_b.read_text(encoding="utf-8").splitlines() == ["1"]
            for disc_type in ("discover_alpha", "discover_beta"):
                key = CursorSeenIndex.cursor_key(
                    discovery_task_type=disc_type,
                    process_task_type="process",
                    prefix="",
                )
                assert pipeline.get_cursor(key) is None

    def test_edit_remove_immediately_causes_rediscovery(self, tmp_path: Path) -> None:
        """通过原生 pipeline.edit(apply=True) 删除作业后，下次扫描立即重新发现并派生（消除双源割裂）。"""
        db_path = tmp_path / "state.db"

        with TaskLite(SQLiteBackend(db_path), max_workers=2) as pipeline:
            register_discovery(
                pipeline,
                "discover_sync",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
            )
            pipeline.register_task(Task("process", _process_ok))

            pages = [[{"id": "keep_item"}, {"id": "deleted_item"}]]
            with in_process_workers(pipeline):
                pipeline.enqueue(Job("discover_sync", "seed", payload={"pages": pages}))
                pipeline.run(install_signals=False)

            with StateSnapshot.open(pipeline) as snap:
                assert (snap.get_job("process::deleted_item") or {}).get("status") == "succeeded"
                assert len(list(snap.iter_attempts(job_uid="process::deleted_item"))) == 1

            # 运维原生删除该下游作业
            with pipeline.edit(apply=True) as tx:
                tx.remove("process::deleted_item", recursive=False)

            with StateSnapshot.open(pipeline) as snap:
                assert snap.get_job("process::deleted_item") is None

            # 下次发现立即重新发现并执行 deleted_item，同时跳过 keep_item
            with in_process_workers(pipeline):
                pipeline.enqueue(Job("discover_sync", "seed", payload={"pages": pages}))
                pipeline.run(install_signals=False)

            with StateSnapshot.open(pipeline) as snap:
                assert (snap.get_job("process::deleted_item") or {}).get("status") == "succeeded"
                assert len(list(snap.iter_attempts(job_uid="process::deleted_item"))) == 2
                assert len(list(snap.iter_attempts(job_uid="process::keep_item"))) == 1

    def test_full_scan_on_missing_and_group_key_isolation_with_archive(self, tmp_path: Path) -> None:
        """ArchiveSeenIndex 在 scan_mode='full' + on_missing 下按 group_key 严格隔离（含超长分组名）。"""
        db_path = tmp_path / "state.db"
        missing_out = tmp_path / "missing.json"
        long_group_a = "grp_" + ("a" * 160)
        long_group_b = "grp_" + ("b" * 160)

        with TaskLite(SQLiteBackend(db_path), max_workers=2) as pipeline:
            register_discovery(
                pipeline,
                "discover_grouped",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                group_key=_group_from_payload,
                scan_mode="full",
                on_missing=_record_missing_to_file,
                state_path=db_path,
            )
            pipeline.register_task(Task("process", _process_ok))

            with in_process_workers(pipeline):
                # 短分组 A / B + 超长分组 A / B 各自入库
                for group_name, items in (
                    ("alpha", [{"id": "1"}, {"id": "2"}, {"id": "3"}]),
                    ("beta", [{"id": "8"}, {"id": "9"}]),
                    (long_group_a, [{"id": "10"}, {"id": "11"}]),
                    (long_group_b, [{"id": "20"}, {"id": "21"}]),
                ):
                    pipeline.enqueue(
                        Job(
                            "discover_grouped",
                            f"init_{group_name[:12]}",
                            payload={
                                "group": group_name,
                                "missing_out": str(missing_out),
                                "pages": [items],
                            },
                        )
                    )
                pipeline.run(install_signals=False)

                # 短分组 alpha 仅剩 id=1：应只报告 alpha 的 2, 3，不混入 beta 或超长分组
                pipeline.enqueue(
                    Job(
                        "discover_grouped",
                        "check_alpha",
                        payload={
                            "group": "alpha",
                            "missing_out": str(missing_out),
                            "pages": [[{"id": "1"}]],
                        },
                    )
                )
                pipeline.run(install_signals=False)
                expected_alpha_missing = sorted(
                    [
                        encode_content_id("5:alpha2"),
                        encode_content_id("5:alpha3"),
                    ]
                )
                assert json.loads(missing_out.read_text(encoding="utf-8")) == expected_alpha_missing

                # 超长分组 long_group_a 仅剩 id=10：应只报告 long_group_a 的 11，不混入 long_group_b
                pipeline.enqueue(
                    Job(
                        "discover_grouped",
                        "check_long_a",
                        payload={
                            "group": long_group_a,
                            "missing_out": str(missing_out),
                            "pages": [[{"id": "10"}]],
                        },
                    )
                )
                pipeline.run(install_signals=False)
                prefix_long_a = f"{len(long_group_a)}:{long_group_a}"
                expected_long_missing = [encode_content_id(prefix_long_a + "11")]
                assert json.loads(missing_out.read_text(encoding="utf-8")) == expected_long_missing

    def test_snapshot_closed_on_mid_scan_exception_and_custom_seen_index(self, tmp_path: Path) -> None:
        """扫描中途抛异常时只读快照必须立即关闭（不阻碍后续 edit），并验证自定义 SeenIndex。"""
        db_path = tmp_path / "state.db"

        with TaskLite(SQLiteBackend(db_path), max_workers=1) as pipeline:
            register_discovery(
                pipeline,
                "discover_crash",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                state_path=db_path,
            )
            register_discovery(
                pipeline,
                "discover_custom",
                fetch=_payload_fetch,
                item_id=_item_id,
                process_item=_spawn_process,
                process_task_type="process",
                seen_index=_MemoryStaticSeenIndex(("preset_old",)),
            )
            pipeline.register_task(Task("process", _process_ok))

            with in_process_workers(pipeline):
                pipeline.enqueue(
                    Job(
                        "discover_crash",
                        "crash_run",
                        payload={
                            "crash_on_page": 2,
                            "pages": [[{"id": "part_1"}], [{"id": "part_2"}]],
                        },
                    )
                )
                pipeline.run(install_signals=False)

            # 扫描失败后不应残留快照事务或锁，立即可执行 edit 写事务
            with pipeline.edit(apply=True) as tx:
                tx.add(Job("process", "manual_added"), status="succeeded")

            with StateSnapshot.open(pipeline) as snap:
                assert (snap.get_job("discover_crash::crash_run") or {}).get("status") == "failed"
                assert snap.get_job(make_job_uid("process", "part_1")) is None
                assert (snap.get_job("process::manual_added") or {}).get("status") == "succeeded"

            # 验证自定义可 pickle SeenIndex
            with in_process_workers(pipeline):
                pipeline.enqueue(
                    Job(
                        "discover_custom",
                        "custom_run",
                        payload={"pages": [[{"id": "preset_old"}, {"id": "fresh_new"}]]},
                    )
                )
                pipeline.run(install_signals=False)

            with StateSnapshot.open(pipeline) as snap:
                assert snap.get_job("process::preset_old") is None
                assert (snap.get_job("process::fresh_new") or {}).get("status") == "succeeded"
