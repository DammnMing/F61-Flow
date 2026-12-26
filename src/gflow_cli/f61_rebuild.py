"""只处理显式提供的离线索引与快照。没有云端执行入口。"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Generator, Iterable, Mapping, Set
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Never

from gflow_cli.f61_assets import Asset, Index, Target
from gflow_cli.f61_sync import Entry, Sync


@dataclass(frozen=True)
class Scope:
    authorized: frozenset[Target]
    paused_accounts: frozenset[str]
    protected_projects: frozenset[str]

    def active(self) -> dict[str, Target]:
        active: dict[str, Target] = {}
        projects: set[str] = set()
        for t in self.authorized:
            if t.account in self.paused_accounts or t.project in self.protected_projects:
                continue
            if not t.project or t.account in active or t.project in projects:
                raise ValueError("账号与项目必须明确且唯一")
            active[t.account] = t
            projects.add(t.project)
        return active


@contextmanager
def _copy(base: Index | None) -> Generator[Index, None, None]:
    with closing(Index(Path(":memory:"))) as idx:
        if base is not None:
            if base.db.in_transaction:
                raise ValueError("请先完成原索引事务")
            base.db.backup(idx.db)
        yield idx


@contextmanager
def rebuild(
    scope: Scope,
    assets: Iterable[Asset],
    owners: Mapping[tuple[str, str], Set[str]],
    *,
    base: Index | None = None,
) -> Generator[Index, None, None]:
    """在隔离副本应用增量。只有完整成功后才向调用方交付索引。"""
    active = scope.active()
    with _copy(base) as idx:
        with idx.db:
            # configure 每次都会重新规划，不能临时禁用仍在范围内的账号。
            disabled = [
                (r[0],)
                for r in idx.db.execute("SELECT account FROM accounts")
                if r[0] not in active
            ]
            idx.db.executemany("UPDATE accounts SET enabled=0 WHERE account=?", disabled)
        for t in sorted(active.values()):
            idx.configure(t, enabled=True, authorized=True)
        with idx.transaction():
            idx.ingest(assets)
            # 证据和图片可分批到达。未提交新证据的款色沿用既有分配。
            for key, candidates in sorted(owners.items()):
                style, color = key
                if not style.strip() or not color.strip():
                    raise ValueError("归属款色不能为空")
                assigned = idx.db.execute(
                    "SELECT account FROM assignments WHERE style=? AND color=?", key
                ).fetchone()
                previous = assigned[0] if assigned else None
                if assigned and previous is None:
                    continue
                evidence = set(candidates)
                if previous and evidence:
                    evidence.add(previous)
                account = next(iter(evidence)) if len(evidence) == 1 else None
                if account not in active and account != previous:
                    account = None
                if account != previous or assigned is None:
                    idx.assign(style, color, account)
            # 暂停后重新启用时，旧意图仍需对账，不能被重新排为待上传。
            idx.db.execute("""UPDATE sync_jobs SET status='pending' WHERE status='queued'
                AND EXISTS (SELECT 1 FROM asset_history h WHERE h.status='pending' AND
                (h.account,h.project,h.hash)=(sync_jobs.account,sync_jobs.project,sync_jobs.hash))""")
        yield idx


@dataclass(frozen=True)
class _Snapshot:
    target: Target
    rows: dict[str, Entry]

    async def listing(self) -> dict[str, Entry]:
        return self.rows.copy()

    async def upload(self, *args: object, **kwargs: object) -> Never:
        raise RuntimeError("只读快照")

    move = archive = upload


@dataclass(frozen=True)
class Report:
    plan: dict[str, str]
    cleanup: list[str]
    exclude: dict[str, str]
    recovery: dict[str, str]
    issues: dict[str, str]


def _recovery(idx: Index, snap: _Snapshot) -> dict[str, str]:
    result: dict[str, str] = {}
    for r in idx.db.execute(
        """SELECT h.media,h.item,l.lineage FROM asset_history h
        LEFT JOIN locations l USING(account,project,media)
        WHERE h.account=? AND h.project=? AND h.action='restore' AND h.status='pending'""",
        snap.target,
    ):
        m = r["media"]
        e = snap.rows.get(m)
        if e and (not e.upload or e.item != r["item"]):
            result[m] = "conflict"
        elif not e or e.trash or not e.selectable:
            result[m] = "waiting"
        elif r["lineage"] and json.loads(r["lineage"]) != [list(v) for v in e.lineage]:
            result[m] = "refile"
        else:
            result[m] = "observed"
    return result


def _audit(
    idx: Index, snap: _Snapshot, plan: dict[str, str], records: list[sqlite3.Row]
) -> tuple[set[str], dict[str, str]]:
    issues: dict[str, str] = {}
    frozen: set[str] = set()
    filing = {
        r[0]
        for r in idx.db.execute(
            "SELECT media FROM locations WHERE account=? AND project=? "
            "AND status IN ('filing','pending')",
            snap.target,
        )
    }
    for r in records:
        m, h = r["media"], r["hash"]
        e = snap.rows.get(m)
        if not e or not e.upload or e.item != r["item"]:
            issues[m] = "identity"
            frozen.add(h)
            # 交给原预览逻辑按缺失排除，不能让身份冲突掩盖其他条目。
            snap.rows.pop(m, None)
        elif e.trash != (r["state"] in ("trash", "retired")) or (not e.trash and not e.selectable):
            issues[m] = "state"
            frozen.add(h)
        elif m in filing:
            issues[m] = "filing"
            frozen.add(h)
        elif r["source"] not in ("upload", "receipt"):
            issues[m] = "source"
            frozen.add(h)
    for h in set(plan) | {r["hash"] for r in records}:
        try:
            idx.source(h)
        except (OSError, ValueError):
            issues[h] = "local"
            frozen.add(h)
        if h in plan and h in frozen and plan[h] != "pending":
            plan[h] = "conflict"
    # 未决归属只保护历史副本，不阻断其他已授权用途对同一内容的复用。
    frozen.update(
        r[0]
        for r in idx.db.execute("""SELECT DISTINCT hash FROM catalog
        LEFT JOIN assignments USING(style,color) LEFT JOIN accounts USING(account)
        WHERE role!='common' AND (account IS NULL OR enabled IS NOT 1
        OR authorized IS NOT 1)""")
    )
    return frozen, issues


async def inspect_target(
    scope: Scope,
    index: Index,
    target: Target,
    rows: Mapping[str, Entry],
    *,
    migrate: list[str] | None = None,
) -> Report:
    """核对一个完整目标快照。预览仅在内存副本留痕，不返回执行凭据。"""
    if scope.active().get(target.account) != target:
        raise ValueError("目标未授权、受保护或已暂停")
    snap = _Snapshot(target, dict(rows))
    if any(not m or m != e.media or not e.item for m, e in snap.rows.items()) or len(
        {e.item for e in snap.rows.values()}
    ) != len(snap.rows):
        raise ValueError("快照编号不唯一或不匹配")
    with _copy(index) as idx:
        running = idx.db.execute(
            """SELECT digest,status FROM plans WHERE account=? AND project=?
            AND status IN ('moving','undoing')""",
            target,
        ).fetchone()
        if running:
            idx.require(target, plan=running["digest"])
            excluded = dict.fromkeys(snap.rows, str(running["status"]))
            return Report({}, [], excluded, _recovery(idx, snap), {})
        idx.require(target)
        sync = Sync(idx, snap)
        plan = await sync.inventory()
        recovery = _recovery(idx, snap)
        records = idx.copies(target)
        frozen, issues = _audit(idx, snap, plan, records)
        scope_media = None
        if migrate is not None:
            scope_media = [
                r["media"] for r in records if r["media"] in migrate and r["hash"] not in frozen
            ]
        preview = await sync.preview(migrate=scope_media)
        exclude: dict[str, str] = preview["exclude"]
        for r in records:
            if r["hash"] in frozen:
                exclude[r["media"]] = "frozen"
        cleanup = [m for m in preview["move"] if m not in exclude]
        return Report(plan, cleanup, exclude, recovery, issues)
