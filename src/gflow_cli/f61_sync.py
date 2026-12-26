"""独立的素材同步与可逆清单。所有云端写入都在本地意图提交之后。"""

from __future__ import annotations

import asyncio
import json
import re
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol
from uuid import uuid4

from gflow_cli.f61_assets import Index, Target


@dataclass(frozen=True)
class Entry:
    item: str
    media: str
    name: str
    trash: bool = False
    upload: bool = True
    selectable: bool = True
    folder: str = ""
    lineage: tuple[tuple[str, str], ...] = ()


class Cloud(Protocol):
    @property
    def target(self) -> Target: ...
    async def listing(self) -> dict[str, Entry]: ...
    async def upload(self, path: Path, *, check: Callable[[], None]) -> str: ...
    async def move(self, entry: Entry, trash: bool, *, check: Callable[[], None]) -> None: ...
    async def archive(
        self, entry: Entry, lineage: tuple[tuple[str, str], ...], *, check: Callable[[], None]
    ) -> None: ...


def _check(row: sqlite3.Row, e: Entry) -> None:
    if not e.upload or (e.item, e.media) != (row["item"], row["media"]):
        raise ValueError("云端条目与媒体冲突")


def _digest(body: str) -> str:
    return sha256(body.encode()).hexdigest()


def _verify_upload(filename: str, e: Entry) -> None:
    # 客户端可能在随机文件名后再加八位标识。只在首次绑定时校验。
    path = Path(filename)
    pattern = rf"{re.escape(path.stem)}(?:-[0-9a-f]{{8}})?{re.escape(path.suffix)}"
    if not re.fullmatch(pattern, e.name):
        raise ValueError("上传条目与本次文件不符，请对账")


class Sync:
    def __init__(self, index: Index, cloud: Cloud):
        self.index = index
        self.db = index.db
        self.cloud = cloud
        self.t = cloud.target

    def _require(self, plan: str = "") -> None:
        if self.cloud.target != self.t:
            raise ValueError("同步目标已变化")
        self.index.require(self.t, plan=plan)

    def _pending(self, h: str) -> sqlite3.Row | None:
        return self.db.execute(
            """SELECT * FROM asset_history WHERE account=? AND project=?
        AND hash=? AND status='pending'""",
            (*self.t, h),
        ).fetchone()

    def _begin(self, h: str, action: str, detail: str, e: Entry | None = None) -> int:
        cur = self.db.execute(
            """INSERT INTO asset_history(account,project,hash,action,item,media,detail,status)
         VALUES(?,?,?,?,?,?,?,'pending')""",
            (*self.t, h, action, e.item if e else None, e.media if e else None, detail),
        )
        if e and action in ("migrate", "trash"):
            self.db.execute(
                "INSERT OR REPLACE INTO locations VALUES(?,?,?,?,'saved')",
                (*self.t, e.media, json.dumps(e.lineage)),
            )
        assert cur.lastrowid
        return cur.lastrowid

    def _finish(self, row: sqlite3.Row, e: Entry) -> None:
        with self.db:
            if not self.db.execute(
                """UPDATE asset_history SET status='done',item=?
             WHERE id=? AND status='pending'""",
                (e.item, row["id"]),
            ).rowcount:
                raise ValueError("操作已被其他进程处理，请对账")
            h = row["hash"]
            if row["action"] == "upload":
                _verify_upload(row["detail"], e)
                self.index.track(self.t, h, e.item, e.media, e.name, "upload")
            else:
                state = {"migrate": "retired", "trash": "trash", "restore": "ready"}[row["action"]]
                if state == "ready":
                    self.db.execute(
                        "UPDATE locations SET status='filed' "
                        "WHERE account=? AND project=? AND media=?",
                        (*self.t, e.media),
                    )
                self.db.execute(
                    """UPDATE cloud_assets SET state=?,active=0
                WHERE account=? AND project=? AND media=?""",
                    (state, *self.t, e.media),
                )

    def _write_guard(self, h: str, oid: int, media: str = "", plan: str = "") -> Callable[[], None]:
        allowed = self.index.write_check(self.t, h, media=media, plan=plan)

        def check() -> None:
            op = self._pending(h)
            if not op or op["id"] != oid:
                raise ValueError("写入意图变化，请对账")
            if op["action"] == "migrate":
                # 身份核验期间本地原图可能已变动，迁移前须再次确认可重建。
                self.index.source(h)
            self._require(plan)
            allowed()
            if plan:
                phase = "undoing" if op["action"] == "restore" else "moving"
                if not self.db.execute(
                    "SELECT 1 FROM plans WHERE digest=? AND status=?", (plan, phase)
                ).fetchone():
                    raise ValueError("清单状态变化")
                if (
                    phase == "moving"
                    and self.db.execute(
                        """SELECT 1 FROM uses WHERE account=? AND project=? AND media=?
                    AND status!='done'""",
                        (*self.t, media),
                    ).fetchone()
                ):
                    raise ValueError("素材仍有依赖")

        return check

    async def _settle(
        self, h: str, rows: dict[str, Entry] | None = None, *, plan: str = ""
    ) -> dict[str, Entry]:
        op = self._pending(h)
        if op is None or not op["media"]:
            raise ValueError("上传回执不明，需凭原记录对账")
        trash = op["action"] in ("trash", "migrate")
        for i in range(5):
            if i:
                await asyncio.sleep(0.5 * i)
            if not rows or i:
                rows = await self.cloud.listing()
            e = rows.get(op["media"])
            if e:
                if op["item"]:
                    _check(op, e)
                if e.upload and e.trash == trash and (trash or e.selectable):
                    if op["action"] == "restore":
                        e, rows = await self._reposition(op, e, rows, plan)
                    self._finish(op, e)
                    return rows
        raise ValueError("项目状态尚未确认，请对账")

    def _choose(self, h: str, rows: dict[str, Entry]) -> tuple[Entry | None, Entry | None]:
        ready = restore = None
        for r in self.index.copies(self.t):
            if r["hash"] != h:
                continue
            e = rows.get(r["media"])
            if not e:
                continue
            _check(r, e)
            state = r["state"]
            if e.trash:
                if state == "trash" and not r["protected"]:
                    restore = restore or e
            elif state == "retired":
                raise ValueError("迁移副本状态冲突")
            elif e.selectable:
                ready = ready or e
            else:
                raise ValueError("素材尚不可选")
        return ready, restore

    async def inventory(self) -> dict[str, str]:
        hashes = self.index.jobs(self.t)
        if not hashes:
            return {}
        self._require()
        rows = await self.cloud.listing()
        result: dict[str, str] = {}
        for h in hashes:
            try:
                ready, restore = self._choose(h, rows)
                result[h] = "ready" if ready else "restore" if restore else "missing"
                if self._pending(h):
                    result[h] = "pending"
            except ValueError:
                result[h] = "conflict"
        return result

    async def run(
        self, *, uploads: int = 0, only: set[str] | None = None, restore: bool = False
    ) -> dict[str, Entry]:
        if type(uploads) is not int or uploads < 0 or type(restore) is not bool:
            raise ValueError("上传上限无效")
        hashes = set(self.index.jobs(self.t))
        if only is not None:
            if not only <= hashes:
                raise ValueError("素材尚未分配或版本过期")
            hashes = only
        if not hashes:
            return {}
        self._require()
        rows = await self.cloud.listing()
        out: dict[str, Entry] = {}
        for h in sorted(hashes):
            try:
                ready, rows, uploads = await self._ensure(h, rows, uploads, restore)
                with self.db:
                    self._require()
                    if h not in self.index.jobs(self.t):
                        raise ValueError("分配或版本已变化")
                    self.index.select(self.t, h, ready.media)
                    self.db.execute(
                        """UPDATE cloud_assets SET name=?
                    WHERE account=? AND project=? AND media=?""",
                        (ready.name, *self.t, ready.media),
                    )
                    self.db.execute(
                        """UPDATE sync_jobs SET status='ready',error=NULL
                    WHERE account=? AND project=? AND hash=?""",
                        (*self.t, h),
                    )
                out[h] = ready
            except Exception as exc:
                with self.db:
                    self.db.execute(
                        """UPDATE sync_jobs SET error=?,status=? WHERE account=? AND
                    project=? AND hash=? AND status!='obsolete'""",
                        (
                            type(exc).__name__,
                            "pending" if self._pending(h) else "blocked",
                            *self.t,
                            h,
                        ),
                    )
                raise
        return out

    async def _write(
        self, h: str, old: Entry | None, known: list[str], existing: set[str]
    ) -> dict[str, Entry]:
        ref = self.index.source(h)
        data = ref.read()
        name = uuid4().hex + ref.path.suffix
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / name
            if not old:
                path.write_bytes(data)
            with self.db:
                self.db.execute(
                    """UPDATE sync_jobs SET attempts=attempts+1 WHERE account=?
                AND project=? AND hash=?""",
                    (*self.t, h),
                )
                self._require()
                if h not in self.index.jobs(self.t):
                    raise ValueError("分配或版本已变化")
                if known != [r["media"] for r in self.index.copies(self.t) if r["hash"] == h]:
                    raise ValueError("已有其他上传，先对账")
                self.index.select(self.t, h, None)
                oid = self._begin(h, "restore" if old else "upload", name, old)
                check = self._write_guard(h, oid, old.media if old else "")
            if old:
                await self.cloud.move(old, False, check=check)
            else:
                media = await self.cloud.upload(path, check=check)
                if not media or media in existing:
                    raise ValueError("上传回执缺失或指向已有媒体，请对账")
                with self.db:
                    self.db.execute("UPDATE asset_history SET media=? WHERE id=?", (media, oid))
        return await self._settle(h)

    def _reason(self, r: sqlite3.Row, e: Entry | None) -> str:
        if not e:
            return "missing"
        _check(r, e)
        if (
            r["source"] not in ("upload", "receipt")
            or r["protected"]
            or (e.folder and not e.lineage)
        ):
            return "protected"
        if self._pending(r["hash"]):
            return "pending"
        if self.db.execute(
            """SELECT 1 FROM uses WHERE account=? AND project=? AND media=?
        AND status!='done'""",
            (*self.t, e.media),
        ).fetchone():
            return "dependent"
        if e.trash or not e.selectable or r["state"] != "ready":
            return "unavailable"
        return ""

    def _snapshot(self, rows: dict[str, Entry], scope: list[str] | None) -> dict[str, Any]:
        records = self.index.copies(self.t)
        keep: dict[str, str] = {}
        move: list[str] = []
        exclude = {m: "unknown" if e.upload else "result" for m, e in rows.items()}
        for r in records:
            h, m = r["hash"], r["media"]
            e = rows.get(m)
            reason = self._reason(r, e)
            if scope is None:
                if e and not e.trash and e.selectable and r["state"] == "ready":
                    keep.setdefault(h, m)
                if keep.get(h) == m:
                    reason = reason or "keeper"
            elif m not in scope:
                reason = "outside"
            elif not reason:
                self.index.source(h)
            if reason:
                exclude[m] = reason
            else:
                exclude.pop(m, None)
                move.append(m)
        uses = [
            dict(r)
            for r in self.db.execute(
                """SELECT * FROM uses WHERE account=? AND project=?
         ORDER BY task,slot""",
                self.t,
            )
        ]
        return dict(
            target=list(self.t),
            scope=scope,
            move=move,
            keep=keep,
            exclude=exclude,
            folders={m: [list(v) for v in rows[m].lineage] for m in move},
            before=[dict(r) for r in records],
            uses=uses,
        )

    async def preview(self, *, migrate: list[str] | None = None) -> dict[str, Any]:
        self._require()
        snap = self._snapshot(await self.cloud.listing(), migrate)
        body = json.dumps(snap, sort_keys=True)
        key = _digest(body)
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO plans VALUES(?,?,?,?,'preview')", (key, *self.t, body)
            )
        return dict(**snap, digest=key)

    def rollback_preview(self, digest: str) -> dict[str, Any]:
        self._require(digest)
        stored = self.db.execute(
            "SELECT body FROM plans WHERE digest=? AND account=? AND project=?", (digest, *self.t)
        ).fetchone()
        if not stored or _digest(stored[0]) != digest:
            raise ValueError("原始清单缺失")
        moves = self.db.execute(
            """SELECT id,media,status FROM asset_history WHERE account=?
            AND project=? AND detail=? AND action IN ('trash','migrate') ORDER BY id""",
            (*self.t, digest),
        ).fetchall()
        if any(r["status"] != "done" for r in moves):
            raise ValueError("回收状态未确认，先核对")
        # 同一编号可能已按需恢复并再次迁移。只允许撤销本清单仍拥有的回收。
        for move in moves:
            if self.db.execute(
                """SELECT 1 FROM asset_history WHERE account=? AND project=? AND media=?
                AND id>? AND action IN ('restore','trash','migrate')
                AND NOT (action='restore' AND detail=?)""",
                (*self.t, move["media"], move["id"], digest),
            ).fetchone():
                raise ValueError("回退清单已失效，请核对后续操作")
        body = dict(original=digest, restore=[r["media"] for r in moves], target=list(self.t))
        return dict(**body, digest=_digest(json.dumps(body, sort_keys=True)))

    async def apply(self, digest: str, *, undo: str | None = None) -> None:
        if undo is not None and undo != self.rollback_preview(digest)["digest"]:
            raise ValueError("回退确认清单不符")
        await self._execute(digest, undo)

    async def _execute(self, digest: str, confirmation: str | None) -> None:
        undo = confirmation is not None
        self._require(digest)
        p = self.db.execute(
            "SELECT * FROM plans WHERE digest=? AND account=? AND project=?", (digest, *self.t)
        ).fetchone()
        if not p or _digest(p["body"]) != digest:
            raise ValueError("确认清单不符")
        plan = json.loads(p["body"])
        phase = "undoing" if undo else "moving"
        end = "undone" if undo else "done"
        if p["status"] == end:
            return
        if p["status"] not in (("moving", "done", "undoing") if undo else ("preview", "moving")):
            raise ValueError("清单已失效")
        rows = await self.cloud.listing()
        if p["status"] == "preview" and plan != self._snapshot(rows, plan["scope"]):
            raise ValueError("清单已变化")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self._require(digest)
            if undo and confirmation != self.rollback_preview(digest)["digest"]:
                raise ValueError("回退清单已变化")
            if not self.db.execute(
                "UPDATE plans SET status=? WHERE digest=? AND status=?",
                (phase, digest, p["status"]),
            ).rowcount:
                raise ValueError("清单状态变化")
        for m in plan["move"]:
            await self._apply_one(digest, plan, m, undo)
        rows = await self.cloud.listing()
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self._require(digest)
            if not self.db.execute(
                "UPDATE plans SET status=? WHERE digest=? AND status=?", (end, digest, phase)
            ).rowcount:
                raise ValueError("清单状态变化")
            for h in {r["hash"] for r in plan["before"]}:
                ready, _ = self._choose(h, rows)
                self.index.select(self.t, h, ready.media if ready else None)

    async def _reposition(
        self, op: sqlite3.Row, e: Entry, rows: dict[str, Entry], plan: str
    ) -> tuple[Entry, dict[str, Entry]]:
        loc = self.db.execute(
            "SELECT lineage,status FROM locations WHERE account=? AND project=? AND media=?",
            (*self.t, e.media),
        ).fetchone()
        if loc and loc[0] != "[]":
            original = tuple((s[0], s[1]) for s in json.loads(loc[0]))
            if e.lineage != original:
                if loc[1] != "saved":
                    raise ValueError("补归档待核对")
                with self.db:
                    self.db.execute(
                        "UPDATE locations SET status='pending' "
                        "WHERE account=? AND project=? AND media=?",
                        (*self.t, e.media),
                    )
                check = self._write_guard(op["hash"], op["id"], e.media, plan)
                await self.cloud.archive(e, original, check=check)
                rows = await self.cloud.listing()
                e = rows[op["media"]]
                _check(op, e)
                if e.trash or e.lineage != original:
                    raise ValueError("补归档待核对")
        return e, rows

    async def _ensure(
        self, h: str, rows: dict[str, Entry], uploads: int, restore: bool
    ) -> tuple[Entry, dict[str, Entry], int]:
        if self._pending(h):
            rows = await self._settle(h, rows)
        ready, old = self._choose(h, rows)
        if ready is None:
            known = [r["media"] for r in self.index.copies(self.t) if r["hash"] == h]
            if known:
                rows = await self.cloud.listing()
                ready, old = self._choose(h, rows)
                if ready:
                    return ready, rows, uploads
                with self.db:
                    self.db.execute("BEGIN IMMEDIATE")
                    if known != [r["media"] for r in self.index.copies(self.t) if r["hash"] == h]:
                        raise ValueError("映射已变化，请对账")
                    self.index.select(self.t, h, None)
                    known = sorted(known)
            if old and not restore:
                raise ValueError("需要授权恢复")
            if not old and not uploads:
                raise ValueError("缺少上传授权")
            rows = await self._write(h, old, known, set(rows))
            if not old:
                uploads -= 1
            ready, _ = self._choose(h, rows)
        if not ready:
            raise ValueError("未找到可用副本")
        return ready, rows, uploads

    async def _apply_one(self, digest: str, plan: dict[str, Any], m: str, undo: bool) -> None:
        before = next(r for r in plan["before"] if r["media"] == m)
        h = before["hash"]
        rows = await self.cloud.listing()
        pending = self._pending(h)
        if pending:
            if pending["detail"] != digest:
                raise ValueError("存在其他未决操作")
            rows = await self._settle(h, rows, plan=digest)
        actions = {
            r[0]
            for r in self.db.execute(
                """SELECT action FROM asset_history
         WHERE detail=? AND media=? AND status='done'""",
                (digest, m),
            )
        }
        if (undo and ("restore" in actions or not actions)) or (not undo and actions):
            return
        e = rows.get(m)
        if not e:
            raise ValueError("清单条目缺失")
        action = "restore" if undo else "trash" if plan["scope"] is None else "migrate"
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self._require(digest)
            phase = "undoing" if undo else "moving"
            if not self.db.execute(
                "SELECT 1 FROM plans WHERE digest=? AND status=?", (digest, phase)
            ).fetchone():
                raise ValueError("清单状态变化")
            r = next(r for r in self.index.copies(self.t) if r["media"] == m)
            _check(r, e)
            if r["hash"] != h or r["item"] != before["item"] or r["protected"] or e.trash != undo:
                raise ValueError("条目变化")
            if not undo:
                self._validate_move(plan, r, e, rows, action)
            oid = self._begin(h, action, digest, e)
            check = self._write_guard(h, oid, m, digest)
        await self.cloud.move(e, not undo, check=check)
        await self._settle(h, plan=digest)

    def _validate_move(
        self, plan: dict[str, Any], r: sqlite3.Row, e: Entry, rows: dict[str, Entry], action: str
    ) -> None:
        h, m = r["hash"], e.media
        if plan["folders"][m] != [list(v) for v in e.lineage] or self._reason(r, e):
            raise ValueError("已受保护")
        if action == "migrate":
            self.index.source(h)
        else:
            keep = rows.get(plan["keep"][h])
            if not keep or keep.trash or not keep.selectable:
                raise ValueError("保留副本不可用")
            _check(
                next(x for x in self.index.copies(self.t) if x["media"] == keep.media),
                keep,
            )
