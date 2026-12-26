"""本机资产目录。入库和计划同步仅写入同一个本地事务。"""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple
from uuid import UUID

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable

    from gflow_cli.f61 import Reference


class Target(NamedTuple):
    account: str
    project: str


@dataclass(frozen=True)
class Asset:
    source: Reference
    role: str
    style: str
    color: str
    version: str
    revision: int


_SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS assets(hash TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS catalog(
 style TEXT,color TEXT,role TEXT,version TEXT,revision INTEGER,
 hash TEXT REFERENCES assets,path TEXT,
 PRIMARY KEY(style,color,role,revision), UNIQUE(style,color,role,version));
CREATE TABLE IF NOT EXISTS accounts(
 account TEXT PRIMARY KEY,project TEXT,enabled INTEGER,authorized INTEGER);
CREATE TABLE IF NOT EXISTS assignments(style TEXT,color TEXT,account TEXT,PRIMARY KEY(style,color));
CREATE TABLE IF NOT EXISTS cloud_assets(
 account TEXT,project TEXT,hash TEXT REFERENCES assets,item TEXT NOT NULL,media TEXT NOT NULL,
 name TEXT,source TEXT,state TEXT,active INTEGER DEFAULT 0,protected INTEGER DEFAULT 0,
 last_used INTEGER, PRIMARY KEY(account,project,media), UNIQUE(account,project,item),
 CHECK(active=0 OR state='ready'));
CREATE UNIQUE INDEX IF NOT EXISTS current_asset
ON cloud_assets(account,project,hash) WHERE active=1;
CREATE TABLE IF NOT EXISTS sync_jobs(
 account TEXT,project TEXT,hash TEXT REFERENCES assets,version TEXT,status TEXT,
 attempts INTEGER DEFAULT 0,error TEXT,PRIMARY KEY(account,project,hash));
CREATE TABLE IF NOT EXISTS asset_history(
 id INTEGER PRIMARY KEY,account TEXT,project TEXT,hash TEXT,action TEXT,
 item TEXT,media TEXT,detail TEXT,status TEXT,stamp INTEGER DEFAULT(unixepoch()));
CREATE UNIQUE INDEX IF NOT EXISTS pending ON asset_history(account,project,hash)
 WHERE status='pending';
CREATE TABLE IF NOT EXISTS tasks(
 account TEXT,project TEXT,task TEXT COLLATE NOCASE,intent TEXT,status TEXT,
 PRIMARY KEY(account,project,task));
CREATE TABLE IF NOT EXISTS uses(
 account TEXT,project TEXT,task TEXT,slot INTEGER,media TEXT,status TEXT,
 PRIMARY KEY(account,project,task,slot),
 FOREIGN KEY(account,project,media) REFERENCES cloud_assets(account,project,media));
CREATE TABLE IF NOT EXISTS results(
 account TEXT,project TEXT,task TEXT,style TEXT,color TEXT,version TEXT,
 media TEXT,workflow TEXT,receipt TEXT,review TEXT,
 PRIMARY KEY(account,project,task), UNIQUE(account,project,media));
CREATE TABLE IF NOT EXISTS collections(
 account TEXT,project TEXT,parent TEXT,name TEXT,node TEXT,
 PRIMARY KEY(account,project,parent,name),UNIQUE(account,project,node));
CREATE TABLE IF NOT EXISTS locations(
 account TEXT,project TEXT,media TEXT,lineage TEXT,status TEXT,
 PRIMARY KEY(account,project,media));
CREATE TABLE IF NOT EXISTS plans(
 digest TEXT PRIMARY KEY,account TEXT,project TEXT,body TEXT,status TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS running ON plans(account,project)
 WHERE status IN ('moving','undoing');
CREATE VIEW IF NOT EXISTS current_files AS SELECT c.* FROM catalog c WHERE NOT EXISTS(
 SELECT 1 FROM catalog n WHERE (n.style,n.color,n.role)=(c.style,c.color,c.role)
 AND n.revision>c.revision);
CREATE VIEW IF NOT EXISTS wanted AS
 SELECT a.account,a.project,c.* FROM current_files c JOIN accounts a
 LEFT JOIN assignments d USING(style,color)
 WHERE a.enabled AND a.authorized AND a.project!=''
 AND (c.role='common' OR a.account=d.account);
"""


class Index:
    def __init__(self, path: Path):
        self.db = sqlite3.connect(path, isolation_level="IMMEDIATE")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(_SCHEMA)

    def close(self) -> None:
        self.db.close()

    @contextmanager
    def transaction(self) -> Generator[None, None, None]:
        """批量登记、分配和历史关联由最外层调用一起提交或回滚。"""
        if self.db.in_transaction:
            yield
            return
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield

    def configure(self, t: Target, *, enabled: bool, authorized: bool) -> None:
        if not re.fullmatch("[a-f0-9]{64}", t.account) or (
            t.project and str(UUID(t.project)) != t.project
        ):
            raise ValueError("账号或项目不合法")
        if type(enabled) is not bool or type(authorized) is not bool:
            raise ValueError("授权需要明确指定")
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO accounts VALUES(?,?,?,?)", (*t, enabled, authorized)
            )
            self._plan()

    def assign(self, style: str, color: str, account: str | None) -> None:
        with self.transaction():
            old = self.db.execute(
                "SELECT account FROM assignments WHERE style=? AND color=?", (style, color)
            ).fetchone()
            if old and old[0] == account:
                return
            self.db.execute(
                "INSERT OR REPLACE INTO assignments VALUES(?,?,?)", (style, color, account)
            )
            self.db.execute(
                """INSERT INTO asset_history(account,action,detail,status)
             VALUES(?,'assign',?,'done')""",
                (account, json.dumps([style, color, old[0] if old else None])),
            )
            self._plan()

    def ingest(self, assets: Iterable[Asset]) -> None:
        with self.transaction():
            for a in assets:
                if (
                    a.role not in ("common", "front", "back")
                    or a.revision < 1
                    or not all(x.strip() for x in (a.style, a.color, a.version))
                ):
                    raise ValueError("分类或版本无效")
                a.source.read()
                digest = a.source.sha256
                self.db.execute("INSERT OR IGNORE INTO assets VALUES(?)", (digest,))
                changed = self.db.execute(
                    """INSERT INTO catalog VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(style,color,role,revision) DO UPDATE SET path=excluded.path
                WHERE hash=excluded.hash AND version=excluded.version""",
                    (a.style, a.color, a.role, a.version, a.revision, digest, str(a.source.path)),
                )
                if not changed.rowcount:
                    raise ValueError("同一版本的内容冲突")
            self._plan()

    def scan(self, manifest: Path) -> None:
        from gflow_cli.f61 import Reference

        rows = json.loads(manifest.read_bytes())
        self.ingest(
            Asset(source=Reference.model_validate(row.pop("source")), **row) for row in rows
        )

    def _plan(self) -> None:
        self.db.execute("""UPDATE sync_jobs SET status='obsolete' WHERE NOT EXISTS(
        SELECT 1 FROM wanted w WHERE (w.account,w.project,w.hash)=
        (sync_jobs.account,sync_jobs.project,sync_jobs.hash))""")
        self.db.execute("""INSERT INTO sync_jobs(account,project,hash,version,status)
        SELECT account,project,hash,version,'queued' FROM wanted WHERE true
        ON CONFLICT(account,project,hash) DO UPDATE SET version=excluded.version,
        status=CASE WHEN status='obsolete' THEN 'queued' ELSE status END""")

    def unassigned(self) -> list[tuple[str, str]]:
        return [
            (r[0], r[1])
            for r in self.db.execute("""SELECT DISTINCT style,color FROM current_files
         LEFT JOIN assignments USING(style,color) WHERE role!='common' AND account IS NULL""")
        ]

    def find(self, style: str, color: str, version: str, role: str) -> list[sqlite3.Row]:
        return self.db.execute(
            """SELECT c.*,a.account,a.project,a.item,a.media FROM catalog c
        LEFT JOIN cloud_assets a ON a.hash=c.hash AND a.active
        WHERE style=? AND color=? AND version=? AND role=?""",
            (style, color, version, role),
        ).fetchall()

    def require(self, t: Target, *, plan: str = "") -> None:
        if not self.db.execute(
            """SELECT 1 FROM accounts WHERE account=? AND project=? AND
        project!='' AND enabled AND authorized""",
            t,
        ).fetchone():
            raise ValueError("账号或项目未授权")
        if self.db.execute(
            """SELECT 1 FROM plans WHERE account=? AND project=? AND
        status IN ('moving','undoing') AND digest!=?""",
            (*t, plan),
        ).fetchone():
            raise ValueError("迁移期间暂停同步")

    def write_check(
        self, t: Target, h: str, *, media: str = "", plan: str = ""
    ) -> Callable[[], None]:
        """保存本次写入的局部授权范围，跨异步等待后重查，不在联网期间锁库。"""

        def wanted() -> list[sqlite3.Row]:
            return self.db.execute(
                """SELECT * FROM wanted WHERE account=? AND project=? AND hash=?
                ORDER BY style,color,role""",
                (*t, h),
            ).fetchall()

        original = wanted()
        # 已确认的迁移清单可以包含不再分配的旧图。
        if not original and not plan:
            raise ValueError("素材分配已失效")

        def check() -> None:
            self.require(t, plan=plan)
            if original != wanted():
                raise ValueError("分配或版本已变化")
            if (
                media
                and not self.db.execute(
                    """SELECT 1 FROM cloud_assets WHERE account=? AND project=? AND hash=?
                AND media=? AND protected=0""",
                    (*t, h, media),
                ).fetchone()
            ):
                raise ValueError("映射变化或素材已受保护")

        check()
        return check

    def jobs(self, t: Target) -> list[str]:
        return [
            r[0]
            for r in self.db.execute(
                """SELECT DISTINCT hash FROM wanted
         WHERE account=? AND project=? ORDER BY hash""",
                t,
            )
        ]

    def copies(self, t: Target) -> list[sqlite3.Row]:
        return self.db.execute(
            """SELECT * FROM cloud_assets WHERE account=? AND project=?
         ORDER BY active DESC,media""",
            t,
        ).fetchall()

    def source(self, digest: str) -> Reference:
        from gflow_cli.f61 import Reference

        for row in self.db.execute(
            "SELECT path FROM catalog WHERE hash=? ORDER BY revision DESC", (digest,)
        ):
            ref = Reference(path=row[0], sha256=digest)
            try:
                ref.read()
            except (OSError, ValueError):
                continue
            return ref
        raise ValueError("没有可核验的本地源图")

    def track(self, t: Target, digest: str, item: str, media: str, name: str, source: str) -> None:
        if self.db.execute(
            "SELECT 1 FROM results WHERE account=? AND project=? AND media=?", (*t, media)
        ).fetchone():
            raise ValueError("成图不能作为上传副本")
        self.db.execute(
            """INSERT INTO cloud_assets(account,project,hash,item,media,name,source,state)
        VALUES(?,?,?,?,?,?,?,'ready')""",
            (*t, digest, item, media, name, source),
        )
        self.db.execute(
            """INSERT INTO asset_history(account,project,hash,action,item,media,status)
        VALUES(?,?,?, 'bind',?,?,'done')""",
            (*t, digest, item, media),
        )

    def select(self, t: Target, digest: str, media: str | None) -> None:
        self.db.execute(
            "UPDATE cloud_assets SET active=0 WHERE account=? AND project=? AND hash=?",
            (*t, digest),
        )
        if (
            media
            and not self.db.execute(
                """UPDATE cloud_assets SET active=1 WHERE account=?
        AND project=? AND hash=? AND media=? AND state='ready'""",
                (*t, digest, media),
            ).rowcount
        ):
            raise ValueError("有效映射不可用")

    def result(self, t: Target, task: str) -> sqlite3.Row | None:
        rows = self.db.execute(
            "SELECT * FROM results WHERE account=? AND project=? AND task=? COLLATE NOCASE",
            (*t, task),
        ).fetchall()
        if len(rows) > 1:
            raise ValueError("历史任务键大小写冲突，请对账")
        return rows[0] if rows else None
