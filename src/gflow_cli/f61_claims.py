"""本机多进程补图队列。提交与补取由调用方提供，恢复路径无提交能力。"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass, replace
from hashlib import sha256
from typing import TYPE_CHECKING, TypeVar
from unicodedata import normalize
from uuid import uuid4

from gflow_cli.config import get_settings
from gflow_cli.errors import ConfigurationError
from gflow_cli.f61_assets import Target
from gflow_cli.f61_resident import AccountLedger
from gflow_cli.profile_lease import ProfileLease

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator
    from pathlib import Path


@dataclass(frozen=True)
class Entry:
    key: str
    batch: str
    style: str
    color: str
    version: str
    targets: frozenset[Target]


@dataclass(frozen=True)
class Attempt:
    key: str
    target: Target
    token: str
    media: str | None


_SCHEMA = """
CREATE TABLE IF NOT EXISTS claims(
    id TEXT PRIMARY KEY, task TEXT NOT NULL, batch TEXT NOT NULL,
    style TEXT NOT NULL, color TEXT NOT NULL, version TEXT NOT NULL,
    identity_key TEXT NOT NULL, targets TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ready'
        CHECK(status IN ('ready','claimed','pending','download','manual','done')),
    account TEXT, project TEXT, token TEXT, media TEXT, media_key TEXT UNIQUE,
    digest TEXT, image BLOB,
    CHECK((status='ready' AND token IS NULL AND account IS NULL AND project IS NULL)
       OR (status!='ready' AND token IS NOT NULL AND account IS NOT NULL AND project IS NOT NULL)),
    CHECK((media IS NULL AND media_key IS NULL AND status NOT IN ('download','done'))
       OR (media IS NOT NULL AND media_key IS NOT NULL AND status IN ('download','done','manual'))),
    CHECK((status='done' AND image IS NOT NULL AND digest IS NOT NULL)
       OR (status!='done' AND image IS NULL AND digest IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS occupied_version ON claims(identity_key)
    WHERE status != 'ready';
"""


def _norm(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ValueError("标识不能为空或带首尾空白")
    return normalize("NFC", value.casefold())


def _identity(entry: Entry) -> str:
    return json.dumps([_norm(s) for s in (entry.style, entry.color, entry.version)])


def _check_target(target: object) -> None:
    if not isinstance(target, Target):
        raise ValueError("目标无效")
    if "@" in _norm(target.account):
        raise ValueError("请传入账号摘要，禁止使用邮箱")
    _norm(target.project)


_T = TypeVar("_T")


async def _finish(operation: Awaitable[_T]) -> _T:
    """取消只阻止下一步。当前回调可能在工作线程中，连同落账一起等完再解锁。"""
    task = asyncio.ensure_future(operation)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            # 多次取消不能越过持锁边界。外层仍收到最先发生的取消。
            with suppress(asyncio.CancelledError, Exception):
                await asyncio.shield(task)
        if not task.cancelled():
            task.exception()
        raise


def _ledger(target: Target, key: str) -> AccountLedger:
    return AccountLedger(get_settings().home, _norm(target.account), "claim:" + _norm(key))


class ClaimQueue:
    """所有调度器与恢复进程使用同一个本地文件。账号锁独立于数据库事务。"""

    def __init__(self, path: Path) -> None:
        self._path = path.resolve()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self._path)) as db:
            db.executescript(_SCHEMA)

    @contextmanager
    def _db(self) -> Generator[sqlite3.Connection, None, None]:
        with closing(sqlite3.connect(self._path)) as db, db:
            db.row_factory = sqlite3.Row
            yield db

    def register(self, entry: Entry) -> None:
        """重放相同登记无副作用。冻结范围、款色和版本不可改写。"""
        _norm(entry.batch)
        if type(entry.targets) is not frozenset or not entry.targets:
            raise ValueError("缺少授权目标")
        for target in entry.targets:
            _check_target(target)
        with self._db() as db:
            db.execute(
                """INSERT INTO claims(id,task,batch,style,color,version,identity_key,targets)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
                (
                    _norm(entry.key),
                    entry.key,
                    entry.batch,
                    entry.style,
                    entry.color,
                    entry.version,
                    _identity(entry),
                    json.dumps(sorted(entry.targets)),
                ),
            )
            if self._entry(db, entry.key) != entry:
                raise ValueError("同一任务不能变更冻结内容")

    @staticmethod
    def _entry(db: sqlite3.Connection, key: str) -> Entry:
        row = db.execute(
            "SELECT task,batch,style,color,version,targets,identity_key FROM claims WHERE id=?",
            (_norm(key),),
        ).fetchone()
        if row is None:
            raise KeyError(key)
        entry = Entry(
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            frozenset(Target(*t) for t in json.loads(row["targets"])),
        )
        if entry.key != key or _identity(entry) != row["identity_key"]:
            raise ValueError("任务键或款色版本不一致")
        return entry

    def entry(self, key: str) -> Entry:
        with self._db() as db:
            return self._entry(db, key)

    @staticmethod
    def _status(db: sqlite3.Connection, key: str) -> str:
        # 未提交占用释放后，其他同款任务可重新参与调度。
        return db.execute(
            """SELECT CASE WHEN c.status='ready' AND EXISTS(
                SELECT 1 FROM claims x WHERE x.identity_key=c.identity_key AND x.status!='ready'
            ) THEN 'duplicate' ELSE c.status END FROM claims c WHERE c.id=?""",
            (_norm(key),),
        ).fetchone()[0]

    def status(self, key: str) -> str:
        with self._db() as db:
            self._entry(db, key)
            return self._status(db, key)

    def attempt(self, key: str) -> Attempt | None:
        """提交适配器可将本次唯一标识与外部回执一起保存。"""
        with self._db() as db:
            self._entry(db, key)
            account, project, token, media = db.execute(
                "SELECT account,project,token,media FROM claims WHERE id=?", (_norm(key),)
            ).fetchone()
            return Attempt(key, Target(account, project), token, media) if token else None

    def result(self, key: str) -> bytes:
        with self._db() as db:
            self._entry(db, key)
            row = db.execute(
                "SELECT image,digest FROM claims WHERE id=? AND status='done'", (_norm(key),)
            ).fetchone()
            if not row or sha256(row[0]).hexdigest() != row[1]:
                raise ValueError("成图尚未完成或摘要不符")
            return row[0]

    def _lease(self, target: Target) -> ProfileLease:
        _check_target(target)
        locks = self._path.parent / ".f61-account-locks"
        account = sha256(_norm(target.account).encode()).hexdigest()
        return ProfileLease(locks / account, lock_dir=locks)

    def _claim(self, key: str, target: Target) -> Attempt | str:
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            entry = self._entry(db, key)
            if target not in entry.targets:
                return "unauthorized"
            state = self._status(db, key)
            if state != "ready":
                return "duplicate" if state == "duplicate" else "not_ready"
            # The process lease ends on a crash. A pending submit survives it.
            if _ledger(target, key).blocked() or any(
                _norm(row[0]) == _norm(target.account)
                for row in db.execute(
                    "SELECT DISTINCT account FROM claims "
                    "WHERE status IN ('claimed','pending','download','manual')"
                )
            ):
                return "busy"
            attempt = Attempt(key, target, uuid4().hex, None)
            db.execute(
                "UPDATE claims SET status='claimed',account=?,project=?,token=? WHERE id=?",
                (*target, attempt.token, _norm(key)),
            )
            return attempt

    def _move(self, attempt: Attempt, old: str, new: str, image: bytes | None = None) -> None:
        """短事务比较当前持有者与阶段，结果字节和完成状态一起提交。"""
        target = attempt.target
        owner = (None, None, None) if new == "ready" else (*target, attempt.token)
        media = attempt.media
        with self._db() as db:
            changed = db.execute(
                """UPDATE claims SET status=?,account=?,project=?,token=?,media=?,media_key=?,
                   image=?,digest=? WHERE task=? AND account=? AND project=? AND token=?
                   AND status=? AND (media IS NULL OR media=?)""",
                (
                    new,
                    *owner,
                    media,
                    _norm(media) if media is not None else None,
                    image,
                    sha256(image).hexdigest() if image else None,
                    attempt.key,
                    *target,
                    attempt.token,
                    old,
                    media,
                ),
            )
            if changed.rowcount != 1:
                raise ValueError("任务状态或归属已改变，请核对")

    async def execute(
        self,
        key: str,
        target: Target,
        *,
        submit: Callable[[str, Target], Awaitable[str]],
        download: Callable[[str, Target, str], Awaitable[bytes]],
        prepare: Callable[[str, Target], Awaitable[None]] | None = None,
    ) -> str:
        """prepare 只做可重复预检。提交意图必须先于任何可能计费的操作。"""
        lease = self._lease(target)
        if not lease.try_acquire():
            return "busy"
        try:
            claim = self._claim(key, target)
            if isinstance(claim, str):
                return claim
            if prepare is not None:
                prepared: object = await _finish(prepare(key, target))
                if prepared is not None:
                    raise ValueError("预检必须成功返回空值，否则停止提交")
            _ledger(target, key).begin(claim.token)
            self._move(claim, "claimed", "pending")
            bound = await _finish(self._submit(claim, submit))
            if bound is None:
                return "manual"
            return await _finish(self._fetch(bound, download))
        finally:
            lease.release()

    async def _submit(
        self, claim: Attempt, submit: Callable[[str, Target], Awaitable[str]]
    ) -> Attempt | None:
        media = await submit(claim.key, claim.target)
        return self._bind(replace(claim, media=media))

    def _bind(self, attempt: Attempt) -> Attempt | None:
        try:
            _norm(attempt.media)
        except ValueError:
            self._move(replace(attempt, media=None), "pending", "manual")
            return None
        try:
            self._move(attempt, "pending", "download")
        except sqlite3.IntegrityError:
            self._move(replace(attempt, media=None), "pending", "manual")
            return None
        return attempt

    async def _fetch(
        self,
        attempt: Attempt,
        download: Callable[[str, Target, str], Awaitable[bytes]],
    ) -> str:
        media = attempt.media
        if media is None:
            raise ValueError("缺少已确认的成图编号")
        data = await download(attempt.key, attempt.target, media)
        if type(data) is not bytes or not data:
            self._move(attempt, "download", "manual")
            return "manual"
        ledger = _ledger(attempt.target, attempt.key)
        # The unresolved row excludes other submissions until done is durable.
        try:
            ledger.reconcile(media, attempt.token, validate_only=True)
        except ConfigurationError:
            self._move(attempt, "download", "manual")
            return "manual"
        self._move(attempt, "download", "done", data)
        ledger.reconcile(media, attempt.token)
        return "done"

    async def recover(
        self,
        key: str,
        target: Target,
        *,
        verify: Callable[[Attempt], Awaitable[Attempt | None]],
        download: Callable[[str, Target, str], Awaitable[bytes]],
    ) -> str:
        """独立核实原任务。仅未写入提交意图的领取可释放，不根据超时推断。"""
        lease = self._lease(target)
        if not lease.try_acquire():
            return "busy"
        try:
            with self._db() as db:
                entry = self._entry(db, key)
                state, account, project, token, media = db.execute(
                    "SELECT status,account,project,token,media FROM claims WHERE id=?",
                    (_norm(key),),
                ).fetchone()
            if target not in entry.targets or target != Target(account, project):
                return "unauthorized"
            if state == "done":
                self.result(key)
                _ledger(target, key).reconcile(media, token)
            if state not in ("claimed", "pending", "download"):
                return "not_ready"
            current = Attempt(key, target, token, media)
            if state == "claimed":
                _ledger(target, key).release_unsubmitted(token)
                self._move(current, state, "ready")
                return "ready"
            proof = await _finish(verify(current))
            if not _matches(current, proof):
                self._move(current, state, "manual")
                return "manual"
            assert proof is not None
            if state == "pending":
                if self._bind(proof) is None:
                    return "manual"
            else:
                # 查证期间可能已改派。下载前再次比较领取标识、账号、项目和媒体。
                self._move(proof, state, "download")
            return await _finish(self._fetch(proof, download))
        finally:
            lease.release()


def _matches(current: Attempt, proof: Attempt | None) -> bool:
    return (
        isinstance(proof, Attempt)
        and type(proof.target) is Target
        and proof.media is not None
        and proof == replace(current, media=current.media or proof.media)
    )
