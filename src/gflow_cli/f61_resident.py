"""F61 图片任务。账号账本跨进程共享，浏览器只在同一事件循环内交接。"""

from __future__ import annotations

import asyncio
import re
import sqlite3
from contextlib import AsyncExitStack, asynccontextmanager, closing, contextmanager
from hashlib import sha256
from typing import TYPE_CHECKING

from gflow_cli.api.submit_policy import VisibilitySetting
from gflow_cli.errors import ConfigurationError
from gflow_cli.profile_store import read_account_file

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator
    from pathlib import Path

    from gflow_cli.api.client import FlowApiClient
    from gflow_cli.api.dto import GenerationCheckpoint, GenerationCheckpointObserver
    from gflow_cli.config import Settings
    from gflow_cli.worker.queue import QueueTask


class AccountLedger:
    """只存账号、任务与结果摘要。进程崩溃后保留未决行，禁止自动清空。"""

    def __init__(self, home: Path, owner: str, key: str) -> None:
        self.path = home / "f61-submissions.sqlite3"
        self.owner = (
            owner if re.fullmatch("[a-f0-9]{64}", owner) else sha256(owner.encode()).hexdigest()
        )
        self.key = sha256(key.encode()).hexdigest()

    @contextmanager
    def _transaction(self) -> Generator[sqlite3.Connection, None, None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS submissions(
                owner TEXT NOT NULL, task TEXT NOT NULL, result TEXT, evidence TEXT NOT NULL,
                PRIMARY KEY(owner,task))""")
            db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS unique_result ON submissions(owner,result)"
            )
            yield db

    def _check(self, db: sqlite3.Connection) -> None:
        if db.execute(
            "SELECT 1 FROM submissions WHERE owner=? AND (result IS NULL OR task=?)",
            (self.owner, self.key),
        ).fetchone():
            raise ConfigurationError(detail="F61 账号有未决提交或任务已执行，请核对原回执。")

    def blocked(self) -> bool:
        with self._transaction() as db:
            return (
                db.execute(
                    "SELECT 1 FROM submissions WHERE owner=? AND result IS NULL", (self.owner,)
                ).fetchone()
                is not None
            )

    def check(self) -> None:
        with self._transaction() as db:
            self._check(db)

    def begin(self, evidence: str = "") -> None:
        with self._transaction() as db:
            self._check(db)
            db.execute(
                "INSERT INTO submissions VALUES(?,?,NULL,?)", (self.owner, self.key, evidence)
            )

    def release_unsubmitted(self, token: str) -> None:
        with self._transaction() as db:
            db.execute(
                "DELETE FROM submissions WHERE owner=? AND task=? "
                "AND result IS NULL AND evidence=?",
                (self.owner, self.key, token),
            )

    def reconcile(self, media: str, evidence: str, *, validate_only: bool = False) -> None:
        if not self.path.exists() and not validate_only:
            return
        with self._transaction() as db:
            row = db.execute(
                "SELECT result,evidence FROM submissions WHERE owner=? AND task=?",
                (self.owner, self.key),
            ).fetchone()
            if row is None:
                if validate_only:
                    raise ConfigurationError(detail="缺少本次提交记录，请对账。")
                return
            digest = sha256(media.encode()).hexdigest()
            if row[1] != evidence or row[0] not in (None, digest):
                raise ConfigurationError(detail="回执不属于该次提交，请对账。")
            if validate_only:
                if db.execute(
                    "SELECT 1 FROM submissions WHERE owner=? AND result=? AND task<>?",
                    (self.owner, digest, self.key),
                ).fetchone():
                    raise ConfigurationError(detail="成图编号已归属其他任务，请对账。")
                return
            if row[0] is None:
                db.execute(
                    "UPDATE submissions SET result=? WHERE owner=? AND task=?",
                    (digest, self.owner, self.key),
                )

    def finish(self, media: str) -> None:
        if not media.strip():
            raise ConfigurationError(detail="缺少成图编号，请对账。")
        with self._transaction() as db:
            if (
                db.execute(
                    "UPDATE submissions SET result=? WHERE owner=? AND task=? AND result IS NULL",
                    (sha256(media.encode()).hexdigest(), self.owner, self.key),
                ).rowcount
                != 1
            ):
                raise ConfigurationError(detail="提交记录不匹配，请对账。")


class Resident:
    def __init__(self) -> None:
        self.users = 0
        self.stack = AsyncExitStack()
        self.client: FlowApiClient | None = None
        self.key: tuple[object, ...] | None = None

    async def close(self) -> None:
        self.client = None
        self.key = None
        await self.stack.aclose()

    @asynccontextmanager
    async def borrow(
        self, candidate: FlowApiClient, key: tuple[object, ...]
    ) -> AsyncGenerator[FlowApiClient, None]:
        if self.key != key:
            await self.close()
        try:
            if self.client is None:
                self.client = await self.stack.enter_async_context(candidate)
                self.key = key
            yield self.client
        except BaseException:
            await self.close()
            raise


_groups: dict[asyncio.Lock, Resident] = {}


@asynccontextmanager
async def cohort(lock: asyncio.Lock) -> AsyncGenerator[Resident, None]:
    """只复用同时到达的任务，队尾立即释放，不设置后台保活定时器。"""
    group = _groups.setdefault(lock, Resident())
    group.users += 1
    acquired = False
    try:
        await lock.acquire()
        acquired = True
        yield group
    finally:
        # A cancelled last waiter may inherit a live client after the previous
        # owner released the lock. Serialize teardown with ordinary tools too.
        if not acquired and group.users == 1 and group.client is not None:
            await lock.acquire()
            acquired = True
        group.users -= 1
        try:
            if not group.users:
                del _groups[lock]
                await group.close()
        finally:
            if acquired:
                lock.release()


class ProfileLock(asyncio.Lock):
    """普通 MCP 工具插队时先归还浏览器租约。"""

    async def __aenter__(self) -> None:
        await self.acquire()
        try:
            if group := _groups.get(self):
                await group.close()
        except BaseException:
            self.release()
            raise


def _guard_submit(
    ledger: AccountLedger | None, observe: GenerationCheckpointObserver
) -> GenerationCheckpointObserver:
    def guard(cp: GenerationCheckpoint) -> None:
        if cp.phase == "submit_attempted" and ledger and ledger.path.exists():
            ledger.check()
        observe(cp)

    return guard


@asynccontextmanager
async def image_scope(
    group: Resident | None,
    task: QueueTask,
    profile: Path,
    project: str | None,
    refs: int,
    settings: Settings,
    transport: object,
    out: Path,
    observe: GenerationCheckpointObserver,
    candidate: FlowApiClient,
) -> AsyncGenerator[tuple[FlowApiClient, GenerationCheckpointObserver, list[str] | None], None]:
    owner = read_account_file(profile)
    eligible = (
        task.task_type == "i2i"
        and project
        and refs in (3, 5)
        and task.payload.get("count", 1) == 1
        and not task.payload.get("refs")
    )
    if eligible and not owner:
        raise ConfigurationError(detail="缺少本地账号归属，暂缓三图或五图任务。")
    ledger = (
        AccountLedger(profile.parent, sha256(owner.encode()).hexdigest(), "mcp:" + task.task_id)
        if owner
        else None
    )
    if ledger and (eligible or ledger.path.exists()):
        ledger.check()
    reuse = (
        group and ledger and eligible and settings.browser_visibility == VisibilitySetting.HEADLESS
    )
    if group and not reuse:
        await group.close()
    if not ledger or not eligible:
        async with candidate as client:
            yield client, _guard_submit(ledger, observe), None
        return

    result: list[str] = []

    def track(cp: GenerationCheckpoint) -> None:
        observe(cp)
        if cp.phase == "submit_attempted":
            ledger.begin()
        if cp.phase == "submit_refused":
            raise ConfigurationError(detail="平台拒绝本次提交，暂停该账号图片任务，请人工核对。")
        if cp.phase == "remote_started":
            result.extend(cp.media_ids)

    key = (profile, owner, project, transport, out, settings)
    scope = group.borrow(candidate, key) if group and reuse else candidate
    async with scope as client:
        yield client, track, result
        if len(result) != 1:
            raise ConfigurationError(detail="成图回执数量不符，请对账。")
        ledger.finish(result[0])
