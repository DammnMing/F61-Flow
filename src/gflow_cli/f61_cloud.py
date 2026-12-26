"""Flow 项目适配层及旧回执导入。只使用已登录的本地客户端。"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import asyncio
import json
import re
from contextlib import asynccontextmanager
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.submit_policy import BrowserVisibility
from gflow_cli.api.transports._mc_submit_observe import read_project_listing
from gflow_cli.config import get_settings
from gflow_cli.f61_assets import Asset, Index, Target
from gflow_cli.f61_collections import Lineage, Tree, archive
from gflow_cli.f61_sync import Entry, Sync
from gflow_cli.profile_store import is_valid_profile_name, read_account_file
from gflow_cli.services.catalog_sync import parse_project_contents

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from gflow_cli.f61 import Batch, Job


def entries(frame: Any, project: str) -> dict[str, Entry]:
    listing = parse_project_contents(frame)
    tree = Tree(frame, project)
    if not listing.complete or listing.dropped:
        raise ValueError("项目清单不完整")
    raw_media: list[Any] = frame[2] or []
    raw_items: list[Any] = frame[1] or []
    media = {m[0]: m for m in raw_media}
    if len(media) != len(raw_media):
        raise ValueError("媒体重复")
    result: dict[str, Entry] = {}
    items: set[str] = set()
    for row in raw_items:
        item, meta = row[0], row[3]
        if row[4] != project or item in items:
            raise ValueError("条目项目不符或重复")
        items.add(item)
        mid = meta[4]
        m = media.get(mid)
        if not m or m[1] != project or m[2] != item or mid in result:
            raise ValueError("媒体归属冲突")
        if meta[2] not in (None, True, False):
            raise ValueError("回收标志异常")
        upload = bool(len(m) > 6 and m[6] and not m[6][0] and m[6][1])
        name = listing.names.get(mid, "")
        result[mid] = Entry(
            item,
            mid,
            name,
            bool(meta[2]),
            upload,
            bool(name and upload),
            row[1] or "",
            tree.path(row[1] or ""),
        )
    if len(result) != len(media):
        raise ValueError("项目清单记录不完整")
    return result


def linked(frame: Any, media: str, workflow: str, refs: list[str]) -> None:
    rows = [m for m in frame[2] if m[0] == media and m[2] == workflow]
    if len(rows) != 1 or [ref[2] for ref in rows[0][5][6][3][0]] != refs:
        raise ValueError("成图引用不符")


class FlowCloud:
    def __init__(self, client: FlowApiClient, target: Target):
        self.client = client
        self.target = target

    async def verify(self) -> None:
        from gflow_cli.f61 import verify_identity

        context = self.client.page.context
        if not any(p.url.split("?")[0] == "https://flow.google.com/" for p in context.pages):
            await self.client.get_credits()
        for attempt in range(5):
            try:
                await verify_identity(context, self.target.account)
                return
            except ValueError:
                if attempt == 4:
                    raise
                await asyncio.sleep(1)

    async def frame(self) -> Any:
        await self.verify()
        return await read_project_listing(self.client.page, self.target.project, budget_s=45)

    async def listing(self) -> dict[str, Entry]:
        return entries(await self.frame(), self.target.project)

    async def upload(self, path: Path, *, check: Callable[[], None]) -> str:
        await self.verify()
        check()
        ref = await self.client.upload_reference_in_place(self.target.project, path)
        if not ref or not ref.in_project:
            raise ValueError("上传结果未明")
        return ref.name

    async def archive(self, entry: Entry, lineage: Lineage, *, check: Callable[[], None]) -> None:
        await archive(self, entry, lineage, check=check)

    async def move(self, entry: Entry, trash: bool, *, check: Callable[[], None]) -> None:
        await self.verify()
        check()
        call = self.client.trash_media if trash else self.client.restore_media
        reply = await call(entry.item, self.target.project)
        if reply["media_id"] != entry.item or reply["status"] != (
            "trashed" if trash else "restored"
        ):
            raise ValueError("回收或恢复结果不明")


@asynccontextmanager
async def connect(profile: str, t: Target, out: Path) -> AsyncGenerator[FlowCloud]:
    settings = get_settings()
    if not is_valid_profile_name(profile) or settings.storage_uri or settings.concurrency != 1:
        raise ValueError("需要本地单会话配置")
    folder = settings.profile_subdir(profile)
    account = read_account_file(folder)
    if (
        not account
        or sha256(account.encode()).hexdigest() != t.account
        or str(UUID(t.project)) != t.project
    ):
        raise ValueError("目标身份或项目错误")
    async with FlowApiClient(
        folder,
        settings=settings,
        out_dir=out,
        transport="ui_automation",
        visibility=BrowserVisibility.HEADLESS,
    ) as client:
        await client.get_credits()
        cloud = FlowCloud(client, t)
        await cloud.verify()
        yield cloud


async def sync_pending(
    index: Index,
    profile: str,
    t: Target,
    out: Path,
    *,
    uploads: int = 0,
    collections: bool = False,
    restore: bool = False,
) -> dict[str, Entry]:
    if not index.jobs(t):
        return {}
    index.require(t)
    async with connect(profile, t, out) as cloud:
        from gflow_cli.f61_collections import organize

        known = {r["media"] for r in index.copies(t)}
        ready = await Sync(index, cloud).run(uploads=uploads, restore=restore)
        if collections:
            for entry in ready.values():
                if entry.media not in known:
                    await organize(index, cloud, entry.media, create=True)
        return ready


def catalog_job(index: Index, t: Target, job: Job) -> None:
    with index.transaction():
        index.require(t)
        _catalog_job(index, t, job)


def _catalog_job(index: Index, t: Target, job: Job) -> None:
    style = job.key
    existing = index.db.execute(
        "SELECT account FROM assignments WHERE style=? AND color=?", (style, "默认")
    ).fetchone()
    if existing and existing[0] != t.account:
        raise ValueError("款色分配与授权不符")
    color = "默认"
    index.assign(style, color, t.account)
    index.ingest(
        Asset(ref, role, style, color, job.version, 1)
        for ref, role in zip(job.refs, ("common", "front", "back"), strict=True)
    )


def register_batch(index: Index, batch: Batch) -> None:
    """显式把未登记的旧格式清单分配给清单指定账号。"""
    from gflow_cli.f61 import _preflight

    t = Target(batch.account_sha256, str(batch.project))
    index.require(t)
    _preflight(batch, None, 10)
    with index.transaction():
        for job in batch.jobs:
            catalog_job(index, t, job)


def import_receipts(
    index: Index, batch: Batch, root: Path, frame: Any, *, legacy: Path | None = None
) -> None:
    """旧版额外要求首轮核对文件。只读取原记录，不生成可重放的新回执。"""
    from gflow_cli.f61 import _completed, _inspect

    t = Target(batch.account_sha256, str(batch.project))
    index.require(t)
    rows = entries(frame, t.project)
    evidence = {x["key"]: x for x in json.loads(legacy.read_bytes())["rows"]} if legacy else {}
    validated: list[tuple[Job, list[str], str, str, Path]] = []
    for job in batch.jobs:
        folder = root / f"job-{job.key.lower()}"
        path = folder / "receipt.json"
        if legacy:
            old = evidence[job.key]
            record = json.loads(path.read_bytes())
            remote = json.loads((folder / "remote_started.json").read_bytes())
            ids = old["attached"]
            media, workflow = record["media"], record["workflow"]
            if (
                json.loads((folder / "intent.json").read_bytes()) != batch.intent(job)
                or old["refs"] != [r.sha256 for r in job.refs]
                or any(old[k] != v for k, v in record.items())
                or record["file"] not in ("image.png", "image.jpg", "image.webp")
                or record["retried"]
                or record["route"] != "ui"
                or remote["media_ids"] != [media]
                or remote["workflow_ids"] != [workflow]
                or any(
                    record[k] != v
                    for k, v in _inspect(folder / record["file"], batch.aspect).items()
                )
            ):
                raise ValueError("旧回执异常")
        else:
            receipt = _completed(folder, batch.intent(job))
            ids = list(receipt.reference_ids)
            media, workflow = receipt.media, receipt.workflow
        if (
            len(set(ids)) != 3
            or len(ids) != 3
            or rows[media].upload
            or rows[media].item != workflow
        ):
            raise ValueError("历史三图或成图异常")
        linked(frame, media, workflow, ids)
        for i, ref in enumerate(job.refs):
            ref.read()
            e = rows[ids[i]]
            if not e.upload or (
                legacy and not re.fullmatch(rf"[0-9a-f]{{32}}-{i}-[0-9a-f]{{8}}\..+", e.name)
            ):
                raise ValueError("未确认上传来源")
        validated.append((job, ids, media, workflow, path))
    with index.transaction():
        for job, ids, media, workflow, path in validated:
            _record_history(index, t, rows, job, ids, media, workflow, path)


def _record_history(
    index: Index,
    t: Target,
    rows: dict[str, Entry],
    job: Job,
    ids: list[str],
    media: str,
    workflow: str,
    path: Path,
) -> None:
    with index.transaction():
        previous = index.result(t, job.key)
        if previous and previous["task"] != job.key:
            raise ValueError("历史任务键大小写冲突")
        catalog_job(index, t, job)
        if previous and (previous["media"], previous["workflow"]) != (media, workflow):
            raise ValueError("历史任务冲突")
        for slot, (mid, ref) in enumerate(zip(ids, job.refs, strict=True)):
            e = rows[mid]
            known = next((r for r in index.copies(t) if r["media"] == mid), None)
            if not known:
                index.track(t, ref.sha256, e.item, mid, e.name, "receipt")
            elif known["item"] != e.item or known["hash"] != ref.sha256:
                raise ValueError("原映射冲突")
            if not previous:
                index.db.execute(
                    "INSERT INTO uses VALUES(?,?,?,?,?,'done')", (*t, job.key, slot, mid)
                )
            if (
                not e.trash
                and e.selectable
                and not any(r["hash"] == ref.sha256 and r["active"] for r in index.copies(t))
                and (not known or known["state"] == "ready")
            ):
                index.select(t, ref.sha256, mid)
        if not previous:
            index.db.execute(
                "INSERT INTO results VALUES(?,?,?,?,?,?,?,?,?,'pending')",
                (*t, job.key, job.key, "默认", job.version, media, workflow, str(path)),
            )
