"""F61 首轮。只使用一个已有的 Flow 项目和一个客户端，失败交由人工对账。"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Any, Literal, cast
from uuid import UUID, uuid4

from PIL import Image
from playwright.async_api import BrowserContext, CDPSession
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.dto import GenerationCheckpoint
from gflow_cli.api.image import Aspect, ImageRef, Model, ThinkingLevel
from gflow_cli.api.submit_policy import BrowserVisibility
from gflow_cli.api.transports._f61_binding import StrictImageRequest
from gflow_cli.auth.verification import find_emails
from gflow_cli.config import Settings, get_settings
from gflow_cli.f61_assets import Index, Target
from gflow_cli.f61_cloud import FlowCloud, linked
from gflow_cli.f61_resident import AccountLedger
from gflow_cli.f61_sync import Entry, Sync
from gflow_cli.profile_store import is_valid_profile_name, read_account_file

Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


def _nonblank(value: str) -> str:
    # 与 GenerateImageRequest 使用相同的空白判定，保留原文供回执核对。
    if not value.strip():
        raise ValueError("文本不能为空")
    return value


Text = Annotated[str, AfterValidator(_nonblank)]


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Reference(_Record):
    path: Path
    sha256: Digest

    def read(self) -> bytes:
        if not self.path.is_absolute() or not self.path.is_file():
            raise ValueError("请使用绝对路径指定参考图")
        data = self.path.read_bytes()
        if sha256(data).hexdigest() != self.sha256:
            raise ValueError("参考图摘要不匹配")
        with Image.open(BytesIO(data), formats=("JPEG", "PNG", "WEBP")) as image:
            image.load()
        return data


class Job(_Record):
    key: Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,64}$")]
    version: Text
    prompt: Text
    prompt_version: Text
    mannequin: Reference
    front: Reference
    back: Reference
    bottom_front: Reference | None = None
    bottom_back: Reference | None = None

    @model_validator(mode="after")
    def paired(self) -> Job:
        if (self.bottom_front is None) != (self.bottom_back is None):
            raise ValueError("下装正反面必须成对提供")
        return self

    def validate_files(self) -> None:
        for ref in self.refs:
            ref.read()

    @property
    def refs(self) -> tuple[Reference, ...]:
        if self.bottom_front and self.bottom_back:
            return self.mannequin, self.front, self.back, self.bottom_front, self.bottom_back
        return self.mannequin, self.front, self.back


class Batch(_Record):
    profile: Text
    account_sha256: Digest
    project: UUID
    jobs: tuple[Job, ...] = Field(min_length=1, max_length=10)
    model: Literal["BELUGA_THINKING_MED"] = "BELUGA_THINKING_MED"
    aspect: Literal["16:9", "9:16"] = "16:9"
    thinking: Literal["high"] = "high"
    count: Literal[1] = 1

    def intent(self, job: Job) -> dict[str, object]:
        return {
            **self.model_dump(mode="json", exclude={"jobs"}),
            "job": job.model_dump(mode="json", exclude_none=True),
        }


class _Receipt(_Record):
    pid: int
    run: str
    seconds: float
    media: Text
    workflow: Text
    intent_sha256: Digest
    reference_ids: tuple[Text, Text, Text] | tuple[Text, Text, Text, Text, Text]
    route: Literal["ui"]
    retried: Literal[False]
    download_attempts: int = Field(ge=1)
    file: Literal["image.png", "image.jpg", "image.webp"]
    sha256: Digest
    width: int
    height: int


def _save(path: Path, value: object) -> None:
    # 独占创建。即使落盘时断电留下半份文件，也必须人工对账。
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())


def _inspect(path: Path, aspect: object) -> dict[str, object]:
    with Image.open(path, formats=("JPEG", "PNG", "WEBP")) as image:
        image.load()
        if abs(image.width / image.height - (9 / 16 if aspect == "9:16" else 16 / 9)) > 0.01:
            raise ValueError("成图比例不符，停止对账")
        extension = {"JPEG": "jpg", "PNG": "png", "WEBP": "webp"}[str(image.format)]
        return dict(
            file=f"image.{extension}",
            width=image.width,
            height=image.height,
            sha256=sha256(path.read_bytes()).hexdigest(),
        )


def _completed(folder: Path, intent: dict[str, object], *, pending: bool = False) -> _Receipt:
    try:
        if json.loads((folder / "intent.json").read_bytes()) != intent:
            raise ValueError("同键输入冲突")
        path = folder / ("receipt.pending.json" if pending else "receipt.json")
        receipt = _Receipt.model_validate_json(path.read_bytes())
        if receipt.intent_sha256 != sha256((folder / "intent.json").read_bytes()).hexdigest():
            raise ValueError("回执与提交意图不符")
        job = Job.model_validate(intent["job"])
        if (
            len(set(receipt.reference_ids)) != len(job.refs)
            or len(receipt.reference_ids) != len(job.refs)
            or json.loads((folder / "bound.json").read_bytes()) != list(receipt.reference_ids)
        ):
            raise ValueError("挂载记录不符")
        remote = json.loads((folder / "remote_started.json").read_bytes())
        if remote["media_ids"] != [receipt.media] or remote["workflow_ids"] != [receipt.workflow]:
            raise ValueError("媒体编号不符")
        details = _inspect(folder / receipt.file, intent["aspect"])
        if any(getattr(receipt, k) != v for k, v in details.items()):
            raise ValueError("成图已变更")
        return receipt
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("存在未决任务、输入冲突或回执损坏，请先对账") from exc


def _preflight(
    batch: Batch, root: Path | None, authorized: int, index: Index | None = None
) -> tuple[list[Job], set[str]]:
    if index is not None and any(job.bottom_front for job in batch.jobs):
        raise ValueError("五图需使用本地批次，单款索引不能核验下装")
    pending: list[Job] = []
    media: set[str] = set()
    keys: set[str] = set()
    pairs: set[frozenset[str]] = set()
    for job in batch.jobs:
        pair = frozenset(r.sha256 for r in job.refs[1:])
        if (
            job.key.lower() in keys
            or pair in pairs
            or len({r.sha256 for r in job.refs}) != len(job.refs)
        ):
            raise ValueError("任务键、款色实拍或参考图重复")
        keys.add(job.key.lower())
        pairs.add(pair)
        job.validate_files()
        if root is None:
            pending.append(job)
            continue
        folder = root / f"job-{job.key.lower()}"
        if folder.exists():
            receipt = _completed(folder, batch.intent(job))
            if index:
                t = Target(batch.account_sha256, str(batch.project))
                result = index.result(t, job.key)
                if not result or (result["media"], result["workflow"]) != (
                    receipt.media,
                    receipt.workflow,
                ):
                    raise ValueError("回执与成图索引未核对，请对账")
            if receipt.media in media:
                raise ValueError("媒体编号重复，请对账")
            media.add(receipt.media)
        else:
            pending.append(job)
    if type(authorized) is not int or not len(pending) <= authorized <= 10:
        raise ValueError("待生成数量超过授权范围")
    return pending, media


async def _pid(session: CDPSession) -> int:
    info = cast(dict[str, Any], await session.send("SystemInfo.getProcessInfo"))  # pyright: ignore[reportUnknownMemberType]
    (pid,) = (int(item["id"]) for item in info["processInfo"] if item["type"] == "browser")
    return pid


async def _verify_account(context: BrowserContext, batch: Batch) -> None:
    await verify_identity(context, batch.account_sha256)


async def verify_identity(context: BrowserContext, account: str) -> None:
    # get_credits 已在当前会话打开工作区。沿用登录验证使用的账号入口，不读取整页文字。
    pages = [p for p in context.pages if p.url.split("?")[0] == "https://flow.google.com/"]
    if len(pages) != 1:
        raise ValueError("无法确认当前工作区")
    link = pages[0].locator('a[href*="SignOutOptions"]')
    if await link.count() != 1:
        raise ValueError("无法确认当前登录账号")
    emails = set(find_emails(await link.get_attribute("aria-label") or ""))
    if len(emails) != 1 or sha256(emails.pop().encode()).hexdigest() != account:
        raise ValueError("当前登录账号与授权不符")


def _check_chips(paths: list[Path], ids: tuple[str, ...], chips: list[dict[str, str]]) -> None:
    if (
        len(paths) not in (3, 5)
        or len(ids) != len(paths)
        or len(set(ids)) != len(paths)
        or not all(ids)
        or len(chips) != len(paths)
    ):
        raise ValueError("参考图挂载数量或编号异常")
    for path, chip in zip(paths, chips, strict=True):
        # 上传器为每个文件名追加独立的八位随机标签。
        name = chip.get("text", "").strip().removeprefix("@").strip()
        pattern = rf"{re.escape(path.stem)}-[0-9a-f]{{8}}{re.escape(path.suffix)}"
        if chip.get("reference_type") != "media" or not re.fullmatch(pattern, name):
            raise ValueError("参考图挂载顺序不符，禁止提交")


async def _one(
    client: FlowApiClient,
    batch: Batch,
    job: Job,
    root: Path,
    run: str,
    pid: int,
    media: set[str],
    prepared: dict[str, Entry] | None = None,
    authorize: Callable[[], None] | None = None,
) -> AccountLedger:
    owner = read_account_file(get_settings().profile_subdir(batch.profile))
    if not owner or sha256(owner.encode()).hexdigest() != batch.account_sha256:
        raise ValueError("账号归属已改变")
    ledger = AccountLedger(
        get_settings().home, batch.account_sha256, f"batch:{batch.project}:{job.key.casefold()}"
    )
    ledger.check()
    start = time.monotonic()
    folder = root / f"job-{job.key.lower()}"
    with TemporaryDirectory(dir=root) as temp:
        request = _request(job, batch, folder, Path(temp), prepared, authorize)
        folder.mkdir()
        _save(folder / "intent.json", batch.intent(job))

        def checkpoint(event: GenerationCheckpoint) -> None:
            _save(folder / f"{event.phase}.json", asdict(event))
            if event.phase == "submit_attempted":
                ledger.begin(run)
            if event.phase == "submit_refused" or len(event.media_ids) > 1:
                raise ValueError("提交被拒绝或数量异常，请对账")

        image = await client.generate_image(
            project_id=str(batch.project), req=request, on_checkpoint=checkpoint
        )
        remote = json.loads((folder / "remote_started.json").read_bytes())
        if not (folder / "bound.json").is_file() or not image.workflow_id.strip():
            raise ValueError("缺少挂载记录或工作流编号，停止对账")
        if (
            not image.media_name
            or image.media_name in media
            or image.prompt != job.prompt
            or image.retried
            or image.route != "ui"
            or remote["media_ids"] != [image.media_name]
            or remote["workflow_ids"] != [image.workflow_id]
        ):
            raise ValueError("生成回执与任务不符，请对账")
        media.add(image.media_name)
        attempts = 0

        def downloading() -> None:
            nonlocal attempts
            attempts += 1
            _save(folder / f"download-{attempts}.json", dict(time=time.time()))

        download_start = time.monotonic()
        target = await client.download_image(
            image, folder / "partial.jpg", output_root=folder, on_attempt=downloading
        )
        if target.parent != folder:
            raise ValueError("下载位置异常")
        _save(
            folder / "timing.json",
            dict(
                end=time.time(),
                start=start,
                download_start=download_start,
                download=time.monotonic() - download_start,
            ),
        )
        receipt = _Receipt.model_validate(
            dict(
                **_inspect(target, batch.aspect),
                pid=pid,
                intent_sha256=sha256((folder / "intent.json").read_bytes()).hexdigest(),
                reference_ids=json.loads((folder / "bound.json").read_bytes()),
                run=run,
                seconds=time.monotonic() - start,
                media=image.media_name,
                workflow=image.workflow_id,
                route=image.route,
                retried=image.retried,
                download_attempts=attempts,
            )
        )
        # The pending row keeps the account locked through indexed verification too.
        ledger.reconcile(receipt.media, run, validate_only=True)
        target.rename(folder / receipt.file)
        indexed = prepared is not None
        _save(
            folder / ("receipt.pending.json" if indexed else "receipt.json"), receipt.model_dump()
        )
        _completed(folder, batch.intent(job), pending=indexed)
        if not indexed:
            ledger.finish(image.media_name)
        return ledger


def _validate_job(
    index: Index, t: Target, batch: Batch, job: Job, *, submitting: bool = False
) -> tuple[str, str]:
    index.require(t)
    intent = sha256(json.dumps(batch.intent(job), sort_keys=True).encode()).hexdigest()
    prior = index.db.execute(
        "SELECT intent,status FROM tasks WHERE account=? AND project=? AND task=?", (*t, job.key)
    ).fetchone()
    expected = "pending" if submitting else "prepared"
    if (
        index.result(t, job.key)
        or (submitting and not prior)
        or (prior and tuple(prior) != (intent, expected))
    ):
        raise ValueError("索引已有提交或输入冲突，请对账")
    source = index.db.execute(
        """SELECT f.style,f.color FROM wanted f JOIN wanted b
    USING(account,project,style,color,version) WHERE f.account=? AND f.project=? AND f.role='front'
    AND b.role='back' AND f.hash=? AND b.hash=? AND f.version=?""",
        (*t, job.front.sha256, job.back.sha256, job.version),
    ).fetchall()
    if (
        len(source) != 1
        or not index.db.execute(
            """SELECT 1 FROM wanted WHERE account=? AND project=?
    AND hash=? AND role='common'""",
            (*t, job.mannequin.sha256),
        ).fetchone()
    ):
        raise ValueError("款色未分配、分配冲突或版本过期")
    return source[0][0], source[0][1]


async def prepare_batch(
    batch: Batch, root: Path, index: Index, *, uploads: int = 0, restore: bool = False
) -> int:
    """仅准备素材，返回新增上传数量。"""
    return await _run(batch, root, 10, index, uploads, restore, True)


async def run_batch(
    batch: Batch,
    root: Path,
    *,
    authorized: int = 0,
    index: Index | None = None,
    uploads: int = 0,
    restore: bool = False,
) -> int:
    return await _run(batch, root, authorized, index, uploads, restore, False)


def _reconcile_finished(batch: Batch, root: Path, pending: list[Job], settings: Settings) -> None:
    for item in batch.jobs:
        if item not in pending:
            folder = root / f"job-{item.key.lower()}"
            receipt = _completed(folder, batch.intent(item))
            AccountLedger(
                settings.home, batch.account_sha256, f"batch:{batch.project}:{item.key.casefold()}"
            ).reconcile(receipt.media, receipt.run)


async def _run(
    batch: Batch,
    root: Path,
    authorized: int,
    index: Index | None,
    uploads: int,
    restore: bool,
    prepare: bool,
) -> int:
    """授权仅针对传入的批次。返回本次新增张数，异常或取消直接向调用者传播。"""
    settings, profile = _profile(batch)
    root = root.resolve()
    pending, media = _preflight(batch, root, authorized, index)
    _reconcile_finished(batch, root, pending, settings)
    if not pending:
        return 0
    t = Target(batch.account_sha256, str(batch.project))
    _check_pending(index, t, batch, pending, uploads, restore)
    for item in pending:
        AccountLedger(
            settings.home, t.account, f"batch:{batch.project}:{item.key.casefold()}"
        ).check()
    run = uuid4().hex
    log = root / f"run-{run}"
    log.mkdir(parents=True)
    try:
        async with FlowApiClient(
            profile,
            settings=settings,
            out_dir=log,
            transport="ui_automation",
            visibility=BrowserVisibility.HEADLESS,
        ) as client:
            context = client.page.context
            if context.browser is None:
                raise ValueError("浏览器未连接")
            session = await context.browser.new_browser_cdp_session()
            try:
                pid = await _pid(session)

                async def observe(stage: str) -> None:
                    current = await _pid(session)
                    _save(
                        log / f"{stage}.json",
                        dict(time=time.time(), pid=current, generation=client.relaunch_generation),
                    )
                    if current != pid or client.relaunch_generation != 0:
                        raise ValueError("浏览器会话变更，停止对账")

                await _start(client, context, batch, t, observe, prepare, index, log)
                prepared = None
                added = 0
                if index:
                    prepared, added = await _prepare(
                        index, client, t, batch, pending, log, uploads, restore
                    )
                for job in [] if prepare else pending:
                    await observe(f"before-{job.key}")
                    if index and prepared:
                        await _generate_indexed(
                            client, index, batch, job, root, run, pid, media, prepared
                        )
                    else:
                        await _one(client, batch, job, root, run, pid, media)
                    await observe(f"after-{job.key}")
                await observe("end")
            finally:
                await session.detach()
    except BaseException as exc:
        _save(log / "paused.json", dict(time=time.time(), error=type(exc).__name__))
        raise
    _save(log / "closed.json", dict(time=time.time(), generated=0 if prepare else len(pending)))
    return added if prepare else len(pending)


async def _generate_indexed(
    client: FlowApiClient,
    index: Index,
    batch: Batch,
    job: Job,
    root: Path,
    run: str,
    pid: int,
    media: set[str],
    prepared: dict[str, Entry],
) -> None:
    t = Target(batch.account_sha256, str(batch.project))
    with index.db:
        index.db.execute("BEGIN IMMEDIATE")
        style, color = _validate_job(index, t, batch, job)
        index.db.execute(
            "UPDATE tasks SET status='pending' WHERE account=? AND project=? AND task=?",
            (*t, job.key),
        )
    await FlowCloud(client, t).verify()

    def authorize() -> None:
        if _validate_job(index, t, batch, job, submitting=True) != (style, color):
            raise ValueError("款色分配已变更")
        active = {r["hash"]: r["media"] for r in index.copies(t) if r["active"]}
        if any(active.get(ref.sha256) != prepared[ref.sha256].media for ref in job.refs):
            raise ValueError("三图映射已变化，请对账")

    authorize()
    ledger = await _one(client, batch, job, root, run, pid, media, prepared, authorize)
    folder = root / f"job-{job.key.lower()}"
    done = _completed(folder, batch.intent(job), pending=True)
    cloud = FlowCloud(client, t)
    for attempt in range(5):
        frame = await cloud.frame()
        records: list[Any] = frame[2] or []
        if any(m[0] == done.media for m in records):
            linked(frame, done.media, done.workflow, list(done.reference_ids))
            break
        await asyncio.sleep(attempt + 1)
    else:
        raise ValueError("成图关联待核对")
    with index.db:
        index.db.execute(
            "UPDATE uses SET status='done' WHERE account=? AND project=? AND task=?",
            (*t, job.key),
        )
        index.db.execute(
            "UPDATE tasks SET status='done' WHERE account=? AND project=? AND task=?",
            (*t, job.key),
        )
        index.db.execute(
            "UPDATE cloud_assets SET last_used=unixepoch() WHERE account=? "
            "AND project=? AND media IN (?,?,?)",
            (*t, *done.reference_ids),
        )
        index.db.execute(
            "INSERT INTO results VALUES(?,?,?,?,?,?,?,?,?,'pending')",
            (
                *t,
                job.key,
                style,
                color,
                job.version,
                done.media,
                done.workflow,
                str(folder / "receipt.json"),
            ),
        )

    # 关联或数据库写入失败时保留待核对回执，重放不得跳过本款。
    (folder / "receipt.pending.json").rename(folder / "receipt.json")
    ledger.finish(done.media)


def _request(
    job: Job,
    batch: Batch,
    folder: Path,
    temp: Path,
    prepared: dict[str, Entry] | None,
    authorize: Callable[[], None] | None = None,
) -> StrictImageRequest:
    paths: list[Path] = []
    refs: list[ImageRef] = []
    for i, ref in enumerate(job.refs):
        if prepared:
            ref.read()
            e = prepared[ref.sha256]
            refs.append(ImageRef(e.media, e.name, in_project=True))
            continue
        path = Path(temp) / f"{uuid4().hex}-{i}{ref.path.suffix}"
        path.write_bytes(ref.read())
        paths.append(path)

    def bound(ids: tuple[str, ...], chips: list[dict[str, str]]) -> None:
        if refs:
            if ids != tuple(r.name for r in refs) or (
                chips
                and (len(chips) != 3 or any(c.get("reference_type") != "media" for c in chips))
            ):
                raise ValueError("参考图挂载不符")
        else:
            _check_chips(paths, ids, chips)
        _save(folder / "bound.json", ids)

    request = StrictImageRequest(
        authorize=authorize,
        refs=tuple(refs),
        report=lambda name, event: _save(folder / f"{name}.json", event),
        project_id=str(batch.project),
        on_bound=bound,
        prompt=job.prompt,
        ref_paths=tuple(paths),
        model=Model(batch.model),
        aspect=Aspect.PORTRAIT if batch.aspect == "9:16" else Aspect.LANDSCAPE,
        thinking_level=ThinkingLevel.HIGH,
        count=batch.count,
    )
    return request


async def _prepare(
    index: Index,
    client: FlowApiClient,
    t: Target,
    batch: Batch,
    pending: list[Job],
    log: Path,
    uploads: int,
    restore: bool,
) -> tuple[dict[str, Entry], int]:
    started = time.monotonic()
    sync = Sync(index, FlowCloud(client, t))
    before = len(index.copies(t))
    prepared = await sync.run(
        uploads=uploads,
        restore=restore,
        only={r.sha256 for j in pending for r in j.refs},
    )
    added = len(index.copies(t)) - before
    _save(
        log / "prepared.json",
        dict(seconds=time.monotonic() - started, uploaded=added),
    )
    with index.db:
        index.db.execute("BEGIN IMMEDIATE")
        for job in pending:
            _validate_job(index, t, batch, job)
            fingerprint = sha256(json.dumps(batch.intent(job), sort_keys=True).encode()).hexdigest()
            index.db.execute(
                "INSERT OR REPLACE INTO tasks VALUES(?,?,?,?,'prepared')",
                (*t, job.key, fingerprint),
            )
            for n, r in enumerate(job.refs):
                index.db.execute(
                    "INSERT OR REPLACE INTO uses VALUES(?,?,?,?,?,'prepared')",
                    (*t, job.key, n, prepared[r.sha256].media),
                )
    return prepared, added


def _profile(batch: Batch) -> tuple[Settings, Path]:
    settings = get_settings()
    if (
        settings.storage_uri
        or settings.concurrency != 1
        or not is_valid_profile_name(batch.profile)
    ):
        raise ValueError("需要本地单会话配置")
    profile = settings.profile_subdir(batch.profile)
    account = read_account_file(profile)
    if not account or sha256(account.encode()).hexdigest() != batch.account_sha256:
        raise ValueError("授权账号不符")
    return settings, profile


async def _start(
    client: FlowApiClient,
    context: BrowserContext,
    batch: Batch,
    t: Target,
    observe: Callable[[str], Awaitable[None]],
    prepare: bool,
    index: Index | None,
    log: Path,
) -> None:
    await observe("ready")
    if not prepare:
        await asyncio.sleep(120)
    await observe("idle")
    balance = await client.get_credits()
    if index:
        await FlowCloud(client, t).verify()
    else:
        await _verify_account(context, batch)
    _save(log / "session.json", dict(authenticated=True, credits=balance.credits))
    if balance.credits <= 0:
        raise ValueError("账号余额不足，暂停核实")


def _check_pending(
    index: Index | None, t: Target, batch: Batch, pending: list[Job], uploads: int, restore: bool
) -> None:
    if type(uploads) is not int or uploads < 0 or type(restore) is not bool:
        raise ValueError("同步授权无效")
    if index:
        for job in pending:
            _validate_job(index, t, batch, job)
