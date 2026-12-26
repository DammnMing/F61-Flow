"""F61 首轮。只使用一个已有的 Flow 项目和一个客户端，失败交由人工对账。"""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import asdict
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Any, Literal, cast
from uuid import UUID, uuid4

from PIL import Image
from playwright.async_api import CDPSession
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.dto import GenerationCheckpoint
from gflow_cli.api.image import Aspect, GenerateImageRequest, Model, ThinkingLevel
from gflow_cli.config import get_settings
from gflow_cli.profile_store import is_valid_profile_name, read_account_file

Digest = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Text = Annotated[str, StringConstraints(min_length=1, pattern=r"\S")]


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

    @property
    def refs(self) -> tuple[Reference, ...]:
        return self.mannequin, self.front, self.back


class Batch(_Record):
    profile: Text
    account_sha256: Digest
    project: UUID
    jobs: tuple[Job, ...] = Field(min_length=1, max_length=10)
    model: Literal["BELUGA_THINKING_MED"] = "BELUGA_THINKING_MED"
    aspect: Literal["16:9"] = "16:9"
    thinking: Literal["high"] = "high"
    count: Literal[1] = 1

    def intent(self, job: Job) -> dict[str, object]:
        return {
            **self.model_dump(mode="json", exclude={"jobs"}),
            "job": job.model_dump(mode="json"),
        }


class _Receipt(_Record):
    pid: int
    run: str
    seconds: float
    media: Text
    workflow: str
    route: Literal["ui"]
    retried: Literal[False]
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


def _inspect(path: Path) -> dict[str, object]:
    with Image.open(path, formats=("JPEG", "PNG", "WEBP")) as image:
        image.load()
        if abs(image.width / image.height - 16 / 9) > 0.01:
            raise ValueError("成图比例不符，停止对账")
        extension = {"JPEG": "jpg", "PNG": "png", "WEBP": "webp"}[str(image.format)]
        return dict(
            file=f"image.{extension}",
            width=image.width,
            height=image.height,
            sha256=sha256(path.read_bytes()).hexdigest(),
        )


def _completed(folder: Path, intent: dict[str, object]) -> _Receipt:
    try:
        if json.loads((folder / "intent.json").read_bytes()) != intent:
            raise ValueError("同键输入冲突")
        receipt = _Receipt.model_validate_json((folder / "receipt.json").read_bytes())
        remote = json.loads((folder / "remote_started.json").read_bytes())
        if remote["media_ids"] != [receipt.media] or remote["workflow_ids"] != [receipt.workflow]:
            raise ValueError("媒体编号不符")
        details = _inspect(folder / receipt.file)
        if any(getattr(receipt, k) != v for k, v in details.items()):
            raise ValueError("成图已变更")
        return receipt
    except (OSError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("存在未决任务、输入冲突或回执损坏，请先对账") from exc


def _preflight(batch: Batch, root: Path, authorized: int) -> tuple[list[Job], set[str]]:
    pending: list[Job] = []
    media: set[str] = set()
    keys: set[str] = set()
    pairs: set[frozenset[str]] = set()
    for job in batch.jobs:
        pair = frozenset((job.front.sha256, job.back.sha256))
        if job.key.lower() in keys or pair in pairs or len({r.sha256 for r in job.refs}) != 3:
            raise ValueError("任务键、款色实拍或三图重复")
        keys.add(job.key.lower())
        pairs.add(pair)
        for ref in job.refs:
            ref.read()
        folder = root / f"job-{job.key.lower()}"
        if folder.exists():
            receipt = _completed(folder, batch.intent(job))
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


async def _one(
    client: FlowApiClient, batch: Batch, job: Job, root: Path, run: str, pid: int, media: set[str]
) -> None:
    start = time.monotonic()
    folder = root / f"job-{job.key.lower()}"
    with TemporaryDirectory(dir=root) as temp:
        paths: list[Path] = []
        for i, ref in enumerate(job.refs):
            path = Path(temp) / f"{uuid4().hex}-{i}{ref.path.suffix}"
            path.write_bytes(ref.read())
            paths.append(path)
        request = GenerateImageRequest(
            prompt=job.prompt,
            ref_paths=tuple(paths),
            model=Model(batch.model),
            aspect=Aspect.LANDSCAPE,
            thinking_level=ThinkingLevel.HIGH,
            count=batch.count,
        )
        folder.mkdir()
        _save(folder / "intent.json", batch.intent(job))

        def checkpoint(event: GenerationCheckpoint) -> None:
            _save(folder / f"{event.phase}.json", asdict(event))
            if event.phase == "submit_refused" or len(event.media_ids) > 1:
                raise ValueError("提交被拒绝或数量异常，请对账")

        image = await client.generate_image(
            project_id=str(batch.project), req=request, on_checkpoint=checkpoint
        )
        remote = json.loads((folder / "remote_started.json").read_bytes())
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
        target = await client.download_image(image, folder / "partial.jpg", output_root=folder)
        if target.parent != folder:
            raise ValueError("下载位置异常")
        receipt = _Receipt.model_validate(
            dict(
                **_inspect(target),
                pid=pid,
                run=run,
                seconds=time.monotonic() - start,
                media=image.media_name,
                workflow=image.workflow_id,
                route=image.route,
                retried=image.retried,
            )
        )
        target.rename(folder / receipt.file)
        _save(folder / "receipt.json", receipt.model_dump())
        _completed(folder, batch.intent(job))


async def run_batch(batch: Batch, root: Path, *, authorized: int = 0) -> int:
    """授权仅针对传入的批次。返回本次新增张数，异常或取消直接向调用者传播。"""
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
    root = root.resolve()
    pending, media = _preflight(batch, root, authorized)
    if not pending:
        return 0
    run = uuid4().hex
    log = root / f"run-{run}"
    log.mkdir(parents=True)
    try:
        async with FlowApiClient(
            profile, settings=settings, out_dir=log, transport="ui_automation"
        ) as client:
            context = client._context  # pyright: ignore[reportPrivateUsage]
            if context is None or context.browser is None:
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

                await observe("ready")
                await asyncio.sleep(120)
                await observe("idle")
                balance = await client.get_credits()
                _save(log / "session.json", dict(authenticated=True, credits=balance.credits))
                if balance.credits <= 0:
                    raise ValueError("账号余额不足，暂停核实")
                for job in pending:
                    await observe(f"before-{job.key}")
                    await _one(client, batch, job, root, run, pid, media)
                    await observe(f"after-{job.key}")
                await observe("end")
            finally:
                await session.detach()
    except BaseException as exc:
        _save(log / "paused.json", dict(time=time.time(), error=type(exc).__name__))
        raise
    _save(log / "closed.json", dict(time=time.time(), generated=len(pending)))
    return len(pending)
