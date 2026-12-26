"""单账号补图原型。冻结本批可执行任务和待核对键，沿用索引和回执记录进度。"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import json
from collections import defaultdict
from hashlib import sha256
from typing import TYPE_CHECKING, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    NonNegativeInt,
    PositiveFloat,
    PositiveInt,
    model_validator,
)

from gflow_cli.f61 import Batch, Job, _preflight, _Receipt, _save, _validate_job, run_batch
from gflow_cli.f61_assets import Index, Target

if TYPE_CHECKING:
    from pathlib import Path


class Queue(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    approved: Batch
    held: tuple[str, ...] = ()

    @model_validator(mode="after")
    def unique(self) -> Self:
        keys = [j.key for j in self.approved.jobs] + list(self.held)
        if any(not k.strip() or k != k.strip() for k in keys) or len(
            {k.casefold() for k in keys}
        ) != len(keys):
            raise ValueError("任务键重复或为空")
        return self

    @classmethod
    def load(cls, root: Path) -> Self:
        return cls.model_validate_json((root / "queue.json").read_bytes())

    def freeze(self, root: Path) -> None:
        _preflight(self.approved, None, len(self.approved.jobs))
        root.mkdir(parents=True, exist_ok=True)
        try:
            _save(root / "queue.json", self.model_dump(mode="json"))
        except FileExistsError:
            if self.load(root) != self:
                raise ValueError("清单已冻结，输入或范围不符") from None

    def remaining(self, root: Path, index: Index) -> list[Job]:
        if self.load(root) != self:
            raise ValueError("队列与授权清单不符")
        batch = self.approved
        pending, _ = _preflight(batch, root, len(batch.jobs), index)
        if pending and tuple(pending) != batch.jobs[-len(pending) :]:
            raise ValueError("回执顺序异常，请对账")
        t = Target(batch.account_sha256, str(batch.project))
        runs: dict[str, dict[str, int]] = defaultdict(dict)
        for job in batch.jobs[: len(batch.jobs) - len(pending)]:
            receipt = _check_finished(index, t, batch, job, root)
            runs[f"run-{receipt.run}"][f"after-{job.key}.json"] = receipt.pid
        _check_runs(root, runs)
        for job in pending:
            style, color = _validate_job(index, t, batch, job)
            _check_references(index, t, job)
            if index.db.execute(
                """SELECT 1 FROM results WHERE style=? AND color=? AND version=?
                UNION ALL
                SELECT 1 FROM tasks t JOIN uses u USING(account,project,task)
                JOIN cloud_assets c USING(account,project,media)
                WHERE t.status='pending' AND u.slot IN (1,2) AND c.hash IN (?,?)
                GROUP BY t.account,t.project,t.task HAVING count(DISTINCT c.hash)=2""",
                (style, color, job.version, job.front.sha256, job.back.sha256),
            ).fetchone():
                raise ValueError("该款色已有成图或未决任务，请对账")
        return pending


class _Closed(BaseModel):
    model_config = ConfigDict(strict=True, allow_inf_nan=False)
    time: PositiveFloat
    generated: NonNegativeInt


class _After(BaseModel):
    model_config = ConfigDict(strict=True, allow_inf_nan=False)
    time: PositiveFloat
    pid: PositiveInt
    generation: NonNegativeInt


def _check_runs(root: Path, runs: dict[str, dict[str, int]]) -> None:
    """每份回执必须属于已关闭的一段。单独准备素材的运行生成数为零。"""
    for folder in root.glob("run-*"):
        try:
            closed = _Closed.model_validate_json((folder / "closed.json").read_bytes())
        except (OSError, ValueError) as exc:
            raise ValueError("上次运行未正常结束，请对账") from exc
        expected = runs.pop(folder.name, {})
        if (
            (folder / "paused.json").exists()
            or closed.generated != len(expected)
            or len(set(expected.values())) > 1
            or {p.name for p in folder.glob("after-*.json") if p.is_file()} != expected.keys()
        ):
            raise ValueError("运行记录与回执不符，请对账")
        previous = 0.0
        for name, pid in expected.items():
            try:
                event = _After.model_validate_json((folder / name).read_bytes())
            except (OSError, ValueError) as exc:
                raise ValueError("逐款结束记录损坏，请对账") from exc
            if event.pid != pid or event.generation or not previous <= event.time <= closed.time:
                raise ValueError("逐款结束记录与会话不符，请对账")
            previous = event.time
    if runs:
        raise ValueError("回执所属运行缺失，请对账")


def _check_references(index: Index, t: Target, job: Job, receipt: _Receipt | None = None) -> None:
    rows = index.db.execute(
        """SELECT u.task,u.slot,u.media,u.status,c.hash,c.active,c.state FROM uses u
        LEFT JOIN cloud_assets c USING(account,project,media)
        WHERE u.account=? AND u.project=? AND u.task=? COLLATE NOCASE ORDER BY u.slot""",
        (*t, job.key),
    ).fetchall()
    if receipt is None:
        task = index.db.execute(
            "SELECT task FROM tasks WHERE account=? AND project=? AND task=?", (*t, job.key)
        ).fetchone()
        if not task and not rows:
            return
        if not task or task["task"] != job.key:
            raise ValueError("待执行任务与引用归属不符，请对账")
    if len(rows) != 3:
        raise ValueError("三图引用不完整，请对账")
    for i, (row, ref) in enumerate(zip(rows, job.refs, strict=True)):
        if row["task"] != job.key or row["slot"] != i or row["hash"] != ref.sha256:
            raise ValueError("三图引用错位，请对账")
        if receipt:
            if row["status"] != "done" or row["media"] != receipt.reference_ids[i]:
                raise ValueError("三图引用与回执不符，请对账")
        elif row["status"] != "prepared" or not row["active"] or row["state"] != "ready":
            raise ValueError("待执行引用状态异常，请对账")


def _check_finished(index: Index, t: Target, batch: Batch, job: Job, root: Path) -> _Receipt:
    """预检已核实文件、回执与成图编号。续跑前再核对任务、三图和正式请求。"""
    folder = root.resolve() / f"job-{job.key.lower()}"
    if (folder / "receipt.pending.json").exists():
        raise ValueError("正式回执与待核对回执并存，请对账")
    intent = sha256(json.dumps(batch.intent(job), sort_keys=True).encode()).hexdigest()
    args = (*t, job.key)
    task = index.db.execute(
        "SELECT task,intent,status FROM tasks WHERE account=? AND project=? AND task=?", args
    ).fetchone()
    result = index.result(t, job.key)
    try:
        receipt = _Receipt.model_validate_json((folder / "receipt.json").read_bytes())
        wire = json.loads((folder / "wire.json").read_bytes())
        valid_wire = wire["intercepted"] is False and wire["ids"] == list(receipt.reference_ids)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("缺少有效提交记录，请对账") from exc
    if (
        not task
        or tuple(task) != (job.key, intent, "done")
        or not result
        or result["task"] != job.key
        or result["receipt"] != str(folder / "receipt.json")
        or result["version"] != job.version
        or not valid_wire
        or not index.db.execute(
            """SELECT 1 FROM catalog f JOIN catalog b USING(style,color,version)
            WHERE f.style=? AND f.color=? AND f.version=? AND f.role='front'
            AND b.role='back' AND f.hash=? AND b.hash=?""",
            (result["style"], result["color"], job.version, job.front.sha256, job.back.sha256),
        ).fetchone()
    ):
        raise ValueError("已完成任务与索引或提交记录冲突，请对账")
    _check_references(index, t, job, receipt)
    return receipt


async def run_segment(queue: Queue, root: Path, index: Index, *, limit: int = 0) -> int:
    """每次只处理已授权清单的下一个连续片段。零授权仅供完成后重放。"""
    if type(limit) is not int or not 0 <= limit <= len(queue.approved.jobs):
        raise ValueError("分段上限无效")
    todo = queue.remaining(root, index)
    if not todo:
        return 0
    if not limit:
        raise ValueError("尚有未完成任务，本次未授权生成")
    selected = tuple(todo[:limit])
    part = queue.approved.model_copy(update={"jobs": selected})
    return await run_batch(
        part, root, index=index, authorized=len(selected), uploads=0, restore=False
    )
