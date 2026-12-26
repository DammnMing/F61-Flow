"""单账号补图原型。冻结本批可执行任务和待核对键，沿用索引和回执记录进度。"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import json
from hashlib import sha256
from typing import TYPE_CHECKING, Self

from pydantic import BaseModel, ConfigDict, model_validator

from gflow_cli.f61 import Batch, Job, _preflight, _save, _validate_job, run_batch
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
        for run in root.glob("run-*"):
            if not (run / "closed.json").is_file() or (run / "paused.json").exists():
                raise ValueError("上次运行未正常结束，请对账")
        t = Target(batch.account_sha256, str(batch.project))
        for job in batch.jobs[: len(batch.jobs) - len(pending)]:
            _check_finished(index, t, batch, job, root)
        for job in pending:
            style, color = _validate_job(index, t, batch, job)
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


def _check_finished(index: Index, t: Target, batch: Batch, job: Job, root: Path) -> None:
    """预检已核实文件、回执与成图编号。续跑前再核对任务、三图和正式请求。"""
    folder = root.resolve() / f"job-{job.key.lower()}"
    intent = sha256(json.dumps(batch.intent(job), sort_keys=True).encode()).hexdigest()
    args = (*t, job.key)
    task = index.db.execute(
        "SELECT intent,status FROM tasks WHERE account=? AND project=? AND task=?", args
    ).fetchone()
    refs = index.db.execute(
        """SELECT u.slot,u.media,u.status,c.hash FROM uses u
        JOIN cloud_assets c USING(account,project,media)
        WHERE u.account=? AND u.project=? AND u.task=? COLLATE NOCASE ORDER BY u.slot""",
        args,
    ).fetchall()
    result = index.result(t, job.key)
    try:
        bound = json.loads((folder / "bound.json").read_bytes())
        wire = json.loads((folder / "wire.json").read_bytes())
        valid_wire = wire["intercepted"] is False and wire["ids"] == bound
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("缺少有效提交记录，请对账") from exc
    if (
        not task
        or tuple(task) != (intent, "done")
        or not result
        or result["receipt"] != str(folder / "receipt.json")
        or result["version"] != job.version
        or not valid_wire
        or [tuple(row) for row in refs]
        != [(i, bound[i], "done", ref.sha256) for i, ref in enumerate(job.refs)]
    ):
        raise ValueError("已完成任务与索引或提交记录冲突，请对账")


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
