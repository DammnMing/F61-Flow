"""按一次完整资源采样并行领取，每个账号每轮至多一个任务。"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import TYPE_CHECKING

from gflow_cli.f61_assets import Index, Target
from gflow_cli.f61_rebuild import Scope, inspect_target
from gflow_cli.f61_scheduling import Account, Budget, Task, Window, advise, observe

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from gflow_cli.f61_claims import ClaimQueue, Entry
    from gflow_cli.f61_runtime import Sample
    from gflow_cli.f61_sync import Entry as Media


Bindings = frozenset[tuple[Target, str, str, str]]


async def audit(scope: Scope, index: Index, target: Target, rows: Mapping[str, Media]) -> Bindings:
    """将审计通过的摘要绑定到本次核对的有效条目与媒体。"""
    copies = index.copies(target)
    report = await inspect_target(scope, index, target, rows)
    return frozenset(
        (target, row["hash"], row["item"], row["media"])
        for row in copies
        if row["active"]
        and report.plan.get(row["hash"]) == "ready"
        and row["media"] in rows
        and rows[row["media"]].media == row["media"]
        and rows[row["media"]].item == row["item"]
    )


def _owners(
    index: Index, entry: Entry, common: str, reports: Mapping[Target, Bindings]
) -> frozenset[Target]:
    """按款色和版本核对正反面，通用图按指定摘要核对。"""
    rows = index.db.execute(
        """SELECT w.account,w.project,w.hash,c.item,c.media FROM wanted w
        JOIN cloud_assets c USING(account,project,hash)
        JOIN sync_jobs j USING(account,project,hash)
        WHERE j.status='ready' AND c.active AND c.state='ready'
        AND ((w.role='common' AND w.hash=?) OR
             (w.role IN ('front','back') AND w.style=? AND w.color=? AND w.version=?))
        AND NOT EXISTS (SELECT 1 FROM asset_history h
            WHERE (h.account,h.project,h.hash)=(w.account,w.project,w.hash)
            AND h.status='pending')
        AND NOT EXISTS (SELECT 1 FROM locations l JOIN cloud_assets a USING(account,project,media)
            WHERE (a.account,a.project,a.hash)=(w.account,w.project,w.hash)
            AND l.status IN ('filing','pending'))
        AND NOT EXISTS (SELECT 1 FROM plans p WHERE (p.account,p.project)=(w.account,w.project)
            AND p.status IN ('moving','undoing'))""",
        (common, entry.style, entry.color, entry.version),
    )
    verified: dict[Target, set[str]] = {}
    for account, project, digest, item, media in rows:
        target = Target(account, project)
        report = reports.get(target)
        if report and (target, digest, item, media) in report:
            verified.setdefault(target, set()).add(digest)
    return frozenset(t for t, hashes in verified.items() if len(hashes) == 3)


def _select(
    queue: ClaimQueue,
    index: Index,
    keys: Sequence[str],
    common: str,
    reports: Mapping[Target, Bindings],
    scope: Scope,
    accounts: tuple[Account, ...],
    window: Window,
) -> dict[str, Target]:
    active = frozenset(scope.active().values())
    # 尚未拆分提交与下载阶段，任何在途任务都独占账号。
    accounts = tuple(replace(a, busy=True) if a.in_flight else a for a in accounts)
    selected: dict[str, Target] = {}
    for key in keys:
        if key in selected or queue.status(key) != "ready":
            continue
        entry = queue.entry(key)
        owners = _owners(index, entry, common, reports)
        task = Task(key, "ready", entry.targets & active, owners, owners, owners)
        choice = advise(task, accounts, window)
        if choice.reason in ("capacity", "invalid_pool"):
            break
        if choice.target is None:
            continue
        selected[key] = choice.target
        # 仅本轮预留，真实互斥和防重仍由队列在执行时核验。
        accounts = tuple(
            replace(a, busy=True, in_flight=1) if a.target == choice.target else a for a in accounts
        )
        if len(selected) == len(accounts):
            break
    return selected


async def dispatch(
    *,
    queue: ClaimQueue,
    index: Index,
    keys: Sequence[str],
    common: str,
    reports: Mapping[Target, Bindings],
    scope: Scope,
    accounts: tuple[Account, ...],
    budget: Budget,
    previous: Window,
    sequence: int,
    sample: Sample | None,
    submit: Callable[[str, Target], Awaitable[str]],
    download: Callable[[str, Target, str], Awaitable[bytes]],
) -> tuple[Window, dict[str, str]]:
    """返回下一采样窗口和本轮实际尝试的结果。调用方逐轮刷新快照。"""
    if set(budget.ceilings) != {"rss", "descendants"}:
        raise ValueError("联调预算须明确提供 rss 和 descendants")
    metrics = None
    if sample is not None and sample.root_alive is True:
        metrics = {"rss": sample.rss, "descendants": sample.descendants}
    window = observe(budget, previous, sequence, metrics)
    if not window.limit:
        return window, {}

    selected = _select(queue, index, keys, common, reports, scope, accounts, window)

    async def prepare(key: str, target: Target) -> None:
        if target not in _owners(index, queue.entry(key), common, reports):
            raise ValueError("领取后素材归属变化，停止提交")

    async def checked_submit(key: str, target: Target) -> str:
        # 队列分别调度预检和提交，两次回调之间其他账号可能更新索引。
        await prepare(key, target)
        return await submit(key, target)

    async def run(key: str, target: Target) -> str:
        try:
            return await queue.execute(
                key, target, prepare=prepare, submit=checked_submit, download=download
            )
        except Exception:
            # 单个账号结果未明不取消其他账号，也不在调度层重发。
            return "error"

    results = await asyncio.gather(*(run(k, t) for k, t in selected.items()))
    return window, dict(zip(selected, results, strict=True))
