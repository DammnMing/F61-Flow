"""离线单任务调度建议。调用方负责快照、会话互斥和实际领取。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from math import isfinite
from types import MappingProxyType

from gflow_cli.f61_assets import Target


@dataclass(frozen=True)
class Account:
    target: Target
    enabled: bool
    authorized: bool
    health: str | None
    remaining: int | None
    busy: bool | None
    in_flight: int | None


@dataclass(frozen=True)
class Task:
    key: str
    status: str | None
    approved: frozenset[Target]
    mannequin: frozenset[Target]
    front: frozenset[Target]
    back: frozenset[Target]


@dataclass(frozen=True)
class Advice:
    key: str
    reason: str
    target: Target | None = None
    rejected: tuple[tuple[Target, str], ...] = ()


def _valid(value: float) -> bool:
    return (type(value) is int or (type(value) is float and isfinite(value))) and value >= 0


@dataclass(frozen=True)
class Budget:
    ceilings: Mapping[str, float]
    concurrency: int
    stable_samples: int

    def __post_init__(self) -> None:
        if not self.ceilings or any(
            not name.strip() or not _valid(cap) or cap == 0 for name, cap in self.ceilings.items()
        ):
            raise ValueError("请提供有效资源上限")
        if any(type(n) is not int or n <= 0 for n in (self.concurrency, self.stable_samples)):
            raise ValueError("并发上限和稳定窗口必须为正整数")
        object.__setattr__(self, "ceilings", MappingProxyType(dict(self.ceilings)))


@dataclass(frozen=True)
class Window:
    sequence: int = -1
    limit: int = 0
    stable: int = 0
    reason: str = "warming"
    budget: Budget | None = None


def observe(
    budget: Budget,
    previous: Window,
    sequence: int,
    sample: Mapping[str, float | None] | None,
) -> Window:
    """每份快照只推进一次，缺口、乱序或重复均打断稳定窗口。"""
    if type(sequence) is not int:
        return Window(previous.sequence, reason="discontinuous")
    if sequence <= previous.sequence or (
        previous.sequence >= 0 and sequence != previous.sequence + 1
    ):
        return Window(max(sequence, previous.sequence), reason="discontinuous")
    for name, cap in budget.ceilings.items():
        value = sample.get(name) if sample is not None else None
        if value is None or not _valid(value):
            return Window(sequence, reason=f"missing:{name}")
        if value >= cap:
            return Window(sequence, reason=f"overload:{name}")
    if previous.budget != budget:
        previous = Window()
    steps, stable = divmod(previous.stable + 1, budget.stable_samples)
    limit = min(budget.concurrency, previous.limit + steps)
    return Window(sequence, limit, stable, "open" if limit else "warming", budget)


def _reject(task: Task, account: Account) -> str | None:
    target = account.target
    if account.enabled is not True or account.authorized is not True or target not in task.approved:
        return "unauthorized"
    if any(target not in owners for owners in (task.mannequin, task.front, task.back)):
        return "ownership"
    if account.health != "healthy":
        return "unhealthy"
    if type(account.remaining) is not int or account.remaining < 1:
        return "quota"
    if account.busy is not False:
        return "busy"
    return None


def advise(task: Task, accounts: tuple[Account, ...], window: Window) -> Advice:
    """只对已确认可提交的任务给出一个候选。每次领取后须刷新全池快照。"""
    if task.status != "ready" or not task.key.strip():
        return Advice(task.key, "not_ready")
    if window.limit <= 0:
        return Advice(task.key, window.reason)
    seen: set[str] = set()
    total = 0
    candidates: list[tuple[int, Target]] = []
    rejected: list[tuple[Target, str]] = []
    for account in accounts:
        target = account.target
        load = account.in_flight
        if (
            not target.account.strip()
            or not target.project.strip()
            or target.account.strip().casefold() in seen
            or type(load) is not int
            or load < 0
        ):
            return Advice(task.key, "invalid_pool")
        seen.add(target.account.strip().casefold())
        total += load
        reason = _reject(task, account)
        if reason:
            rejected.append((target, reason))
        else:
            candidates.append((load, target))
    exclusions = tuple(sorted(rejected))
    if total >= window.limit:
        return Advice(task.key, "capacity", rejected=exclusions)
    if not candidates:
        return Advice(task.key, "no_candidate", rejected=exclusions)
    return Advice(task.key, "selected", min(candidates)[1], exclusions)
