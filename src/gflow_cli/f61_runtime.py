"""单执行器只读统计。调用方按顺序传入会话事件和采样点。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping


@dataclass(frozen=True)
class Process:
    pid: int
    born: int
    cpu_seconds: float
    rss: int


@dataclass(frozen=True)
class Snapshot:
    parents: Mapping[int, int]
    read: Callable[[int], Process]
    foreground: int | None
    captured_at: int

    def checked(self, pid: int) -> Process:
        process = self.read(pid)
        if process.pid != pid or process.born > self.captured_at:
            raise ProcessLookupError
        return process


@dataclass(frozen=True)
class Sample:
    run_id: str
    phase: str
    task_key: str | None
    failures: int
    root_alive: bool | None = None
    descendants: int | None = None
    cpu_seconds: float | None = None
    rss: int | None = None
    peak_rss: int | None = None
    rss_delta: int | None = None
    focused: bool | None = None
    focus_entries: int = 0
    focus_switches: int = 0


class Monitor:
    """以 PID 和创建时间绑定，保留已知后代以便根退出后继续观测。"""

    def __init__(self, run_id: str, root: Process, capture: Callable[[], Snapshot]) -> None:
        self.run_id = run_id
        self._root = root
        self._capture = capture
        self._known = {root.pid: root}
        self._baseline: int | None = None
        self._peak = self._entries = self._switches = self._failures = 0
        self._cpu = 0.0
        self._foreground: int | None = None
        self._focused: bool | None = None

    def _tree(self, frame: Snapshot) -> dict[int, Process]:
        children: dict[int, list[int]] = {}
        for pid, parent in frame.parents.items():
            children.setdefault(parent, []).append(pid)
        live: dict[int, Process] = {}
        for pid, previous in self._known.items():
            if pid in frame.parents:
                current = frame.checked(pid)
                if current.born == previous.born:
                    live[pid] = current
        pending = list(live.values())
        while pending:
            parent = pending.pop()
            for pid in children.get(parent.pid, ()):
                if pid in live:
                    continue
                child = frame.checked(pid)
                if child.born >= parent.born:
                    live[pid] = child
                    pending.append(child)
        return live

    def sample(self, phase: str, task_key: str | None = None) -> Sample:
        try:
            frame = self._capture()
            live = self._tree(frame)
            rss = sum(p.rss for p in live.values())
            delta = sum(
                max(0.0, p.cpu_seconds - old.cpu_seconds)
                if (old := self._known.get(pid)) and old.born == p.born
                else p.cpu_seconds
                for pid, p in live.items()
            )
        except Exception:
            # 读取时退出、无权访问及外部探针故障均不得打断执行器。
            self._failures += 1
            self._foreground = self._focused = None
            return Sample(
                self.run_id,
                phase,
                task_key,
                self._failures,
                focus_entries=self._entries,
                focus_switches=self._switches,
            )
        if self._baseline is None:
            self._baseline = rss
        else:
            self._cpu += delta
        self._peak = max(self._peak, rss)
        self._known = live
        fg = frame.foreground
        focused = None if fg is None else fg in live
        if self._foreground is not None and fg is not None and fg != self._foreground:
            self._switches += 1
        if self._focused is False and focused:
            self._entries += 1
        self._foreground, self._focused = fg, focused
        root = live.get(self._root.pid)
        alive = root is not None and root.born == self._root.born
        return Sample(
            self.run_id,
            phase,
            task_key,
            self._failures,
            alive,
            len(live) - alive,
            self._cpu,
            rss,
            self._peak,
            rss - self._baseline,
            focused,
            self._entries,
            self._switches,
        )


@dataclass
class Session:
    """只核对会话事件。时间使用调用方的单调秒数。"""

    idle_seconds: float
    starts: int = 0
    reuses: int = 0
    invalid_reuses: int = 0
    restarts: int = 0
    unrequested_starts: int = 0
    idle_releases: int = 0
    _open: bool = False
    _idle: float | None = None

    @property
    def reuse_rate(self) -> float | None:
        total = self.starts + self.reuses
        return self.reuses / total if total else None

    def release_due(self, now: float) -> bool:
        return self._idle is not None and now - self._idle >= self.idle_seconds

    def observe(
        self,
        event: Literal["start", "restart", "reuse", "idle", "release"],
        now: float,
        task_key: str | None = None,
    ) -> None:
        if event == "idle":
            if self._open and self._idle is None:
                self._idle = now
            return
        if event == "release":
            self.idle_releases += int(self.release_due(now))
            self._open = False
        elif event == "reuse":
            if not self._open or not task_key:
                self.invalid_reuses += 1
                return
            self.reuses += 1
        elif event in ("start", "restart"):
            self._open = True
            self.starts += 1
            self.unrequested_starts += int(not task_key)
            self.restarts += int(event == "restart")
        self._idle = None
