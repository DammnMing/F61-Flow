"""只读监测。所有 OS 级样例仅涉及本测试创建的无窗口进程。"""

import subprocess
import sys

import pytest

from gflow_cli.f61_runtime import Monitor, Process, Session, Snapshot

ROOT = Process(10, 100, 2, 10)
CHILD = Process(11, 101, 1, 20)


def test_tree_reuse_focus_and_orphan():
    frames = iter(
        [
            Snapshot({10: 1, 11: 10, 12: 1}, {10: ROOT, 11: CHILD}.__getitem__, 12, 300),
            Snapshot({10: 1, 11: 10}, {10: ROOT, 11: Process(11, 101, 2, 25)}.__getitem__, 11, 300),
            Snapshot(
                {10: 1, 11: 10, 13: 10},
                {10: Process(10, 200, 99, 99), 11: CHILD}.__getitem__,
                10,
                300,
            ),
            Snapshot({}, {}.__getitem__, None, 300),
        ]
    )
    monitor = Monitor("r", ROOT, lambda: next(frames))
    first = monitor.sample("start")
    assert first.rss == 30 and first.cpu_seconds == 0
    second = monitor.sample("work", "a")
    assert (second.run_id, second.task_key, second.phase) == ("r", "a", "work")
    assert second.cpu_seconds == 1 and second.rss_delta == 5
    assert second.focus_entries == 1 and second.focus_switches == 1
    orphan = monitor.sample("exit")
    assert orphan.root_alive is False and orphan.descendants == 1
    assert orphan.peak_rss == 35 and orphan.focus_entries == 1
    end = monitor.sample("exit")
    assert end.descendants == 0 and end.rss == 0 and end.focused is None


def test_fault_does_not_stop_task_or_report_clean_exit():
    def broken():
        raise RuntimeError("private")

    monitor = Monitor("r", ROOT, broken)
    completed = []
    for key in ("a", "b"):
        row = monitor.sample("work", key)
        completed.append(key)
        assert row.descendants is None and row.root_alive is None
        assert "private" not in repr(row)
    assert completed == ["a", "b"] and row.failures == 2


def test_unreadable_child_and_pid_replacement():
    frames = iter(
        [
            Snapshot({10: 1, 11: 10}, {10: ROOT, 11: CHILD}.__getitem__, 10, 300),
            Snapshot({11: 10}, {}.__getitem__, 11, 300),
            Snapshot({11: 10}, {11: Process(11, 202, 55, 9)}.__getitem__, 11, 300),
        ]
    )
    monitor = Monitor("r", ROOT, lambda: next(frames))
    assert monitor.sample("start").focused
    assert monitor.sample("idle").rss is None
    assert monitor.sample("exit").descendants == 0


def test_lifecycle():
    session = Session(idle_seconds=10)
    assert not session.release_due(100) and session.starts == 0
    session.observe("start", 100, "a")
    session.observe("idle", 101)
    assert not session.release_due(110)
    session.observe("reuse", 110, "b")
    assert not session.release_due(120)
    session.observe("idle", 121)
    assert session.release_due(131)
    session.observe("release", 131)
    assert session.idle_releases == 1 and not session.release_due(150)
    assert session.reuse_rate == 0.5
    session.observe("start", 151)
    session.observe("restart", 152, "c")
    assert session.unrequested_starts == 1 and session.restarts == 1


@pytest.mark.skipif(sys.platform != "win32", reason="Windows 进程树")
def test_hidden_tree_and_idle_release(monkeypatch):
    from unittest.mock import Mock

    from gflow_cli import f61_runtime_win as win
    from gflow_cli.f61_runtime_win import attach, read_process

    desktop = Mock()
    desktop.GetForegroundWindow.return_value = None
    monkeypatch.setattr(win, "_user", desktop)
    script = """
import subprocess, sys
with subprocess.Popen([sys.executable, '-I', '-c', 'print(1, flush=True); input()'],
                      stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                      creationflags=subprocess.CREATE_NO_WINDOW) as child:
    assert child.stdout.readline().strip() == b"1"
    print(child.pid, flush=True)
    input()
    child.communicate(b'\\n', timeout=5)
"""
    session = Session(idle_seconds=3)
    with subprocess.Popen(
        [sys.executable, "-I", "-c", script],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        creationflags=subprocess.CREATE_NO_WINDOW,
    ) as p:
        try:
            child_pid = int(p.stdout.readline())
            session.observe("start", 0, "a")
            monitor = attach("r", p.pid)
            assert monitor is not None
            row = monitor.sample("start")
            assert (
                row.root_alive and row.descendants >= 1 and row.rss >= read_process(child_pid).rss
            )
            session.observe("idle", 1)
            assert session.release_due(4)
        finally:
            p.communicate(b"\n", timeout=10)
    session.observe("release", 4)
    end = monitor.sample("exit")
    assert desktop.GetForegroundWindow.call_count == 2
    assert row.focused is None and end.focused is None
    assert p.returncode == 0 and end.root_alive is False and end.descendants == 0


def test_no_work_and_repeated_idle_ticks():
    session = Session(idle_seconds=5)
    for now in range(8):
        session.observe("idle", now)
        assert not session.release_due(now)
    assert session.starts == 0 and session.reuse_rate is None
    session.observe("start", 8, "a")
    for now in range(9, 15):
        session.observe("idle", now)
    assert session.release_due(14)
    session.observe("release", 14)
    session.observe("reuse", 15, "b")
    assert session.invalid_reuses == 1 and session.reuses == 0


def test_attach_failure_is_safe(monkeypatch):
    from gflow_cli import f61_runtime_win as win

    def failed(pid):
        raise OSError

    monkeypatch.setattr(win, "read_process", failed)
    assert win.attach("r", 123) is None


def test_new_children_and_focus_gaps():
    frames = iter(
        [
            Snapshot({10: 1}, {10: ROOT}.__getitem__, 12, 300),
            Snapshot(
                {10: 1, 11: 10, 13: 10},
                {10: ROOT, 11: CHILD, 13: Process(13, 99, 999, 90)}.__getitem__,
                None,
                300,
            ),
            Snapshot({10: 1, 11: 10}, {10: ROOT, 11: CHILD}.__getitem__, 10, 300),
        ]
    )
    monitor = Monitor("r", ROOT, lambda: next(frames))
    monitor.sample("start")
    row = monitor.sample("work")
    assert row.cpu_seconds == 1 and row.descendants == 1
    assert monitor.sample("exit").focus_entries == 0


def test_descendant_can_inherit_dead_root_pid():
    frames = iter(
        [
            Snapshot({10: 1, 11: 10}, {10: ROOT, 11: CHILD}.__getitem__, 10, 300),
            Snapshot(
                {11: 10, 10: 11}, {10: Process(10, 201, 0, 7), 11: CHILD}.__getitem__, 10, 300
            ),
        ]
    )
    monitor = Monitor("r", ROOT, lambda: next(frames))
    monitor.sample("start")
    end = monitor.sample("exit")
    assert end.root_alive is False and end.descendants == 2 and end.rss == 27


def test_candidate_replaced_after_snapshot_is_missing():
    frames = iter(
        [
            Snapshot({10: 1}, {10: ROOT}.__getitem__, 20, 300),
            Snapshot(
                {10: 1, 11: 10},
                {10: ROOT, 11: Process(11, 201, 22, 77)}.__getitem__,
                11,
                captured_at=200,
            ),
            Snapshot({10: 1, 11: 20}, {10: ROOT}.__getitem__, 11, 300),
        ]
    )
    monitor = Monitor("r", ROOT, lambda: next(frames))
    monitor.sample("start")
    missing = monitor.sample("work")
    assert missing.failures == 1 and missing.rss is None and missing.focused is None
    end = monitor.sample("exit")
    assert end.cpu_seconds == 0 and end.peak_rss == 10 and end.focus_entries == 0


def test_unattributed_reuse_interrupts_idle_timer():
    session = Session(idle_seconds=10)
    session.observe("start", 0, "a")
    session.observe("idle", 1)
    session.observe("reuse", 9)
    session.observe("idle", 10)
    assert session.invalid_reuses == 1 and session.reuses == 0
    assert not session.release_due(11)
    assert session.release_due(20)
