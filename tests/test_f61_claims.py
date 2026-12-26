"""领取入口与恢复入口共享同一份临时账本，不使用真实配置或网络。"""

import asyncio
import multiprocessing
import sqlite3
import threading
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from gflow_cli.f61_assets import Target
from gflow_cli.f61_claims import ClaimQueue, Entry
from tests._f61_claim_child import A, B

ONE = Entry("one", "first", "衣", "蓝", "v1", frozenset({A, B}))
TWO = replace(ONE, key="two", batch="second")


@pytest.fixture
def q(tmp_path):
    queue = ClaimQueue(tmp_path / "queue.db")
    for item in (ONE, TWO, replace(TWO, key="three", version="v2")):
        queue.register(item)
    return queue


def test_immutable(q):
    assert q.attempt("one") is None
    assert q.entry("one") == ONE
    q.register(ONE)
    for changed in (
        dict(key="ONE"),
        dict(batch="x"),
        dict(targets=frozenset({B})),
        dict(color="黑"),
        dict(version="V1"),
        dict(key=" "),
        dict(style=" x"),
        dict(targets=frozenset()),
        dict(targets=frozenset({("x", "y")})),
    ):
        with pytest.raises(ValueError):
            q.register(replace(ONE, **changed))
    with pytest.raises(KeyError):
        q.status("missing")
    with pytest.raises(ValueError):
        q.result("one")
    assert q.entry("one") == ONE


async def test_denied(q):
    submit = AsyncMock()
    assert (
        await q.execute("one", Target("Alpha", "q"), submit=submit, download=AsyncMock())
        == "unauthorized"
    )
    submit.assert_not_awaited()
    assert q.status("one") == "ready"


async def test_cancel_during_prepare(q):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def wait(*args):
        entered.set()
        await release.wait()

    submit = AsyncMock()
    run = asyncio.create_task(
        q.execute("one", A, prepare=wait, submit=submit, download=AsyncMock())
    )
    await entered.wait()
    assert q.status("one") == "claimed"
    assert q.status("two") == "duplicate"
    assert await q.execute("three", A, submit=submit, download=AsyncMock()) == "busy"
    assert await q.recover("one", A, verify=AsyncMock(), download=AsyncMock()) == "busy"
    run.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await run
    verify = AsyncMock()
    assert await q.recover("one", B, verify=verify, download=AsyncMock()) == "unauthorized"
    assert await q.recover("one", A, verify=verify, download=AsyncMock()) == "ready"
    assert q.attempt("one") is None
    assert q.status("two") == "ready"
    submit.assert_not_awaited()
    verify.assert_not_awaited()
    assert (
        await q.execute(
            "two", B, submit=AsyncMock(return_value="m"), download=AsyncMock(return_value=b"ok")
        )
        == "done"
    )


async def test_interrupted_submit_can_be_reconciled_once(q, tmp_path):
    receipts = {}

    async def submit(key, target):
        assert q.status(key) == "pending"
        attempt = q.attempt(key)
        assert attempt.target == target
        receipts[attempt.token] = replace(attempt, media="m")
        raise asyncio.CancelledError

    download = AsyncMock(return_value=b"image")
    with pytest.raises(asyncio.CancelledError):
        await q.execute("one", A, submit=submit, download=download)
    assert await q.execute("one", B, submit=submit, download=download) == "not_ready"
    assert await q.execute("two", B, submit=submit, download=download) == "duplicate"
    assert (
        await q.execute("three", A, submit=AsyncMock(return_value="other"), download=download)
        == "busy"
    )
    download.reset_mock()

    async def lookup(attempt):
        return receipts[attempt.token]

    reopened = ClaimQueue(tmp_path / "queue.db")
    assert await reopened.recover("one", A, verify=lookup, download=download) == "done"
    assert await q.recover("one", A, verify=lookup, download=download) == "not_ready"
    assert await q.execute("two", B, submit=submit, download=download) == "duplicate"
    download.assert_awaited_once_with("one", A, "m")
    assert q.result("one") == b"image"
    assert (
        await q.execute("three", A, submit=AsyncMock(return_value="other"), download=download)
        == "done"
    )
    assert len(receipts) == 1
    with sqlite3.connect(tmp_path / "queue.db") as db:
        db.execute("UPDATE claims SET image=? WHERE task='one'", (b"changed",))
    with pytest.raises(ValueError):
        reopened.result("one")


@pytest.mark.parametrize(
    "change",
    [
        dict(target=B),
        dict(target=Target(A.account, "other")),
        dict(token="old"),
        dict(key="two"),
        dict(media="other"),
        dict(media=None),
    ],
)
async def test_unverified_owner_never_fetches(q, change):
    with pytest.raises(TimeoutError):
        await q.execute(
            "one",
            A,
            submit=AsyncMock(return_value="m"),
            download=AsyncMock(side_effect=TimeoutError),
        )
    original = q.attempt("one")
    assert original.media == "m"
    fetch = AsyncMock()
    verify = AsyncMock(return_value=replace(original, **change))
    assert await q.recover("one", A, verify=verify, download=fetch) == "manual"
    assert q.attempt("one") == original
    assert await q.recover("one", A, verify=verify, download=fetch) == "not_ready"
    fetch.assert_not_awaited()


@pytest.mark.parametrize("media", ["", "  ", None, "M"])
async def test_invalid_or_reused_media(q, media):
    download = AsyncMock(return_value=b"ok")
    await q.execute("three", B, submit=AsyncMock(return_value="m"), download=download)
    assert (
        await q.execute("one", A, submit=AsyncMock(return_value=media), download=download)
        == "manual"
    )
    download.assert_awaited_once_with("three", B, "m")
    assert q.status("one") == "manual"


async def test_download_only(q):
    submit = AsyncMock(return_value="file")
    with pytest.raises(OSError):
        await q.execute("one", A, submit=submit, download=AsyncMock(side_effect=OSError))
    verify = AsyncMock(return_value=q.attempt("one"))
    with pytest.raises(TimeoutError):
        await q.recover("one", A, verify=verify, download=AsyncMock(side_effect=TimeoutError))
    assert q.status("one") == "download"
    assert (
        await q.recover("one", A, verify=verify, download=AsyncMock(return_value=b"")) == "manual"
    )
    submit.assert_awaited_once()


def _race(path, key, target, barrier):
    queue = ClaimQueue(path)

    async def submit(job, owner):
        with (path.parent / "submissions").open("xb") as file:
            file.write(job.encode())
        return "media"

    barrier.wait(timeout=30)
    state = asyncio.run(
        queue.execute(key, target, submit=submit, download=AsyncMock(return_value=b"ok"))
    )
    assert state in {"done", "duplicate"}


def test_racing_processes(q, tmp_path):
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    runners = [
        ctx.Process(target=_race, args=(tmp_path / "queue.db", key, t, barrier))
        for key, t in (("one", A), ("two", B))
    ]
    for child in runners:
        child.start()
    for child in runners:
        child.join(40)
        assert child.exitcode == 0
    assert sorted(q.status(k) for k in ("one", "two")) == ["done", "duplicate"]
    assert q.status((tmp_path / "submissions").read_text()) == "done"


async def test_prepare_cannot_silently_refuse(q):
    submit = AsyncMock()
    with pytest.raises(ValueError):
        await q.execute(
            "one", A, prepare=AsyncMock(return_value=False), submit=submit, download=AsyncMock()
        )
    submit.assert_not_awaited()


async def test_stale_claim(q, tmp_path):
    async def stale(*args):
        with sqlite3.connect(tmp_path / "queue.db") as db:
            db.execute("UPDATE claims SET token='replacement' WHERE task='one'")

    submit = AsyncMock()
    with pytest.raises(ValueError):
        await q.execute("one", A, prepare=stale, submit=submit, download=AsyncMock())
    submit.assert_not_awaited()


def _probe_busy(path):
    queue = ClaimQueue(path)
    queue.register(
        replace(ONE, key="different", style="new", targets=frozenset({Target("alpha", "q")}))
    )
    other = asyncio.run(
        queue.execute(
            "different",
            Target("alpha", "q"),
            submit=AsyncMock(return_value="other"),
            download=AsyncMock(return_value=b"ok"),
        )
    )
    assert other == "busy"
    retry = asyncio.run(
        queue.recover(
            "one",
            A,
            verify=AsyncMock(return_value=queue.attempt("one")),
            download=AsyncMock(return_value=b"retry"),
        )
    )
    assert retry == "busy"


@pytest.mark.parametrize("phase", ["submit", "download", "verify", "recover"])
async def test_timeout_holds_lease_until_worker_stops(q, tmp_path, phase):
    started = asyncio.Event()
    release = threading.Event()

    async def block(*args):
        started.set()
        assert await asyncio.to_thread(release.wait, 20)
        return {"submit": "media", "verify": args[0]}.get(phase, b"result")

    submit = AsyncMock(return_value="media")
    download = AsyncMock(return_value=b"result")
    if phase in ("verify", "recover"):
        with pytest.raises(OSError):
            await q.execute("one", A, submit=submit, download=AsyncMock(side_effect=OSError))
        op = q.recover(
            "one",
            A,
            verify=block if phase == "verify" else AsyncMock(return_value=q.attempt("one")),
            download=block if phase == "recover" else download,
        )
    else:
        op = q.execute(
            "one",
            A,
            submit=block if phase == "submit" else submit,
            download=block if phase == "download" else download,
        )

    run = asyncio.create_task(op)
    await asyncio.wait_for(started.wait(), 5)
    timer = asyncio.create_task(asyncio.wait_for(run, 0))
    try:
        while not run.cancelling() and not run.done():
            await asyncio.sleep(0)
        await asyncio.sleep(0)
        run.cancel()
        await asyncio.sleep(0)
        ctx = multiprocessing.get_context("spawn")
        child = ctx.Process(target=_probe_busy, args=(tmp_path / "queue.db",))
        child.start()
        await asyncio.to_thread(child.join, 10)
    finally:
        release.set()
        with pytest.raises(TimeoutError):
            await timer
    assert child.exitcode == 0
    assert q.status("one") == ("download" if phase in ("submit", "verify") else "done")
    download.assert_not_awaited()
    if phase in ("download", "recover"):
        assert q.result("one") == b"result"
    assert await q.execute(
        "three", A, submit=AsyncMock(return_value="after"), download=download
    ) == ("busy" if phase in ("submit", "verify") else "done")


async def test_recheck_owner_after_verification(q, tmp_path):
    with pytest.raises(OSError):
        await q.execute(
            "one",
            A,
            submit=AsyncMock(return_value="media"),
            download=AsyncMock(side_effect=OSError),
        )

    async def verify(current):
        with sqlite3.connect(tmp_path / "queue.db") as db:
            db.execute("UPDATE claims SET token='other' WHERE task='one'")
        return current

    download = AsyncMock(return_value=b"wrong")
    with pytest.raises(ValueError):
        await q.recover("one", A, verify=verify, download=download)
    download.assert_not_awaited()


async def test_unresolved_account_after_restart(q, tmp_path):
    with pytest.raises(TimeoutError):
        await q.execute("one", A, submit=AsyncMock(side_effect=TimeoutError), download=AsyncMock())
    reopened = ClaimQueue(tmp_path / "queue.db")
    submit = AsyncMock(return_value="new")
    download = AsyncMock(return_value=b"ok")
    assert await reopened.execute("three", A, submit=submit, download=download) == "busy"
    submit.assert_not_awaited()
    assert (
        await reopened.recover("one", A, verify=AsyncMock(return_value=None), download=download)
        == "manual"
    )
    assert await reopened.execute("three", A, submit=submit, download=download) == "busy"
    assert await reopened.execute("three", B, submit=submit, download=download) == "done"


@pytest.mark.asyncio
async def test_claim_duplicate_media_not_published(q):
    from gflow_cli.f61_claims import _ledger

    ledger = _ledger(A, "other")
    ledger.begin()
    ledger.finish("media")
    assert (
        await q.execute(
            "one", A, submit=AsyncMock(return_value="media"), download=AsyncMock(return_value=b"x")
        )
        == "manual"
    )
    assert q.status("one") == "manual"
    assert ledger.blocked()


def test_claim_rejects_email(q):
    with pytest.raises(ValueError):
        q.register(replace(ONE, key="email", targets=frozenset({Target("demo@example.org", "p")})))
