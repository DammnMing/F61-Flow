"""离线验证同账号任务复用与跨入口提交隔离。"""

import asyncio
from unittest.mock import AsyncMock

import pytest

from gflow_cli.errors import ConfigurationError
from gflow_cli.f61_resident import AccountLedger, cohort


def test_shared_ledger(tmp_path):
    ledger = AccountLedger(tmp_path, "owner", "batch:one")
    ledger.begin()
    other = AccountLedger(tmp_path, "owner", "mcp:two")
    with pytest.raises(ConfigurationError):
        other.check()
    with pytest.raises(ConfigurationError):
        other.begin()
    with pytest.raises(ConfigurationError):
        other.finish("wrong")
    ledger.finish("image")
    with pytest.raises(ConfigurationError):
        ledger.begin()
    other.begin()
    AccountLedger(tmp_path, "other", "batch:one").begin()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [False, True])
async def test_cohort(change):
    lock = asyncio.Lock()
    opened = asyncio.Event()
    release = asyncio.Event()
    clients = [AsyncMock(), AsyncMock()]

    async def job(i):
        async with cohort(lock) as group:
            async with group.borrow(clients[i], (i if change else 0,)) as c:
                assert c is clients[i if change else 0].__aenter__.return_value
                opened.set()
                await release.wait()

    a = asyncio.create_task(job(0))
    await opened.wait()
    b = asyncio.create_task(job(1))
    await asyncio.sleep(0)
    release.set()
    await asyncio.gather(a, b)
    clients[0].__aexit__.assert_awaited_once()
    assert clients[1].__aenter__.await_count == int(change)


@pytest.mark.asyncio
async def test_failed_cohort():
    lock = asyncio.Lock()
    client = AsyncMock()
    with pytest.raises(TimeoutError):
        async with cohort(lock) as group:
            async with group.borrow(client, ("project",)):
                raise TimeoutError
    client.__aexit__.assert_awaited_once()
    assert not lock.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [False, True, "mismatch", "refused"])
@pytest.mark.parametrize("visibility", ["headless", "auto"])
async def test_mcp_image_queue(tmp_path, monkeypatch, failure, visibility):
    from unittest.mock import Mock
    from uuid import uuid4

    from gflow_cli.api.dto import GenerationCheckpoint
    from gflow_cli.config import get_settings
    from gflow_cli.mcp.tools import _execute_claimed
    from gflow_cli.worker import daemon
    from tests.worker.test_daemon import FakeFlowApiClient, FakeGeneratedImage

    db = tmp_path / "gflow.db"
    profile = get_settings().profile_subdir("demo")
    profile.mkdir(parents=True, exist_ok=True)
    (profile / ".gflow_account").write_text("sample@example.org")
    project = str(uuid4())
    client = FakeFlowApiClient()
    enter = AsyncMock(return_value=client)
    leave = AsyncMock()
    monkeypatch.setattr(FakeFlowApiClient, "__aenter__", enter)
    monkeypatch.setattr(FakeFlowApiClient, "__aexit__", leave)
    monkeypatch.setattr(daemon, "FlowApiClient", Mock(return_value=client))

    async def generate(*, req, on_checkpoint, **kwargs):
        on_checkpoint(GenerationCheckpoint("submit_attempted"))
        await asyncio.sleep(0)
        if failure == "refused":
            on_checkpoint(GenerationCheckpoint("submit_refused"))
            pytest.fail("拒绝后不可继续")
        if failure is True:
            raise TimeoutError
        media = str(uuid4())
        on_checkpoint(
            GenerationCheckpoint("remote_started", media_ids=(media,), workflow_ids=("wf",))
        )
        return FakeGeneratedImage(str(uuid4()) if failure == "mismatch" else media)

    client.generate_image.side_effect = generate

    async def reuse(client, request, *, generate, **kwargs):
        return await generate(request), request

    monkeypatch.setattr(daemon, "generate_reusing_uploads", reuse)
    worker = daemon.FlowWorker("demo", str(db))
    worker.db.conn.execute(
        "INSERT INTO profiles(name,profile_dir,first_seen_at) "
        "VALUES ('demo',?,'2026-12-01T00:00:00Z')",
        (str(profile),),
    )
    tasks = ["one", "two"]
    try:
        for name in tasks:
            worker.repo.enqueue_task(
                task_id=name,
                profile_name="demo",
                task_type="i2i",
                payload=dict(
                    prompt=name,
                    aspect="9:16",
                    count=1,
                    project_id=project,
                    model="nano3",
                    ref_paths=[str(tmp_path / f"{i}.jpg") for i in range(5)],
                    browser_visibility=visibility,
                ),
            )
        await asyncio.gather(*(_execute_claimed("demo", name, db) for name in tasks))
        rows = [worker.repo.get_task(name) for name in tasks]
        assert client.generate_image.await_count == (1 if failure else 2), [r.error for r in rows]
        assert (
            enter.await_count
            == leave.await_count
            == (1 if failure or visibility == "headless" else 2)
        )
        if failure:
            assert rows[1].status == "failed"
        else:
            assert [r.status for r in rows] == ["completed", "completed"]
    finally:
        worker.close()


@pytest.mark.asyncio
async def test_profile_interleave():
    from gflow_cli.f61_resident import ProfileLock

    lock = ProfileLock()
    client = AsyncMock()
    async with cohort(lock) as group:
        async with group.borrow(client, ("project",)):
            pass

        async def other():
            async with lock:
                client.__aexit__.assert_awaited_once()

        use = asyncio.create_task(other())
        following = asyncio.create_task(next_job(lock))
        await asyncio.sleep(0)
    await asyncio.gather(use, following)


async def next_job(lock):
    async with cohort(lock):
        pass


@pytest.mark.asyncio
async def test_cross_entry(tmp_path):
    from hashlib import sha256

    from gflow_cli.config import get_settings
    from gflow_cli.f61_assets import Target
    from gflow_cli.f61_claims import ClaimQueue, Entry

    owner = "example@example.org"
    t = Target(sha256(owner.encode()).hexdigest(), "p")
    ledger = AccountLedger(get_settings().home, t.account, "mcp:1")
    q = ClaimQueue(tmp_path / "q.db")
    q.register(Entry("a", "b", "c", "d", "e", frozenset({t})))
    submit = AsyncMock(side_effect=TimeoutError)
    ledger.begin()
    assert await q.execute("a", t, submit=submit, download=AsyncMock()) == "busy"
    submit.assert_not_called()
    ledger.finish("result")
    with pytest.raises(TimeoutError):
        await q.execute("a", t, submit=submit, download=AsyncMock())
    with pytest.raises(ConfigurationError):
        AccountLedger(get_settings().home, t.account, "batch:other").check()


def test_conflicting_result(tmp_path):
    import sqlite3

    a = AccountLedger(tmp_path, "a", "a")
    a.begin("first")
    with pytest.raises(ConfigurationError):
        a.reconcile("media", "unrelated")
    a.reconcile("media", "first")
    a.reconcile("media", "first")
    b = AccountLedger(tmp_path, "a", "b")
    b.begin("next")
    with pytest.raises(sqlite3.IntegrityError):
        b.finish("media")
    assert b.blocked()


@pytest.mark.asyncio
async def test_cancel_between_claim_and_client_release(tmp_path):
    from gflow_cli.worker.daemon import FlowWorker

    worker = FlowWorker("demo", str(tmp_path / "q.db"))
    try:
        worker.db.conn.execute(
            "INSERT INTO profiles(name,profile_dir,first_seen_at) "
            "VALUES ('demo','demo','2026-12-01T00:00:00Z')"
        )
        worker.repo.enqueue_task(
            task_id="x",
            profile_name="demo",
            task_type="t2i",
            payload={"prompt": "x", "aspect": "16:9", "count": 1},
        )
        worker.resident = AsyncMock()
        worker.resident.close.side_effect = asyncio.CancelledError
        with worker.repo.hold_task("x", claimant="mcp:demo") as row:
            with pytest.raises(asyncio.CancelledError):
                await worker.run_task(row)
        assert worker.repo.get_task("x").status == "failed"
    finally:
        worker.close()


@pytest.mark.asyncio
async def test_manual_download_keeps_other_entry_blocked(tmp_path):
    from gflow_cli.config import get_settings
    from gflow_cli.f61_assets import Target
    from gflow_cli.f61_claims import ClaimQueue, Entry

    t = Target("a" * 64, "p")
    q = ClaimQueue(tmp_path / "q.db")
    q.register(Entry("a", "b", "c", "d", "e", frozenset({t})))
    assert (
        await q.execute(
            "a", t, submit=AsyncMock(return_value="m"), download=AsyncMock(return_value=b"")
        )
        == "manual"
    )
    assert AccountLedger(get_settings().home, t.account, "mcp:other").blocked()


@pytest.mark.asyncio
async def test_cancelled_waiter_closes_under_lock():
    from gflow_cli.f61_resident import ProfileLock

    lock = ProfileLock()
    client = AsyncMock()

    async def closing(*args):
        assert lock.locked()

    client.__aexit__.side_effect = closing
    async with cohort(lock) as group:
        async with group.borrow(client, ("p",)):
            pass
        pending = asyncio.create_task(next_job(lock))
        await asyncio.sleep(0)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    client.__aexit__.assert_awaited_once()
    assert not lock.locked()


@pytest.mark.asyncio
async def test_ordinary_image_rechecks_before_submit(tmp_path):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from gflow_cli.api.dto import GenerationCheckpoint
    from gflow_cli.f61_resident import image_scope

    profile = tmp_path / "demo"
    profile.mkdir()
    owner = "demo@example.org"
    (profile / ".gflow_account").write_text(owner)
    task = SimpleNamespace(task_type="t2i", task_id="abc", payload={})
    observe = Mock()
    async with image_scope(
        None, task, profile, "p", 0, None, None, tmp_path, observe, AsyncMock()
    ) as (_, track, _receipt):
        AccountLedger(tmp_path, owner, "other").begin()
        with pytest.raises(ConfigurationError):
            track(GenerationCheckpoint("submit_attempted"))
        observe.assert_not_called()
