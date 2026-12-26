"""临时索引、合成图、模拟执行器和队列联调。"""

import asyncio
from dataclasses import replace
from hashlib import sha256
from uuid import UUID

import pytest
from PIL import Image

from gflow_cli.f61 import Reference
from gflow_cli.f61_assets import Asset, Target
from gflow_cli.f61_claims import ClaimQueue, Entry
from gflow_cli.f61_dispatch import audit, dispatch
from gflow_cli.f61_rebuild import Scope, inspect_target, rebuild
from gflow_cli.f61_runtime import Monitor, Process, Snapshot
from gflow_cli.f61_scheduling import Account, Budget, Window
from gflow_cli.f61_sync import Entry as Media

A, B = (Target(str(i) * 64, str(UUID(int=i))) for i in (1, 2))
SCOPE = Scope(frozenset({A, B}), frozenset(), frozenset())
POOL = tuple(Account(t, True, True, "healthy", 39, False, 0) for t in (A, B))
BUDGET = Budget({"rss": 100, "descendants": 2}, 2, 1)


def sample():
    root = Process(1, 1, 0, 20)
    return Monitor("test", root, lambda: Snapshot({1: 0}, {1: root}.__getitem__, None, 2)).sample(
        "poll"
    )


def setup(tmp_path, n):
    def ref(i):
        path = tmp_path / f"synthetic-{i}.png"
        Image.new("RGB", (2, 2), (i, 0, 0)).save(path)
        return Reference(path=path, sha256=sha256(path.read_bytes()).hexdigest())

    queue = ClaimQueue(tmp_path / "claims.sqlite")
    assets = [Asset(ref(0), "common", "shared", "neutral", "v1", 1)]
    owners = {}
    keys = []
    for i in range(n):
        key = f"item-{i}"
        keys.append(key)
        owners[key, "blue"] = {(A, B)[i % 2].account}
        for j, role in enumerate(("front", "back"), 1):
            assets.append(Asset(ref(2 * i + j), role, key, "blue", "v1", 1))
        queue.register(Entry(key, "batch", key, "blue", "v1", SCOPE.authorized))
    return queue, keys, assets, owners


@pytest.fixture
async def batch(tmp_path, request):
    queue, keys, assets, owners = setup(tmp_path, getattr(request, "param", 4))
    with rebuild(SCOPE, assets, owners) as index:
        with index.transaction():
            for target in (A, B):
                for h in index.jobs(target):
                    index.track(target, h, h, h, "", "receipt")
                    index.select(target, h, h)
            index.db.execute("UPDATE sync_jobs SET status='ready'")
        reports = {}
        for target in (A, B):
            rows = {h: Media(h, h, "") for h in index.jobs(target)}
            reports[target] = await audit(SCOPE, index, target, rows)
        yield (
            queue,
            dict(
                queue=queue,
                index=index,
                keys=keys,
                common=assets[0].source.sha256,
                scope=SCOPE,
                reports=reports,
                accounts=POOL,
                budget=BUDGET,
                download=download,
            ),
        )


async def download(key, target, media):
    assert media == f"media-{key}"
    return b"image"


@pytest.mark.parametrize("batch", [78], indirect=True)
async def test_dual(batch):
    queue, options = batch
    live = set()
    seen = {}
    both = asyncio.Event()

    async def submit(key, target):
        assert target not in live and key not in seen
        live.add(target)
        seen[key] = target
        if len(live) == 2:
            both.set()
        if len(seen) in (2, 3):
            await asyncio.wait_for(both.wait(), 5)
        await asyncio.sleep(0)
        live.remove(target)
        return f"media-{key}"

    before = list(options["index"].db.iterdump())
    window = Window()
    for seq in range(41):
        window, results = await dispatch(
            **options, previous=window, sequence=seq, sample=sample(), submit=submit
        )
        assert len(results) <= 2
    assert both.is_set() and not live and not results
    assert seen == {key: (A, B)[i % 2] for i, key in enumerate(options["keys"])}
    assert all(queue.status(k) == "done" and queue.result(k) == b"image" for k in seen)
    assert before == list(options["index"].db.iterdump())


async def test_blocks_and_recovers(batch):
    queue, options = batch
    calls = []

    async def submit(key, target):
        calls.append((key, target))
        return f"media-{key}"

    window = Window()
    for seq, frame in enumerate(
        (
            None,
            replace(sample(), rss=100),
            replace(sample(), descendants=None),
            replace(sample(), root_alive=False),
            sample(),
            sample(),
        )
    ):
        options["scope"] = replace(SCOPE, paused_accounts=frozenset({A.account}))
        options["accounts"] = (POOL[0], replace(POOL[1], authorized=seq == 5))
        window, results = await dispatch(
            **options, previous=window, sequence=seq, sample=frame, submit=submit
        )
        assert window.limit == max(0, seq - 3)
        if seq < 5:
            assert not calls and not results
    assert calls == [("item-1", B)] and queue.status("item-0") == "ready"


async def test_pending_and_missing_asset(batch):
    queue, options = batch

    async def fail(key, target):
        raise TimeoutError

    with pytest.raises(TimeoutError):
        await queue.execute("item-0", A, submit=fail, download=download)
    assert queue.status("item-0") == "pending"
    index = options["index"]
    index.assign("item-1", "blue", None)
    with index.transaction():
        index.select(A, options["common"], None)
    calls = []

    async def submit(key, target):
        calls.append(key)
        return f"media-{key}"

    await dispatch(**options, previous=Window(), sequence=1, sample=sample(), submit=submit)
    assert calls == ["item-3"] and queue.status("item-0") == "pending"


async def test_independent_error_and_replay(batch):
    queue, options = batch
    calls = []

    async def submit(key, target):
        calls.append(key)
        if target == A:
            raise TimeoutError
        return f"media-{key}"

    options["keys"] = ["item-0", "item-1", "item-0"]
    window, first = await dispatch(
        **options, previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    assert first == {"item-0": "error"}
    assert queue.status("item-0") == "pending"
    window, results = await dispatch(
        **options, previous=window, sequence=1, sample=sample(), submit=submit
    )
    assert calls == ["item-0", "item-1"] and results == {"item-1": "done"}


@pytest.mark.parametrize(
    "change", [{"in_flight": 1}, {"busy": True}, {"remaining": 0}, {"health": "restricted"}]
)
async def test_busy_or_unavailable(batch, change):
    _, options = batch
    calls = []

    async def submit(key, target):
        calls.append(target)
        return f"media-{key}"

    options["accounts"] = (replace(POOL[0], **change), POOL[1])
    window, _ = await dispatch(
        **options, previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    await dispatch(**options, previous=window, sequence=1, sample=sample(), submit=submit)
    assert A not in calls and B in calls


async def test_budget_and_failed_sibling(batch):
    queue, options = batch

    async def submit(key, target):
        if target == A:
            raise TimeoutError
        return f"media-{key}"

    options["budget"] = Budget({"rss": 10}, 2, 1)
    with pytest.raises(ValueError, match="descendants"):
        await dispatch(**options, previous=Window(), sequence=0, sample=sample(), submit=submit)
    options["budget"] = BUDGET
    keys = options.pop("keys")
    window, _ = await dispatch(
        **options, keys=[], previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    window, results = await dispatch(
        **options, keys=keys, previous=window, sequence=1, sample=sample(), submit=submit
    )
    assert results == {"item-0": "error", "item-1": "done"}
    assert queue.status("item-0") == "pending" and queue.status("item-1") == "done"


async def test_changed_owner_before_submit(batch):
    queue, options = batch
    calls = []

    async def submit(key, target):
        calls.append(key)
        options["index"].assign("item-1", "blue", None)
        return f"media-{key}"

    keys = options.pop("keys")
    first, _ = await dispatch(
        **options, keys=[], previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    _, results = await dispatch(
        **options, keys=keys, previous=first, sequence=1, sample=sample(), submit=submit
    )
    assert calls == ["item-0"] and results == {"item-0": "done", "item-1": "error"}
    assert queue.status("item-1") == "pending"


async def test_duplicate_across_batches(batch):
    queue, options = batch
    queue.register(Entry("other", "other", "item-0", "blue", "v1", SCOPE.authorized))
    calls = []

    async def submit(key, target):
        calls.append(key)
        return f"media-{key}"

    window, _ = await dispatch(
        **options, previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    options["keys"] = ["other", "item-2", "item-1"]
    _, results = await dispatch(
        **options, previous=window, sequence=1, sample=sample(), submit=submit
    )
    assert queue.status("other") == "duplicate"
    assert calls == ["item-0", "item-2", "item-1"]
    assert results == {"item-2": "done", "item-1": "done"}


@pytest.mark.parametrize(
    "status", ["blocked", "pending", "filing", "item", "media", "revoked", "moving", "copy"]
)
@pytest.mark.parametrize("late", [False, True])
async def test_unresolved_asset(batch, status, late):
    queue, options = batch
    index = options["index"]
    calls = []

    def block():
        with index.transaction():
            if status == "revoked":
                index.db.execute("UPDATE accounts SET authorized=0 WHERE account=?", (B.account,))
            elif status == "moving":
                index.db.execute(
                    "INSERT INTO plans VALUES(?,?,?,?,?)", ("plan", *B, "{}", "moving")
                )
            elif status == "copy":
                index.track(B, options["common"], "new-item", "new-media", "", "receipt")
                index.select(B, options["common"], "new-media")
            elif status in ("item", "media"):
                sql = {
                    "item": "UPDATE cloud_assets SET item='changed' WHERE account=? AND hash=?",
                    "media": "UPDATE cloud_assets SET media='changed' WHERE account=? AND hash=?",
                }
                index.db.execute(sql[status], (B.account, options["common"]))
            elif status == "blocked":
                index.db.execute(
                    "UPDATE sync_jobs SET status='blocked' WHERE account=? AND hash=?",
                    (B.account, options["common"]),
                )
            else:
                index.db.execute(
                    "INSERT INTO locations VALUES(?,?,?,?,?)", (*B, options["common"], "[]", status)
                )

    if not late:
        block()

    async def submit(key, target):
        calls.append(target)
        if late and target == A:
            block()
        return f"media-{key}"

    keys = options.pop("keys")
    first, _ = await dispatch(
        **options, keys=[], previous=Window(), sequence=0, sample=sample(), submit=submit
    )
    await dispatch(**options, keys=keys, previous=first, sequence=1, sample=sample(), submit=submit)
    assert calls == [A]
    assert queue.status("item-1") == ("pending" if late else "ready")


async def test_audit_identity_conflict(batch):
    queue, options = batch
    index = options["index"]
    rows = {h: Media(h, h, "") for h in index.jobs(A)}
    digest = options["common"]
    rows[digest] = Media("other", digest, "")
    assert (await inspect_target(SCOPE, index, A, rows)).plan[digest] == "conflict"
    options["reports"][A] = await audit(SCOPE, index, A, rows)
    calls = []

    async def submit(key, target):
        calls.append(target)
        return f"media-{key}"

    await dispatch(**options, previous=Window(), sequence=0, sample=sample(), submit=submit)
    assert calls == [B] and queue.status("item-0") == "ready"
