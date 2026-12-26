"""分段补图只复用第二轮确认过的素材和回执。"""

from hashlib import sha256
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from PIL import Image

from gflow_cli import f61_queue as q
from gflow_cli.f61 import Batch
from gflow_cli.f61_assets import Index, Target
from gflow_cli.f61_cloud import register_batch


@pytest.fixture
def setup(tmp_path):
    rows = []
    for i in range(5):
        row = dict(key=f"k{i}", version="v1", prompt="复核", prompt_version="v1")
        for j, role in enumerate(("mannequin", "front", "back")):
            path = tmp_path / f"{i}-{j}.png"
            Image.new("RGB", (3, 3), (i, j, 1)).save(path)
            row[role] = dict(path=path, sha256=sha256(path.read_bytes()).hexdigest())
        rows.append(row)
    batch = Batch.model_validate(
        dict(profile="local", account_sha256="0" * 64, project=uuid4(), jobs=rows)
    )
    db = Index(tmp_path / "test.db")
    t = Target(batch.account_sha256, str(batch.project))
    db.configure(t, enabled=True, authorized=True)
    register_batch(db, batch)
    root = tmp_path / "review"
    queue = q.Queue(approved=batch, held=tuple(f"k{i}" for i in range(5, 11)))
    yield queue, root, db
    db.close()


def test_freeze(setup):
    queue, root, _ = setup
    queue.freeze(root)
    queue.freeze(root)
    assert q.Queue.load(root) == queue
    with pytest.raises(ValueError):
        queue.model_copy(update={"held": ()}).freeze(root)
    with pytest.raises(ValueError):
        q.Queue(approved=queue.approved, held=("K1",))
    assert q.Queue.load(root) == queue


@pytest.mark.asyncio
async def test_stop_ambiguous(setup, monkeypatch):
    queue, root, db = setup
    queue.freeze(root)
    runner = AsyncMock()
    monkeypatch.setattr(q, "run_batch", runner)
    for limit in (True, -1, 6, 0):
        with pytest.raises(ValueError):
            await q.run_segment(queue, root, db, limit=limit)
    (root / "job-k0").mkdir()
    with pytest.raises(ValueError, match="对账"):
        await q.run_segment(queue, root, db, limit=2)
    runner.assert_not_awaited()


def test_conflicting_import_and_receipt_gap(setup, monkeypatch):
    queue, root, db = setup
    queue.freeze(root)
    first, *others = queue.approved.jobs
    for change in ({"prompt": "已改变"}, {"key": first.key.upper()}, {"back": others[0].mannequin}):
        jobs = (first.model_copy(update=change), *others)
        altered = q.Queue(approved=queue.approved.model_copy(update={"jobs": jobs}))
        with pytest.raises(ValueError, match="冻结"):
            altered.freeze(root)
        with pytest.raises(ValueError, match="授权清单"):
            altered.remaining(root, db)
    monkeypatch.setattr(q, "_preflight", lambda *_: ([first], set()))
    with pytest.raises(ValueError, match="顺序"):
        queue.remaining(root, db)


def test_unclosed_run_stops_before_next_job(setup):
    queue, root, db = setup
    queue.freeze(root)
    (root / "run-interrupted").mkdir()
    with pytest.raises(ValueError, match="对账"):
        queue.remaining(root, db)


def test_different_key_does_not_replace_existing_candidate(setup):
    queue, root, db = setup
    queue.freeze(root)
    batch = queue.approved
    db.db.execute(
        """INSERT INTO results VALUES(?,?,'old','k0','默认','v1','m','w','r','pending')""",
        (batch.account_sha256, str(batch.project)),
    )
    with pytest.raises(ValueError, match="对账"):
        queue.remaining(root, db)


def test_unresolved_same_photos_under_another_key(setup):
    queue, root, db = setup
    queue.freeze(root)
    batch = queue.approved
    target = Target(batch.account_sha256, str(batch.project))
    db.db.execute("INSERT INTO tasks VALUES(?,?,'old','intent','pending')", target)
    for slot, ref in enumerate(batch.jobs[0].refs):
        media = str(uuid4())
        db.track(target, ref.sha256, str(uuid4()), media, "ref", "test")
        db.db.execute("INSERT INTO uses VALUES(?,?,'old',?,?,'prepared')", (*target, slot, media))
    with pytest.raises(ValueError, match="对账"):
        queue.remaining(root, db)
