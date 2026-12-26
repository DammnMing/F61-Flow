"""首轮离线回归。所有参考图和成图均为临时测试文件。"""

import asyncio
import json
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from PIL import Image

from gflow_cli import f61
from gflow_cli.api.dto import GeneratedImage, GenerationCheckpoint
from gflow_cli.config import get_settings

pytestmark = pytest.mark.asyncio


@pytest.fixture
def setup(tmp_path, monkeypatch, request):
    root = tmp_path / "待验收"
    profile = get_settings().profile_subdir("demo")
    profile.mkdir(parents=True)
    email = "sample@example.org"
    (profile / ".gflow_account").write_text(email)
    jobs = []
    for i in range(getattr(request, "param", 2)):
        row = dict(key=f"x{i}", version="1", prompt=f"衣服{i}", prompt_version="2")
        for j, role in enumerate(("mannequin", "front", "back")):
            path = tmp_path / f"{i}-{j}.png"
            Image.new("RGB", (20, 30), (20 * i, 40 * j, 60)).save(path)
            row[role] = dict(path=str(path), sha256=sha256(path.read_bytes()).hexdigest())
        jobs.append(row)
    data = dict(
        profile="demo",
        account_sha256=sha256(email.encode()).hexdigest(),
        project=str(uuid4()),
        jobs=jobs,
    )
    calls = []
    cdp = AsyncMock()
    cdp.send.return_value = {"processInfo": [{"id": 42, "type": "browser"}]}
    client = AsyncMock(relaunch_generation=0)
    client.page.context.browser.new_browser_cdp_session.return_value = cdp
    label = AsyncMock()
    label.count.return_value = 1
    label.get_attribute.return_value = email
    page = SimpleNamespace(url="https://flow.google.com/", locator=Mock(return_value=label))
    client.page.context.pages = [page]
    client.__aenter__.return_value = client
    client.get_credits.return_value = SimpleNamespace(credits=123)

    async def generate(*, project_id, req, on_checkpoint):
        i = len(calls)
        assert project_id == data["project"] and req.count == 1
        assert [p.read_bytes() for p in req.ref_paths] == [
            Path(jobs[i][k]["path"]).read_bytes()
            for k in ("mannequin", "front", "back")
            + (("bottom_front", "bottom_back") if "bottom_front" in jobs[i] else ())
        ]
        if i:
            assert len(list(root.glob("*/receipt.json"))) == i
        assert len(list(root.glob("*/intent.json"))) == i + 1
        calls.append(req.prompt)
        on_checkpoint(GenerationCheckpoint("submit_attempted"))
        req.on_bound(
            tuple("abcde"[: len(req.ref_paths)]),
            [
                {"reference_type": "media", "text": f"{p.stem}-abc123de{p.suffix}"}
                for p in req.ref_paths
            ],
        )
        on_checkpoint(
            GenerationCheckpoint("remote_started", media_ids=(str(i),), workflow_ids=("w",))
        )
        return GeneratedImage(str(i), "w", 1, req.prompt, None, "", "private", (160, 90))

    async def download(image, path, **kwargs):
        kwargs["on_attempt"]()
        Image.new(
            "RGB",
            (90, 160) if data.get("aspect") == "9:16" else (160, 90),
            (int(image.media_name), 0, 0),
        ).save(path, "PNG")
        return path

    client.generate_image.side_effect = generate
    client.download_image.side_effect = download
    factory = Mock(return_value=client)
    monkeypatch.setattr(f61, "FlowApiClient", factory)
    monkeypatch.setattr(f61.asyncio, "sleep", AsyncMock())
    return SimpleNamespace(**locals())


async def test_five_resident(setup):
    s = setup
    for j, job in enumerate(s.jobs):
        for k in ("bottom_front", "bottom_back"):
            path = s.root.parent / f"{j}-{k}.png"
            Image.new("RGB", (22, 33), (j, 33, len(k))).save(path)
            job[k] = dict(path=path, sha256=sha256(path.read_bytes()).hexdigest())
    s.data["aspect"] = "9:16"
    b = f61.Batch.model_validate(s.data)
    assert await f61.run_batch(b, s.root, authorized=2) == 2
    assert await f61.run_batch(b, s.root) == 0
    s.factory.assert_called_once()
    assert s.factory.call_args.kwargs["visibility"].value == "headless"
    s.client.__aexit__.assert_awaited_once()
    assert s.client.generate_image.await_args.kwargs["req"].aspect == f61.Aspect.PORTRAIT
    del s.jobs[0]["bottom_back"]
    with pytest.raises(ValueError):
        f61.Batch.model_validate(s.data)


async def test_serial(setup):
    s = setup
    batch = f61.Batch.model_validate(s.data)
    assert await f61.run_batch(batch, s.root, authorized=2) == 2
    assert await f61.run_batch(batch, s.root) == 0
    assert s.calls == ["衣服0", "衣服1"]
    s.factory.assert_called_once()
    assert s.factory.call_args.kwargs["transport"] == "ui_automation"
    s.client.__aexit__.assert_awaited_once()
    s.cdp.detach.assert_awaited_once()
    assert asyncio.sleep.await_args.args[0] >= 120
    for path in s.root.glob("*/receipt.json"):
        assert "private" not in path.read_text()
        assert json.loads(path.read_text())["pid"] == 42


@pytest.mark.parametrize(
    "bad", ["digest", "prompt", "control", "project", "key", "cap", "account", "image"]
)
async def test_all_before_network(setup, bad):
    s = setup
    if bad == "digest":
        s.jobs[1]["back"]["sha256"] = "0" * 64
    if bad == "prompt":
        s.jobs[1]["prompt"] = " "
    if bad == "control":
        s.jobs[1]["prompt"] = "\x1f"
    if bad == "project":
        s.data["project"] = ""
    if bad == "key":
        s.jobs[1]["key"] = "x0"
    if bad == "account":
        s.data["account_sha256"] = "0" * 64
    if bad == "image":
        ref = s.jobs[1]["front"]
        Path(ref["path"]).write_bytes(b"bad")
        ref["sha256"] = sha256(b"bad").hexdigest()
    with pytest.raises((ValueError, OSError)):
        await f61.run_batch(
            f61.Batch.model_validate(s.data), s.root, authorized=1 if bad == "cap" else 2
        )
    s.factory.assert_not_called()


@pytest.mark.parametrize("error", [RuntimeError, asyncio.CancelledError])
async def test_stop(setup, error):
    s = setup
    batch = f61.Batch.model_validate(s.data)
    s.client.download_image.side_effect = error
    with pytest.raises(error):
        await f61.run_batch(batch, s.root, authorized=2)
    assert s.calls == ["衣服0"]
    s.client.__aexit__.assert_awaited_once()
    s.cdp.detach.assert_awaited_once()
    with pytest.raises(ValueError):
        await f61.run_batch(batch, s.root, authorized=2)
    s.factory.assert_called_once()


@pytest.mark.parametrize(
    "bad", ["zero", "over", "bool", "same_pair", "source", "identity", "duplicate", "no_account"]
)
async def test_refuse_before_session(setup, bad):
    s = setup
    if bad == "same_pair":
        for key in ("front", "back"):
            s.jobs[1][key] = s.jobs[0][key]
    if bad == "duplicate":
        s.jobs[1]["front"] = s.jobs[1]["back"]
    if bad == "source":
        s.jobs[1]["front"]["path"] = "relative"
    if bad == "identity":
        s.data["profile"] = "../demo"
    if bad == "no_account":
        (s.profile / ".gflow_account").unlink()
    with pytest.raises(ValueError):
        await f61.run_batch(
            f61.Batch.model_validate(s.data),
            s.root,
            authorized={"zero": 0, "over": 11, "bool": True}.get(bad, 2),
        )
    s.factory.assert_not_called()


@pytest.mark.parametrize("issue", ["prompt", "digest", "missing", "remote", "corrupt"])
async def test_replay_conflict(setup, issue):
    s = setup
    await f61.run_batch(f61.Batch.model_validate(s.data), s.root, authorized=2)
    folder = s.root / "job-x1"
    if issue == "prompt":
        s.jobs[1]["prompt"] = "变更"
    if issue == "digest":
        Image.new("RGB", (160, 90), "red").save(folder / "image.png")
    if issue == "missing":
        (folder / "image.png").unlink()
    if issue == "remote":
        (folder / "remote_started.json").write_text('{"media_ids": []}')
    if issue == "corrupt":
        (folder / "receipt.json").write_text("bad")
    with pytest.raises(ValueError):
        await f61.run_batch(f61.Batch.model_validate(s.data), s.root, authorized=2)
    s.factory.assert_called_once()


@pytest.mark.parametrize(
    "issue",
    [
        "logout",
        "restart",
        "refused",
        "extra",
        "repeat",
        "mismatch",
        "relaunch",
        "empty",
        "ratio",
        "disconnect",
    ],
)
async def test_pause(setup, issue):
    s = setup
    if issue == "logout":
        s.client.get_credits.side_effect = RuntimeError
    if issue == "empty":
        s.client.get_credits.return_value.credits = 0
    if issue == "restart":

        def process(pid):
            return {"processInfo": [{"id": pid, "type": "browser"}]}

        s.cdp.send.side_effect = [process(1), process(1), process(2)]
    if issue == "relaunch":
        s.client.relaunch_generation = 1
    if issue == "disconnect":
        s.client.page.context.browser = None

    async def fail(**kwargs):
        if issue == "refused":
            kwargs["on_checkpoint"](GenerationCheckpoint("submit_refused"))
        if issue == "extra":
            kwargs["on_checkpoint"](GenerationCheckpoint("remote_started", media_ids=("a", "b")))
        image = await s.generate(**kwargs)
        if issue == "repeat":
            kwargs["on_checkpoint"](GenerationCheckpoint("submit_attempted"))
        if issue == "mismatch":
            from dataclasses import replace

            return replace(image, prompt="错款")
        return image

    if issue == "ratio":

        async def wrong(image, path, **kwargs):
            Image.new("RGB", (20, 20)).save(path, "PNG")
            return path

        s.client.download_image.side_effect = wrong
    s.client.generate_image.side_effect = fail
    with pytest.raises((ValueError, RuntimeError, FileExistsError)):
        await f61.run_batch(f61.Batch.model_validate(s.data), s.root, authorized=2)
    assert s.client.generate_image.await_count <= 1
    assert len(list(s.root.glob("*/paused.json"))) == 1
    assert not list(s.root.glob("*/receipt.json"))
    s.client.__aexit__.assert_awaited_once()


async def test_crossed_receipt(setup):
    s = setup
    batch = f61.Batch.model_validate(s.data)
    await f61.run_batch(batch, s.root, authorized=2)
    for name in ("receipt.json", "remote_started.json", "image.png"):
        a, b = (s.root / f"job-x{i}" / name for i in range(2))
        first = a.read_bytes()
        a.write_bytes(b.read_bytes())
        b.write_bytes(first)
    with pytest.raises(ValueError):
        await f61.run_batch(batch, s.root, authorized=2)
    s.factory.assert_called_once()


@pytest.mark.parametrize("issue", ["missing", "wrong", "ambiguous"])
async def test_verify_current_identity(setup, issue):
    s = setup
    s.label.get_attribute.return_value = {
        "missing": None,
        "wrong": "other@example.org",
        "ambiguous": "sample@example.org guest@example.org",
    }[issue]
    with pytest.raises(ValueError):
        await f61.run_batch(f61.Batch.model_validate(s.data), s.root, authorized=2)
    s.client.generate_image.assert_not_awaited()
    s.cdp.detach.assert_awaited_once()


@pytest.mark.parametrize("issue", ["swapped", "unbound", "grid", "same", "altered", "extra"])
async def test_ambiguous_or_out_of_order(setup, issue):
    s = setup

    async def generate(*, project_id, req, on_checkpoint):
        on_checkpoint(GenerationCheckpoint("submit_attempted"))
        ids = ("a", "b", "c")
        chips = [
            {"reference_type": "media", "text": f"@{p.stem}-012abc89{p.suffix}"}
            for p in req.ref_paths
        ]
        if issue == "swapped":
            chips.reverse()
        if issue == "same":
            ids = ("a", "b", "a")
        if issue == "altered":
            chips[2]["reference_type"] = "entity"
        if issue == "extra":
            chips.append(chips[0])
        if issue != "unbound":
            req.on_bound(ids, chips)
        workflow = "" if issue == "grid" else "w"
        on_checkpoint(
            GenerationCheckpoint("remote_started", media_ids=("m",), workflow_ids=(workflow,))
        )
        return GeneratedImage("m", workflow, 1, req.prompt, None, "", "private", (160, 90))

    s.client.generate_image.side_effect = generate
    with pytest.raises(ValueError):
        await f61.run_batch(f61.Batch.model_validate(s.data), s.root, authorized=2)
    s.client.download_image.assert_not_awaited()
    s.client.generate_image.assert_awaited_once()


async def test_prepare_only(setup, monkeypatch):
    from gflow_cli.f61_assets import Index, Target
    from gflow_cli.f61_cloud import register_batch
    from gflow_cli.f61_sync import Entry

    s = setup
    batch = f61.Batch.model_validate(s.data)
    db = Index(s.tmp_path / "index.db")
    t = Target(batch.account_sha256, str(batch.project))
    db.configure(t, enabled=True, authorized=True)
    register_batch(db, batch)
    entries = {}

    async def upload(path, *, check):
        check()
        e = Entry(str(uuid4()), str(uuid4()), path.name)
        entries[e.media] = e
        return e.media

    cloud = AsyncMock(target=t)
    cloud.listing.return_value = entries
    cloud.upload.side_effect = upload
    monkeypatch.setattr(f61, "FlowCloud", lambda *_: cloud)
    assert await f61.prepare_batch(batch, s.root, db, uploads=6) == 6
    assert await f61.prepare_batch(batch, s.root, db) == 0
    assert len(entries) == 6 and not s.calls
    assert db.db.execute("SELECT count(*) FROM uses").fetchone()[0] == 6
    db.close()


async def test_register_conflict_keeps_original_assignment(setup):
    from gflow_cli.f61_assets import Asset, Index, Target
    from gflow_cli.f61_cloud import register_batch

    batch = f61.Batch.model_validate(setup.data)
    db = Index(setup.tmp_path / "atomic.db")
    t = Target(batch.account_sha256, str(batch.project))
    db.configure(t, enabled=True, authorized=True)
    job = batch.jobs[1]
    db.ingest([Asset(batch.jobs[0].front, "front", job.key, "默认", job.version, 1)])
    with pytest.raises(ValueError, match="版本"):
        register_batch(db, batch)
    assert not db.jobs(t)
    assert db.unassigned() == [(job.key, "默认")]
    db.close()


@pytest.mark.parametrize(
    ("setup", "mismatch"),
    [(2, False), (2, True), (2, "disabled"), (2, "reassigned"), (5, "segmented")],
    indirect=["setup"],
)
async def test_indexed_generation_and_import(setup, monkeypatch, mismatch):
    from gflow_cli import f61_cloud as fc
    from gflow_cli.f61_assets import Index, Target
    from gflow_cli.f61_sync import Entry

    s = setup
    batch = f61.Batch.model_validate(s.data)
    t = Target(batch.account_sha256, str(batch.project))
    db = Index(s.tmp_path / "full.db")
    db.configure(t, enabled=True, authorized=True)
    fc.register_batch(db, batch)
    frame = [None, [], []]
    available = {}
    cloud = AsyncMock(target=t)
    cloud.frame.return_value = frame
    cloud.listing.return_value = available

    def add(mid, item, name, refs=None):
        frame[1].append([item, None, None, [name, None, None, None, mid], t.project])
        meta = [None] * 7
        if refs:
            meta[6] = [None, None, None, [[[None, 1, x] for x in refs]]]
        frame[2].append(
            [mid, t.project, item, None, None, meta, [[1], None] if refs else [None, [1]]]
        )

    async def upload(path, *, check):
        check()
        e = Entry(str(uuid4()), str(uuid4()), path.name)
        available[e.media] = e
        add(e.media, e.item, e.name)
        return e.media

    async def generate(*, project_id, req, on_checkpoint):
        ids = tuple(r.name for r in req.refs)
        assert not req.ref_paths and all(x in available for x in ids)
        on_checkpoint(GenerationCheckpoint("submit_attempted"))
        req.on_bound(ids, [])
        req.report("wire", {"ids": ids, "intercepted": False})
        media, workflow = str(uuid4()), str(uuid4())
        add(media, workflow, "成图", ids[::-1] if mismatch is True else ids)
        on_checkpoint(
            GenerationCheckpoint("remote_started", media_ids=(media,), workflow_ids=(workflow,))
        )
        return GeneratedImage(media, workflow, 1, req.prompt, None, "", "private", (160, 90))

    cloud.upload.side_effect = upload
    s.client.generate_image.side_effect = generate
    monkeypatch.setattr(f61, "FlowCloud", lambda *_: cloud)
    s.client.download_image.side_effect = None

    async def download(image, path, **kwargs):
        kwargs["on_attempt"]()
        Image.new("RGB", (160, 90)).save(path, "PNG")
        return path

    s.client.download_image.side_effect = download
    if mismatch == "segmented":
        from gflow_cli.f61_queue import Queue, run_segment

        queue = Queue(approved=batch, held=tuple(f"waiting{i}" for i in range(6)))
        queue.freeze(s.root)
        assert await f61.prepare_batch(batch, s.root, db, uploads=15) == 15
        cloud.upload.reset_mock()
        assert await run_segment(queue, s.root, db, limit=2) == 2
        db.close()
        db = Index(s.tmp_path / "full.db")
        restored = Queue.load(s.root)
        assert restored.remaining(s.root, db) == list(batch.jobs[2:])
        _check_segment_conflicts(s.root, restored, db)
        assert await run_segment(restored, s.root, db, limit=3) == 3
        assert [call.kwargs["req"].prompt for call in s.client.generate_image.await_args_list] == [
            j.prompt for j in batch.jobs
        ]
        sessions = s.factory.call_count
        assert await run_segment(restored, s.root, db) == 0
        assert s.factory.call_count == sessions
        cloud.upload.assert_not_awaited()
        assert s.client.generate_image.await_count == 5
        assert s.client.download_image.await_count == 5
        assert all(db.result(t, key) is None for key in queue.held)
        db.close()
        return
    if mismatch in ("disabled", "reassigned"):

        async def revoke():
            if not db.db.execute("SELECT 1 FROM tasks WHERE status='pending'").fetchone():
                return
            if mismatch == "disabled":
                db.configure(t, enabled=False, authorized=False)
            else:
                db.assign("x0", "默认", None)

        cloud.verify.side_effect = revoke
        with pytest.raises(ValueError):
            await f61.run_batch(batch, s.root, authorized=2, index=db, uploads=6)
        s.client.generate_image.assert_not_awaited()
        db.close()
        return
    if mismatch:
        with pytest.raises(ValueError, match="成图引用"):
            await f61.run_batch(batch, s.root, authorized=2, index=db, uploads=6)
        with pytest.raises(ValueError, match="对账"):
            await f61.run_batch(batch, s.root, authorized=1, index=db)
        # 兼容旧版先写正式回执、后核对云端关联时留下的半成品。
        folder = s.root / "job-x0"
        (folder / "receipt.pending.json").rename(folder / "receipt.json")
        with pytest.raises(ValueError, match="对账"):
            await f61.run_batch(batch, s.root, authorized=1, index=db)
        assert s.client.generate_image.await_count == 1
        db.close()
        return
    assert await f61.run_batch(batch, s.root, authorized=2, index=db, uploads=6) == 2
    assert await f61.run_batch(batch, s.root, index=db) == 0
    with pytest.raises(ValueError):
        await f61.run_batch(batch, s.tmp_path / "copy", authorized=2, index=db)
    assert db.result(t, "x0")["review"] == "pending"
    new = Index(s.tmp_path / "import.db")
    new.configure(t, enabled=True, authorized=True)
    for _ in range(2):
        fc.import_receipts(new, batch, s.root, frame)
    assert len(new.copies(t)) == 6
    upper = batch.jobs[0].model_copy(update={"key": "X0"})
    assert new.result(t, upper.key)["media"] == db.result(t, "x0")["media"]
    with pytest.raises(ValueError, match="对账"):
        await f61.run_batch(
            batch.model_copy(update={"jobs": (upper,)}),
            s.tmp_path / "repeat",
            authorized=1,
            index=new,
        )
    assert s.client.generate_image.await_count == 2
    frame[2][-1][5][6][3][0].reverse()
    with pytest.raises(ValueError, match="成图引用"):
        fc.import_receipts(new, batch, s.root, frame)
    db.close()
    new.close()


async def test_flow_adapter(setup, monkeypatch):
    from gflow_cli import f61_cloud as fc
    from gflow_cli.f61_assets import Index, Target
    from gflow_cli.f61_sync import Entry

    s = setup
    batch = f61.Batch.model_validate(s.data)
    t = Target(batch.account_sha256, str(batch.project))
    monkeypatch.setattr(fc, "FlowApiClient", s.factory)
    monkeypatch.setattr(fc, "read_project_listing", AsyncMock(return_value=[None, [], []]))
    s.client.upload_reference_in_place.return_value = SimpleNamespace(in_project=True, name="img")
    db = Index(s.tmp_path / "adapter.db")
    assert await fc.sync_pending(db, batch.profile, t, s.root) == {}
    async with fc.connect(batch.profile, t, s.root) as cloud:
        assert await cloud.listing() == {}
        db.configure(t, enabled=True, authorized=True)

        def check():
            db.require(t)

        assert await cloud.upload(batch.jobs[0].front.path, check=check) == "img"
        e = Entry("item", "img", "front")
        s.client.trash_media.return_value = {"media_id": "item", "status": "trashed"}
        s.client.restore_media.return_value = {"media_id": "item", "status": "restored"}
        await cloud.move(e, True, check=check)
        await cloud.move(e, False, check=check)
        s.client.restore_media.return_value = {"media_id": "other", "status": "restored"}
        with pytest.raises(ValueError):
            await cloud.move(e, False, check=check)
        s.client.upload_reference_in_place.return_value = None
        with pytest.raises(ValueError):
            await cloud.upload(batch.jobs[0].front.path, check=check)
        s.client.page.context.pages = []
        with pytest.raises(ValueError):
            await cloud.verify()
    with pytest.raises(ValueError):
        async with fc.connect(batch.profile, Target("0" * 64, t.project), s.root):
            pytest.fail()
    db.close()


def _check_segment_conflicts(root, restored, db):
    for change in (
        "UPDATE uses SET task='X2' WHERE task='x2'",
        "UPDATE uses SET task='X2' WHERE task='x2' AND slot=1",
        "UPDATE uses SET task='X0' WHERE task='x0'",
        "UPDATE tasks SET task='X0' WHERE task='x0'",
        "UPDATE results SET task='X0' WHERE task='x0'",
        "UPDATE uses SET status='done' WHERE task='x2' AND slot=1",
        "UPDATE uses SET slot=3 WHERE task='x2' AND slot=1",
        "UPDATE uses SET status='prepared' WHERE task='x0' AND slot=1",
        "UPDATE cloud_assets SET active=0",
        "DELETE FROM uses WHERE task='x2' AND slot=0",
        "DELETE FROM tasks WHERE task='x2'",
        "UPDATE results SET style='other' WHERE task='x0'",
        "UPDATE results SET color='other' WHERE task='x0'",
        "UPDATE tasks SET status='pending' WHERE task='x0'",
        "DELETE FROM uses WHERE task='x0' AND slot=1",
        "UPDATE results SET receipt='other' WHERE task='x0'",
    ):
        db.db.execute(change)
        with pytest.raises(ValueError, match="对账"):
            restored.remaining(root, db)
        db.db.rollback()
    wire = root / "job-x0" / "wire.json"
    saved = wire.read_bytes()
    for damaged in ('{"ids": [], "intercepted": false}', "null", "{"):
        wire.write_text(damaged, encoding="utf8")
        with pytest.raises(ValueError, match="对账"):
            restored.remaining(root, db)
    wire.write_bytes(saved)

    path = root / "job-x0" / "receipt.json"
    pending = path.with_name("receipt.pending.json")
    pending.write_bytes(path.read_bytes())
    with pytest.raises(ValueError, match="对账"):
        restored.remaining(root, db)
    pending.unlink()
    data = path.read_bytes()
    receipt = json.loads(data)
    path.write_text(json.dumps({**receipt, "run": "missing"}), encoding="utf8")
    with pytest.raises(ValueError, match="对账"):
        restored.remaining(root, db)
    path.write_bytes(data)
    run = root / ("run-" + receipt["run"])
    after = run / "after-x0.json"
    original = after.read_bytes()
    event = json.loads(original)
    for changed in (None, {"pid": 99}, {"generation": 1}, {"time": 0}, {"time": 1e20}):
        after.write_text(json.dumps({**event, **changed}) if changed else "", encoding="utf8")
        with pytest.raises(ValueError, match="对账"):
            restored.remaining(root, db)
    after.write_bytes(original)
    closed = run / "closed.json"
    original = closed.read_bytes()
    for data in (
        b"",
        b"{}",
        b'{"time":1,"generated":0}',
        b'{"time":1,"generated":1}',
        b'{"time":1,"generated":true}',
    ):
        closed.write_bytes(data)
        with pytest.raises(ValueError, match="对账"):
            restored.remaining(root, db)
    closed.write_bytes(original)
    paused = run / "paused.json"
    paused.write_text("{}", encoding="utf8")
    with pytest.raises(ValueError, match="对账"):
        restored.remaining(root, db)
    paused.unlink()
    hidden = run.rename(root / "missing")
    with pytest.raises(ValueError, match="对账"):
        restored.remaining(root, db)
    hidden.rename(run)


async def test_complete_receipt_repairs_interrupted_ledger(setup, monkeypatch):
    from gflow_cli.f61_resident import AccountLedger

    s = setup
    batch = f61.Batch.model_validate(s.data)
    with monkeypatch.context() as m:
        m.setattr(AccountLedger, "finish", Mock(side_effect=OSError))
        with pytest.raises(OSError):
            await f61.run_batch(batch, s.root, authorized=2)
    assert await f61.run_batch(batch, s.root, authorized=1) == 1
    assert s.calls == ["衣服0", "衣服1"]


async def test_duplicate_ledger_media_never_published(setup):
    from gflow_cli.errors import ConfigurationError
    from gflow_cli.f61_resident import AccountLedger

    batch = f61.Batch.model_validate(setup.data)
    prior = AccountLedger(get_settings().home, batch.account_sha256, "mcp:prior")
    prior.begin()
    prior.finish("0")
    with pytest.raises(ConfigurationError):
        await f61.run_batch(batch, setup.root, authorized=2)
    assert not list(setup.root.glob("*/receipt*.json"))
    assert prior.blocked()
