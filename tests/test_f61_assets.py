"""本机索引和同步。测试只用合成源图。"""

from hashlib import sha256
from uuid import uuid4

import pytest
from PIL import Image

from gflow_cli.f61 import Reference
from gflow_cli.f61_assets import Asset, Index, Target
from gflow_cli.f61_sync import Entry, Sync


def ref(root, n):
    path = root / str(n) / "同名.png"
    path.parent.mkdir(exist_ok=True)
    Image.new("RGB", (4, 4), (n, 0, 0)).save(path)
    return Reference(path=path, sha256=sha256(path.read_bytes()).hexdigest())


@pytest.fixture
def data(tmp_path):
    index = Index(tmp_path / "索引.db")
    targets = [Target(str(i) * 64, str(uuid4())) for i in range(3)]
    for t in targets:
        index.configure(t, enabled=True, authorized=True)
    assets = [
        Asset(ref(tmp_path, i), role, "款", "红", "v1", 1)
        for i, role in enumerate(("common", "front", "back"))
    ]
    yield index, targets, assets
    index.close()


class Cloud:
    def __init__(self, target):
        self.target = target
        self.rows = {}
        self.calls = []
        self.lost = False
        self.delay = 0
        self.pending = None

    async def listing(self):
        if self.pending:
            if self.delay:
                self.delay -= 1
            else:
                self.rows[self.pending.media] = self.pending
                self.pending = None
        return self.rows.copy()

    async def upload(self, path, *, check):
        check()
        self.calls.append("upload")
        entry = Entry(str(uuid4()), str(uuid4()), f"{path.stem}-a1b2c3d4{path.suffix}")
        self.rows[entry.media] = entry
        if self.lost:
            raise TimeoutError
        return entry.media

    async def move(self, entry, trash, *, check):
        from dataclasses import replace

        check()
        self.calls.append("trash" if trash else "restore")
        self.pending = replace(entry, trash=trash)


@pytest.mark.asyncio
@pytest.mark.parametrize("old", [True, False])
async def test_upload_cannot_claim_unrelated_media(data, old):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    manual = Entry("old-item", "old-media", "manual.png")
    if old:
        cloud.rows[manual.media] = manual

    async def wrong_receipt(path, *, check):
        check()
        cloud.calls.append("upload")
        cloud.rows[manual.media] = manual
        return manual.media

    cloud.upload = wrong_receipt
    for _ in range(2):
        with pytest.raises(ValueError, match="对账"):
            await sync.run(uploads=1)
    assert not db.copies(a)
    assert not (await sync.preview(migrate=[manual.media]))["move"]
    assert cloud.calls == ["upload"]


@pytest.mark.asyncio
async def test_old_rollback_cannot_undo_newer_migration(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    original = next(iter(cloud.rows))
    with db.db:
        db.track(a, assets[0].source.sha256, "item2", "copy", "other", "upload")
    cloud.rows["copy"] = Entry("item2", "copy", "other")
    daily = (await sync.preview())["digest"]
    await sync.apply(daily)
    stale = sync.rollback_preview(daily)["digest"]
    del cloud.rows[original]
    await sync.run(restore=True)
    migration = (await sync.preview(migrate=["copy"]))["digest"]
    await sync.apply(migration)
    with pytest.raises(ValueError, match="失效"):
        await sync.apply(daily, undo=stale)
    assert cloud.rows["copy"].trash and cloud.calls.count("restore") == 1
    await sync.apply(migration, undo=sync.rollback_preview(migration)["digest"])
    assert not cloud.rows["copy"].trash


@pytest.mark.asyncio
async def test_distribution(data, tmp_path):
    db, (a, b, c), assets = data
    db.ingest(assets)
    assert db.unassigned() == [("款", "红")]
    db.assign("款", "红", a.account)
    clouds = [Cloud(t) for t in (a, b, c)]
    for cloud in clouds:
        await Sync(db, cloud).run(uploads=3)
    assert [len(x.calls) for x in clouds] == [3, 1, 1]
    db.ingest(assets)
    db.assign("款", "红", b.account)
    for cloud in clouds:
        await Sync(db, cloud).run(uploads=3)
    assert [len(x.calls) for x in clouds] == [3, 3, 1]
    assert {r["account"] for r in db.find("款", "红", "v1", "back")} == {a.account, b.account}
    db.configure(c, enabled=False, authorized=True)
    db.configure(a, enabled=True, authorized=False)
    db.ingest([Asset(ref(tmp_path, 4), "common", "款", "红", "v2", 2)])
    for cloud in clouds:
        await Sync(db, cloud).run(uploads=3)
    assert [len(x.calls) for x in clouds] == [3, 4, 1]


@pytest.mark.asyncio
async def test_lost_upload(data, tmp_path):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    cloud.lost = True
    with pytest.raises(TimeoutError):
        await Sync(db, cloud).run(uploads=1)
    other = Index(tmp_path / "索引.db")
    with pytest.raises(ValueError, match="对账"):
        await Sync(other, cloud).run(uploads=1)
    assert cloud.calls == ["upload"]
    other.close()


@pytest.mark.asyncio
async def test_bulk(data, tmp_path):
    db, (a, *_), assets = data
    rows = [assets[0]]
    for i in range(10):
        rows.extend(
            Asset(ref(tmp_path, i * 2 + j), role, str(i), "红", "1", 1)
            for j, role in enumerate(("front", "back"), 1)
        )
        db.assign(str(i), "红", a.account)
    db.ingest(rows)
    cloud = Cloud(a)
    await Sync(db, cloud).run(uploads=21)
    assert len(cloud.calls) == 21
    db.ingest(rows)
    await Sync(db, cloud).run(uploads=0)
    assert len(cloud.calls) == 21
    db.ingest([Asset(ref(tmp_path, 22), "front", "0", "红", "2", 2)])
    db.ingest(rows)
    await Sync(db, cloud).run(uploads=1)
    assert len(cloud.calls) == 22
    assert len(db.find("0", "红", "1", "front")) == 1


@pytest.mark.asyncio
async def test_resume_and_rollback(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    media = next(iter(cloud.rows))
    assert not (await sync.preview())["move"]
    plan = await sync.preview(migrate=[media])
    assert plan["move"] == [media]
    cloud.delay = 1
    await sync.apply(plan["digest"])
    await sync.apply(plan["digest"])
    assert cloud.calls == ["upload", "trash"]
    await sync.run(uploads=1)
    assert cloud.calls[-1] == "upload"
    await sync.apply(plan["digest"], undo=sync.rollback_preview(plan["digest"])["digest"])
    await sync.apply(plan["digest"], undo=sync.rollback_preview(plan["digest"])["digest"])
    assert cloud.calls.count("restore") == 1
    assert len([r for r in db.copies(a) if r["active"]]) == 1
    daily = await sync.preview()
    assert len(daily["move"]) == 1
    await sync.apply(daily["digest"])
    assert sum(not r.trash for r in cloud.rows.values()) == 1


@pytest.mark.asyncio
async def test_dependency(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    media = next(iter(cloud.rows))
    plan = await sync.preview(migrate=[media])
    with db.db:
        db.db.execute("INSERT INTO uses VALUES(?,?,'x',0,?,'pending')", (*a, media))
    with pytest.raises(ValueError):
        await sync.apply(plan["digest"])
    assert cloud.calls == ["upload"]


def test_collections():
    from gflow_cli.f61_collections import Tree

    project = str(uuid4())
    one, two = str(uuid4()), str(uuid4())
    frame = [[[one, None, ["测试"], project], [two, one, ["衣服"], project]]]
    tree = Tree(frame, project)
    assert tree.path(two) == ((one, "测试"), (two, "衣服"))
    assert tree.child(one, "衣服") == two
    assert tree.child("", "缺项") is None
    frame[0].append([str(uuid4()), one, ["衣服"], project])
    with pytest.raises(ValueError):
        Tree(frame, project).child(one, "衣服")
    with pytest.raises(ValueError):
        Tree(frame, "q")
    frame[0][0][1] = two
    with pytest.raises(ValueError):
        Tree(frame, project).path(one)


@pytest.mark.asyncio
async def test_original_folder(data):
    from dataclasses import replace

    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    m = next(iter(cloud.rows))
    cloud.rows[m] = replace(cloud.rows[m], folder="f", lineage=(("f", "测试"),))

    async def archive(entry, lineage, *, check):
        check()
        assert entry.media == m and lineage == (("f", "测试"),)
        cloud.rows[m] = replace(entry, folder="f", lineage=lineage)

    cloud.archive = archive
    move = cloud.move

    async def reset(e, trash, *, check):
        await move(e, trash, check=check)
        if not trash:
            cloud.pending = replace(cloud.pending, folder="", lineage=())

    cloud.move = reset
    plan = await sync.preview(migrate=[m])
    assert plan["move"] == [m]
    await sync.apply(plan["digest"])
    await sync.apply(plan["digest"], undo=sync.rollback_preview(plan["digest"])["digest"])
    assert cloud.rows[m].folder == "f"
    assert db.db.execute("SELECT status FROM locations").fetchone()[0] == "filed"


@pytest.mark.asyncio
async def test_concurrent_claim(data, tmp_path):
    import asyncio
    import sqlite3

    db, (a, *_), assets = data
    db.ingest(assets)
    second = Index(tmp_path / "索引.db")
    cloud = Cloud(a)
    started = asyncio.Event()
    release = asyncio.Event()
    upload = cloud.upload

    async def delayed(path, *, check):
        started.set()
        await release.wait()
        return await upload(path, check=check)

    cloud.upload = delayed
    future = asyncio.create_task(Sync(db, cloud).run(uploads=1))
    await started.wait()
    with pytest.raises(ValueError, match="对账"):
        await Sync(second, cloud).run(uploads=1)
    release.set()
    await future
    assert cloud.calls == ["upload"]
    copy = db.copies(a)[0]
    with pytest.raises(sqlite3.IntegrityError), db.db:
        db.track(a, assets[1].source.sha256, "other", copy["media"], "same", "upload")
    with pytest.raises(sqlite3.IntegrityError), db.db:
        db.track(a, assets[1].source.sha256, copy["item"], "other", "same", "upload")
    second.close()


@pytest.mark.asyncio
async def test_missing_and_timeout(data, monkeypatch):
    from unittest.mock import AsyncMock

    monkeypatch.setattr("gflow_cli.f61_sync.asyncio.sleep", AsyncMock())
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    assert set((await sync.inventory()).values()) == {"missing"}
    with pytest.raises(ValueError):
        await sync.run()
    await sync.run(uploads=1)
    cloud.rows.clear()
    await sync.run(uploads=1)
    m = next(iter(cloud.rows))
    assert cloud.calls == ["upload"] * 2
    plan = await sync.preview(migrate=[m])
    cloud.delay = 10
    with pytest.raises(ValueError, match="对账"):
        await sync.apply(plan["digest"])
    with pytest.raises(ValueError, match="迁移"):
        await sync.run(uploads=1)
    cloud.delay = 0
    await sync.apply(plan["digest"])
    cloud.delay = 10
    with pytest.raises(ValueError, match="对账"):
        await sync.apply(plan["digest"], undo=sync.rollback_preview(plan["digest"])["digest"])
    cloud.delay = 0
    await sync.apply(plan["digest"], undo=sync.rollback_preview(plan["digest"])["digest"])
    assert cloud.calls == ["upload", "upload", "trash", "restore"]
    with pytest.raises(ValueError):
        await sync.apply(plan["digest"])


@pytest.mark.asyncio
async def test_rename_and_rollback(data, tmp_path):
    import json
    from dataclasses import replace

    db, (a, *_), assets = data
    one = assets[0]
    db.ingest([one])
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    new = one.source.path.rename(tmp_path / "新名字.png")
    manifest = tmp_path / "scan.json"
    manifest.write_text(
        json.dumps(
            [
                dict(
                    source=dict(path=str(new), sha256=one.source.sha256),
                    style="款",
                    color="红",
                    role="common",
                    version="v1",
                    revision=1,
                )
            ]
        )
    )
    db.scan(manifest)
    await sync.run()
    assert cloud.calls == ["upload"]
    assert db.source(one.source.sha256).path == new
    with pytest.raises(ValueError):
        db.ingest([assets[2], replace(one, source=assets[1].source)])
    assert not db.find("款", "红", "v1", "back")
    target = Target(a.account, str(uuid4()))
    db.configure(target, enabled=True, authorized=True)
    assert not db.jobs(a)
    assert set((await Sync(db, Cloud(target)).inventory()).values()) == {"missing"}
    db.configure(Target(a.account, ""), enabled=True, authorized=True)
    assert not db.jobs(target)
    with pytest.raises(ValueError):
        db.require(a)
    with pytest.raises(ValueError):
        db.ingest([replace(one, role="result")])


@pytest.mark.asyncio
async def test_protected_and_manual(data):
    from dataclasses import replace

    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    e = next(iter(cloud.rows.values()))
    cloud.rows["manual"] = Entry("u", "manual", "pic")
    cloud.rows["generated"] = Entry("g", "generated", "pic", upload=False)
    with db.db:
        db.db.execute("UPDATE cloud_assets SET protected=1")
    plan = await sync.preview(migrate=[e.media, "manual", "generated"])
    assert plan["exclude"] == {e.media: "protected", "manual": "unknown", "generated": "result"}
    with pytest.raises(ValueError):
        await sync.apply("bad")
    cloud.rows[e.media] = replace(e, item="changed")
    assert set((await sync.inventory()).values()) == {"conflict"}
    with pytest.raises(ValueError):
        await sync.run(uploads=1)
    with pytest.raises(ValueError):
        await sync.run(uploads=-1)
    assert cloud.calls == ["upload"]


@pytest.mark.asyncio
async def test_restore_on_demand(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    e = next(iter(cloud.rows.values()))
    backup = Entry("2", "2", "备份")
    cloud.rows["2"] = backup
    with db.db:
        db.track(a, assets[0].source.sha256, "2", "2", "备份", "upload")
    plan = await sync.preview()
    assert plan["move"] == ["2"]
    await sync.apply(plan["digest"])
    del cloud.rows[e.media]
    with pytest.raises(ValueError, match="恢复"):
        await sync.run(uploads=1)
    await sync.run(restore=True)
    assert cloud.calls == ["upload", "trash", "restore"]


@pytest.mark.asyncio
async def test_optional_organization(data, monkeypatch):
    from unittest.mock import AsyncMock

    from gflow_cli import f61_collections as fc

    db, (a, *_), assets = data
    db.ingest(assets)
    db.assign("款", "红", a.account)
    cloud = Cloud(a)
    await Sync(db, cloud).run(uploads=3)
    cloud.frame = AsyncMock()
    cloud.archive = AsyncMock()
    locate = AsyncMock(return_value=(("f", "正面"),))
    monkeypatch.setattr(fc, "ensure_path", locate)
    mid = next(r["media"] for r in db.copies(a) if r["hash"] == assets[1].source.sha256)
    await fc.organize(db, cloud, mid, create=True)
    assert locate.await_args.args[2] == ("商品实拍", "款", "红", "v1", "正面")
    cloud.archive.assert_awaited_once()
    with pytest.raises(ValueError):
        await fc.organize(db, cloud, "unknown")
    with pytest.raises(ValueError):
        await fc.organize(db, cloud, mid)


@pytest.mark.asyncio
async def test_rollback_has_separate_confirmation(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    m = next(iter(cloud.rows))
    plan = await sync.preview(migrate=[m])
    digest = plan["digest"]
    await sync.apply(digest)
    undo = sync.rollback_preview(digest)
    assert undo["digest"] != digest and undo["restore"] == [m]
    with pytest.raises(ValueError):
        await sync.apply(digest, undo=digest)
    assert cloud.rows[m].trash
    await sync.apply(digest, undo=undo["digest"])
    assert not cloud.rows[m].trash


@pytest.mark.asyncio
async def test_sync_worker_only_organizes_new(data, tmp_path, monkeypatch):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from gflow_cli import f61_cloud as fc
    from gflow_cli import f61_collections as folders

    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)

    @asynccontextmanager
    async def session(*args):
        yield cloud

    monkeypatch.setattr(fc, "connect", session)
    organize = AsyncMock()
    monkeypatch.setattr(folders, "organize", organize)
    for _ in range(2):
        result = await fc.sync_pending(db, "p", a, tmp_path, uploads=1, collections=True)
        assert len(result) == 1
    assert cloud.calls == ["upload"]
    organize.assert_awaited_once()


@pytest.mark.asyncio
async def test_upload_reply_persisted_before_recheck(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    original = cloud.listing

    async def broken():
        if cloud.calls:
            raise ConnectionError
        return await original()

    cloud.listing = broken
    with pytest.raises(ConnectionError):
        await Sync(db, cloud).run(uploads=1)
    cloud.listing = original
    assert list((await Sync(db, cloud).inventory()).values()) == ["pending"]
    await Sync(db, cloud).run()
    assert cloud.calls == ["upload"]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["replace", "missing"])
async def test_migration_rechecks_source_after_identity(data, change):
    from unittest.mock import AsyncMock

    from gflow_cli.f61_cloud import FlowCloud

    db, (a, *_), assets = data
    db.ingest([assets[0]])
    local = Cloud(a)
    await Sync(db, local).run(uploads=1)
    media = next(iter(local.rows))
    path = assets[0].source.path

    def change_source():
        if change == "replace":
            path.write_bytes(assets[1].source.read())
        else:
            path.unlink()

    client = AsyncMock()
    cloud = FlowCloud(client, a)
    cloud.listing = local.listing
    cloud.verify = AsyncMock(side_effect=change_source)
    sync = Sync(db, cloud)
    plan = await sync.preview(migrate=[media])
    assert plan["move"] == [media]
    with pytest.raises(ValueError, match="没有可核验的本地源图"):
        await sync.apply(plan["digest"])
    cloud.verify.assert_awaited_once()
    client.trash_media.assert_not_awaited()
    (copy,) = db.copies(a)
    assert copy["active"] and copy["state"] == "ready"
    assert db.db.execute("SELECT status FROM plans").fetchone()[0] == "moving"
    assert (
        db.db.execute("SELECT status FROM asset_history WHERE action='migrate'").fetchone()[0]
        == "pending"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["upload", "trash", "restore", "rollback"])
@pytest.mark.parametrize("revoked", ["account", "assignment"])
async def test_revoke_during_identity_check(data, tmp_path, action, revoked):
    from unittest.mock import AsyncMock

    from gflow_cli.f61_cloud import FlowCloud

    db, (a, *_), assets = data
    db.ingest([assets[1]])
    db.assign("款", "红", a.account)
    local = Cloud(a)
    setup = Sync(db, local)
    h = assets[1].source.sha256
    if action != "upload":
        await setup.run(uploads=1)
        with db.db:
            db.track(a, h, "extra", "copy", "second", "upload")
        local.rows["copy"] = Entry("extra", "copy", "second")
        digest = (await setup.preview())["digest"]
        if action in ("restore", "rollback"):
            await setup.apply(digest)
            if action == "restore":
                del local.rows[next(m for m in local.rows if m != "copy")]

    def revoke():
        other = Index(tmp_path / "索引.db")
        try:
            if revoked == "account":
                other.configure(a, enabled=False, authorized=True)
            else:
                other.assign("款", "红", None)
        finally:
            other.close()

    client = AsyncMock()
    cloud = FlowCloud(client, a)
    cloud.listing = local.listing
    cloud.verify = AsyncMock(side_effect=revoke)
    sync = Sync(db, cloud)
    with pytest.raises(ValueError, match="授权|分配"):
        if action == "rollback":
            await sync.apply(digest, undo=sync.rollback_preview(digest)["digest"])
        elif action == "trash":
            await sync.apply(digest)
        else:
            await sync.run(uploads=1, restore=True)
    cloud.verify.assert_awaited_once()
    client.upload_reference_in_place.assert_not_awaited()
    client.trash_media.assert_not_awaited()
    client.restore_media.assert_not_awaited()


@pytest.mark.asyncio
async def test_account_disabled_during_read(data):
    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)

    async def delayed():
        db.configure(a, enabled=False, authorized=True)
        return {}

    cloud.listing = delayed
    with pytest.raises(ValueError):
        await Sync(db, cloud).run(uploads=1)
    assert cloud.calls == []


@pytest.mark.asyncio
async def test_clear_stale_current(data):
    from dataclasses import replace

    db, (a, *_), assets = data
    db.ingest(assets)
    cloud = Cloud(a)
    sync = Sync(db, cloud)
    await sync.run(uploads=1)
    m = next(iter(cloud.rows))
    cloud.rows[m] = replace(cloud.rows[m], trash=True)
    with pytest.raises(ValueError, match="上传授权"):
        await sync.run(restore=True)
    assert not db.copies(a)[0]["active"]
    assert cloud.calls == ["upload"]
