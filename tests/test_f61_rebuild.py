"""离线重建使用独立临时库与合成图。"""

from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from uuid import uuid4

import pytest
from PIL import Image

from gflow_cli.f61 import Reference
from gflow_cli.f61_assets import Asset, Index, Target
from gflow_cli.f61_rebuild import Scope, inspect_target, rebuild
from gflow_cli.f61_sync import Entry

A, B, C = (Target(str(i) * 64, str(uuid4())) for i in range(3))
KEY = ("样款", "红")
SCOPE = Scope(frozenset({A, B, C}), frozenset({C.account}), frozenset())
OWN = {KEY: {A.account}}


@pytest.fixture
def files(tmp_path):
    def asset(i, role):
        path = tmp_path / f"{i}.png"
        Image.new("RGB", (2, 2), (i, 0, 0)).save(path)
        ref = Reference(path=path, sha256=sha256(path.read_bytes()).hexdigest())
        return Asset(ref, role, *KEY, "v1", 1)

    return [asset(i, role) for i, role in enumerate(("common", "front", "back"))]


def dump(index):
    return list(index.db.iterdump())


async def test_incremental_reopen(files, tmp_path):
    path = tmp_path / "new.db"
    with rebuild(SCOPE, files + files, OWN) as first:
        assert [len(first.jobs(t)) for t in (A, B, C)] == [3, 1, 0]
        rows = {}
        with first.transaction():
            for h in first.jobs(A):
                first.track(A, h, h, h, "", "receipt")
                first.select(A, h, h)
                rows[h] = Entry(h, h, "")
        disk = Index(path)
        first.db.backup(disk.db)
        disk.close()
    with closing(Index(path)) as base:
        before = dump(base)
        with rebuild(SCOPE, files, OWN, base=base) as same:
            assert dump(same) == before
            assert set((await inspect_target(SCOPE, same, A, rows)).plan.values()) == {"ready"}
        bad = replace(files[1], source=files[2].source)
        with pytest.raises(ValueError, match="冲突"), rebuild(SCOPE, [bad], OWN, base=base):
            pass
        new = replace(bad, revision=2, version="v2")
        with rebuild(SCOPE, [new], {}, base=base) as shared:
            assert len(shared.jobs(A)) == 2
        path2 = tmp_path / "changed.png"
        Image.new("RGB", (3, 2)).save(path2)
        ref = Reference(path=path2, sha256=sha256(path2.read_bytes()).hexdigest())
        with rebuild(SCOPE, [replace(new, source=ref)], {}, base=base) as changed:
            report = await inspect_target(SCOPE, changed, A, rows)
            assert [h for h, s in report.plan.items() if s == "missing"] == [ref.sha256]
            assert len(changed.copies(A)) == 3
        assert dump(base) == before


@pytest.mark.parametrize(
    "owners", [{}, {KEY: {"?"}}, {KEY: {A.account, B.account}}, {KEY: {C.account}}]
)
async def test_freeze(files, owners):
    scope = replace(SCOPE, protected_projects=frozenset({B.project}))
    with rebuild(scope, files, owners) as idx:
        assert idx.unassigned() == [KEY]
        assert idx.jobs(A) == [files[0].source.sha256]
        for target in (B, C):
            assert not idx.jobs(target)
            with pytest.raises(ValueError):
                await inspect_target(scope, idx, target, {})


async def test_read_only_cleanup_and_reconciliation(files):
    h = files[1].source.sha256
    with rebuild(SCOPE, files, OWN) as idx:
        with idx.transaction():
            for m in ("a", "b"):
                idx.track(A, h, m, m, "", "upload")
        rows = {m: Entry(m, m, "") for m in ("a", "b", "unknown")}
        before = dump(idx)
        report = await inspect_target(SCOPE, idx, A, rows)
        assert report.cleanup == ["b"]
        assert report.exclude["unknown"] == "unknown"
        assert dump(idx) == before
        with rebuild(SCOPE, [], {KEY: {B.account}}, base=idx) as conflict:
            assert conflict.unassigned() == [KEY]
            with rebuild(SCOPE, [], {KEY: {B.account}}, base=conflict) as replay:
                assert replay.unassigned() == [KEY]
            assert not (await inspect_target(SCOPE, conflict, A, rows)).cleanup
        with idx.db:
            idx.db.execute("UPDATE cloud_assets SET state='trash' WHERE media='b'")
            idx.db.execute(
                """INSERT INTO asset_history(account,project,hash,action,item,media,status)
                VALUES(?,?,?,'restore','b','b','pending')""",
                (*A, h),
            )
        before = dump(idx)
        assert (await inspect_target(SCOPE, idx, A, rows)).recovery["b"] == "observed"
        rows["b"] = replace(rows["b"], trash=True)
        report = await inspect_target(SCOPE, idx, A, rows)
        assert report.recovery["b"] == "waiting"
        assert report.plan[h] == "pending"
        assert not report.cleanup
        assert dump(idx) == before
        with idx.db:
            idx.db.execute(
                "INSERT INTO locations VALUES(?,?,?,?,'saved')", (*A, "b", '[["x","y"]]')
            )
        rows["b"] = Entry("b", "b", "")
        assert (await inspect_target(SCOPE, idx, A, rows)).recovery["b"] == "refile"
        rows["b"] = Entry("other", "b", "")
        assert (await inspect_target(SCOPE, idx, A, rows)).recovery["b"] == "conflict"


async def test_explicit_migration_and_audit(files):
    h = files[0].source.sha256
    with rebuild(SCOPE, files, OWN) as idx:
        with idx.transaction():
            idx.track(A, h, "i", "m", "", "receipt")
        rows = {"m": Entry("i", "m", "")}
        assert (await inspect_target(SCOPE, idx, A, rows, migrate=["m"])).cleanup == ["m"]
        assert (await inspect_target(SCOPE, idx, A, {})).plan[h] == "conflict"
        with pytest.raises(ValueError, match="编号"):
            await inspect_target(SCOPE, idx, A, {"other": rows["m"]})
        with idx.db:
            idx.db.execute("UPDATE cloud_assets SET source='unknown'")
        assert (await inspect_target(SCOPE, idx, A, rows)).issues == {"m": "source"}
        files[0].source.path.unlink()
        report = await inspect_target(SCOPE, idx, A, rows, migrate=["m"])
        assert report.issues[h] == "local"
        assert not report.cleanup


def test_interrupt_and_scope(files):
    def interrupted():
        yield files[1]
        raise InterruptedError

    with rebuild(SCOPE, files[:1], {}) as base:
        before = dump(base)
        with pytest.raises(InterruptedError), rebuild(SCOPE, interrupted(), OWN, base=base):
            pass
        assert dump(base) == before
        with rebuild(SCOPE, files, OWN, base=base) as retry:
            assert len(retry.jobs(A)) == 3
        with (
            base.transaction(),
            pytest.raises(ValueError, match="事务"),
            rebuild(SCOPE, [], {}, base=base),
        ):
            pass
    with pytest.raises(ValueError, match="唯一"):
        replace(SCOPE, authorized=frozenset({A, Target(B.account, A.project)})).active()


async def test_disabled_owner_and_protected_project(files):
    with rebuild(SCOPE, files, OWN) as base:
        scope = replace(SCOPE, protected_projects=frozenset({A.project}))
        with rebuild(scope, [], {}, base=base) as idx:
            assert not idx.jobs(A)
            assert len(idx.jobs(B)) == 1
            with pytest.raises(ValueError):
                await inspect_target(scope, base, A, {})
        with rebuild(SCOPE, files, {KEY: {B.account}}) as second:
            assert len(second.jobs(B)) == 3
            assert len(second.jobs(A)) == 1


@pytest.mark.parametrize("candidates", [set(), {A.account, B.account}, {"?"}])
def test_first_freeze_survives_new_evidence(files, candidates):
    with rebuild(SCOPE, files, {KEY: candidates}) as first:
        with rebuild(SCOPE, [], {KEY: {B.account}}, base=first) as second:
            assert second.unassigned() == [KEY]
            second.assign(*KEY, B.account)
            assert len(second.jobs(B)) == 3


def test_pending_jobs_unchanged(files):
    with rebuild(SCOPE, files, OWN) as idx:
        with idx.db:
            idx.db.execute("UPDATE sync_jobs SET status='pending'")
            idx.db.execute("""INSERT INTO asset_history(account,project,hash,action,status)
                SELECT account,project,hash,'upload','pending' FROM sync_jobs""")
        with rebuild(SCOPE, [], {}, base=idx) as replay:
            assert dump(replay) == dump(idx)
        paused = replace(SCOPE, paused_accounts=frozenset({B.account, C.account}))
        with (
            rebuild(paused, [], {}, base=idx) as held,
            rebuild(SCOPE, [], {}, base=held) as resumed,
        ):
            assert dump(resumed) == dump(idx)


@pytest.mark.parametrize("status", ["filing", "pending"])
async def test_unsettled_location(files, status):
    with rebuild(SCOPE, files, OWN) as idx:
        with idx.transaction():
            idx.track(A, files[1].source.sha256, "i", "m", "", "upload")
            idx.db.execute("INSERT INTO locations VALUES(?,?,?,'[]',?)", (*A, "m", status))
        report = await inspect_target(SCOPE, idx, A, {"m": Entry("i", "m", "")}, migrate=["m"])
        assert not report.cleanup
        assert report.exclude["m"] == "frozen"


@pytest.mark.parametrize("phase", ["moving", "undoing"])
async def test_in_progress_report_only(files, phase):
    with rebuild(SCOPE, files, OWN) as idx:
        h = files[1].source.sha256
        with idx.transaction():
            idx.track(A, h, "i", "m", "", "upload")
            idx.db.execute("INSERT INTO plans VALUES('x',?,?,'{}',?)", (*A, phase))
            idx.db.execute(
                """INSERT INTO asset_history(account,project,hash,action,item,media,status)
                VALUES(?,?,?,'restore','i','m','pending')""",
                (*A, h),
            )
        before = dump(idx)
        report = await inspect_target(SCOPE, idx, A, {"m": Entry("i", "m", "")})
        assert report.recovery == {"m": "observed"}
        assert not report.cleanup and not report.plan
        assert report.exclude == {"m": phase}
        assert dump(idx) == before


@pytest.mark.parametrize("candidates", [set(), {"?"}, {A.account, B.account}])
def test_evidence_before_files_is_sticky(files, candidates):
    with rebuild(SCOPE, [], {KEY: candidates}) as first:
        with rebuild(SCOPE, files, {KEY: {B.account}}, base=first) as later:
            assert later.unassigned() == [KEY]
            assert later.jobs(B) == [files[0].source.sha256]


@pytest.mark.parametrize("new_version", [True, False])
async def test_shared_bytes_do_not_transfer_another_accounts_pause(files, new_version):
    front = files[1]
    other = replace(front, style="另一款")
    batch = [front, other]
    if new_version:
        batch.append(replace(other, source=files[2].source, revision=2, version="v2"))
    scope = replace(SCOPE, paused_accounts=frozenset({B.account, C.account}))
    with rebuild(SCOPE, batch, {**OWN, (other.style, other.color): {B.account}}) as base:
        h = front.source.sha256
        with base.transaction():
            base.track(A, h, "i", "m", "", "receipt")
            base.select(A, h, "m")
        with rebuild(scope, [], {}, base=base) as idx:
            report = await inspect_target(scope, idx, A, {"m": Entry("i", "m", "")})
            assert report.plan == {h: "ready"}
            assert not report.issues
            assert not idx.jobs(B)


def test_valid_early_assignment_and_invalid_key(files):
    with rebuild(SCOPE, [], OWN) as early, rebuild(SCOPE, files, {}, base=early) as idx:
        assert len(idx.jobs(A)) == 3
    with pytest.raises(ValueError, match="款色"), rebuild(SCOPE, [], {("", "红"): {B.account}}):
        pass
