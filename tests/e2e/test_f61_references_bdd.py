"""只读预览与真实拦截。没有生成开关。"""

import asyncio
import json
import os
from pathlib import Path

import pytest
from pytest_bdd import given, scenarios, then, when

from gflow_cli.api.image import Aspect, ImageRef, Model, ThinkingLevel
from gflow_cli.api.transports._f61_binding import StrictImageRequest, drive
from gflow_cli.f61 import Batch
from gflow_cli.f61_assets import Index, Target
from gflow_cli.f61_cloud import connect, import_receipts
from gflow_cli.f61_sync import Sync

scenarios("../features/f61_references.feature")


@given("已核对的历史清单、回执和独立索引", target_fixture="history")
def history(e2e_profile_dir):
    keys = ("F61_HISTORY", "F61_AUDIT", "F61_PREVIEW")
    if not all(os.getenv(k) for k in keys):
        pytest.skip("未提供历史预览资料")
    source, audit, out = [Path(os.environ[k]).resolve() for k in keys]
    assert not any(
        p.is_relative_to(Path(__file__).resolve().parents[2]) for p in (source, audit, out)
    )
    batch = Batch.model_validate_json(source.read_bytes())
    assert len(batch.jobs) == 10 and e2e_profile_dir.name == "profile_" + batch.profile
    return batch, source.parent / "待验收", audit, out


async def check(batch, root, audit, out):
    t = Target(batch.account_sha256, str(batch.project))
    out.mkdir(parents=True)
    index = Index(out / "preview.db")
    index.configure(t, enabled=True, authorized=True)
    events = []

    def record(name, data):
        events.append((name, data))
        with (out / "events.jsonl").open("a", encoding="utf8") as f:
            f.write(json.dumps([name, data]) + "\n")

    try:
        async with connect(batch.profile, t, out) as cloud:
            frame = await cloud.frame()
            import_receipts(index, batch, root, frame, legacy=audit)
            sync = Sync(index, cloud)
            assert set((await sync.inventory()).values()) == {"ready"}
            for name, scope in (
                ("daily", None),
                ("migration", [r["media"] for r in index.copies(t)]),
            ):
                plan = await sync.preview(migrate=scope)
                (out / f"{name}.json").write_text(
                    json.dumps(plan, ensure_ascii=False), encoding="utf8"
                )
            rows = await cloud.listing()
            for job in batch.jobs:
                ids = [
                    r[0]
                    for r in index.db.execute(
                        "SELECT media FROM uses WHERE task=? ORDER BY slot", (job.key,)
                    )
                ]
                req = StrictImageRequest(
                    project_id=t.project,
                    prompt=job.prompt,
                    model=Model(batch.model),
                    aspect=Aspect.LANDSCAPE,
                    thinking_level=ThinkingLevel.HIGH,
                    on_bound=lambda *_: None,
                    refs=tuple(ImageRef(i, rows[i].name, in_project=True) for i in ids),
                    report=record,
                )
                await drive(cloud.client.page, req, probe=True)
    finally:
        index.close()
    return events


@when("逐款挂载并拦截真实请求", target_fixture="observed")
def observed(history):
    return asyncio.run(check(*history))


@then("十次请求的三图与提示词均匹配且零放行")
def verify(observed):
    wires = [d for name, d in observed if name == "wire"]
    assert len(wires) == 10 and all(d["intercepted"] for d in wires)


@given("新任务和同一项目的可用索引", target_fixture="sample")
def sample(e2e_profile_dir):
    keys = ("F61_SAMPLE_MANIFEST", "F61_SAMPLE_INDEX", "F61_SAMPLE_OUTPUT")
    if os.getenv("F61_SAMPLE_AUTHORIZE") != "1" or not all(os.getenv(k) for k in keys):
        pytest.skip("未授权单张复用验收")
    source, db, out = [Path(os.environ[k]).resolve() for k in keys]
    assert not any(p.is_relative_to(Path(__file__).resolve().parents[2]) for p in (source, db, out))
    batch = Batch.model_validate_json(source.read_bytes())
    assert e2e_profile_dir.name == "profile_" + batch.profile
    assert db.is_file() and len(batch.jobs) == 1
    assert not (out / ("job-" + batch.jobs[0].key.lower())).exists()
    return batch, db, out


@when("授权一张并用零授权重放", target_fixture="generated")
def generated(sample):
    from gflow_cli.f61 import run_batch

    batch, path, out = sample
    t = Target(batch.account_sha256, str(batch.project))
    index = Index(path)
    try:
        job = batch.jobs[0]
        active = {r["hash"]: r["media"] for r in index.copies(t) if r["active"]}
        expected = [active[ref.sha256] for ref in job.refs]
        assert asyncio.run(run_batch(batch, out, index=index, authorized=1)) == 1
        assert asyncio.run(run_batch(batch, out, index=index)) == 0
        result = index.result(t, job.key)
        assert result and result["review"] == "pending"
        folder = Path(result["receipt"]).parent
        return (
            expected,
            json.loads((folder / "wire.json").read_bytes()),
            json.loads((folder / "receipt.json").read_bytes()),
        )
    finally:
        index.close()


@then("成图使用原编号且无需上传")
def image_matches(generated):
    expected, wire, receipt = generated
    assert wire["ids"] == expected == receipt["reference_ids"]
    assert not wire["intercepted"] and not receipt["retried"]
