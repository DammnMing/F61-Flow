"""从真实预演和两段运行的产物验收重放。没有授权生成或再次预演的入口。"""

import asyncio
import json
import os
from contextlib import closing
from pathlib import Path

import pytest
from pytest_bdd import given, scenario, then, when

from gflow_cli.f61_assets import Index, Target
from gflow_cli.f61_queue import Queue, run_segment


@scenario("../features/f61_queue.feature", "用两段实机记录复核零授权重放")
def test_replay():
    pass


@given("五款的预演、两段正式回执和原索引", target_fixture="evidence")
def evidence():
    keys = ("F61_QUEUE_ROOT", "F61_QUEUE_PROBE", "F61_QUEUE_INDEX")
    if not all(os.getenv(key) for key in keys):
        pytest.skip("未提供两段实机验收记录")
    root, probe, db = (Path(os.environ[key]).resolve() for key in keys)
    assert all(not p.is_relative_to(Path(__file__).resolve().parents[2]) for p in (root, probe, db))
    assert db.is_file() and probe.is_dir()
    queue = Queue.load(root)
    assert len(queue.approved.jobs) == 5 and len(queue.held) == 6
    return root, probe, db, queue


@when("从冻结清单零授权重放")
def replay(evidence):
    root, _, db, queue = evidence
    before = set(root.iterdir())
    batch = queue.approved
    t = Target(batch.account_sha256, str(batch.project))
    with closing(Index(db)) as index:
        assert asyncio.run(run_segment(queue, root, index)) == 0
        assert all(index.result(t, key) is None for key in queue.held)
    assert before == set(root.iterdir())


@then("两段依次完成二款和三款且未新增运行或重传")
def verify(evidence):
    root, probe, _, queue = evidence
    runs = []
    last = 0
    for job in queue.approved.jobs:
        folder = root / f"job-{job.key.lower()}"
        receipt = json.loads((folder / "receipt.json").read_bytes())
        wire = json.loads((folder / "wire.json").read_bytes())
        preview = json.loads((probe / job.key / "wire.json").read_bytes())
        assert preview["intercepted"] and not wire["intercepted"]
        assert preview["ids"] == wire["ids"] == receipt["reference_ids"]
        assert receipt["download_attempts"] == 1 and not receipt["retried"]
        assert last < wire["time"]
        last = json.loads((folder / "timing.json").read_bytes())["end"]
        run = root / ("run-" + receipt["run"])
        runs.append(run)
        assert json.loads((run / "prepared.json").read_bytes())["uploaded"] == 0
        for stage in ("ready", "idle", f"before-{job.key}", f"after-{job.key}", "end"):
            event = json.loads((run / f"{stage}.json").read_bytes())
            assert event["pid"] == receipt["pid"] and event["generation"] == 0
    assert runs[0] == runs[1] != runs[2] == runs[3] == runs[4]
    assert set(root.glob("run-*")) == set(runs)
    for run, count in ((runs[0], 2), (runs[2], 3)):
        assert json.loads((run / "closed.json").read_bytes())["generated"] == count
