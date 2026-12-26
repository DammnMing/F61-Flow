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
def setup(tmp_path, monkeypatch):
    root = tmp_path / "待验收"
    profile = get_settings().profile_subdir("demo")
    profile.mkdir(parents=True)
    email = "sample@example.org"
    (profile / ".gflow_account").write_text(email)
    jobs = []
    for i in range(2):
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
            Path(jobs[i][k]["path"]).read_bytes() for k in ("mannequin", "front", "back")
        ]
        if i:
            assert len(list(root.glob("*/receipt.json"))) == i
        assert len(list(root.glob("*/intent.json"))) == i + 1
        calls.append(req.prompt)
        on_checkpoint(GenerationCheckpoint("submit_attempted"))
        req.on_bound(
            ("a", "b", "c"),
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
        Image.new("RGB", (160, 90), (int(image.media_name), 0, 0)).save(path, "PNG")
        return path

    client.generate_image.side_effect = generate
    client.download_image.side_effect = download
    factory = Mock(return_value=client)
    monkeypatch.setattr(f61, "FlowApiClient", factory)
    monkeypatch.setattr(f61.asyncio, "sleep", AsyncMock())
    return SimpleNamespace(**locals())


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
