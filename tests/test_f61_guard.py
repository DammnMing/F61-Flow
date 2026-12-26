import json
from unittest.mock import AsyncMock
from urllib.parse import urlencode
from uuid import uuid4

import pytest

from gflow_cli.api.image import Model
from gflow_cli.api.transports._f61_binding import Binding, StrictImageRequest
from gflow_cli.f61_cloud import entries


def test_parse():
    item, media, project = (str(uuid4()) for _ in range(3))
    frame = [
        None,
        [[item, None, None, ["pic", None, None, None, media], project]],
        [[media, project, item, None, None, [None, "src"], [None, [1]]]],
    ]
    assert entries(frame, project)[media].upload
    frame[1][0][3][2] = True
    assert entries(frame, project)[media].trash
    frame[2][0][1] = str(uuid4())
    with pytest.raises(ValueError):
        entries(frame, project)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        "",
        "double",
        "other",
        "duplicate",
        "empty",
        "mixed",
        "swapped",
        "extra",
        "prompt",
        "project",
        "model",
        "count",
        "chars",
        "early",
        "probe",
        "hidden",
        "agent",
        "revoked",
    ],
)
async def test_guard(bad):
    ids = ("a", "b", "c")
    req = StrictImageRequest(
        project_id="p", model=Model("BELUGA_THINKING_MED"), prompt="中文", on_bound=lambda *_: None
    )
    guard = Binding(req, probe=bad == "probe")
    if bad != "early":
        guard.arm(ids)
    row = [
        None,
        None,
        [[i, None, None, None, 1] for i in ids],
        0,
        3,
        req.model.value,
        None,
        [None] * 5 + ["p"],
        [[[req.prompt]]],
        None,
        None,
    ]
    data = [[row], None, row[7].copy()]
    if bad == "swapped":
        row[2].reverse()
    if bad == "extra":
        row[2].append(["d"])
    if bad == "duplicate":
        row[2][1] = row[2][0]
    if bad == "prompt":
        row[8] = [[["中文1"]]]
    if bad == "model":
        row[5] = "unknown"
    if bad == "project":
        row[7][5] = "q"
    if bad == "count":
        data[0].append(row)
    if bad == "chars":
        row[10] = [["c"]]
    frame = ["Z9cAtf", json.dumps(data)]
    body = [[frame, frame]] if bad == "mixed" else [[frame]]
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=" + (
        "ogiZ0b" if bad == "other" else "Z9cAtf"
    )
    route.request.post_data = "" if bad == "empty" else urlencode({"f.req": json.dumps(body)})
    if bad == "hidden":
        route.request.url = "https://flow.google.com/batchexecute?rpcids=iFxMud"
    if bad == "agent":
        route.request.url = (
            "https://flow.google.com/flowCreationAgent/streamCreationAgentChat/channel"
        )
    if bad == "revoked":
        from dataclasses import replace

        def denied():
            raise ValueError("账户已停用")

        guard.req = replace(req, authorize=denied)
    if bad in ("hidden", "agent"):
        guard.probe = True
    await guard.route(route)
    if bad == "double":
        await guard.route(route)
    assert route.continue_.await_count == int(bad in ("", "double"))
    assert route.abort.await_count == int(bool(bad))
    assert guard.valid == (bad in ("", "probe"))
    route.fallback.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rpc", ["fZytfe", "jIps6", "p0UkFb", "SPrCad", "LcEY2c", "NY6MHc", "b7qELb", "maseQ", "unknown"]
)
async def test_probe_only_allows_reads(rpc):
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=" + rpc
    route.request.post_data = urlencode({"f.req": json.dumps([[[rpc, "[]"]]])})
    await Binding(image_request(["a", "b", "c"]), probe=True).route(route)
    route.abort.assert_awaited_once()
    route.fallback.assert_not_awaited()
    route.continue_.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("rpc", ["o30O0e", "mrlkwd", "Yizz8d", "jIps6", "unknown"])
async def test_initial_page_queries_are_scoped(rpc):
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=" + rpc
    route.request.post_data = urlencode({"f.req": json.dumps([[[rpc, "[]"]]])})
    guard = Binding(image_request(["a", "b", "c"]), probe=True)
    guard.loading = True
    await guard.route(route)
    assert route.fallback.await_count == int(rpc in ("o30O0e", "mrlkwd", "Yizz8d"))
    route.continue_.assert_not_awaited()
    guard.loading = False
    route.reset_mock()
    await guard.route(route)
    route.abort.assert_awaited_once()
    route.fallback.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rpc,invalid", [("unknown", False), ("fZytfe", True), ("jIps6", True), ("iFxMud", True)]
)
async def test_blocked_background_calls_do_not_fake_a_submit(rpc, invalid):
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=" + rpc
    body = "Z9cAtf" if rpc == "iFxMud" else rpc
    route.request.post_data = urlencode({"f.req": json.dumps([[[body, "[]"]]])})
    guard = Binding(image_request(["a", "b", "c"]), probe=True)
    guard.arm(("a", "b", "c"))
    await guard.route(route)
    route.abort.assert_awaited_once()
    route.continue_.assert_not_awaited()
    route.fallback.assert_not_awaited()
    assert guard.seen.is_set() == invalid
    assert guard.attempts == int(invalid)


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [None, [], [[]], [[[]]], [[[None]]], [[["o30O0e"]], []]])
async def test_malformed_load_never_falls_through(body):
    guard = Binding(image_request(["a", "b", "c"]), probe=True)
    guard.loading = True
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=o30O0e"
    route.request.post_data = urlencode({"f.req": json.dumps(body)}) if body is not None else ""
    await guard.route(route)
    route.abort.assert_awaited_once()
    route.fallback.assert_not_awaited()
    assert guard.attempts == 1 and not guard.valid


@pytest.mark.asyncio
@pytest.mark.parametrize("method,path", [("GET", "/batchexecute"), ("POST", "/log")])
async def test_non_batch_traffic_does_not_count_as_submission(method, path):
    guard = Binding(image_request(["a", "b", "c"]), probe=True)
    route = AsyncMock()
    route.request.method = method
    route.request.url = "https://flow.google.com" + path
    await guard.route(route)
    route.fallback.assert_awaited_once()
    assert not guard.attempts


@pytest.mark.asyncio
async def test_status_read_still_allowed():
    route = AsyncMock()
    route.request.method = "POST"
    route.request.url = "https://flow.google.com/batchexecute?rpcids=iFxMud"
    route.request.post_data = urlencode({"f.req": json.dumps([[["iFxMud", "[]"]]])})
    await Binding(image_request(["a", "b", "c"]), probe=True).route(route)
    route.fallback.assert_awaited_once()


def image_request(names):
    from gflow_cli.api.image import ImageRef

    return StrictImageRequest(
        project_id=str(uuid4()),
        prompt="三图",
        refs=tuple(ImageRef(str(uuid4()), n, in_project=True) for n in names),
        on_bound=lambda *_: None,
    )


@pytest.mark.asyncio
async def test_attachment_fallbacks():
    from unittest.mock import Mock

    from gflow_cli.api.transports import _f61_binding as ui

    page = Mock()
    comp = AsyncMock()
    box = page.locator.return_value.first
    box.inner_text = AsyncMock(return_value="草稿")
    with pytest.raises(ValueError, match="草稿"):
        await ui._blank(page)
    box.inner_text.return_value = ""
    box.click = AsyncMock()
    loc = page.locator.return_value
    loc.count = AsyncMock(return_value=0)
    loc.nth.return_value.wait_for = AsyncMock()
    box.scroll_into_view_if_needed = AsyncMock(side_effect=ui.BrowserTimeout("timeout"))
    req = image_request(["同名", "同名", "同名"])
    assert await ui.attach(page, comp, req, "plus") == "mention"
    assert comp._mention_by_name.await_count == 3
    box.scroll_into_view_if_needed.side_effect = None
    box.drag_to = AsyncMock()
    loc.count.side_effect = [0, 0, 1, 1, 1, 2, 2, 2, 3]
    assert await ui.attach(page, comp, req, "plus") == "drag,drag,drag"
    assert box.drag_to.await_count == 3
    loc.count.side_effect = [0, 1]
    with pytest.raises(ValueError):
        await ui.attach(page, comp, req, "plus")


@pytest.mark.asyncio
async def test_plus_ready():
    from unittest.mock import Mock

    from gflow_cli.api.transports import _f61_binding as ui

    page = Mock()
    loc = page.locator.return_value
    loc.click = AsyncMock()
    loc.count = AsyncMock(return_value=0)
    loc.is_visible = AsyncMock(return_value=False)
    loc.wait_for = AsyncMock()
    loc.nth.return_value.wait_for = AsyncMock()
    opt = loc.locator.return_value
    opt.first.wait_for = AsyncMock()
    opt.first.fill = AsyncMock()
    row = opt.filter.return_value
    row.first.wait_for = AsyncMock()
    row.click = AsyncMock()
    row.count = AsyncMock(side_effect=[0, 1, 2, 2])
    assert await ui._plus(page, "a")
    opt.first.fill.assert_awaited_once()
    assert not await ui._plus(page, "b")
    row.click.assert_awaited_once()


@pytest.mark.asyncio
async def test_guard_closed_before_click(monkeypatch):
    from unittest.mock import Mock

    from gflow_cli.api.transports import _f61_binding as ui
    from gflow_cli.api.transports import migrated_composer

    page = AsyncMock()
    tab = page.context.new_page.return_value
    tab.evaluate.return_value = False
    tab.locator = Mock()
    tab.locator.return_value.first.inner_text = AsyncMock(return_value="")
    tab.locator.return_value.count = AsyncMock(return_value=0)
    comp = AsyncMock()
    comp.ensure_editor.return_value = "classic"
    monkeypatch.setattr(migrated_composer, "MigratedComposer", lambda: comp)
    req = image_request(["1", "2", "3"])
    with pytest.raises(ValueError, match="校验"):
        await ui.drive(page, req, mode="mention")
    tab.close.assert_awaited_once()
    tab.evaluate.return_value = True
    with pytest.raises(ValueError, match="安全"):
        await ui.drive(page, req)
    assert tab.close.await_count == 2


@pytest.mark.asyncio
async def test_probe_load_window_closes_before_settings(monkeypatch):
    from dataclasses import replace
    from unittest.mock import Mock

    from gflow_cli.api.transports import _f61_binding as ui
    from gflow_cli.api.transports import migrated_composer

    page = AsyncMock()
    tab = page.context.new_page.return_value
    tab.evaluate.return_value = False
    comp = AsyncMock()
    monkeypatch.setattr(migrated_composer, "MigratedComposer", lambda: comp)
    monkeypatch.setattr(ui, "_blank", AsyncMock())
    req = replace(image_request(["a", "b", "c"]), report=Mock())

    async def query(*_):
        route = AsyncMock()
        route.request.method = "POST"
        route.request.url = "https://flow.google.com/batchexecute?rpcids=o30O0e"
        route.request.post_data = urlencode({"f.req": json.dumps([[["o30O0e", "[]"]]])})
        await tab.route.await_args.args[1](route)
        if comp.apply_image_settings.await_count:
            route.abort.assert_awaited_once()
        else:
            route.fallback.assert_awaited_once()
        return "classic"

    async def click(**_):
        route = AsyncMock()
        route.request.method = "POST"
        route.request.url = "https://flow.google.com/batchexecute?rpcids=Z9cAtf"
        project = [None] * 5 + [req.project_id]
        refs = [[ref.name, None, None, None, 1] for ref in req.refs]
        row = [None, None, refs, 0, 3, req.model.value, None, project, [[[req.prompt]]], None, None]
        packet = json.dumps([[row], None, project])
        route.request.post_data = urlencode({"f.req": json.dumps([[["Z9cAtf", packet]]])})
        await tab.route.await_args.args[1](route)
        route.abort.assert_awaited_once()
        route.continue_.assert_not_awaited()

    comp.ensure_editor.side_effect = query
    comp.apply_image_settings.side_effect = query
    comp._pre_submit_gate.return_value.click.side_effect = click
    assert await ui.drive(page, req, mode="mention", probe=True) == []
    assert [call.args[0] for call in req.report.call_args_list] == ["mount", "wire"]
    assert req.report.call_args.args[1]["intercepted"]
    tab.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_collection_creation_and_archive(monkeypatch, tmp_path):
    from dataclasses import replace
    from unittest.mock import Mock

    from gflow_cli import f61_collections as fc
    from gflow_cli.f61_assets import Index, Target

    db = Index(tmp_path / "a.db")
    t = Target("0" * 64, str(uuid4()))
    db.configure(t, enabled=True, authorized=True)
    item, media, root, node = (str(uuid4()) for _ in range(4))
    frame = [
        [[root, None, ["款号"], t.project]],
        [[item, None, None, ["image", None, None, None, media], t.project]],
        [[media, t.project, item, None, None, [], [None, [1]]]],
    ]
    cloud = AsyncMock(target=t)
    cloud.frame.return_value = frame
    comp = AsyncMock()
    comp.ensure_editor.return_value = "classic"
    monkeypatch.setattr(fc, "MigratedComposer", lambda: comp)
    monkeypatch.setattr(fc.asyncio, "sleep", AsyncMock())
    tab = cloud.client.page.context.new_page.return_value
    tab.locator = Mock()
    loc = tab.locator.return_value
    loc.wait_for = AsyncMock()
    loc.get_attribute = AsyncMock(return_value="0")
    loc.click = AsyncMock()
    loc.fill = AsyncMock()
    loc.is_visible = AsyncMock(return_value=True)
    loc.press = AsyncMock(side_effect=lambda _: frame[0].append([node, root, ["正面"], t.project]))
    loc.first.drag_to = AsyncMock()
    names = ("款号", "正面")
    with pytest.raises(ValueError):
        await fc.ensure_path(db, cloud, names)
    line = await fc.ensure_path(db, cloud, names, create=True)
    assert line == ((root, "款号"), (node, "正面"))
    assert await fc.ensure_path(db, cloud, names, create=True) == line
    loc.press.assert_awaited_once()
    before = entries(frame, t.project)[media]
    cloud.listing.return_value = {media: replace(before, folder=node, lineage=line)}

    def denied():
        raise ValueError("授权撤销")

    with pytest.raises(ValueError, match="授权撤销"):
        await fc.archive(cloud, before, line, check=denied)
    loc.first.drag_to.assert_not_awaited()
    await fc.archive(cloud, before, line, check=lambda: db.require(t))
    loc.first.drag_to.assert_awaited_once()
    frame[0][1][2][0] = "变更"
    with pytest.raises(ValueError):
        await fc.archive(cloud, before, line, check=lambda: db.require(t))
    with pytest.raises(ValueError):
        await fc.ensure_path(db, cloud, names, create=True)
    db.close()


@pytest.mark.parametrize("names", [list("甲乙丙"), list("甲乙丙丁戊")])
def test_rich_prompt(names):
    req = image_request(names)
    guard = Binding(req)
    ids = tuple(r.name for r in req.refs)
    guard.arm(ids)
    parts = []
    for r in req.refs:
        parts.extend([[None, [[r.name, r.display_name]]], ["  "]])
    parts[-1][0] += req.prompt

    def matches():
        row = [
            None,
            None,
            [[i, None, None, None, 1] for i in ids],
            1,
            3,
            req.model.value,
            None,
            [None] * 5 + [req.project_id],
            [parts],
            None,
            None,
        ]
        return guard.matches(
            urlencode({"f.req": json.dumps([[["Z9cAtf", json.dumps([[row], None, row[7]])]]])})
        )

    assert matches()
    parts[0], parts[2] = parts[2], parts[0]
    assert not matches()
    parts[0], parts[2] = parts[2], parts[0]
    parts[-1][0] += "!"
    assert not matches()
