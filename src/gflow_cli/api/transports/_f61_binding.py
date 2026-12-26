"""F61 独占编辑页。只有单次、结构完整且和任务一致的图片请求可以离开。"""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import asyncio
import json
import re
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qs, urlsplit
from uuid import UUID

from playwright.async_api import TimeoutError as BrowserTimeout

from gflow_cli.api.image import BoundImageRequest
from gflow_cli.api.transports._mc_common import (
    COMPOSER,
    DIRECT_COMMAND_CHANNEL_FRAGMENT,
    IMAGE_STATUS_SUBMIT_RPC,
    IMAGE_SUBMIT_RPC,
    LISTING_RPC,
    STATUS_RPCS,
    SUBMIT_RPCS,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from playwright.async_api import Page, Route

    from gflow_cli.api.dto import GeneratedImage
    from gflow_cli.api.transports.migrated_composer import MigratedComposer

_CHIPS = "flow-prompt-box flow-image-ingredient-chip"
# FLOW_WIRE_RPCS.md 中的续写、编辑、放大、图层和 SVG 也会创建内容。
_GENERATE = {
    *SUBMIT_RPCS,
    IMAGE_STATUS_SUBMIT_RPC,
    IMAGE_SUBMIT_RPC,
    "fZytfe",
    "jIps6",
    "p0UkFb",
    "SPrCad",
    "LcEY2c",
    "NY6MHc",
    "b7qELb",
}
_READS = {*STATUS_RPCS, LISTING_RPC, "nzlxg", "UpteDb", "ngNC2", "HTrJv", "uwAyfb", "tRARke"}
# 两次空白项目页加载均观测到的初始化批次。挂载参考图前关闭该例外。
_PAGE_LOAD = {
    "o30O0e",
    "Yizz8d",
    "cPZSdc",
    "KV2T2d",
    "NfrxTb",
    "LPzVkd",
    "qJcgMc",
    "mrlkwd",
    "yBhWQ",
}


@dataclass(frozen=True, kw_only=True)
class StrictImageRequest(BoundImageRequest):
    report: Callable[[str, dict[str, Any]], None] | None = None
    authorize: Callable[[], None] | None = None


def _consistent_batch(raw: str, ids: set[str]) -> bool:
    """检查地址中的操作编号与请求内的每一组操作是否相符。"""
    try:
        (body,) = parse_qs(raw, keep_blank_values=True, errors="strict")["f.req"]
        groups = json.loads(body)
        if not isinstance(groups, list):
            return False
        actual: set[str] = set()
        for group in cast(list[Any], groups):
            if not isinstance(group, list) or not group:
                return False
            for frame in cast(list[Any], group):
                if not isinstance(frame, list) or not frame or not isinstance(frame[0], str):
                    return False
                actual.add(frame[0])
        return bool(ids and actual == ids)
    except (ValueError, TypeError, KeyError, RecursionError):
        return False


class Binding:
    def __init__(self, request: StrictImageRequest, *, probe: bool = False):
        self.req = request
        self.probe = probe
        self.loading = False
        self.ids: tuple[str, ...] = ()
        self.seen = asyncio.Event()
        self.valid = False
        self.attempts = 0
        self.names = tuple(r.display_name for r in request.refs)

    def arm(self, ids: tuple[str, ...]) -> None:
        expected = len(self.req.refs) + len(self.req.ref_paths) or 3
        if (
            self.attempts
            or expected not in (3, 5)
            or len(set(ids)) != expected
            or len(ids) != expected
            or not all(ids)
        ):
            raise ValueError("异常提交或参考图不完整")
        self.ids = ids

    def _prompt(self, value: Any) -> bool:
        if value == [[[self.req.prompt]]]:
            return True
        if not self.names or len(self.names) != len(self.ids):
            return False
        parts: list[Any] = []
        for i, (media, name) in enumerate(zip(self.ids, self.names, strict=True)):
            parts.extend(
                [
                    [None, [[media, name]]],
                    ["  " + (self.req.prompt if i == len(self.ids) - 1 else "")],
                ]
            )
        return value == [parts]

    def matches(self, raw: str) -> bool:
        try:
            (body,) = parse_qs(raw, keep_blank_values=True, errors="strict")["f.req"]
            ((frame,),) = json.loads(body)
            if frame[0] != IMAGE_STATUS_SUBMIT_RPC:
                return False
            packet = json.loads(frame[1])
            (row,) = packet[0]
            return bool(
                self.ids
                and row[2] == [[i, None, None, None, 1] for i in self.ids]
                and row[5] == self.req.model.value
                and row[7][5] == packet[2][5] == self.req.project_id
                and self._prompt(row[8])
                and not row[10]
            )
        except (ValueError, TypeError, KeyError, IndexError, RecursionError):
            return False

    async def _background(self, route: Route, ids: set[str], *, project_host: bool) -> None:
        loading = self.loading and not self.ids and project_host
        reads = _READS | _PAGE_LOAD if loading else _READS
        if not self.probe or ids <= reads:
            await route.fallback()
        else:
            # 预演拒绝未知后台批次，继续等可核验的生成请求，超时则停止。
            await route.abort("blockedbyclient")

    async def route(self, route: Route) -> None:
        r = route.request
        url = urlsplit(r.url)
        rpc = parse_qs(url.query).get("rpcids", [])
        ids = {i for group in rpc for i in group.split(",")}
        batch = url.path.lower().rstrip("/").endswith("/batchexecute")
        alternate = (
            DIRECT_COMMAND_CHANNEL_FRAGMENT in url.path
            or "batchgenerate" in url.path.lower()
            or "batchasyncgenerate" in url.path.lower()
        )
        project_host = url.scheme == "https" and url.hostname == "flow.google.com"
        if r.method != "POST":
            await route.fallback()
            return
        if not alternate and not ids & _GENERATE:
            if not batch:
                await route.fallback()
                return
            if _consistent_batch(r.post_data or "", ids):
                await self._background(route, ids, project_host=project_host)
                return
        self.attempts += 1
        try:
            self.valid = (
                self.attempts == 1
                and batch
                and not alternate
                and project_host
                and rpc == [IMAGE_STATUS_SUBMIT_RPC]
                and self.matches(r.post_data or "")
            )
            if self.valid and not self.probe and self.req.authorize:
                self.req.authorize()
            if self.valid and self.req.report:
                self.req.report(
                    "wire", dict(ids=self.ids, intercepted=self.probe, time=time.time())
                )
            if self.valid and not self.probe and self.req.authorize:
                self.req.authorize()
        except Exception:
            self.valid = False
        finally:
            self.seen.set()
        if self.valid and not self.probe:
            await route.continue_()
        else:
            await route.abort("blockedbyclient")


async def _blank(page: Page) -> None:
    text = await page.locator(COMPOSER).first.inner_text()
    if text.replace("\u200b", "").strip() or await page.locator(f"{_CHIPS}, .mention-chip").count():
        raise ValueError("编辑器已有草稿")


async def _plus(page: Page, name: str) -> bool:
    pop = page.locator("flow-add-menu-popover-content")
    try:
        await page.locator("button.add-menu-trigger:visible").click(timeout=2200)
        row = pop.locator("button.asset-item").filter(has_text=re.compile(re.escape(name)))
        await pop.locator("button.asset-item").first.wait_for(state="visible", timeout=4000)
        if not await row.count():
            await pop.locator("input:visible").first.fill(name, timeout=2500)
        await row.first.wait_for(state="visible", timeout=4500)
        if await row.count() != 1:
            return False
        chips = page.locator(_CHIPS)
        count = await chips.count()
        await row.click(timeout=2500)
        detail = pop.locator("button.detail-add-to-prompt-btn:visible")
        # 选中后详情按钮可能短暂可见，随后附件自动就绪。
        try:
            await chips.nth(count).wait_for(state="visible", timeout=450)
        except BrowserTimeout:
            if await chips.count() == count and await detail.is_visible():
                await detail.click(timeout=2000)
        await chips.nth(count).wait_for(state="visible", timeout=3000)
        await pop.wait_for(state="hidden", timeout=2000)
        return True
    except BrowserTimeout:
        if await page.locator(_CHIPS).count():
            raise
        return False
    finally:
        if await pop.is_visible():
            await page.keyboard.press("Escape")


async def _drag(page: Page, media: str) -> bool:
    tile = page.locator(f'img[data-media-id="{UUID(media)}"]').first
    try:
        await tile.scroll_into_view_if_needed(timeout=2200)
        await tile.drag_to(page.locator(COMPOSER).first, timeout=3000)
        return True
    except BrowserTimeout:
        return False


async def attach(page: Page, composer: MigratedComposer, req: StrictImageRequest, mode: str) -> str:
    names = [ref.display_name for ref in req.refs]
    if mode == "mention":
        for n, name in enumerate(names, 1):
            await composer._mention_by_name(page, name, expect_chips=n)
        return mode
    methods: list[str] = []
    chips = page.locator(_CHIPS)
    for n, ref in enumerate(req.refs):
        if await chips.count() != n:
            raise ValueError("附件数量异常")
        if (
            mode == "plus"
            and names.count(ref.display_name) == 1
            and await _plus(page, ref.display_name)
        ):
            methods.append("plus")
        else:
            if await chips.count() != n:
                raise ValueError("选图结果未明")
            if not await _drag(page, ref.name):
                if n or await chips.count():
                    raise ValueError("拖拽结果未明")
                await _blank(page)
                return await attach(page, composer, req, "mention")
            methods.append("drag")
        await chips.nth(n).wait_for(state="visible", timeout=3500)
        if await chips.count() != n + 1:
            raise ValueError("附件数量不符")
    await page.locator(COMPOSER).first.click(timeout=3000)
    await composer._caret_to_end(page)
    return ",".join(methods)


async def drive(
    page: Page, req: StrictImageRequest, *, probe: bool = False, mode: str = "plus"
) -> list[GeneratedImage]:
    from gflow_cli.api.transports.migrated_composer import MigratedComposer

    comp = MigratedComposer()
    tab = await page.context.new_page()
    guard = Binding(req, probe=probe)
    try:
        await tab.route("**/*", guard.route)
        guard.loading = True
        if await comp.ensure_editor(tab, req.project_id) != "classic" or await tab.evaluate(
            "!!navigator.serviceWorker.controller"
        ):
            raise ValueError("编辑器不能安全核验")
        await _blank(tab)
        guard.loading = False
        await comp.apply_image_settings(tab, req)
        await _blank(tab)
        start = time.monotonic()
        if req.refs:
            ids = tuple(ref.name for ref in req.refs)
            method = await attach(tab, comp, req, mode)
        else:
            ids = await comp.attach_references(tab, req.project_id, req.ref_paths)
            guard.names = tuple(
                chip["text"].strip().removeprefix("@").strip()
                for chip in await comp.read_chips(tab)
            )
            method = "upload"
        await comp.send_prompt(tab, req.prompt, append=True)
        if req.report:
            req.report("mount", dict(method=method, seconds=time.monotonic() - start))
        if probe:
            submit = await comp._pre_submit_gate(tab)
            guard.arm(ids)
            await submit.click(timeout=5000)
            await asyncio.wait_for(guard.seen.wait(), 20)
            images = []
        else:
            images = await comp.submit_images_and_observe(
                tab, req, reference_ids=ids, before_click=lambda: guard.arm(ids)
            )
        if not guard.valid:
            raise ValueError("实际提交未通过校验")
        return images
    finally:
        await tab.close()
