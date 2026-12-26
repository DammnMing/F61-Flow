"""可选的 Flow 原生集合。只创建与归档，绝不回收集合。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any
from uuid import UUID

from gflow_cli.api.transports.migrated_composer import MigratedComposer

if TYPE_CHECKING:
    from collections.abc import Callable

    from playwright.async_api import Locator, Page

    from gflow_cli.f61_assets import Index, Target
    from gflow_cli.f61_cloud import FlowCloud
    from gflow_cli.f61_sync import Entry

Lineage = tuple[tuple[str, str], ...]


class Tree:
    def __init__(self, frame: Any, project: str):
        self.nodes: dict[str, tuple[str, str]] = {}
        rows: list[Any] = frame[0] or []
        for row in rows:
            if row[3] != project or row[0] in self.nodes or not isinstance(row[2][0], str):
                raise ValueError("集合归属异常")
            self.nodes[row[0]] = (row[1] or "", row[2][0])

    def path(self, node: str) -> Lineage:
        route: list[tuple[str, str]] = []
        while node:
            if node not in self.nodes or len(route) >= len(self.nodes):
                raise ValueError("集合路径不完整")
            parent, name = self.nodes[node]
            route.append((node, name))
            node = parent
        return tuple(reversed(route))

    def child(self, parent: str, name: str) -> str | None:
        matches = [i for i, v in self.nodes.items() if v == (parent, name)]
        if len(matches) > 1:
            raise ValueError("同级集合重名")
        return matches[0] if matches else None


def _row(page: Page, node: str) -> Locator:
    return page.locator(f'.library-nested-list .nested-list-row[data-item-id="{UUID(node)}"]')


async def _open(page: Page, project: str, path: Lineage) -> None:
    if await MigratedComposer().ensure_editor(page, project) != "classic":
        raise ValueError("无法核实集合编辑器")
    for depth, (node, _) in enumerate(path):
        row = _row(page, node)
        await row.wait_for(state="visible", timeout=5000)
        if await row.get_attribute("data-depth") != str(depth):
            raise ValueError("集合层级变化")
        await row.click(timeout=4000)


async def archive(
    cloud: FlowCloud, e: Entry, lineage: Lineage, *, check: Callable[[], None]
) -> None:
    """只允许从根目录移动一张已核实的上传图，重复调用只验证。"""
    from gflow_cli.f61_cloud import entries

    t = cloud.target
    node = lineage[-1][0]
    frame = await cloud.frame()
    current = entries(frame, t.project)[e.media]
    if (
        not current.upload
        or current.trash
        or current.item != e.item
        or Tree(frame, t.project).path(node) != lineage
    ):
        raise ValueError("归档目标已变动，待核对")
    if current.folder == node:
        return
    if current.folder:
        raise ValueError("不移动已归档素材")
    tab = await cloud.client.page.context.new_page()
    try:
        await _open(tab, t.project, ())
        for (parent, _), (child, _) in zip(lineage[:-1], lineage[1:], strict=True):
            if not await _row(tab, child).is_visible():
                await (
                    _row(tab, parent)
                    .locator('mat-icon:text-is("keyboard_arrow_down")')
                    .click(timeout=4000)
                )
                await _row(tab, child).wait_for(state="visible", timeout=4000)
        target = _row(tab, node)
        tile = tab.locator(f'img[data-media-id="{UUID(e.media)}"]').first
        await cloud.verify()
        check()
        await tile.drag_to(target, timeout=5500)
        await _verify_archive(cloud, e, lineage)
    finally:
        await tab.close()


async def _verify_archive(cloud: FlowCloud, e: Entry, lineage: Lineage) -> None:
    stable = 0
    for _ in range(5):
        now = (await cloud.listing())[e.media]
        stable = (
            stable + 1 if now.item == e.item and now.lineage == lineage and not now.trash else 0
        )
        if stable == 2:
            return
        await asyncio.sleep(1)
    raise ValueError("归档结果待核对")


def _authorize_collection(
    index: Index, cloud: FlowCloud, t: Target, check: Callable[[], None] | None
) -> None:
    if cloud.target != t:
        raise ValueError("集合目标已变动")
    index.require(t)
    if check:
        check()


async def ensure_path(
    index: Index,
    cloud: FlowCloud,
    names: tuple[str, ...],
    *,
    create: bool = False,
    check: Callable[[], None] | None = None,
) -> Lineage:
    t = cloud.target

    _authorize_collection(index, cloud, t, check)
    if not names or any(not s.strip() or s.strip() != s or not s.isprintable() for s in names):
        raise ValueError("集合路径无效")
    route: Lineage = ()
    parent = ""
    tree = Tree(await cloud.frame(), t.project)
    for name in names:
        ident = tree.child(parent, name)
        key = (*t, parent, name)
        saved = index.db.execute(
            """SELECT node FROM collections WHERE account=? AND project=?
            AND parent=? AND name=?""",
            key,
        ).fetchone()
        if saved and saved[0] and saved[0] != ident:
            raise ValueError("已登记集合缺失或变化")
        if not ident:
            if saved or not create:
                raise ValueError("集合不存在或创建待核对")
            tab = await cloud.client.page.context.new_page()
            try:
                await _open(tab, t.project, route)
                await cloud.verify()
                with index.db:
                    _authorize_collection(index, cloud, t, check)
                    index.db.execute("INSERT INTO collections VALUES(?,?,?,?,NULL)", key)
                await tab.locator(
                    'button.library-action-button:has(mat-icon:text-is("add"))'
                ).click(timeout=4000)
                field = tab.locator("input.item-rename-input")
                await field.fill(name, timeout=4500)
                _authorize_collection(index, cloud, t, check)
                await field.press("Enter")
                for _ in range(5):
                    tree = Tree(await cloud.frame(), t.project)
                    ident = tree.child(parent, name)
                    if ident:
                        break
                    await asyncio.sleep(1)
                if not ident:
                    raise ValueError("集合创建待核对")
            finally:
                await tab.close()
        if tree.path(ident) != (*route, (ident, name)):
            raise ValueError("集合路径冲突")
        with index.db:
            index.db.execute(
                """INSERT INTO collections VALUES(?,?,?,?,?)
            ON CONFLICT(account,project,parent,name) DO UPDATE SET node=excluded.node
            WHERE node IS NULL""",
                (*key, ident),
            )
        parent = ident
        route = tree.path(parent)
    return route


async def organize(index: Index, cloud: FlowCloud, media: str, *, create: bool = False) -> None:
    """只接受调用者逐张指定的有效上传。多用途且目录不同的素材不猜归属。"""
    import json

    t = cloud.target
    index.require(t)
    copy = next((r for r in index.copies(t) if r["media"] == media), None)
    if not copy or not copy["active"] or copy["source"] != "upload" or copy["protected"]:
        raise ValueError("非当前可归档上传")
    h = copy["hash"]
    paths = {
        ("通用素材", "人台", r["version"])
        if r["role"] == "common"
        else (
            "商品实拍",
            r["style"],
            r["color"],
            r["version"],
            "正面" if r["role"] == "front" else "背面",
        )
        for r in index.db.execute(
            "SELECT * FROM wanted WHERE account=? AND project=? AND hash=?", (*t, h)
        )
    }
    if len(paths) != 1:
        raise ValueError("逻辑目录缺失或不唯一")
    names = paths.pop()
    allowed = index.write_check(t, h, media=media)

    def check() -> None:
        allowed()
        if cloud.target != t or not any(r == copy for r in index.copies(t)):
            raise ValueError("归档目标已变化")

    e = (await cloud.listing())[media]
    if e.item != copy["item"] or not e.upload or e.trash:
        raise ValueError("归档条目冲突")
    if e.folder and tuple(v[1] for v in e.lineage) != names:
        raise ValueError("保留原集合")
    line = await ensure_path(index, cloud, names, create=create, check=check)
    with index.db:
        index.db.execute("BEGIN IMMEDIATE")
        index.require(t)
        prior = index.db.execute(
            "SELECT status FROM locations WHERE account=? AND project=? AND media=?", (*t, media)
        ).fetchone()
        if e.lineage != line and prior:
            raise ValueError("原归档记录待核对")
        if h not in index.jobs(t):
            raise ValueError("分配已变化")
        index.db.execute(
            "INSERT OR REPLACE INTO locations VALUES(?,?,?,?,'filing')",
            (*t, media, json.dumps(line)),
        )
    await cloud.archive(e, line, check=check)
    with index.db:
        index.db.execute(
            "UPDATE locations SET status='filed' WHERE account=? AND project=? AND media=?",
            (*t, media),
        )
