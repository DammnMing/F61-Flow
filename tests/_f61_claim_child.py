"""供进程中断场景单独导入，不加载 pytest 场景。"""

import asyncio
import os

from gflow_cli.f61_assets import Target
from gflow_cli.f61_claims import ClaimQueue

A = Target("Alpha", "p")
B = Target("beta", "q")


def child_run(path, phase, started, release):
    async def prepare(key, target):
        if phase == "claimed":
            os._exit(41)

    async def submit(key, target):
        if phase == "pending":
            os._exit(42)
        if phase == "active":
            started.set()
            assert release.wait(30)
        return "media"

    async def download(key, target, media):
        if phase == "download":
            os._exit(43)
        return b"image"

    queue = ClaimQueue(path)
    assert (
        asyncio.run(queue.execute("one", A, prepare=prepare, submit=submit, download=download))
        == "done"
    )
