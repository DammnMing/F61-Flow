"""在真实子进程中打断队列，所有提交及下载均由本地替身完成。"""

import asyncio
import multiprocessing
from unittest.mock import AsyncMock

import pytest
from pytest_bdd import given, scenarios, then, when

from gflow_cli.f61_assets import Target
from gflow_cli.f61_claims import ClaimQueue, Entry
from tests._f61_claim_child import A, B, child_run

scenarios("f61_claims.feature")


@pytest.fixture
def shared(tmp_path):
    path = tmp_path / "queue.db"
    queue = ClaimQueue(path)
    for key, style in (("one", "s"), ("two", "S"), ("three", "other")):
        queue.register(Entry(key, key, style, "蓝", "v1", frozenset({A, B, Target("alpha", "q")})))
    return path


def _start(path, phase):
    ctx = multiprocessing.get_context("spawn")
    started, release = ctx.Event(), ctx.Event()
    child = ctx.Process(target=child_run, args=(path, phase, started, release))
    child.start()
    return child, started, release


@given("两个进程共享本机队列")
def _shared(shared):
    assert ClaimQueue(shared).status("one") == "ready"


@when("其中一个进程已持有账号或占用同款色版本", target_fixture="outcomes")
def _compete(shared):
    child, started, release = _start(shared, "active")
    try:
        assert started.wait(30)
        queue = ClaimQueue(shared)
        submit = AsyncMock(return_value="other")
        download = AsyncMock(return_value=b"ok")

        def execute(key, target):
            return asyncio.run(queue.execute(key, target, submit=submit, download=download))

        results = [
            execute("three", Target("alpha", "q")),
            execute("two", B),
            asyncio.run(queue.recover("one", A, verify=AsyncMock(), download=download)),
            execute("three", B),
        ]
        submit.assert_awaited_once_with("three", B)
        download.assert_awaited_once_with("three", B, "other")
    finally:
        release.set()
        child.join(30)
    assert child.exitcode == 0
    return results


@then("竞争任务不得提交且不同账号的独立任务可继续")
def _check(outcomes, shared):
    assert outcomes == ["busy", "duplicate", "busy", "done"]
    assert ClaimQueue(shared).result("one") == b"image"


def _crash(path, phase, code):
    child, _, release = _start(path, phase)
    child.join(30)
    assert child.exitcode == code
    assert ClaimQueue(path).status("one") == phase


@given("任务已领取且尚未写入提交意图")
def _claim(shared):
    _crash(shared, "claimed", 41)


@given("任务已写入意图但没有可靠媒体编号")
def _pending(shared):
    _crash(shared, "pending", 42)


@given("任务已经保留原账号项目及媒体编号")
def _media(shared):
    _crash(shared, "download", 43)


@when("原进程退出后重新核对任务")
@when("重启后无法核实原任务与成图归属")
@when("重新核实归属后独立补取")
def _recover(shared):
    async def verify(attempt):
        return attempt if attempt.media else None

    download = AsyncMock(return_value=b"recovered")
    queue = ClaimQueue(shared)
    state = asyncio.run(queue.recover("one", A, verify=verify, download=download))
    if state == "done":
        download.assert_awaited_once_with("one", A, "media")
    else:
        download.assert_not_awaited()


@then("仅释放未提交任务且恢复操作不会生成")
def _ready(shared):
    assert ClaimQueue(shared).status("one") == "ready"


@then("转人工并拒绝改派或换键重发")
def _manual(shared):
    queue = ClaimQueue(shared)
    assert queue.status("one") == "manual"
    for key, reason in (("one", "not_ready"), ("two", "duplicate")):
        submit = AsyncMock()
        assert asyncio.run(queue.execute(key, B, submit=submit, download=AsyncMock())) == reason
        submit.assert_not_awaited()


@then("仅调用下载且已完成结果可在重启后读取")
def _done(shared):
    assert ClaimQueue(shared).result("one") == b"recovered"
