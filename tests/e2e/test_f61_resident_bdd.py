"""显式指定仓库外的清单并授权十张才运行。"""

import asyncio
import os
from pathlib import Path

import pytest
from pytest_bdd import given, scenarios, then, when

from gflow_cli.f61 import Batch, run_batch

scenarios("../features/f61_resident.feature")


@given("仓库外已授权的十款三图清单", target_fixture="plan")
def plan(e2e_profile_dir: Path) -> tuple[Batch, Path]:
    source = os.getenv("F61_ACCEPTANCE_MANIFEST")
    if not source or os.getenv("F61_AUTHORIZE_IMAGES") != "10":
        pytest.skip("未授权首轮实测")
    path = Path(source).resolve()
    if path.is_relative_to(Path(__file__).resolve().parents[2]):
        pytest.fail("请将清单放在仓库外")
    batch = Batch.model_validate_json(path.read_bytes())
    if len(batch.jobs) != 10 or e2e_profile_dir.name != f"profile_{batch.profile}":
        pytest.fail("验收数量或账号不符")
    root = path.parent / "待验收"
    if root.exists():
        pytest.fail("验收目录已存在，请先核对历史任务，禁止重复提交")
    return batch, root


@when("在同一项目逐款生成一张")
def generate(plan: tuple[Batch, Path]) -> None:
    batch, root = plan
    created = asyncio.run(run_batch(batch, root, authorized=10))
    assert created == 10


@then("十份回执和成图通过离线复查且不会重发")
def verify(plan: tuple[Batch, Path]) -> None:
    batch, root = plan
    created = asyncio.run(run_batch(batch, root, authorized=0))
    assert created == 0
