"""三账号离线演算，数值仅用于边界测试。"""

from dataclasses import replace
from itertools import permutations

import pytest

from gflow_cli.f61_assets import Target
from gflow_cli.f61_scheduling import Account, Budget, Task, Window, advise, observe

A, B, C = (Target(name, "project-" + name) for name in "abc")
ALL = frozenset((A, B, C))
TASK = Task("sample", "ready", ALL, ALL, ALL, ALL)
POOL = tuple(
    Account(t, True, True, "healthy", 1, False, n)
    for t, n in zip((A, B, C), (1, 0, 0), strict=True)
)
LIMITS = Budget({"descendants": 80, "rss": 100}, 3, 2)
OK = {"descendants": 79, "rss": 99}


def stable():
    state = Window()
    for i in range(6):
        state = observe(LIMITS, state, i, OK)
    return state


def test_repeatable():
    for pool in permutations(POOL):
        result = advise(TASK, pool, stable())
        assert result.target == B
        assert result.key == TASK.key
        assert result.reason == "selected"
    assert advise(TASK, (), stable()).reason == "no_candidate"


def test_filter_order():
    pool = (
        replace(POOL[0], enabled=False, authorized=False, health="restricted"),
        replace(POOL[1], health="restricted", remaining=0),
        replace(POOL[2], remaining=0, busy=True),
    )
    decision = advise(TASK, pool, stable())
    assert decision.target is None
    assert dict(decision.rejected) == {A: "unauthorized", B: "unhealthy", C: "quota"}
    assert advise(TASK, (pool[0], pool[1], POOL[2]), stable()).target == C


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"authorized": False}, "unauthorized"),
        ({"enabled": False}, "unauthorized"),
        ({"busy": True}, "busy"),
        ({"busy": None}, "busy"),
        ({"health": None}, "unhealthy"),
        ({"remaining": None}, "quota"),
        ({"remaining": -1}, "quota"),
    ],
)
def test_account(changes, reason):
    assert advise(TASK, (replace(POOL[1], **changes),), stable()).rejected == ((B, reason),)


@pytest.mark.parametrize("field", ["approved", "mannequin", "front", "back"])
def test_exact_ownership(field):
    task = replace(TASK, **{field: frozenset((Target("b", "other"), C))})
    assert advise(task, POOL, stable()).target == C
    assert (
        advise(replace(task, front=frozenset((A,)), back=frozenset((B,))), POOL, stable()).target
        is None
    )


@pytest.mark.parametrize("status", ["held", "submitted", "completed", "unknown", None])
def test_no_replay(status):
    task = replace(TASK, status=status)
    assert advise(task, POOL[1:], stable()).target is None


def test_bad_pool_and_capacity():
    for pool in (POOL + POOL[:1], (replace(POOL[0], in_flight=None), POOL[1])):
        assert advise(TASK, pool, stable()).reason == "invalid_pool"
    assert advise(TASK, (replace(POOL[0], in_flight=3), POOL[1]), stable()).reason == "capacity"


@pytest.mark.parametrize(
    "sample",
    [
        None,
        {},
        {"descendants": 0},
        dict(OK, rss=None),
        dict(OK, descendants=-1),
        dict(OK, descendants=float("nan")),
        dict(OK, descendants=float("inf")),
        dict(OK, rss=True),
        dict(OK, rss="missing"),
        dict(OK, descendants=80),
        dict(OK, rss=101),
    ],
)
def test_stop_and_ramp(sample):
    state = observe(LIMITS, stable(), 6, sample)
    assert state.limit == 0
    assert advise(TASK, POOL, state).target is None
    for i, limit in enumerate((0, 1, 1, 2, 2, 3, 3, 3), 7):
        state = observe(LIMITS, state, i, OK)
        assert state.limit == limit
        assert (advise(TASK, POOL, state).target == B) == (limit > 1)
    assert observe(LIMITS, state, 15, None).limit == 0


def test_replay_and_gap():
    for seq in (4, 5, 7):
        state = observe(LIMITS, stable(), seq, OK)
        assert state.limit == 0
        assert state.sequence >= 5


@pytest.mark.parametrize(
    "args",
    [
        ({}, 1, 1),
        ({"descendants": 0}, 1, 1),
        ({"descendants": float("nan")}, 1, 1),
        ({"descendants": 1}, 0, 1),
        ({"descendants": 1}, 1, 0),
    ],
)
def test_invalid_budget(args):
    with pytest.raises(ValueError):
        Budget(*args)


def test_budget_change_restarts_window():
    state = observe(replace(LIMITS, stable_samples=3), stable(), 6, OK)
    assert state.limit == 0 and state.stable == 1
    assert observe(LIMITS, stable(), True, OK).limit == 0


def test_serial_claims_and_restrictions():
    pool = list(POOL)
    for i in (1, 2):
        result = advise(replace(TASK, key=f"task-{i}"), tuple(pool), stable())
        assert result.target == pool[i].target
        pool[i] = replace(pool[i], busy=True, in_flight=1)
    assert advise(TASK, tuple(pool), stable()).reason == "capacity"
    assert (
        advise(TASK, (replace(POOL[0], health="restricted", in_flight=3), POOL[1]), stable()).reason
        == "capacity"
    )
    assert advise(replace(TASK, front=frozenset()), POOL, stable()).rejected == tuple(
        (t, "ownership") for t in (A, B, C)
    )
