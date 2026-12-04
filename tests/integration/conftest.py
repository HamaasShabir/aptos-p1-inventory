"""Every integration test starts with an empty PSP and must leave all invariants intact."""
import time

import httpx
import pytest

from harness import datagen, invariant_checker
from tests.conftest import BASE_URL, DB_URL
from tests.helpers import PAYMENT_URL


@pytest.fixture(autouse=True)
async def invariants_hold_after_each_test():
    # Start from nothing, in both places, so the PSP and the database describe the same world.
    await datagen.reset_payment_mock(PAYMENT_URL)
    await datagen.load_stock(DB_URL, [], [], [])
    yield
    results = await invariant_checker.run_checks(DB_URL, PAYMENT_URL)
    failed = {name: [dict(row) for row in rows[:5]] for name, rows in results if rows}
    assert not failed


@pytest.fixture
def psp_default():
    """await psp_default("charge"): the outcome for charges sent without X-Force-Outcome,
    such as re-charges from recovery."""
    async def _set(outcome: str | None):
        await datagen.reset_payment_mock(PAYMENT_URL, outcome)

    return _set


@pytest.fixture(scope="session", autouse=True)
def nginx_reaches_both_replicas():
    """After compose recreates the replicas, nginx needs up to its DNS `valid` time
    (5 s) to find their new addresses. Wait for that instead of restarting nginx."""
    seen = set()
    with httpx.Client(base_url=BASE_URL, timeout=2) as client:
        for _ in range(150):
            try:
                seen.add(client.get("/health").headers.get("X-Replica"))
            except httpx.HTTPError:
                pass
            if {"app1", "app2"} <= seen:
                return
            time.sleep(0.2)
    raise RuntimeError(f"nginx reached only {seen} within 30 s")
