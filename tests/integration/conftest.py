"""Every integration test must leave the stock invariants intact."""
import pytest

from harness import invariant_checker
from tests.conftest import DB_URL


@pytest.fixture(autouse=True)
async def invariants_hold_after_each_test():
    yield
    results = await invariant_checker.run_checks(DB_URL)
    failed = {name: [dict(row) for row in rows[:5]] for name, rows in results if rows}
    assert not failed
