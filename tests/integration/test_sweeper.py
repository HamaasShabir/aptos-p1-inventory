"""Sweeper rules that do not need a short TTL: expiry is forced by editing expires_at."""
import asyncio
import uuid

import pytest

from harness import invariant_checker
from tests.conftest import DB_URL
from tests.helpers import bucket, eventually, events, log_lines, reserve, skus, status_of, warehouses

EXPIRE_NOW = "UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = ANY($1::uuid[])"


async def _held(client, sku: str) -> str:
    response = await reserve(client, str(uuid.uuid4()), [(sku, 2)])
    return response.json()["reservation_id"]


@pytest.mark.stress
async def test_sweeper_never_releases_in_checkout(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _held(client, "A")
    await pool.execute("UPDATE reservations SET status = 'IN_CHECKOUT' WHERE id = $1", reservation)
    await pool.execute(EXPIRE_NOW, [reservation])

    await asyncio.sleep(2.5)  # at least two sweeps on each replica

    assert await status_of(pool, reservation) == "IN_CHECKOUT"
    assert await bucket(pool, "A", "N1") == (8, 2, 0)


@pytest.mark.stress
async def test_one_corrupt_reservation_does_not_stall_expiry(client, pool, load):
    await load(warehouses(1), skus("A", "B", "C"), [(s, "N1", 0, 10) for s in "ABC"])
    corrupt, healthy_b, healthy_c = [await _held(client, sku) for sku in "ABC"]
    # Bucket A loses the units that the corrupt reservation's lines say are reserved.
    await pool.execute("UPDATE stock_buckets SET reserved = 0, available = 10 WHERE sku = 'A'")
    try:
        await pool.execute(EXPIRE_NOW, [corrupt, healthy_b, healthy_c])

        async def healthy_expired():
            return [await status_of(pool, r) for r in (healthy_b, healthy_c)] == ["EXPIRED"] * 2

        await eventually(healthy_expired)
        assert await status_of(pool, corrupt) == "HELD"
        assert await bucket(pool, "B", "N1") == (10, 0, 0)
        assert await bucket(pool, "C", "N1") == (10, 0, 0)

        # Later expiries still go through while the corrupt row sits at the front of the queue.
        later = await _held(client, "B")
        await pool.execute(EXPIRE_NOW, [later])

        async def later_expired():
            return await status_of(pool, later) == "EXPIRED"

        await eventually(later_expired)

        async def error_logged():
            logged = events(log_lines("app1") + log_lines("app2"))
            return any(
                e["event"] == "expiry_release_refused" and e["level"] == "ERROR"
                and e["reservation_id"] == corrupt and e["buckets"][0]["sku"] == "A"
                for e in logged
            )

        await eventually(error_logged)

        failed = [name for name, rows in await invariant_checker.run_checks(DB_URL) if rows]
        assert "per bucket: reserved = lines of HELD/IN_CHECKOUT" in failed
    finally:
        await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])  # remove the corruption
