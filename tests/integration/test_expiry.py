"""Expiry by TTL alone. Needs the stack started with a short RESERVATION_TTL_S."""
import asyncio
import random
import uuid

import pytest

from tests.helpers import bucket, events, log_lines, reserve, skus, status_of, warehouses

pytestmark = pytest.mark.expiry


async def _ttl_seconds(pool, reservation_id: str) -> float:
    ttl = await pool.fetchval(
        "SELECT EXTRACT(EPOCH FROM expires_at - created_at)::float8 FROM reservations WHERE id = $1",
        reservation_id,
    )
    assert ttl <= 10, "the stack is not running with a short RESERVATION_TTL_S (use make test)"
    return ttl


async def test_hold_expires_without_any_api_call(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    created = await reserve(client, str(uuid.uuid4()), [("A", 3)])
    reservation = created.json()["reservation_id"]
    ttl = await _ttl_seconds(pool, reservation)

    held = (await client.get("/inventory/A")).json()["nodes"][0]
    assert (held["available_online"], held["reserved"]) == (7, 3)

    await asyncio.sleep(ttl + 2.5)  # nothing is called while the hold runs out

    assert await bucket(pool, "A", "N1") == (10, 0, 0)
    assert await status_of(pool, reservation) == "EXPIRED"


@pytest.mark.stress
async def test_both_sweepers_race_new_reserves_on_the_same_buckets(client, pool, load):
    stock = [(sku, node, 0, 500) for sku in "ABC" for node in ("N1", "N2")]
    await load(warehouses(2), skus("A", "B", "C"), stock)
    before = {s: len(log_lines(s)) for s in ("app1", "app2", "postgres")}
    rng = random.Random(7)

    def multi_line_cart():
        # Several buckets per cart, listed in random order: lock order is what is under test.
        return [(sku, 1) for sku in rng.sample("ABC", rng.randint(2, 3))]

    async def burst(batches: int, size: int, pause_s: float):
        pending = []
        for _ in range(batches):
            pending += [
                asyncio.create_task(reserve(client, str(uuid.uuid4()), multi_line_cart()))
                for _ in range(size)
            ]
            await asyncio.sleep(pause_s)
        return await asyncio.gather(*pending)

    async def later_burst():
        await asyncio.sleep(2.5)  # start just before the first batch begins to expire
        return await burst(batches=40, size=10, pause_s=0.1)

    first, second = await asyncio.gather(burst(batches=10, size=10, pause_s=0.3), later_burst())
    responses = first + second
    assert {r.status_code for r in responses} == {201}
    ttl = await _ttl_seconds(pool, responses[0].json()["reservation_id"])

    await asyncio.sleep(ttl + 3)

    assert await pool.fetchval("SELECT count(*) FROM reservations WHERE status <> 'EXPIRED'") == 0
    assert await pool.fetchval("SELECT count(*) FROM stock_buckets WHERE available <> 500 OR reserved <> 0") == 0

    new = {s: log_lines(s)[before[s]:] for s in before}
    assert not [line for s in new for line in new[s] if "deadlock" in line.lower()]
    logged = events(new["app1"] + new["app2"])
    assert not [e for e in logged if e["level"] == "ERROR"]
    swept = [e for e in logged if e["event"] == "reservations_expired"]
    # Not asserted: which replica sweeps is timing. Replicas recreated together tick in near
    # lockstep, and the first tick takes every due row (1 run in 10 had app1 do it all).
    # Each reservation was expired by exactly one sweeper, exactly once.
    assert sum(e["count"] for e in swept) == len(responses)
    per_replica = {r: sum(e["count"] for e in swept if e["replica"] == r) for r in ("app1", "app2")}
    print(f"{len(responses)} reservations expired, by replica: {per_replica}")
