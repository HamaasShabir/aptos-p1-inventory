"""Reserving stock through nginx, so both replicas take part."""
import asyncio
import uuid
from collections import Counter

import asyncpg
import pytest

from harness import datagen
from tests.conftest import DB_URL
from tests.helpers import (
    SHIP_TO, bucket, reserve, skus, wait_until_blocked_by, warehouses,
)

S7 = datagen.north_of_ship_to(-5)


@pytest.mark.stress
async def test_last_unit_has_exactly_one_winner(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])

    responses = await asyncio.gather(
        *(reserve(client, str(uuid.uuid4()), [("A", 1)]) for _ in range(50))
    )

    assert Counter(r.status_code for r in responses) == {201: 1, 409: 49}
    assert all(r.json() == {"code": "OUT_OF_STOCK", "sku": "A"} for r in responses if r.status_code == 409)
    assert {r.headers["X-Replica"] for r in responses} == {"app1", "app2"}
    assert await bucket(pool, "A", "N1") == (0, 1, 0)


@pytest.mark.stress
async def test_many_concurrent_reserves_never_oversell(client, pool, load):
    await load(warehouses(5), skus("A"), [("A", f"N{i}", 0, 8) for i in range(1, 6)])

    responses = await asyncio.gather(
        *(reserve(client, str(uuid.uuid4()), [("A", 1)]) for _ in range(300))
    )

    codes = Counter(r.status_code for r in responses)
    assert set(codes) <= {201, 409}
    totals = await pool.fetchrow(
        "SELECT SUM(available)::int AS available, SUM(reserved)::int AS reserved,"
        " MIN(available) AS lowest FROM stock_buckets"
    )
    print(f"300 requests for 40 units: {dict(codes)}, reserved={totals['reserved']}")
    assert totals["lowest"] >= 0
    assert totals["reserved"] <= 40
    assert totals["reserved"] == codes[201]
    assert totals["available"] + totals["reserved"] == 40


async def test_safety_stock_is_never_sold_online(client, pool, reseed):
    # S7 has 3 units of A on hand and a safety stock of 2: one unit is sellable.
    await reseed("worked-examples")
    one = await reserve(client, str(uuid.uuid4()), [("A", 1)], S7)
    assert one.status_code == 201
    assert one.json()["lines"] == [{"sku": "A", "node_id": "S7", "qty": 1}]

    nodes = {n["node_id"]: n for n in (await client.get("/inventory/A")).json()["nodes"]}
    assert nodes["S7"] == {
        "node_id": "S7", "on_hand": 3, "safety_stock": 2,
        "available_online": 0, "reserved": 1, "sold": 0,
    }

    await reseed("worked-examples")
    two = await reserve(client, str(uuid.uuid4()), [("A", 2)], S7)
    assert two.json()["lines"] == [{"sku": "A", "node_id": "W1", "qty": 2}]


async def test_out_of_stock_when_only_safety_stock_could_cover(client, pool, reseed):
    await reseed("worked-examples")
    for node in ("W1", "W2"):
        drained = await reserve(client, str(uuid.uuid4()), [("A", 10)], S7)
        assert drained.json()["lines"][0]["node_id"] == node

    refused = await reserve(client, str(uuid.uuid4()), [("A", 2)], S7)

    assert refused.status_code == 409
    assert refused.json() == {"code": "OUT_OF_STOCK", "sku": "A"}
    assert await bucket(pool, "A", "S7") == (1, 0, 0)


async def test_failed_line_reserves_nothing(client, pool, load):
    await load(warehouses(1), skus("A", "B"), [("A", "N1", 0, 5), ("B", "N1", 0, 1)])
    response = await reserve(client, str(uuid.uuid4()), [("A", 1), ("B", 2)])
    assert response.json() == {"code": "OUT_OF_STOCK", "sku": "B"}
    assert await bucket(pool, "A", "N1") == (5, 0, 0)
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 0


async def test_read_back_a_reservation(client, reseed):
    await reseed("worked-examples")
    created = (await reserve(client, str(uuid.uuid4()), [("B", 2), ("A", 1)])).json()

    body = (await client.get(f"/reservations/{created['reservation_id']}")).json()

    assert body["status"] == "HELD"
    assert body["lines"] == created["lines"]
    assert body["expires_at"] == created["expires_at"]
    assert (await client.get(f"/reservations/{uuid.uuid4()}")).status_code == 404
    assert (await client.get("/inventory/NOPE")).status_code == 404


async def test_invalid_carts_are_rejected(client, reseed):
    await reseed("worked-examples")
    for lines in ([], [("A", 0)], [("A", 1)] * 31):
        assert (await reserve(client, str(uuid.uuid4()), lines)).status_code == 422


# The two tests below hold a bucket's row lock from outside, which forces the exact
# interleaving: the request has read its snapshot and is waiting on the conditional UPDATE.

async def _start_request_behind_a_locked_bucket(client, pool, load, holder):
    await load(warehouses(2), skus("A"), [("A", "N1", 0, 5), ("A", "N2", 0, 5)])
    tx = holder.transaction()
    await tx.start()
    await holder.execute("UPDATE stock_buckets SET available = 0 WHERE sku = 'A' AND node_id = 'N1'")
    await holder.execute("UPDATE stock_meta SET initial_sellable = 0 WHERE sku = 'A' AND node_id = 'N1'")
    request = asyncio.create_task(reserve(client, str(uuid.uuid4()), [("A", 1)]))
    await wait_until_blocked_by(pool, holder)
    assert not request.done()
    return tx, request


@pytest.mark.stress
async def test_waiter_rechecks_and_retries_when_the_other_tx_commits(client, pool, load):
    async with pool.acquire() as holder:
        tx, request = await _start_request_behind_a_locked_bucket(client, pool, load, holder)
        await tx.commit()  # N1 is now empty: the waiting UPDATE must match 0 rows
        response = await request

    assert response.status_code == 201
    assert response.json()["lines"] == [{"sku": "A", "node_id": "N2", "qty": 1}]
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1
    assert await pool.fetchval("SELECT count(*) FROM idempotency_keys") == 1


@pytest.mark.stress
async def test_waiter_proceeds_when_the_other_tx_rolls_back(client, pool, load):
    async with pool.acquire() as holder:
        tx, request = await _start_request_behind_a_locked_bucket(client, pool, load, holder)
        await tx.rollback()
        response = await request

    assert response.json()["lines"] == [{"sku": "A", "node_id": "N1", "qty": 1}]


@pytest.mark.stress
async def test_five_lost_races_store_a_409(client, pool, load):
    """The retry cap: a cart is refused after 5 lost races even though N6 still has stock."""
    await load(warehouses(6), skus("A"), [("A", f"N{i}", 0, 1) for i in range(1, 7)])
    key = str(uuid.uuid4())
    # Own connections, not the pool's: the pool must stay free for wait_until_blocked_by.
    holders = [await asyncpg.connect(DB_URL) for _ in range(5)]
    try:
        transactions = []
        for i, holder in enumerate(holders, start=1):
            tx = holder.transaction()
            await tx.start()
            await holder.execute("UPDATE stock_buckets SET available = 0 WHERE node_id = $1", f"N{i}")
            await holder.execute("UPDATE stock_meta SET initial_sellable = 0 WHERE node_id = $1", f"N{i}")
            transactions.append(tx)
        request = asyncio.create_task(reserve(client, key, [("A", 1)]))
        for holder, tx in zip(holders, transactions):
            await wait_until_blocked_by(pool, holder)
            await tx.commit()
        response = await request
    finally:
        for holder in holders:
            await holder.close()

    assert response.status_code == 409
    assert await bucket(pool, "A", "N6") == (1, 0, 0)
    replayed = await reserve(client, key, [("A", 1)], SHIP_TO)
    assert (replayed.status_code, replayed.content) == (409, response.content)
