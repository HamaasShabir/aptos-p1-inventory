"""Hot-SKU sharding (docs/DESIGN.md section 11): reserve across shards, release and sell the exact
shards, rebalance under load. The autouse fixture runs every invariant check afterwards,
including the per-bucket ones (reserved and sold = the lines on that exact shard)."""
import asyncio
import random
import uuid
from collections import Counter

import pytest

from tests.helpers import checkout, gather_capped, reserve, skus, status_of, warehouses


async def shards(pool, sku="A", node="N1") -> dict[int, tuple[int, int, int]]:
    """{shard: (available, reserved, sold)}"""
    rows = await pool.fetch(
        "SELECT shard, available, reserved, sold FROM stock_buckets"
        " WHERE sku = $1 AND node_id = $2 ORDER BY shard",
        sku, node,
    )
    return {row["shard"]: (row["available"], row["reserved"], row["sold"]) for row in rows}


async def lines_of(pool, reservation_id: str) -> list[tuple[int, int]]:
    """[(shard, qty)] of one reservation."""
    rows = await pool.fetch(
        "SELECT shard, qty FROM reservation_lines WHERE reservation_id = $1 ORDER BY shard",
        reservation_id,
    )
    return [(row["shard"], row["qty"]) for row in rows]


async def deadlocks(pool) -> int:
    return await pool.fetchval("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")


async def rebalance(client, count: int, key: str | None = None, node="N1", sku="A"):
    headers = {"Idempotency-Key": key or str(uuid.uuid4())}
    return await client.post(f"/admin/skus/{sku}/shards", json={"node_id": node, "count": count}, headers=headers)


async def _reserved_across_shards(client, pool) -> str:
    """80 units in 8 shards of 10; qty 25 fits no single shard, so it is taken from 0, 1, 2."""
    response = await reserve(client, str(uuid.uuid4()), [("A", 25)])
    assert response.status_code == 201
    assert response.json()["lines"] == [{"sku": "A", "node_id": "N1", "qty": 25}]
    return response.json()["reservation_id"]


@pytest.mark.stress
async def test_500_concurrent_reserves_on_8_shards_keep_every_invariant(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 400)], shards=8)
    before_deadlocks = await deadlocks(pool)
    rng = random.Random(3)
    qtys = [rng.choice((1, 1, 1, 2)) for _ in range(500)]

    responses = await gather_capped(reserve(client, str(uuid.uuid4()), [("A", q)]) for q in qtys)

    codes = Counter(r.status_code for r in responses)
    assert set(codes) <= {201, 409}, codes
    granted = sum(q for q, r in zip(qtys, responses) if r.status_code == 201)
    buckets = await shards(pool)
    assert sum(b[1] for b in buckets.values()) == granted
    assert sum(b[0] + b[1] for b in buckets.values()) == 400
    assert min(min(b) for b in buckets.values()) >= 0
    # Stock only goes down here, so a refused qty-1 request means the pair was empty then
    # and stays empty: anything left over would be a false OUT_OF_STOCK.
    if any(q == 1 and r.status_code == 409 for q, r in zip(qtys, responses)):
        assert sum(b[0] for b in buckets.values()) == 0
    assert len(buckets) == 8
    assert await deadlocks(pool) == before_deadlocks
    print(f"500 requests on 8 shards: {dict(codes)}, {granted} of 400 units reserved")


async def test_qty_larger_than_any_shard_is_taken_across_shards(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)

    reservation = await _reserved_across_shards(client, pool)

    # The full fallback takes from the lowest shards first, one line per shard.
    assert await lines_of(pool, reservation) == [(0, 10), (1, 10), (2, 5)]
    buckets = await shards(pool)
    assert [buckets[s] for s in (0, 1, 2, 3)] == [(0, 10, 0), (0, 10, 0), (5, 5, 0), (10, 0, 0)]
    view = (await client.get(f"/reservations/{reservation}")).json()
    assert view["lines"] == [{"sku": "A", "node_id": "N1", "qty": 25}]


async def test_more_than_the_pair_holds_is_out_of_stock(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)
    response = await reserve(client, str(uuid.uuid4()), [("A", 81)])
    assert response.status_code == 409
    assert response.json() == {"code": "OUT_OF_STOCK", "sku": "A"}
    assert all(b == (10, 0, 0) for b in (await shards(pool)).values())


@pytest.mark.stress
async def test_one_unit_in_one_of_8_shards_has_exactly_one_winner(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)], shards=8)
    assert [b[0] for b in (await shards(pool)).values()] == [1, 0, 0, 0, 0, 0, 0, 0]

    responses = await asyncio.gather(
        *(reserve(client, str(uuid.uuid4()), [("A", 1)]) for _ in range(50))
    )

    assert Counter(r.status_code for r in responses) == {201: 1, 409: 49}
    assert (await shards(pool))[0] == (0, 1, 0)


async def test_confirmed_checkout_sells_exactly_the_recorded_shards(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)
    reservation = await _reserved_across_shards(client, pool)

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "charge")

    assert response.status_code == 201
    buckets = await shards(pool)
    assert [buckets[s] for s in (0, 1, 2)] == [(0, 0, 10), (0, 0, 10), (5, 0, 5)]
    assert all(buckets[s] == (10, 0, 0) for s in range(3, 8))
    assert await status_of(pool, reservation) == "CONSUMED"


async def test_declined_checkout_returns_exactly_the_recorded_shards(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)
    reservation = await _reserved_across_shards(client, pool)

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "decline")

    assert response.status_code == 402
    assert all(b == (10, 0, 0) for b in (await shards(pool)).values())
    assert await status_of(pool, reservation) == "RELEASED"


@pytest.mark.expiry
async def test_expiry_returns_exactly_the_recorded_shards(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)
    reservation = await _reserved_across_shards(client, pool)
    ttl = await pool.fetchval(
        "SELECT EXTRACT(EPOCH FROM expires_at - created_at)::float8 FROM reservations WHERE id = $1",
        reservation,
    )
    assert ttl <= 10, "the stack is not running with a short RESERVATION_TTL_S (use make test)"

    await asyncio.sleep(ttl + 2.5)

    assert await status_of(pool, reservation) == "EXPIRED"
    assert all(b == (10, 0, 0) for b in (await shards(pool)).values())


async def test_rebalance_is_idempotent_and_validated(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    key = str(uuid.uuid4())

    first = await rebalance(client, 4, key)
    replay = await rebalance(client, 4, key)
    reused = await rebalance(client, 5, key)
    missing_key = await client.post("/admin/skus/A/shards", json={"node_id": "N1", "count": 2})
    unknown = await rebalance(client, 2, node="N9")
    too_many = await rebalance(client, 65)

    assert first.status_code == 200 and replay.status_code == 200
    assert replay.content == first.content
    assert first.json()["shard_count"] == {"before": 1, "after": 4}
    assert [s["after"]["available"] for s in first.json()["shards"]] == [3, 3, 2, 2]
    assert reused.status_code == 422
    assert missing_key.status_code == 400
    assert unknown.status_code == 404 and unknown.json()["code"] == "SKU_NODE_NOT_FOUND"
    assert too_many.status_code == 422
    assert await pool.fetchval("SELECT shard_count FROM stock_meta WHERE sku = 'A'") == 4


async def test_shrinking_keeps_rows_that_hold_reserved_or_sold(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 80)], shards=8)
    # Hold 2 units on shard 6 and sell 1 on shard 7, by hand-made reservations.
    for shard, qty, status in ((6, 2, "HELD"), (7, 1, "CONSUMED")):
        reservation = uuid.uuid4()
        await pool.execute(
            "INSERT INTO reservations (id, cart_id, status, ship_lat, ship_lon, expires_at)"
            " VALUES ($1, 'c', $2, 0, 0, now() + interval '1 hour')", reservation, status,
        )
        await pool.execute(
            "INSERT INTO reservation_lines VALUES ($1, 'A', 'N1', $2, $3)", reservation, shard, qty,
        )
        await pool.execute(  # the checker compares the lines' nodes with the decision's
            "INSERT INTO allocation_decisions VALUES ($1, '[{\"node\": \"N1\"}]', '[]', '{}', '{}')",
            reservation,
        )
        column = "reserved" if status == "HELD" else "sold"
        await pool.execute(
            f"UPDATE stock_buckets SET available = available - $2, {column} = {column} + $2"
            " WHERE sku = 'A' AND node_id = 'N1' AND shard = $1", shard, qty,
        )

    response = await rebalance(client, 2)

    assert response.status_code == 200
    by_shard = {s["shard"]: s for s in response.json()["shards"]}
    assert set(by_shard) == set(range(8))
    # 77 available spread over shards 0 and 1; reserved and sold stay where they were.
    assert by_shard[0]["after"] == {"available": 39, "reserved": 0, "sold": 0}
    assert by_shard[1]["after"] == {"available": 38, "reserved": 0, "sold": 0}
    assert by_shard[6]["after"] == {"available": 0, "reserved": 2, "sold": 0}
    assert by_shard[7]["after"] == {"available": 0, "reserved": 0, "sold": 1}
    assert all(by_shard[s]["after"] is None for s in (2, 3, 4, 5))
    assert sorted(await shards(pool)) == [0, 1, 6, 7]


@pytest.mark.stress
async def test_rebalance_under_concurrent_reserves_moves_only_available(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 2000)], shards=8)
    before_deadlocks = await deadlocks(pool)
    # Some stock already held and sold on assorted shards before the load starts.
    for _ in range(10):
        reservation = await reserve(client, str(uuid.uuid4()), [("A", 3)])
        assert reservation.status_code == 201
    sold = await reserve(client, str(uuid.uuid4()), [("A", 300)])  # fits no shard of 250
    assert (await checkout(client, str(uuid.uuid4()), {"reservation_id": sold.json()["reservation_id"]},
                           "charge")).status_code == 201

    rng = random.Random(5)
    qtys = [rng.randint(1, 3) for _ in range(400)]

    async def rebalances():
        await asyncio.sleep(0.05)
        shrink = await rebalance(client, 3)
        await asyncio.sleep(0.05)
        grow = await rebalance(client, 8)
        return shrink, grow

    *responses, (shrink, grow) = await asyncio.gather(
        *(reserve(client, str(uuid.uuid4()), [("A", q)]) for q in qtys), rebalances()
    )

    assert Counter(r.status_code for r in responses) == {201: len(qtys)}  # 2,000 units: room for all
    for change in (shrink, grow):
        assert change.status_code == 200
        body = change.json()
        assert sum(s["before"]["available"] for s in body["shards"] if s["before"]) == sum(
            s["after"]["available"] for s in body["shards"] if s["after"]
        )
        for s in body["shards"]:
            if s["before"] and s["after"]:
                assert (s["before"]["reserved"], s["before"]["sold"]) == (s["after"]["reserved"], s["after"]["sold"])
            if s["after"] is None:  # deleted: only a retired row that held nothing but available
                assert s["shard"] >= body["shard_count"]["after"]
                assert (s["before"]["reserved"], s["before"]["sold"]) == (0, 0)
    assert shrink.json()["shard_count"] == {"before": 8, "after": 3}
    assert grow.json()["shard_count"] == {"before": 3, "after": 8}
    assert await deadlocks(pool) == before_deadlocks
    # The autouse fixture then checks the sum and per-bucket invariants on every shard.
