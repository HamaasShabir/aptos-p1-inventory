"""Stock bucket reads and writes. This is the only code that changes stock_buckets."""
from typing import NamedTuple

import asyncpg

from app import db
from app.domain import idempotency


class BucketPick(NamedTuple):
    sku: str
    node_id: str
    shard: int
    qty: int


# Each statement moves qty between two columns of ONE bucket row, and only if the
# source column holds enough. 0 rows updated means the bucket refused.
RESERVE_SQL = """
    UPDATE stock_buckets SET available = available - $4, reserved = reserved + $4
    WHERE sku = $1 AND node_id = $2 AND shard = $3 AND available >= $4
"""
RELEASE_SQL = """
    UPDATE stock_buckets SET reserved = reserved - $4, available = available + $4
    WHERE sku = $1 AND node_id = $2 AND shard = $3 AND reserved >= $4
"""
SELL_SQL = """
    UPDATE stock_buckets SET reserved = reserved - $4, sold = sold + $4
    WHERE sku = $1 AND node_id = $2 AND shard = $3 AND reserved >= $4
"""

# Every (sku, node) that stocks a cart SKU, even with 0 sellable: the allocation
# explanation needs those nodes and their safety stock to say why they were not used.
SNAPSHOT_SQL = """
    SELECT m.sku, m.node_id, n.lat, n.lon, m.safety_stock,
           COALESCE(SUM(b.available), 0)::int AS sellable,
           COUNT(b.shard)::int AS buckets
    FROM stock_meta m
    JOIN nodes n ON n.id = m.node_id
    LEFT JOIN stock_buckets b ON b.sku = m.sku AND b.node_id = m.node_id
    WHERE m.sku = ANY($1::text[])
    GROUP BY m.sku, m.node_id, n.lat, n.lon, m.safety_stock
"""

SKU_STOCK_SQL = """
    SELECT m.node_id, m.safety_stock,
           SUM(b.available)::int AS available,
           SUM(b.reserved)::int AS reserved,
           SUM(b.sold)::int AS sold
    FROM stock_meta m JOIN stock_buckets b USING (sku, node_id)
    WHERE m.sku = $1
    GROUP BY m.node_id, m.safety_stock
    ORDER BY m.node_id
"""


def in_lock_order(picks: list[BucketPick]) -> list[BucketPick]:
    """One entry per bucket (quantities added up), sorted by (sku, node_id, shard).

    Every writer locks buckets in this order, so no two can wait on each other in a
    cycle. The sort is done in Python (here and in reserve_buckets): SQL ORDER BY
    follows the database collation, which may order IDs differently.
    """
    totals: dict[tuple[str, str, int], int] = {}
    for pick in picks:
        bucket = (pick.sku, pick.node_id, pick.shard)
        totals[bucket] = totals.get(bucket, 0) + pick.qty
    return [BucketPick(*bucket, qty) for bucket, qty in sorted(totals.items())]


async def _move(conn: asyncpg.Connection, sql: str, picks: list[BucketPick]) -> BucketPick | None:
    """Run sql once per bucket, in lock order. Returns the first bucket that refused."""
    for pick in in_lock_order(picks):
        status = await conn.execute(sql, pick.sku, pick.node_id, pick.shard, pick.qty)
        if status != "UPDATE 1":
            return pick
    return None


# Pairs with more than one bucket row (hot SKUs) reserve in up to three steps.
# Postgres fact behind them (pinned by tests/integration/test_lock_semantics.py): an
# UPDATE or FOR UPDATE whose re-check fails KEEPS the row locked until the transaction
# ends. Only ROLLBACK TO SAVEPOINT releases such a stray lock. So a transaction never
# waits on a shard of a pair while it might hold another shard of that pair, except in
# shard order (step 3).

# Step 1, the probe. Never waits: SKIP LOCKED passes over rows other transactions hold,
# and the outer UPDATE touches only the row the subquery has just locked.
PROBE_SQL = """
    UPDATE stock_buckets SET available = available - $3, reserved = reserved + $3
    WHERE sku = $1 AND node_id = $2 AND available >= $3
      AND shard = (SELECT shard FROM stock_buckets
                   WHERE sku = $1 AND node_id = $2 AND available >= $3
                   ORDER BY random() LIMIT 1
                   FOR UPDATE SKIP LOCKED)
    RETURNING shard
"""

# Step 2, the targeted wait. The subquery takes no lock: it picks one random shard that
# this statement's snapshot shows with enough stock. The UPDATE then waits on that one
# row only, and re-checks available >= $3 once it gets it.
TARGETED_WAIT_SQL = """
    UPDATE stock_buckets SET available = available - $3, reserved = reserved + $3
    WHERE sku = $1 AND node_id = $2 AND available >= $3
      AND shard = (SELECT shard FROM stock_buckets
                   WHERE sku = $1 AND node_id = $2 AND available >= $3
                   ORDER BY random() LIMIT 1)
    RETURNING shard
"""

# Step 3, the full fallback. Locks every shard that has stock, in shard order (waiting
# where needed), and returns the current values, so the take across shards is exact.
LOCK_SHARDS_SQL = """
    SELECT shard, available FROM stock_buckets
    WHERE sku = $1 AND node_id = $2 AND available > 0
    ORDER BY shard
    FOR UPDATE
"""

# How each multi-shard reserve attempt ended, on this replica since it started.
# Read by GET /admin/shard-stats for the hot-SKU benchmark.
SHARD_PATHS = {"probe_hit": 0, "targeted_wait_hit": 0, "full_fallback_hit": 0, "short": 0}


def take_in_shard_order(rows: list, qty: int) -> list[tuple[int, int]] | None:
    """[(shard, units)] taking from the lowest shards first, or None if they hold too little."""
    plan = []
    need = qty
    for row in rows:
        if need == 0:
            break
        units = min(row["available"], need)
        plan.append((row["shard"], units))
        need -= units
    return plan if need == 0 else None


async def _reserve_sharded(conn: asyncpg.Connection, sku: str, node_id: str, qty: int) -> list[BucketPick]:
    """Take qty from a pair with several shards. [] means it holds too little."""
    # Every lock this pair takes from here on can be dropped by rolling back to here.
    # A rollback keeps the savepoint, so steps 2 and 3 reuse it. After a hit it stays
    # open until commit (nothing to undo, and no extra round trip while holding the row).
    await conn.execute("SAVEPOINT shard_take")

    shard = await conn.fetchval(PROBE_SQL, sku, node_id, qty)
    if shard is not None:
        SHARD_PATHS["probe_hit"] += 1
        return [BucketPick(sku, node_id, shard, qty)]
    # Missed: every shard with enough was locked, or none has enough.
    await conn.execute("ROLLBACK TO SAVEPOINT shard_take")

    # No shard of this pair is held now, so waiting on one of them keeps the lock order.
    shard = await conn.fetchval(TARGETED_WAIT_SQL, sku, node_id, qty)
    if shard is not None:
        SHARD_PATHS["targeted_wait_hit"] += 1
        return [BucketPick(sku, node_id, shard, qty)]
    # The re-check failed: that row may still be locked. Drop it before waiting in order.
    await conn.execute("ROLLBACK TO SAVEPOINT shard_take")

    plan = take_in_shard_order(await conn.fetch(LOCK_SHARDS_SQL, sku, node_id), qty)
    if plan is None:
        SHARD_PATHS["short"] += 1
        return []
    for shard, units in plan:
        # Already locked above, so this cannot wait; a refusal would be a bug.
        if await conn.execute(RESERVE_SQL, sku, node_id, shard, units) != "UPDATE 1":
            SHARD_PATHS["short"] += 1
            return []
    SHARD_PATHS["full_fallback_hit"] += 1
    return [BucketPick(sku, node_id, shard, units) for shard, units in plan]


# All of these must run inside a transaction. On failure, earlier buckets have already
# been changed, so the caller MUST roll back.

async def reserve_buckets(
    conn: asyncpg.Connection, wanted: list[tuple[str, str, int]], sharded: set[tuple[str, str]],
) -> tuple[list[BucketPick], str | None]:
    """available -> reserved for each (sku, node_id, qty); a pair listed twice is taken once.

    Pairs are taken in sorted order, the same lock order every writer uses. A pair in
    `sharded` (several bucket rows) uses _reserve_sharded; any other pair has one row,
    shard 0, and gets the plain conditional UPDATE, which may wait on it.
    Returns (the buckets taken, one per shard; None) or (partial, the SKU that was short).
    """
    totals: dict[tuple[str, str], int] = {}
    for sku, node_id, qty in wanted:
        totals[(sku, node_id)] = totals.get((sku, node_id), 0) + qty
    taken: list[BucketPick] = []
    for (sku, node_id), qty in sorted(totals.items()):
        if (sku, node_id) in sharded:
            picks = await _reserve_sharded(conn, sku, node_id, qty)
        elif await conn.execute(RESERVE_SQL, sku, node_id, 0, qty) == "UPDATE 1":
            picks = [BucketPick(sku, node_id, 0, qty)]
        else:
            picks = []
        if not picks:
            return taken, sku
        taken += picks
    return taken, None


async def release_buckets(conn: asyncpg.Connection, picks: list[BucketPick]) -> bool:
    """reserved -> available."""
    return await _move(conn, RELEASE_SQL, picks) is None


async def sell_buckets(conn: asyncpg.Connection, picks: list[BucketPick]) -> bool:
    """reserved -> sold."""
    return await _move(conn, SELL_SQL, picks) is None


async def read_snapshot(pool: asyncpg.Pool, skus: list[str]) -> tuple[dict, dict, dict, set]:
    """One unlocked, advisory query:
    ({node: {sku: sellable}}, {node: (lat, lon)}, {node: {sku: safety_stock}},
     {(sku, node) with more than one bucket row})."""
    snapshot: dict[str, dict[str, int]] = {}
    coords: dict[str, tuple[float, float]] = {}
    safety: dict[str, dict[str, int]] = {}
    sharded: set[tuple[str, str]] = set()
    for row in await pool.fetch(SNAPSHOT_SQL, skus):
        snapshot.setdefault(row["node_id"], {})[row["sku"]] = row["sellable"]
        safety.setdefault(row["node_id"], {})[row["sku"]] = row["safety_stock"]
        coords[row["node_id"]] = (row["lat"], row["lon"])
        if row["buckets"] > 1:
            sharded.add((row["sku"], row["node_id"]))
    return snapshot, coords, safety, sharded


async def read_sku_stock(pool: asyncpg.Pool, sku: str) -> list[dict]:
    """Per node. on_hand is what is physically still there: sold units have left."""
    return [
        {
            "node_id": row["node_id"],
            "on_hand": row["available"] + row["reserved"] + row["safety_stock"],
            "safety_stock": row["safety_stock"],
            "available_online": row["available"],
            "reserved": row["reserved"],
            "sold": row["sold"],
        }
        for row in await pool.fetch(SKU_STOCK_SQL, sku)
    ]


# ---------------------------------------------------------------- rebalance

MAX_SHARDS = 64

LOCK_PAIR_SQL = "SELECT shard_count FROM stock_meta WHERE sku = $1 AND node_id = $2 FOR UPDATE"
PAIR_BUCKETS_SQL = """
    SELECT shard, available, reserved, sold FROM stock_buckets
    WHERE sku = $1 AND node_id = $2 ORDER BY shard
"""


def even_split(total: int, count: int) -> list[int]:
    """total units over count shards; the first (total % count) shards get one more."""
    return [total // count + (1 if shard < total % count else 0) for shard in range(count)]


def _counts(row) -> dict:
    return {"available": row["available"], "reserved": row["reserved"], "sold": row["sold"]}


async def rebalance(
    pool: asyncpg.Pool, endpoint: str, key: str, sku: str, node_id: str, count: int,
) -> tuple[int, dict]:
    """Spread a pair's AVAILABLE stock evenly over shards 0..count-1, in one transaction.

    Reserved and sold never move: release and sell use the shard recorded in
    reservation_lines. Shards >= count keep their reserved and sold and get available 0;
    a row left holding nothing is deleted. The idempotency row commits with the change.
    """
    digest = idempotency.hash_of({"sku": sku, "node_id": node_id, "count": count})
    row = await idempotency.lookup(pool, endpoint, key)
    if row is not None and row["status"] == "DONE":
        return idempotency.replay(row, digest)
    try:
        async with db.transaction(pool) as conn:
            await idempotency.claim(conn, endpoint, key, digest)
            code, body = await _rebalance(conn, sku, node_id, count)
            await idempotency.complete(conn, endpoint, key, code, body, None)
        return code, body
    except idempotency.DuplicateKey:
        return idempotency.replay(await idempotency.lookup(pool, endpoint, key), digest)


async def _rebalance(conn: asyncpg.Connection, sku: str, node_id: str, count: int) -> tuple[int, dict]:
    # 1. Rebalances of one pair queue here. No other writer locks stock_meta, and this
    #    waits while holding no bucket, so it adds no wait cycle.
    old_count = await conn.fetchval(LOCK_PAIR_SQL, sku, node_id)
    if old_count is None:
        return 404, {"code": "SKU_NODE_NOT_FOUND", "sku": sku, "node_id": node_id}

    # 2. Lock every bucket row of the pair in shard order, the order every writer uses.
    rows = await conn.fetch(PAIR_BUCKETS_SQL + " FOR UPDATE", sku, node_id)
    before = {row["shard"]: _counts(row) for row in rows}

    # 3. Target available per shard: kept shards share the total, retired ones get 0.
    kept = even_split(sum(row["available"] for row in rows), count)
    target = {shard: 0 for shard in before} | dict(enumerate(kept))

    await conn.executemany(
        "INSERT INTO stock_buckets (sku, node_id, shard, available, reserved, sold)"
        " VALUES ($1, $2, $3, 0, 0, 0)",
        [(sku, node_id, shard) for shard in range(count) if shard not in before],
    )
    # Only `available` is written. The rows are already ours, so the order cannot matter
    # for waiting; it is still the shard order.
    await conn.executemany(
        "UPDATE stock_buckets SET available = $4 WHERE sku = $1 AND node_id = $2 AND shard = $3",
        [(sku, node_id, shard, units) for shard, units in sorted(target.items())],
    )
    await conn.execute(
        "DELETE FROM stock_buckets WHERE sku = $1 AND node_id = $2 AND shard >= $3"
        " AND available = 0 AND reserved = 0 AND sold = 0",
        sku, node_id, count,
    )
    await conn.execute(
        "UPDATE stock_meta SET shard_count = $3 WHERE sku = $1 AND node_id = $2",
        sku, node_id, count,
    )

    after = {row["shard"]: _counts(row) for row in await conn.fetch(PAIR_BUCKETS_SQL, sku, node_id)}
    return 200, {
        "sku": sku,
        "node_id": node_id,
        "shard_count": {"before": old_count, "after": count},
        "shards": [
            {"shard": shard, "before": before.get(shard), "after": after.get(shard)}
            for shard in sorted(before.keys() | after.keys())
        ],
    }
