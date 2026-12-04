"""Stock bucket reads and writes. This is the only code that changes stock_buckets."""
from typing import NamedTuple

import asyncpg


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
           COALESCE(SUM(b.available), 0)::int AS sellable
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
    cycle. The sort lives only here: SQL ORDER BY follows the database collation,
    which may order IDs differently from Python.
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


# All three must run inside a transaction. On failure, earlier buckets have already
# been changed, so the caller MUST roll back.

async def reserve_buckets(conn: asyncpg.Connection, picks: list[BucketPick]) -> BucketPick | None:
    """available -> reserved. Returns None on success, otherwise the bucket that was short."""
    return await _move(conn, RESERVE_SQL, picks)


async def release_buckets(conn: asyncpg.Connection, picks: list[BucketPick]) -> bool:
    """reserved -> available."""
    return await _move(conn, RELEASE_SQL, picks) is None


async def sell_buckets(conn: asyncpg.Connection, picks: list[BucketPick]) -> bool:
    """reserved -> sold."""
    return await _move(conn, SELL_SQL, picks) is None


async def read_snapshot(pool: asyncpg.Pool, skus: list[str]) -> tuple[dict, dict, dict]:
    """One unlocked, advisory query:
    ({node: {sku: sellable}}, {node: (lat, lon)}, {node: {sku: safety_stock}})."""
    snapshot: dict[str, dict[str, int]] = {}
    coords: dict[str, tuple[float, float]] = {}
    safety: dict[str, dict[str, int]] = {}
    for row in await pool.fetch(SNAPSHOT_SQL, skus):
        snapshot.setdefault(row["node_id"], {})[row["sku"]] = row["sellable"]
        safety.setdefault(row["node_id"], {})[row["sku"]] = row["safety_stock"]
        coords[row["node_id"]] = (row["lat"], row["lon"])
    return snapshot, coords, safety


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
