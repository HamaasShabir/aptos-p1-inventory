"""Reservation creation and reads."""
import asyncio
import json
import logging
import random
import uuid
from collections.abc import Iterable

import asyncpg

from app import config, db
from app.domain import allocator, idempotency, inventory

MAX_ATTEMPTS = 5
JITTER_S = (0.005, 0.025)  # pause between lost races, so retries spread out
log = logging.getLogger("reservations")


class LostRace(Exception):
    """A bucket no longer held enough when we tried to take from it."""

    def __init__(self, sku: str):
        self.sku = sku


def merge_lines(lines: Iterable[tuple[str, int]]) -> dict[str, int]:
    """{sku: total qty}. A SKU listed twice is one line with the quantities added."""
    merged: dict[str, int] = {}
    for sku, qty in lines:
        merged[sku] = merged.get(sku, 0) + qty
    return merged


async def create(
    pool: asyncpg.Pool, endpoint: str, key: str,
    cart_id: str, lines: dict[str, int], ship_to: tuple[float, float],
) -> tuple[int, dict]:
    """Returns (201, reservation), (409, OUT_OF_STOCK) or the stored answer for this key."""
    digest = idempotency.request_hash(cart_id, lines, ship_to)

    # Shortcut for plain replays. Not a guard: the insert in _reserve_once is.
    row = await idempotency.lookup(pool, endpoint, key)
    if row is not None and row["status"] == "DONE":
        return idempotency.replay(row, digest)

    short_sku, lost_races = None, 0
    for attempt in range(MAX_ATTEMPTS):
        if attempt > 0:
            await asyncio.sleep(random.uniform(*JITTER_S))
        snapshot, coords, safety, sharded = await inventory.read_snapshot(pool, list(lines))
        allocation = allocator.allocate(
            list(lines.items()), snapshot, coords, ship_to, safety=safety,
            max_expansions=config.ALLOC_MAX_EXPANSIONS, budget_ms=config.ALLOC_BUDGET_MS,
        )
        if allocation.unfilled_sku is not None:
            short_sku = allocation.unfilled_sku
            break
        try:
            body = await _reserve_once(pool, endpoint, key, digest, cart_id, ship_to, allocation, sharded)
            return 201, body
        except LostRace as lost:
            short_sku, lost_races = lost.sku, lost_races + 1  # rolled back; retry on a fresh snapshot
        except idempotency.DuplicateKey:
            # Rolled back. The winner has committed, so a new transaction can read its answer.
            return idempotency.replay(await idempotency.lookup(pool, endpoint, key), digest)

    if lost_races == MAX_ATTEMPTS:
        # Every attempt's snapshot showed enough stock and every attempt lost a race, so
        # stock may remain: a false OUT_OF_STOCK candidate. (Otherwise the last snapshot
        # itself showed too little.) The harness counts these per client key.
        log.info("out_of_stock_after_lost_races", extra={"fields": {"endpoint": endpoint, "key": key, "sku": short_sku}})
    return await idempotency.store_rejection(
        pool, endpoint, key, digest, 409, {"code": "OUT_OF_STOCK", "sku": short_sku}
    )


async def _reserve_once(
    pool: asyncpg.Pool, endpoint: str, key: str, digest: str,
    cart_id: str, ship_to: tuple[float, float], allocation: allocator.Allocation,
    sharded: set[tuple[str, str]],
) -> dict:
    """One transaction. Any exception rolls back everything, including the key row."""
    reservation_id = uuid.uuid4()

    async with db.transaction(pool) as conn:
        await idempotency.claim(conn, endpoint, key, digest)
        expires_at = await conn.fetchval(
            "INSERT INTO reservations (id, cart_id, status, ship_lat, ship_lon, expires_at)"
            " VALUES ($1, $2, 'HELD', $3, $4, now() + make_interval(secs => $5))"
            " RETURNING expires_at",
            reservation_id, cart_id, ship_to[0], ship_to[1], config.RESERVATION_TTL_S,
        )
        # Hot rows are locked from here to commit, so this comes as late as possible.
        # The shards are chosen here; a take across shards gives one line per shard.
        picks, short_sku = await inventory.reserve_buckets(conn, allocation.picks, sharded)
        if short_sku is not None:
            raise LostRace(short_sku)
        await conn.executemany(
            "INSERT INTO reservation_lines (reservation_id, sku, node_id, shard, qty)"
            " VALUES ($1, $2, $3, $4, $5)",
            [(reservation_id, *pick) for pick in picks],
        )
        await conn.execute(
            "INSERT INTO allocation_decisions (reservation_id, chosen, rejected, greedy, search)"
            " VALUES ($1, $2::jsonb, $3::jsonb, $4::jsonb, $5::jsonb)",
            reservation_id,
            idempotency.canonical_json(allocation.chosen),
            idempotency.canonical_json(allocation.rejected),
            idempotency.canonical_json(allocation.greedy),
            idempotency.canonical_json(allocation.search),
        )
        body = {
            "reservation_id": str(reservation_id),
            "expires_at": expires_at.isoformat(),
            "lines": [
                {"sku": p.sku, "node_id": p.node_id, "qty": p.qty}
                for p in sorted(allocation.picks)
            ],
        }
        await idempotency.complete(conn, endpoint, key, 201, body, reservation_id)
    return body


async def get(pool: asyncpg.Pool, reservation_id: uuid.UUID) -> dict | None:
    head = await pool.fetchrow(
        "SELECT cart_id, status, ship_lat, ship_lon, created_at, expires_at"
        " FROM reservations WHERE id = $1",
        reservation_id,
    )
    if head is None:
        return None
    lines = await pool.fetch(
        "SELECT sku, node_id, SUM(qty)::int AS qty FROM reservation_lines"
        " WHERE reservation_id = $1 GROUP BY sku, node_id ORDER BY sku, node_id",
        reservation_id,
    )
    return {
        "reservation_id": str(reservation_id),
        "cart_id": head["cart_id"],
        "status": head["status"],
        "ship_to": {"lat": head["ship_lat"], "lon": head["ship_lon"]},
        "created_at": head["created_at"].isoformat(),
        "expires_at": head["expires_at"].isoformat(),
        "lines": [dict(line) for line in lines],
    }


ALLOCATION_SQL = """
    SELECT chosen, rejected, greedy, search FROM allocation_decisions WHERE reservation_id = $1
"""


async def get_allocation(pool: asyncpg.Pool, reservation_id: uuid.UUID) -> dict | None:
    """The allocator's explanation, stored in the same tx that took the stock.

    search.reasons_exact is false when the search hit its budget; see allocator.explain().
    """
    row = await pool.fetchrow(ALLOCATION_SQL, reservation_id)
    if row is None:
        return None
    return {"reservation_id": str(reservation_id)} | {name: json.loads(row[name]) for name in row.keys()}
