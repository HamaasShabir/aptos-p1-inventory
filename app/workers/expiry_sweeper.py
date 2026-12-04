"""Background loop that expires HELD reservations. Every replica runs one.

Lock order, like every writer: reservation rows first, then buckets.
"""
import asyncio
import logging
import uuid

import asyncpg

from app import config, db
from app.domain import inventory
from app.domain.inventory import BucketPick

BATCH_SIZE = 200
log = logging.getLogger("sweeper")


class ReleaseRefused(Exception):
    """A bucket holds less reserved stock than the reservation lines say it must."""

    def __init__(self, picks: list[BucketPick]):
        self.picks = picks


async def sweep_once(pool: asyncpg.Pool) -> int:
    """Expire up to BATCH_SIZE reservations in one transaction. Returns how many."""
    batch: list[uuid.UUID] = []
    try:
        async with db.transaction(pool) as conn:
            # SKIP LOCKED never waits for a reservation row, so the oldest-first order
            # cannot take part in a deadlock. Rows another sweeper already expired are
            # re-checked against status = 'HELD' as they are locked, and drop out.
            rows = await conn.fetch(
                "SELECT id FROM reservations WHERE status = 'HELD' AND expires_at < now()"
                " ORDER BY expires_at LIMIT $1 FOR UPDATE SKIP LOCKED",
                BATCH_SIZE,
            )
            batch = [row["id"] for row in rows]
            if batch:
                await _release_and_expire(conn, batch)
    except ReleaseRefused:
        log.warning("expiry_batch_rolled_back", extra={"fields": {"batch_size": len(batch)}})
        return await _sweep_one_by_one(pool, batch)
    if batch:
        log.info("reservations_expired", extra={"fields": {"count": len(batch)}})
    return len(batch)


async def _sweep_one_by_one(pool: asyncpg.Pool, batch: list[uuid.UUID]) -> int:
    """One transaction each, so a corrupt reservation cannot hold back the others."""
    expired = 0
    for reservation_id in batch:
        try:
            async with db.transaction(pool) as conn:
                still_due = await conn.fetchval(
                    "SELECT id FROM reservations WHERE id = $1 AND status = 'HELD'"
                    " AND expires_at < now() FOR UPDATE SKIP LOCKED",
                    reservation_id,
                )
                if still_due is None:
                    continue
                await _release_and_expire(conn, [reservation_id])
            expired += 1
        except ReleaseRefused as refused:
            # Stays HELD on purpose: the invariant checker must be able to find it.
            log.error("expiry_release_refused", extra={"fields": {
                "reservation_id": str(reservation_id),
                "buckets": [pick._asdict() for pick in refused.picks],
            }})
    if expired:
        log.info("reservations_expired", extra={"fields": {"count": expired}})
    return expired


async def _release_and_expire(conn: asyncpg.Connection, ids: list[uuid.UUID]) -> None:
    """The rows in ids must already be locked by this transaction."""
    rows = await conn.fetch(
        "SELECT sku, node_id, shard, qty FROM reservation_lines"
        " WHERE reservation_id = ANY($1::uuid[])",
        ids,
    )
    picks = [BucketPick(*row) for row in rows]
    if not await inventory.release_buckets(conn, picks):
        raise ReleaseRefused(picks)
    await conn.execute(
        "UPDATE reservations SET status = 'EXPIRED'"
        " WHERE id = ANY($1::uuid[]) AND status = 'HELD'",
        ids,
    )


async def run(pool: asyncpg.Pool) -> None:
    while True:
        try:
            await sweep_once(pool)
        except Exception:
            # Caught per iteration: the loop must never die.
            log.exception("sweeper_iteration_failed")
        await asyncio.sleep(config.SWEEP_INTERVAL_S)
