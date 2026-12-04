"""Background loop that resumes sagas whose lease ran out. Every replica runs one.

A lease runs out because the owner died or stalled (a takeover) or because the saga
was parked on purpose (owner NULL, waiting on the PSP). SKIP LOCKED only spreads the
work between replicas; exclusivity comes from the owner-guarded writes in saga.py.
Each claim takes a fresh owner token (saga.new_owner), so a saga resumed here can never
pass the guard of an earlier acquisition, even one in this same process.
"""
import asyncio
import logging

import asyncpg

from app import config, db
from app.domain import saga

BATCH_SIZE = 50
log = logging.getLogger("recovery")

CLAIM_SQL = f"""
    WITH due AS (
        SELECT order_id, owner AS previous_owner FROM sagas
        WHERE step NOT IN {saga.TERMINAL_SQL}
          AND lease_until < now()
        ORDER BY lease_until
        LIMIT $3
        FOR UPDATE SKIP LOCKED
    )
    UPDATE sagas s SET owner = $1, lease_until = now() + make_interval(secs => $2),
           updated_at = now(),
           -- Only a takeover from a live-looking owner counts; waking a parked saga does not.
           attempts = s.attempts + (due.previous_owner IS NOT NULL)::int
    FROM due WHERE s.order_id = due.order_id
    RETURNING s.order_id, s.step, due.previous_owner
"""


async def recover_once(pool: asyncpg.Pool) -> int:
    """Claim up to BATCH_SIZE due sagas, then drive them all at once. Returns how many."""
    owner = saga.new_owner()  # one token per claim; a batch never holds a saga twice
    async with db.transaction(pool) as conn:
        claimed = await conn.fetch(CLAIM_SQL, owner, config.LEASE_S, BATCH_SIZE)
        takeovers = [row for row in claimed if row["previous_owner"] is not None]
        await conn.executemany(
            "INSERT INTO saga_log (order_id, from_step, to_step, actor, detail)"
            " VALUES ($1, $2, $2, $3, jsonb_build_object('event', 'takeover', 'previous_owner', $4::text))",
            [(row["order_id"], row["step"], owner, row["previous_owner"]) for row in takeovers],
        )
    for row in takeovers:
        log.warning("saga_takeover", extra={"fields": {
            "order_id": str(row["order_id"]), "step": row["step"],
            "previous_owner": row["previous_owner"], "owner": owner,
        }})
    # Concurrently: one by one, a batch of 2 s PSP calls would outlive the later leases.
    results = await asyncio.gather(
        *(saga.resume(pool, row["order_id"], row["step"], owner) for row in claimed),
        return_exceptions=True,
    )
    for row, result in zip(claimed, results):
        if isinstance(result, Exception):
            log.error("saga_resume_failed", extra={"fields": {"order_id": str(row["order_id"]), "error": repr(result)}})
    return len(claimed)


async def run(pool: asyncpg.Pool) -> None:
    while True:
        try:
            await recover_once(pool)
        except Exception:
            # Caught per iteration: the loop must never die.
            log.exception("recovery_iteration_failed")
        await asyncio.sleep(config.RECOVERY_INTERVAL_S)
