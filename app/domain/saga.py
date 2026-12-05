"""Checkout saga: Tx A, the steps, and transition(), the only writer of a saga's step.

Ownership: every acquisition of a saga (Tx A, or one recovery claim) gets a fresh owner
token, "<REPLICA_ID>:<8 hex>". A coroutine may act on the saga only while `sagas.owner`
is its own token. Every write is guarded by `owner = <token>` (and the expected step);
0 rows updated means someone else owns it now, so we raise LostOwnership and stop. The
token is the fencing token: two coroutines, even in one process, never share one.
No DB connection is held while the PSP is being called.

Lock order inside a transaction: reservation row -> stock buckets (sorted) -> saga row
-> order row -> idempotency row.
"""
import logging
import os
import signal
import uuid
from dataclasses import dataclass
from typing import NamedTuple

import asyncpg

from app import config, db
from app.domain import idempotency, inventory, payment_client
from app.domain.inventory import BucketPick

ENDPOINT = "checkout"  # idempotency scope
TERMINAL = ("CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED", "FAILED_REFUNDED", "MANUAL_REVIEW")
# Definite PSP answers that mean no money moved: release the stock and end here.
RELEASE_ON = {"DECLINED": "PAYMENT_DECLINED", "NOT_CHARGED": "PAYMENT_FAILED"}
# For SQL text: the same list as the partial index sagas_open_lease, so that index applies.
TERMINAL_SQL = "(" + ", ".join(f"'{step}'" for step in TERMINAL) + ")"
log = logging.getLogger("saga")


class LostOwnership(Exception):
    """A guarded UPDATE matched 0 rows: another replica owns this saga now."""


class SellRefused(Exception):
    """The PAID step cannot sell: the reservation or a bucket is not in the expected state."""


class StockMismatch(Exception):
    """A bucket holds less reserved stock than the reservation lines say. Needs a person:
    retrying cannot help, so the saga goes to MANUAL_REVIEW with the stock still held."""


class Rejection(NamedTuple):
    """A stored checkout answer that created no order (404 or 409)."""
    code: int
    body: dict


@dataclass(frozen=True)
class Overrides:
    """Test-only overrides from request headers; always empty unless TEST_MODE=1."""
    outcome: str | None = None  # X-Force-Outcome, sent with the first charge only
    sell_fail: bool = False     # X-Force-Sell-Fail: the PAID step refuses, so the refund path runs


@dataclass(frozen=True)
class Saga:
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    amount_minor: int
    owner: str  # the fencing token of this acquisition, see new_owner()
    force: Overrides = Overrides()


def new_owner() -> str:
    """A fresh owner token for one acquisition of a saga (Tx A or a recovery claim)."""
    return f"{config.REPLICA_ID}:{uuid.uuid4().hex[:8]}"


def crash_point(name: str) -> None:
    """CRASH_AT test hook: die at once, like kill -9. Nothing runs after this."""
    if config.TEST_MODE and config.CRASH_AT == name:
        log.warning("crash_at", extra={"fields": {"point": name}})
        os.kill(os.getpid(), signal.SIGKILL)


def final_response(order_id: uuid.UUID, step: str) -> tuple[int, dict]:
    """The checkout answer for an order at this step. Non-terminal steps get 202."""
    body = {"order_id": str(order_id), "status": step}
    if step == "CONFIRMED":
        return 201, body
    if step == "PAYMENT_DECLINED":
        return 402, body
    if step == "PAYMENT_FAILED":
        return 402, {"code": "PAYMENT_FAILED", **body}
    if step == "FAILED_REFUNDED":
        return 409, {"code": "FAILED_REFUNDED", **body}
    return 202, body  # still running, parked, or MANUAL_REVIEW


# ---------------------------------------------------------------- Tx A

async def start(
    pool: asyncpg.Pool, key: str, digest: str, reservation_id: uuid.UUID, force: Overrides
) -> Saga | Rejection:
    """Tx A: key row -> reservation HELD to IN_CHECKOUT -> order + saga. Raises DuplicateKey."""
    order_id = uuid.uuid4()
    owner = new_owner()
    async with db.transaction(pool) as conn:
        await idempotency.claim(conn, ENDPOINT, key, digest)
        moved = await conn.execute(
            "UPDATE reservations SET status = 'IN_CHECKOUT'"
            " WHERE id = $1 AND status = 'HELD' AND expires_at > now()",
            reservation_id,
        )
        if moved != "UPDATE 1":
            rejection = await _why_not_held(conn, reservation_id)
            # resource_id stays NULL: this answer must never be overwritten by an order's result.
            await idempotency.complete(conn, ENDPOINT, key, *rejection, None)
            return rejection
        amount_minor = await conn.fetchval(
            "SELECT SUM(l.qty * s.price_minor)::bigint FROM reservation_lines l"
            " JOIN skus s ON s.id = l.sku WHERE l.reservation_id = $1",
            reservation_id,
        )
        await conn.execute(
            "INSERT INTO orders (id, reservation_id, status, amount_minor)"
            " VALUES ($1, $2, 'RESERVED', $3)",
            order_id, reservation_id, amount_minor,
        )
        await conn.execute(
            "INSERT INTO sagas (order_id, step, owner, lease_until)"
            " VALUES ($1, 'RESERVED', $2, now() + make_interval(secs => $3))",
            order_id, owner, config.LEASE_S,
        )
        await conn.execute(
            "INSERT INTO saga_log (order_id, from_step, to_step, actor, detail)"
            " VALUES ($1, NULL, 'RESERVED', $2, '{\"event\": \"created\"}')",
            order_id, owner,
        )
        await conn.execute(
            "UPDATE idempotency_keys SET resource_id = $3 WHERE endpoint = $1 AND key = $2",
            ENDPOINT, key, order_id,
        )
    log.info("order_created", extra={"fields": {"order_id": str(order_id), "step": "RESERVED", "owner": owner}})
    return Saga(order_id, reservation_id, amount_minor, owner, force)


async def _why_not_held(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> Rejection:
    row = await conn.fetchrow(
        "SELECT o.id AS order_id FROM reservations r"
        " LEFT JOIN orders o ON o.reservation_id = r.id WHERE r.id = $1",
        reservation_id,
    )
    if row is None:
        return Rejection(404, {"code": "RESERVATION_NOT_FOUND"})
    if row["order_id"] is not None:
        return Rejection(409, {"code": "RESERVATION_IN_CHECKOUT", "order_id": str(row["order_id"])})
    return Rejection(409, {"code": "RESERVATION_EXPIRED"})


# ---------------------------------------------------------------- guarded writes

async def transition(
    conn: asyncpg.Connection, order_id: uuid.UUID, expected: str, new: str, owner: str,
    detail: dict, final_response: tuple[int, dict] | None = None,
) -> None:
    """Move the saga from `expected` to `new`, in the caller's transaction.

    The only writer of sagas.step and (after Tx A) orders.status. Guarded by the expected
    step AND this acquisition's owner token. Also renews the lease, logs to saga_log
    (actor = the token) and, for a terminal step, stores the checkout's final answer.
    """
    moved = await conn.execute(
        "UPDATE sagas SET step = $3::saga_step, updated_at = now(),"
        " lease_until = now() + make_interval(secs => $5),"
        # Set once, when the first charge is about to be sent; a re-charge never resets it.
        " first_psp_attempt_at = CASE WHEN $3::saga_step = 'PAYMENT_PENDING'"
        "   THEN COALESCE(first_psp_attempt_at, now()) ELSE first_psp_attempt_at END"
        " WHERE order_id = $1 AND step = $2 AND owner = $4",
        order_id, expected, new, owner, config.LEASE_S,
    )
    if moved != "UPDATE 1":
        raise LostOwnership(f"{order_id}: {expected} -> {new}")
    await conn.execute("UPDATE orders SET status = $2, updated_at = now() WHERE id = $1", order_id, new)
    await conn.execute(
        "INSERT INTO saga_log (order_id, from_step, to_step, actor, detail)"
        " VALUES ($1, $2, $3, $4, $5::jsonb)",
        order_id, expected, new, owner, idempotency.canonical_json(detail),
    )
    if new in TERMINAL:
        code, body = final_response
        await conn.execute(
            "UPDATE idempotency_keys SET status = 'DONE', response_code = $2, response_body = $3::jsonb"
            " WHERE endpoint = 'checkout' AND resource_id = $1",
            order_id, code, idempotency.canonical_json(body),
        )


async def _heartbeat(pool: asyncpg.Pool, saga: Saga, step: str) -> None:
    """Renew the lease just before a PSP call, so it outlives the call by > 5 s."""
    renewed = await pool.execute(
        "UPDATE sagas SET lease_until = now() + make_interval(secs => $4), updated_at = now()"
        " WHERE order_id = $1 AND step = $2 AND owner = $3",
        saga.order_id, step, saga.owner, config.LEASE_S,
    )
    if renewed != "UPDATE 1":
        raise LostOwnership(f"{saga.order_id}: heartbeat at {step}")


async def _park(conn: asyncpg.Connection, saga: Saga, step: str, reason: str) -> None:
    """Give the saga back to recovery (owner NULL) after a backoff.

    Backoff = time already waited since the first charge, clamped to [1, 10] s, so it
    roughly doubles each time without a counter.
    """
    parked = await conn.execute(
        "UPDATE sagas SET owner = NULL, last_error = $4, updated_at = now(),"
        " lease_until = now() + make_interval(secs => LEAST(10, GREATEST(1,"
        "   COALESCE(EXTRACT(EPOCH FROM now() - first_psp_attempt_at), 1))))"
        " WHERE order_id = $1 AND step = $2 AND owner = $3",
        saga.order_id, step, saga.owner, reason,
    )
    if parked != "UPDATE 1":
        raise LostOwnership(f"{saga.order_id}: park at {step}")
    log.info("saga_parked", extra={"fields": {"order_id": str(saga.order_id), "step": step, "reason": reason}})


# ---------------------------------------------------------------- driving the saga

async def drive(pool: asyncpg.Pool, saga: Saga, step: str) -> str:
    """Run from `step` until terminal or parked. Returns the step reached.

    After an error that step may lag behind the database, but it is then never terminal,
    so the caller answers 202 and a replay reads the real state. Any error stops the run:
    on LostOwnership someone else has it; on a DB error the lease runs out and recovery
    resumes from the persisted step. Never retried here.
    """
    try:
        while step not in TERMINAL:
            if step == "RESERVED":
                step, parked = await _reserved(pool, saga)
            elif step in ("PAYMENT_PENDING", "PAYMENT_UNKNOWN"):
                step, parked = await _resolve_payment(pool, saga, step)
            elif step == "PAID":
                step, parked = await _paid(pool, saga)
            else:  # REFUNDING
                step, parked = await _refunding(pool, saga)
            log.info("saga_step", extra={"fields": {"order_id": str(saga.order_id), "step": step}})
            if parked:
                break
    except LostOwnership as lost:
        log.info("saga_lost_ownership", extra={"fields": {"order_id": str(saga.order_id), "step": step, "detail": str(lost)}})
    except Exception:
        log.exception("saga_stopped", extra={"fields": {"order_id": str(saga.order_id), "step": step}})
    return step


async def resume(pool: asyncpg.Pool, order_id: uuid.UUID, step: str, owner: str) -> str:
    """Recovery entry point: the saga was just claimed with this owner token."""
    row = await pool.fetchrow("SELECT reservation_id, amount_minor FROM orders WHERE id = $1", order_id)
    saga = Saga(order_id, row["reservation_id"], row["amount_minor"], owner)
    return await drive(pool, saga, step)


async def _reserved(pool: asyncpg.Pool, saga: Saga) -> tuple[str, bool]:
    # Persist PAYMENT_PENDING (with first_psp_attempt_at and a fresh lease) BEFORE charging.
    async with db.transaction(pool) as conn:
        await transition(conn, saga.order_id, "RESERVED", "PAYMENT_PENDING", saga.owner, {})
    crash_point("after_payment_pending")
    outcome = await payment_client.charge(saga.order_id, saga.amount_minor, saga.force.outcome)
    crash_point("after_psp_response")
    return await _apply_outcome(pool, saga, "PAYMENT_PENDING", outcome, "charge")


async def _resolve_payment(pool: asyncpg.Pool, saga: Saga, step: str) -> tuple[str, bool]:
    """Ask the PSP what happened. Release stock only on a definite DECLINED or NOT_CHARGED."""
    await _heartbeat(pool, saga, step)
    outcome, via = await payment_client.get_charge(saga.order_id), "lookup"
    if outcome == "NOT_FOUND":
        # Not recorded YET does not mean not charged. A same-key charge joins an
        # in-flight original or starts the only charge, so its answer is definite.
        await _heartbeat(pool, saga, step)
        outcome, via = await payment_client.charge(saga.order_id, saga.amount_minor), "recharge"
    return await _apply_outcome(pool, saga, step, outcome, via)


async def _apply_outcome(
    pool: asyncpg.Pool, saga: Saga, step: str, outcome: str, via: str
) -> tuple[str, bool]:
    """CHARGED -> PAID; DECLINED or NOT_CHARGED -> release (RELEASE_ON); anything else is
    still unknown.

    via (charge, lookup or recharge) is only recorded, so saga_log shows how we learned it.
    """
    if outcome == "CHARGED":
        async with db.transaction(pool) as conn:
            await transition(conn, saga.order_id, step, "PAID", saga.owner, {"psp": outcome, "via": via})
        crash_point("after_paid")
        return "PAID", False
    if outcome in RELEASE_ON:
        final = RELEASE_ON[outcome]
        try:
            async with db.transaction(pool) as conn:
                released = await _release_if_in_checkout(conn, saga.reservation_id)
                await transition(
                    conn, saga.order_id, step, final, saga.owner,
                    {"psp": outcome, "via": via, "stock_released": released},
                    final_response(saga.order_id, final),
                )
        except StockMismatch as mismatch:
            return await _manual_review(pool, saga, step, {"psp": outcome, "via": via}, mismatch)
        return final, False
    return await _unresolved(pool, saga, step, outcome, via)


async def _unresolved(pool: asyncpg.Pool, saga: Saga, step: str, outcome: str, via: str) -> tuple[str, bool]:
    """PENDING, UNREACHABLE or UNKNOWN: park, or MANUAL_REVIEW once too old (DB clock)."""
    async with db.transaction(pool) as conn:
        too_old = await conn.fetchval(
            "SELECT now() - first_psp_attempt_at > make_interval(secs => $2)"
            " FROM sagas WHERE order_id = $1",
            saga.order_id, config.UNKNOWN_MAX_AGE_S,
        )
        if too_old:
            # Stock stays held: we still do not know whether the customer paid.
            await transition(
                conn, saga.order_id, step, "MANUAL_REVIEW", saga.owner, {"psp": outcome, "via": via},
                final_response(saga.order_id, "MANUAL_REVIEW"),
            )
            return "MANUAL_REVIEW", False
        if step == "PAYMENT_PENDING":
            await transition(conn, saga.order_id, step, "PAYMENT_UNKNOWN", saga.owner, {"psp": outcome, "via": via})
            step = "PAYMENT_UNKNOWN"
        await _park(conn, saga, step, f"psp {via}: {outcome}")
    return step, True


async def _paid(pool: asyncpg.Pool, saga: Saga) -> tuple[str, bool]:
    """One tx: reservation CONSUMED -> reserved to sold -> shipments -> CONFIRMED."""
    try:
        async with db.transaction(pool) as conn:
            if config.TEST_MODE and saga.force.sell_fail:
                raise SellRefused("forced by X-Force-Sell-Fail")
            consumed = await conn.execute(
                "UPDATE reservations SET status = 'CONSUMED' WHERE id = $1 AND status = 'IN_CHECKOUT'",
                saga.reservation_id,
            )
            if consumed != "UPDATE 1":
                raise SellRefused("reservation is not IN_CHECKOUT")
            picks = await _lines(conn, saga.reservation_id)
            if not await inventory.sell_buckets(conn, picks):
                raise SellRefused("a bucket refused the sale")
            await _create_shipments(conn, saga.order_id, picks)
            await transition(
                conn, saga.order_id, "PAID", "CONFIRMED", saga.owner, {},
                final_response(saga.order_id, "CONFIRMED"),
            )
            crash_point("in_sell_tx")
        return "CONFIRMED", False
    except SellRefused as refused:
        # Deterministic, so retrying cannot help: the sell tx rolled back; refund instead.
        log.error("sell_refused", extra={"fields": {"order_id": str(saga.order_id), "step": "PAID", "reason": str(refused)}})
        async with db.transaction(pool) as conn:
            await transition(conn, saga.order_id, "PAID", "REFUNDING", saga.owner, {"reason": str(refused)})
        crash_point("after_refunding")
        return "REFUNDING", False


async def _refunding(pool: asyncpg.Pool, saga: Saga) -> tuple[str, bool]:
    """Refund (idempotent by order_id), then release the stock only if still IN_CHECKOUT."""
    await _heartbeat(pool, saga, "REFUNDING")
    if not await payment_client.refund(saga.order_id):
        async with db.transaction(pool) as conn:
            await _park(conn, saga, "REFUNDING", "refund failed")
        return "REFUNDING", True
    crash_point("after_refund_response")
    try:
        async with db.transaction(pool) as conn:
            released = await _release_if_in_checkout(conn, saga.reservation_id)
            await transition(
                conn, saga.order_id, "REFUNDING", "FAILED_REFUNDED", saga.owner,
                {"stock_released": released}, final_response(saga.order_id, "FAILED_REFUNDED"),
            )
    except StockMismatch as mismatch:
        return await _manual_review(pool, saga, "REFUNDING", {"refunded": True}, mismatch)
    return "FAILED_REFUNDED", False


async def _manual_review(
    pool: asyncpg.Pool, saga: Saga, step: str, detail: dict, mismatch: StockMismatch
) -> tuple[str, bool]:
    """A release the buckets refused. That transaction rolled back, so the reservation is
    still IN_CHECKOUT and its stock stays held. Retrying cannot help: hand it to a person."""
    log.error("release_refused", extra={"fields": {
        "order_id": str(saga.order_id), "step": step, "reservation_id": str(mismatch),
    }})
    async with db.transaction(pool) as conn:
        await transition(
            conn, saga.order_id, step, "MANUAL_REVIEW", saga.owner,
            detail | {"reason": "release refused by a bucket"},
            final_response(saga.order_id, "MANUAL_REVIEW"),
        )
    return "MANUAL_REVIEW", False


# ---------------------------------------------------------------- stock helpers

async def _lines(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> list[BucketPick]:
    """The exact buckets and shards this reservation holds."""
    rows = await conn.fetch(
        "SELECT sku, node_id, shard, qty FROM reservation_lines WHERE reservation_id = $1",
        reservation_id,
    )
    return [BucketPick(*row) for row in rows]


async def _release_if_in_checkout(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> bool:
    """IN_CHECKOUT -> RELEASED, and reserved -> available, only if the guard matched.

    0 rows means the stock was already released: touching buckets would create phantom stock.
    """
    released = await conn.execute(
        "UPDATE reservations SET status = 'RELEASED' WHERE id = $1 AND status = 'IN_CHECKOUT'",
        reservation_id,
    )
    if released != "UPDATE 1":
        return False
    if not await inventory.release_buckets(conn, await _lines(conn, reservation_id)):
        raise StockMismatch(str(reservation_id))
    return True


async def _create_shipments(conn: asyncpg.Connection, order_id: uuid.UUID, picks: list[BucketPick]) -> None:
    """One shipment per node; shards of the same SKU are added together."""
    per_node: dict[str, dict[str, int]] = {}
    for pick in picks:
        skus = per_node.setdefault(pick.node_id, {})
        skus[pick.sku] = skus.get(pick.sku, 0) + pick.qty
    for node_id in sorted(per_node):
        shipment_id = uuid.uuid4()
        await conn.execute(
            "INSERT INTO shipments (id, order_id, node_id) VALUES ($1, $2, $3)",
            shipment_id, order_id, node_id,
        )
        await conn.executemany(
            "INSERT INTO shipment_lines (shipment_id, sku, qty) VALUES ($1, $2, $3)",
            [(shipment_id, sku, qty) for sku, qty in sorted(per_node[node_id].items())],
        )
