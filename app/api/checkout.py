"""POST /checkout: {reservation_id}, or express {cart_id, lines, ship_to}."""
import asyncio
import time
import uuid

from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, Field

from app import config
from app.api.reservations import Line, ShipTo, respond
from app.domain import idempotency, reservations, saga

EXPRESS_RESERVE_ENDPOINT = "checkout:reserve"  # same client key, its own scope
POLL_INTERVAL_S = 0.1
POLL_LIMIT_S = 10.0
BAD_BODY = (422, {"code": "INVALID_CHECKOUT", "detail": "send reservation_id, or cart_id + lines + ship_to"})

router = APIRouter()


class CheckoutRequest(BaseModel):
    reservation_id: uuid.UUID | None = None
    cart_id: str | None = Field(default=None, min_length=1)
    lines: list[Line] | None = Field(default=None, min_length=1, max_length=30)
    ship_to: ShipTo | None = None


@router.post("/checkout")
async def checkout(
    request: Request,
    payload: CheckoutRequest,
    idempotency_key: str | None = Header(default=None),
    x_force_outcome: str | None = Header(default=None),
    x_force_sell_fail: str | None = Header(default=None),
):
    if not idempotency_key:
        return respond(*idempotency.MISSING_KEY)
    pool = request.app.state.pool
    express_parts = (payload.cart_id, payload.lines, payload.ship_to)
    if payload.reservation_id is not None:
        if any(part is not None for part in express_parts):
            return respond(*BAD_BODY)
        digest = idempotency.hash_of({"reservation_id": str(payload.reservation_id)})
    elif all(part is not None for part in express_parts):
        lines = reservations.merge_lines((line.sku, line.qty) for line in payload.lines)
        ship_to = (payload.ship_to.lat, payload.ship_to.lon)
        digest = idempotency.request_hash(payload.cart_id, lines, ship_to)
    else:
        return respond(*BAD_BODY)
    force = saga.Overrides()
    if config.TEST_MODE:
        force = saga.Overrides(outcome=x_force_outcome, sell_fail=x_force_sell_fail is not None)

    # A key we have seen: replay it, or wait for the request that is still running.
    if await idempotency.lookup(pool, saga.ENDPOINT, idempotency_key) is not None:
        return respond(*await _answer_repeat(pool, idempotency_key, digest))

    reservation_id = payload.reservation_id
    if reservation_id is None:
        code, body = await reservations.create(
            pool, EXPRESS_RESERVE_ENDPOINT, idempotency_key, payload.cart_id, lines, ship_to
        )
        if code == 409:  # OUT_OF_STOCK: store it as this checkout's answer too
            code, body = await idempotency.store_rejection(pool, saga.ENDPOINT, idempotency_key, digest, code, body)
        if code != 201:
            return respond(code, body)
        reservation_id = uuid.UUID(body["reservation_id"])

    try:
        started = await saga.start(pool, idempotency_key, digest, reservation_id, force)
    except idempotency.DuplicateKey:
        # Rolled back; the other request committed its Tx A first.
        return respond(*await _answer_repeat(pool, idempotency_key, digest))
    if isinstance(started, saga.Rejection):
        return respond(started.code, started.body)
    saga.crash_point("after_tx_a")
    step = await saga.drive(pool, started, "RESERVED")
    return respond(*saga.final_response(started.order_id, step))


async def _answer_repeat(pool, key: str, digest: str) -> tuple[int, dict]:
    """Stored answer if DONE. If still running, poll for up to 10 s, then 202 + the same order_id."""
    deadline = time.monotonic() + POLL_LIMIT_S
    while True:
        row = await idempotency.lookup(pool, saga.ENDPOINT, key)
        if row["request_hash"] != digest:
            return idempotency.KEY_REUSED
        if row["status"] == "DONE":
            return idempotency.replay(row, digest)
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(POLL_INTERVAL_S)
    # A committed IN_PROGRESS row always has its order: Tx A sets resource_id.
    order_id = row["resource_id"]
    status = await pool.fetchval("SELECT status FROM orders WHERE id = $1", order_id)
    return saga.final_response(order_id, status)
