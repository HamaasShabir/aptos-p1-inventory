"""Client for the payment provider (PSP). The idempotency key is always the order_id.

No function here raises into the saga: every failure becomes an answer that the saga
already knows how to handle (UNKNOWN, UNREACHABLE, or False for a refund).

Every call runs inside asyncio.timeout(PAYMENT_TIMEOUT_S): ONE budget for waiting for a
free connection, connecting, sending and the reply together. (httpx's own timeout counts
each of those phases separately, so alone it would allow several times as long.)
"""
import asyncio
import logging
import uuid

import httpx

from app import config

log = logging.getLogger("payment")
_client: httpx.AsyncClient | None = None


def open_client() -> None:
    global _client
    _client = httpx.AsyncClient(
        base_url=config.PAYMENT_URL,
        # Per phase only, a backstop: the total budget is the asyncio.timeout around each call.
        timeout=config.PAYMENT_TIMEOUT_S,
        limits=httpx.Limits(max_connections=256),
    )


async def close_client() -> None:
    if _client is not None:
        await _client.aclose()


async def charge(order_id: uuid.UUID, amount_minor: int, force_outcome: str | None = None) -> str:
    """CHARGED, DECLINED or UNKNOWN. UNKNOWN means we cannot tell whether money moved."""
    headers = {"Idempotency-Key": str(order_id)}
    if config.TEST_MODE and force_outcome:
        headers["X-Force-Outcome"] = force_outcome
    try:
        async with asyncio.timeout(config.PAYMENT_TIMEOUT_S):
            response = await _client.post("/charges", json={"amount_minor": amount_minor}, headers=headers)
        status = response.json().get("status") if response.status_code == 200 else None
    except Exception as error:  # timeout, connection error, bad JSON: all mean "unknown"
        log.warning("psp_charge_failed", extra={"fields": {"order_id": str(order_id), "error": repr(error)}})
        return "UNKNOWN"
    if status in ("CHARGED", "DECLINED"):
        return status
    log.warning("psp_charge_unknown", extra={"fields": {"order_id": str(order_id), "http": response.status_code}})
    return "UNKNOWN"


async def get_charge(order_id: uuid.UUID) -> str:
    """CHARGED, DECLINED, NOT_CHARGED, PENDING, NOT_FOUND or UNREACHABLE.

    NOT_CHARGED is definite: the attempt with this key settled and no money moved.
    NOT_FOUND only means the PSP has no record of the key (yet).
    """
    try:
        async with asyncio.timeout(config.PAYMENT_TIMEOUT_S):
            response = await _client.get(f"/charges/{order_id}")
        status = response.json().get("status") if response.status_code == 200 else None
    except Exception as error:
        log.warning("psp_lookup_failed", extra={"fields": {"order_id": str(order_id), "error": repr(error)}})
        return "UNREACHABLE"
    if status in ("CHARGED", "DECLINED", "NOT_CHARGED", "PENDING", "NOT_FOUND"):
        return status
    return "UNREACHABLE"


async def refund(order_id: uuid.UUID) -> bool:
    """True once the PSP confirms the refund. Safe to repeat: same key, same refund."""
    try:
        async with asyncio.timeout(config.PAYMENT_TIMEOUT_S):
            response = await _client.post("/refunds", headers={"Idempotency-Key": str(order_id)})
        refunded = response.status_code == 200 and response.json().get("status") == "REFUNDED"
    except Exception as error:
        log.warning("psp_refund_failed", extra={"fields": {"order_id": str(order_id), "error": repr(error)}})
        return False
    if not refunded:
        log.error("psp_refund_refused", extra={"fields": {"order_id": str(order_id), "http": response.status_code}})
    return refunded
