"""Mock payment provider. All state is in memory and guarded by one asyncio lock."""
import asyncio
import os
import random

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

OUTCOMES = ("charge", "decline", "timeout_charged", "timeout_not_charged", "late_record")
TIMEOUT_SLEEP_S = float(os.getenv("TIMEOUT_SLEEP_S", "10"))
LATE_RECORD_DELAY_S = float(os.getenv("LATE_RECORD_DELAY_S", "5"))
FORCE_OUTCOME = os.getenv("FORCE_OUTCOME") or None
if FORCE_OUTCOME not in (None, *OUTCOMES):
    raise ValueError(f"unknown FORCE_OUTCOME: {FORCE_OUTCOME}")

SEED = int(os.getenv("SEED", "42"))

app = FastAPI()
rng = random.Random(SEED)
lock = asyncio.Lock()
charges = {}    # key -> {"status": "CHARGED" | "DECLINED" | "NOT_CHARGED", "amount_minor": int}
in_flight = {}  # key -> {"task": Task, "outcome": str, "amount_minor": int}
refunds = {}    # key -> refunded amount_minor


class ChargeRequest(BaseModel):
    amount_minor: int


class ResetRequest(BaseModel):
    force_outcome: str | None = None


def random_outcome() -> str:
    """15% decline, 5% timeout (half of them charged), otherwise charge."""
    roll = rng.random()
    if roll < 0.15:
        return "decline"
    if roll < 0.175:
        return "timeout_charged"
    if roll < 0.20:
        return "timeout_not_charged"
    return "charge"


async def record(key: str, status: str, amount_minor: int) -> None:
    async with lock:
        charges[key] = {"status": status, "amount_minor": amount_minor}


async def process(key: str, amount_minor: int, outcome: str) -> tuple[int, dict]:
    """Carry out one charge. Returns (HTTP code, body) for every caller waiting on it."""
    try:
        if outcome == "charge":
            await record(key, "CHARGED", amount_minor)
        elif outcome == "decline":
            await record(key, "DECLINED", amount_minor)
        elif outcome == "timeout_charged":
            await record(key, "CHARGED", amount_minor)
            await asyncio.sleep(TIMEOUT_SLEEP_S)
        elif outcome == "timeout_not_charged":
            await asyncio.sleep(TIMEOUT_SLEEP_S)
            # Settled as failed: a lookup now says NOT_CHARGED (PENDING until here), and a
            # later charge with this key replays this failure instead of charging.
            await record(key, "NOT_CHARGED", amount_minor)
        elif outcome == "late_record":
            await asyncio.sleep(LATE_RECORD_DELAY_S)
            await record(key, "CHARGED", amount_minor)
        return answer(key)
    finally:
        async with lock:
            in_flight.pop(key, None)  # a /reset may already have cleared it


def answer(key: str) -> tuple[int, dict]:
    """The reply to a charge with this key, once it is recorded: the same every time."""
    entry = charges[key]
    return (504 if entry["status"] == "NOT_CHARGED" else 200), {"key": key, **entry}


def status_of(key: str) -> str:
    """Call with the lock held."""
    if key in charges:
        return charges[key]["status"]
    if key in in_flight and in_flight[key]["outcome"] != "late_record":
        return "PENDING"
    return "NOT_FOUND"


def describe(key: str) -> dict:
    """Call with the lock held."""
    entry = charges.get(key) or in_flight.get(key)
    status = status_of(key)
    return {
        "key": key,
        "status": status,
        "amount": entry["amount_minor"] if status != "NOT_FOUND" else None,
        "refunded": key in refunds,
    }


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/charges")
async def create_charge(
    body: ChargeRequest,
    idempotency_key: str = Header(),
    x_force_outcome: str | None = Header(default=None),
):
    if x_force_outcome not in (None, *OUTCOMES):
        raise HTTPException(400, f"unknown X-Force-Outcome: {x_force_outcome}")
    key = idempotency_key
    async with lock:
        # Check in_flight first: a duplicate must wait even if the charge is already recorded.
        if key in in_flight:
            task = in_flight[key]["task"]
        elif key in charges:
            code, result = answer(key)
            return JSONResponse(result, status_code=code)
        else:
            outcome = x_force_outcome or FORCE_OUTCOME or random_outcome()
            task = asyncio.create_task(process(key, body.amount_minor, outcome))
            in_flight[key] = {"task": task, "outcome": outcome, "amount_minor": body.amount_minor}
    # shield: a caller that gives up must not cancel the charge itself.
    try:
        code, result = await asyncio.shield(task)
    except asyncio.CancelledError:
        if task.cancelled():  # aborted by /reset, not by our own caller going away
            return JSONResponse({"key": key, "code": "RESET"}, status_code=503)
        raise
    return JSONResponse(result, status_code=code)


@app.get("/charges")
async def list_charges():
    async with lock:
        keys = sorted(set(charges) | set(in_flight))
        return {"charges": [describe(k) for k in keys if status_of(k) != "NOT_FOUND"]}


@app.get("/charges/{key}")
async def get_charge(key: str):
    async with lock:
        return describe(key)


@app.post("/reset")
async def reset(body: ResetRequest):
    """Harness only: forget everything, reseed the RNG, set the default outcome.

    In-flight charges are cancelled, so a late one can never land in the new state.
    """
    global rng, FORCE_OUTCOME
    if body.force_outcome not in (None, *OUTCOMES):
        raise HTTPException(400, f"unknown force_outcome: {body.force_outcome}")
    async with lock:
        for entry in in_flight.values():
            entry["task"].cancel()
        in_flight.clear()
        charges.clear()
        refunds.clear()
        rng = random.Random(SEED)
        FORCE_OUTCOME = body.force_outcome or None
    return {"status": "reset", "force_outcome": FORCE_OUTCOME}


@app.post("/refunds")
async def create_refund(idempotency_key: str = Header()):
    """Refund, in full, the charge made with the same key."""
    key = idempotency_key
    async with lock:
        if key not in refunds:
            if status_of(key) != "CHARGED":
                return JSONResponse({"key": key, "code": "NOTHING_TO_REFUND"}, status_code=409)
            refunds[key] = charges[key]["amount_minor"]
        return {"key": key, "status": "REFUNDED", "amount_minor": refunds[key]}
