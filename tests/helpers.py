"""Small helpers shared by the integration tests."""
import asyncio
import json
import os
import subprocess
import time
from pathlib import Path

import httpx

from harness import datagen

ROOT = Path(__file__).resolve().parent.parent
SHIP_TO = datagen.SHIP_TO


# The most requests the host-side tests keep open at once. Docker Desktop's port
# forwarding drops connections (httpx.ConnectError) under a bigger burst from the host.
HOST_CONCURRENCY = 50


async def gather_capped(calls) -> list:
    """Await these coroutines, at most HOST_CONCURRENCY at a time. Results in order.

    The point of these tests is the concurrency inside the stack (two replicas, one
    Postgres), not how many sockets the host can open; 50 at once is plenty for that.
    """
    slots = asyncio.Semaphore(HOST_CONCURRENCY)

    async def one(call):
        async with slots:
            return await call

    return await asyncio.gather(*(one(call) for call in calls))


def warehouses(count: int) -> list:
    """N1, N2, ... at 1 km, 2 km, ... from SHIP_TO."""
    return [(f"N{i}", "WAREHOUSE", *datagen.north_of_ship_to(i)) for i in range(1, count + 1)]


def skus(*names: str) -> list:
    return [(name, 10000) for name in names]


def cart(lines, ship_to=SHIP_TO, cart_id="cart") -> dict:
    return {
        "cart_id": cart_id,
        "lines": [{"sku": sku, "qty": qty} for sku, qty in lines],
        "ship_to": {"lat": ship_to[0], "lon": ship_to[1]},
    }


async def reserve(client, key, lines, ship_to=SHIP_TO):
    headers = {} if key is None else {"Idempotency-Key": key}
    return await client.post("/reservations", json=cart(lines, ship_to), headers=headers)


async def bucket(pool, sku: str, node: str) -> tuple[int, int, int]:
    """(available, reserved, sold)"""
    row = await pool.fetchrow(
        "SELECT available, reserved, sold FROM stock_buckets"
        " WHERE sku = $1 AND node_id = $2 AND shard = 0",
        sku, node,
    )
    return tuple(row)


async def status_of(pool, reservation_id: str) -> str:
    return await pool.fetchval("SELECT status FROM reservations WHERE id = $1", reservation_id)


async def eventually(check, timeout_s: float = 6.0) -> None:
    """Poll until the async check() is true."""
    for _ in range(int(timeout_s / 0.1)):
        if await check():
            return
        await asyncio.sleep(0.1)
    raise AssertionError("condition not reached in time")


async def wait_until_blocked_by(pool, holder) -> None:
    """Until some other backend is waiting for a lock held by the connection `holder`."""
    pid = holder.get_server_pid()

    async def blocked():
        return await pool.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
        )

    await eventually(blocked)


def log_lines(service: str) -> list[str]:
    result = subprocess.run(
        ["docker", "compose", "logs", "--no-log-prefix", service],
        cwd=ROOT, capture_output=True, text=True, check=True,
    )
    return result.stdout.splitlines()


def events(lines: list[str]) -> list[dict]:
    """The app's JSON log lines; other output is skipped."""
    return [json.loads(line) for line in lines if line.startswith('{"replica"')]


# ---------------------------------------------------------------- checkout

PAYMENT_URL = os.getenv("PAYMENT_URL", datagen.DEFAULT_PAYMENT_URL)
TERMINAL = ("CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED", "FAILED_REFUNDED", "MANUAL_REVIEW")


async def checkout(client, key, body, outcome=None, sell_fail=False):
    """POST /checkout. outcome / sell_fail are honoured only by a TEST_MODE stack."""
    headers = {"Idempotency-Key": key}
    if outcome:
        headers["X-Force-Outcome"] = outcome
    if sell_fail:
        headers["X-Force-Sell-Fail"] = "1"
    return await client.post("/checkout", json=body, headers=headers)


async def psp_charge(order_id: str) -> dict:
    """The mock PSP's record for this order: {key, status, amount, refunded}."""
    async with httpx.AsyncClient(base_url=PAYMENT_URL, timeout=10) as psp:
        return (await psp.get(f"/charges/{order_id}")).json()


async def order_status(pool, order_id: str) -> str:
    return await pool.fetchval("SELECT status FROM orders WHERE id = $1", order_id)


async def wait_settled(pool, timeout_s: float = 60.0) -> None:
    """Until every saga is terminal (recovery has finished all parked ones)."""
    async def settled():
        return await pool.fetchval(
            "SELECT count(*) = 0 FROM sagas WHERE step <> ALL($1::text[])", list(TERMINAL)
        )

    await eventually(settled, timeout_s)


async def transitions(pool, order_id: str) -> list[tuple]:
    """(from_step, to_step, actor) of real step changes, in order. Takeover rows excluded."""
    rows = await pool.fetch(
        "SELECT from_step, to_step, actor FROM saga_log"
        " WHERE order_id = $1 AND from_step IS DISTINCT FROM to_step ORDER BY id",
        order_id,
    )
    return [tuple(row) for row in rows]


def replica_of(owner: str) -> str:
    """Owner tokens are "<replica>:<8 hex>", one per acquisition of a saga."""
    return owner.split(":")[0]


async def details(pool, order_id: str) -> list[dict]:
    rows = await pool.fetch("SELECT detail FROM saga_log WHERE order_id = $1 ORDER BY id", order_id)
    return [json.loads(row["detail"]) for row in rows]


# ---------------------------------------------------------------- replicas

STACK_ENV = ("RESERVATION_TTL_S", "DB_POOL_SIZE", "TEST_MODE", "CRASH_AT")


def compose(*args: str, **env: str) -> str:
    """docker compose with the test stack's env (TEST_MODE=1) plus `env`."""
    full_env = {k: v for k, v in os.environ.items() if k not in STACK_ENV}
    full_env.update(TEST_MODE="1", **env)
    result = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, env=full_env, capture_output=True, text=True, check=True
    )
    return result.stdout


def start_replicas(*services: str, **env: str) -> None:
    """(Re)create these replicas with this env and wait until healthy. nginx is never touched."""
    compose("up", "-d", "--wait", "--no-deps", *services, **env)


async def wait_until_nginx_reaches(client, replica: str, timeout_s: float = 15.0) -> float:
    """Until GET /health through nginx is answered by `replica`. Returns the seconds it took."""
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        try:
            response = await client.get("/health")
            if response.headers.get("X-Replica") == replica:
                return time.monotonic() - started
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.2)
    raise AssertionError(f"nginx did not reach {replica} within {timeout_s} s")
