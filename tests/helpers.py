"""Small helpers shared by the integration tests."""
import asyncio
import json
import subprocess
from pathlib import Path

from harness import datagen

ROOT = Path(__file__).resolve().parent.parent
SHIP_TO = datagen.SHIP_TO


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
