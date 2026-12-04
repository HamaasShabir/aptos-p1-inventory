"""Pins the three Postgres facts the hot-SKU reserve path relies on (docs/DESIGN.md sections 5 and 11):

1. A conditional UPDATE that waits, then fails its re-check (0 rows), keeps the row locked.
2. A FOR UPDATE SKIP LOCKED probe whose row changed after its snapshot, and fails the
   re-check, returns nothing but also keeps the row locked.
3. ROLLBACK TO SAVEPOINT releases such a lock.

If a Postgres upgrade changed any of these, the deadlock argument would need redoing.
The tests run on the real stock_buckets table and put the bucket back afterwards."""
import asyncio
import time

import asyncpg
import pytest

from tests.conftest import DB_URL
from tests.helpers import skus, warehouses

ROW = "sku = 'A' AND node_id = 'N1' AND shard = 0"
# Sleeps after the statement's snapshot is taken and before the row is locked, so another
# session can commit a change in between. Temporary: it exists only in that session.
SLOW_SQL = (
    "CREATE FUNCTION pg_temp.slow(x int) RETURNS int VOLATILE LANGUAGE plpgsql"
    " AS $$ BEGIN PERFORM pg_sleep(2); RETURN x; END $$"
)
# Polled instead of sleeping, so a slow machine only makes the tests slower, never wrong.
BLOCKED_BY = "SELECT count(*) > 0 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))"
IN_PG_SLEEP = "SELECT wait_event = 'PgSleep' FROM pg_stat_activity WHERE pid = $1"
SLOW_PROBE_SQL = (
    "SELECT shard FROM stock_buckets WHERE sku = 'A' AND node_id = 'N1'"
    " AND shard = pg_temp.slow(0) AND available >= 1 FOR UPDATE SKIP LOCKED"
)


@pytest.fixture
async def sessions(load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])
    conns = [await asyncpg.connect(DB_URL) for _ in range(3)]
    yield conns
    for conn in conns:
        await conn.close()
    restore = await asyncpg.connect(DB_URL)
    await restore.execute(f"UPDATE stock_buckets SET available = 1 WHERE {ROW}")
    await restore.close()


async def until(conn, sql: str, pid: int, timeout_s: float = 10.0) -> None:
    """Poll sql (true/false about backend pid) on conn until it is true."""
    deadline = time.monotonic() + timeout_s
    while not await conn.fetchval(sql, pid):
        assert time.monotonic() < deadline, f"not reached within {timeout_s} s: {sql}"
        await asyncio.sleep(0.02)


async def locked_by_someone(conn) -> bool:
    try:
        async with conn.transaction():
            await conn.execute("SET LOCAL lock_timeout = '100ms'")
            await conn.execute(f"SELECT 1 FROM stock_buckets WHERE {ROW} FOR UPDATE")
        return False
    except asyncpg.LockNotAvailableError:
        return True


async def test_failed_recheck_of_a_waiting_update_keeps_the_lock(sessions):
    first, waiter, observer = sessions
    async with first.transaction():
        await first.execute(f"UPDATE stock_buckets SET available = 0 WHERE {ROW}")
        tx = waiter.transaction()
        await tx.start()
        update = asyncio.create_task(
            waiter.execute(f"UPDATE stock_buckets SET available = available - 1 WHERE {ROW} AND available >= 1")
        )
        await until(observer, BLOCKED_BY, first.get_server_pid())  # the waiter waits on first's lock
    assert await update == "UPDATE 0"  # re-checked against available = 0
    assert await locked_by_someone(observer)  # ...and still holds the row
    await tx.rollback()
    assert not await locked_by_someone(observer)


async def test_failed_recheck_of_a_skip_locked_probe_keeps_the_lock(sessions):
    other, prober, observer = sessions
    await prober.execute(SLOW_SQL)
    tx = prober.transaction()
    await tx.start()
    probe = asyncio.create_task(prober.fetchval(SLOW_PROBE_SQL))
    await until(observer, IN_PG_SLEEP, prober.get_server_pid())  # snapshot taken: available = 1
    await other.execute(f"UPDATE stock_buckets SET available = 0 WHERE {ROW}")
    assert await probe is None  # it locked the new version, re-checked, skipped it
    assert await locked_by_someone(observer)  # ...without letting go
    await tx.rollback()


async def test_rollback_to_savepoint_releases_the_probes_lock(sessions):
    other, prober, observer = sessions
    await prober.execute(SLOW_SQL)
    tx = prober.transaction()
    await tx.start()
    await prober.execute("SAVEPOINT shard_take")
    probe = asyncio.create_task(prober.fetchval(SLOW_PROBE_SQL))
    await until(observer, IN_PG_SLEEP, prober.get_server_pid())
    await other.execute(f"UPDATE stock_buckets SET available = 0 WHERE {ROW}")
    assert await probe is None
    assert await locked_by_someone(observer)

    await prober.execute("ROLLBACK TO SAVEPOINT shard_take")

    assert not await locked_by_someone(observer)  # free, while the transaction goes on
    await tx.rollback()
