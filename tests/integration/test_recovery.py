"""Crash recovery, recovery races, pool safety and replica restarts, through nginx.

These tests recreate replicas with a different env and always put them back in teardown.
They never restart nginx: it re-resolves the replicas' addresses by itself.
"""
import asyncio
import subprocess
import time
import uuid
from collections import Counter

import pytest

from tests.helpers import (
    bucket, cart, checkout, compose, eventually, events, log_lines, psp_charge, replica_of, reserve,
    skus, start_replicas, transitions, wait_settled, wait_until_nginx_reaches, warehouses,
)

PATH_TO = {
    "CONFIRMED": ["RESERVED", "PAYMENT_PENDING", "PAID", "CONFIRMED"],
    "FAILED_REFUNDED": ["RESERVED", "PAYMENT_PENDING", "PAID", "REFUNDING", "FAILED_REFUNDED"],
    "PAYMENT_FAILED": ["RESERVED", "PAYMENT_PENDING", "PAYMENT_FAILED"],
}
PSP_STATUS_OF = {"CONFIRMED": "CHARGED", "FAILED_REFUNDED": "CHARGED", "PAYMENT_FAILED": "NOT_CHARGED"}


@pytest.fixture
async def replicas(client):
    """start(*services, **env) recreates replicas; teardown restores both, as make test runs them."""
    changed = set()

    def start(*services: str, **env: str):
        changed.update(services)
        start_replicas(*services, **env)

    yield start
    if changed:
        start_replicas(*sorted(changed))
        for service in sorted(changed):
            await wait_until_nginx_reaches(client, service)


# point, X-Force-Outcome, X-Force-Sell-Fail, expected final status, expected HTTP code
CRASH_POINTS = [
    ("after_tx_a", "charge", False, "CONFIRMED", 201),
    ("after_payment_pending", "charge", False, "CONFIRMED", 201),
    ("after_psp_response", "charge", False, "CONFIRMED", 201),
    # The charge timed out (unknown, not yet persisted) and the replica died. The PSP
    # settles it as NOT_CHARGED, so the other replica releases the stock.
    ("after_psp_response", "timeout_not_charged", False, "PAYMENT_FAILED", 402),
    ("after_paid", "charge", False, "CONFIRMED", 201),
    ("in_sell_tx", "charge", False, "CONFIRMED", 201),
    ("after_refunding", "charge", True, "FAILED_REFUNDED", 409),
    ("after_refund_response", "charge", True, "FAILED_REFUNDED", 409),
]


@pytest.mark.parametrize("point, outcome, sell_fail, final, code", CRASH_POINTS)
async def test_the_other_replica_finishes_after_a_crash(
    client, pool, load, psp_default, replicas, point, outcome, sell_fail, final, code
):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 100)])
    await psp_default("charge")  # recovery's charges, sent without X-Force-Outcome, succeed
    replicas("app1", CRASH_AT=point)
    await wait_until_nginx_reaches(client, "app1")

    # Round robin: send checkouts until one lands on app1 and kills it. nginx never
    # re-sends a POST, so that one gets 502. The others are finished normally by app2
    # (a timed-out charge first answers 202).
    for _ in range(10):
        # With 2 s POSTs, nginx's own healthcheck (every 2 s) can take app1's turn every
        # time; a GET answered by app2 just before makes app1 next (nearly always).
        for _ in range(4):
            if (await client.get("/health")).headers.get("X-Replica") == "app2":
                break
        key, body = str(uuid.uuid4()), cart([("A", 1)], cart_id=f"crash-{point}")
        response = await checkout(client, key, body, outcome, sell_fail)
        if response.status_code == 502:
            break
        assert response.status_code == (202 if outcome == "timeout_not_charged" else code)
    else:
        pytest.fail("no request reached app1")

    # The client retries with the same key, as after any 502; app2 answers.
    deadline = time.monotonic() + 60
    while True:
        response = await checkout(client, key, body, outcome, sell_fail)
        if response.status_code != 202 or time.monotonic() > deadline:
            break
        await asyncio.sleep(1)

    assert response.status_code == code
    order_id = response.json()["order_id"]
    assert response.json()["status"] == final
    steps = [to for _, to, _ in await transitions(pool, order_id)]
    assert steps == PATH_TO[final]
    saga = await pool.fetchrow("SELECT owner, attempts FROM sagas WHERE order_id = $1", order_id)
    assert (replica_of(saga["owner"]), saga["attempts"]) == ("app2", 1)  # one takeover, from the dead app1
    takeover = await pool.fetchval(
        "SELECT detail->>'previous_owner' FROM saga_log WHERE order_id = $1 AND detail->>'event' = 'takeover'",
        order_id,
    )
    assert replica_of(takeover) == "app1"
    charge = await psp_charge(order_id)
    assert (charge["status"], charge["refunded"]) == (PSP_STATUS_OF[final], final == "FAILED_REFUNDED")
    await wait_settled(pool)
    assert await pool.fetchval("SELECT SUM(reserved) FROM stock_buckets") == 0
    assert await pool.fetchval(
        "SELECT count(*) FROM reservations WHERE status IN ('HELD', 'IN_CHECKOUT')"
    ) == 0


async def test_a_replica_killed_after_payment_unknown_leaves_the_failure_to_the_other(
    client, pool, load, psp_default
):
    """The charge times out and the replica that persisted PAYMENT_UNKNOWN is killed (-9).
    The PSP then settles the charge as NOT_CHARGED. The surviving replica must find that
    out, release the stock exactly and end PAYMENT_FAILED, with no charge."""
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    await psp_default("charge")  # a re-charge would succeed, so this test would see one
    reservation = (await reserve(client, str(uuid.uuid4()), [("A", 2)])).json()["reservation_id"]
    key, body = str(uuid.uuid4()), {"reservation_id": reservation}

    response = await checkout(client, key, body, "timeout_not_charged")
    assert (response.status_code, response.json()["status"]) == (202, "PAYMENT_UNKNOWN")
    order_id = response.json()["order_id"]
    killed = response.headers["X-Replica"]
    survivor = {"app1": "app2", "app2": "app1"}[killed]
    try:
        async with pool.acquire() as holder:
            # Parked for ~2 s. Recovery's SKIP LOCKED skips a locked saga, so the doomed
            # replica cannot wake it before it dies.
            tx = holder.transaction()
            await tx.start()
            await holder.execute("SELECT 1 FROM sagas WHERE order_id = $1 FOR UPDATE", order_id)
            assert await pool.fetchval("SELECT step FROM sagas WHERE order_id = $1", order_id) == "PAYMENT_UNKNOWN"
            compose("kill", "-s", "KILL", killed)
            await tx.rollback()

        # The client retries with the same key; only the survivor can answer.
        deadline = time.monotonic() + 60
        while True:
            response = await checkout(client, key, body)
            if response.status_code not in (202, 502) or time.monotonic() > deadline:
                break
            await asyncio.sleep(1)
    finally:
        start_replicas(killed)
        await wait_until_nginx_reaches(client, killed)

    assert (response.status_code, response.json()) == (
        402, {"code": "PAYMENT_FAILED", "order_id": order_id, "status": "PAYMENT_FAILED"}
    )
    moves = await transitions(pool, order_id)
    assert [to for _, to, _ in moves] == ["RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAYMENT_FAILED"]
    assert [replica_of(actor) for _, _, actor in moves] == [killed, killed, killed, survivor]
    assert await bucket(pool, "A", "N1") == (10, 0, 0)
    assert await pool.fetchval("SELECT status FROM reservations WHERE id = $1", reservation) == "RELEASED"
    assert await pool.fetchval("SELECT count(*) FROM shipments") == 0
    charge = await psp_charge(order_id)
    assert (charge["status"], charge["refunded"]) == ("NOT_CHARGED", False)


async def _parked_orders(client, count: int) -> tuple[list[str], float]:
    """`count` concurrent checkouts whose first charge times out, so each saga is parked.

    Returns the order ids and how long the checkouts took.
    """
    reservations = [
        (await reserve(client, str(uuid.uuid4()), [("A", 1)])).json()["reservation_id"] for _ in range(count)
    ]
    started = time.monotonic()
    responses = await asyncio.gather(*(
        checkout(client, str(uuid.uuid4()), {"reservation_id": r}, "timeout_charged") for r in reservations
    ))
    elapsed = time.monotonic() - started
    print(f"{count} checkouts answered in {elapsed:.2f} s")
    assert Counter(r.status_code for r in responses) == {202: count}
    return [r.json()["order_id"] for r in responses], elapsed


@pytest.mark.stress
async def test_both_replicas_recover_the_same_parked_sagas_exactly_once(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 100)])
    orders, _ = await _parked_orders(client, 40)
    # Make them come due one by one over 2 s, so both replicas' claims compete for them.
    await pool.execute(
        "UPDATE sagas s SET lease_until = now() + make_interval(secs => o.n * 0.05)"
        " FROM (SELECT order_id, row_number() OVER (ORDER BY order_id) AS n FROM sagas) o"
        " WHERE s.order_id = o.order_id AND s.owner IS NULL",
    )
    await wait_settled(pool)

    recovered_by = Counter()
    for order_id in orders:
        moves = await transitions(pool, order_id)
        assert [to for _, to, _ in moves] == [
            "RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAID", "CONFIRMED"
        ]
        recovered_by[replica_of(moves[-1][2])] += 1
    print(f"recovered by: {dict(recovered_by)}")
    assert set(recovered_by) == {"app1", "app2"}
    # Waking a parked saga is not a takeover.
    assert await pool.fetchval("SELECT SUM(attempts) FROM sagas") == 0
    assert await pool.fetchval("SELECT count(*) FROM saga_log WHERE detail->>'event' = 'takeover'") == 0


async def test_small_pool_is_not_held_across_psp_calls(client, pool, load, replicas):
    """20 checkouts per replica, 5 connections each, every PSP call waits 2 s.

    Holding a connection across the call would queue them: 4 rounds x 2 s >= 8 s.
    """
    replicas("app1", "app2", DB_POOL_SIZE="5")
    for service in ("app1", "app2"):
        assert compose("exec", "-T", service, "printenv", "DB_POOL_SIZE").strip() == "5"
        await wait_until_nginx_reaches(client, service)
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 100)])

    _, elapsed = await _parked_orders(client, 40)

    assert elapsed < 8  # one 2 s round of PSP timeouts, all in parallel (4 rounds would be >= 8 s)
    await wait_settled(pool)
    assert await pool.fetchval("SELECT count(*) FROM orders WHERE status = 'CONFIRMED'") == 40
    assert await bucket(pool, "A", "N1") == (60, 0, 40)


async def test_a_stale_owner_is_fenced_by_its_token_alone(client, pool, load):
    """While the owner waits on the PSP, its saga is given to another acquisition (a forged
    token of the SAME replica). The step does not change, so only the owner token can stop
    the original: its next write must match 0 rows. Recovery then finishes the saga, and
    every step change happens exactly once."""
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = (await reserve(client, str(uuid.uuid4()), [("A", 1)])).json()["reservation_id"]
    # timeout_charged: the PSP records the charge at once, then the caller times out after 2 s.
    request = asyncio.create_task(
        checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "timeout_charged")
    )

    async def charged_while_pending():
        row = await pool.fetchrow("SELECT order_id, step FROM sagas")
        return (row is not None and row["step"] == "PAYMENT_PENDING"
                and (await psp_charge(str(row["order_id"])))["status"] == "CHARGED")

    await eventually(charged_while_pending)
    row = await pool.fetchrow("SELECT order_id, owner FROM sagas")
    order_id, original = str(row["order_id"]), row["owner"]
    forged = f"{replica_of(original)}:forged00"
    assert await pool.execute(
        "UPDATE sagas SET owner = $2, lease_until = now() + interval '60 seconds'"
        " WHERE order_id = $1 AND owner = $3",
        order_id, forged, original,
    ) == "UPDATE 1"

    response = await request  # the PSP call timed out; its PAYMENT_UNKNOWN write was refused
    # 202 with the order; its "status" is the step that drive() started from (it may lag,
    # see saga.drive), so only the database is asked where the saga really is.
    assert (response.status_code, response.json()["order_id"]) == (202, order_id)
    assert await pool.fetchval("SELECT step FROM sagas WHERE order_id = $1", order_id) == "PAYMENT_PENDING"

    async def lost_logged():
        return any(
            e["event"] == "saga_lost_ownership" and e["order_id"] == order_id
            for e in events(log_lines(replica_of(original)))
        )

    await eventually(lost_logged)

    # The forged owner "dies": its lease runs out and recovery takes the saga over.
    await pool.execute("UPDATE sagas SET lease_until = now() - interval '1 second' WHERE order_id = $1", order_id)
    await wait_settled(pool)

    moves = await transitions(pool, order_id)
    assert [to for _, to, _ in moves] == ["RESERVED", "PAYMENT_PENDING", "PAID", "CONFIRMED"]
    final_owner = await pool.fetchval("SELECT owner FROM sagas WHERE order_id = $1", order_id)
    assert final_owner not in (original, forged)
    assert [actor for _, _, actor in moves] == [original, original, final_owner, final_owner]
    assert await pool.fetchval(
        "SELECT detail->>'previous_owner' FROM saga_log WHERE order_id = $1 AND detail->>'event' = 'takeover'",
        order_id,
    ) == forged
    print(f"fenced {original}; recovered by {final_owner}")
    charge = await psp_charge(order_id)
    assert (charge["status"], charge["refunded"]) == ("CHARGED", False)


async def test_nginx_follows_a_replica_that_comes_back_on_a_new_ip(client):
    def ip_of(container: str) -> str:
        return subprocess.run(
            ["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container],
            capture_output=True, text=True, check=True,
        ).stdout.strip()

    old_ip = ip_of(compose("ps", "-q", "app1").strip())
    compose("kill", "-s", "KILL", "app1")
    # Docker would hand the same IP straight back; a squatter takes it, so app1 cannot.
    squatter = "aptos-p1-test-ip-squatter"
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--network", "aptos-p1_default", "--name", squatter,
         "--entrypoint", "sleep", "nginx:1.27.5-alpine", "60"],
        capture_output=True, check=True,
    )
    try:
        replicas_started = time.monotonic()
        compose("up", "-d", "--no-deps", "--force-recreate", "app1")
        new_ip = ip_of(compose("ps", "-q", "app1").strip())
        took = await wait_until_nginx_reaches(client, "app1", timeout_s=15)
        print(f"app1 {old_ip} -> {new_ip}; nginx reached it {time.monotonic() - replicas_started:.1f} s"
              f" after the recreate ({took:.1f} s of polling)")
        assert new_ip != old_ip

        responses = [await client.get("/health") for _ in range(40)]
    finally:
        subprocess.run(["docker", "rm", "-f", squatter], capture_output=True)
        start_replicas("app1")  # no-op when it is already running

    assert Counter(r.status_code for r in responses) == {200: 40}
    assert {r.headers["X-Replica"] for r in responses} == {"app1", "app2"}
