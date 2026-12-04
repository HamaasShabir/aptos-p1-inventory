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
    bucket, cart, checkout, compose, psp_charge, reserve, skus, start_replicas,
    transitions, wait_settled, wait_until_nginx_reaches, warehouses,
)

CONFIRMED_PATH = ["RESERVED", "PAYMENT_PENDING", "PAID", "CONFIRMED"]
REFUNDED_PATH = ["RESERVED", "PAYMENT_PENDING", "PAID", "REFUNDING", "FAILED_REFUNDED"]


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


# point, X-Force-Sell-Fail, expected final status, expected HTTP code
CRASH_POINTS = [
    ("after_tx_a", False, "CONFIRMED", 201),
    ("after_payment_pending", False, "CONFIRMED", 201),
    ("after_psp_response", False, "CONFIRMED", 201),
    ("after_paid", False, "CONFIRMED", 201),
    ("in_sell_tx", False, "CONFIRMED", 201),
    ("after_refunding", True, "FAILED_REFUNDED", 409),
    ("after_refund_response", True, "FAILED_REFUNDED", 409),
]


@pytest.mark.parametrize("point, sell_fail, final, code", CRASH_POINTS)
async def test_the_other_replica_finishes_after_a_crash(
    client, pool, load, psp_default, replicas, point, sell_fail, final, code
):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 100)])
    await psp_default("charge")  # recovery's charges, sent without X-Force-Outcome, succeed
    replicas("app1", CRASH_AT=point)
    await wait_until_nginx_reaches(client, "app1")

    # Round robin: send checkouts until one lands on app1 and kills it. nginx never
    # re-sends a POST, so that one gets 502. The others are finished normally by app2.
    for _ in range(10):
        key, body = str(uuid.uuid4()), cart([("A", 1)], cart_id=f"crash-{point}")
        response = await checkout(client, key, body, "charge", sell_fail)
        if response.status_code == 502:
            break
        assert response.status_code == code
    else:
        pytest.fail("no request reached app1")

    # The client retries with the same key, as after any 502; app2 answers.
    deadline = time.monotonic() + 60
    while True:
        response = await checkout(client, key, body, "charge", sell_fail)
        if response.status_code != 202 or time.monotonic() > deadline:
            break
        await asyncio.sleep(1)

    assert response.status_code == code
    order_id = response.json()["order_id"]
    assert response.json()["status"] == final
    steps = [to for _, to, _ in await transitions(pool, order_id)]
    assert steps == (REFUNDED_PATH if final == "FAILED_REFUNDED" else CONFIRMED_PATH)
    saga = await pool.fetchrow("SELECT owner, attempts FROM sagas WHERE order_id = $1", order_id)
    assert (saga["owner"], saga["attempts"]) == ("app2", 1)  # one takeover, from the dead app1
    takeover = await pool.fetchval(
        "SELECT detail->>'previous_owner' FROM saga_log WHERE order_id = $1 AND detail->>'event' = 'takeover'",
        order_id,
    )
    assert takeover == "app1"
    charge = await psp_charge(order_id)
    assert (charge["status"], charge["refunded"]) == ("CHARGED", final == "FAILED_REFUNDED")
    await wait_settled(pool)
    assert await pool.fetchval("SELECT SUM(reserved) FROM stock_buckets") == 0
    assert await pool.fetchval(
        "SELECT count(*) FROM reservations WHERE status IN ('HELD', 'IN_CHECKOUT')"
    ) == 0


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
        recovered_by[moves[-1][2]] += 1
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

    assert elapsed < 5  # one 2 s round of PSP timeouts, all in parallel
    await wait_settled(pool)
    assert await pool.fetchval("SELECT count(*) FROM orders WHERE status = 'CONFIRMED'") == 40
    assert await bucket(pool, "A", "N1") == (60, 0, 40)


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
