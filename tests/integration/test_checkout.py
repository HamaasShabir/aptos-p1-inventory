"""Checkout and the payment saga, through nginx. The stack must run with TEST_MODE=1."""
import asyncio
import random
import time
import uuid
from collections import Counter

from harness.invariant_checker import fetch_charges
from tests.helpers import (
    PAYMENT_URL, bucket, cart, checkout, details, events, gather_capped, log_lines, order_status, psp_charge, reserve,
    skus, status_of, transitions, wait_settled, warehouses,
)

HAPPY_PATH = [
    (None, "RESERVED"),
    ("RESERVED", "PAYMENT_PENDING"),
    ("PAYMENT_PENDING", "PAID"),
    ("PAID", "CONFIRMED"),
]


async def _reserved(client, lines=(("A", 2),)) -> str:
    response = await reserve(client, str(uuid.uuid4()), list(lines))
    assert response.status_code == 201
    return response.json()["reservation_id"]


async def test_charged_checkout_sells_and_ships(client, pool, load):
    await load(warehouses(2), skus("A", "B"), [("A", "N1", 0, 10), ("B", "N2", 0, 10)])
    reservation = await _reserved(client, [("A", 2), ("B", 1)])

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "charge")

    assert response.status_code == 201
    order_id = response.json()["order_id"]
    assert response.json() == {"order_id": order_id, "status": "CONFIRMED"}
    assert (await bucket(pool, "A", "N1"), await bucket(pool, "B", "N2")) == ((8, 0, 2), (9, 0, 1))
    assert await status_of(pool, reservation) == "CONSUMED"
    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["amount_minor"] == 3 * 10000
    assert order["shipments"] == [
        {"node_id": "N1", "lines": [{"sku": "A", "qty": 2}]},
        {"node_id": "N2", "lines": [{"sku": "B", "qty": 1}]},
    ]
    assert [(e["from"], e["to"]) for e in order["saga_log"]] == HAPPY_PATH
    assert (await psp_charge(order_id))["amount"] == 3 * 10000


async def test_declined_returns_stock_exactly(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    await _reserved(client, [("A", 3)])  # someone else's hold stays untouched
    before = await bucket(pool, "A", "N1")
    reservation = await _reserved(client)

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "decline")

    assert response.status_code == 402
    order_id = response.json()["order_id"]
    assert response.json()["status"] == "PAYMENT_DECLINED"
    assert await bucket(pool, "A", "N1") == before == (7, 3, 0)
    assert await status_of(pool, reservation) == "RELEASED"
    assert await pool.fetchval("SELECT count(*) FROM shipments") == 0
    assert (await client.get(f"/orders/{order_id}")).json()["status"] == "PAYMENT_DECLINED"


async def test_timeout_charged_holds_stock_past_expiry_then_confirms(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _reserved(client)

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "timeout_charged")

    assert response.status_code == 202
    order_id = response.json()["order_id"]
    assert response.json()["status"] == "PAYMENT_UNKNOWN"
    async with pool.acquire() as holder:
        # Play "recovery has not got to it yet": recovery's SKIP LOCKED skips a locked saga.
        tx = holder.transaction()
        await tx.start()
        await holder.execute("SELECT 1 FROM sagas WHERE order_id = $1 FOR UPDATE", order_id)
        await pool.execute(
            "UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1", reservation
        )
        await asyncio.sleep(2.5)  # at least two sweeps on each replica
        assert await status_of(pool, reservation) == "IN_CHECKOUT"
        assert await bucket(pool, "A", "N1") == (8, 2, 0)
        await tx.rollback()

    await wait_settled(pool)

    order = (await client.get(f"/orders/{order_id}")).json()
    assert order["status"] == "CONFIRMED"
    assert ("PAYMENT_UNKNOWN", "PAID") in [(e["from"], e["to"]) for e in order["saga_log"]]
    assert await bucket(pool, "A", "N1") == (8, 0, 2)


async def test_timeout_not_charged_releases_the_stock_and_fails(client, pool, load, psp_default):
    """The charge times out; the PSP says PENDING, then settles it as NOT_CHARGED. That is
    definite: release the stock and end PAYMENT_FAILED, never re-charge."""
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    await psp_default("charge")  # a re-charge would succeed, so this test would see one
    await _reserved(client, [("A", 3)])  # someone else's hold stays untouched
    before = await bucket(pool, "A", "N1")
    reservation = await _reserved(client)
    key, body = str(uuid.uuid4()), {"reservation_id": reservation}

    response = await checkout(client, key, body, "timeout_not_charged")
    assert (response.status_code, response.json()["status"]) == (202, "PAYMENT_UNKNOWN")
    order_id = response.json()["order_id"]
    await wait_settled(pool)

    assert await order_status(pool, order_id) == "PAYMENT_FAILED"
    steps = [to for _, to, _ in await transitions(pool, order_id)]
    assert steps == ["RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAYMENT_FAILED"]
    assert {"psp": "NOT_CHARGED", "via": "lookup", "stock_released": True} in await details(pool, order_id)
    assert await bucket(pool, "A", "N1") == before == (7, 3, 0)
    assert await status_of(pool, reservation) == "RELEASED"
    assert await pool.fetchval("SELECT count(*) FROM shipments") == 0
    replayed = await checkout(client, key, body)
    assert (replayed.status_code, replayed.json()) == (
        402, {"code": "PAYMENT_FAILED", "order_id": order_id, "status": "PAYMENT_FAILED"}
    )
    charges = await fetch_charges(PAYMENT_URL)
    assert [(c["key"], c["status"], c["refunded"]) for c in charges] == [(order_id, "NOT_CHARGED", False)]


async def test_late_record_is_never_released_before_the_charge_lands(client, pool, load, psp_default):
    """The PSP reports NOT_FOUND while the charge is still in flight; releasing then would be wrong."""
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    await psp_default("charge")
    reservation = await _reserved(client)

    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "late_record")
    assert response.status_code == 202
    order_id = response.json()["order_id"]
    await wait_settled(pool)

    assert await order_status(pool, order_id) == "CONFIRMED"
    steps = [to for _, to, _ in await transitions(pool, order_id)]
    assert steps == ["RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "PAID", "CONFIRMED"]
    assert await status_of(pool, reservation) == "CONSUMED"
    assert await bucket(pool, "A", "N1") == (8, 0, 2)
    charges = await fetch_charges(PAYMENT_URL)
    assert [(c["key"], c["status"], c["refunded"]) for c in charges] == [(order_id, "CHARGED", False)]


async def test_unknown_for_too_long_goes_to_manual_review_and_keeps_the_stock(client, pool, load, psp_default):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    # Every charge stays in flight (PENDING) for 10 s, then settles as NOT_CHARGED; the
    # saga is made too old long before that.
    await psp_default("timeout_not_charged")
    reservation = await _reserved(client)
    key, body = str(uuid.uuid4()), {"reservation_id": reservation}
    response = await checkout(client, key, body)
    assert response.status_code == 202
    order_id = response.json()["order_id"]
    try:
        # As if the first charge had been sent 200 s ago (UNKNOWN_MAX_AGE_S = 120); wake recovery.
        await pool.execute(
            "UPDATE sagas SET first_psp_attempt_at = now() - interval '200 seconds', lease_until = now()"
            " WHERE order_id = $1",
            order_id,
        )
        await wait_settled(pool)

        assert await order_status(pool, order_id) == "MANUAL_REVIEW"
        replayed = await checkout(client, key, body)
        assert (replayed.status_code, replayed.json()) == (202, {"order_id": order_id, "status": "MANUAL_REVIEW"})
        assert await status_of(pool, reservation) == "IN_CHECKOUT"  # stock stays held for a person
        assert await bucket(pool, "A", "N1") == (8, 2, 0)
        steps = [to for _, to, _ in await transitions(pool, order_id)]
        assert steps == ["RESERVED", "PAYMENT_PENDING", "PAYMENT_UNKNOWN", "MANUAL_REVIEW"]
    finally:
        await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])  # the checker fails on MANUAL_REVIEW


async def test_a_release_the_buckets_refuse_goes_to_manual_review_once(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _reserved(client)
    # Corrupt the bucket: it no longer holds the 2 reserved units the lines say it does.
    await pool.execute("UPDATE stock_buckets SET reserved = 0, available = 10 WHERE sku = 'A'")
    try:
        response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation}, "decline")

        assert response.status_code == 202
        order_id = response.json()["order_id"]
        assert response.json()["status"] == "MANUAL_REVIEW"
        assert await status_of(pool, reservation) == "IN_CHECKOUT"
        steps = [to for _, to, _ in await transitions(pool, order_id)]
        assert steps == ["RESERVED", "PAYMENT_PENDING", "MANUAL_REVIEW"]  # terminal: no retry loop
        refused = [
            e for e in events(log_lines("app1") + log_lines("app2"))
            if e["event"] == "release_refused" and e["order_id"] == order_id
        ]
        assert [e["level"] for e in refused] == ["ERROR"]
    finally:
        await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])  # remove the corruption


async def test_concurrent_same_key_express_checkouts_make_one_order(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    key, body = str(uuid.uuid4()), cart([("A", 1)])

    # A slow PSP keeps the first request busy, so the others race it and each other.
    responses = await asyncio.gather(*(checkout(client, key, body, "timeout_charged") for _ in range(10)))

    assert {r.status_code for r in responses} <= {201, 202}
    order_ids = {r.json()["order_id"] for r in responses}
    assert len(order_ids) == 1
    assert await pool.fetchval("SELECT count(*) FROM orders") == 1
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1
    scopes = await pool.fetch("SELECT endpoint FROM idempotency_keys WHERE key = $1 ORDER BY endpoint", key)
    assert [row["endpoint"] for row in scopes] == ["checkout", "checkout:reserve"]
    await wait_settled(pool)
    replayed = await checkout(client, key, body)
    assert (replayed.status_code, replayed.json()) == (201, {"order_id": order_ids.pop(), "status": "CONFIRMED"})
    assert await bucket(pool, "A", "N1") == (9, 0, 1)


async def test_same_key_while_in_flight_gets_the_same_order(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _reserved(client)
    key, body = str(uuid.uuid4()), {"reservation_id": reservation}

    first = asyncio.create_task(checkout(client, key, body, "timeout_charged"))
    await asyncio.sleep(0.5)
    started = time.monotonic()
    duplicate = asyncio.create_task(checkout(client, key, body))
    first = await first
    assert first.status_code == 202
    async with pool.acquire() as holder:
        # Keep the saga unresolved (recovery skips a locked row) while the duplicate polls.
        tx = holder.transaction()
        await tx.start()
        await holder.execute("SELECT 1 FROM sagas WHERE order_id = $1 FOR UPDATE", first.json()["order_id"])
        duplicate = await duplicate
        await tx.rollback()
    waited = time.monotonic() - started

    assert duplicate.status_code == 202
    assert duplicate.json() == {"order_id": first.json()["order_id"], "status": "PAYMENT_UNKNOWN"}
    assert 9.5 < waited < 12  # polled the full 10 s before answering
    assert await pool.fetchval("SELECT count(*) FROM orders") == 1

    await wait_settled(pool)
    replayed = await checkout(client, key, body)
    assert (replayed.status_code, replayed.json()) == (
        201, {"order_id": first.json()["order_id"], "status": "CONFIRMED"}
    )
    assert await pool.fetchval("SELECT count(*) FROM orders") == 1


async def test_second_key_on_the_same_reservation_is_409_with_the_first_order(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _reserved(client)
    body = {"reservation_id": reservation}
    first = await checkout(client, str(uuid.uuid4()), body, "charge")

    second_key = str(uuid.uuid4())
    second = await checkout(client, second_key, body, "charge")
    replayed = await checkout(client, second_key, body, "charge")

    assert second.status_code == 409
    assert second.json() == {"code": "RESERVATION_IN_CHECKOUT", "order_id": first.json()["order_id"]}
    assert (replayed.status_code, replayed.content) == (409, second.content)
    assert await pool.fetchval("SELECT count(*) FROM orders") == 1
    # The first order's final answer did not overwrite the second key's 409.
    assert await pool.fetchval(
        "SELECT resource_id FROM idempotency_keys WHERE endpoint = 'checkout' AND key = $1", second_key
    ) is None


async def test_expired_unknown_and_invalid_checkouts(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    reservation = await _reserved(client)
    await pool.execute("UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1", reservation)

    expired = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation})
    unknown = await checkout(client, str(uuid.uuid4()), {"reservation_id": str(uuid.uuid4())})
    missing_key = await client.post("/checkout", json={"reservation_id": reservation})
    mixed = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation, **cart([("A", 1)])})
    key = str(uuid.uuid4())
    await checkout(client, key, {"reservation_id": str(uuid.uuid4())})
    reused = await checkout(client, key, {"reservation_id": reservation})

    assert (expired.status_code, expired.json()) == (409, {"code": "RESERVATION_EXPIRED"})
    assert (unknown.status_code, unknown.json()) == (404, {"code": "RESERVATION_NOT_FOUND"})
    assert missing_key.status_code == 400
    assert mixed.status_code == 422
    assert (reused.status_code, reused.json()) == (422, {"code": "IDEMPOTENCY_KEY_REUSED"})
    assert await pool.fetchval("SELECT count(*) FROM orders") == 0


async def test_express_checkout_reserves_under_its_own_scope(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 10)])
    key = str(uuid.uuid4())

    response = await checkout(client, key, cart([("A", 1), ("A", 1)]), "charge")
    replayed = await checkout(client, key, cart([("A", 2)]), "charge")  # same cart, merged
    short = await checkout(client, str(uuid.uuid4()), cart([("A", 99)]))

    assert response.status_code == 201
    assert (replayed.status_code, replayed.content) == (201, response.content)
    assert (short.status_code, short.json()) == (409, {"code": "OUT_OF_STOCK", "sku": "A"})
    scopes = await pool.fetch("SELECT endpoint FROM idempotency_keys WHERE key = $1 ORDER BY endpoint", key)
    assert [row["endpoint"] for row in scopes] == ["checkout", "checkout:reserve"]
    assert await bucket(pool, "A", "N1") == (8, 0, 2)


async def test_300_concurrent_express_checkouts_with_random_psp_outcomes(client, pool, reseed):
    await reseed("flash")
    skus_ = [f"SKU{i:03d}" for i in range(1, 51)]
    rng = random.Random(11)
    requests = [
        (str(uuid.uuid4()), cart([(sku, rng.randint(1, 2)) for sku in rng.sample(skus_, rng.randint(1, 3))],
                                 cart_id=f"cart-{i}"))
        for i in range(300)
    ]

    responses = await gather_capped(checkout(client, key, body) for key, body in requests)
    codes = Counter(r.status_code for r in responses)
    print(f"300 express checkouts: {dict(codes)}")
    assert set(codes) <= {201, 202, 402, 409}
    await wait_settled(pool, timeout_s=120)

    statuses = Counter(row["status"] for row in await pool.fetch("SELECT status FROM orders"))
    print(f"final order states: {dict(statuses)}")
    assert set(statuses) <= {"CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED"}
    assert await pool.fetchval("SELECT SUM(reserved) FROM stock_buckets") == 0
    # Every key replays its order's final answer; no new orders appear.
    orders_before = sum(statuses.values())
    replays = await gather_capped(checkout(client, key, body) for key, body in requests)
    for first, again in zip(responses, replays):
        if first.status_code != 202:
            assert (again.status_code, again.content) == (first.status_code, first.content)
        else:
            assert again.json()["order_id"] == first.json()["order_id"]
            assert again.status_code in (201, 402)
    assert await pool.fetchval("SELECT count(*) FROM orders") == orders_before

