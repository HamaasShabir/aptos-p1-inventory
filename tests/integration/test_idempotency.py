"""Idempotency keys on POST /reservations."""
import asyncio
import uuid

from app.domain import idempotency
from tests.helpers import SHIP_TO, bucket, cart, reserve, skus, wait_until_blocked_by, warehouses

CART = [("A", 1), ("B", 2), ("C", 1)]


async def test_same_key_concurrently_creates_one_reservation(client, pool, reseed):
    await reseed("worked-examples")
    key = str(uuid.uuid4())

    responses = await asyncio.gather(*(reserve(client, key, CART) for _ in range(20)))

    assert {r.status_code for r in responses} == {201}
    assert len({r.content for r in responses}) == 1
    assert {r.headers["X-Replica"] for r in responses} == {"app1", "app2"}
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1
    assert await pool.fetchval("SELECT SUM(reserved) FROM stock_buckets") == 4


async def test_reordered_or_split_lines_are_the_same_request(client, pool, reseed):
    await reseed("worked-examples")
    key = str(uuid.uuid4())
    first = await reserve(client, key, CART)

    for lines in (list(reversed(CART)), [("C", 1), ("B", 1), ("A", 1), ("B", 1)]):
        again = await reserve(client, key, lines)
        assert (again.status_code, again.content) == (201, first.content)
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1


async def test_same_key_with_a_different_request_is_422(client, pool, reseed):
    await reseed("worked-examples")
    key = str(uuid.uuid4())
    await reserve(client, key, CART)

    other_qty = await reserve(client, key, [("A", 2), ("B", 2), ("C", 1)])
    other_place = await reserve(client, key, CART, (SHIP_TO[0] + 0.01, SHIP_TO[1]))

    for response in (other_qty, other_place):
        assert (response.status_code, response.json()) == (422, {"code": "IDEMPOTENCY_KEY_REUSED"})
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1


async def test_missing_key_is_400(client, pool, reseed):
    await reseed("worked-examples")
    for key in (None, ""):
        response = await reserve(client, key, CART)
        assert (response.status_code, response.json()) == (400, {"code": "IDEMPOTENCY_KEY_REQUIRED"})
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 0


async def test_replayed_409_stays_409_even_after_stock_arrives(client, pool, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])
    key = str(uuid.uuid4())
    responses = await asyncio.gather(*(reserve(client, key, [("A", 2)]) for _ in range(20)))
    assert {r.status_code for r in responses} == {409}
    assert len({r.content for r in responses}) == 1

    await pool.execute("UPDATE stock_meta SET initial_sellable = initial_sellable + 5")
    await pool.execute("UPDATE stock_buckets SET available = available + 5")
    replayed = await reserve(client, key, [("A", 2)])

    assert (replayed.status_code, replayed.content) == (409, responses[0].content)
    assert (await reserve(client, str(uuid.uuid4()), [("A", 2)])).status_code == 201


async def test_winner_of_the_last_unit_can_replay(client, load):
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])
    key = str(uuid.uuid4())
    first = await reserve(client, key, [("A", 1)])
    replayed = await reserve(client, key, [("A", 1)])
    assert (replayed.status_code, replayed.content) == (201, first.content)


# The tests below play "the other replica" by holding an uncommitted key row, so the
# request gets past the fast-path read and then has to wait on the unique index.

async def _request_behind_an_open_key(client, pool, holder, lines):
    key = str(uuid.uuid4())
    digest = idempotency.request_hash(cart(lines)["cart_id"], dict(lines), SHIP_TO)
    tx = holder.transaction()
    await tx.start()
    await idempotency.claim(holder, "reservations", key, digest)
    request = asyncio.create_task(reserve(client, key, lines))
    await wait_until_blocked_by(pool, holder)
    assert not request.done()
    return key, tx, request


async def test_duplicate_blocked_on_the_key_returns_the_winners_answer(client, pool, reseed):
    await reseed("worked-examples")
    async with pool.acquire() as holder:
        key, tx, request = await _request_behind_an_open_key(client, pool, holder, [("A", 1)])
        await idempotency.complete(holder, "reservations", key, 201, {"winner": "other"}, uuid.uuid4())
        await tx.commit()
        response = await request

    assert (response.status_code, response.json()) == (201, {"winner": "other"})
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 0
    assert await pool.fetchval("SELECT SUM(reserved) FROM stock_buckets") == 0


async def test_duplicate_blocked_on_the_key_takes_over_after_a_rollback(client, pool, reseed):
    await reseed("worked-examples")
    async with pool.acquire() as holder:
        _, tx, request = await _request_behind_an_open_key(client, pool, holder, [("A", 1)])
        await tx.rollback()
        response = await request

    assert response.status_code == 201
    assert await pool.fetchval("SELECT count(*) FROM reservations") == 1


async def test_409_never_overwrites_an_answer_that_landed_first(client, pool, load):
    """No stock, so the request goes straight to storing a 409, which finds the key taken."""
    await load(warehouses(1), skus("A"), [("A", "N1", 0, 1)])
    async with pool.acquire() as holder:
        key, tx, request = await _request_behind_an_open_key(client, pool, holder, [("A", 5)])
        await idempotency.complete(holder, "reservations", key, 201, {"winner": "other"}, uuid.uuid4())
        await tx.commit()
        response = await request

    assert (response.status_code, response.json()) == (201, {"winner": "other"})
    assert await bucket(pool, "A", "N1") == (1, 0, 0)
