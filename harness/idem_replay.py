"""Replay idempotency keys from the last load run: nothing new happens, the answers repeat.

Picks 500 random answered keys from harness/out/results.jsonl and sends each original
body again with the same key. Passes only if
  - no order, reservation, shipment or sold unit is added by the replays;
  - a checkout that created no order (OUT_OF_STOCK, ...) replays byte for byte;
  - a checkout that created an order replays the same order_id, with the status code of
    the order's FINAL state (a request that first got 202 may now get 201 or 402);
  - the database holds exactly the orders the load's clients were told about, so no
    retry during the run ever made a second order;
  - POST /reservations replays byte for byte too. The load only sends checkouts, so this
    makes a few reservations of its own first (they expire by themselves).

Run from the repo root, after the load, when the system is quiet: python -m harness.idem_replay
"""
import argparse
import asyncio
import random
import sys
import uuid
from collections import Counter
from pathlib import Path

import asyncpg
import httpx

from harness import datagen, load_checkout

PROBE_RESERVATIONS = 50
CODE_OF_FINAL_STATE = {"CONFIRMED": 201, "PAYMENT_DECLINED": 402, "FAILED_REFUNDED": 409, "MANUAL_REVIEW": 202}

COUNTS_SQL = """
    SELECT (SELECT count(*) FROM orders) AS orders,
           (SELECT count(*) FROM reservations) AS reservations,
           (SELECT count(*) FROM shipments) AS shipments,
           (SELECT COALESCE(SUM(sold), 0) FROM stock_buckets) AS sold_units
"""


async def post_all(client: httpx.AsyncClient, path: str, requests: list, concurrency: int) -> list:
    """[(key, body)] -> responses in the same order (None where no replica ever answered)."""
    slots = asyncio.Semaphore(concurrency)

    async def one(key: str, body: dict):
        async with slots:
            response, _causes = await load_checkout.send(client, path, key, body)
            return response

    return await asyncio.gather(*(one(key, body) for key, body in requests))


async def make_probes(client: httpx.AsyncClient, rng: random.Random, concurrency: int):
    """Fresh POST /reservations calls, to have originals to compare replays with."""
    carts = load_checkout.make_carts(rng, PROBE_RESERVATIONS)
    requests = [(f"probe-{uuid.uuid4()}", cart) for cart in carts]
    return requests, await post_all(client, "/reservations", requests, concurrency)


def checkout_problem(record: dict, response, final_state: str | None) -> str | None:
    """None if this replay is what the original request must get."""
    if response is None:
        return "no replica answered"
    if record["order_id"] is None:
        if (response.status_code, response.text) != (record["first_status"], record["first_body"]):
            return f"first {record['first_status']} {record['first_body']}, now {response.status_code} {response.text}"
        return None
    order_id = response.json().get("order_id")
    if order_id != record["order_id"]:
        return f"order_id {record['order_id']} became {order_id}"
    expected = CODE_OF_FINAL_STATE.get(final_state)
    if response.status_code != expected:
        return f"order is {final_state}, expected {expected}, got {response.status_code} {response.text}"
    return None


def probe_problem(original, replay) -> str | None:
    if original is None or replay is None:
        return "no replica answered"
    if original.status_code not in (201, 409):
        return f"unexpected first answer {original.status_code} {original.text}"
    if (replay.status_code, replay.content) != (original.status_code, original.content):
        return f"first {original.status_code} {original.text}, now {replay.status_code} {replay.text}"
    return None


async def run(args) -> bool:
    rng = random.Random(args.seed)
    records = load_checkout.read_results(args.results)
    answered = [r for r in records if r["final_status"] in load_checkout.ANSWERED]
    sample = rng.sample(answered, min(args.count, len(answered)))
    conn = await asyncpg.connect(args.db_url)
    try:
        async with httpx.AsyncClient(base_url=args.base_url, timeout=load_checkout.REQUEST_TIMEOUT_S) as client:
            probes, originals = await make_probes(client, rng, args.concurrency)
            before = dict(await conn.fetchrow(COUNTS_SQL))
            replays = await post_all(client, "/checkout", [(r["key"], r["cart"]) for r in sample], args.concurrency)
            probe_replays = await post_all(client, "/reservations", probes, args.concurrency)
            after = dict(await conn.fetchrow(COUNTS_SQL))
        orders = {str(row["id"]): row["status"] for row in await conn.fetch("SELECT id, status FROM orders")}
    finally:
        await conn.close()

    problems = [
        f"{record['key']}: {problem}"
        for record, response in zip(sample, replays)
        if (problem := checkout_problem(record, response, orders.get(record["order_id"])))
    ]
    problems += [
        f"{key}: {problem}"
        for (key, _cart), original, replay in zip(probes, originals, probe_replays)
        if (problem := probe_problem(original, replay))
    ]
    if before != after:
        problems.append(f"replays changed the data: {before} -> {after}")
    told = [r["order_id"] for r in records if r["order_id"] is not None]
    if len(told) != len(set(told)) or set(told) != set(orders):
        problems.append(
            f"load clients were told of {len(set(told))} orders ({len(told)} answers),"
            f" the database holds {len(orders)}"
        )
    if len(sample) < args.count:
        problems.append(f"only {len(sample)} answered keys to replay, wanted {args.count}")

    with_order = [r for r in sample if r["order_id"] is not None]
    probe_codes = Counter(r.status_code for r in originals if r is not None)
    print(f"replayed {len(sample)} checkout keys: {dict(Counter(r['final_status'] for r in sample))}")
    print(f"before replays: {before}")
    print(f"after replays : {after}")
    for line in problems[:20]:
        print(line)
    detail = (
        f"{len(sample)} checkout keys replayed ({len(with_order)} with an order,"
        f" {sum(r['first_status'] == 202 for r in with_order)} of those first answered 202;"
        f" {len(sample) - len(with_order)} without, compared byte for byte),"
        f" {len(probes)} reservation replays byte-identical check {dict(probe_codes)};"
        f" new orders {after['orders'] - before['orders']}; {len(orders)} orders for {len(set(told))}"
        f" order ids told to clients; problems {len(problems)}"
    )
    print(f"SUMMARY dod3 {'FAIL' if problems else 'PASS'} {detail}")
    return not problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", type=Path, default=load_checkout.RESULTS_FILE)
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=datagen.DEFAULT_SEED)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--base-url", default=load_checkout.DEFAULT_BASE_URL)
    parser.add_argument("--db-url", default=datagen.DEFAULT_DB_URL)
    args = parser.parse_args()
    sys.exit(0 if asyncio.run(run(args)) else 1)


if __name__ == "__main__":
    main()
