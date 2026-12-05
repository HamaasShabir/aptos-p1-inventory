"""Replay idempotency keys from the last load run: nothing new happens, the answers repeat.

From harness/out/results.jsonl it picks, at random, 500 express checkout keys, 100
two-step checkout keys and 200 reservation keys (two-step and abandoned shoppers), or all
there are where the load made fewer, and sends each original request again with the same
key. Passes only if
  - no order, reservation, shipment or sold unit is added by the replays;
  - a request that created no order (every POST /reservations, a checkout that was
    refused) replays byte for byte, even when its reservation has expired since;
  - a checkout that created an order replays the same order_id, with the status code of
    the order's FINAL state (a request that first got 202 may now get 201 or 402);
  - the database holds exactly the orders the load's clients were told about, so no
    retry during the run ever made a second order.

Run after the load, when the system is quiet, from the repo root:
    docker compose --profile harness run --rm harness python harness/idem_replay.py
"""
import argparse
import asyncio
import random
import sys
from collections import Counter
from pathlib import Path

import asyncpg
import httpx

from harness import datagen, load_checkout

CODE_OF_FINAL_STATE = {
    "CONFIRMED": 201, "PAYMENT_DECLINED": 402, "PAYMENT_FAILED": 402, "FAILED_REFUNDED": 409, "MANUAL_REVIEW": 202,
}

COUNTS_SQL = """
    SELECT (SELECT count(*) FROM orders) AS orders,
           (SELECT count(*) FROM reservations) AS reservations,
           (SELECT count(*) FROM shipments) AS shipments,
           (SELECT COALESCE(SUM(sold), 0) FROM stock_buckets) AS sold_units
"""


async def post_all(client: httpx.AsyncClient, records: list[dict], concurrency: int) -> list:
    """Send each record's request again. Responses in the same order (None: never answered)."""
    slots = asyncio.Semaphore(concurrency)

    async def one(record: dict):
        async with slots:
            response, _causes = await load_checkout.send(client, record["path"], record["key"], record["body"])
            return response

    return await asyncio.gather(*(one(record) for record in records))


def replay_problem(record: dict, response, final_state: str | None) -> str | None:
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


def pick_samples(args, rng: random.Random, records: list[dict]) -> dict[str, list[dict]]:
    answered = [r for r in records if r["final_status"] in load_checkout.ANSWERED]
    pools = {
        "express checkout": ([r for r in answered if r["flow"] == "express"], args.count),
        "two-step checkout": (
            [r for r in answered if r["flow"] == "two_step" and r["path"] == "/checkout"], args.two_step_count,
        ),
        "reservation": ([r for r in answered if r["path"] == "/reservations"], args.reservation_count),
    }
    return {name: rng.sample(lines, min(count, len(lines))) for name, (lines, count) in pools.items()}


async def run(args) -> bool:
    rng = random.Random(args.seed)
    records = load_checkout.read_results(args.results)
    samples = pick_samples(args, rng, records)
    sample = [record for lines in samples.values() for record in lines]
    conn = await asyncpg.connect(args.db_url)
    try:
        async with httpx.AsyncClient(base_url=args.base_url, timeout=load_checkout.REQUEST_TIMEOUT_S) as client:
            before = dict(await conn.fetchrow(COUNTS_SQL))
            replays = await post_all(client, sample, args.concurrency)
            after = dict(await conn.fetchrow(COUNTS_SQL))
        orders = {str(row["id"]): row["status"] for row in await conn.fetch("SELECT id, status FROM orders")}
    finally:
        await conn.close()

    problems = [
        f"{record['key']}: {problem}"
        for record, response in zip(sample, replays)
        if (problem := replay_problem(record, response, orders.get(record["order_id"])))
    ]
    if before != after:
        problems.append(f"replays changed the data: {before} -> {after}")
    told = [r["order_id"] for r in records if r["order_id"] is not None]
    if len(told) != len(set(told)) or set(told) != set(orders):
        problems.append(
            f"load clients were told of {len(set(told))} orders ({len(told)} answers),"
            f" the database holds {len(orders)}"
        )
    if len(samples["express checkout"]) < args.count:
        problems.append(f"only {len(samples['express checkout'])} express keys to replay, wanted {args.count}")
    problems += [f"the load left no {name} key to replay" for name, lines in samples.items() if not lines]

    checkouts = samples["express checkout"] + samples["two-step checkout"]
    with_order = [r for r in checkouts if r["order_id"] is not None]
    reservation_codes = dict(sorted(Counter(r["first_status"] for r in samples["reservation"]).items()))
    for name, lines in samples.items():
        print(f"replayed {len(lines)} {name} keys: {dict(Counter(r['final_status'] for r in lines))}")
    print(f"before replays: {before}")
    print(f"after replays : {after}")
    for line in problems[:20]:
        print(line)
    detail = (
        f"{len(samples['express checkout'])} express + {len(samples['two-step checkout'])} two-step checkout keys"
        f" replayed ({len(with_order)} with an order, {sum(r['first_status'] == 202 for r in with_order)}"
        f" of those first answered 202; {len(checkouts) - len(with_order)} without, byte for byte)"
        f" and {len(samples['reservation'])} reservation keys byte for byte {reservation_codes};"
        f" new orders {after['orders'] - before['orders']}; {len(orders)} orders for {len(set(told))}"
        f" order ids told to clients; problems {len(problems)}"
    )
    print(f"SUMMARY dod3 {'FAIL' if problems else 'PASS'} {detail}")
    return not problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", type=Path, default=load_checkout.RESULTS_FILE)
    parser.add_argument("--count", type=int, default=500, help="express checkout keys")
    parser.add_argument("--two-step-count", type=int, default=100)
    parser.add_argument("--reservation-count", type=int, default=200)
    parser.add_argument("--seed", type=int, default=datagen.DEFAULT_SEED)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--base-url", default=datagen.DEFAULT_BASE_URL)
    parser.add_argument("--db-url", default=datagen.DEFAULT_DB_URL)
    args = parser.parse_args()
    sys.exit(0 if asyncio.run(run(args)) else 1)


if __name__ == "__main__":
    main()
