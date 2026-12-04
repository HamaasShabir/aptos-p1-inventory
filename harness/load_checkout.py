"""Load: N express checkouts through nginx, each one followed to a final answer.

Behaves like a real client. Every checkout has its own Idempotency-Key. On a connection
error, a 502/503/504 or a 15 s timeout it sends the same body with the SAME key again
(at most 8 retries, exponential backoff with jitter), which is how a client survives a
replica being killed. A 202 is then followed with GET /orders/{id} until the order is final.

Writes harness/out/results.jsonl (one line per key) and harness/out/load_stats.json.
Exits 1 if any checkout never got a proper final answer.

Run from the repo root (`make seed SCENARIO=flash` first):
    python -m harness.load_checkout [--n 5000] [--concurrency 300] [--seed 42]
`--kill-report EPOCH` sends nothing: it reads the last run's results and says how many
checkouts were in flight at that moment, so a harness can prove a kill hit mid-run.
"""
import argparse
import asyncio
import json
import random
import statistics
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import httpx

from harness import datagen

OUT_DIR = Path(__file__).resolve().parent / "out"
RESULTS_FILE = OUT_DIR / "results.jsonl"
STATS_FILE = OUT_DIR / "load_stats.json"
DEFAULT_BASE_URL = "http://127.0.0.1:8080"

REQUEST_TIMEOUT_S = 15
MAX_RETRIES = 8
BACKOFF_BASE_S = 0.2
BACKOFF_CAP_S = 5.0
RETRY_CODES = (502, 503, 504)  # nginx could not get an answer from a replica
# One httpx pool holding hundreds of connections spends so long managing itself that the
# load generator, not the service, sets the latency. So the load is spread over several.
CONNECTIONS_PER_CLIENT = 20
POLL_INTERVAL_S = 0.5
POLL_LIMIT_S = 360
TERMINAL = ("CONFIRMED", "PAYMENT_DECLINED", "FAILED_REFUNDED", "MANUAL_REVIEW")
# The ways an express checkout may properly end. Anything else (an unexpected HTTP code,
# GAVE_UP, UNSETTLED) means a client was left without an answer.
ANSWERED = (*TERMINAL, "OUT_OF_STOCK", "RESERVATION_EXPIRED")


def make_carts(rng: random.Random, count: int) -> list[dict]:
    """Express checkout bodies: 1-3 different SKUs, qty 1-2, ship-to near Bengaluru."""
    skus = [sku for sku, _price in datagen.flash(random.Random(0))[1]]  # the ids never vary
    carts = []
    for i in range(count):
        lines = [{"sku": sku, "qty": rng.randint(1, 2)} for sku in rng.sample(skus, rng.randint(1, 3))]
        lat, lon = datagen.random_point(rng)
        carts.append({"cart_id": f"load-{i}", "lines": lines, "ship_to": {"lat": lat, "lon": lon}})
    return carts


async def send(client: httpx.AsyncClient, path: str, key: str, body: dict):
    """POST until a replica answers. Returns (response or None if we gave up, retry causes)."""
    causes = []
    while True:
        try:
            response = await client.post(path, json=body, headers={"Idempotency-Key": key})
            if response.status_code not in RETRY_CODES:
                return response, causes
            cause = f"http_{response.status_code}"
        except httpx.TimeoutException:
            cause = "timeout"
        except httpx.TransportError:
            cause = "connection"
        if len(causes) == MAX_RETRIES:
            return None, causes + [cause]
        causes.append(cause)
        delay = min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2 ** (len(causes) - 1))
        await asyncio.sleep(delay * random.uniform(0.5, 1.0))


def classify(code: int, body: dict) -> str:
    """The checkout's outcome as one word."""
    if code == 201:
        return "CONFIRMED"
    if code == 402:
        return "PAYMENT_DECLINED"
    if code == 202:
        return "PENDING"
    if code == 409 and "code" in body:
        return body["code"]  # OUT_OF_STOCK, RESERVATION_EXPIRED, FAILED_REFUNDED, ...
    return f"HTTP_{code}"


async def follow_order(client: httpx.AsyncClient, order_id: str) -> str:
    """Poll GET /orders/{id} until the order is terminal. Errors while polling are ignored."""
    deadline = time.monotonic() + POLL_LIMIT_S
    while time.monotonic() < deadline:
        await asyncio.sleep(POLL_INTERVAL_S)
        try:
            response = await client.get(f"/orders/{order_id}")
        except httpx.TransportError:
            continue
        if response.status_code == 200 and response.json()["status"] in TERMINAL:
            return response.json()["status"]
    return "UNSETTLED"


async def run_one(client: httpx.AsyncClient, slots: asyncio.Semaphore, key: str, cart: dict) -> dict:
    """One checkout from first send to final state."""
    async with slots:  # `concurrency` limits checkouts in flight, not order polling
        sent_at, started = time.time(), time.monotonic()
        response, causes = await send(client, "/checkout", key, cart)
        answered_at, latency_ms = time.time(), (time.monotonic() - started) * 1000
    record = {
        "key": key, "cart": cart, "attempts": len(causes) + (response is not None),
        "retry_causes": causes, "first_status": None, "first_body": None,
        "final_status": "GAVE_UP", "order_id": None,
        "latency_ms": round(latency_ms, 1), "sent_at": sent_at, "answered_at": answered_at,
    }
    if response is None:
        return record
    try:
        body = response.json()
    except ValueError:
        body = {}
    record |= {"first_status": response.status_code, "first_body": response.text,
               "order_id": body.get("order_id"), "final_status": classify(response.status_code, body)}
    if record["final_status"] == "PENDING":
        record["final_status"] = await follow_order(client, record["order_id"])
    return record


def percentiles(values: list[float]) -> dict:
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"p50": cuts[49], "p95": cuts[94], "p99": cuts[98], "max": max(values)}


def summarise(records: list[dict], started_at: float, total_s: float) -> dict:
    answering_s = max(r["answered_at"] for r in records) - started_at
    causes = Counter(cause for r in records for cause in r["retry_causes"])
    return {
        "checkouts": len(records),
        "final_status": dict(sorted(Counter(r["final_status"] for r in records).items())),
        "first_answer_202": sum(r["first_status"] == 202 for r in records),
        "answering_s": round(answering_s, 1),
        "total_s": round(total_s, 1),
        "throughput_per_s": round(len(records) / answering_s, 1),
        "latency_ms": percentiles([r["latency_ms"] for r in records]),
        "client_retries": sum(causes.values()),
        "keys_retried": sum(bool(r["retry_causes"]) for r in records),
        "retry_causes": dict(causes),
        "unanswered": sum(r["final_status"] not in ANSWERED for r in records),
        "started_at": started_at,
    }


def report(stats: dict) -> str:
    latency = stats["latency_ms"]
    lines = ["final status              count"]
    lines += [f"{status:<24}{count:>7}" for status, count in stats["final_status"].items()]
    lines += [
        f"checkouts                : {stats['checkouts']}",
        f"first answers complete   : {stats['answering_s']} s ({stats['throughput_per_s']} checkouts/s)",
        f"all orders final         : {stats['total_s']} s",
        "latency ms (first send to first answer, retries included): "
        f"p50 {latency['p50']:.0f}  p95 {latency['p95']:.0f}  p99 {latency['p99']:.0f}  max {latency['max']:.0f}",
        f"client retries           : {stats['client_retries']} on {stats['keys_retried']} keys"
        f" {stats['retry_causes'] or ''}",
        f"202 answers followed up  : {stats['first_answer_202']}",
    ]
    return "\n".join(lines)


def make_clients(base_url: str, concurrency: int) -> list[httpx.AsyncClient]:
    """Enough small pools for `concurrency` checkouts, each with room for polling too."""
    limits = httpx.Limits(
        max_connections=2 * CONNECTIONS_PER_CLIENT, max_keepalive_connections=CONNECTIONS_PER_CLIENT
    )
    count = -(-concurrency // CONNECTIONS_PER_CLIENT)  # rounded up
    return [httpx.AsyncClient(base_url=base_url, timeout=REQUEST_TIMEOUT_S, limits=limits) for _ in range(count)]


async def run_load(args) -> list[dict]:
    carts = make_carts(random.Random(args.seed), args.n)
    run = uuid.uuid4().hex[:8]  # new keys every run, so a second run is not a replay of the first
    keys = [f"load-{run}-{i}" for i in range(args.n)]
    slots = asyncio.Semaphore(args.concurrency)
    clients = make_clients(args.base_url, args.concurrency)
    OUT_DIR.mkdir(exist_ok=True)
    records = []
    try:
        with RESULTS_FILE.open("w") as out:
            tasks = [
                run_one(clients[i % len(clients)], slots, key, cart)
                for i, (key, cart) in enumerate(zip(keys, carts))
            ]
            for finished in asyncio.as_completed(tasks):
                record = await finished
                records.append(record)
                out.write(json.dumps(record) + "\n")
                out.flush()
    finally:
        for client in clients:
            await client.aclose()
    return records


def read_results(path: Path = RESULTS_FILE) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def kill_report(kill_epoch: float) -> bool:
    """True if checkouts were in flight when the kill happened."""
    records = read_results()
    in_flight = sum(r["sent_at"] <= kill_epoch < r["answered_at"] for r in records)
    waiting = sum(kill_epoch < r["answered_at"] for r in records)
    mid_run = in_flight > 0
    print(f"SUMMARY midrun {'PASS' if mid_run else 'FAIL'} at the kill {in_flight} checkouts in flight,"
          f" {waiting} of {len(records)} still to be answered")
    return mid_run


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--n", type=int, default=5000, help="number of checkouts")
    parser.add_argument("--concurrency", type=int, default=300)
    parser.add_argument("--seed", type=int, default=datagen.DEFAULT_SEED)
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--kill-report", type=float, metavar="EPOCH")
    args = parser.parse_args()
    if args.kill_report is not None:
        sys.exit(0 if kill_report(args.kill_report) else 1)

    print(f"load: {args.n} express checkouts, concurrency {args.concurrency}, seed {args.seed}", flush=True)
    started_at, started = time.time(), time.monotonic()
    records = asyncio.run(run_load(args))
    stats = summarise(records, started_at, time.monotonic() - started)
    STATS_FILE.write_text(json.dumps(stats, indent=2) + "\n")
    print(report(stats))
    ok = stats["unanswered"] == 0
    print(f"SUMMARY load {'PASS' if ok else 'FAIL'} {stats['unanswered']} of {len(records)}"
          " checkouts left without a proper final answer")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
