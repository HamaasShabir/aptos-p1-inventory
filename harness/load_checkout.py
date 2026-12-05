"""Load: N shoppers through nginx, each one followed to a final answer.

Three kinds of shopper (exact proportions, ordered with the seed; every abandoned one
starts in the opening wave, ahead of the express/two_step bulk, see make_flows):
  express    70%  POST /checkout with the cart
  two_step   20%  POST /reservations, think 0-2 s, then POST /checkout {reservation_id}
                  with a second key
  abandoned  10%  POST /reservations and never check out; the hold must expire by itself

Behaves like a real client. Every request has its own Idempotency-Key. On a connection
error, a 502/503/504 or a 15 s timeout it sends the same body with the SAME key again
(at most 8 retries, exponential backoff with jitter), which is how a client survives a
replica being killed. A 202 is then followed with GET /orders/{id} until the order is final.

Writes harness/out/results.jsonl (one line per key, with its flow) and
harness/out/load_stats.json. Exits 1 if any request never got a proper final answer.

Run in the harness container, from the repo root (`make seed SCENARIO=flash` first):
    docker compose --profile harness run --rm harness python harness/load_checkout.py
        [--n 5000] [--concurrency 300] [--seed 42]
        [--two-step-pct 20] [--abandoned-pct 10] [--opening-others 2.0]
`--kill-report EPOCH` sends nothing: it reads the last run's results and says how many
requests were in flight at that moment, so a harness can prove a kill hit mid-run.
`--oos-report APP_LOG` sends nothing either: of the OUT_OF_STOCK answers the clients got,
it counts those the app logged as "all 5 attempts lost a race" (stock may have remained:
false OUT_OF_STOCK candidates), and adds that to load_stats.json.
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
TERMINAL = ("CONFIRMED", "PAYMENT_DECLINED", "PAYMENT_FAILED", "FAILED_REFUNDED", "MANUAL_REVIEW")
FLOWS = ("express", "two_step", "abandoned")
TWO_STEP_PCT = 20
ABANDONED_PCT = 10
MAX_THINK_S = 2.0  # a two_step shopper waits this long at most before checking out
# Express and two_step shoppers mixed into the opening wave, per abandoned shopper.
OPENING_OTHERS_PER_ABANDONED = 2.0
# The ways a request may properly end (HELD: a reservation was made). Anything else (an
# unexpected HTTP code, GAVE_UP, UNSETTLED) means a client was left without an answer.
ANSWERED = (*TERMINAL, "HELD", "OUT_OF_STOCK", "RESERVATION_EXPIRED")


def make_carts(rng: random.Random, count: int) -> list[dict]:
    """Cart bodies: 1-3 different SKUs, qty 1-2, ship-to near Bengaluru."""
    skus = [sku for sku, _price in datagen.flash(random.Random(0))[1]]  # the ids never vary
    carts = []
    for i in range(count):
        lines = [{"sku": sku, "qty": rng.randint(1, 2)} for sku in rng.sample(skus, rng.randint(1, 3))]
        lat, lon = datagen.random_point(rng)
        carts.append({"cart_id": f"load-{i}", "lines": lines, "ship_to": {"lat": lat, "lon": lon}})
    return carts


def make_flows(
    rng: random.Random, count: int, two_step_pct: int, abandoned_pct: int, opening_others: float
) -> list[tuple[str, float]]:
    """(flow, think seconds) in the order shoppers start, in exact proportions.

    Every abandoned shopper is in the opening wave, so it gets a hold while there is stock
    and its expiry clock starts early. The wave also holds `opening_others` express and
    two_step shoppers per abandoned one: with none, abandoned carts take nearly all of the
    flash stock and hardly any order is left to test. The bulk follows the wave.
    """
    two_step = round(count * two_step_pct / 100)
    abandoned = round(count * abandoned_pct / 100)
    others = ["express"] * (count - two_step - abandoned) + ["two_step"] * two_step
    rng.shuffle(others)
    joining = min(len(others), round(abandoned * opening_others))
    opening = ["abandoned"] * abandoned + others[:joining]
    rng.shuffle(opening)
    return [(flow, rng.uniform(0, MAX_THINK_S) if flow == "two_step" else 0.0) for flow in opening + others[joining:]]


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


def classify(path: str, code: int, body: dict) -> str:
    """The answer to a POST as one word."""
    if code == 201:
        return "HELD" if path == "/reservations" else "CONFIRMED"
    if code == 402:
        return body["status"]  # PAYMENT_DECLINED or PAYMENT_FAILED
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


async def request(
    client: httpx.AsyncClient, shopper: int, flow: str, path: str, key: str, body: dict
) -> dict:
    """One POST, retried until a replica answers: the results.jsonl line for its key."""
    sent_at, started = time.time(), time.monotonic()
    response, causes = await send(client, path, key, body)
    record = {
        "shopper": shopper, "flow": flow, "path": path, "key": key, "body": body,
        "attempts": len(causes) + (response is not None), "retry_causes": causes,
        "first_status": None, "first_body": None, "final_status": "GAVE_UP",
        "order_id": None, "reservation_id": body.get("reservation_id"),
        "latency_ms": round((time.monotonic() - started) * 1000, 1),
        "sent_at": sent_at, "answered_at": time.time(),
    }
    if response is None:
        return record
    try:
        answer = response.json()
    except ValueError:
        answer = {}
    record |= {
        "first_status": response.status_code, "first_body": response.text,
        "final_status": classify(path, response.status_code, answer),
        "order_id": answer.get("order_id"),
        "reservation_id": answer.get("reservation_id", record["reservation_id"]),
    }
    return record


async def shop(
    client: httpx.AsyncClient, slots: asyncio.Semaphore, shopper: int, flow: str, think_s: float,
    key: str, cart: dict,
) -> list[dict]:
    """One shopper from first send to final state. Returns one record per key used."""
    # `concurrency` limits shoppers in progress, think time included (queueing again after
    # thinking would put the checkout behind every shopper not yet started). Not polling.
    async with slots:
        if flow == "express":
            records = [await request(client, shopper, flow, "/checkout", key, cart)]
        else:
            records = [await request(client, shopper, flow, "/reservations", f"{key}-reserve", cart)]
            if flow == "two_step" and records[0]["final_status"] == "HELD":
                await asyncio.sleep(think_s)
                body = {"reservation_id": records[0]["reservation_id"]}
                records.append(await request(client, shopper, flow, "/checkout", key, body))
    if records[-1]["final_status"] == "PENDING":
        records[-1]["final_status"] = await follow_order(client, records[-1]["order_id"])
    return records


def percentiles(values: list[float]) -> dict:
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    return {"p50": cuts[49], "p95": cuts[94], "p99": cuts[98], "max": max(values)}


def outcomes_by_flow(records: list[dict]) -> dict[str, dict[str, int]]:
    """{flow: {how the shopper ended: count}}. A shopper ends as their last request did."""
    last = {record["shopper"]: record for record in records}  # records are in sending order
    counts = {flow: Counter() for flow in FLOWS}
    for record in last.values():
        counts[record["flow"]][record["final_status"]] += 1
    return {flow: dict(counter) for flow, counter in counts.items()}


def summarise(records: list[dict], started_at: float, total_s: float) -> dict:
    answering_s = max(r["answered_at"] for r in records) - started_at
    causes = Counter(cause for r in records for cause in r["retry_causes"])
    shoppers = len({r["shopper"] for r in records})
    return {
        "shoppers": shoppers,
        "requests": len(records),
        "by_flow": outcomes_by_flow(records),
        "first_answer_202": sum(r["first_status"] == 202 for r in records),
        "answering_s": round(answering_s, 1),
        "total_s": round(total_s, 1),
        "shoppers_per_s": round(shoppers / answering_s, 1),
        "latency_ms": percentiles([r["latency_ms"] for r in records]),
        "client_retries": sum(causes.values()),
        "keys_retried": sum(bool(r["retry_causes"]) for r in records),
        "retry_causes": dict(causes),
        "unanswered": sum(r["final_status"] not in ANSWERED for r in records),
        "abandoned_all_sent_s": round(
            max((r["sent_at"] for r in records if r["flow"] == "abandoned"), default=started_at) - started_at, 1
        ),
        "started_at": started_at,
    }


def flow_table(by_flow: dict[str, dict[str, int]]) -> list[str]:
    statuses = sorted({status for counts in by_flow.values() for status in counts})
    header = f"{'how the shopper ended':<24}" + "".join(f"{flow:>11}" for flow in FLOWS) + f"{'total':>8}"
    rows = [
        (status, [by_flow[flow].get(status, 0) for flow in FLOWS]) for status in statuses
    ]
    rows.append(("all shoppers", [sum(by_flow[flow].values()) for flow in FLOWS]))
    return [header] + [
        f"{name:<24}" + "".join(f"{n:>11}" for n in counts) + f"{sum(counts):>8}" for name, counts in rows
    ]


def report(stats: dict) -> str:
    latency = stats["latency_ms"]
    lines = flow_table(stats["by_flow"]) + [
        "(HELD = reserved and then abandoned)",
        f"abandoned shoppers sent  : all within the first {stats['abandoned_all_sent_s']} s",
        f"shoppers / requests      : {stats['shoppers']} / {stats['requests']}",
        f"first answers complete   : {stats['answering_s']} s ({stats['shoppers_per_s']} shoppers/s)",
        f"load total duration      : {stats['total_s']} s (until every order was final)",
        "latency ms per request (send to first answer, retries included): "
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
    rng = random.Random(args.seed)
    carts = make_carts(rng, args.n)
    flows = make_flows(rng, args.n, args.two_step_pct, args.abandoned_pct, args.opening_others)
    run = uuid.uuid4().hex[:8]  # new keys every run, so a second run is not a replay of the first
    slots = asyncio.Semaphore(args.concurrency)
    clients = make_clients(args.base_url, args.concurrency)
    OUT_DIR.mkdir(exist_ok=True)
    records = []
    try:
        with RESULTS_FILE.open("w") as out:
            # Tasks, not bare coroutines: they queue for a slot in this order (as_completed
            # alone would start coroutines in an arbitrary one).
            tasks = [
                asyncio.create_task(
                    shop(clients[i % len(clients)], slots, i, flow, think_s, f"load-{run}-{i}", cart)
                )
                for i, (cart, (flow, think_s)) in enumerate(zip(carts, flows))
            ]
            for finished in asyncio.as_completed(tasks):
                for record in await finished:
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
    """True if requests were in flight when the kill happened."""
    records = read_results()
    in_flight = sum(r["sent_at"] <= kill_epoch < r["answered_at"] for r in records)
    waiting = sum(kill_epoch < r["answered_at"] for r in records)
    mid_run = in_flight > 0
    print(f"SUMMARY midrun {'PASS' if mid_run else 'FAIL'} at the kill {in_flight} requests in flight,"
          f" {waiting} of {len(records)} still to be answered")
    return mid_run


# The app logs a lost-races OUT_OF_STOCK under the endpoint's idempotency scope; an
# express checkout reserves under "checkout:reserve" with the client's checkout key.
PATH_OF_SCOPE = {"reservations": "/reservations", "checkout:reserve": "/checkout"}


def oos_report(app_log: Path) -> bool:
    """Information, never a failure: how many OUT_OF_STOCK answers may have been false."""
    answered = {(r["path"], r["key"]) for r in read_results() if r["final_status"] == "OUT_OF_STOCK"}
    lost = set()
    for line in app_log.read_text().splitlines():
        if '"out_of_stock_after_lost_races"' in line:
            event = json.loads(line)
            lost.add((PATH_OF_SCOPE.get(event["endpoint"]), event["key"]))
    candidates = len(answered & lost)
    print(f"false-OOS candidates     : {candidates} of {len(answered)} OUT_OF_STOCK answers"
          " (all 5 attempts lost a race; stock may have remained)")
    stats = json.loads(STATS_FILE.read_text())
    stats["false_oos_candidates"] = candidates
    STATS_FILE.write_text(json.dumps(stats, indent=2) + "\n")
    print(f"SUMMARY oos INFO false-OOS candidates: {candidates} of {len(answered)} OUT_OF_STOCK answers")
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--n", type=int, default=5000, help="number of shoppers")
    parser.add_argument("--two-step-pct", type=int, default=TWO_STEP_PCT)
    parser.add_argument("--abandoned-pct", type=int, default=ABANDONED_PCT)
    parser.add_argument("--opening-others", type=float, default=OPENING_OTHERS_PER_ABANDONED,
                        help="express/two_step shoppers per abandoned one in the opening wave (0: abandoned only)")
    parser.add_argument("--concurrency", type=int, default=300)
    parser.add_argument("--seed", type=int, default=datagen.DEFAULT_SEED)
    parser.add_argument("--base-url", default=datagen.DEFAULT_BASE_URL)
    parser.add_argument("--kill-report", type=float, metavar="EPOCH")
    parser.add_argument("--oos-report", type=Path, metavar="APP_LOG")
    args = parser.parse_args()
    if args.kill_report is not None:
        sys.exit(0 if kill_report(args.kill_report) else 1)
    if args.oos_report is not None:
        sys.exit(0 if oos_report(args.oos_report) else 1)

    express_pct = 100 - args.two_step_pct - args.abandoned_pct
    if min(express_pct, args.two_step_pct, args.abandoned_pct) < 0:
        parser.error("--two-step-pct and --abandoned-pct must be at least 0 and add up to at most 100")
    print(f"load: {args.n} shoppers ({express_pct}% express, {args.two_step_pct}% two_step,"
          f" {args.abandoned_pct}% abandoned), concurrency {args.concurrency}, seed {args.seed}", flush=True)
    started_at, started = time.time(), time.monotonic()
    records = asyncio.run(run_load(args))
    stats = summarise(records, started_at, time.monotonic() - started)
    STATS_FILE.write_text(json.dumps(stats, indent=2) + "\n")
    print(report(stats))
    ok = stats["unanswered"] == 0
    print(f"SUMMARY load {'PASS' if ok else 'FAIL'} load took {stats['total_s']} s, abandoned shoppers all sent"
          f" within {stats['abandoned_all_sent_s']} s; {stats['unanswered']} of {len(records)}"
          " requests left without a proper final answer")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
