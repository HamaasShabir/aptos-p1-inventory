"""Hot-SKU benchmark: one SKU at one node (5,000 units), shard_count 1 vs 8.

HTTP runs: 2,000 POST /reservations (qty 1, all sent at once) through nginx to both
replicas. Runs alternate 1, 8, 1, 8, 1, 8 shards so slow drift hits both sides alike, and
the hot-sku scenario is reseeded (and the PSP reset) before every run. Each run starts
with 100 unmeasured warm-up requests.

The benchmark runs in the harness container, on the compose network, not on the host:
through Docker Desktop's port forwarding, ~2,000 fresh connections per run broke the
forwarder after about five runs (and once took Docker Desktop down), and reused
connections capped even GET /health at ~490/s. Inside the network neither happens. The
HTTP requests come from a separate sender process in the same container (`--burst` mode
below), so measuring never competes with sending for one event loop. The sender opens
fresh client pools, warms up, prints READY and waits; this process takes its "before"
readings, then says go, so the sender's start-up is outside the measured window.

Direct runs (diagnostic, same alternation): the same 2,000 reserves made by calling
app.domain.reservations.create in this process on a 40-connection pool (= 2 replicas x
DB_POOL_SIZE 20), with no HTTP, nginx or FastAPI. Comparing the two shows how much of the
row-lock gain the app tier lets through.

Measured per run: reservations/s (first send to last answer), the DB-side rate (span of
the transactions' start times), p50/p95/p99, sessions waiting on a lock in
pg_stat_activity (sampled every 50 ms), how each multi-shard reserve ended (probe hit /
targeted wait / full fallback / short, from GET /admin/shard-stats on each replica), CPU
of app1, app2 and postgres (cgroup cpu.stat, 100% = one core) and of this client.

After every run the invariant checker runs on the data. Writes harness/out/hot_sku.md.
Exits 1 on an error answer (anything but 201/409), on 409s above 1% of a run's requests,
or on any invariant failure. A small gain is reported, never a failure.

Run it with `make hot-sku-bench` (needs a running stack): the host has to pass in the
container ids (--container) and the replicas' pool size (--replica-pool-size).
"""
import argparse
import asyncio
import json
import statistics
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import asyncpg
import httpx

from app.domain import inventory, reservations
from harness import datagen, invariant_checker

OUT_FILE = Path(__file__).resolve().parent / "out" / "hot_sku.md"
CGROUP_ROOT = Path("/sys/fs/cgroup")  # the whole Docker host's tree: compose `cgroup: host`
REPLICAS = ("app1", "app2")

SKU, NODE = "HOT", "WH1"
REQUESTS = 2000
WARMUP = 100
SHARD_ORDER = (1, 8, 1, 8, 1, 8)
CONNECTIONS_PER_CLIENT = 20  # several small httpx pools: one huge pool stalls its own loop
DIRECT_POOL_SIZE = 40
LOCK_SAMPLE_S = 0.05
MAX_409_SHARE = 0.01
REQUEST_TIMEOUT_S = 60
PATHS = ("probe_hit", "targeted_wait_hit", "full_fallback_hit", "short")
SERVICES = ("app1", "app2", "postgres")


def body(cart_id: str) -> dict:
    lat, lon = datagen.SHIP_TO
    return {"cart_id": cart_id, "lines": [{"sku": SKU, "qty": 1}], "ship_to": {"lat": lat, "lon": lon}}


# ---------------------------------------------------------------- measuring

def cpu_stat_files(containers: list[str]) -> dict[str, Path | None]:
    """From "service=container_id" arguments: each service's cgroup cpu.stat. The directory
    name holds the id (docker/<id>, or docker-<id>.scope under systemd).

    CPU is context, not a result: a service whose file cannot be found (another cgroup
    layout, cgroup v1, no id given) gets None and its CPU is reported as n/a.
    """
    ids = dict(entry.split("=", 1) for entry in containers)
    files = {}
    for service in SERVICES:
        try:
            found = list(CGROUP_ROOT.rglob(f"*{ids[service]}*/cpu.stat")) if ids.get(service) else []
        except OSError:
            found = []
        files[service] = found[0] if len(found) == 1 else None
        if files[service] is None:
            print(f"note: no cpu.stat for {service} (id {ids.get(service)!r}); its CPU is reported as n/a",
                  flush=True)
    return files


def cpu_usec(cpu_stat: Path | None) -> int | None:
    """CPU time a container has used since it started (cgroup v2), or None if unknown."""
    if cpu_stat is None:
        return None
    try:
        text = cpu_stat.read_text()
    except OSError:
        return None
    for line in text.splitlines():
        name, _, value = line.partition(" ")
        if name == "usage_usec":
            return int(value)
    return None  # cgroup v1 has no usage_usec


def cpu_share(before: int | None, after: int | None, wall: float) -> float | None:
    """CPU over the run, 100 = one core; None if either reading is missing."""
    if before is None or after is None:
        return None
    return (after - before) / 1e6 / wall * 100


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.0f}%"


async def replica_paths(service: str) -> dict:
    """Asked of the replica itself: through nginx we could not choose which one answers."""
    async with httpx.AsyncClient(timeout=5) as client:
        response = await client.get(f"http://{service}:8000/admin/shard-stats")
        response.raise_for_status()
        return response.json()


async def all_paths(direct: bool) -> dict:
    if direct:
        return dict(inventory.SHARD_PATHS)
    stats = [await replica_paths(service) for service in REPLICAS]
    return {path: sum(s[path] for s in stats) for path in PATHS}


async def sample_lock_waits(db_url: str, stop: asyncio.Event) -> list[int]:
    conn = await asyncpg.connect(db_url)
    samples = []
    try:
        while not stop.is_set():
            samples.append(await conn.fetchval(
                "SELECT count(*) FROM pg_stat_activity"
                " WHERE wait_event_type = 'Lock' AND datname = current_database()"
            ))
            await asyncio.sleep(LOCK_SAMPLE_S)
    finally:
        await conn.close()
    return samples


async def db_side_rate(db_url: str, prefix: str) -> float:
    """Reservations per second over the span of their transactions' start times."""
    conn = await asyncpg.connect(db_url)
    try:
        row = await conn.fetchrow(
            "SELECT count(*) AS n, EXTRACT(EPOCH FROM max(created_at) - min(created_at))::float8 AS span"
            " FROM reservations WHERE cart_id LIKE $1",
            prefix + "%",
        )
    finally:
        await conn.close()
    return row["n"] / row["span"] if row["span"] else 0.0


def percentile(values: list[float], pct: int) -> float:
    return statistics.quantiles(values, n=100)[pct - 1]


# ---------------------------------------------------------------- one request

async def send_http(client: httpx.AsyncClient, cart_id: str) -> tuple[int | str, float]:
    started = time.monotonic()
    try:
        response = await client.post(
            "/reservations", json=body(cart_id), headers={"Idempotency-Key": str(uuid.uuid4())}
        )
        outcome = response.status_code
    except httpx.HTTPError as error:
        outcome = type(error).__name__
    return outcome, (time.monotonic() - started) * 1000


async def send_direct(pool: asyncpg.Pool, cart_id: str) -> tuple[int | str, float]:
    started = time.monotonic()
    lat, lon = datagen.SHIP_TO
    try:
        outcome, _body = await reservations.create(
            pool, "reservations", str(uuid.uuid4()), cart_id, {SKU: 1}, (lat, lon)
        )
    except Exception as error:  # reported as an error answer, never swallowed
        outcome = type(error).__name__
    return outcome, (time.monotonic() - started) * 1000


# ---------------------------------------------------------------- one run

async def burst(base_url: str, prefix: str, requests: int) -> None:
    """Sender side (its own process): warm up, print READY, wait for a line on
    stdin, send `requests` reserves at once, print one JSON line with the results."""
    clients = [
        httpx.AsyncClient(base_url=base_url, timeout=REQUEST_TIMEOUT_S,
                          limits=httpx.Limits(max_connections=CONNECTIONS_PER_CLIENT))
        for _ in range(requests // CONNECTIONS_PER_CLIENT)
    ]
    try:
        warmup = await asyncio.gather(
            *(send_http(clients[i % len(clients)], f"warmup-{prefix}{i}") for i in range(WARMUP))
        )
        print("READY", flush=True)
        await asyncio.get_running_loop().run_in_executor(None, sys.stdin.readline)
        cpu_before = time.process_time()
        started = time.monotonic()
        results = await asyncio.gather(
            *(send_http(clients[i % len(clients)], f"{prefix}{i}") for i in range(requests))
        )
        wall = time.monotonic() - started
        client_cpu = (time.process_time() - cpu_before) / wall * 100
    finally:
        for client in clients:
            await client.aclose()
    print(json.dumps({"warmup": warmup, "results": results, "wall": wall, "client_cpu": client_cpu}), flush=True)


async def start_sender(base_url: str, prefix: str, requests: int) -> asyncio.subprocess.Process:
    """This script again in --burst mode, talking to us over its stdin and stdout."""
    return await asyncio.create_subprocess_exec(
        sys.executable, __file__, "--burst", "--base-url", base_url,
        "--prefix", prefix, "--requests", str(requests),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )


async def next_line(sender: asyncio.subprocess.Process) -> str:
    line = await sender.stdout.readline()
    if not line:
        raise RuntimeError(f"the sender process ended early (exit {await sender.wait()})")
    return line.decode().strip()


async def one_run(args, number: int, shards: int, pool: asyncpg.Pool | None) -> dict:
    """HTTP run (sender process) when pool is None, direct run on `pool` otherwise."""
    direct = pool is not None
    mode = "direct" if direct else "http"
    await datagen.seed_all(args.db_url, args.payment_url, "hot-sku", args.seed, shards)
    prefix = f"bench-{mode}-{number}-"

    if direct:
        warmup = await asyncio.gather(*(send_direct(pool, f"warmup-{prefix}{i}") for i in range(WARMUP)))
    else:
        sender = await start_sender(args.base_url, prefix, args.requests)
        while await next_line(sender) != "READY":
            pass

    paths_before = await all_paths(direct)
    cpu_before = {s: cpu_usec(args.cpu_stats[s]) for s in SERVICES}
    stop = asyncio.Event()
    sampler = asyncio.create_task(sample_lock_waits(args.db_url, stop))

    if direct:
        client_cpu_before = time.process_time()
        started = time.monotonic()
        results = await asyncio.gather(*(send_direct(pool, f"{prefix}{i}") for i in range(args.requests)))
        wall = time.monotonic() - started
        client_cpu = (time.process_time() - client_cpu_before) / wall * 100
    else:
        sender.stdin.write(b"go\n")
        await sender.stdin.drain()
        sent = json.loads(await next_line(sender))
        await sender.wait()
        warmup, results = sent["warmup"], sent["results"]
        wall, client_cpu = sent["wall"], sent["client_cpu"]

    stop.set()
    lock_waits = await sampler
    cpu = {s: cpu_share(cpu_before[s], cpu_usec(args.cpu_stats[s]), wall) for s in SERVICES}
    paths_after = await all_paths(direct)

    outcomes = [outcome for outcome, _ in results]
    latencies = [ms for _, ms in results]
    errors = [o for o, _ in warmup + results if o not in (201, 409)]
    checks = await invariant_checker.run_checks(args.db_url, args.payment_url)
    broken = [f"{name} ({len(rows)})" for name, rows in checks if rows]
    run = {
        "mode": mode, "run": number, "shards": shards,
        "rate": args.requests / wall,
        "db_rate": await db_side_rate(args.db_url, prefix),
        "p50": percentile(latencies, 50), "p95": percentile(latencies, 95), "p99": percentile(latencies, 99),
        "lock_mean": statistics.fmean(lock_waits) if lock_waits else 0.0,
        "lock_max": max(lock_waits, default=0),
        "paths": {p: paths_after[p] - paths_before[p] for p in PATHS},
        "n409": outcomes.count(409),
        "errors": errors,
        "cpu": cpu,
        "client_cpu": client_cpu,
        "broken": broken,
    }
    print(
        f"{mode:6} run {number} shards={shards}: {run['rate']:.0f} req/s (DB {run['db_rate']:.0f}/s),"
        f" p50/p95/p99 {run['p50']:.0f}/{run['p95']:.0f}/{run['p99']:.0f} ms,"
        f" lock waits {run['lock_mean']:.1f} mean / {run['lock_max']} max, paths {run['paths']},"
        f" 409s {run['n409']}, errors {len(errors)}{' ' + str(dict(Counter(errors))) if errors else ''},"
        f" CPU app1 {pct(cpu['app1'])} app2 {pct(cpu['app2'])} pg {pct(cpu['postgres'])}"
        f" client {client_cpu:.0f}%, invariant {'BROKEN: ' + ', '.join(broken) if broken else 'ok'}",
        flush=True,
    )
    return run


# ---------------------------------------------------------------- report

def median_of(runs: list[dict], mode: str, shards: int, key: str) -> float:
    return statistics.median(r[key] for r in runs if r["mode"] == mode and r["shards"] == shards)


def mean_cpu(runs: list[dict], mode: str, shards: int, service: str) -> float | None:
    values = [r["cpu"][service] for r in runs if r["mode"] == mode and r["shards"] == shards]
    return None if None in values else statistics.fmean(values)


def busier(a: float | None, b: float | None) -> float | None:
    return None if a is None or b is None else max(a, b)


def path_mix(runs: list[dict], mode: str) -> dict:
    totals = {p: sum(r["paths"][p] for r in runs if r["mode"] == mode and r["shards"] > 1) for p in PATHS}
    return totals | {"all": sum(totals.values())}


def gain(runs: list[dict], mode: str) -> float:
    return median_of(runs, mode, 8, "rate") / median_of(runs, mode, 1, "rate") - 1


def table(runs: list[dict]) -> str:
    lines = [
        "| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max"
        " | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in runs:
        p = r["paths"]
        paths = ("—",) * 4 if r["shards"] == 1 else tuple(str(p[k]) for k in PATHS)
        lines.append(
            f"| {r['mode']} | {r['shards']} | {r['run']} | {r['rate']:.0f} | {r['db_rate']:.0f}"
            f" | {r['p50']:.0f} | {r['p95']:.0f} | {r['p99']:.0f} | {r['lock_mean']:.1f} / {r['lock_max']}"
            f" | {' | '.join(paths)} | {r['n409']} | {len(r['errors'])}"
            f" | {pct(r['cpu']['app1'])} / {pct(r['cpu']['app2'])} / {pct(r['cpu']['postgres'])} / {r['client_cpu']:.0f}% |"
        )
    return "\n".join(lines)


def medians_table(runs: list[dict]) -> str:
    lines = [
        "| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |",
        "|---|---|---|---|---|---|",
    ]
    for mode in ("http", "direct"):
        lines.append(
            f"| {mode} | {median_of(runs, mode, 1, 'rate'):.0f} | {median_of(runs, mode, 8, 'rate'):.0f}"
            f" | {gain(runs, mode):+.0%} | {median_of(runs, mode, 1, 'p95'):.0f} → {median_of(runs, mode, 8, 'p95'):.0f}"
            f" | {median_of(runs, mode, 1, 'lock_mean'):.1f} → {median_of(runs, mode, 8, 'lock_mean'):.1f} |"
        )
    return "\n".join(lines)


def interpretation(runs: list[dict], durability: dict, pool_size: str) -> list[str]:
    """Plain sentences derived only from the numbers above."""
    http_gain, direct_gain = gain(runs, "http"), gain(runs, "direct")
    mix = path_mix(runs, "http")
    app_cpu = {n: busier(mean_cpu(runs, "http", n, "app1"), mean_cpu(runs, "http", n, "app2")) for n in (1, 8)}
    pg_cpu = {n: mean_cpu(runs, "http", n, "postgres") for n in (1, 8)}
    client_cpu = max(r["client_cpu"] for r in runs if r["mode"] == "http")
    direct_cpu = statistics.fmean(r["client_cpu"] for r in runs if r["mode"] == "direct" and r["shards"] == 8)
    waits = {n: median_of(runs, "http", n, "lock_mean") for n in (1, 8)}
    out = [
        f"- Through nginx, 8 shards give {median_of(runs, 'http', 8, 'rate'):.0f} reservations/s against"
        f" {median_of(runs, 'http', 1, 'rate'):.0f} with 1 shard: {http_gain:+.0%} (medians of 3)."
        f" p95 goes from {median_of(runs, 'http', 1, 'p95'):.0f} to {median_of(runs, 'http', 8, 'p95'):.0f} ms.",
        f"- Sessions waiting on a row lock (mean of 50 ms samples): {waits[1]:.1f} with 1 shard,"
        f" {waits[8]:.1f} with 8. With one shard every reserve queues on one row; with 8 the queue is spread.",
    ]
    if mix["all"]:
        out.append(
            f"- How the 8-shard reserves ended (HTTP runs, {mix['all']} attempts): probe hit"
            f" {mix['probe_hit'] / mix['all']:.0%}, targeted wait {mix['targeted_wait_hit'] / mix['all']:.0%},"
            f" full fallback {mix['full_fallback_hit'] / mix['all']:.0%}, short {mix['short']}."
        )
    out.append(
        f"- Without HTTP (same reserve code, {DIRECT_POOL_SIZE} connections, one process):"
        f" {median_of(runs, 'direct', 1, 'rate'):.0f}/s → {median_of(runs, 'direct', 8, 'rate'):.0f}/s,"
        f" {direct_gain:+.0%}. That process used {direct_cpu:.0f}% of a core at 8 shards"
        + (", so this gain is a lower bound too." if direct_cpu >= 90 else ".")
    )
    out.append(
        f"- CPU (100% = one core): the busier replica averaged {pct(app_cpu[1])} at 1 shard and"
        f" {pct(app_cpu[8])} at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres"
        f" {pct(pg_cpu[1])} → {pct(pg_cpu[8])}; the load client peaked at {client_cpu:.0f}%."
        + (" (n/a: this host's cgroup counters could not be read.)" if None in (app_cpu[8], pg_cpu[8]) else "")
    )
    replica_busy = app_cpu[8] is not None and app_cpu[8] >= 85
    out.append(
        f"- Fixed, not tuned: DB_POOL_SIZE {pool_size} per replica, fsync {durability['fsync']},"
        f" synchronous_commit {durability['synchronous_commit']} (every reserve waits for one WAL flush)."
    )
    limits = []
    if client_cpu >= 90:
        limits.append(
            f"the load client (one Python process) reaches {client_cpu:.0f}% of a core, so the 8-shard"
            " HTTP figure is a lower bound on what the service can do"
        )
    if replica_busy:
        limits.append(f"the busier replica is at {app_cpu[8]:.0f}% of its single core")
    if limits:
        line = (
            "- What caps the HTTP gain: " + "; ".join(limits) + f". The row lock is no longer the queue"
            f" ({waits[8]:.1f} sessions waiting at 8 shards)."
        )
        if direct_gain >= http_gain + 0.20:
            line += f" The no-HTTP run ({direct_gain:+.0%}) shows what the database side allows."
        out.append(line)
    if http_gain < 0.20:
        causes = []
        if replica_busy:
            causes.append(
                f"the replicas are CPU-bound ({app_cpu[8]:.0f}% of their single core at 8 shards): the"
                " Python work per request (HTTP, JSON, allocator, asyncpg) caps throughput before the row lock does"
            )
        if client_cpu >= 85:
            causes.append(f"the load client itself is CPU-bound ({client_cpu:.0f}%)")
        if direct_gain >= http_gain + 0.20:
            causes.append(
                f"the database side does gain ({direct_gain:+.0%} without HTTP), so the lock was a real queue"
                " that the app tier now hides"
            )
        if mix["all"] and mix["full_fallback_hit"] / mix["all"] > 0.10:
            causes.append("full fallbacks are frequent, and each one locks every shard of the pair")
        if not causes:
            causes.append("none of the measured resources is saturated; the cause is not identified by these numbers")
        out.append("- The HTTP gain is below 20%. Measured cause: " + "; ".join(causes) + ".")
    return out


# ---------------------------------------------------------------- main

async def main_async(args) -> int:
    conn = await asyncpg.connect(args.db_url)
    try:
        durability = {name: await conn.fetchval(f"SHOW {name}") for name in ("fsync", "synchronous_commit")}
    finally:
        await conn.close()

    runs = []
    for number, shards in enumerate(SHARD_ORDER, start=1):
        runs.append(await one_run(args, number, shards, pool=None))
    pool = await asyncpg.create_pool(args.db_url, min_size=DIRECT_POOL_SIZE, max_size=DIRECT_POOL_SIZE)
    try:
        for number, shards in enumerate(SHARD_ORDER, start=1):
            runs.append(await one_run(args, number, shards, pool=pool))
    finally:
        await pool.close()

    errors = sum(len(r["errors"]) for r in runs)
    error_kinds = dict(Counter(e for r in runs for e in r["errors"]))
    too_many_409 = [f"{r['mode']} run {r['run']}" for r in runs if r["n409"] > MAX_409_SHARE * args.requests]
    broken = [f"{r['mode']} run {r['run']}: {', '.join(r['broken'])}" for r in runs if r["broken"]]
    n409 = sum(r["n409"] for r in runs)
    report = "\n".join([
        f"# Hot-SKU benchmark: 1 vs 8 shards (seed {args.seed})",
        "",
        f"One SKU at one node, 5,000 units. Each run: reseed, {WARMUP} warm-up reserves, then"
        f" {args.requests} reserves of qty 1 sent at once. Runs alternate 1, 8, 1, 8, 1, 8 shards.",
        f"**http**: POST /reservations through nginx to both replicas, sent from a container on the compose"
        f" network ({args.requests // CONNECTIONS_PER_CLIENT} client pools x {CONNECTIONS_PER_CLIENT} fresh"
        f" connections per run; client = that container). **direct**: the same reserve function called"
        f" in this process on {DIRECT_POOL_SIZE} DB connections, no HTTP (diagnostic).",
        "",
        "## Medians of 3",
        "",
        medians_table(runs),
        "",
        "## Every run",
        "",
        table(runs),
        "",
        "Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their"
        " transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted"
        " wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3;"
        " short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).",
        "",
        "## Interpretation",
        "",
        *interpretation(runs, durability, args.replica_pool_size),
        "",
        f"409 answers: {n409} in all (limit {MAX_409_SHARE:.0%} of a run)."
        f" Error answers: {errors}{' ' + str(error_kinds) if errors else ''}."
        f" Invariant checker after every run: {'BROKEN' if broken else 'intact'}.",
    ])
    print()
    print(report)
    OUT_FILE.parent.mkdir(exist_ok=True)
    OUT_FILE.write_text(report + "\n")

    failed = errors or too_many_409 or broken
    detail = (
        f"HTTP gain {gain(runs, 'http'):+.0%} ({median_of(runs, 'http', 1, 'rate'):.0f} -> "
        f"{median_of(runs, 'http', 8, 'rate'):.0f} reservations/s, p95 {median_of(runs, 'http', 1, 'p95'):.0f}"
        f" -> {median_of(runs, 'http', 8, 'p95'):.0f} ms, medians of 3); no-HTTP gain {gain(runs, 'direct'):+.0%};"
        f" 409s {n409}, errors {errors}; invariant {'BROKEN: ' + '; '.join(broken) if broken else 'intact after every run'}"
    )
    if too_many_409:
        detail += f"; 409s above {MAX_409_SHARE:.0%} in {', '.join(too_many_409)}"
    print(f"\nSUMMARY hot_sku {'FAIL' if failed else 'PASS'} {detail}")
    return 1 if failed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=datagen.DEFAULT_SEED)
    parser.add_argument("--db-url", default=datagen.DEFAULT_DB_URL)
    parser.add_argument("--payment-url", default=datagen.DEFAULT_PAYMENT_URL)
    parser.add_argument("--base-url", default=datagen.DEFAULT_BASE_URL)
    parser.add_argument("--requests", type=int, default=REQUESTS)
    parser.add_argument("--container", action="append", default=[], metavar="SERVICE=ID",
                        help=f"the container id of each of: {', '.join(SERVICES)}")
    parser.add_argument("--replica-pool-size", help="DB_POOL_SIZE of the running replicas, for the report")
    parser.add_argument("--burst", action="store_true", help="sender side, started by this script itself")
    parser.add_argument("--prefix", help="for --burst: cart id prefix")
    args = parser.parse_args()
    if args.burst:
        asyncio.run(burst(args.base_url, args.prefix, args.requests))
        return
    if not args.replica_pool_size:
        parser.error("--replica-pool-size is required (run this through make hot-sku-bench)")
    args.cpu_stats = cpu_stat_files(args.container)
    sys.exit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
