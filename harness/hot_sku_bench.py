"""Hot-SKU benchmark: one SKU at one node (5,000 units), shard_count 1 vs 8.

HTTP runs: 2,000 POST /reservations (qty 1, all sent at once) through nginx to both
replicas. Runs alternate 1, 8, 1, 8, 1, 8 shards so slow drift hits both sides alike, and
the hot-sku scenario is reseeded (and the PSP reset) before every run. Each run starts
with 100 unmeasured warm-up requests.

The HTTP requests are sent from a short-lived container on the compose network (the app
image with harness/ mounted, `--burst` mode below), not from the host. Through Docker
Desktop's port forwarding, ~2,000 fresh connections per run broke the forwarder after
about five runs (and once took Docker Desktop down), and reused connections capped even
GET /health at ~490/s. Inside the network neither happens. The sender opens fresh client
pools, warms up, prints READY and waits; the host takes its "before" readings, then says
go, so container start-up is outside the measured window.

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

ROOT = Path(__file__).resolve().parent.parent
OUT_FILE = ROOT / "harness" / "out" / "hot_sku.md"
BURST_BASE_URL = "http://nginx:8080"  # as seen from the sender container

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

async def in_container(service: str, *command: str) -> str:
    process = await asyncio.create_subprocess_exec(
        "docker", "compose", "exec", "-T", service, *command,
        cwd=ROOT, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await process.communicate()
    if process.returncode != 0:
        raise RuntimeError(f"docker compose exec {service} failed: {err.decode().strip()}")
    return out.decode()


async def cpu_usec(service: str) -> int:
    """CPU time the container has used since it started (cgroup v2)."""
    for line in (await in_container(service, "cat", "/sys/fs/cgroup/cpu.stat")).splitlines():
        name, value = line.split()
        if name == "usage_usec":
            return int(value)
    raise RuntimeError(f"no usage_usec in {service}'s cpu.stat")


async def replica_paths(service: str) -> dict:
    script = ("import urllib.request; print(urllib.request.urlopen("
              "'http://127.0.0.1:8000/admin/shard-stats', timeout=5).read().decode())")
    return json.loads(await in_container(service, "python", "-c", script))


async def all_paths(direct: bool) -> dict:
    if direct:
        return dict(inventory.SHARD_PATHS)
    stats = [await replica_paths(service) for service in ("app1", "app2")]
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

async def burst(prefix: str, requests: int) -> None:
    """Sender side (runs in the container): warm up, print READY, wait for a line on
    stdin, send `requests` reserves at once, print one JSON line with the results."""
    clients = [
        httpx.AsyncClient(base_url=BURST_BASE_URL, timeout=REQUEST_TIMEOUT_S,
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


async def start_sender(prefix: str, requests: int) -> asyncio.subprocess.Process:
    """A one-off container from the app image on the compose network (no service alias,
    so nginx never sees it as a replica), with this harness folder mounted read-only."""
    return await asyncio.create_subprocess_exec(
        "docker", "compose", "run", "--rm", "--no-deps", "-T",
        "-v", f"{ROOT / 'harness'}:/srv/harness:ro", "--entrypoint", "python", "app1",
        "-m", "harness.hot_sku_bench", "--burst", "--prefix", prefix, "--requests", str(requests),
        cwd=ROOT, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )


async def next_line(sender: asyncio.subprocess.Process) -> str:
    line = await sender.stdout.readline()
    if not line:
        raise RuntimeError(f"the sender container ended early (exit {await sender.wait()})")
    return line.decode().strip()


async def one_run(args, number: int, shards: int, pool: asyncpg.Pool | None) -> dict:
    """HTTP run (sender container) when pool is None, direct run on `pool` otherwise."""
    direct = pool is not None
    mode = "direct" if direct else "http"
    await datagen.seed_all(args.db_url, args.payment_url, "hot-sku", args.seed, shards)
    prefix = f"bench-{mode}-{number}-"

    if direct:
        warmup = await asyncio.gather(*(send_direct(pool, f"warmup-{prefix}{i}") for i in range(WARMUP)))
    else:
        sender = await start_sender(prefix, args.requests)
        while await next_line(sender) != "READY":
            pass

    paths_before = await all_paths(direct)
    cpu_before = {s: await cpu_usec(s) for s in SERVICES}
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
    cpu = {s: (await cpu_usec(s) - cpu_before[s]) / 1e6 / wall * 100 for s in SERVICES}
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
        f" CPU app1 {cpu['app1']:.0f}% app2 {cpu['app2']:.0f}% pg {cpu['postgres']:.0f}%"
        f" client {client_cpu:.0f}%, invariant {'BROKEN: ' + ', '.join(broken) if broken else 'ok'}",
        flush=True,
    )
    return run


# ---------------------------------------------------------------- report

def median_of(runs: list[dict], mode: str, shards: int, key: str) -> float:
    return statistics.median(r[key] for r in runs if r["mode"] == mode and r["shards"] == shards)


def mean_cpu(runs: list[dict], mode: str, shards: int, service: str) -> float:
    return statistics.fmean(r["cpu"][service] for r in runs if r["mode"] == mode and r["shards"] == shards)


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
            f" | {r['cpu']['app1']:.0f}% / {r['cpu']['app2']:.0f}% / {r['cpu']['postgres']:.0f}% / {r['client_cpu']:.0f}% |"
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
    app_cpu = {n: max(mean_cpu(runs, "http", n, "app1"), mean_cpu(runs, "http", n, "app2")) for n in (1, 8)}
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
        f" {direct_gain:+.0%}. That process used {direct_cpu:.0f}% of a core at 8 shards."
    )
    out.append(
        f"- CPU (100% = one core): the busier replica averaged {app_cpu[1]:.0f}% at 1 shard and"
        f" {app_cpu[8]:.0f}% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres"
        f" {pg_cpu[1]:.0f}% → {pg_cpu[8]:.0f}%; the load client peaked at {client_cpu:.0f}%."
    )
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
    if app_cpu[8] >= 85:
        limits.append(f"the busier replica is at {app_cpu[8]:.0f}% of its single core")
    if limits and direct_gain >= http_gain + 0.20:
        out.append(
            "- What caps the HTTP gain: " + "; ".join(limits) + f". The row lock is no longer the queue"
            f" ({waits[8]:.1f} sessions waiting at 8 shards). The no-HTTP run ({direct_gain:+.0%}) shows"
            " what the database side allows."
        )
    if http_gain < 0.20:
        causes = []
        if app_cpu[8] >= 85:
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
    pool_size = (await in_container(
        "app1", "python", "-c", "from app import config; print(config.DB_POOL_SIZE)"
    )).strip()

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
        *interpretation(runs, durability, pool_size),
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
    parser.add_argument("--requests", type=int, default=REQUESTS)
    parser.add_argument("--burst", action="store_true", help="sender side, run inside the sender container")
    parser.add_argument("--prefix", help="for --burst: cart id prefix")
    args = parser.parse_args()
    if args.burst:
        asyncio.run(burst(args.prefix, args.requests))
        return
    sys.exit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
