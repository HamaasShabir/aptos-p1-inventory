"""Allocation benchmark: greedy_baseline vs allocate on the same snapshots.

Reads the flash stock from the database (run `make seed SCENARIO=flash` first), then
allocates two sets of carts in pure Python (no HTTP, no stock is taken):
  random carts       2-5 random SKUs, qty 1 (one line in four asks for 2), random ship-to
  split-prone carts  2-5 SKUs that ONE randomly picked warehouse holds, qty 1, random
                     ship-to: one shipment is always possible, but stores nearer the
                     customer often hold single lines, so nearest-per-line splits
Prints a table and writes it to harness/out/alloc_bench.md. Exits 1 unless the split-shipment
rate of allocate is STRICTLY below greedy's in both sets.
"""
import argparse
import asyncio
import random
import statistics
import sys
import time
from pathlib import Path

import asyncpg

from app.domain.allocator import allocate, greedy_baseline, haversine_m
from harness.datagen import DEFAULT_DB_URL, DEFAULT_SEED, random_point

CARTS_PER_SET = 500
OUT_FILE = Path(__file__).resolve().parent / "out" / "alloc_bench.md"

# The same columns as the service's snapshot query, for every SKU at once.
STOCK_SQL = """
    SELECT m.sku, m.node_id, n.kind, n.lat, n.lon, m.safety_stock,
           COALESCE(SUM(b.available), 0)::int AS sellable
    FROM stock_meta m
    JOIN nodes n ON n.id = m.node_id
    LEFT JOIN stock_buckets b ON b.sku = m.sku AND b.node_id = m.node_id
    GROUP BY m.sku, m.node_id, n.kind, n.lat, n.lon, m.safety_stock
"""


async def load_stock(db_url: str) -> list:
    conn = await asyncpg.connect(db_url)
    try:
        return await conn.fetch(STOCK_SQL)
    finally:
        await conn.close()


def random_carts(rng: random.Random, skus: list[str]) -> list:
    carts = []
    for _ in range(CARTS_PER_SET):
        lines = [(sku, rng.choice((1, 1, 1, 2))) for sku in rng.sample(skus, rng.randint(2, 5))]
        carts.append((lines, random_point(rng)))
    return carts


def split_prone_carts(rng: random.Random, held_by_warehouse: dict[str, list[str]]) -> list:
    carts = []
    warehouses = sorted(node for node, skus in held_by_warehouse.items() if len(skus) >= 2)
    for _ in range(CARTS_PER_SET):
        held = held_by_warehouse[rng.choice(warehouses)]
        lines = [(sku, 1) for sku in rng.sample(held, rng.randint(2, min(5, len(held))))]
        carts.append((lines, random_point(rng)))
    return carts


def snapshot_for(rows_by_sku: dict, lines) -> tuple[dict, dict, dict]:
    """What read_snapshot would return for this cart."""
    snapshot, coords, safety = {}, {}, {}
    for sku, _qty in lines:
        for row in rows_by_sku[sku]:
            snapshot.setdefault(row["node_id"], {})[sku] = row["sellable"]
            safety.setdefault(row["node_id"], {})[sku] = row["safety_stock"]
            coords[row["node_id"]] = (row["lat"], row["lon"])
    return snapshot, coords, safety


def run_set(carts: list, rows_by_sku: dict) -> dict:
    stats = {name: {"shipments": [], "metres": [], "ms": []} for name in ("greedy", "ours")}
    bound_hits = skipped = 0
    for lines, ship_to in carts:
        snapshot, coords, safety = snapshot_for(rows_by_sku, lines)
        started = time.perf_counter()
        result = allocate(lines, snapshot, coords, ship_to, safety=safety)
        ours_ms = (time.perf_counter() - started) * 1000
        if result.unfilled_sku is not None:
            skipped += 1
            continue
        started = time.perf_counter()
        greedy = greedy_baseline(lines, snapshot, coords, ship_to)
        greedy_ms = (time.perf_counter() - started) * 1000
        bound_hits += result.search["bound_hit"]
        for name, picks, ms in (("greedy", greedy, greedy_ms), ("ours", result.picks, ours_ms)):
            nodes = {pick.node_id for pick in picks}
            stats[name]["shipments"].append(len(nodes))
            stats[name]["metres"].append(sum(haversine_m(coords[node], ship_to) for node in nodes))
            stats[name]["ms"].append(ms)
    count = len(stats["ours"]["shipments"])
    summary = {"carts": count, "skipped": skipped, "bound_hit_pct": 100 * bound_hits / count}
    for name, values in stats.items():
        summary[name] = {
            "split_pct": 100 * sum(1 for s in values["shipments"] if s > 1) / count,
            "avg_shipments": statistics.mean(values["shipments"]),
            "avg_km": statistics.mean(values["metres"]) / 1000,
            "p50_ms": statistics.median(values["ms"]),
            "p95_ms": statistics.quantiles(values["ms"], n=100)[94],
            "max_ms": max(values["ms"]),
        }
    return summary


def table(results: dict[str, dict]) -> str:
    lines = [
        "| carts | n | split rate greedy → ours | avg shipments greedy → ours "
        "| avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max "
        "| ours bound_hit |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, r in results.items():
        g, o = r["greedy"], r["ours"]
        lines.append(
            f"| {name} | {r['carts']} "
            f"| {g['split_pct']:.1f}% → {o['split_pct']:.1f}% "
            f"| {g['avg_shipments']:.2f} → {o['avg_shipments']:.2f} "
            f"| {g['avg_km']:.1f} → {o['avg_km']:.1f} "
            f"| {g['p50_ms']:.2f} / {g['p95_ms']:.2f} / {g['max_ms']:.2f} "
            f"| {o['p50_ms']:.2f} / {o['p95_ms']:.2f} / {o['max_ms']:.2f} "
            f"| {r['bound_hit_pct']:.1f}% |"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    args = parser.parse_args()

    rows = asyncio.run(load_stock(args.db_url))
    rows_by_sku: dict[str, list] = {}
    held_by_warehouse: dict[str, list[str]] = {}
    for row in rows:
        rows_by_sku.setdefault(row["sku"], []).append(row)
        if row["kind"] == "WAREHOUSE" and row["sellable"] >= 1:
            held_by_warehouse.setdefault(row["node_id"], []).append(row["sku"])
    if not held_by_warehouse:
        sys.exit("no warehouse stock found: run `make seed SCENARIO=flash` first")
    for skus in held_by_warehouse.values():
        skus.sort()

    rng = random.Random(args.seed)
    results = {
        "random": run_set(random_carts(rng, sorted(rows_by_sku)), rows_by_sku),
        "split-prone": run_set(split_prone_carts(rng, held_by_warehouse), rows_by_sku),
    }
    report = "\n".join([
        f"# Allocation benchmark (seed {args.seed})",
        "",
        table(results),
        "",
        f"- Stock: the `flash` scenario as found in the database ({len(rows)} stock rows). Every cart",
        "  is allocated against the same full stock; nothing is reserved between carts.",
        "- random: 2-5 random SKUs, qty 1 (one line in four asks for 2), random ship-to within ~25 km.",
        "- split-prone: one warehouse picked at random; 2-5 SKUs it holds, qty 1, random ship-to.",
        "  One shipment is always possible, but nearer stores often hold single lines.",
        "- Greedy = per line, the nearest node that can supply the full qty.",
        "- Distance = sum over shipping nodes of node → ship-to (haversine). Fewer shipments can mean",
        "  more kilometres: shipments come first in the comparison key.",
        "- Times are wall-clock per cart in this process; ours includes building the explanation.",
        f"- Carts skipped as unfillable: random {results['random']['skipped']},"
        f" split-prone {results['split-prone']['skipped']}.",
    ])
    print(report)
    OUT_FILE.parent.mkdir(exist_ok=True)
    OUT_FILE.write_text(report + "\n")

    failed = [name for name, r in results.items() if not r["ours"]["split_pct"] < r["greedy"]["split_pct"]]
    print("\nPASS: split rate strictly below greedy in both sets" if not failed
          else f"\nFAIL: split rate not below greedy in {', '.join(failed)}")
    rates = "; ".join(
        f"{name} carts: greedy {r['greedy']['split_pct']:.1f}% -> ours {r['ours']['split_pct']:.1f}%"
        for name, r in results.items()
    )
    print(f"SUMMARY dod5 {'FAIL' if failed else 'PASS'} split-shipment rate, {rates}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
