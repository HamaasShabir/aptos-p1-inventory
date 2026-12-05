"""Seed the database with a scenario. Truncates all data and resets the mock PSP first."""
import argparse
import asyncio
import math
import os
import random

import asyncpg
import httpx

# In the harness container docker-compose.yml sets these three to the service names. The
# fallbacks are the ports the stack publishes on the host (APTOS_*_PORT), which the tests use.
DEFAULT_DB_URL = os.getenv(
    "DB_URL", f"postgresql://aptos:aptos@127.0.0.1:{os.getenv('APTOS_PG_PORT', '5433')}/aptos"
)
DEFAULT_BASE_URL = os.getenv("BASE_URL", f"http://127.0.0.1:{os.getenv('APTOS_HTTP_PORT', '8080')}")
DEFAULT_PAYMENT_URL = os.getenv("PAYMENT_URL", f"http://127.0.0.1:{os.getenv('APTOS_PSP_PORT', '9000')}")
DEFAULT_SEED = 42

CITY_LAT, CITY_LON = 12.9716, 77.5946  # Bengaluru
SHIP_TO = (CITY_LAT, CITY_LON)         # ship-to point of the worked examples
EARTH_RADIUS_KM = 6371.0088

# TRUNCATE locks tables left to right. idempotency_keys and reservations come first because
# they are the first tables a reserve or a sweep touches, so seeding cannot deadlock them.
DATA_TABLES = (
    "idempotency_keys, reservations, reservation_lines, stock_buckets, stock_meta, nodes, skus, "
    "orders, sagas, saga_log, shipments, shipment_lines, allocation_decisions"
)

# Each builder returns (nodes, skus, stock):
#   nodes: (id, kind, lat, lon)
#   skus:  (id, price_minor)
#   stock: (sku, node_id, safety_stock, initial_sellable)


def north_of_ship_to(km: float) -> tuple[float, float]:
    """A point exactly `km` away along the meridian (negative km = south)."""
    return CITY_LAT + math.degrees(km / EARTH_RADIUS_KM), CITY_LON


def random_point(rng: random.Random) -> tuple[float, float]:
    """A point within roughly 25 km north/south and east/west of the city centre."""
    return CITY_LAT + rng.uniform(-0.22, 0.22), CITY_LON + rng.uniform(-0.23, 0.23)


def scatter(rng: random.Random, units: int, places: list[str]) -> dict[str, int]:
    """Drop `units` one at a time onto random places."""
    counts = {place: 0 for place in places}
    for _ in range(units):
        counts[rng.choice(places)] += 1
    return counts


def flash(rng: random.Random):
    warehouses = [f"WH{i}" for i in range(1, 6)]
    stores = [f"ST{i:03d}" for i in range(1, 201)]
    nodes = [(n, "WAREHOUSE", *random_point(rng)) for n in warehouses]
    nodes += [(n, "STORE", *random_point(rng)) for n in stores]

    skus, stock = [], []
    for i in range(1, 51):
        sku = f"SKU{i:03d}"
        skus.append((sku, rng.randrange(99, 5000) * 100))
        # 24 sellable units per SKU (1,200 in total): half in warehouses, half in 20 stores.
        for node, qty in scatter(rng, 12, warehouses).items():
            stock.append((sku, node, 0, qty))
        for node, qty in scatter(rng, 12, rng.sample(stores, 20)).items():
            stock.append((sku, node, rng.randint(0, 2), qty))
    return nodes, skus, stock


def worked_examples(rng: random.Random):
    nodes = [
        ("W1", "WAREHOUSE", *north_of_ship_to(10)),
        ("S7", "STORE", *north_of_ship_to(-5)),
        ("W2", "WAREHOUSE", *north_of_ship_to(40)),
    ]
    skus = [("A", 49900), ("B", 129900), ("C", 19900)]
    stock = [
        ("A", "W1", 0, 10),
        ("B", "W1", 0, 10),
        ("A", "S7", 2, 1),  # 3 on hand, safety stock 2
        ("C", "S7", 0, 10),
        ("A", "W2", 0, 10),
        ("B", "W2", 0, 10),
        ("C", "W2", 0, 10),
    ]
    return nodes, skus, stock


def hot_sku(rng: random.Random):
    nodes = [("WH1", "WAREHOUSE", *north_of_ship_to(10))]
    skus = [("HOT", 99900)]
    stock = [("HOT", "WH1", 0, 5000)]
    return nodes, skus, stock


SCENARIOS = {"flash": flash, "worked-examples": worked_examples, "hot-sku": hot_sku}


def split_evenly(units: int, shards: int) -> list[int]:
    """The same split as a rebalance: the first (units % shards) shards get one more."""
    return [units // shards + (1 if shard < units % shards else 0) for shard in range(shards)]


TRUNCATE_ATTEMPTS = 5


async def load_stock(db_url: str, nodes: list, skus: list, stock: list, shards: int = 1) -> None:
    """Wipe all data and insert this stock, in a single transaction.
    Every (sku, node) gets `shards` bucket rows sharing its sellable stock.

    A request still running from an earlier test can deadlock with the TRUNCATE's table
    locks. Postgres then rolls this transaction back whole, so it is simply run again
    (up to TRUNCATE_ATTEMPTS times, with a short backoff).
    """
    for attempt in range(1, TRUNCATE_ATTEMPTS + 1):
        try:
            await _load_stock_once(db_url, nodes, skus, stock, shards)
            return
        except asyncpg.DeadlockDetectedError:
            if attempt == TRUNCATE_ATTEMPTS:
                raise
            await asyncio.sleep(0.1 * attempt)


async def _load_stock_once(db_url: str, nodes: list, skus: list, stock: list, shards: int) -> None:
    conn = await asyncpg.connect(db_url)
    try:
        async with conn.transaction():
            await conn.execute(f"TRUNCATE {DATA_TABLES} RESTART IDENTITY")
            await conn.executemany(
                "INSERT INTO nodes (id, kind, lat, lon) VALUES ($1, $2, $3, $4)", nodes
            )
            await conn.executemany("INSERT INTO skus (id, price_minor) VALUES ($1, $2)", skus)
            await conn.executemany(
                "INSERT INTO stock_meta (sku, node_id, safety_stock, initial_sellable, shard_count)"
                " VALUES ($1, $2, $3, $4, $5)",
                [(*row, shards) for row in stock],
            )
            await conn.executemany(
                "INSERT INTO stock_buckets (sku, node_id, shard, available, reserved, sold)"
                " VALUES ($1, $2, $3, $4, 0, 0)",
                [
                    (sku, node, shard, units)
                    for sku, node, _safety, sellable in stock
                    for shard, units in enumerate(split_evenly(sellable, shards))
                ],
            )
    finally:
        await conn.close()


async def seed_db(db_url: str, scenario: str, seed: int = DEFAULT_SEED, shards: int = 1) -> None:
    """Wipe all data and load one scenario."""
    nodes, skus, stock = SCENARIOS[scenario](random.Random(seed))
    await load_stock(db_url, nodes, skus, stock, shards)
    total = sum(sellable for *_, sellable in stock)
    print(
        f"seeded {scenario} (seed={seed}, shards={shards}): {len(nodes)} nodes, {len(skus)} skus, "
        f"{len(stock)} stock rows, {total} sellable units"
    )
    if scenario == "worked-examples":
        print(f"ship-to: lat={SHIP_TO[0]} lon={SHIP_TO[1]}")


async def reset_payment_mock(payment_url: str, force_outcome: str | None = None) -> None:
    """Forget every charge, so the PSP and the wiped database describe the same world."""
    async with httpx.AsyncClient(base_url=payment_url, timeout=10) as client:
        response = await client.post("/reset", json={"force_outcome": force_outcome})
        response.raise_for_status()


async def seed_all(db_url: str, payment_url: str, scenario: str, seed: int, shards: int = 1) -> None:
    await reset_payment_mock(payment_url)
    await seed_db(db_url, scenario, seed, shards)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, required=True)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    parser.add_argument("--payment-url", default=DEFAULT_PAYMENT_URL)
    parser.add_argument("--shards", type=int, default=1,
                        help="bucket rows per (sku, node), stock split evenly (hot-sku benchmark: 8)")
    args = parser.parse_args()
    if not 1 <= args.shards <= 64:
        parser.error("--shards must be between 1 and 64")
    asyncio.run(seed_all(args.db_url, args.payment_url, args.scenario, args.seed, args.shards))


if __name__ == "__main__":
    main()
