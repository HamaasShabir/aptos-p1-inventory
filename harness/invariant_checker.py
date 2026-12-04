"""Check stock invariants. Prints a PASS/FAIL table and exits non-zero on any FAIL."""
import argparse
import asyncio
import sys

import asyncpg

DEFAULT_DB_URL = "postgresql://aptos:aptos@127.0.0.1:5433/aptos"
SAMPLE_ROWS = 5

# What the lines say each bucket must hold, to compare with what it does hold.
EXPECTED_PER_BUCKET = """
    WITH expected AS (
        SELECT l.sku, l.node_id, l.shard,
               SUM(l.qty) FILTER (WHERE r.status IN ('HELD', 'IN_CHECKOUT')) AS reserved,
               SUM(l.qty) FILTER (WHERE r.status = 'CONSUMED') AS sold
        FROM reservation_lines l JOIN reservations r ON r.id = l.reservation_id
        GROUP BY l.sku, l.node_id, l.shard
    )
    SELECT sku, node_id, shard,
           COALESCE(b.{column}, 0) AS in_bucket, COALESCE(e.{column}, 0) AS in_lines
    FROM stock_buckets b FULL JOIN expected e USING (sku, node_id, shard)
    WHERE COALESCE(b.{column}, 0) <> COALESCE(e.{column}, 0)
"""

# (name, query that returns one row per violation)
STOCK_CHECKS = [
    (
        "per (sku,node): available+reserved+sold = initial_sellable",
        """
        SELECT sku, node_id, m.initial_sellable, b.total
        FROM stock_meta m
        FULL JOIN (
            SELECT sku, node_id, SUM(available + reserved + sold) AS total
            FROM stock_buckets GROUP BY sku, node_id
        ) b USING (sku, node_id)
        WHERE m.initial_sellable IS DISTINCT FROM b.total
        """,
    ),
    ("per bucket: reserved = lines of HELD/IN_CHECKOUT", EXPECTED_PER_BUCKET.format(column="reserved")),
    ("per bucket: sold = lines of CONSUMED", EXPECTED_PER_BUCKET.format(column="sold")),
    (
        "no negative stock",
        "SELECT sku, node_id, shard, available, reserved, sold FROM stock_buckets"
        " WHERE available < 0 OR reserved < 0 OR sold < 0",
    ),
    (
        "no HELD reservation more than 10 s past expiry",
        "SELECT id, expires_at FROM reservations"
        " WHERE status = 'HELD' AND expires_at < now() - interval '10 seconds'",
    ),
]


async def checkout_checks(conn: asyncpg.Connection) -> list[tuple[str, list]]:
    """Hook for the order, shipment and payment checks (DoD #2), added with checkout."""
    return []


async def run_checks(db_url: str) -> list[tuple[str, list]]:
    """[(check name, violating rows)]. All checks read one consistent snapshot."""
    conn = await asyncpg.connect(db_url)
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            results = [(name, await conn.fetch(sql)) for name, sql in STOCK_CHECKS]
            results += await checkout_checks(conn)
    finally:
        await conn.close()
    return results


def print_table(results: list[tuple[str, list]]) -> None:
    width = max(len(name) for name, _ in results)
    print(f"{'check':<{width}}  result  violations")
    for name, rows in results:
        print(f"{name:<{width}}  {'FAIL' if rows else 'PASS':<6}  {len(rows)}")
        for row in rows[:SAMPLE_ROWS]:
            print(f"    {dict(row)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    results = asyncio.run(run_checks(parser.parse_args().db_url))
    print_table(results)
    sys.exit(1 if any(rows for _, rows in results) else 0)


if __name__ == "__main__":
    main()
