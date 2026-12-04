"""Check stock, order and payment invariants. Prints a PASS/FAIL table; exits 1 on any FAIL.

Run it when the system is quiet: the PSP's charge list is read just before the database
snapshot, so a saga that moves in between would show up as a false FAIL.
"""
import argparse
import asyncio
import sys

import asyncpg
import httpx

DEFAULT_DB_URL = "postgresql://aptos:aptos@127.0.0.1:5433/aptos"
DEFAULT_PAYMENT_URL = "http://127.0.0.1:9000"
TERMINAL = "('CONFIRMED', 'PAYMENT_DECLINED', 'FAILED_REFUNDED', 'MANUAL_REVIEW')"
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


ORDER_CHECKS = [
    (
        "orders.status = sagas.step",
        "SELECT o.id, o.status, s.step FROM orders o FULL JOIN sagas s ON s.order_id = o.id"
        " WHERE o.status IS DISTINCT FROM s.step",
    ),
    (
        "no FAILED_REFUNDED order has shipments",
        "SELECT o.id, count(*) AS shipments FROM orders o JOIN shipments s ON s.order_id = o.id"
        " WHERE o.status = 'FAILED_REFUNDED' GROUP BY o.id",
    ),
    ("no MANUAL_REVIEW order", "SELECT id, amount_minor FROM orders WHERE status = 'MANUAL_REVIEW'"),
    (
        "no saga non-terminal for over 6 min",
        f"SELECT o.id, o.status, o.created_at FROM orders o"
        f" WHERE o.status NOT IN {TERMINAL} AND o.created_at < now() - interval '6 minutes'",
    ),
]


async def fetch_charges(payment_url: str) -> list[dict]:
    """Every charge the PSP knows: {key, status, amount, refunded}. key = order_id."""
    async with httpx.AsyncClient(base_url=payment_url, timeout=10) as client:
        response = await client.get("/charges")
        response.raise_for_status()
        return response.json()["charges"]


async def payment_checks(conn: asyncpg.Connection, charges: list[dict]) -> list[tuple[str, list]]:
    """DoD #2: every charge maps to one CONFIRMED order or was refunded, and back."""
    status_of = {str(row["id"]): row["status"] for row in await conn.fetch("SELECT id, status FROM orders")}
    charged = {c["key"]: c for c in charges if c["status"] == "CHARGED"}
    charge_without_order = [
        c for c in charged.values()
        if not (
            (not c["refunded"] and status_of.get(c["key"]) == "CONFIRMED")
            # A refunded charge belongs to an order that never became CONFIRMED.
            or (c["refunded"] and c["key"] in status_of and status_of[c["key"]] != "CONFIRMED")
        )
    ]
    confirmed_without_charge = [
        {"order_id": order_id, "charge": charged.get(order_id)}
        for order_id, status in status_of.items()
        if status == "CONFIRMED" and (order_id not in charged or charged[order_id]["refunded"])
    ]
    return [
        ("every CHARGED charge: one CONFIRMED order, or refunded", charge_without_order),
        ("every CONFIRMED order: exactly one unrefunded charge", confirmed_without_charge),
    ]


async def run_checks(db_url: str, payment_url: str = DEFAULT_PAYMENT_URL) -> list[tuple[str, list]]:
    """[(check name, violating rows)]. All database checks read one consistent snapshot."""
    charges = await fetch_charges(payment_url)
    conn = await asyncpg.connect(db_url)
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            results = [(name, await conn.fetch(sql)) for name, sql in STOCK_CHECKS + ORDER_CHECKS]
            results += await payment_checks(conn, charges)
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
    parser.add_argument("--payment-url", default=DEFAULT_PAYMENT_URL)
    args = parser.parse_args()
    results = asyncio.run(run_checks(args.db_url, args.payment_url))
    print_table(results)
    sys.exit(1 if any(rows for _, rows in results) else 0)


if __name__ == "__main__":
    main()
