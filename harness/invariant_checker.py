"""Check stock, order and payment invariants. Prints a PASS/FAIL table; exits 1 on any FAIL.

Run it when the system is quiet: the PSP's charge list is read just before the database
snapshot, so a saga that moves in between would show up as a false FAIL.

Checks are grouped by the definition-of-done (DoD) row they prove. Lines starting with
SUMMARY are what harness/run_all.sh reads.

--results harness/out/results.jsonl (after a load run, once quiet) adds the check that
every reservation a shopper abandoned has expired.

Other modes, used by run_all.sh:
  --wait-orders N --wait-held H --timeout S
                                return as soon as N orders and H HELD reservations exist,
                                or after S seconds
  --wait-quiet S --since EPOCH  wait until nothing is reserved and every saga is terminal,
                                at most S seconds after EPOCH (--killed names the dead
                                replica; --results adds what was HELD at the kill and
                                requires quiet within --ttl + 30 s of the last hold
                                that was left to expire)
  --explain-sample N            GET /orders/{id}/allocation for N CONFIRMED orders
"""
import argparse
import asyncio
import json
import random
import sys
import time
from pathlib import Path

import asyncpg
import httpx

from harness.datagen import DEFAULT_BASE_URL, DEFAULT_DB_URL, DEFAULT_PAYMENT_URL

TERMINAL = "('CONFIRMED', 'PAYMENT_DECLINED', 'PAYMENT_FAILED', 'FAILED_REFUNDED', 'MANUAL_REVIEW')"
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

# Each check is (name, query that returns one row per violation).

# DoD 1: stock adds up, and orders, sagas and reservations agree.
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
    (
        "orders.status = sagas.step",
        "SELECT o.id, o.status, s.step FROM orders o FULL JOIN sagas s ON s.order_id = o.id"
        " WHERE o.status IS DISTINCT FROM s.step",
    ),
    (
        "each order's reservation is in the matching state",
        """
        SELECT o.id, o.status AS order_status, r.status AS reservation_status
        FROM orders o LEFT JOIN reservations r ON r.id = o.reservation_id
        WHERE r.status IS DISTINCT FROM CASE o.status
            WHEN 'CONFIRMED' THEN 'CONSUMED'
            WHEN 'PAYMENT_DECLINED' THEN 'RELEASED'
            WHEN 'PAYMENT_FAILED' THEN 'RELEASED'
            WHEN 'FAILED_REFUNDED' THEN 'RELEASED'
            ELSE 'IN_CHECKOUT'
        END
        """,
    ),
]

# DoD 2, the stock half. Safety stock needs no query of its own: it is never put in a
# bucket, so with row 1's totals and CHECK (>= 0) no node can go below it (by construction).
# What can be checked: stock was taken exactly where the allocator decided to take it.
ALLOCATION_CHECKS = [
    (
        "each reservation holds stock exactly at the nodes its allocation chose",
        """
        WITH held AS (
            SELECT reservation_id, array_agg(DISTINCT node_id ORDER BY node_id) AS nodes
            FROM reservation_lines GROUP BY reservation_id
        ), chosen AS (
            SELECT reservation_id,
                   ARRAY(SELECT DISTINCT c->>'node' AS node FROM jsonb_array_elements(d.chosen) c
                         ORDER BY node) AS nodes
            FROM allocation_decisions d
        )
        SELECT reservation_id, held.nodes AS held_at, chosen.nodes AS chosen
        FROM held FULL JOIN chosen USING (reservation_id)
        WHERE held.nodes IS DISTINCT FROM chosen.nodes
        """,
    ),
    (
        "shipments = reserved lines for CONFIRMED orders, none for others",
        """
        WITH ordered AS (
            SELECT o.id AS order_id, l.node_id, l.sku, SUM(l.qty) AS qty
            FROM orders o JOIN reservation_lines l ON l.reservation_id = o.reservation_id
            WHERE o.status = 'CONFIRMED'
            GROUP BY o.id, l.node_id, l.sku
        ), shipped AS (
            SELECT s.order_id, s.node_id, l.sku, SUM(l.qty) AS qty
            FROM shipments s JOIN shipment_lines l ON l.shipment_id = s.id
            GROUP BY s.order_id, s.node_id, l.sku
        )
        SELECT order_id, node_id, sku, ordered.qty AS ordered, shipped.qty AS shipped
        FROM ordered FULL JOIN shipped USING (order_id, node_id, sku)
        WHERE ordered.qty IS DISTINCT FROM shipped.qty
        """,
    ),
    (
        "order amount = reserved qty x price",
        """
        SELECT o.id, o.amount_minor, SUM(l.qty * s.price_minor) AS from_lines
        FROM orders o
        LEFT JOIN reservation_lines l ON l.reservation_id = o.reservation_id
        LEFT JOIN skus s ON s.id = l.sku
        GROUP BY o.id, o.amount_minor
        HAVING o.amount_minor IS DISTINCT FROM SUM(l.qty * s.price_minor)
        """,
    ),
]

# DoD 4: nothing is left for a person, and nothing is stuck.
RECOVERY_CHECKS = [
    ("no MANUAL_REVIEW order", "SELECT id, amount_minor FROM orders WHERE status = 'MANUAL_REVIEW'"),
    (
        "no saga non-terminal for over 6 min",
        f"SELECT o.id, o.status, o.created_at FROM orders o"
        f" WHERE o.status NOT IN {TERMINAL} AND o.created_at < now() - interval '6 minutes'",
    ),
]

SQL_CHECKS_BY_DOD = {1: STOCK_CHECKS, 2: ALLOCATION_CHECKS, 4: RECOVERY_CHECKS}

# DoD 1, after a load: $1 = reservations that shoppers made and then walked away from.
# That their stock came back is what the per-bucket reserved check shows.
ABANDONED_CHECK = "every abandoned reservation: EXPIRED, never ordered"
ABANDONED_SQL = """
    SELECT a.id, r.status, o.id AS order_id
    FROM unnest($1::uuid[]) AS a(id)
    LEFT JOIN reservations r ON r.id = a.id
    LEFT JOIN orders o ON o.reservation_id = a.id
    WHERE r.status IS DISTINCT FROM 'EXPIRED' OR o.id IS NOT NULL
"""


def abandoned_reservations(results: Path) -> list[str]:
    """From the load's results: the ids of the reservations that were never checked out."""
    records = [json.loads(line) for line in results.read_text().splitlines()]
    return [r["reservation_id"] for r in records if r["flow"] == "abandoned" and r["final_status"] == "HELD"]


async def abandoned_check(conn: asyncpg.Connection, ids: list[str]) -> tuple[str, list]:
    rows = await conn.fetch(ABANDONED_SQL, ids)
    if not ids:
        rows = [{"problem": "the results hold no abandoned reservation, so nothing was proven"}]
    return ABANDONED_CHECK, rows


async def fetch_charges(payment_url: str) -> list[dict]:
    """Every charge the PSP knows: {key, status, amount, refunded}. key = order_id."""
    async with httpx.AsyncClient(base_url=payment_url, timeout=30) as client:
        response = await client.get("/charges")
        response.raise_for_status()
        return response.json()["charges"]


async def payment_checks(conn: asyncpg.Connection, charges: list[dict]) -> list[tuple[str, list]]:
    """DoD #2: every charge maps to one CONFIRMED order or was refunded, and back; a
    PAYMENT_FAILED order was never charged and never shipped."""
    orders = {str(row["id"]): row for row in await conn.fetch("SELECT id, status, amount_minor FROM orders")}
    status_of = {order_id: row["status"] for order_id, row in orders.items()}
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
    wrong_amount = [
        {"order_id": key, "charged": c["amount"], "order": orders[key]["amount_minor"]}
        for key, c in charged.items()
        if key in orders and c["amount"] != orders[key]["amount_minor"]
    ]
    # The PSP said NOT_CHARGED and the stock went back: no money may have moved, and
    # nothing may have shipped.
    shipped = {str(row["order_id"]) for row in await conn.fetch("SELECT DISTINCT order_id FROM shipments")}
    failed_but_charged_or_shipped = [
        {"order_id": order_id, "charge": charged.get(order_id), "shipped": order_id in shipped}
        for order_id, status in status_of.items()
        if status == "PAYMENT_FAILED" and (order_id in charged or order_id in shipped)
    ]
    return [
        ("every CHARGED charge: one CONFIRMED order, or refunded", charge_without_order),
        ("every CONFIRMED order: exactly one unrefunded charge", confirmed_without_charge),
        ("every charge is for the order's amount", wrong_amount),
        ("every PAYMENT_FAILED order: no charge, no shipments", failed_but_charged_or_shipped),
    ]


async def run_checks_by_dod(
    db_url: str, payment_url: str, abandoned: list[str] | None = None
) -> dict[int, list[tuple[str, list]]]:
    """{DoD row: [(check name, violating rows)]}. All database checks read one snapshot."""
    charges = await fetch_charges(payment_url)
    conn = await asyncpg.connect(db_url)
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            results = {
                row: [(name, await conn.fetch(sql)) for name, sql in checks]
                for row, checks in SQL_CHECKS_BY_DOD.items()
            }
            results[2] += await payment_checks(conn, charges)
            if abandoned is not None:
                results[1].append(await abandoned_check(conn, abandoned))
    finally:
        await conn.close()
    return results


async def run_checks(db_url: str, payment_url: str = DEFAULT_PAYMENT_URL) -> list[tuple[str, list]]:
    """[(check name, violating rows)] for every check."""
    by_dod = await run_checks_by_dod(db_url, payment_url)
    return [result for results in by_dod.values() for result in results]


def print_table(results: list[tuple[str, list]]) -> None:
    width = max(len(name) for name, _ in results)
    print(f"{'check':<{width}}  result  violations")
    for name, rows in results:
        print(f"{name:<{width}}  {'FAIL' if rows else 'PASS':<6}  {len(rows)}")
        for row in rows[:SAMPLE_ROWS]:
            print(f"    {dict(row)}")


async def totals(db_url: str, payment_url: str) -> dict[int, str]:
    """One line of context per DoD row, so a PASS shows how much it actually covered."""
    charges = await fetch_charges(payment_url)
    conn = await asyncpg.connect(db_url)
    try:
        stock = await conn.fetchrow(
            "SELECT count(DISTINCT sku) AS skus, count(DISTINCT (sku, node_id)) AS pairs,"
            " SUM(available) AS available, SUM(reserved) AS reserved, SUM(sold) AS sold FROM stock_buckets"
        )
        orders = await conn.fetch("SELECT status, count(*) AS n FROM orders GROUP BY status")
    finally:
        await conn.close()
    count = {row["status"]: row["n"] for row in orders}
    charged = [c for c in charges if c["status"] == "CHARGED"]
    return {
        1: f"{stock['skus']} SKUs, {stock['pairs']} (sku,node): sold {stock['sold']} + reserved"
           f" {stock['reserved']} + available {stock['available']}",
        2: f"safety stock kept by construction (buckets hold sellable stock only; row 1 checks the totals);"
           f" {sum(count.values())} orders, {count.get('CONFIRMED', 0)} CONFIRMED,"
           f" {count.get('PAYMENT_FAILED', 0)} PAYMENT_FAILED;"
           f" {len(charged)} charges, {sum(c['refunded'] for c in charged)} refunded",
        4: f"MANUAL_REVIEW {count.get('MANUAL_REVIEW', 0)}",
    }


async def check_all(db_url: str, payment_url: str, results_file: Path | None) -> bool:
    abandoned = None if results_file is None else abandoned_reservations(results_file)
    by_dod = await run_checks_by_dod(db_url, payment_url, abandoned)
    print_table([result for results in by_dod.values() for result in results])
    context = await totals(db_url, payment_url)
    if abandoned is not None:
        left = len(dict(by_dod[1])[ABANDONED_CHECK])
        context[1] += f"; abandoned reservations: {len(abandoned)}, not EXPIRED: {left}"
    for row, results in by_dod.items():
        failed = [f"{name} ({len(rows)})" for name, rows in results if rows]
        detail = f"{len(results) - len(failed)}/{len(results)} checks; {context[row]}"
        if failed:
            detail += "; failed: " + ", ".join(failed)
        manual = [str(r["id"]) for name, rows in results if name == "no MANUAL_REVIEW order" for r in rows]
        if manual:
            detail += "; MANUAL_REVIEW orders: " + " ".join(manual)
        print(f"SUMMARY dod{row} {'FAIL' if failed else 'PASS'} {detail}")
    return not any(rows for results in by_dod.values() for _, rows in results)


# ---------------------------------------------------------------- waiting

TRIGGER_SQL = """
    SELECT (SELECT count(*) FROM orders) AS orders,
           (SELECT count(*) FROM reservations WHERE status = 'HELD') AS held
"""


async def wait_trigger(db_url: str, orders: int, held: int, timeout_s: float) -> bool:
    """Until `orders` orders AND `held` HELD reservations exist, or the time is up.

    It only times the kill, so it never fails the script; its SUMMARY line says whether
    the condition was met.
    """
    conn = await asyncpg.connect(db_url)
    started = time.monotonic()
    try:
        while True:
            seen = await conn.fetchrow(TRIGGER_SQL)
            waited = time.monotonic() - started
            met = seen["orders"] >= orders and seen["held"] >= held
            if met or waited >= timeout_s:
                break
            await asyncio.sleep(0.05)
    finally:
        await conn.close()
    print(f"SUMMARY trigger {'PASS' if met else 'FAIL'} kill triggered after {waited:.1f} s with"
          f" {seen['orders']} orders and {seen['held']} HELD reservations (wanted {orders} and {held})")
    return True


QUIET_SQL = f"""
    SELECT (SELECT COALESCE(SUM(reserved), 0) FROM stock_buckets) AS reserved,
           (SELECT count(*) FROM sagas WHERE step NOT IN {TERMINAL}) AS open_sagas
"""

# Sagas whose lease the killed replica still held, and when the last of them finished.
# clock_timestamp() - $3 turns the database's timestamps into the harness's clock.
TAKEOVER_SQL = f"""
    SELECT count(DISTINCT t.order_id) AS sagas,
           count(DISTINCT f.order_id) AS finished,
           EXTRACT(EPOCH FROM max(f.at))::float8 - $3 - $2 AS last_finished_s
    FROM saga_log t
    LEFT JOIN saga_log f ON f.order_id = t.order_id AND f.to_step IN {TERMINAL}
                        AND f.from_step IS DISTINCT FROM f.to_step
    -- owner tokens are "<replica>:<8 hex>"; the replica is the part before the colon
    WHERE t.detail->>'event' = 'takeover' AND split_part(t.detail->>'previous_owner', ':', 1) = $1
      -- 1 s of slack for the error in estimating the database's clock
      AND EXTRACT(EPOCH FROM t.at)::float8 - $3 >= $2 - 1
"""


# The taken-over saga that finished last, and every saga_log row of it, so a slow
# recovery can be explained from the report alone (the data is reseeded afterwards).
SLOWEST_TAKEOVER_SQL = f"""
    SELECT f.order_id, s.attempts, s.last_error
    FROM saga_log t
    JOIN saga_log f ON f.order_id = t.order_id AND f.to_step IN {TERMINAL}
                   AND f.from_step IS DISTINCT FROM f.to_step
    JOIN sagas s ON s.order_id = t.order_id
    WHERE t.detail->>'event' = 'takeover' AND split_part(t.detail->>'previous_owner', ':', 1) = $1
      AND EXTRACT(EPOCH FROM t.at)::float8 - $3 >= $2 - 1
    ORDER BY f.at DESC LIMIT 1
"""
SAGA_LOG_SQL = """
    SELECT EXTRACT(EPOCH FROM at)::float8 - $3 - $2 AS after_kill_s, from_step, to_step, actor, detail
    FROM saga_log WHERE order_id = $1 ORDER BY id
"""


async def slowest_takeover(conn: asyncpg.Connection, killed: str, since: float, db_ahead_s: float) -> list[str]:
    """Lines: the slowest taken-over saga's log, times in seconds after the kill."""
    saga = await conn.fetchrow(SLOWEST_TAKEOVER_SQL, killed, since, db_ahead_s)
    if saga is None:
        return []
    lines = [f"slowest taken-over saga {saga['order_id']}: attempts {saga['attempts']},"
             f" last_error {saga['last_error']!r}"]
    for row in await conn.fetch(SAGA_LOG_SQL, saga["order_id"], since, db_ahead_s):
        lines.append(f"  {row['after_kill_s']:7.1f} s  {row['from_step'] or '-':<16} -> {row['to_step']:<16}"
                     f" {row['actor']:<14} {row['detail']}")
    return lines


# HELD at the moment of the kill, worked out afterwards from the database's timestamps: the
# reservation existed, had not expired, and checkout had not yet created its order.
HELD_AT_SQL = """
    SELECT count(*) FROM reservations r LEFT JOIN orders o ON o.reservation_id = r.id
    WHERE EXTRACT(EPOCH FROM r.created_at)::float8 - $2 <= $1
      AND EXTRACT(EPOCH FROM r.expires_at)::float8 - $2 > $1
      AND (o.id IS NULL OR EXTRACT(EPOCH FROM o.created_at)::float8 - $2 > $1)
"""


async def holds_report(
    conn: asyncpg.Connection, results_file: Path, since: float, db_ahead_s: float
) -> tuple[bool, str]:
    """(holds existed at the kill and every abandoned one has expired, the evidence)."""
    abandoned = abandoned_reservations(results_file)
    held = await conn.fetchval(HELD_AT_SQL, since, db_ahead_s)
    expired = await conn.fetchval(
        "SELECT count(*) FROM reservations WHERE id = ANY($1::uuid[]) AND status = 'EXPIRED'", abandoned
    )
    ok = held > 0 and len(abandoned) > 0 and expired == len(abandoned)
    return ok, (f"HELD reservations at the kill: {held}; abandoned reservations created: {len(abandoned)},"
                f" expired by the sweeper: {expired}")


# The newest hold that nobody checked out: the last one that had to wait for its TTL.
LAST_HOLD_SQL = "SELECT EXTRACT(EPOCH FROM max(created_at))::float8 FROM reservations WHERE status = 'EXPIRED'"
AFTER_LAST_HOLD_SLACK_S = 30  # on top of the TTL: sweeper tick, plus sagas still settling


async def last_hold_report(
    conn: asyncpg.Connection, quiet_at: float, db_ahead_s: float, ttl_s: float
) -> tuple[bool, str]:
    """(quiet came within TTL + 30 s of the last hold left to expire, the evidence)."""
    created = await conn.fetchval(LAST_HOLD_SQL)
    if created is None:
        return False, "no hold was left to expire"
    after_s = quiet_at - (created - db_ahead_s)
    limit_s = ttl_s + AFTER_LAST_HOLD_SLACK_S
    return after_s <= limit_s, (
        f"quiet {after_s:.1f} s after the last hold left to expire was created"
        f" (limit TTL + {AFTER_LAST_HOLD_SLACK_S} = {limit_s:.0f} s)"
    )


async def wait_quiet(
    db_url: str, limit_s: float, since: float, killed: str, results_file: Path | None, ttl_s: float
) -> bool:
    """DoD 4: reserved = 0 and no saga still open, within limit_s of the kill.

    The quiet time is when this wait first sees it, so it is never understated.
    """
    conn = await asyncpg.connect(db_url)
    try:
        next_report = 0.0
        while True:
            state = await conn.fetchrow(QUIET_SQL)
            elapsed = time.time() - since
            quiet = state["reserved"] == 0 and state["open_sagas"] == 0
            if quiet or elapsed >= limit_s:
                break
            if elapsed >= next_report:
                print(f"t+{elapsed:.0f} s: reserved={state['reserved']} open sagas={state['open_sagas']}", flush=True)
                next_report = elapsed + 15
            await asyncio.sleep(0.5)
        db_ahead_s = await conn.fetchval("SELECT EXTRACT(EPOCH FROM clock_timestamp())::float8") - time.time()
        taken = await conn.fetchrow(TAKEOVER_SQL, killed, since, db_ahead_s)
        for line in await slowest_takeover(conn, killed, since, db_ahead_s):
            print(line)
        holds_ok, holds, last_ok, last_hold = True, "", True, ""
        if results_file is not None:
            holds_ok, holds = await holds_report(conn, results_file, since, db_ahead_s)
            last_ok, last_hold = await last_hold_report(conn, since + elapsed, db_ahead_s, ttl_s)
    finally:
        await conn.close()
    ok = quiet and elapsed <= limit_s and holds_ok and last_ok
    detail = f"quiet {elapsed:.1f} s after the kill (limit {limit_s:.0f} s, margin {limit_s - elapsed:.1f} s)"
    if last_hold:
        detail += f"; {last_hold}"
    detail += (
        f"; reserved={state['reserved']}, open sagas={state['open_sagas']};"
        f" sagas taken over from {killed}: {taken['sagas']}"
    )
    if taken["sagas"]:
        detail += f", {taken['finished']} of them final"
    if taken["finished"]:
        detail += f", the last one {taken['last_finished_s']:.0f} s after the kill"
    if holds:
        detail += f"; {holds}"
    print(f"SUMMARY quiet {'PASS' if ok else 'FAIL'} {detail}")
    return ok


# ---------------------------------------------------------------- explanation API

async def explain_problem(client: httpx.AsyncClient, conn: asyncpg.Connection, order_id) -> str | None:
    """None if the order's explanation is served and names exactly the nodes that shipped."""
    response = await client.get(f"/orders/{order_id}/allocation")
    if response.status_code != 200:
        return f"HTTP {response.status_code}"
    body = response.json()
    missing = {"chosen", "rejected", "greedy", "search"} - body.keys()
    if missing:
        return f"missing {sorted(missing)}"
    rows = await conn.fetch("SELECT node_id FROM shipments WHERE order_id = $1", order_id)
    chosen = sorted(row["node"] for row in body["chosen"])
    shipped = sorted(row["node_id"] for row in rows)
    return None if chosen == shipped else f"explains {chosen} but shipped from {shipped}"


async def explain_sample(db_url: str, base_url: str, count: int, seed: int) -> bool:
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch("SELECT id FROM orders WHERE status = 'CONFIRMED' ORDER BY id")
        sample = random.Random(seed).sample([row["id"] for row in rows], min(count, len(rows)))
        problems = []
        async with httpx.AsyncClient(base_url=base_url, timeout=15) as client:
            for order_id in sample:
                problem = await explain_problem(client, conn, order_id)
                if problem:
                    problems.append(f"{order_id}: {problem}")
    finally:
        await conn.close()
    for line in problems[:SAMPLE_ROWS]:
        print(line)
    ok = bool(sample) and not problems
    print(f"SUMMARY explain {'PASS' if ok else 'FAIL'} {len(sample) - len(problems)}/{len(sample)} sampled"
          f" CONFIRMED orders (of {len(rows)}): 200, nodes match the shipments")
    return ok


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    parser.add_argument("--payment-url", default=DEFAULT_PAYMENT_URL)
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--seed", type=int, default=42)
    mode = parser.add_mutually_exclusive_group()
    parser.add_argument("--results", type=Path, help="the load's results.jsonl: check its abandoned holds")
    mode.add_argument("--wait-orders", type=int, metavar="N")
    mode.add_argument("--wait-quiet", type=float, metavar="SECONDS")
    mode.add_argument("--explain-sample", type=int, metavar="N")
    parser.add_argument("--wait-held", type=int, default=0, metavar="H", help="for --wait-orders")
    parser.add_argument("--timeout", type=float, default=10, help="for --wait-orders")
    parser.add_argument("--since", type=float, help="for --wait-quiet: epoch time of the kill")
    parser.add_argument("--ttl", type=float, default=300, help="for --wait-quiet: the stack's RESERVATION_TTL_S")
    parser.add_argument("--killed", default="app1", help="for --wait-quiet")
    args = parser.parse_args()
    if args.wait_orders is not None:
        job = wait_trigger(args.db_url, args.wait_orders, args.wait_held, args.timeout)
    elif args.wait_quiet is not None:
        job = wait_quiet(
            args.db_url, args.wait_quiet, args.since or time.time(), args.killed, args.results, args.ttl
        )
    elif args.explain_sample is not None:
        job = explain_sample(args.db_url, args.base_url, args.explain_sample, args.seed)
    else:
        job = check_all(args.db_url, args.payment_url, args.results)
    sys.exit(0 if asyncio.run(job) else 1)


if __name__ == "__main__":
    main()
