# Aptos P1: Design

## 1. Hard core

- **No oversell, no global lock.** Two replicas must never sell the same unit.
- **Unknown payments.** A timeout does not say whether the customer was charged.
- **External payment.** Payment can't join a database transaction, so checkout is a saga with compensations.
- **Allocation.** Shipping each line from its nearest node splits orders. This is set cover.

## 2. Assumptions

- One region; INR in integer paise.
- Distance is haversine, compared in integer metres; the API shows km (1 dp).
- POS is out of scope; safety stock protects it.
- The PSP supports idempotency keys and status lookup.
- Carts have 1–30 lines. Clients retry with the same key.
- All time comparisons use Postgres `now()`.

## 3. Components

```mermaid
flowchart LR
  C[Client] --> N[nginx :8080] --> A[app1 / app2]
  A --> PG[(Postgres 16)]
  A --> PSP[mock_payment :9000]
```

nginx round-robins, never retries a POST, and re-resolves replica addresses every 5 s, so a replica that is killed and restarted on a new IP is found again without restarting nginx. Each replica runs a sweeper and saga recovery every second. Migrations run once, before the replicas start.

## 4. Data model and invariants

`stock_buckets(sku, node_id, shard, available, reserved, sold)` holds sellable stock only, and all counts are `>= 0`. Safety stock stays in `stock_meta`, so online orders can't touch it. For example, S7 has 3 on hand and safety stock 2, so its `initial_sellable` is 1. `reservation_lines` records the exact bucket and shard each line holds (primary key: reservation, SKU, node, shard). In `GET /inventory/{sku}`, `on_hand` is `available + reserved + safety_stock`: sold units have left the node.

Two invariants:

1. Per (sku, node): `SUM(available + reserved + sold) = initial_sellable`.
2. Per bucket: `reserved` = Σ lines of HELD/IN_CHECKOUT reservations, and `sold` = Σ lines of CONSUMED reservations.

A double release passes check 1 but fails check 2.

## 5. Consistency model

```sql
UPDATE stock_buckets SET available = available - $4, reserved = reserved + $4
WHERE sku = $1 AND node_id = $2 AND shard = $3 AND available >= $4;
```

Under READ COMMITTED, a second writer waits on the row lock:

- If the first transaction commits, Postgres re-checks the WHERE on the new row (EvalPlanQual).
- If it rolls back, the update proceeds on the original row.

Either way, only one writer gets the last unit. An update that touches 0 rows rolls back the whole transaction.

Every writer follows one lock order: reservation rows first (ordered by id when waiting on several), then bucket rows sorted by `(sku, node_id, shard)`. The rule that matters: a transaction only ever **waits** for a bucket that is greater than every bucket it holds, so no wait cycle can form. That covers reserve, release, sell, refund, the sweeper (which sums per bucket first) and rebalance (which first locks the pair's `stock_meta` row, which nothing else locks). Pairs are sorted in the application, because the database collation could order IDs differently; shards inside a pair are integers, so SQL `ORDER BY shard` agrees. Decrements run as late as possible to keep hot-row locks short.

One Postgres detail shapes the sharded path (section 11): an UPDATE or `FOR UPDATE` whose re-check fails still keeps the row locked until the transaction ends. Only `ROLLBACK TO SAVEPOINT` releases it. A test pins this.

I rejected two alternatives:

- **A global lock** would serialize unrelated SKUs.
- **SERIALIZABLE** turns contention into aborts.

**Reserve.** Allocate on an unlocked snapshot, then run one transaction: key row → reservation → decrements → lines → allocation decision → DONE. A lost race rolls back and retries on a fresh snapshot after a random 5–25 ms pause, 5 attempts in all; then a 409 is stored in its own transaction. So under extreme contention a cart can be refused while stock remains elsewhere.

**Expiry.** The sweeper releases up to 200 expired HELD rows per transaction, oldest first, using `FOR UPDATE SKIP LOCKED` (it never waits, so its order cannot deadlock). It never touches IN_CHECKOUT. If a bucket refuses a release, the batch rolls back and is redone one reservation per transaction. The bad one is logged as an error and stays HELD; the rest expire.

## 6. Idempotency

- **Key.** `Idempotency-Key` is required; a missing key gets 400.
- **Scope.** `(endpoint, key)`. Express checkout reserves under the endpoint `checkout:reserve`.
- **Hash.** sha256 of canonical JSON: sorted keys, duplicate SKUs merged, lines sorted by sku, lat/lon to 6 dp. A different hash for the same key gets 422.
- **Replay.** A finished key is answered from its stored row before any allocation work. The insert of the key row remains the real guard.
- **Reservations.** A duplicate blocks on the key row, then reads the stored response. 409s are stored too.
- **Checkout.** A duplicate polls for up to 10 s. If the original is still running, it gets 202 with the same order_id.
- **Second checkout on one reservation.** A new key for a reservation already in checkout gets 409 RESERVATION_IN_CHECKOUT with that order_id.

## 7. Checkout saga

Tx A runs three steps in one transaction:

1. Insert the key row as IN_PROGRESS.
2. Move the reservation HELD→IN_CHECKOUT if `expires_at > now()`. Otherwise return 409.
3. Insert the order and the saga, with step RESERVED and a new owner token.

Every step change goes through `transition()`, one transaction:

```sql
UPDATE sagas SET step = $new, lease_until = now() + $lease
WHERE order_id = $1 AND step = $expected AND owner = $my_token;
```

`first_psp_attempt_at` is set once and never reset. The same transaction applies the stock effects and updates `orders.status` and `saga_log`. On a terminal step it also stores the idempotency response. If the update touches 0 rows, this acquisition has lost ownership and stops.

`owner` is a fencing token, fresh for every acquisition: Tx A and each recovery claim write `"<replica>:<8 random hex>"`, and every guarded write (transition, heartbeat, park) compares with that exact token. So even two coroutines in one process, or a restarted replica with the same name, can never both pass the guard; the step guard is a second check, not the only one. `saga_log.actor` records the token.

| Step | Action | Next |
|---|---|---|
| RESERVED | → PAYMENT_PENDING, then charge (key = order_id) | PAID, PAYMENT_DECLINED (release), or PAYMENT_UNKNOWN + PARK |
| PAYMENT_PENDING (resumed), PAYMENT_UNKNOWN | `resolve_payment` | PAID, PAYMENT_DECLINED, PARK, or MANUAL_REVIEW |
| PAID | one tx: reserved → sold, shipments, CONSUMED | CONFIRMED |
| PAID, sell guard fails | → REFUNDING, then refund | guarded release → FAILED_REFUNDED |
| REFUNDING (resumed) | refund again | guarded release → FAILED_REFUNDED |

- **Terminal steps:** CONFIRMED, PAYMENT_DECLINED, FAILED_REFUNDED and MANUAL_REVIEW. MANUAL_REVIEW keeps the stock held and flags the order. The harness fails if any exist.
- **PARK:** a guarded update sets `owner = NULL` and `lease_until = now() + backoff`. The backoff is the time already waited since the first charge, clamped to 1–10 s, so it roughly doubles without a counter. The handler returns 202 and recovery takes over.
- **Releases:** decline and refund release buckets only if the guarded `IN_CHECKOUT → RELEASED` update touched a row; otherwise the stock was already released.
- **PSP calls:** no DB connection is held across a PSP call. The lease is renewed just before it, and each call has one total time budget (`PAYMENT_TIMEOUT_S`, connection wait included).
- **Refused release:** if a decline or refund finds a bucket holding less reserved stock than the lines say (corruption), retrying cannot help. The transaction rolls back, the saga goes to MANUAL_REVIEW with the stock still held, and an ERROR is logged.
- **Refunds:** only when a sell guard fails. A transient DB error leaves the saga at PAID.
- **HTTP:** 201 confirmed, 402 declined, 409 conflict or FAILED_REFUNDED, 404 unknown reservation, 202 unknown, parked or manual review. order_id is in the body whenever an order exists.
- **Final answer:** the terminal transition finds the key row by `resource_id = order_id` (unique per checkout order). A 409 for a second key keeps `resource_id` NULL, so it is never overwritten.

## 8. Payment unknown

`resolve_payment` calls `GET /charges/{order_id}` and acts on the status:

| Status | Action |
|---|---|
| CHARGED | → PAID |
| DECLINED | release |
| PENDING | PARK |
| NOT_FOUND | charge again with the **same** key |

Releasing on NOT_FOUND would be wrong. NOT_FOUND means "not recorded yet", and the original charge may still be in flight. If it landed after a release, it would bill a customer whose units were resold. A same-key charge merges with the original and gets a definite answer. If the payment is still pending or the PSP is unreachable 120 s after the first attempt (`UNKNOWN_MAX_AGE_S`), the saga goes to MANUAL_REVIEW. A definite answer is always applied, however late.

## 9. Crash recovery

Persisted: the saga row (with the first PSP attempt time), reservation_lines, order_id (the PSP and refund key) and saga_log.

Every second, each replica claims up to 50 non-terminal sagas with `lease_until < now()` (`FOR UPDATE SKIP LOCKED`), under a new owner token. It resumes each one from its persisted step. SKIP LOCKED is only for throughput; the guarded transition is what gives exclusivity. `attempts` counts only takeovers from a non-NULL owner, so waking a parked saga is not one. A takeover also writes a saga_log row with `from_step = to_step`. Claimed sagas are driven concurrently, so slow PSP calls cannot outlive the later leases in a batch.

Execution is at-least-once, and every effect is idempotent: deduped by the client key, the guarded transition, or order_id at the PSP. So resuming twice is safe.

## 10. Allocation

Greedy (for each line, the nearest node that holds the full quantity) splits the brief's order across W1 and S7, but W2 holds all three lines. A plan is a set of nodes, and every plan is compared on the key `(shipments, total_metres, sorted node ids)`. Integer metres make ties exact, and the ids make the best plan unique.

1. **Split pre-pass.** A line no single node can fill is filled nearest-first. Those nodes are in every plan, so any other line they hold in full rides along at no cost.
2. **Candidates.** Nodes that fill at least one remaining line in full.
3. **Dominance.** Drop node A if node B fills a superset of A's lines and `(B.dist, B.id) < (A.dist, A.id)`. Swapping A for B always gives a strictly better plan, so the best plan never contains A. Of two identical nodes, the smaller id stays.
4. **Search.** Iterative deepening on k = 1, 2, …. The DFS branches on the line with the fewest candidates, nearest node first. A plan containing an earlier sibling has already been searched, so that sibling is skipped. It prunes when a branch would need more than k nodes, or when it is strictly farther than the best plan at this level (equal distance is still compared on ids).

Greedy's plan seeds the distance bound at its own level, but only as a bound. A level counts as solved when the DFS reaches any complete cover, even one that only equals greedy. The first level searched to the end with a cover has the fewest shipments; `k_optimal` is reported only then.

The budget is 50,000 expansions or 25 ms from the start of the call. When it runs out, the better of the best plan found and greedy wins, so the result is never worse than greedy. The result is optimal when `bound_hit = false` and no line was split. With a split line, it is optimal given the pre-pass nodes.

## 11. Hot-SKU sharding and explanation API

`shard_count > 1` splits a pair's sellable stock evenly over several bucket rows. The allocator sees the sum. A pair with one bucket row keeps the plain conditional UPDATE. A pair with several reserves in up to three steps, under one savepoint:

| Step | SQL | Waits? |
|---|---|---|
| 1. Probe | UPDATE the shard picked by `... available >= q ORDER BY random() LIMIT 1 FOR UPDATE SKIP LOCKED` | Never |
| 2. Targeted wait | UPDATE one random shard that the snapshot shows with `available >= q` | On that one row |
| 3. Full fallback | `SELECT ... WHERE available > 0 ORDER BY shard FOR UPDATE`, take from the lowest shards, one line per shard | In shard order |

A miss in step 1 or 2 does `ROLLBACK TO SAVEPOINT`, which drops any lock the miss left behind, so steps 2 and 3 start holding no shard of the pair. That keeps the wait rule from section 5. Rolling back keeps the savepoint, so all three steps reuse one. Still short after step 3 → the normal lost-race retry. Release and sell use the shard recorded in `reservation_lines`.

A false OUT_OF_STOCK remains possible only as before: the 5 retries all lose to churn (a stale snapshot, or a concurrent rebalance adding rows the fallback's snapshot cannot see). Fragmentation alone no longer causes one.

`POST /admin/skus/{sku}/shards {node_id, count}` rebalances in one transaction. It locks `stock_meta`, then every bucket of the pair in shard order, and spreads the total `available` evenly over shards `0..count-1`. Reserved and sold never move. Shards `>= count` get `available = 0`; they are deleted only if they then hold nothing. The answer lists each shard before and after.

Benchmark (`harness/out/hot_sku.md`): 2,000 concurrent reserves of one SKU, 1 vs 8 shards, 3 runs each. Through nginx, throughput rose 37% (635 → 871/s) and p95 fell from 2.84 s to 2.07 s; sessions waiting on a row lock fell from 18 to 5. At 8 shards, 36% of reserves were probe hits, 64% targeted waits and none needed the full fallback. Called without HTTP, the same code gained 51% (1,270 → 1,921/s). At 8 shards the single-process sender is at a full core in both modes, so both gains are lower bounds. The gain grows with the time a row stays locked: when the direct calls were made from the host, through Docker's port forwarding, one shard managed only 489/s and the gain was 187%.

Every harness script runs in a container on the compose network, so the host needs only Docker, make and bash. Load sent from the host broke Docker Desktop's port forwarding under thousands of new connections.

`GET /{reservations|orders}/{id}/allocation` returns the explanation stored in `allocation_decisions` by the reserve transaction: the chosen nodes with their lines, the greedy plan, and the search stats (`k_optimal`, `expansions`, `elapsed_ms`, `bound_hit`, `reasons_exact`, `split_lines`). `reasons_exact` is false when the search hit its budget, so the rejection reasons are then not proven. The snapshot query returns every node that stocks a cart SKU, including ones with 0 sellable, together with its safety stock. Every node that does not ship gets one reason, checked in this order:

| Reason | Meaning |
|---|---|
| `safety_stock_protected` | Fills no line in full, but would if its safety stock were sellable. |
| `insufficient_sellable` | Fills no line in full. |
| `dominated` | A nearer node (`by`) fills every line it does. |
| `longer_distance` | It could take over all the lines of one chosen node (`instead_of`) one-for-one, keeping the shipment count; the search found that plan no better (proven only when `bound_hit = false`). |
| `more_shipments` | Swapping it one-for-one for any chosen node leaves lines uncovered. |

The last two are claims about swapping one node for another, not about every possible plan. They cost no second search.

## 12. Failure modes

`CRASH_AT=<point>` sends SIGKILL at a named point (test only).

| Failure | Handling |
|---|---|
| kill -9 in reserve tx / Tx A; DB restart | Full rollback, including the key row. The retry re-executes. |
| `after_tx_a`, `after_paid` | The lease expires and recovery resumes the step. |
| `after_payment_pending`, `after_psp_response` | `resolve_payment` runs. NOT_FOUND gets a same-key charge. |
| `in_sell_tx`; transient DB error after PAID | Rollback. The saga stays PAID and recovery retries. No refund. |
| `after_refunding`, `after_refund_response` | Refund again (idempotent), then a guarded release. |
| Corrupt stock row during expiry | Only that reservation stays HELD; the invariant checker reports it. 200 or more such rows would fill the batch and stall expiry. |
| Corrupt stock row during decline or refund | MANUAL_REVIEW, stock held, ERROR logged; no retry loop. |
| Sweeper vs checkout | The row lock orders them. Whichever goes second finds the reservation no longer HELD. |
| Slow replica | Its next guarded write touches 0 rows, so it stops. |
| PSP down | PARK with 1–10 s backoff, then MANUAL_REVIEW after 120 s. |

## 13. Left out on purpose; remaining risk

**Left out:** POS, returns, cancellation, replenishment, carriers, multi-region and tax. Stock receipts would need an adjustments ledger.

**Risks:**

- Everything depends on the PSP's idempotency.
- MANUAL_REVIEW holds stock until a person acts.
- One Postgres primary caps throughput.
- `now()` is the transaction start time, so a checkout that waited on a lock can pass just after expiry.
