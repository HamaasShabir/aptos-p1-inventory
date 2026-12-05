# Aptos P1: Design

## 1. Problem and hard core

The retailer's reservation and allocation engine reserves inventory across warehouses and stores, allocates orders to minimise shipments, and completes checkout safely across two application replicas.

- No oversell: concurrent reservations must never sell more than the available stock, even across replicas.
- Payment is external: checkout is a saga, with guarded state transitions and compensating refunds where necessary.
- Unknown payment outcomes: a timeout does not prove that a charge failed; stock must remain held until the outcome is resolved.
- Allocation is a set-cover problem: choosing the nearest node independently for each line can split an order unnecessarily.

## 2. Assumptions

- The system operates in one region and one currency: INR, stored as integer paise.
- Distances use haversine calculations and are rounded to integer metres for comparisons; the API reports kilometres.
- In-store POS sales are out of scope. Safety stock is reserved for those sales.
- The payment provider supports idempotency keys, status lookup by key, and idempotent refunds.
- Carts contain 1–30 lines, and each SKU has a fixed price.
- Clients retry failed POST requests with the same Idempotency-Key.

## 3. Components

- Client and nginx: clients send requests through nginx on port 8080; nginx round-robins across the replicas and does not retry POST requests.
- app1 and app2: two FastAPI replicas run the API, reservation-expiry sweeper, and saga-recovery worker.
- Postgres 16: the single shared source of truth for inventory, reservations, orders, idempotency records, and saga state.
- mock_payment: an external-PSP stand-in on port 9000, with idempotent charge and refund operations plus charge-status lookup.
- migrate: a one-shot service applies migrations before either application replica starts.

```mermaid
flowchart LR
    client[Client] --> nginx["nginx :8080<br/>round robin, no POST retry"]
    nginx --> app1["app1<br/>API + expiry sweeper + saga recovery"]
    nginx --> app2["app2<br/>API + expiry sweeper + saga recovery"]
    app1 --> pg[("Postgres 16")]
    app2 --> pg
    app1 --> psp["mock_payment :9000"]
    app2 --> psp
    migrate["migrate (one-shot)"] --> pg
```

The saga state diagram and the full architecture diagram are in the README.

## 4. Data model and invariants

Buckets contain sellable stock only. Safety stock lives in stock_meta, outside the buckets, so an online reservation cannot consume it. For example, if S7 has 3 units on hand and 2 are safety stock, only 1 unit enters the sellable buckets.

For each (sku, node), the sum across shards must always satisfy:

```
SUM(available + reserved + sold) = initial_sellable
```

That total alone is not enough to detect every accounting error. Each bucket is also checked against its reservation lines: reserved must equal the quantities in HELD and IN_CHECKOUT reservations, while sold must equal the quantities in CONSUMED reservations. These checks catch double releases and double sells that could leave the overall sum looking valid.

## 5. No oversell

A reservation uses a conditional update on the exact stock bucket:

```sql
UPDATE stock_buckets
SET available = available - $4,
    reserved  = reserved + $4
WHERE sku = $1
  AND node_id = $2
  AND shard = $3
  AND available >= $4;
```

Under PostgreSQL READ COMMITTED, concurrent writers to the same row are serialised by the row lock. If one transaction commits while another is waiting, PostgreSQL re-evaluates the WHERE condition against the updated row version; if the first writer rolls back instead, the waiting update proceeds on the original row. Only one transaction can therefore take the last unit, and CHECK (available >= 0) is a database backstop. If the update affects zero rows, the reservation transaction rolls back and retries from a fresh inventory snapshot, up to five attempts.

The allocator's inventory snapshot is advisory; the conditional update is the final authority. Every bucket writer—reserve, release, sell, sweeper, or rebalance—locks buckets in the same sorted order: (sku, node_id, shard), with the sort done in Python. Batch writers aggregate their changes per bucket before applying them in that order. This consistent lock order, with reservation rows always locked before buckets, prevents cycles between transactions. Stock decrements are delayed until as late as possible in the transaction to keep hot-row locks short. The design needs neither a global lock nor SERIALIZABLE isolation.

## 6. Idempotency

Idempotency is scoped to (endpoint, key), so the same key can be used independently on different endpoints. The request hash is SHA-256 over canonical JSON: object keys are sorted, cart lines are sorted by SKU, quantities are integers, and coordinates are rounded to six decimal places. Reordering the same cart therefore produces the same hash; reusing a key with a different body returns 422.

For reservations, the idempotency row is written in the same transaction as the endpoint's effects. A concurrent duplicate blocks on the unique index. Once the first transaction commits, the duplicate rolls back and reads the stored response in a new transaction rather than repeating the operation. Rejections such as 409 OUT_OF_STOCK are stored too, so replaying one returns the same response.

Checkout writes the key as IN_PROGRESS in Tx A and stores the final answer in the same transaction as the terminal saga transition. A duplicate that finds the key IN_PROGRESS polls for up to 10 seconds. If checkout is still running, it returns 202 with the same order_id; it never creates another order. Idempotency keys are retained indefinitely in this version.

## 7. Checkout saga

Checkout first claims the idempotency key, moves the reservation from HELD to IN_CHECKOUT if it has not expired, and creates the order and saga in one transaction (Tx A). The saga then advances through these steps:

| Current step | Action | Result |
|---|---|---|
| RESERVED | Persist PAYMENT_PENDING, renew the lease, and charge using order_id as the PSP key | PAID, PAYMENT_DECLINED (which releases the reservation), or PAYMENT_UNKNOWN and park |
| PAYMENT_PENDING / PAYMENT_UNKNOWN | Look up the charge; re-charge with the same key only if lookup says NOT_FOUND | PAID, PAYMENT_DECLINED, park again, or MANUAL_REVIEW |
| PAID | In one transaction, consume the reservation, move reserved to sold, create shipments, and confirm | CONFIRMED; if a sell guard fails, move to REFUNDING |
| REFUNDING | Refund through the PSP, then release the reservation with a guarded update | FAILED_REFUNDED, or park and retry if refunding fails |

Every state change goes through transition(). It updates the saga only when the expected step and current owner token match, updates the order status, and appends to saga_log in the same transaction. A terminal transition also stores the final HTTP response in the idempotency row.

Every claim gets a fresh owner token (Tx A, each recovery claim, waking a parked saga). This token is a fencing token: if a stale coroutine tries to write after another worker has taken ownership, its guarded update affects zero rows and it must stop. SKIP LOCKED distributes work but is not the ownership guarantee.

When the saga cannot safely proceed, it uses PARK: set owner = NULL and move lease_until forward by the elapsed time since the first PSP attempt, clamped to 1–10 seconds. The handler returns 202, and a recovery worker picks the saga up later. The reservation remains IN_CHECKOUT, so the expiry sweeper cannot release its stock.

No database connection or transaction is held during a PSP call. The saga persists its state and releases the connection before calling the provider, then reacquires a connection to record the result. The lease is renewed immediately before the call and is set to outlast the payment timeout.

## 8. Payment unknown

A payment timeout can happen after the provider has charged the customer but before the application receives the answer. Releasing inventory at that point could allow the units to be resold while the original customer is still charged. The saga therefore records PAYMENT_UNKNOWN, parks, and keeps the reservation held.

Recovery queries the provider by order_id. CHARGED advances to PAID; DECLINED releases the reservation; PENDING parks again. NOT_FOUND is not treated as proof of failure: the original request may still be in flight or not yet recorded. Recovery reissues the charge with the same idempotency key, allowing the provider to deduplicate it and return the definitive outcome.

If the result remains unresolved more than 120 seconds after the first attempt, the saga enters MANUAL_REVIEW. Stock stays held. A definite CHARGED or DECLINED result is applied even if it arrives after that threshold.

## 9. Crash recovery

The database stores everything needed to resume checkout: the saga step, owner token, lease, first PSP-attempt time, and the reservation lines identifying the exact buckets and shards. The PSP charge and refund key is the order_id.

Each replica runs a recovery worker every second. It claims non-terminal sagas whose lease has expired, assigns a new owner token and lease, and resumes from the persisted step. A parked saga (owner IS NULL) is also eligible to be picked up.

Execution is at-least-once, but effects are protected at each boundary: client requests by Idempotency-Key, database changes by guarded transitions, and PSP charges/refunds by order_id. Repeating a step is therefore safe; it does not create a second order or charge. Takeovers are recorded in saga_log.

In the full proof run, app1 was killed during load. The other replica took over all 18 of its sagas; all completed, and the slowest takeover took 15.2 seconds. The worst case measured in a separate experiment was 27.3 seconds (15 s lease + 2 s re-charge timeout + 10 s park), against 15.9 seconds without the timeout.

## 10. Allocation

Choosing the nearest node independently for each cart line is a greedy decision. It can create several shipments even when a farther node can fulfil the whole cart in one shipment. In the README walkthrough, greedy selects S7 and W1, while the allocator selects W2 and reduces the plan from two shipments to one.

Every candidate plan is compared using one deterministic key:

```
(shipments, total_distance_metres, sorted_node_ids)
```

Fewer shipments always wins; ties are broken by total integer metres, then by sorted node IDs. Integer distances avoid floating-point tie ambiguity.

Lines that no single node can fulfil are handled in a nearest-first split pre-pass.

The search is bounded by 50,000 expansions or 25 ms. If either limit is reached, bound_hit is set and the allocator returns the better of the best plan found and the greedy baseline. It is therefore never worse than greedy on the comparison key. When bound_hit is false and there are no split lines, the result is optimal on the full key. Split-line carts remain best-effort because the pre-pass is greedy.

The full benchmark reduced split shipments from 87.6% to 1.6% on random carts (and from 86.8% to 0.0% on split-prone carts).

## 11. Hot-SKU sharding

A hot (sku, node) pair can spread its sellable stock across multiple bucket rows. Eight shards provide eight independent row-lock queues, reducing contention on a single hot row. The allocator still sees the total available quantity across all shards, while reservation lines record the exact shard used.

A sharded reservation follows three stages:

1. Probe: try a randomly selected free shard with SKIP LOCKED. This stage does not wait.
2. Targeted wait: if the probe misses, try one randomly selected shard that appears to have enough stock. This may wait, but waits on only that row.
3. Fallback: if that misses, lock all shards in shard order and take the required quantity across them.

The savepoint detail matters: in PostgreSQL, a conditional UPDATE or SKIP LOCKED probe whose re-check fails can still retain its row lock until the transaction ends. Only ROLLBACK TO SAVEPOINT releases locks acquired after that savepoint. Each failed probe/wait therefore rolls back to its savepoint before the next stage, ensuring the targeted wait and fallback start without stray locks and preserving the global lock order.

Measured with one versus eight shards, throughput improved 35% through nginx (629 to 851 reservations/s) and 48% without the HTTP layer (1,273 to 1,882 reservations/s). These are lower-bound measurements: the sender process reached a full CPU core. The HTTP p95 also improved from 2,843 ms to 2,088 ms.

## 12. Failure modes

| Failure | Handling |
|---|---|
| Two replicas reserve the last unit | The conditional bucket update serialises the writers; only one can succeed. |
| Reservation expires during checkout | The row lock orders checkout against the sweeper; only one can move the reservation out of HELD. |
| Replica dies during a saga | Its lease expires; the other replica claims the saga and resumes from the stored step. |
| Replica is slow but alive (lease expires) | The fencing token makes its next guarded write affect zero rows, so it stops; PSP calls are idempotent by order_id. |
| PSP times out or returns an uncertain result | Keep stock held, park the saga, and resolve by lookup or same-key re-charge. |
| Payment is declined | Release the reservation only if the guarded IN_CHECKOUT to RELEASED update succeeds. |
| Sell guard fails after payment | Roll back the sell transaction, enter REFUNDING, and compensate through an idempotent refund. |
| DB error or restart after payment | The saga stops and keeps its step, and recovery retries; a transient error never triggers a refund. |
| Refund fails or remains unavailable | Keep the saga parked in REFUNDING; recovery retries the idempotent refund. |
| Stock accounting does not match during release/refund | Enter MANUAL_REVIEW, keep stock held, and log the error rather than retrying blindly. |

## 13. Left out on purpose, and remaining risk

Returns, customer cancellations, replenishment, carrier integration, multi-region operation, and tax are out of scope.

The design still depends on the PSP honouring its idempotency contract. After five lost reservation races, a cart can receive a false OUT_OF_STOCK; the full run observed three such cases out of 4,500. Finally, a single Postgres primary remains the throughput ceiling.
