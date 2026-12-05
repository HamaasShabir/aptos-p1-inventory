# Aptos P1: Design

## 1. Problem and hard core

The retailer's reservation and allocation engine reserves inventory, allocates orders to minimise shipments, and completes checkout safely across two application replicas.

- No oversell: concurrent reservations must never sell more than the available stock.
- Unknown payment outcomes: a timeout does not prove that a charge failed.
- Checkout is a saga across an external payment provider: a crash at any step must be resumable, and every failure must undo exactly what was done before it.
- Allocation is a set-cover problem: choosing the nearest node for each line can split an order.

## 2. Assumptions

- The system operates in one region and one currency: INR, stored as integer paise.
- In-store POS sales are out of scope. Safety stock is reserved for those sales.
- The payment provider supports idempotency keys, status lookup by key, and idempotent refunds.
- Clients retry failed POST requests with the same Idempotency-Key.

## 3. Components

```mermaid
flowchart LR
    client[Client] --> nginx["nginx :8080<br/>round robin, no POST retry"]
    nginx --> app1["app1 (FastAPI)<br/>API + expiry sweeper + saga recovery"]
    nginx --> app2["app2 (FastAPI)<br/>API + expiry sweeper + saga recovery"]
    app1 --> pg[("Postgres 16<br/>single source of truth")]
    app2 --> pg
    app1 --> psp["mock_payment :9000"]
    app2 --> psp
    migrate["migrate (one-shot,<br/>before the replicas start)"] --> pg
```

The saga state diagram and the full architecture diagram are in the README.

## 4. Data model and invariants

| Table | Holds |
|---|---|
| nodes, skus | fulfilment-node coordinates and SKU prices |
| stock_meta | safety stock, initial sellable quantity, and shard count |
| stock_buckets | per-shard available, reserved, and sold quantities |
| reservations, reservation_lines | reservation state and the exact node, shard, and quantity held |
| orders, sagas, saga_log | checkout state, ownership/lease, and an audit trail |
| shipments, shipment_lines | the nodes and quantities used to fulfil confirmed orders |
| idempotency_keys | stored request hashes and responses |
| allocation_decisions | the chosen nodes, rejected alternatives, and greedy baseline |

Safety stock lives in stock_meta, outside the buckets, so an online reservation cannot consume it. For each (sku, node), the sum across shards must always satisfy `SUM(available + reserved + sold) = initial_sellable`. Each bucket is also checked against its reservation lines: reserved must equal the quantities in HELD and IN_CHECKOUT reservations, while sold must equal the quantities in CONSUMED reservations.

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

Under READ COMMITTED, if one transaction commits while another is waiting, PostgreSQL re-evaluates the WHERE condition against the updated row version; if the first writer rolls back instead, the waiting update proceeds on the original row. Only one transaction can therefore take the last unit, and CHECK (available >= 0) is a database backstop.

Every bucket writer locks buckets in sorted order: (sku, node_id, shard). This consistent lock order, with reservation rows always locked before buckets, prevents cycles between transactions.

## 6. Idempotency

The request hash is SHA-256 over canonical JSON, so reordering the same cart produces the same hash; reusing a key with a different body returns 422.

For reservations, the idempotency row is written in the same transaction as the endpoint's effects. Checkout writes the key as IN_PROGRESS in Tx A and stores the final answer in the same transaction as the terminal saga transition. A duplicate that finds the key IN_PROGRESS returns 202 with the same order_id.

## 7. Checkout saga

Checkout first moves the reservation from HELD to IN_CHECKOUT and creates the order and saga in one transaction (Tx A).

| Current step | Action | Result |
|---|---|---|
| RESERVED | Persist PAYMENT_PENDING and charge using order_id as the PSP key | PAID, PAYMENT_DECLINED (releases the reservation), or PAYMENT_UNKNOWN and park |
| PAYMENT_PENDING / PAYMENT_UNKNOWN | Look up the charge; re-charge only if lookup says NOT_FOUND | PAID, PAYMENT_DECLINED, PAYMENT_FAILED (NOT_CHARGED), park again, or MANUAL_REVIEW |
| PAID | In one transaction, consume the reservation, move reserved to sold, and confirm | CONFIRMED; if a sell guard fails, REFUNDING |
| REFUNDING | Refund through the PSP, then release the reservation | FAILED_REFUNDED, or park and retry |

Every state change goes through transition(), which updates the saga only when the expected step and current owner token match, updates the order status, and appends to saga_log in the same transaction.

Every claim gets a fresh owner token, which is a fencing token: if a stale coroutine tries to write after another worker has taken ownership, its guarded update affects zero rows and it must stop.

When the payment result is unknown, the saga parks: it clears the owner and sets a short backoff (1–10 s), the handler returns 202, and a recovery worker continues later. The reservation remains IN_CHECKOUT, so the expiry sweeper cannot release its stock. No database connection is held during a PSP call.

## 8. Payment unknown

Recovery queries the provider by order_id. CHARGED advances to PAID; DECLINED moves to PAYMENT_DECLINED; NOT_CHARGED (the provider got the request and did not charge) releases the stock and fails with PAYMENT_FAILED. NOT_FOUND is never a reason to release: the original request may still be in flight, so recovery reissues the charge with the same idempotency key, allowing the provider to deduplicate it and return the definitive outcome.

If the result remains unresolved more than 120 seconds after the first attempt, the saga enters MANUAL_REVIEW and stock stays held.

## 9. Crash recovery

The database keeps everything needed to resume: the saga step, owner token, lease, and the exact reservation lines, so nothing lives only in memory. Each replica runs a recovery worker every second that claims non-terminal sagas whose lease has expired and resumes from the persisted step. Execution is at-least-once, but effects are protected at each boundary: client requests by Idempotency-Key, database changes by guarded transitions, and PSP charges/refunds by order_id.

In the proof run, app1 was killed during load; the other replica took over all 18 of its sagas, and the slowest took 15.9 seconds. In a separate experiment where the re-charge also timed out, the worst case was 27.3 seconds (15 s lease + 2 s timeout + 10 s park).

## 10. Allocation

Choosing the nearest node per line is greedy and splits orders: in the brief's example greedy picks S7 + W1, while W2 alone ships the whole cart in one shipment. Every candidate plan is compared using one deterministic key, `(shipments, total_distance_metres, sorted_node_ids)`. Lines that no single node can fulfil are handled in a nearest-first split pre-pass. The search drops dominated nodes and tries 1, 2, 3… shipments in turn, branching first on the line with the fewest candidate nodes.

The search is bounded by 50,000 expansions or 25 ms; if either limit is reached, bound_hit is set. The allocator returns the better of the best plan found and the greedy baseline, so it is never worse than greedy. When bound_hit is false and there are no split lines, the result is optimal on the full key.

The full benchmark reduced split shipments from 87.6% to 1.6% on random carts.

## 11. Hot-SKU sharding

A hot (sku, node) pair can spread its sellable stock across multiple bucket rows. Eight shards provide eight independent row-lock queues.

1. Probe: try a randomly selected free shard with SKIP LOCKED. This stage does not wait.
2. Targeted wait: if the probe misses, try one randomly selected shard.
3. Fallback: if that misses, lock all shards in shard order and take the required quantity.

In PostgreSQL, a conditional UPDATE or SKIP LOCKED probe whose re-check fails can still retain its row lock until the transaction ends. Each failed probe/wait therefore rolls back to its savepoint before the next stage.

Measured with one versus eight shards, throughput improved 33% through nginx (656 to 874 reservations/s) and 55% without HTTP. Both are lower bounds, because the load sender used a full CPU core.

## 12. Failure modes

| Failure | Handling |
|---|---|
| Two replicas reserve the last unit | The conditional bucket update serialises the writers. |
| Reservation expires during checkout | The row lock orders checkout against the sweeper. |
| Replica dies during a saga | The other replica resumes from the stored step. |
| Replica is slow but alive | Its next guarded write affects zero rows, so it stops. |
| PSP times out | Keep stock held and park. |
| Payment declined or not charged | Guarded release; PAYMENT_DECLINED or PAYMENT_FAILED. |
| Sell guard fails after payment | Enter REFUNDING and compensate through an idempotent refund. |
| DB error or restart after payment | Recovery retries; a transient error never triggers a refund. |

## 13. Left out on purpose, and remaining risk

Returns, customer cancellations, replenishment, carrier integration, multi-region operation, and tax are out of scope.

The design still depends on the PSP honouring its idempotency contract. After five lost reservation races, a cart can receive a false OUT_OF_STOCK. A single Postgres primary remains the throughput ceiling.
