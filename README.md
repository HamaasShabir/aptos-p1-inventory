# Omnichannel inventory reservation & allocation

A service that holds stock for shopping carts across warehouses and stores, and expires the holds by itself. It allocates each cart to the nodes that give the fewest shipments, then the shortest distance. Checkout runs a payment saga that survives a replica being killed mid-payment.
It runs as two FastAPI replicas behind nginx, with one Postgres 16 and a mock payment provider (PSP), all started by `docker compose`.

## Results

From the last full proof run (`make harness`: 5,000 shoppers, concurrency 300, seed 42, reservation TTL 300 s, 2026-12-04). Full report: [harness/out/run_summary.md](harness/out/run_summary.md).

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant per (SKU, node) and per bucket | PASS | 8/8 checks; sold 720 + reserved 0 + available 480 = 1,200 units; all 166 abandoned holds EXPIRED |
| 2 | Safety stock kept, no allocation without stock, PSP charges match orders | PASS | 7/7 checks; 330 orders: 277 CONFIRMED with 277 charges, 5 PAYMENT_FAILED with none; 0 unmatched |
| 3 | Replayed idempotency keys create nothing new | PASS | 582 checkout + 200 reservation keys replayed; 0 new orders; reservation answers identical byte for byte |
| 4 | `kill -9` of one replica mid-run: everything settles within 6 min | PASS | quiet 302.1 s after the kill (limit 360 s); 18 sagas taken over, all final, slowest 15.9 s; MANUAL_REVIEW 0; 0 of 5,082 requests unanswered |
| 5 | Split-shipment rate strictly below greedy | PASS | random carts 87.6% → 1.6%; split-prone carts 86.8% → 0.0% |
| 6 | Hot-SKU sharding gain; explanation API | PASS | 1 → 8 shards: +33% through nginx (656 → 874 reservations/s, p95 2,688 → 2,034 ms), +55% without HTTP; explanation returned for 100/100 sampled orders |

## Requirements

| To do this | You need |
|---|---|
| Run the stack, the API walkthrough, the proof run and the benchmarks | Docker with Compose 2.20 or later, `make`, `bash`. No Python on the host. |
| Run the tests (`make test`, `make stress`) | The same, plus Python 3.12 for `make venv`. On Debian/Ubuntu, first `apt install python3.12-venv`. |

- Tested only on macOS 26.3 with Docker Desktop (Engine 29.10.1, Compose 5.8.1, 12 CPUs). The 2.20 minimum comes from the Compose release notes and has not been tried on an older Compose. `make harness` checks the version.
- Host ports are published on 127.0.0.1 only and can be changed: `APTOS_HTTP_PORT` (nginx, default 8080), `APTOS_PSP_PORT` (mock PSP, 9000), `APTOS_PG_PORT` (Postgres, 5433). Export them in the shell before every command, e.g. `export APTOS_HTTP_PORT=18080 APTOS_PSP_PORT=19000 APTOS_PG_PORT=15433`. The harness runs inside the compose network and does not use them.
- The repo folder name contains spaces and `&`. Every script and Make target quotes its paths, so run them from the repo root as they are.

## Quickstart

Run these from the repo root, in this order. The times were measured with the base images already downloaded. A first run also downloads images and installs packages, which depends on your network.

```sh
make up                                  # build, start postgres, migrate, app1, app2, nginx :8080, mock PSP :9000; ~15 s
make seed SCENARIO=worked-examples       # 3 nodes, 3 SKUs (the API walkthrough below uses this); ~1 s
# ... try the API walkthrough below ...
make check                               # stock, order and payment invariants; run it when no load is running; ~2 s
make harness-fast                        # quick proof run (deletes the database first); ~1.5 min
make harness                             # full proof run (deletes the database first); ~6 min
make down                                # stop; `docker compose down -v` also deletes the database
```

**Wait for nginx to reach both replicas before sending load.** nginx looks up `app1` and `app2` again every 5 s. When both replicas are recreated under a running nginx, it can answer 502 for up to 5 s. That happens, for example, when `make up` follows `make test`, because the tests run the replicas with `TEST_MODE=1`.

- `make up` (`docker compose up -d --build --wait`) waits for every container's own healthcheck, but **not** for nginx to look up the new addresses.
- `make seed`, `make check` and `make alloc-bench` talk to Postgres and the mock PSP directly, so this does not affect them.
- `make hot-sku-bench` and anything you send to :8080 yourself **do not wait**. Run this first:

  ```sh
  for r in app1 app2; do until curl -s "http://127.0.0.1:${APTOS_HTTP_PORT:-8080}/health" | grep -q "\"$r\""; do sleep 1; done; done
  ```

- `make harness` and `make harness-fast` start from `docker compose down -v`, so nginx starts after both replicas and is not affected.
- The tests wait by themselves: after recreating a replica, they poll `/health` through nginx until that replica answers.

## Proof run

```sh
make harness-fast   # TTL 20 s, 1,000 shoppers, app1 killed for 8 s; ~1.5 min
make harness        # TTL 300 s, 5,000 shoppers, app1 killed for 20 s; ~6 min (hot-SKU benchmark included)
```

Both run `harness/run_all.sh`:

1. `docker compose down -v` (this **deletes the database**) and a fresh `up`.
2. Seed the `flash` scenario: 50 SKUs, 1,200 sellable units over 5 warehouses and 200 stores.
3. Send shoppers through nginx at concurrency 300: 70% express checkout, 20% reserve then checkout, 10% reserve and abandon.
4. Kill app1 with SIGKILL once 150 orders and 50 HELD reservations exist, and start it again 20 s later (8 s in fast mode).
5. Wait until nothing is reserved and no saga is open.
6. Run the checks, the hot-SKU benchmark, and the invariant checker again on the sharded data the benchmark leaves.

It prints one PASS/FAIL row per item, exits non-zero on any FAIL and writes [harness/out/run_summary.md](harness/out/run_summary.md). Both targets overwrite that file, so run `make harness` last. Step logs go to `harness/out/logs/` (not committed).

| Row | What it proves | How |
|---|---|---|
| 1 | No oversell, no lost or double-counted unit | Per (SKU, node): available + reserved + sold = initial. Per bucket: reserved = lines of HELD/IN_CHECKOUT reservations, sold = lines of CONSUMED ones. These catch a double release or double sell that the sum alone would miss. Abandoned holds must all be EXPIRED. |
| 2 | Money matches stock | Safety stock is never in a bucket, so online orders cannot touch it. Each reservation holds stock exactly where its allocation said. Every PSP charge maps to one CONFIRMED order or a refund, and every CONFIRMED order has exactly one charge for its amount. |
| 3 | Retries are safe | Replays 582 checkout keys and 200 reservation keys. Zero new orders. A reservation key returns identical bytes. A checkout key returns the same order_id with the status code of the order's final state. |
| 4 | A dead replica's work is finished by the other one | Sagas the killed replica owned are taken over, and none ends in MANUAL_REVIEW. Every hold is released or sold, within 360 s of the kill. |
| 5 | The allocator beats per-line greedy | Split-shipment rate on 500 random and 500 split-prone carts, against greedy (nearest node per line). |
| 6 | Level 3 | Hot SKU, 1 vs 8 shards, 3 runs each, medians reported. The explanation API answers for sampled CONFIRMED orders and names the nodes that shipped. |

**The 6-minute margin.** With a 300 s TTL, an abandoned hold cannot expire before 300 s, so row 4 can never get quiet much sooner than about 300 s after the kill. To keep the margin visible, the harness:

- sends every abandoned cart in the first ~3 s, so they expire together;
- prints the margin, which is 360 s minus the quiet time (57.8 s in the committed run);
- also fails row 4 if quiet comes later than TTL + 30 s after the last hold was created. A slow machine therefore shows up as a smaller margin, not as a surprise FAIL.

The pieces also run on their own against a running, seeded stack:

```sh
docker compose --profile harness run --rm harness python harness/load_checkout.py   # load only; under 1 min
docker compose --profile harness run --rm harness python harness/idem_replay.py     # after a load; a few seconds
bash harness/chaos_kill.sh app1 20                                                  # kill -9 app1, start it 20 s later
make alloc-bench                                     # after `make seed`; writes harness/out/alloc_bench.md; a few seconds
make seed SCENARIO=hot-sku SHARDS=8 && make hot-sku-bench   # writes harness/out/hot_sku.md; ~1 min
```

`make hot-sku-bench` reseeds before every run. It fails on any error answer, on 409s above 1% of a run, or on a broken invariant. A small gain is reported, not failed. After changing `harness/requirements.txt`, rebuild with `make harness-image`.

## API reference

Every `POST` needs an `Idempotency-Key` header. A key is scoped to its endpoint. The same key with the same body returns the stored answer; the same key with a different body gets 422. A cart with its lines in a different order counts as the same body. Responses carry `X-Replica` (from the app) and `X-Upstream` (from nginx).

| Method | Path | Body | Answers |
|---|---|---|---|
| POST | `/reservations` | `{cart_id, lines: [{sku, qty}] (1–30), ship_to: {lat, lon}}` | 201 `{reservation_id, expires_at, lines: [{sku, node_id, qty}]}`; 409 `OUT_OF_STOCK {sku}`; 422 `IDEMPOTENCY_KEY_REUSED`; 400 `IDEMPOTENCY_KEY_REQUIRED` |
| GET | `/reservations/{id}` | | 200 status, lines, ship_to, expires_at; 404 |
| GET | `/reservations/{id}/allocation` | | 200 explanation (below); 404 |
| POST | `/checkout` | `{reservation_id}`, or express `{cart_id, lines, ship_to}` | 201 `CONFIRMED`; 202 still running, parked or `MANUAL_REVIEW`; 402 `PAYMENT_DECLINED` or `PAYMENT_FAILED {order_id}`; 404 `RESERVATION_NOT_FOUND`; 409 `OUT_OF_STOCK`, `RESERVATION_EXPIRED`, `RESERVATION_IN_CHECKOUT {order_id}`, `FAILED_REFUNDED {order_id}`; 422 `IDEMPOTENCY_KEY_REUSED` or `INVALID_CHECKOUT`; 400 |
| GET | `/orders/{id}` | | 200 status, amount_minor, lines, shipments, saga state, saga_log; 404 |
| GET | `/orders/{id}/allocation` | | 200 explanation; 404 |
| GET | `/inventory/{sku}` | | 200 per node: on_hand, safety_stock, available_online, reserved, sold; 404 |
| POST | `/admin/skus/{sku}/shards` | `{node_id, count}` (1–64) | 200 every shard's available/reserved/sold before and after; 404 `SKU_NODE_NOT_FOUND`; 422; 400 |
| GET | `/admin/shard-stats` | | 200 how this replica's multi-shard reserves ended (probe hit, targeted wait, full fallback, short) |
| GET | `/health` | | 200 `{replica, db: "ok"}`; 503 if the database is unreachable |

- Checkout answers carry `order_id` and `status` whenever an order exists.
- A duplicate checkout that arrives while the first is still running waits up to 10 s, then answers 202 with the same order_id. It never creates a second order.
- A body that fails validation (e.g. `qty: 0`, 31 lines) gets FastAPI's 422 `{detail}`, even without a key.
- The explanation has the shape `{chosen: [{node, distance_km, lines, why}], rejected: [{node, distance_km, reason}], greedy: {nodes, shipments, distance_km}, search: {k_optimal, expansions, elapsed_ms, bound_hit, reasons_exact, split_lines}}`. `reason` is one of `insufficient_sellable`, `safety_stock_protected`, `more_shipments`, `longer_distance`, `dominated` (with `by`).

### Walkthrough

This uses the `worked-examples` seed. Ship-to is a point in Bengaluru. W1 is 10 km away and holds A and B. S7 is 5 km away and holds C plus 3 A, of which 2 are safety stock. W2 is 40 km away and holds A, B and C.

`make seed` also resets the mock PSP's random generator. After a fresh seed, this exact sequence therefore gives the outcomes below: the first charge succeeds and the second is declined. Run it in bash or zsh. The outputs are real, with only long JSON trimmed (`…`).

```sh
make seed SCENARIO=worked-examples
H="http://127.0.0.1:${APTOS_HTTP_PORT:-8080}"
post() { curl -s -w ' HTTP %{http_code}\n' -X POST "$H$1" -H 'Content-Type: application/json' -H "Idempotency-Key: $2" -d "$3"; }
SHIP='"ship_to":{"lat":12.9716,"lon":77.5946}'
```

**1. Stock of A.** S7 has 3 on hand, but only 1 is available online:

```sh
curl -s "$H/inventory/A"; echo
```
```
{"sku":"A","nodes":[{"node_id":"S7","on_hand":3,"safety_stock":2,"available_online":1,"reserved":0,"sold":0},{"node_id":"W1","on_hand":10,…,"available_online":10,…},{"node_id":"W2","on_hand":10,…,"available_online":10,…}]}
```

**2. Reserve A + B + C.** Greedy would ship from S7 and W1 (2 shipments). The allocator picks W2 (1 shipment):

```sh
OUT=$(post /reservations demo-res-1 '{"cart_id":"cart-1","lines":[{"sku":"A","qty":1},{"sku":"B","qty":1},{"sku":"C","qty":1}],'"$SHIP"'}'); echo "$OUT"
RES=$(echo "$OUT" | sed -E 's/.*"reservation_id":"([^"]+)".*/\1/')
```
```
{"expires_at":"2026-12-05T08:10:10.350135+00:00","lines":[{"node_id":"W2","qty":1,"sku":"A"},{"node_id":"W2","qty":1,"sku":"B"},{"node_id":"W2","qty":1,"sku":"C"}],"reservation_id":"957fe5c5-a10b-4350-bf15-e4759d70a785"} HTTP 201
```

**3. Read it back:**

```sh
curl -s "$H/reservations/$RES"; echo
```
```
{"cart_id":"cart-1","created_at":"2026-12-05T08:05:10.350135+00:00","expires_at":"2026-12-05T08:10:10.350135+00:00","lines":[…],"reservation_id":"957fe5c5-…","ship_to":{"lat":12.9716,"lon":77.5946},"status":"HELD"}
```

**4. Check out the reservation:**

```sh
OUT=$(post /checkout demo-chk-1 '{"reservation_id":"'"$RES"'"}'); echo "$OUT"
ORDER=$(echo "$OUT" | sed -E 's/.*"order_id":"([^"]+)".*/\1/')
```
```
{"order_id":"8491627b-37f7-42ae-b91a-6ccf568cdee9","status":"CONFIRMED"} HTTP 201
```

**5. The order, with its saga log.** `actor` is the owner token of the replica that ran each step:

```sh
curl -s "$H/orders/$ORDER"; echo
```
```
{"amount_minor":199700,…,"saga":{"attempts":0,"first_psp_attempt_at":"…","last_error":null,"lease_until":"…","owner":"app2:78d20e76"},
 "saga_log":[{"actor":"app2:78d20e76",…,"detail":{"event":"created"},"from":null,"to":"RESERVED"},
             {…,"from":"RESERVED","to":"PAYMENT_PENDING"},
             {…,"detail":{"psp":"CHARGED","via":"charge"},"from":"PAYMENT_PENDING","to":"PAID"},
             {…,"from":"PAID","to":"CONFIRMED"}],
 "shipments":[{"lines":[{"qty":1,"sku":"A"},{"qty":1,"sku":"B"},{"qty":1,"sku":"C"}],"node_id":"W2"}],"status":"CONFIRMED",…}
```

**6. Why W2:**

```sh
curl -s "$H/orders/$ORDER/allocation"; echo
```
```
{"chosen":[{"distance_km":40.0,"lines":[…],"node":"W2","why":"optimal plan: fewest shipments (1), then shortest total distance (40.0 km)"}],
 "greedy":{"distance_km":15.0,"nodes":["S7","W1"],"shipments":2},"order_id":"8491627b-…",
 "rejected":[{"distance_km":5.0,"node":"S7","reason":"more_shipments"},{"distance_km":10.0,"node":"W1","reason":"more_shipments"}],
 "reservation_id":"957fe5c5-…","search":{"bound_hit":false,"elapsed_ms":0.24,"expansions":1,"k_optimal":1,"reasons_exact":true,"split_lines":[]}}
```

**7. Express checkout of 2 × A.** It reserves and pays in one call. S7 cannot supply 2 without touching safety stock. The seeded PSP declines this charge, so the stock goes back:

```sh
OUT=$(post /checkout demo-chk-2 '{"cart_id":"cart-2","lines":[{"sku":"A","qty":2}],'"$SHIP"'}'); echo "$OUT"
ORDER2=$(echo "$OUT" | sed -E 's/.*"order_id":"([^"]+)".*/\1/')
curl -s "$H/orders/$ORDER2/allocation"; echo
curl -s "$H/inventory/A"; echo
```
```
{"order_id":"2544e142-7e22-412c-8f79-44b00f1566e6","status":"PAYMENT_DECLINED"} HTTP 402
{"chosen":[{"distance_km":10.0,"lines":[{"qty":2,"sku":"A"}],"node":"W1",…}],…,
 "rejected":[{"distance_km":5.0,"node":"S7","reason":"safety_stock_protected"},{"by":"W1","distance_km":40.0,"node":"W2","reason":"dominated"}],…}
{"sku":"A","nodes":[{"node_id":"S7",…,"available_online":1,…},{"node_id":"W1","on_hand":10,…,"available_online":10,"reserved":0,"sold":0},{"node_id":"W2","on_hand":9,…,"available_online":9,"reserved":0,"sold":1}]}
```

**8. Replays and rejections:**

```sh
post /checkout demo-chk-2 '{"cart_id":"cart-2","lines":[{"sku":"A","qty":2}],'"$SHIP"'}'   # same key, same body
post /checkout demo-chk-2 '{"cart_id":"cart-2","lines":[{"sku":"A","qty":3}],'"$SHIP"'}'   # same key, other body
post /checkout demo-chk-3 '{"reservation_id":"'"$RES"'"}'                                 # new key, reservation already ordered
post /reservations demo-res-2 '{"cart_id":"cart-3","lines":[{"sku":"C","qty":100}],'"$SHIP"'}'  # too much
post /reservations demo-res-2 '{"cart_id":"cart-3","lines":[{"sku":"C","qty":100}],'"$SHIP"'}'  # its replay
post /checkout demo-chk-4 '{"reservation_id":"00000000-0000-0000-0000-000000000000"}'
curl -s -w ' HTTP %{http_code}\n' -X POST "$H/reservations" -H 'Content-Type: application/json' -d '{"cart_id":"cart-4","lines":[{"sku":"A","qty":1}],'"$SHIP"'}'
```
```
{"order_id":"2544e142-7e22-412c-8f79-44b00f1566e6","status":"PAYMENT_DECLINED"} HTTP 402
{"code":"IDEMPOTENCY_KEY_REUSED"} HTTP 422
{"code":"RESERVATION_IN_CHECKOUT","order_id":"8491627b-37f7-42ae-b91a-6ccf568cdee9"} HTTP 409
{"code":"OUT_OF_STOCK","sku":"C"} HTTP 409
{"code":"OUT_OF_STOCK","sku":"C"} HTTP 409
{"code":"RESERVATION_NOT_FOUND"} HTTP 404
{"code":"IDEMPOTENCY_KEY_REQUIRED"} HTTP 400
```

`make check` passes on the data this leaves.

## Architecture

The full design is in [docs/DESIGN.md](docs/DESIGN.md). The diagram sources are [docs/architecture.mmd](docs/architecture.mmd) and [docs/saga.mmd](docs/saga.mmd).

```mermaid
flowchart LR
    client["Client or load harness<br/>Idempotency-Key on every POST"]
    hosttests["pytest on the host (make test)<br/>uses 127.0.0.1 ports, recreates replicas"]

    subgraph stack["docker compose project aptos-p1"]
        nginx["nginx 1.27.5, :8080<br/>round robin over app1, app2<br/>re-resolves names every 5 s<br/>retries only on connect error or timeout<br/>adds X-Upstream"]

        subgraph replica1["app1: FastAPI, 1 uvicorn worker"]
            api1["HTTP API<br/>reserve, checkout + saga"]
            sweep1["expiry sweeper, every 1 s"]
            rec1["saga recovery, every 1 s"]
        end

        subgraph replica2["app2: same image"]
            api2["HTTP API<br/>reserve, checkout + saga"]
            sweep2["expiry sweeper, every 1 s"]
            rec2["saga recovery, every 1 s"]
        end

        migrate["migrate: one-shot<br/>python -m app.db"]
        pg[("Postgres 16<br/>stock_buckets, reservations,<br/>orders, sagas, saga_log,<br/>idempotency_keys,<br/>allocation_decisions")]
        psp["mock_payment, :9000<br/>charge, lookup, refund<br/>idempotent by order_id"]
        harnessbox["harness: one-off container<br/>(profile harness)<br/>seed, load, chaos, checks"]
    end

    client --> nginx
    nginx --> api1
    nginx --> api2

    api1 & sweep1 & rec1 --> pg
    api2 & sweep2 & rec2 --> pg
    api1 & rec1 -->|"order_id as key, 2 s budget,<br/>no DB connection held"| psp
    api2 & rec2 --> psp

    migrate -->|"applies migrations, exits<br/>before the replicas start"| pg
    harnessbox --> nginx
    harnessbox --> pg
    harnessbox -->|"reset, list charges"| psp
    hosttests --> nginx
    hosttests --> pg
    hosttests --> psp
```

- **Stock.** `stock_buckets` hold sellable stock only; safety stock is never put in a bucket. A reserve is one conditional `UPDATE … SET available = available - q … WHERE available >= q` per bucket row, under READ COMMITTED. Postgres serialises writers on the row and re-checks the condition after a wait. There are no table locks, no global lock and no SERIALIZABLE. Every writer touches buckets in sorted (sku, node, shard) order, so there are no deadlocks.
- **Reserve.** The replica takes an unlocked snapshot and runs the allocator, a pure function with a budget of 50,000 expansions or 25 ms. Then one transaction writes the key row, the reservation, the bucket decrements (last, to keep hot-row locks short), the lines, the explanation and the stored answer. If a race is lost, it retries on a fresh snapshot, up to 5 times.
- **Expiry.** Every replica's sweeper runs once a second. It takes due HELD reservations with `FOR UPDATE SKIP LOCKED` and returns their stock. It never touches IN_CHECKOUT.
- **Time.** Expiry, leases, parking and the 120 s unknown limit use Postgres `now()`, never a replica's clock.
- **Hot SKUs.** A (SKU, node) pair can be split into up to 64 bucket rows. A reserve tries rows in three steps: a probe that never waits, a wait on one row, then a fallback across rows in shard order. Savepoints release any stray row locks between steps.

### Checkout saga

```mermaid
stateDiagram-v2
    direction TB

    [*] --> RESERVED : Tx A
    RESERVED --> PAYMENT_PENDING : persisted before the charge

    PAYMENT_PENDING --> PAID : CHARGED
    PAYMENT_PENDING --> PAYMENT_DECLINED : DECLINED, release stock
    PAYMENT_PENDING --> PAYMENT_FAILED : NOT_CHARGED, release stock
    PAYMENT_PENDING --> PAYMENT_UNKNOWN : no definite answer, then PARK
    PAYMENT_PENDING --> MANUAL_REVIEW : too old, or release refused

    PAYMENT_UNKNOWN --> PAYMENT_UNKNOWN : PARK again
    PAYMENT_UNKNOWN --> PAID : CHARGED
    PAYMENT_UNKNOWN --> PAYMENT_DECLINED : DECLINED, release stock
    PAYMENT_UNKNOWN --> PAYMENT_FAILED : NOT_CHARGED, release stock
    PAYMENT_UNKNOWN --> MANUAL_REVIEW : too old, or release refused

    PAID --> CONFIRMED : sell and ship, one tx
    PAID --> REFUNDING : sell refused

    REFUNDING --> REFUNDING : refund failed, PARK
    REFUNDING --> FAILED_REFUNDED : refunded, release stock
    REFUNDING --> MANUAL_REVIEW : release refused

    CONFIRMED --> [*]
    PAYMENT_DECLINED --> [*]
    PAYMENT_FAILED --> [*]
    FAILED_REFUNDED --> [*]
    MANUAL_REVIEW --> [*]

    note right of RESERVED
        Tx A: reservation HELD to IN_CHECKOUT,
        insert order and saga (new owner token,
        lease 15 s), checkout key gets the order_id
    end note

    note right of PAYMENT_PENDING
        Charge with key = order_id.
        Resumed after a crash: GET /charges/order_id,
        NOT_FOUND (no record of the key) means
        re-charge with the same key. NOT_CHARGED (the
        attempt settled, no money moved) means release.
        CHARGED may come from charge, lookup or re-charge.
    end note

    note left of PAYMENT_UNKNOWN
        PARK: owner NULL, lease_until = now() +
        seconds since the first charge, clamped to 1..10.
        Stock stays reserved. The sweeper skips IN_CHECKOUT.
        too old: still unresolved and more than
        UNKNOWN_MAX_AGE_S (120 s) since the first charge.
    end note

    note right of MANUAL_REVIEW
        Terminal, stock stays held, checkout answers 202.
        Also reached when a bucket refuses a release.
    end note

    note left of REFUNDING
        Release stock only if the reservation is
        still IN_CHECKOUT. Refunds retry with no limit.
    end note
```

- **Ownership.** Each acquisition of a saga gets a new owner token `<replica>:<8 hex>`. An acquisition is Tx A, or one recovery claim. Every write is guarded by `WHERE order_id = … AND step = <expected> AND owner = <token>`. If it updates 0 rows, the coroutine has lost the saga and stops. That guarded UPDATE is the fencing; `SKIP LOCKED` only spreads the work.
- **PSP calls.** No DB connection or transaction is held during a PSP call. The lease is renewed just before each call, so it outlives the call by more than 5 s.
- **Recovery.** Every replica claims, once a second, up to 50 non-terminal sagas whose lease has run out. Those are sagas whose owner died, or parked ones. It resumes them from the stored step. A takeover from a live-looking owner adds a saga_log row with `from = to` and `{"event": "takeover"}`.
- **Exactly-once effects.** Each layer dedups its own effect: the client's `Idempotency-Key`, the guarded transitions in the database, and the PSP charge and refund keyed by `order_id`. A step can run twice, but its effect happens once. A terminal transition stores the checkout's final answer in the same transaction, so a key is never left IN_PROGRESS.
- **Unknown payment.** When the charge times out, the provider may or may not have charged the card. The saga sets PAYMENT_UNKNOWN, keeps the stock reserved and confirms nothing, then reconciles with `GET /charges/{order_id}`. CHARGED continues to PAID and allocation. NOT_CHARGED (the attempt settled and no money moved) releases the stock and ends PAYMENT_FAILED. PENDING parks and asks again. NOT_FOUND means the provider has no record of the key, which is not the same as not charged: the request may never have arrived, or may still be landing. So the saga re-charges with the same key, which joins an in-flight original or makes the only charge, and applies that definite answer. Only DECLINED and NOT_CHARGED release stock, and a definite answer is applied however late it arrives.

| Saga step | Checkout answer |
|---|---|
| CONFIRMED | 201 `{order_id, status}` |
| PAYMENT_DECLINED | 402 `{order_id, status}` |
| PAYMENT_FAILED | 402 `{code: "PAYMENT_FAILED", order_id, status}` |
| FAILED_REFUNDED | 409 `{code: "FAILED_REFUNDED", order_id, status}` |
| RESERVED, PAYMENT_PENDING, PAYMENT_UNKNOWN, PAID, REFUNDING (running or parked), MANUAL_REVIEW | 202 `{order_id, status}` |

## Tests

```sh
make venv     # .venv from requirements-dev.txt (or: make venv PYTHON=/path/to/python3.12); under 1 min
make test     # deletes the database (down -v), starts the stack with TEST_MODE=1, runs 78 tests, then 3 expiry tests with a 3 s TTL; ~6 min
make stress   # the 12 tests marked "stress", 10 runs each, prints the pass count; ~7 min
make up       # afterwards: back to a stack without the test switches (then wait for nginx, see Quickstart)
```

Run `make test` as its own target: it resets the stack first (`docker compose down -v`), so nothing left from an earlier run (the harness, a manual session) can affect it. `make stress` does the same.

There are 81 tests. Integration tests run against the real stack. Most go through nginx to both replicas; the three lock-semantics tests open their own Postgres sessions. Last result: `make test` 78 + 3 passed, `make stress` 10/10 and 10/10.

| Risk | Tests | What they pin |
|---|---|---|
| Concurrency | 9 (6 stress) | Last unit through nginx: exactly one 201. Many concurrent reserves never oversell. A waiting UPDATE re-checks after the other tx commits, and proceeds after it rolls back. 5 lost races store a 409. Both sweepers racing new reserves on the same buckets: no deadlock. Three pinned Postgres lock facts that the sharding relies on. |
| Money | 8 | Charged → sold and shipped. Declined → stock back to the exact prior level, no shipments. Unknown → charged → CONFIRMED, holding stock past expiry. Timeout-not-charged → PAYMENT_UNKNOWN, then the PSP settles it NOT_CHARGED → PAYMENT_FAILED: stock back to the exact prior level, no shipments, no charge, 402 on replay. `late_record` is never released before the charge lands. Unknown too long → MANUAL_REVIEW with stock held. A refused release → MANUAL_REVIEW once. 300 concurrent express checkouts with random PSP outcomes. |
| Crash and recovery | 13 (1 stress) | `kill -9` at each of the 7 `CRASH_AT` points: the other replica finishes, with one charge per CONFIRMED order and no refunded order CONFIRMED. `after_psp_response` also runs with a timed-out charge the PSP never makes: the other replica ends PAYMENT_FAILED. A replica killed right after persisting PAYMENT_UNKNOWN: the other ends PAYMENT_FAILED with the stock released and no charge. Both replicas recovering the same parked sagas: each transition happens once. The pool is not held across PSP calls. A stale owner on the same replica is fenced by its token. nginx follows a replica that comes back on a new IP. |
| Ordering and idempotency | 17 (2 stress) | Concurrent same key: one reservation, one order. A reordered cart is the same request. Other body → 422, no key → 400. A replayed 409 stays 409 after stock arrives. A blocked duplicate gets the winner's answer, or takes over after a rollback. A duplicate in flight gets the same order_id. A second key on an ordered reservation → 409 with the first order. Express reserve runs under its own key scope. A hold expires with no API call (10 → 7/3 → 10/0). The sweeper never releases IN_CHECKOUT. One corrupt reservation does not stall expiry. |
| Allocator | 13 | The W1/S7/W2 example, with safety stock keeping S7 out. Hypothesis, 400 cases: equal to brute force on the full key (shipments, distance, node ids), ties included. Hypothesis, 400 cases: never worse than greedy, and `bound_hit` is truthful. Hypothesis, 200 cases: deterministic. An adversarial cart returns within budget. The explanation API end to end. |
| Sharding | 15 (3 stress) | 500 concurrent reserves on 8 shards keep every invariant. A qty larger than any one shard is taken across shards. 1 unit in 8 shards → one winner. Sell, decline and expiry touch exactly the recorded shards. Rebalance is idempotent, keeps rows that hold reserved or sold, and moves only `available` under concurrent reserves. |
| Stock rules and API | 6 | Safety stock never sold online (S7). OUT_OF_STOCK when only safety stock could cover. A failed line reserves nothing. Invalid carts rejected. Both replicas serve `/health`. |

Test-only switches. All are ignored unless the replicas run with `TEST_MODE=1`, which the test targets set and `make up` does not.

| Switch | Effect |
|---|---|
| `X-Force-Outcome: charge\|decline\|timeout_charged\|timeout_not_charged\|late_record` on `POST /checkout` | Sent to the mock PSP with the first charge only. Re-charges from recovery use the mock's default outcome. |
| `X-Force-Sell-Fail: 1` on `POST /checkout` | The PAID step refuses to sell, so the order goes REFUNDING → FAILED_REFUNDED. |
| `CRASH_AT=<point>` env on a replica | SIGKILL at that point: `after_tx_a`, `after_payment_pending`, `after_psp_response`, `after_paid`, `in_sell_tx`, `after_refunding`, `after_refund_response`. Example: `TEST_MODE=1 CRASH_AT=after_paid docker compose up -d --no-deps app1`. |
| `POST /reset {"force_outcome": …}` on the mock PSP | Forgets all charges, reseeds the RNG, sets the default outcome. `make seed` and every test call it. |

## Operations and known limits

- **Config.** `RESERVATION_TTL_S` (300), `DB_POOL_SIZE` (20), `TEST_MODE` and `CRASH_AT` pass from the shell through compose. Defaults in `app/config.py` also set `LEASE_S` 15, `PAYMENT_TIMEOUT_S` 2, `UNKNOWN_MAX_AGE_S` 120, sweep and recovery intervals of 1 s, and an allocator budget of 50,000 expansions or 25 ms.
- **Logs.** The app writes one JSON line per event, with `replica`, and `order_id` and `step` where they apply. Run `make logs`, or `make psql` for the database.
- **Tables grow forever.** `idempotency_keys`, `saga_log` and `allocation_decisions` are never trimmed. Production would put a TTL on keys (e.g. 24 h, longer than any client retry window) and partition the logs by time with a retention policy.
- **MANUAL_REVIEW has no endpoint. Resolving it is manual.** The stock stays reserved and the checkout answers 202. An operator queries the PSP with `GET /charges/{order_id}`. If CHARGED, they confirm and sell by hand in `psql`: reservation CONSUMED, reserved → sold on the buckets in `reservation_lines`, shipments, step CONFIRMED. Otherwise they release: reservation RELEASED, reserved → available. They also update the order, the saga, `saga_log` and the checkout key's stored answer. The harness requires zero MANUAL_REVIEW orders.
- **Single points of failure.** nginx and the single Postgres primary (no standby, no failover) are single points of failure in this setup. Only the app replicas are redundant.
- **False OUT_OF_STOCK.** A reserve that loses 5 races in a row answers 409, even if some stock may remain. Measured: 3 of 4,500 OUT_OF_STOCK answers in the full run (0.07%), 2 of 534 in the fast run. Each one is logged as `out_of_stock_after_lost_races`. A rebalance from 1 to N shards that races a reserve can cause the same bounded false 409.
- **Shrinking shards.** After a shrink, a release or expiry returns stock to the shard recorded in `reservation_lines`. That can be a retired shard. The stock stays sellable, because reserves read every row of the pair, but the even spread is gone until the next rebalance.
- **Express retry after the TTL.** An express checkout retried after the TTL gets `409 RESERVATION_EXPIRED` when the first attempt reserved but never reached Tx A (e.g. it crashed in between). The retry replays the stored reservation, which has expired by then. The client needs a new key.
- **Slow takeovers, about 27 s.** In the full run the slowest takeover finished 15.9 s after the order was created: the 15 s lease, then a re-charge. A separate experiment measured the slow path at 27.3 s. The replica dies after persisting PAYMENT_PENDING, before charging. The lease runs out (15 s). Recovery finds no charge and re-charges, but the PSP is slow and the 2 s timeout fires (17 s). The saga parks for the clamped maximum of 10 s, because its first charge was over 10 s ago. The next lookup finds CHARGED. Each further answer that is not definite parks it for up to 10 s more. Once 120 s have passed since the first charge, the saga goes to MANUAL_REVIEW.
- **A refund that keeps failing** parks in REFUNDING and retries with no limit. Only the harness's "non-terminal for over 6 min" check flags it.
- **Hot-SKU gains are lower bounds.** At 8 shards the load sender, one Python process, ran at ~100% of a core in both modes. The row lock is no longer the queue (4.4 sessions waiting, down from 18.3).
- **Allocator optimality.** The result is proven optimal only when `bound_hit` is false and no line needed a split. Split lines are filled nearest-first, on a best-effort basis. The result is never worse than greedy.
- **nginx re-resolution.** Recreating both replicas at once can give up to 5 s of 502s (see Quickstart).
- **Platform.** Tested on macOS with Docker Desktop only. Not run on Linux. Bind mounts carry `:z` for SELinux, but that is untested.

## What I'd do with another week

- **Outbox for PSP calls.** Tx A would write a payment job, and a worker pool would drain it. Checkout could answer 202 at once, PSP concurrency would be bounded, and the HTTP worker would not wait on a 2 s timeout.
- **Retention.** A 24 h TTL on idempotency keys, with a sweeper. Monthly partitions for `saga_log` and `allocation_decisions`, dropped after a set period.
- **MANUAL_REVIEW admin flow.** `POST /admin/orders/{id}/resolve` would query the PSP and run the existing guarded confirm-or-release transactions, logged in `saga_log` with the operator as actor.
- **Adaptive sharding per SKU.** Sample lock waits per (SKU, node), rebalance hot pairs up automatically, and shrink them back when cold.
- **A multi-process load client** (or a native tool), so the hot-SKU numbers measure the service and not the sender.
- **A read replica for allocator snapshots.** They are advisory already, so a slightly stale replica is fine and takes read load off the primary.
- **A Linux CI run** (GitHub Actions) of `make test` and `make harness-fast`, to check the Compose minimum and the SELinux mounts on a real host.

## Repo layout

```
app/                    the service
  main.py config.py db.py
  api/                  reservations, checkout, orders, inventory, admin, health
  domain/               allocator (pure), inventory (all bucket SQL), reservations, saga, idempotency, payment_client
  workers/              expiry_sweeper, saga_recovery
  migrations/           001_init.sql, 002_checkout_key_per_order.sql
harness/                proof-run tooling, separate from the app
  run_all.sh            the proof run (make harness)
  datagen.py load_checkout.py chaos_kill.sh invariant_checker.py idem_replay.py alloc_bench.py hot_sku_bench.py
  mock_payment/         the mock PSP
  out/                  committed reports: run_summary.md, alloc_bench.md, hot_sku.md
tests/                  unit/, integration/, helpers.py
docs/                   DESIGN.md, architecture.mmd, saga.mmd
docker-compose.yml  nginx.conf  Dockerfile  Makefile  pytest.ini  requirements.txt  requirements-dev.txt
```
