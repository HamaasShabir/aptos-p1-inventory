# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-04T20:05:58Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 748 + reserved 0 + available 452; abandoned reservations: 155, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 7/7 checks; 340 orders, 290 CONFIRMED; 290 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 82 two-step checkout keys replayed (126 with an order, 15 of those first answered 202; 456 without, byte for byte) and 200 reservation keys byte for byte {201: 27, 409: 173}; new orders 0; 340 orders for 340 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 304.6 s after the kill (limit 360 s, margin 55.4 s); quiet 301.2 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 44, 44 of them final, the last one 15 s after the kill; HELD reservations at the kill: 173; abandoned reservations created: 155, expired by the sweeper: 155; kill triggered after 1.0 s with 154 orders and 175 HELD reservations (wanted 150 and 50); at the kill 267 requests in flight, 4739 of 5082 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 33.1 s, abandoned shoppers all sent within 3.8 s; 0 of 5082 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PASS | hot-SKU 1 vs 8 shards: HTTP gain +39% (610 -> 845 reservations/s, p95 2953 -> 2079 ms, medians of 3); no-HTTP gain +187%; 409s 0, errors 0; invariant intact after every run; invariant re-check on the 8-shard data PASS. Explanation API PASS: 100/100 sampled CONFIRMED orders (of 290): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       225         65          0     290
HELD                              0          0        155     155
OUT_OF_STOCK                   3242        918        345    4505
PAYMENT_DECLINED                 33         17          0      50
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 3.8 s
shoppers / requests      : 5000 / 5082
first answers complete   : 13.4 s (373.7 shoppers/s)
load total duration      : 33.1 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 390  p95 1260  p99 2616  max 13237
client retries           : 133 on 133 keys {'http_502': 132, 'connection': 1}
202 answers followed up  : 55
```

## Replica kill

```
chaos: 2026-12-04T19:59:57Z epoch=1796414397.255 killing app1 with SIGKILL
chaos: 2026-12-04T19:59:57Z epoch=1796414397.421 app1 is exited, exit code 137
chaos: 2026-12-04T20:00:17Z epoch=1796414417.447 starting app1 again after 20 s
chaos: 2026-12-04T20:00:20Z epoch=1796414420.461 app1 is healthy
```

## Invariant checks

```
check                                                             result  violations
per (sku,node): available+reserved+sold = initial_sellable        PASS    0
per bucket: reserved = lines of HELD/IN_CHECKOUT                  PASS    0
per bucket: sold = lines of CONSUMED                              PASS    0
no negative stock                                                 PASS    0
no HELD reservation more than 10 s past expiry                    PASS    0
orders.status = sagas.step                                        PASS    0
each order's reservation is in the matching state                 PASS    0
every abandoned reservation: EXPIRED, never ordered               PASS    0
no node below safety stock: reserved+sold <= initial_sellable     PASS    0
no order allocated to a node without sellable stock               PASS    0
shipments = reserved lines for CONFIRMED orders, none for others  PASS    0
order amount = reserved qty x price                               PASS    0
every CHARGED charge: one CONFIRMED order, or refunded            PASS    0
every CONFIRMED order: exactly one unrefunded charge              PASS    0
every charge is for the order's amount                            PASS    0
no MANUAL_REVIEW order                                            PASS    0
no saga non-terminal for over 6 min                               PASS    0
```

## Idempotency replay

```
replayed 500 express checkout keys: {'OUT_OF_STOCK': 456, 'CONFIRMED': 38, 'PAYMENT_DECLINED': 6}
replayed 82 two-step checkout keys: {'CONFIRMED': 65, 'PAYMENT_DECLINED': 17}
replayed 200 reservation keys: {'OUT_OF_STOCK': 173, 'HELD': 27}
before replays: {'orders': 340, 'reservations': 495, 'shipments': 473, 'sold_units': 748}
after replays : {'orders': 340, 'reservations': 495, 'shipments': 473, 'sold_units': 748}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.06 / 0.09 | 0.22 / 0.31 / 0.41 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.06 / 0.10 | 0.21 / 0.30 / 0.37 | 0.0% |

- Stock: the `flash` scenario as found in the database (1250 stock rows). Every cart
  is allocated against the same full stock; nothing is reserved between carts.
- random: 2-5 random SKUs, qty 1 (one line in four asks for 2), random ship-to within ~25 km.
- split-prone: one warehouse picked at random; 2-5 SKUs it holds, qty 1, random ship-to.
  One shipment is always possible, but nearer stores often hold single lines.
- Greedy = per line, the nearest node that can supply the full qty.
- Distance = sum over shipping nodes of node → ship-to (haversine). Fewer shipments can mean
  more kilometres: shipments come first in the comparison key.
- Times are wall-clock per cart in this process; ours includes building the explanation.
- Carts skipped as unfillable: random 0, split-prone 0.

## Hot-SKU benchmark (1 vs 8 shards)

### Medians of 3

| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |
|---|---|---|---|---|---|
| http | 610 | 845 | +39% | 2953 → 2079 | 18.4 → 3.6 |
| direct | 489 | 1404 | +187% | 3886 → 1351 | 27.8 → 13.0 |

### Every run

| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| http | 1 | 1 | 610 | 679 | 2067 | 2953 | 3050 | 18.4 / 39 | — | — | — | — | 0 | 0 | 52% / 52% / 122% / 82% |
| http | 8 | 2 | 856 | 989 | 1710 | 2071 | 2121 | 3.8 / 17 | 780 | 1220 | 0 | 0 | 0 | 0 | 67% / 64% / 107% / 102% |
| http | 1 | 3 | 597 | 658 | 2135 | 3033 | 3147 | 17.8 / 39 | — | — | — | — | 0 | 0 | 53% / 53% / 118% / 82% |
| http | 8 | 4 | 842 | 987 | 1702 | 2079 | 2131 | 3.5 / 18 | 781 | 1219 | 0 | 0 | 0 | 0 | 66% / 63% / 96% / 102% |
| http | 1 | 5 | 624 | 697 | 1979 | 2883 | 2954 | 20.3 / 39 | — | — | — | — | 0 | 0 | 52% / 51% / 117% / 83% |
| http | 8 | 6 | 845 | 983 | 1767 | 2123 | 2157 | 3.6 / 18 | 739 | 1261 | 0 | 0 | 0 | 0 | 65% / 63% / 93% / 103% |
| direct | 1 | 1 | 479 | 491 | 2215 | 3974 | 4119 | 29.9 / 38 | — | — | — | — | 0 | 0 | 5% / 3% / 112% / 36% |
| direct | 8 | 2 | 1361 | 1420 | 864 | 1398 | 1434 | 13.1 / 21 | 644 | 1356 | 0 | 0 | 0 | 0 | 5% / 6% / 233% / 84% |
| direct | 1 | 3 | 496 | 508 | 2146 | 3846 | 3986 | 26.7 / 38 | — | — | — | — | 0 | 0 | 3% / 3% / 111% / 36% |
| direct | 8 | 4 | 1404 | 1461 | 776 | 1351 | 1394 | 13.0 / 22 | 624 | 1376 | 0 | 0 | 0 | 0 | 5% / 1% / 227% / 84% |
| direct | 1 | 5 | 489 | 502 | 2227 | 3886 | 4036 | 27.8 / 39 | — | — | — | — | 0 | 0 | 4% / 3% / 112% / 36% |
| direct | 8 | 6 | 1432 | 1505 | 760 | 1321 | 1362 | 11.7 / 21 | 650 | 1350 | 0 | 0 | 0 | 0 | 5% / 6% / 230% / 84% |

Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3; short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).

### Interpretation

- Through nginx, 8 shards give 845 reservations/s against 610 with 1 shard: +39% (medians of 3). p95 goes from 2953 to 2079 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.4 with 1 shard, 3.6 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 38%, targeted wait 62%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 489/s → 1404/s, +187%. That process used 84% of a core at 8 shards.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 66% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 119% → 99%; the load client peaked at 103%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 103% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (3.6 sessions waiting at 8 shards). The no-HTTP run (+187%) shows what the database side allows.

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.

## ERROR lines in the app logs (count, event)

```
none
```
