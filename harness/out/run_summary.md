# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-04T20:37:40Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 766 + reserved 0 + available 434; abandoned reservations: 151, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 7/7 checks; 342 orders, 292 CONFIRMED; 292 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 81 two-step checkout keys replayed (121 with an order, 11 of those first answered 202; 460 without, byte for byte) and 200 reservation keys byte for byte {201: 21, 409: 179}; new orders 0; 342 orders for 342 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 301.8 s after the kill (limit 360 s, margin 58.2 s); quiet 300.5 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 24, 24 of them final, the last one 26 s after the kill; HELD reservations at the kill: 170; abandoned reservations created: 151, expired by the sweeper: 151; kill triggered after 1.0 s with 154 orders and 157 HELD reservations (wanted 150 and 50); at the kill 238 requests in flight, 4476 of 5081 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 28.4 s, abandoned shoppers all sent within 3.0 s; 0 of 5081 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PASS | hot-SKU 1 vs 8 shards: HTTP gain +37% (635 -> 871 reservations/s, p95 2835 -> 2066 ms, medians of 3); no-HTTP gain +51%; 409s 0, errors 0; invariant intact after every run; invariant re-check on the 8-shard data PASS. Explanation API PASS: 100/100 sampled CONFIRMED orders (of 292): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       222         70          0     292
HELD                              0          0        151     151
OUT_OF_STOCK                   3239        919        349    4507
PAYMENT_DECLINED                 39         11          0      50
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 3.0 s
shoppers / requests      : 5000 / 5081
first answers complete   : 12.8 s (391.9 shoppers/s)
load total duration      : 28.4 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 340  p95 1047  p99 1692  max 12308
client retries           : 66 on 66 keys {'http_502': 66}
202 answers followed up  : 32
```

## Replica kill

```
chaos: 2026-12-04T20:32:00Z epoch=1796416320.932 killing app1 with SIGKILL
chaos: 2026-12-04T20:32:01Z epoch=1796416321.194 app1 is exited, exit code 137
chaos: 2026-12-04T20:32:21Z epoch=1796416341.360 starting app1 again after 20 s
chaos: 2026-12-04T20:32:24Z epoch=1796416344.374 app1 is healthy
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
replayed 500 express checkout keys: {'OUT_OF_STOCK': 460, 'CONFIRMED': 36, 'PAYMENT_DECLINED': 4}
replayed 81 two-step checkout keys: {'CONFIRMED': 70, 'PAYMENT_DECLINED': 11}
replayed 200 reservation keys: {'OUT_OF_STOCK': 179, 'HELD': 21}
before replays: {'orders': 342, 'reservations': 493, 'shipments': 469, 'sold_units': 766}
after replays : {'orders': 342, 'reservations': 493, 'shipments': 469, 'sold_units': 766}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.06 / 0.09 | 0.23 / 0.31 / 0.36 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.07 / 0.13 | 0.23 / 0.32 / 0.50 | 0.0% |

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
| http | 635 | 871 | +37% | 2835 → 2066 | 18.4 → 4.6 |
| direct | 1270 | 1921 | +51% | 1455 → 988 | 22.2 → 9.8 |

### Every run

| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| http | 1 | 1 | 635 | 713 | 2022 | 2835 | 2937 | 18.4 / 38 | — | — | — | — | 0 | 0 | 51% / 51% / 123% / 85% |
| http | 8 | 2 | 871 | 1030 | 1698 | 2066 | 2090 | 4.8 / 19 | 753 | 1247 | 0 | 0 | 0 | 0 | 62% / 63% / 106% / 102% |
| http | 1 | 3 | 622 | 689 | 1950 | 2902 | 2991 | 18.6 / 38 | — | — | — | — | 0 | 0 | 53% / 53% / 125% / 81% |
| http | 8 | 4 | 871 | 1030 | 1666 | 2056 | 2072 | 4.6 / 23 | 713 | 1287 | 0 | 0 | 0 | 0 | 62% / 62% / 99% / 102% |
| http | 1 | 5 | 688 | 770 | 1781 | 2600 | 2673 | 17.7 / 39 | — | — | — | — | 0 | 0 | 54% / 54% / 123% / 86% |
| http | 8 | 6 | 833 | 964 | 1707 | 2105 | 2140 | 4.3 / 18 | 712 | 1288 | 0 | 0 | 0 | 0 | 63% / 64% / 100% / 101% |
| direct | 1 | 1 | 1257 | 1307 | 901 | 1491 | 1556 | 23.5 / 38 | — | — | — | — | 0 | 0 | 3% / 0% / 194% / 75% |
| direct | 8 | 2 | 1921 | 2007 | 633 | 988 | 1016 | 9.8 / 16 | 437 | 1563 | 0 | 0 | 0 | 0 | 5% / 5% / 158% / 100% |
| direct | 1 | 3 | 1367 | 1413 | 841 | 1395 | 1437 | 22.2 / 38 | — | — | — | — | 0 | 0 | 4% / 3% / 205% / 79% |
| direct | 8 | 4 | 1963 | 2049 | 623 | 981 | 1000 | 9.3 / 16 | 487 | 1513 | 0 | 0 | 0 | 0 | 0% / 0% / 157% / 100% |
| direct | 1 | 5 | 1270 | 1331 | 896 | 1455 | 1537 | 21.5 / 37 | — | — | — | — | 0 | 0 | 3% / 3% / 196% / 77% |
| direct | 8 | 6 | 1898 | 1981 | 609 | 1006 | 1034 | 10.2 / 17 | 468 | 1532 | 0 | 0 | 0 | 0 | 5% / 5% / 155% / 99% |

Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3; short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).

### Interpretation

- Through nginx, 8 shards give 871 reservations/s against 635 with 1 shard: +37% (medians of 3). p95 goes from 2835 to 2066 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.4 with 1 shard, 4.6 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 36%, targeted wait 64%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1270/s → 1921/s, +51%. That process used 100% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 53% at 1 shard and 63% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 124% → 102%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.6 sessions waiting at 8 shards).

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.

## ERROR lines in the app logs (count, event)

```
none
```
