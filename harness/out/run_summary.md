# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-04T21:39:34Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 758 + reserved 0 + available 442; abandoned reservations: 159, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 6/6 checks; safety stock kept by construction (buckets hold sellable stock only; row 1 checks the totals); 341 orders, 291 CONFIRMED; 291 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 84 two-step checkout keys replayed (127 with an order, 9 of those first answered 202; 457 without, byte for byte) and 200 reservation keys byte for byte {201: 23, 409: 177}; new orders 0; 341 orders for 341 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 302.2 s after the kill (limit 360 s, margin 57.8 s); quiet 300.5 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 18, 18 of them final, the last one 15 s after the kill; HELD reservations at the kill: 188; abandoned reservations created: 159, expired by the sweeper: 159; kill triggered after 1.1 s with 160 orders and 181 HELD reservations (wanted 150 and 50); at the kill 232 requests in flight, 4455 of 5084 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 33.4 s, abandoned shoppers all sent within 2.9 s; 0 of 5084 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PASS | hot-SKU 1 vs 8 shards: HTTP gain +35% (629 -> 851 reservations/s, p95 2843 -> 2088 ms, medians of 3); no-HTTP gain +48%; 409s 0, errors 0; invariant intact after every run; invariant re-check on the 8-shard data PASS. Explanation API PASS: 100/100 sampled CONFIRMED orders (of 291): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       220         71          0     291
HELD                              0          0        159     159
OUT_OF_STOCK                   3243        916        341    4500
PAYMENT_DECLINED                 37         13          0      50
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 2.9 s
shoppers / requests      : 5000 / 5084
first answers complete   : 13.7 s (364.5 shoppers/s)
load total duration      : 33.4 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 358  p95 1104  p99 1818  max 13026
client retries           : 62 on 62 keys {'http_502': 62}
202 answers followed up  : 28
false-OOS candidates     : 3 of 4500 OUT_OF_STOCK answers (all 5 attempts lost a race; stock may have remained)
```

## Replica kill

```
chaos: 2026-12-04T21:33:53Z epoch=1796420033.306 killing app1 with SIGKILL
chaos: 2026-12-04T21:33:53Z epoch=1796420033.563 app1 is exited, exit code 137
chaos: 2026-12-04T21:34:13Z epoch=1796420053.707 starting app1 again after 20 s
chaos: 2026-12-04T21:34:16Z epoch=1796420056.803 app1 is healthy
```

## Recovery after the kill

```
t+33 s: reserved=440 open sagas=0
t+48 s: reserved=440 open sagas=0
t+63 s: reserved=440 open sagas=0
t+78 s: reserved=440 open sagas=0
t+94 s: reserved=440 open sagas=0
t+109 s: reserved=440 open sagas=0
t+124 s: reserved=440 open sagas=0
t+139 s: reserved=440 open sagas=0
t+154 s: reserved=440 open sagas=0
t+169 s: reserved=440 open sagas=0
t+184 s: reserved=440 open sagas=0
t+199 s: reserved=440 open sagas=0
t+215 s: reserved=440 open sagas=0
t+230 s: reserved=440 open sagas=0
t+245 s: reserved=440 open sagas=0
t+260 s: reserved=440 open sagas=0
t+275 s: reserved=440 open sagas=0
t+290 s: reserved=440 open sagas=0
slowest taken-over saga 0bf10ad2-74d6-437c-a543-636fa0961c3f: attempts 1, last_error None
     -0.1 s  -                -> RESERVED         app1:66f0df0a  {"event": "created"}
      0.0 s  RESERVED         -> PAYMENT_PENDING  app1:66f0df0a  {}
     15.2 s  PAYMENT_PENDING  -> PAYMENT_PENDING  app2:bc50309a  {"event": "takeover", "previous_owner": "app1:66f0df0a"}
     15.2 s  PAYMENT_PENDING  -> PAID             app2:bc50309a  {"psp": "CHARGED", "via": "recharge"}
     15.2 s  PAID             -> CONFIRMED        app2:bc50309a  {}
```

## Invariant checks

```
check                                                                   result  violations
per (sku,node): available+reserved+sold = initial_sellable              PASS    0
per bucket: reserved = lines of HELD/IN_CHECKOUT                        PASS    0
per bucket: sold = lines of CONSUMED                                    PASS    0
no negative stock                                                       PASS    0
no HELD reservation more than 10 s past expiry                          PASS    0
orders.status = sagas.step                                              PASS    0
each order's reservation is in the matching state                       PASS    0
every abandoned reservation: EXPIRED, never ordered                     PASS    0
each reservation holds stock exactly at the nodes its allocation chose  PASS    0
shipments = reserved lines for CONFIRMED orders, none for others        PASS    0
order amount = reserved qty x price                                     PASS    0
every CHARGED charge: one CONFIRMED order, or refunded                  PASS    0
every CONFIRMED order: exactly one unrefunded charge                    PASS    0
every charge is for the order's amount                                  PASS    0
no MANUAL_REVIEW order                                                  PASS    0
no saga non-terminal for over 6 min                                     PASS    0
```

## Idempotency replay

```
replayed 500 express checkout keys: {'OUT_OF_STOCK': 457, 'CONFIRMED': 40, 'PAYMENT_DECLINED': 3}
replayed 84 two-step checkout keys: {'CONFIRMED': 71, 'PAYMENT_DECLINED': 13}
replayed 200 reservation keys: {'OUT_OF_STOCK': 177, 'HELD': 23}
before replays: {'orders': 341, 'reservations': 500, 'shipments': 484, 'sold_units': 758}
after replays : {'orders': 341, 'reservations': 500, 'shipments': 484, 'sold_units': 758}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.07 / 0.15 | 0.28 / 0.43 / 0.67 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.07 / 0.33 | 0.27 / 0.42 / 0.87 | 0.0% |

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
| http | 629 | 851 | +35% | 2843 → 2088 | 18.3 → 4.4 |
| direct | 1273 | 1882 | +48% | 1490 → 1021 | 20.4 → 9.4 |

### Every run

| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| http | 1 | 1 | 622 | 696 | 2018 | 2843 | 2975 | 18.8 / 39 | — | — | — | — | 0 | 0 | 52% / 52% / 124% / 83% |
| http | 8 | 2 | 870 | 1035 | 1699 | 2043 | 2068 | 4.2 / 16 | 763 | 1237 | 0 | 0 | 0 | 0 | 62% / 63% / 110% / 102% |
| http | 1 | 3 | 629 | 701 | 2005 | 2870 | 2938 | 18.3 / 38 | — | — | — | — | 0 | 0 | 53% / 50% / 126% / 84% |
| http | 8 | 4 | 851 | 1000 | 1724 | 2088 | 2117 | 4.4 / 21 | 728 | 1272 | 0 | 0 | 0 | 0 | 63% / 62% / 98% / 102% |
| http | 1 | 5 | 666 | 741 | 1866 | 2726 | 2791 | 16.4 / 39 | — | — | — | — | 0 | 0 | 53% / 53% / 121% / 86% |
| http | 8 | 6 | 842 | 987 | 1771 | 2118 | 2143 | 4.4 / 16 | 725 | 1275 | 0 | 0 | 0 | 0 | 61% / 61% / 93% / 102% |
| direct | 1 | 1 | 1273 | 1324 | 897 | 1490 | 1536 | 20.4 / 39 | — | — | — | — | 0 | 0 | 3% / 3% / 193% / 74% |
| direct | 8 | 2 | 1882 | 1963 | 636 | 1021 | 1047 | 9.7 / 16 | 511 | 1489 | 0 | 0 | 0 | 0 | 0% / 5% / 157% / 96% |
| direct | 1 | 3 | 1293 | 1338 | 867 | 1469 | 1520 | 21.8 / 38 | — | — | — | — | 0 | 0 | 3% / 3% / 194% / 76% |
| direct | 8 | 4 | 1926 | 2008 | 626 | 990 | 1017 | 9.4 / 16 | 543 | 1457 | 0 | 0 | 0 | 0 | 5% / 0% / 152% / 96% |
| direct | 1 | 5 | 1248 | 1380 | 878 | 1513 | 1575 | 19.8 / 38 | — | — | — | — | 0 | 0 | 3% / 4% / 194% / 75% |
| direct | 8 | 6 | 1823 | 1895 | 659 | 1050 | 1077 | 9.1 / 18 | 477 | 1523 | 0 | 0 | 0 | 0 | 0% / 5% / 147% / 96% |

Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3; short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).

### Interpretation

- Through nginx, 8 shards give 851 reservations/s against 629 with 1 shard: +35% (medians of 3). p95 goes from 2843 to 2088 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.3 with 1 shard, 4.4 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 37%, targeted wait 63%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1273/s → 1882/s, +48%. That process used 96% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 62% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 124% → 100%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.4 sessions waiting at 8 shards).

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.

## ERROR lines in the app logs (count, event)

```
none
```
