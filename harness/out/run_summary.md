# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-05T10:01:03Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 720 + reserved 0 + available 480; abandoned reservations: 166, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 7/7 checks; safety stock kept by construction (buckets hold sellable stock only; row 1 checks the totals); 330 orders, 277 CONFIRMED, 5 PAYMENT_FAILED; 277 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 82 two-step checkout keys replayed (124 with an order, 9 of those first answered 202; 458 without, byte for byte) and 200 reservation keys byte for byte {201: 31, 409: 169}; new orders 0; 330 orders for 330 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 302.1 s after the kill (limit 360 s, margin 57.9 s); quiet 300.6 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 18, 18 of them final, the last one 16 s after the kill; HELD reservations at the kill: 190; abandoned reservations created: 166, expired by the sweeper: 166; kill triggered after 1.0 s with 152 orders and 174 HELD reservations (wanted 150 and 50); at the kill 253 requests in flight, 4466 of 5082 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 21.4 s, abandoned shoppers all sent within 2.7 s; 0 of 5082 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PASS | hot-SKU 1 vs 8 shards: HTTP gain +33% (656 -> 874 reservations/s, p95 2688 -> 2034 ms, medians of 3); no-HTTP gain +55%; 409s 0, errors 0; invariant intact after every run; invariant re-check on the 8-shard data PASS. Explanation API PASS: 100/100 sampled CONFIRMED orders (of 277): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       210         67          0     277
HELD                              0          0        166     166
OUT_OF_STOCK                   3252        918        334    4504
PAYMENT_DECLINED                 33         15          0      48
PAYMENT_FAILED                    5          0          0       5
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 2.7 s
shoppers / requests      : 5000 / 5082
first answers complete   : 12.7 s (394.9 shoppers/s)
load total duration      : 21.4 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 329  p95 1018  p99 1642  max 12309
client retries           : 46 on 46 keys {'http_502': 46}
202 answers followed up  : 28
false-OOS candidates     : 2 of 4504 OUT_OF_STOCK answers (all 5 attempts lost a race; stock may have remained)
```

## Replica kill

```
chaos: 2026-12-05T09:55:23Z epoch=1796464523.460 killing app1 with SIGKILL
chaos: 2026-12-05T09:55:23Z epoch=1796464523.722 app1 is exited, exit code 137
chaos: 2026-12-05T09:55:43Z epoch=1796464543.842 starting app1 again after 20 s
chaos: 2026-12-05T09:55:46Z epoch=1796464546.813 app1 is healthy
```

## Recovery after the kill

```
t+24 s: reserved=468 open sagas=0
t+40 s: reserved=468 open sagas=0
t+55 s: reserved=468 open sagas=0
t+70 s: reserved=468 open sagas=0
t+85 s: reserved=468 open sagas=0
t+100 s: reserved=468 open sagas=0
t+115 s: reserved=468 open sagas=0
t+130 s: reserved=468 open sagas=0
t+146 s: reserved=468 open sagas=0
t+161 s: reserved=468 open sagas=0
t+176 s: reserved=468 open sagas=0
t+191 s: reserved=468 open sagas=0
t+206 s: reserved=468 open sagas=0
t+221 s: reserved=468 open sagas=0
t+236 s: reserved=468 open sagas=0
t+252 s: reserved=468 open sagas=0
t+267 s: reserved=468 open sagas=0
t+282 s: reserved=468 open sagas=0
t+297 s: reserved=468 open sagas=0
slowest taken-over saga 76f3fa59-d05b-47af-b9d6-8fed1b757a64: attempts 1, last_error None
     -0.0 s  -                -> RESERVED         app1:ce856bc4  {"event": "created"}
      0.0 s  RESERVED         -> PAYMENT_PENDING  app1:ce856bc4  {}
     15.8 s  PAYMENT_PENDING  -> PAYMENT_PENDING  app2:6773c0bd  {"event": "takeover", "previous_owner": "app1:ce856bc4"}
     15.9 s  PAYMENT_PENDING  -> PAID             app2:6773c0bd  {"psp": "CHARGED", "via": "recharge"}
     15.9 s  PAID             -> CONFIRMED        app2:6773c0bd  {}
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
every PAYMENT_FAILED order: no charge, no shipments                     PASS    0
no MANUAL_REVIEW order                                                  PASS    0
no saga non-terminal for over 6 min                                     PASS    0
```

## Idempotency replay

```
replayed 500 express checkout keys: {'OUT_OF_STOCK': 458, 'CONFIRMED': 36, 'PAYMENT_DECLINED': 5, 'PAYMENT_FAILED': 1}
replayed 82 two-step checkout keys: {'CONFIRMED': 67, 'PAYMENT_DECLINED': 15}
replayed 200 reservation keys: {'OUT_OF_STOCK': 169, 'HELD': 31}
before replays: {'orders': 330, 'reservations': 496, 'shipments': 449, 'sold_units': 720}
after replays : {'orders': 330, 'reservations': 496, 'shipments': 449, 'sold_units': 720}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.07 / 0.21 | 0.27 / 0.38 / 0.75 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.06 / 0.07 | 0.27 / 0.36 / 0.41 | 0.0% |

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
| http | 656 | 874 | +33% | 2688 → 2034 | 16.1 → 4.3 |
| direct | 1247 | 1938 | +55% | 1526 → 976 | 19.2 → 10.0 |

### Every run

| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| http | 1 | 1 | 652 | 724 | 1881 | 2779 | 2849 | 19.3 / 39 | — | — | — | — | 0 | 0 | 52% / 52% / 128% / 83% |
| http | 8 | 2 | 818 | 987 | 1805 | 2150 | 2173 | 4.2 / 17 | 733 | 1267 | 0 | 0 | 0 | 0 | 60% / 60% / 102% / 102% |
| http | 1 | 3 | 675 | 750 | 1857 | 2668 | 2743 | 16.1 / 38 | — | — | — | — | 0 | 0 | 52% / 52% / 128% / 85% |
| http | 8 | 4 | 874 | 1008 | 1676 | 2034 | 2060 | 5.5 / 25 | 678 | 1322 | 0 | 0 | 0 | 0 | 66% / 64% / 113% / 102% |
| http | 1 | 5 | 656 | 744 | 1921 | 2688 | 2785 | 15.8 / 38 | — | — | — | — | 0 | 0 | 52% / 52% / 120% / 87% |
| http | 8 | 6 | 899 | 1061 | 1645 | 2002 | 2020 | 4.3 / 17 | 687 | 1313 | 0 | 0 | 0 | 0 | 62% / 63% / 95% / 102% |
| direct | 1 | 1 | 1267 | 1322 | 872 | 1467 | 1542 | 21.8 / 39 | — | — | — | — | 0 | 0 | 4% / 3% / 194% / 74% |
| direct | 8 | 2 | 1891 | 1997 | 604 | 1007 | 1037 | 10.7 / 23 | 498 | 1502 | 0 | 0 | 0 | 0 | 0% / 0% / 164% / 100% |
| direct | 1 | 3 | 1240 | 1282 | 944 | 1537 | 1587 | 18.9 / 37 | — | — | — | — | 0 | 0 | 0% / 3% / 195% / 78% |
| direct | 8 | 4 | 1971 | 2040 | 607 | 968 | 996 | 10.0 / 18 | 489 | 1511 | 0 | 0 | 0 | 0 | 5% / 5% / 158% / 100% |
| direct | 1 | 5 | 1247 | 1286 | 888 | 1526 | 1579 | 19.2 / 38 | — | — | — | — | 0 | 0 | 4% / 3% / 196% / 77% |
| direct | 8 | 6 | 1938 | 2020 | 609 | 976 | 1004 | 8.2 / 19 | 621 | 1379 | 0 | 0 | 0 | 0 | 0% / 0% / 150% / 99% |

Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3; short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).

### Interpretation

- Through nginx, 8 shards give 874 reservations/s against 656 with 1 shard: +33% (medians of 3). p95 goes from 2688 to 2034 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 16.1 with 1 shard, 4.3 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 35%, targeted wait 65%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1247/s → 1938/s, +55%. That process used 99% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 63% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 125% → 103%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.3 sessions waiting at 8 shards). The no-HTTP run (+55%) shows what the database side allows.

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.

## ERROR lines in the app logs (count, event)

```
none
```
