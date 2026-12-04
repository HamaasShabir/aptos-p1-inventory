# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-04T17:44:28Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 561 + reserved 0 + available 639; abandoned reservations: 224, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 7/7 checks; 257 orders, 221 CONFIRMED; 221 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 59 two-step checkout keys replayed (88 with an order, 10 of those first answered 202; 471 without, byte for byte) and 200 reservation keys byte for byte {201: 29, 409: 171}; new orders 0; 257 orders for 257 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 301.5 s after the kill (limit 360 s, margin 58.5 s); quiet 301.2 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 16, 16 of them final, the last one 15 s after the kill; HELD reservations at the kill: 262; abandoned reservations created: 224, expired by the sweeper: 224; kill triggered after 1.4 s with 151 orders and 253 HELD reservations (wanted 150 and 50); at the kill 252 requests in flight, 4355 of 5059 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 23.5 s, abandoned shoppers all sent within 2.0 s; 0 of 5059 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PENDING | hot-SKU: PENDING (Phase 5). Explanation API PASS: 100/100 sampled CONFIRMED orders (of 221): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       175         46          0     221
HELD                              0          0        224     224
OUT_OF_STOCK                   3302        941        276    4519
PAYMENT_DECLINED                 23         13          0      36
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 2.0 s
shoppers / requests      : 5000 / 5059
first answers complete   : 13.5 s (369.9 shoppers/s)
load total duration      : 23.5 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 432  p95 1443  p99 2543  max 12999
client retries           : 94 on 94 keys {'http_502': 93, 'connection': 1}
202 answers followed up  : 25
```

## Replica kill

```
chaos: 2026-12-04T17:39:24Z epoch=1796405964.846 killing app1 with SIGKILL
chaos: 2026-12-04T17:39:25Z epoch=1796405965.122 app1 is exited, exit code 137
chaos: 2026-12-04T17:39:45Z epoch=1796405985.159 starting app1 again after 20 s
chaos: 2026-12-04T17:39:48Z epoch=1796405988.177 app1 is healthy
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
replayed 500 express checkout keys: {'OUT_OF_STOCK': 471, 'CONFIRMED': 26, 'PAYMENT_DECLINED': 3}
replayed 59 two-step checkout keys: {'PAYMENT_DECLINED': 13, 'CONFIRMED': 46}
replayed 200 reservation keys: {'OUT_OF_STOCK': 171, 'HELD': 29}
before replays: {'orders': 257, 'reservations': 481, 'shipments': 372, 'sold_units': 561}
after replays : {'orders': 257, 'reservations': 481, 'shipments': 372, 'sold_units': 561}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.06 / 0.12 | 0.21 / 0.31 / 0.38 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.06 / 0.10 | 0.21 / 0.29 / 0.36 | 0.0% |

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

## ERROR lines in the app logs (count, event)

```
none
```
