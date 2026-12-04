# Harness run summary

full mode: 5000 shoppers, concurrency 300, seed 42, RESERVATION_TTL_S=300.
Finished 2026-12-04T17:51:53Z. Verdict: no FAIL.

| # | Definition of done | Result | Evidence |
|---|---|---|---|
| 1 | Stock invariant, per (SKU, node) and per bucket | PASS | 8/8 checks; 50 SKUs, 1250 (sku,node): sold 759 + reserved 0 + available 441; abandoned reservations: 158, not EXPIRED: 0 |
| 2 | Safety stock kept; no allocation without stock; PSP charges match orders | PASS | 7/7 checks; 337 orders, 288 CONFIRMED; 288 charges, 0 refunded |
| 3 | Idempotent replay: no new orders, same answers | PASS | 500 express + 90 two-step checkout keys replayed (129 with an order, 14 of those first answered 202; 461 without, byte for byte) and 200 reservation keys byte for byte {201: 24, 409: 176}; new orders 0; 337 orders for 337 order ids told to clients; problems 0 |
| 4 | kill -9 of app1 mid-run: recovered within 6 min | PASS | quiet 302.6 s after the kill (limit 360 s, margin 57.4 s); quiet 300.2 s after the last hold left to expire was created (limit TTL + 30 = 330 s); reserved=0, open sagas=0; sagas taken over from app1: 35, 35 of them final, the last one 16 s after the kill; HELD reservations at the kill: 177; abandoned reservations created: 158, expired by the sweeper: 158; kill triggered after 1.0 s with 155 orders and 162 HELD reservations (wanted 150 and 50); at the kill 266 requests in flight, 4730 of 5090 still to be answered; 2/2 checks; MANUAL_REVIEW 0; load took 17.7 s, abandoned shoppers all sent within 3.4 s; 0 of 5090 requests left without a proper final answer |
| 5 | Split-shipment rate strictly below greedy | PASS | split-shipment rate, random carts: greedy 87.6% -> ours 1.6%; split-prone carts: greedy 86.8% -> ours 0.0% |
| 6 | Level 3: hot-SKU throughput gain; explanation API | PENDING | hot-SKU: PENDING (Phase 5). Explanation API PASS: 100/100 sampled CONFIRMED orders (of 288): 200, nodes match the shipments |

## Load

```
load: 5000 shoppers (70% express, 20% two_step, 10% abandoned), concurrency 300, seed 42
how the shopper ended       express   two_step  abandoned   total
CONFIRMED                       211         77          0     288
HELD                              0          0        158     158
OUT_OF_STOCK                   3253        910        342    4505
PAYMENT_DECLINED                 36         13          0      49
all shoppers                   3500       1000        500    5000
(HELD = reserved and then abandoned)
abandoned shoppers sent  : all within the first 3.4 s
shoppers / requests      : 5000 / 5090
first answers complete   : 12.1 s (412.6 shoppers/s)
load total duration      : 17.7 s (until every order was final)
latency ms per request (send to first answer, retries included): p50 384  p95 1167  p99 2386  max 11740
client retries           : 128 on 128 keys {'http_502': 128}
202 answers followed up  : 47
```

## Replica kill

```
chaos: 2026-12-04T17:46:48Z epoch=1796406408.360 killing app1 with SIGKILL
chaos: 2026-12-04T17:46:48Z epoch=1796406408.539 app1 is exited, exit code 137
chaos: 2026-12-04T17:47:08Z epoch=1796406428.583 starting app1 again after 20 s
chaos: 2026-12-04T17:47:11Z epoch=1796406431.655 app1 is healthy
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
replayed 500 express checkout keys: {'OUT_OF_STOCK': 461, 'PAYMENT_DECLINED': 5, 'CONFIRMED': 34}
replayed 90 two-step checkout keys: {'CONFIRMED': 77, 'PAYMENT_DECLINED': 13}
replayed 200 reservation keys: {'OUT_OF_STOCK': 176, 'HELD': 24}
before replays: {'orders': 337, 'reservations': 495, 'shipments': 461, 'sold_units': 759}
after replays : {'orders': 337, 'reservations': 495, 'shipments': 461, 'sold_units': 759}
```

## Allocation benchmark (greedy baseline)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.07 / 0.10 | 0.22 / 0.31 / 0.44 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.06 / 0.17 | 0.21 / 0.30 / 0.38 | 0.0% |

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
