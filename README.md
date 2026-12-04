# Omnichannel inventory reservation & allocation

```sh
docker compose up
make seed
```

## Tests

```sh
make test     # starts the stack with TEST_MODE=1, then runs both test passes
make stress   # race, contention and sweeper tests, 10 runs each, prints the pass count
make check    # stock, order and payment invariants (run when the system is quiet)
```

## Proof run

```sh
make harness        # real TTL (300 s), 5,000 shoppers, one replica killed for 20 s; about 6 min
make harness-fast   # TTL 20 s, 1,000 shoppers, replica down for 8 s; about 1 min
```

Both start with `docker compose down -v`, so they **delete the database**. `harness/run_all.sh` then seeds the flash scenario (50 SKUs, 1,200 units) and sends shoppers through nginx at concurrency 300:

| Flow | Share | Requests |
|---|---|---|
| express | 70% | `POST /checkout` with the cart |
| two_step | 20% | `POST /reservations`, a random 0–2 s pause, then `POST /checkout {reservation_id}` with its own key |
| abandoned | 10% | `POST /reservations`, never checked out |

All abandoned shoppers start in an opening wave of about 3 s, each mixed with two express or two_step shoppers; the rest follow.

With a 5-minute TTL, a hold made late in a long run expires up to 300 s after it was made, which eats into the 6-minute recovery limit. The harness therefore front-loads the abandoned carts, and the recovery row prints the load's duration, the quiet time after the kill and after the last hold left to expire, and the remaining margin (360 s minus the quiet time after the kill), so a slow machine is visible rather than a surprise. The row passes only if the system is quiet within 360 s of the kill and within TTL + 30 s of that last hold.

It kills app1 with SIGKILL while the load runs, as soon as 150 orders and 50 HELD reservations exist (if that does not happen within 10 s, it kills anyway and the recovery row fails). Then it waits until nothing is reserved and every saga is final; in the full run that includes the abandoned holds expiring after 300 s. The checks cover stock invariants, safety stock, PSP charge reconciliation, recovery time, idempotent replay, split rate against greedy, and the explanation API.

It prints one PASS/FAIL row per item and exits non-zero on any FAIL. The report goes to `harness/out/run_summary.md`, which is committed as the record of the latest proof run; either target overwrites it, so run `make harness` last before committing. Step logs are in `harness/out/logs/`.

After those checks it runs the hot-SKU benchmark (below) and the invariant checker once more on the sharded data it leaves.

The pieces also run on their own from the repo root: `python -m harness.load_checkout`, `python -m harness.idem_replay`, `bash harness/chaos_kill.sh app1 20`.

## Hot-SKU sharding

```sh
make seed SCENARIO=hot-sku SHARDS=8   # one SKU, one node, 5,000 units in 8 bucket rows
make hot-sku-bench                    # 1 vs 8 shards, 3 runs each, about 1 min; needs a running stack
```

The benchmark reseeds before every run and writes `harness/out/hot_sku.md` (committed). It exits non-zero on an error answer, on 409s above 1% of a run, or on a broken invariant; a small gain is reported, not failed.

`POST /admin/skus/{sku}/shards {"node_id": ..., "count": 1-64}` (Idempotency-Key required) spreads that pair's available stock evenly over `count` shards in one transaction and answers with every shard's available/reserved/sold before and after. Reserved and sold never move. `GET /admin/shard-stats` shows, for the replica that answers, how its multi-shard reserves ended (probe hit, targeted wait, full fallback, short).

## Test-only switches

All of these are ignored unless the replicas run with `TEST_MODE=1` (the `make test` targets set it; `make up` does not).

| Switch | Effect |
|---|---|
| `X-Force-Outcome: charge\|decline\|timeout_charged\|timeout_not_charged\|late_record` on `POST /checkout` | Forwarded to the mock PSP with the first charge only. Re-charges from recovery use the mock's default outcome. |
| `X-Force-Sell-Fail: 1` on `POST /checkout` | The PAID step refuses to sell, so the order goes through REFUNDING to FAILED_REFUNDED. |
| `CRASH_AT=<point>` env on a replica | The replica kills itself with SIGKILL at that point. Points: `after_tx_a`, `after_payment_pending`, `after_psp_response`, `after_paid`, `in_sell_tx` (before commit), `after_refunding`, `after_refund_response`. |
| `POST /reset {"force_outcome": ...}` on the mock PSP (:9000) | Forgets all charges and refunds, reseeds its RNG and sets the default outcome. `make seed` and every test call it. |

Example: `TEST_MODE=1 CRASH_AT=after_paid docker compose up -d --no-deps app1`.
