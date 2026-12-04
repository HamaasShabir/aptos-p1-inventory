# Omnichannel inventory reservation & allocation

## What you need

| To do this | You need on your machine |
|---|---|
| Run the service, seed it, run the proof run and the benchmarks | Docker with Compose 2.20 or later (tested on 5.8.1; `make harness` checks it), make, bash |
| Run the tests (`make test`, `make stress`) | the same, plus Python 3.12 (installed into `.venv` by `make venv`) |

The stack publishes ports 8080 (nginx), 9000 (mock PSP) and 5433 (Postgres) on 127.0.0.1; if one is taken, pick others for every command, e.g. `export APTOS_HTTP_PORT=18080 APTOS_PSP_PORT=19000 APTOS_PG_PORT=15433` (the harness itself does not use them). The times below were measured on a Mac with Docker Desktop (12 CPUs) with the base images already downloaded. The very first run also downloads them and installs packages, which depends on your network.

## Quickstart

Needs only Docker (+ make + bash). No Python on your machine. Run from the repo root, in this order:

```sh
docker compose up -d --build --wait   # postgres, migrations, app1, app2, nginx :8080, mock PSP :9000; about 15 s
make seed                             # flash scenario: 50 SKUs, 1,200 units; a few seconds
make check                            # stock, order and payment invariants (run when quiet); a few seconds
docker compose down                   # stop; add -v to delete the database; a few seconds
```

A plain `docker compose up` (in the foreground) starts the same services. `make seed`, `make check` and the harness run their Python in a one-off `harness` container on the compose network, which `docker compose up` does not start.

## Proof run

Needs only Docker (+ make + bash). In this order:

```sh
make harness-fast   # TTL 20 s, 1,000 shoppers, one replica killed for 8 s; about 1.5 min
make harness        # real TTL (300 s), 5,000 shoppers, one replica killed for 20 s; about 6 min
```

`make harness` alone is the full proof; the fast run is a quicker first look. Both overwrite the report, so run the full one last.

Both start with `docker compose down -v`, so they **delete the database**. `harness/run_all.sh` runs on your machine and drives docker compose; every Python step runs in the `harness` container, so no load goes through Docker's host port forwarding. It seeds the flash scenario (50 SKUs, 1,200 units) and sends shoppers through nginx at concurrency 300:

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

The pieces also run on their own from the repo root, against a running and seeded stack:

```sh
docker compose --profile harness run --rm harness python harness/load_checkout.py    # under 1 min
docker compose --profile harness run --rm harness python harness/idem_replay.py      # after that load; a few seconds
bash harness/chaos_kill.sh app1 20                                                   # kill -9 app1, start it 20 s later
make alloc-bench                                                                     # after make seed; a few seconds
```

The repo is mounted read-only into the container, except `harness/out`, which it writes (on Linux those files are owned by root). After changing `harness/requirements.txt`, rebuild with `make harness-image`.

## Hot-SKU sharding

Needs only Docker (+ make + bash) and a running stack (`make up`).

```sh
make seed SCENARIO=hot-sku SHARDS=8   # one SKU, one node, 5,000 units in 8 bucket rows; a few seconds
make hot-sku-bench                    # 1 vs 8 shards, 3 runs each; about 1 min
```

The benchmark reseeds before every run and writes `harness/out/hot_sku.md` (committed). It exits non-zero on an error answer, on 409s above 1% of a run, or on a broken invariant; a small gain is reported, not failed.

`POST /admin/skus/{sku}/shards {"node_id": ..., "count": 1-64}` (Idempotency-Key required) spreads that pair's available stock evenly over `count` shards in one transaction and answers with every shard's available/reserved/sold before and after. Reserved and sold never move. `GET /admin/shard-stats` shows, for the replica that answers, how its multi-shard reserves ended (probe hit, targeted wait, full fallback, short).

## Tests

Unlike everything above, the tests run on your machine and need Python 3.12. In this order:

```sh
make venv     # creates .venv from requirements-dev.txt (another interpreter: make venv PYTHON=/path/to/python3.12); under 1 min
make test     # starts the stack with TEST_MODE=1, then runs both test passes; about 6 min
make stress   # race, contention and sweeper tests, 10 runs each, prints the pass count; about 7 min (10 x one measured pass)
make up       # afterwards: back to a stack without the test switches; about 10 s
```

`make test` and `make stress` stop with a message if `.venv` is missing.

## Test-only switches

All of these are ignored unless the replicas run with `TEST_MODE=1` (the `make test` targets set it; `make up` does not).

| Switch | Effect |
|---|---|
| `X-Force-Outcome: charge\|decline\|timeout_charged\|timeout_not_charged\|late_record` on `POST /checkout` | Forwarded to the mock PSP with the first charge only. Re-charges from recovery use the mock's default outcome. |
| `X-Force-Sell-Fail: 1` on `POST /checkout` | The PAID step refuses to sell, so the order goes through REFUNDING to FAILED_REFUNDED. |
| `CRASH_AT=<point>` env on a replica | The replica kills itself with SIGKILL at that point. Points: `after_tx_a`, `after_payment_pending`, `after_psp_response`, `after_paid`, `in_sell_tx` (before commit), `after_refunding`, `after_refund_response`. |
| `POST /reset {"force_outcome": ...}` on the mock PSP (:9000) | Forgets all charges and refunds, reseeds its RNG and sets the default outcome. `make seed` and every test call it. |

Example: `TEST_MODE=1 CRASH_AT=after_paid docker compose up -d --no-deps app1`.
