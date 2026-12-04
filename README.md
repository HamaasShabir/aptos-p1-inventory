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
make harness        # real TTL (300 s), 5,000 checkouts, one replica killed for 20 s
make harness-fast   # TTL 20 s, 1,000 checkouts, replica down for 8 s
```

Both start with `docker compose down -v`, so they **delete the database**. `harness/run_all.sh` then seeds the flash scenario (50 SKUs, 1,200 units), sends express checkouts through nginx at concurrency 300, kills app1 with SIGKILL in the middle (once 150 orders exist, at the latest after 10 s), and runs the checks: stock invariants, safety stock, PSP charge reconciliation, recovery time, idempotent replay, split rate against greedy, and the explanation API. It prints one PASS/FAIL row per item, writes `harness/out/run_summary.md` and exits non-zero on any FAIL. Step logs are in `harness/out/logs/`.

The pieces also run on their own from the repo root: `python -m harness.load_checkout`, `python -m harness.idem_replay`, `bash harness/chaos_kill.sh app1 20`.

## Test-only switches

All of these are ignored unless the replicas run with `TEST_MODE=1` (the `make test` targets set it; `make up` does not).

| Switch | Effect |
|---|---|
| `X-Force-Outcome: charge\|decline\|timeout_charged\|timeout_not_charged\|late_record` on `POST /checkout` | Forwarded to the mock PSP with the first charge only. Re-charges from recovery use the mock's default outcome. |
| `X-Force-Sell-Fail: 1` on `POST /checkout` | The PAID step refuses to sell, so the order goes through REFUNDING to FAILED_REFUNDED. |
| `CRASH_AT=<point>` env on a replica | The replica kills itself with SIGKILL at that point. Points: `after_tx_a`, `after_payment_pending`, `after_psp_response`, `after_paid`, `in_sell_tx` (before commit), `after_refunding`, `after_refund_response`. |
| `POST /reset {"force_outcome": ...}` on the mock PSP (:9000) | Forgets all charges and refunds, reseeds its RNG and sets the default outcome. `make seed` and every test call it. |

Example: `TEST_MODE=1 CRASH_AT=after_paid docker compose up -d --no-deps app1`.
