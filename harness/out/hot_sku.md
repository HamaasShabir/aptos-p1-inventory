# Hot-SKU benchmark: 1 vs 8 shards (seed 42)

One SKU at one node, 5,000 units. Each run: reseed, 100 warm-up reserves, then 2000 reserves of qty 1 sent at once. Runs alternate 1, 8, 1, 8, 1, 8 shards.
**http**: POST /reservations through nginx to both replicas, sent from a container on the compose network (100 client pools x 20 fresh connections per run; client = that container). **direct**: the same reserve function called in this process on 40 DB connections, no HTTP (diagnostic).

## Medians of 3

| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |
|---|---|---|---|---|---|
| http | 635 | 871 | +37% | 2835 → 2066 | 18.4 → 4.6 |
| direct | 1270 | 1921 | +51% | 1455 → 988 | 22.2 → 9.8 |

## Every run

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

## Interpretation

- Through nginx, 8 shards give 871 reservations/s against 635 with 1 shard: +37% (medians of 3). p95 goes from 2835 to 2066 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.4 with 1 shard, 4.6 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 36%, targeted wait 64%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1270/s → 1921/s, +51%. That process used 100% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 53% at 1 shard and 63% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 124% → 102%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.6 sessions waiting at 8 shards).

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.
