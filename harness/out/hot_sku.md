# Hot-SKU benchmark: 1 vs 8 shards (seed 42)

One SKU at one node, 5,000 units. Each run: reseed, 100 warm-up reserves, then 2000 reserves of qty 1 sent at once. Runs alternate 1, 8, 1, 8, 1, 8 shards.
**http**: POST /reservations through nginx to both replicas, sent from a container on the compose network (100 client pools x 20 fresh connections per run; client = that container). **direct**: the same reserve function called in this process on 40 DB connections, no HTTP (diagnostic).

## Medians of 3

| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |
|---|---|---|---|---|---|
| http | 629 | 851 | +35% | 2843 → 2088 | 18.3 → 4.4 |
| direct | 1273 | 1882 | +48% | 1490 → 1021 | 20.4 → 9.4 |

## Every run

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

## Interpretation

- Through nginx, 8 shards give 851 reservations/s against 629 with 1 shard: +35% (medians of 3). p95 goes from 2843 to 2088 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.3 with 1 shard, 4.4 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 37%, targeted wait 63%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1273/s → 1882/s, +48%. That process used 96% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 62% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 124% → 100%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.4 sessions waiting at 8 shards).

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.
