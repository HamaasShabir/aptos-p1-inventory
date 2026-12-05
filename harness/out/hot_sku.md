# Hot-SKU benchmark: 1 vs 8 shards (seed 42)

One SKU at one node, 5,000 units. Each run: reseed, 100 warm-up reserves, then 2000 reserves of qty 1 sent at once. Runs alternate 1, 8, 1, 8, 1, 8 shards.
**http**: POST /reservations through nginx to both replicas, sent from a container on the compose network (100 client pools x 20 fresh connections per run; client = that container). **direct**: the same reserve function called in this process on 40 DB connections, no HTTP (diagnostic).

## Medians of 3

| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |
|---|---|---|---|---|---|
| http | 656 | 874 | +33% | 2688 → 2034 | 16.1 → 4.3 |
| direct | 1247 | 1938 | +55% | 1526 → 976 | 19.2 → 10.0 |

## Every run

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

## Interpretation

- Through nginx, 8 shards give 874 reservations/s against 656 with 1 shard: +33% (medians of 3). p95 goes from 2688 to 2034 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 16.1 with 1 shard, 4.3 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 35%, targeted wait 65%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 1247/s → 1938/s, +55%. That process used 99% of a core at 8 shards, so this gain is a lower bound too.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 63% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 125% → 103%; the load client peaked at 102%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 102% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (4.3 sessions waiting at 8 shards). The no-HTTP run (+55%) shows what the database side allows.

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.
