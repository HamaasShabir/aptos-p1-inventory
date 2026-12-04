# Hot-SKU benchmark: 1 vs 8 shards (seed 42)

One SKU at one node, 5,000 units. Each run: reseed, 100 warm-up reserves, then 2000 reserves of qty 1 sent at once. Runs alternate 1, 8, 1, 8, 1, 8 shards.
**http**: POST /reservations through nginx to both replicas, sent from a container on the compose network (100 client pools x 20 fresh connections per run; client = that container). **direct**: the same reserve function called in this process on 40 DB connections, no HTTP (diagnostic).

## Medians of 3

| mode | 1 shard req/s | 8 shards req/s | gain | p95 ms 1 → 8 | lock waits (mean) 1 → 8 |
|---|---|---|---|---|---|
| http | 610 | 845 | +39% | 2953 → 2079 | 18.4 → 3.6 |
| direct | 489 | 1404 | +187% | 3886 → 1351 | 27.8 → 13.0 |

## Every run

| mode | shards | run | req/s | DB-side/s | p50 ms | p95 ms | p99 ms | lock waits mean / max | probe hit | targeted wait | full fallback | short | 409 | errors | CPU app1 / app2 / pg / client |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| http | 1 | 1 | 610 | 679 | 2067 | 2953 | 3050 | 18.4 / 39 | — | — | — | — | 0 | 0 | 52% / 52% / 122% / 82% |
| http | 8 | 2 | 856 | 989 | 1710 | 2071 | 2121 | 3.8 / 17 | 780 | 1220 | 0 | 0 | 0 | 0 | 67% / 64% / 107% / 102% |
| http | 1 | 3 | 597 | 658 | 2135 | 3033 | 3147 | 17.8 / 39 | — | — | — | — | 0 | 0 | 53% / 53% / 118% / 82% |
| http | 8 | 4 | 842 | 987 | 1702 | 2079 | 2131 | 3.5 / 18 | 781 | 1219 | 0 | 0 | 0 | 0 | 66% / 63% / 96% / 102% |
| http | 1 | 5 | 624 | 697 | 1979 | 2883 | 2954 | 20.3 / 39 | — | — | — | — | 0 | 0 | 52% / 51% / 117% / 83% |
| http | 8 | 6 | 845 | 983 | 1767 | 2123 | 2157 | 3.6 / 18 | 739 | 1261 | 0 | 0 | 0 | 0 | 65% / 63% / 93% / 103% |
| direct | 1 | 1 | 479 | 491 | 2215 | 3974 | 4119 | 29.9 / 38 | — | — | — | — | 0 | 0 | 5% / 3% / 112% / 36% |
| direct | 8 | 2 | 1361 | 1420 | 864 | 1398 | 1434 | 13.1 / 21 | 644 | 1356 | 0 | 0 | 0 | 0 | 5% / 6% / 233% / 84% |
| direct | 1 | 3 | 496 | 508 | 2146 | 3846 | 3986 | 26.7 / 38 | — | — | — | — | 0 | 0 | 3% / 3% / 111% / 36% |
| direct | 8 | 4 | 1404 | 1461 | 776 | 1351 | 1394 | 13.0 / 22 | 624 | 1376 | 0 | 0 | 0 | 0 | 5% / 1% / 227% / 84% |
| direct | 1 | 5 | 489 | 502 | 2227 | 3886 | 4036 | 27.8 / 39 | — | — | — | — | 0 | 0 | 4% / 3% / 112% / 36% |
| direct | 8 | 6 | 1432 | 1505 | 760 | 1321 | 1362 | 11.7 / 21 | 650 | 1350 | 0 | 0 | 0 | 0 | 5% / 6% / 230% / 84% |

Columns: req/s = requests / (first send → last answer). DB-side/s = reservations / span of their transaction start times. Lock waits = sessions with wait_event_type 'Lock'. probe hit / targeted wait / full fallback / short = how each multi-shard reserve attempt ended (docs/DESIGN.md section 11, steps 1-3; short = the pair held too little). CPU: 100% = one core over the run; client = the sender container (http) or this process (direct).

## Interpretation

- Through nginx, 8 shards give 845 reservations/s against 610 with 1 shard: +39% (medians of 3). p95 goes from 2953 to 2079 ms.
- Sessions waiting on a row lock (mean of 50 ms samples): 18.4 with 1 shard, 3.6 with 8. With one shard every reserve queues on one row; with 8 the queue is spread.
- How the 8-shard reserves ended (HTTP runs, 6000 attempts): probe hit 38%, targeted wait 62%, full fallback 0%, short 0.
- Without HTTP (same reserve code, 40 connections, one process): 489/s → 1404/s, +187%. That process used 84% of a core at 8 shards.
- CPU (100% = one core): the busier replica averaged 52% at 1 shard and 66% at 8 (one uvicorn worker each, so ~100% is its ceiling); Postgres 119% → 99%; the load client peaked at 103%.
- Fixed, not tuned: DB_POOL_SIZE 20 per replica, fsync on, synchronous_commit on (every reserve waits for one WAL flush).
- What caps the HTTP gain: the load client (one Python process) reaches 103% of a core, so the 8-shard HTTP figure is a lower bound on what the service can do. The row lock is no longer the queue (3.6 sessions waiting at 8 shards). The no-HTTP run (+187%) shows what the database side allows.

409 answers: 0 in all (limit 1% of a run). Error answers: 0. Invariant checker after every run: intact.
