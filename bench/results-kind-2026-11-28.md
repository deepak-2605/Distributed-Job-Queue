# Benchmarks on kind (2026-11-28)

3-node kind cluster on a laptop (Docker Desktop, 10 CPUs, 8 GB shared by
all nodes), 3 server pods, Redis and Postgres in-cluster. Every job is a
real Postgres transaction (the idempotent effect); 8 jobs in flight per worker.

## Throughput: draining a 100000-job backlog

| Workers | Seconds | Jobs/s |
| --- | --- | --- |
| 1 | 25.5 | 3921 |
| 5 | 17.4 | 5747 |
| 10 | 14.2 | 7042 |

## Pickup latency at a steady 1000 jobs/s (5 workers, 60 s)

Time from a job becoming runnable to a worker leasing it, from the
jq_pickup_latency_seconds histogram (bucket boundaries double, so
values are interpolated within a bucket).

| p50 | p95 | p99 |
| --- | --- | --- |
| 0.7 ms | 1.9 ms | 4.0 ms |

## Reading the numbers

Throughput grows sublinearly (1 to 10 workers: 3.9k to 7.0k jobs/s) because
everything shares one laptop: 3 kind nodes on 10 CPUs, one Redis, and one
Postgres doing a transaction per job. A single worker already keeps 8 jobs
in flight, so it gets far more than 1/10 of the ceiling. The next limits
are the Postgres write per job and Redis's single thread; on separate
machines both scale further (batching effects, sharding queues across Redis
instances).
