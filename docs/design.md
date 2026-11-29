# Design

A distributed job queue: producers enqueue jobs over gRPC, workers lease
and run them, Redis holds the queue. This document covers the guarantees,
how each one is implemented, what happens under every failure we could
cause, and what limits the design.

## 1. Guarantees

| Guarantee | How |
| --- | --- |
| **Every acknowledged job runs at least once** | Leases: a job a worker doesn't finish comes back when its lease expires |
| **No two workers complete the same job** | Fencing tokens: only the current lease holder can ack, nack or extend |
| **Each job's effect is applied once** | The handler's effect is idempotent, keyed by job id (`ON CONFLICT DO NOTHING`) |
| **A retried enqueue doesn't create a duplicate** | Idempotency keys on Enqueue |
| **A failing job can't loop forever** | Backoff, then the dead-letter queue after `max_attempts` |

Not guaranteed: exactly-once *delivery* (impossible when a worker can crash
between doing the work and reporting it; the queue can't tell "did it, then
died" from "died first"), and durability across a Redis *host* failure
(see 8.6).

## 2. Architecture

```mermaid
flowchart LR
  P[Producers<br/>loadgen, jq] -- Enqueue --> S[API servers xN<br/>stateless gRPC<br/>+ reaper]
  W[Workers xN<br/>lease, heartbeat,<br/>ack or nack] -- Lease / Extend / Ack / Nack --> S
  S -- one Lua script<br/>per state change --> R[(Redis)]
  W -- idempotent effect --> PG[(Postgres ledger)]
  V[Verifier] -. reads .-> PG
  P -. promised ids .-> PG
```

Servers hold no state; any server can be killed. Workers never touch Redis:
the rules live in one place (the scripts behind the servers). Postgres is
not part of the queue; it is the demo worker's "business effect" and the
independent record the verifier checks.

## 3. Data model

All keys of a queue `q` share the hash tag `{q}`, so they map to one slot
if the queue moves to Redis Cluster, which keeps multi-key scripts legal.

| Key | Type | Holds |
| --- | --- | --- |
| `jq:{q}:job:<id>` | hash | payload, priority, state, attempts, max_attempts, token, worker, deadline, last_error, timestamps |
| `jq:{q}:ready:<1-3>` | sorted set | ready job ids per priority, scored by a per-queue sequence (strict FIFO) |
| `jq:{q}:delayed` | sorted set | scheduled jobs and retries in backoff, scored by run time |
| `jq:{q}:inflight` | sorted set | leased jobs, scored by lease deadline |
| `jq:{q}:dead` | sorted set | the dead-letter queue, scored by time of death |
| `jq:{q}:idem:<key>` | string, 24 h TTL | the job id an idempotency key created |
| `jq:{q}:signal` | list (capped at 64) | wakes long-polling leases |
| `jq:{q}:stats` | hash | done, retried, stale_rejected counters |

Sorted sets make the two hot queries single commands: "oldest ready job"
(`ZPOPMIN`) and "every lease past its deadline" (`ZRANGEBYSCORE -inf now`).

## 4. Job lifecycle

```mermaid
stateDiagram-v2
  [*] --> ready: enqueue
  [*] --> delayed: enqueue with delay
  delayed --> ready: run time reached (promoted by lease)
  ready --> active: lease (token + 1, attempts + 1)
  active --> done: ack (token matches)
  active --> delayed: nack, or lease expired and reaped (attempts < max)
  active --> dead: nack or reaped (attempts = max)
  dead --> delayed: RequeueDead (attempts reset)
  done --> [*]: hash expires after retention
```

## 5. One script per state change

Every transition is a Lua script, so Redis applies it atomically: no other
command runs in the middle. This is the property everything else rests on.

| Script | Does | Checks |
| --- | --- | --- |
| `enqueue.lua` | create the hash; add to ready or delayed; signal | idempotency key |
| `lease.lua` | promote due delayed jobs; pick by priority; token+1, attempts+1; add to inflight with deadline | job hash still exists |
| `extend.lua` | push the deadline out | token matches, state active |
| `ack.lua` | mark done, leave inflight, start retention TTL | token matches, state active |
| `fail.lua` | Nack and the reaper: retry after a delay, or dead | token matches, state active; reaper only: deadline really passed |
| `expired.lua` | list leases past their deadline | (read only) |
| `requeue.lua` | dead back to delayed, attempts reset | id is in dead |

Scripts read the clock with `redis.call('TIME')`, never the caller's, so
clock skew between servers cannot expire a lease early.

The backoff policy is in Go (`internal/backoff`, table-tested). The caller
reads the job's attempts, computes the delay, and passes it to `fail.lua`.
That is safe without a transaction: attempts only change on lease, and a
lease also changes the token, which `fail.lua` checks.

## 6. Leases and fencing tokens

A lease, not a lock: a lock held by a crashed worker blocks the job
forever, a lease expires. Expiry creates the zombie problem: the worker may
be frozen, not dead (GC pause, network partition, SIGSTOP).

```mermaid
sequenceDiagram
  participant A as Worker A
  participant S as Server + Redis
  participant B as Worker B
  A->>S: Lease (job 7 -> token 1, deadline t+30s)
  Note over A: frozen
  S->>S: deadline passes, reaper moves job 7 back
  B->>S: Lease (job 7 -> token 2)
  B->>S: Ack(job 7, token 2) - accepted
  Note over A: wakes up
  A->>S: Ack(job 7, token 1) - FAILED_PRECONDITION
```

The token check must be in the same script as the state change: a check
in Go followed by a separate write leaves a window where another lease
slips in between.

**Revoked when reaped, not at the deadline.** A late ack that arrives after
the deadline but before the reaper ran is accepted. At that moment the
worker is still the only holder (nobody else has a token), so accepting it
is safe and saves a redundant re-run. Strict deadline enforcement would
only add work.

## 7. Other mechanisms

- **Reaper.** Every server reaps every queue once a second. Concurrent
  reapers are safe: `fail.lua` re-checks token, state and deadline
  atomically, and a reaper that loses a race (the job was just acked or
  re-leased) skips it. Reaper races are not counted as stale workers.
- **Retries.** Equal jitter: `delay = d/2 + rand * d/2` where
  `d = min(base * 2^(attempt-1), cap)`. Defaults 1 s base, 5 min cap,
  5 attempts.
- **Priorities.** Out of every 10 picks, 6 try high first, 3 normal, 1 low,
  each falling back to the other levels: no starvation, no wasted pick.
- **Long polling.** An empty Lease blocks on `BLPOP jq:{q}:signal` in 1 s
  steps (Redis blocks in whole seconds; the step also catches delayed jobs
  becoming due, which send no signal).
- **Idempotent enqueue.** `SET idem NX` inside `enqueue.lua`; a repeated key
  returns the original id with `duplicate: true`.
- **Worker library.** Leases only as many jobs as it has free slots,
  heartbeats at a third of the lease, cancels the handler's context when a
  heartbeat is rejected (the result would be rejected anyway), turns a
  panic into a nack, and on SIGTERM stops leasing and lets running jobs
  finish within a deadline.

## 8. Failure analysis

Each row was caused on purpose; the verifier checked the outcome.

| # | Failure | What happens | Evidence |
| --- | --- | --- | --- |
| 1 | Worker dies right after leasing | Lease expires, reaper retries the job | failpoint `after-lease`; 1M run |
| 2 | Worker dies after the effect, before the ack | Job runs again; the effect insert is a no-op | failpoint `after-effect`; 726 dedupes in the 1M run |
| 3 | Worker dies right after the ack | Nothing: the job is done | failpoint `after-ack` |
| 4 | Worker frozen past its lease (zombie) | Lease reaped and re-leased; the zombie's heartbeat/ack is rejected | 25 freezes, 111 stale acks rejected in the 1M run; `TestStaleAckIsRejected` |
| 5 | Server killed (`kill -9` or pod force-deleted) | In-flight RPCs fail; workers and loadgen retry; nothing is lost because servers hold no state | 8 server kills (1M run), 4 pod kills (k8s run) |
| 6 | Redis process killed (`kill -9`) | ~30 s outage while Redis replays its AOF; servers return errors, loadgen retries (416 retries, deduped by idempotency keys), workers retry; **0 jobs lost** | [`results/redis-kill-200k-2026-11-29.txt`](../results/redis-kill-200k-2026-11-29.txt) |
| 7 | Postgres unavailable | Handlers fail and nack; jobs back off; a long outage pushes jobs to dead after max attempts | design; tune `max_attempts` to the longest outage to ride out |
| 8 | Poison job (always fails) | Retries with backoff, then dead-letter queue | `TestNackUntilDead` |
| 9 | Release that can't start | ECS circuit breaker rolls back in ~4 min | [`results/aws-rollback-2026-11-29.txt`](../results/aws-rollback-2026-11-29.txt) |

### 8.6 What a Redis *host* failure would lose

Row 6 lost nothing because a killed process doesn't lose what it already
wrote: Redis writes the AOF before replying, and the data sits in the OS
page cache. With `appendfsync everysec`, a crash of the **machine** (or
the OS) can lose up to the last second of writes:

- lost acks: those jobs run again; the idempotent effect absorbs it
- lost enqueues: jobs the producer was told exist are gone (a real loss)
- lost leases: harmless, the job is simply ready again

With a replica and failover the window is replication lag instead
(asynchronous replication). Closing it: `appendfsync always` (an fsync per
write: lower throughput), `WAIT 1 <ms>` after Enqueue so an acknowledged
job is on a replica, or a store with synchronous replication (Postgres
with `SKIP LOCKED`, at a throughput cost). ElastiCache has no AOF at all,
so on AWS a node failure without a replica loses the queue.

Also measured: recovery time grows with the AOF (1.1 GB, 1.6M keys took
~30 s to load), driven mostly by 24 h idempotency keys. Shorter key TTLs
and regular AOF rewrites keep restarts fast.

## 9. Deployment notes

- **gRPC behind Kubernetes Services.** One long-lived HTTP/2 connection
  per client pins it to one server pod. Workers dial a headless Service
  (`dns:///`, one A record per pod) with `round_robin`. On AWS, Cloud Map
  DNS plays the same role.
- **Autoscaling.** KEDA scales workers on backlog per worker (ready +
  in-flight, from Prometheus), not CPU: a worker waiting on I/O shows low
  CPU while the queue grows.
- **Images.** One distroless image with every binary, built once and
  tagged with the commit, the same artifact in CI, kind and ECS. `CMD`,
  not `ENTRYPOINT`: ECS's command replaces only `CMD`.
- **CI/CD.** GitHub Actions: lint, govulncheck, tests on real Redis and
  Postgres, and a crash test on every push; on `main`, build and deploy to
  ECS through OIDC (no stored keys), failing if the circuit breaker rolls
  back.

## 10. Performance and limits

| Setup | Result |
| --- | --- |
| Laptop, 10 workers, Postgres write per job | ~4,000 jobs/s; ~2,600 jobs/s under constant crashes |
| kind (3 nodes, one laptop) | 3.9k / 5.7k / 7.0k jobs/s at 1 / 5 / 10 workers; pickup p99 4 ms at 1,000 jobs/s |
| AWS, 3 workers at 0.25 vCPU | 300k jobs drained in ~2.7 min (~1,900 jobs/s) |
| Enqueue | 10-27k jobs/s depending on where loadgen runs |

Limits, in the order they bite:

1. **The effect, not the queue.** Every job is a Postgres transaction.
   Batching effects per worker would raise throughput a lot.
2. **One Redis thread.** Scripts are atomic because Redis runs one command
   at a time; a long `lease.lua` (big batch, many due delayed jobs) blocks
   everyone. `PromoteLimit` and the batch cap bound it.
3. **One queue = one slot.** The `{q}` hash tag keeps a queue on one Redis
   Cluster node. Scaling past one node means sharding a logical queue into
   N physical queues (`q#0..q#N-1`), enqueuing by hash and leasing
   round-robin, at the cost of strict FIFO across shards.

At 100x: shard queues across a Redis Cluster, batch acks and effects, run
the reaper per shard instead of every server sweeping every queue, and
keep idempotency keys in a TTL'd store sized for the retry window.

## 11. Bugs the testing found

Each was caught by a test or a run, not by reading code.

1. **Verifier took minutes** on freshly bulk-loaded tables: no planner
   statistics yet. Fixed with `ANALYZE` before the report query.
2. **Flaky reaper test**: Go runs test packages in parallel; one package's
   test reaper swept another's queues in the same Redis DB. Each package
   now uses its own DB.
3. **Chaos script stopped on Redis outage**: its own stats probe failed
   under `set -e`. Now an unavailable stat means "still busy".
4. **ECS ran the wrong binary**: `ENTRYPOINT` vs `CMD` (section 9).
5. **CI couldn't assume the AWS role**: GitHub's OIDC subject used
   immutable owner/repo ids; found from CloudTrail's AccessDenied event.
6. **Helm split the failpoint list** on commas inside `--set`; escaped.

## 12. What I would do next

- A Redis replica with Sentinel or ElastiCache Multi-AZ, and a measured
  failover (8.6).
- Publish job lifecycle events to Kafka through a transactional outbox.
- Per-queue rate limits (token bucket in Lua).
- OpenTelemetry traces from enqueue to ack.
