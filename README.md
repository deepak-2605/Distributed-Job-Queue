# Distributed Job Queue

A distributed job queue in Go. Producers enqueue jobs over gRPC, workers
lease and run them, and Redis stores the queue. Delivery is at-least-once:
leases with fencing tokens reject stale workers, failed jobs retry with
backoff, and exhausted jobs go to a dead-letter queue. Effects are made
exactly-once with idempotent writes, and a verifier proves it under crashes.

[![ci](https://github.com/deepak-2605/Distributed-Job-Queue/actions/workflows/ci.yml/badge.svg)](https://github.com/deepak-2605/Distributed-Job-Queue/actions/workflows/ci.yml)

**Proven under failure:**

| Run | Failures caused during the run | Lost | Duplicate effects |
| --- | --- | --- | --- |
| 1,000,000 jobs, laptop | 107 worker `kill -9`, 151 injected crashes, 25 frozen (zombie) workers, 8 server kills | **0** | **0** |
| 300,000 jobs, Kubernetes (kind) | 19 worker and 4 server pods force-deleted while KEDA scaled 4-10 workers | **0** | **0** |
| 200,000 jobs, laptop | Redis `kill -9` mid-run (~30 s outage) | **0** | **0** |
| 300,000 jobs, AWS ECS Fargate | deployed by CI on merge; a broken release auto-rolled back | **0** | **0** |

Throughput 7,000 jobs/s at 10 workers on kind with a Postgres write per
job; pickup latency p99 4 ms at 1,000 jobs/s. How it works, every failure
mode and the limits: [**docs/design.md**](docs/design.md).

```mermaid
flowchart LR
  P[Producers] -- Enqueue --> S[API servers xN<br/>stateless gRPC + reaper]
  W[Workers xN] -- Lease / Extend / Ack / Nack --> S
  S -- Lua scripts --> R[(Redis)]
  W -- idempotent effect --> PG[(Postgres)]
```

**Stack:** Go, gRPC/protobuf (buf), Redis + Lua, PostgreSQL, Prometheus,
Grafana, Docker, Kubernetes (kind), Helm, KEDA, Terraform, AWS (ECS
Fargate, ElastiCache, RDS, ECR, IAM, Cloud Map), GitHub Actions with OIDC.

## Quick start

Needs Go 1.27+ and Docker.

```
make up                                   # Redis 7 (AOF everysec) + Postgres 17
make test                                 # all tests, against the real Redis
make build                                # bin/server and bin/jq
./bin/server                              # gRPC on :7070, reaper every 1 s
./bin/jq enqueue -count 100000            # in another terminal
./bin/jq work                             # a test worker: lease and ack until idle
./bin/jq stats
```

`jq work -fail-rate 0.3` nacks 30% of jobs to exercise retries and the
dead-letter queue; `jq requeue-dead` brings dead jobs back. `jq work
-visibility 50ms -work-time 5ms` makes leases expire mid-batch to exercise
the reaper and stale-token rejection.

### The crash proof

```
make chaos          # 1M jobs, 10 workers, everything breaking, then the verifier
make chaos-smoke    # 20k jobs, about 30 s; CI runs this on every push
```

`chaos/local.sh` starts a server and 10 demo workers, enqueues the jobs, and
while the queue is busy keeps breaking things: `kill -9` on a random worker
every 2-5 s, a worker frozen with `SIGSTOP` for longer than its lease (it
wakes up as a zombie holding expired leases), `kill -9` on the server every
45 s, workers crashing themselves at failpoints (after leasing, after the
effect but before the ack, after the ack), and 1% of runs failing on
purpose. Then `cmd/verify` checks the Postgres ledger:

- every job id the server acknowledged to loadgen has an effect (nothing lost)
- no effect exists for a job nobody enqueued (nothing invented)
- each job's effect was applied once, though many jobs ran more than once
- the queue is drained, with nothing dead

The demo worker's "business effect" is a row in Postgres written in the same
transaction as an attempt log, with `ON CONFLICT (job_id) DO NOTHING`, so a
redelivered job is detected and applied once. Delivery is at-least-once;
the effect is exactly-once because it is idempotent.

### On Kubernetes (kind)

Needs kind and helm (`brew install kind helm`).

```
make kind-up        # 3-node cluster: Redis, Postgres, KEDA, Prometheus, Grafana, the chart
make k8s-chaos      # 300k jobs while worker and server pods are force-deleted
make k8s-bench      # throughput at 1/5/10 workers, pickup latency under steady load
make kind-down
```

Grafana (dashboard opens by default) is at http://localhost:13000, Prometheus
at http://localhost:19090, and the API at `localhost:17070`
(`./bin/jq -addr localhost:17070 stats`).

- **Servers**: a Deployment of 3 stateless pods spread across nodes, a gRPC
  readiness probe (standard health service), a PodDisruptionBudget, and a
  10 s drain on SIGTERM inside a 20 s grace period.
- **Workers**: a Deployment scaled by **KEDA** on backlog per worker (ready +
  in-flight jobs from Prometheus, 500 per worker, 1 to 10 pods). On SIGTERM
  they stop leasing and finish running jobs.
- **gRPC load balancing**: gRPC holds one long-lived connection, so behind a
  normal Service a worker would talk to one server pod forever. Workers dial
  a headless Service (`dns:///...`) with `round_robin`, spreading calls over
  every server pod and re-resolving as pods come and go.
- **Redis and Postgres**: StatefulSets on persistent volumes.
- **Image**: one distroless image with every binary, tagged with the commit.
- **Metrics** (`internal/metrics`): RPC rate and latency, pickup latency
  histogram, queue depth by state, retries, reaped leases, stale acks, lost
  leases, handler time. Chart in `deploy/helm/jobqueue`, dashboard in
  `deploy/grafana/jobqueue.json`.

Other targets: `make gen` (buf lint + generate), `make lint`, `make vuln`,
`make redis-cli`, `make psql`, `make down` / `make down-clean`. Tools run
through `go run` at pinned versions, so nothing needs installing.

### On AWS (Terraform + ECS Fargate)

Needs an AWS CLI login and Terraform.

```
make aws-bootstrap  # once: state bucket, ECR, GitHub OIDC deploy role, budget
make aws-push       # build the ARM64 image for this commit, push to ECR
make aws-up         # VPC, ElastiCache Redis, RDS Postgres, ECS services (~10 min)
make aws-run ARGS="loadgen -addr dns:///server.jq.local:7070 -queue default -run r1 -count 300000"
make aws-run ARGS="verify -addr dns:///server.jq.local:7070 -queue default -run r1 -wait 20m"
make aws-down       # destroy the runtime stack; bootstrap stays (cents a month)
```

- **Two Terraform layers.** `deploy/terraform/bootstrap` is created once and
  is nearly free; `deploy/terraform/runtime` is created per session and
  destroyed after, with state in S3 (native S3 locking).
- **Runtime**: a VPC with public subnets and **no NAT gateway** (tasks get
  public IPs, no security group allows inbound from outside), ElastiCache
  Redis, RDS Postgres with the password in Secrets Manager (injected as
  `PGPASSWORD`), ECS Fargate on **ARM64/Graviton**: a server service with a
  container health check (`jq health`, since the image is distroless) and a
  worker service. Cloud Map DNS gives one A record per server task, so
  workers round-robin across servers as on Kubernetes.
- **Deploy on merge** (`.github/workflows/deploy.yml`): after CI passes on
  `main`, an ARM runner builds the image once, tags it with the commit,
  pushes it to ECR and rolls it out (servers, then workers). AWS access is
  **GitHub OIDC**: short-lived credentials for a role only this repo's
  `main` branch can assume; no AWS keys in GitHub. The **ECS deployment
  circuit breaker** rolls back a release whose tasks never get healthy, and
  the job fails if that happens. When the stack is down, the image is still
  pushed and the deploy is skipped.
- **Cost**: about $0.10-0.12 an hour while the runtime stack is up.

## API

`proto/jobqueue/v1/jobqueue.proto`: Enqueue, Lease (long-polling),
ExtendLease, Ack, Nack, GetJob, QueueStats, RequeueDead. A stale lease
token returns `FAILED_PRECONDITION`; an unknown job `NOT_FOUND`; bad input
`INVALID_ARGUMENT`. The server registers gRPC health and reflection, so
`grpcurl -plaintext localhost:7070 list` works.

## How it works

All queue state is in Redis and every change is one Lua script
(`internal/store/scripts/`), so Redis applies it atomically and servers are
stateless.

| Key (per queue `q`) | Type | Holds |
| --- | --- | --- |
| `jq:{q}:job:<id>` | hash | payload, state, attempts, token, deadline |
| `jq:{q}:ready:<1-3>` | sorted set | ready jobs per priority, FIFO by sequence |
| `jq:{q}:delayed` | sorted set | scheduled jobs and retries, by run time |
| `jq:{q}:inflight` | sorted set | leased jobs, by lease deadline |
| `jq:{q}:dead` | sorted set | the dead-letter queue |
| `jq:{q}:idem:<key>` | string, TTL | dedupes producer retries |

- **Leases and fencing tokens.** Every lease increments the job's token.
  Ack, Nack and ExtendLease must present the current token, inside the same
  script that changes state, so a worker whose lease expired and was handed
  to someone else cannot complete the job.
- **Reaper.** Every server reclaims expired leases each second. The fail
  script re-checks the token and deadline atomically, so concurrent reapers
  never move a job twice. A lease counts as revoked when it is reaped, not
  at the deadline: a late ack that arrives before the reaper does is still
  the only holder's ack, so it is accepted.
- **Retries.** Exponential backoff with equal jitter (1 s, 2 s, 4 s ... up
  to 5 min), then the dead-letter queue after `max_attempts` (default 5).
- **Priorities.** Weighted 6:3:1 across high, normal and low, falling back
  to other levels, so low priority never starves.
- **Clock.** Scripts use Redis `TIME`, never the server's clock.
- **Long polling.** An empty Lease waits on a per-queue signal list that
  Enqueue pushes to, so idle workers don't spin.
- **Worker library** (`internal/worker`). Leases only as many jobs as it has
  free slots, extends each lease at a third of its length while the handler
  runs, and cancels the handler's context if the lease is lost (the result
  would be rejected anyway). On SIGTERM it stops leasing and lets running
  jobs finish within a deadline. A handler panic becomes a nack.
- **Producer retries.** loadgen gives every job an idempotency key, so a
  retried Enqueue after a server crash returns the original job instead of
  creating a duplicate.

## Crash proof result (laptop, 28 Nov 2026)

1,000,000 jobs, 10 workers x 8 concurrent, 5 s leases, 1% of runs failing
on purpose. During the 388 s run: **107 worker kills (`kill -9`), 151
failpoint crashes, 25 worker freezes past their lease, 8 server kills.**

| Check | Result |
| --- | --- |
| Jobs promised (acknowledged enqueues) | 1,000,000 |
| Effects applied | 1,000,000 |
| Lost jobs | **0** |
| Duplicate effects | **0** |
| Jobs delivered more than once, deduplicated by the idempotent effect | 726 |
| Stale acks rejected by the fencing token | 111 |
| Retries (failures + expired leases) | 12,007 |
| Producer retries after server kills, deduplicated by idempotency key | 64 |
| Throughput under chaos, Postgres write per job | ~2,600 jobs/s |
| Throughput without chaos (100k jobs) | ~4,000 jobs/s |

Full output: [`results/chaos-1m-2026-11-28.txt`](results/chaos-1m-2026-11-28.txt).

## AWS results (ap-south-1, 29 Nov 2026)

- **300,000 jobs on ECS Fargate** (2 servers + 3 workers at 0.25 vCPU,
  ElastiCache `cache.t4g.micro`, RDS `db.t4g.micro`): **0 lost, 0 duplicate
  effects**. loadgen enqueued at 10.6k jobs/s from a Fargate task; the queue
  drained in about 2.7 minutes end to end
  ([`results/aws-300k-2026-11-29.txt`](results/aws-300k-2026-11-29.txt)).
- **Deploy on merge**: a push to `main` passed CI, then GitHub Actions
  signed in through OIDC, built and pushed the image, and rolled commit
  `c0d6d32` out to both services.
- **Automatic rollback**: a deliberately broken server release (exits at
  startup) was rolled back by the ECS circuit breaker in about 4 minutes,
  with 2 healthy server tasks running throughout
  ([`results/aws-rollback-2026-11-29.txt`](results/aws-rollback-2026-11-29.txt)).

## Kubernetes results (kind, 28 Nov 2026)

**Pod-kill crash run:** 300,000 jobs while 19 worker pods and 4 server pods
were force-deleted (no grace period) and KEDA scaled workers between 4 and
10: **0 lost, 0 duplicate effects**
([`results/k8s-chaos-300k-2026-11-28.txt`](results/k8s-chaos-300k-2026-11-28.txt)).

**Benchmarks** ([`bench/results-kind-2026-11-28.md`](bench/results-kind-2026-11-28.md)),
each job a real Postgres transaction:

| Workers (8 in flight each) | Drain 100k jobs | Jobs/s |
| --- | --- | --- |
| 1 | 25.5 s | 3,921 |
| 5 | 17.4 s | 5,747 |
| 10 | 14.2 s | 7,042 |

Pickup latency (runnable to leased) at a steady 1,000 jobs/s with 5
workers: **p50 0.7 ms, p95 1.9 ms, p99 4.0 ms**.

## Week 1 results (laptop, local Redis)

| Run | Result |
| --- | --- |
| 100k jobs, 16 lease loops, batch 10 | enqueue 26.7k jobs/s; drained at ~20k acks/s; 100,000 done, 0 left |
| 10k jobs, 30% nack, max 3 attempts | 3,749 retries, 265 dead (≈ 10k × 0.3³), all 10,000 done after requeue-dead |
| 2k jobs, 50 ms leases, 5 ms work | 24 leases expired and reaped, 24 stale acks rejected, 2,000 done exactly once |

## Layout

```
proto/jobqueue/v1/   API contract
gen/                 generated code, committed so `go build` needs no buf
cmd/server/          gRPC server + reaper
cmd/worker/          demo worker: idempotent Postgres effect, failpoints
cmd/loadgen/         enqueues N jobs with idempotency keys, records the promises
cmd/verify/          checks the ledger: nothing lost, nothing doubled, queue drained
cmd/jq/              CLI: enqueue, work, stats, get, requeue-dead
internal/store/      Redis store; Lua scripts in scripts/
internal/api/        gRPC handlers, validation, long polling, error codes
internal/worker/     worker library: concurrency, heartbeats, graceful shutdown
internal/ledger/     Postgres ledger: expected, attempts, effects
internal/backoff/    exponential backoff with jitter
internal/metrics/    Prometheus metrics and /metrics, /healthz
internal/client/     gRPC dialer with round-robin across server pods
chaos/               crash-proof scripts: local.sh (processes), k8s.sh (pods)
docs/design.md       guarantees, mechanisms, failure analysis, limits
bench/               benchmark script and results
results/             saved outputs of the crash-proof runs
deploy/compose/      local stack
deploy/kind/         kind cluster, in-cluster Redis/Postgres, Prometheus, Grafana
deploy/helm/         Helm chart: servers, workers, KEDA ScaledObject
deploy/grafana/      the dashboard
deploy/terraform/    AWS: bootstrap (once) and runtime (per session)
deploy/aws/          ECS deploy and one-off task scripts
.github/workflows/   CI: buf lint, vet, golangci-lint, govulncheck, tests on real Redis
```

## Changelog

- 2026-11-29: v1.0.0. Design doc with the full failure analysis; Redis
  `kill -9` run (200k jobs, 0 lost, 416 producer retries deduplicated).

- 2026-11-29: week 4. Terraform (bootstrap + runtime), ECS Fargate on ARM64
  with ElastiCache and RDS, deploy on merge via GitHub OIDC, circuit-breaker
  rollback. 300k jobs on AWS, 0 lost. Found and fixed: ECS's command
  overrides CMD but not ENTRYPOINT, so every task first ran the server;
  and GitHub's OIDC subject used immutable ids (found via CloudTrail), so
  the deploy role's trust policy first refused it.

- 2026-11-28: week 3. Prometheus metrics, Grafana dashboard, one distroless
  image, kind cluster, Helm chart, KEDA autoscaling on backlog, round-robin
  gRPC across server pods via a headless Service, pod-kill chaos (300k jobs,
  0 lost) and benchmarks. Found and fixed: tests in parallel packages
  shared a Redis DB, so one package's reaper reclaimed another's leases.

- 2026-11-28: week 2. Worker library (heartbeats, graceful shutdown, lost
  lease handling), Postgres ledger, loadgen with idempotency keys,
  verifier, failpoints and `chaos/local.sh`. 1M jobs under 107 worker kills,
  151 crashes, 25 freezes and 8 server kills: 0 lost, 0 duplicate effects.
  Found and fixed: the verifier's report query took minutes on freshly
  loaded tables until it ran ANALYZE first.

- 2026-11-27: week 1. Proto API; Redis store with seven Lua scripts; leases,
  fencing tokens, reaper, retries with backoff, dead-letter queue, delayed
  and priority jobs, idempotent enqueue; gRPC server with long polling;
  `jq` CLI; 13 tests on real Redis. 100k-job run drained with 0 left.
- 2026-11-27: repo skeleton, Compose stack, CI workflow.
