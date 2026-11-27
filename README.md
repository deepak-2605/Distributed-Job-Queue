# Distributed Job Queue

A distributed job queue in Go. Producers enqueue jobs over gRPC, workers
lease and run them, and Redis stores the queue. Delivery is at-least-once:
leases with fencing tokens reject stale workers, failed jobs retry with
backoff, and exhausted jobs go to a dead-letter queue. Effects are made
exactly-once with idempotent writes, and a verifier proves it under crashes.

Status: week 1 of 5 done (core queue, gRPC API, CI). Next: the worker
library and the crash-proof run with the verifier.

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

Other targets: `make gen` (buf lint + generate), `make lint`, `make vuln`,
`make redis-cli`, `make psql`, `make down` / `make down-clean`. Tools run
through `go run` at pinned versions, so nothing needs installing.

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
cmd/jq/              CLI: enqueue, work, stats, get, requeue-dead
internal/store/      Redis store; Lua scripts in scripts/
internal/api/        gRPC handlers, validation, long polling, error codes
internal/backoff/    exponential backoff with jitter
deploy/compose/      local stack
.github/workflows/   CI: buf lint, vet, golangci-lint, govulncheck, tests on real Redis
```

## Changelog

- 2026-11-27: week 1. Proto API; Redis store with seven Lua scripts; leases,
  fencing tokens, reaper, retries with backoff, dead-letter queue, delayed
  and priority jobs, idempotent enqueue; gRPC server with long polling;
  `jq` CLI; 13 tests on real Redis. 100k-job run drained with 0 left.
- 2026-11-27: repo skeleton, Compose stack, CI workflow.
