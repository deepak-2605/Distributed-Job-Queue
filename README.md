# Distributed Job Queue

A distributed job queue in Go. Producers enqueue jobs over gRPC, workers
lease and run them, and Redis stores the queue. Delivery is at-least-once:
leases with fencing tokens reject stale workers, failed jobs retry with
backoff, and exhausted jobs go to a dead-letter queue. Effects are made
exactly-once with idempotent writes, and a verifier proves it under crashes.

Status: week 1 of 5 (core queue, gRPC API, CI).

## Quick start

Needs Go and Docker.

```
make up      # Redis 7 (AOF everysec) and Postgres 17, waits until healthy
make test    # tests run against the real Redis
make down    # stop, keep data (make down-clean deletes it)
```

Other targets: `make gen` (buf lint + generate from `proto/` into `gen/`),
`make lint`, `make vuln`, `make build`, `make redis-cli`, `make psql`.

Tools run through `go run` at pinned versions, so buf, golangci-lint and
govulncheck need no install.

## Layout

```
proto/jobqueue/v1/   API contract (week 1)
gen/                 generated code, committed so `go build` needs no buf
cmd/server/          gRPC server + reaper (week 1)
internal/store/      Redis store and Lua scripts (week 1)
internal/backoff/    exponential backoff with jitter (week 1)
deploy/compose/      local stack
.github/workflows/   CI: lint, vet, govulncheck, tests on real Redis
```

Folders for later weeks (worker library, loadgen, verifier, Helm, Terraform)
are created in the week that needs them.

## Changelog

- 2026-11-27: repo skeleton, Compose stack, CI workflow.
