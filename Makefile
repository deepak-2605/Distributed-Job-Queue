# Docker Desktop's CLI is often not on PATH on macOS; fall back to its bundle.
DOCKER  ?= $(shell command -v docker 2>/dev/null || echo /Applications/Docker.app/Contents/Resources/bin/docker)
COMPOSE := $(DOCKER) compose -f deploy/compose/docker-compose.yml

# Pinned tool versions, run through `go run` so nothing needs installing.
BUF          := go run github.com/bufbuild/buf/cmd/buf@v1.47.2
GOVULNCHECK  := go run golang.org/x/vuln/cmd/govulncheck@v1.9.0

export REDIS_ADDR   ?= localhost:6379
export DATABASE_URL ?= postgres://jq:jq@localhost:5432/jq?sslmode=disable

.PHONY: up down down-clean ps logs redis-cli psql gen lint vuln build test chaos chaos-smoke verify

up:            ## start Redis and Postgres and wait until healthy
	$(COMPOSE) up -d --wait

down:          ## stop the stack, keep data
	$(COMPOSE) down

down-clean:    ## stop the stack and delete its data
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f

redis-cli:     ## open a Redis shell
	$(COMPOSE) exec redis redis-cli

psql:          ## open a Postgres shell
	$(COMPOSE) exec postgres psql -U jq -d jq

gen:           ## generate Go code from proto/ into gen/
	$(BUF) lint
	$(BUF) generate

lint:
	go vet ./...
	$(BUF) lint

vuln:
	$(GOVULNCHECK) ./...

build:
	go build -o bin/ ./cmd/...

test:          ## needs `make up`: tests run against real Redis
	go test -race -count=1 ./...

chaos: build   ## the crash proof: JOBS=1000000 WORKERS=10 by default
	bash chaos/local.sh

chaos-smoke: build  ## a short crash run, as CI does
	JOBS=20000 WORKERS=4 CONCURRENCY=4 KILL_MIN=1 KILL_MAX=2 FREEZE_EVERY=5 \
	SERVER_KILL_EVERY=8 CHAOS_UNTIL_PENDING=200 \
	FAILPOINTS=after-lease:0.001,after-effect:0.001,after-ack:0.001 bash chaos/local.sh

verify:        ## verify the last loadgen run against the ledger
	./bin/verify
