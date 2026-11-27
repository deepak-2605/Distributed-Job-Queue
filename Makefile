# Docker Desktop's CLI is often not on PATH on macOS; fall back to its bundle.
DOCKER  ?= $(shell command -v docker 2>/dev/null || echo /Applications/Docker.app/Contents/Resources/bin/docker)
COMPOSE := $(DOCKER) compose -f deploy/compose/docker-compose.yml

# Pinned tool versions, run through `go run` so nothing needs installing.
BUF          := go run github.com/bufbuild/buf/cmd/buf@v1.47.2
GOVULNCHECK  := go run golang.org/x/vuln/cmd/govulncheck@v1.1.3

export REDIS_ADDR   ?= localhost:6379
export DATABASE_URL ?= postgres://jq:jq@localhost:5432/jq?sslmode=disable

.PHONY: up down down-clean ps logs redis-cli psql gen lint vuln build test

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
