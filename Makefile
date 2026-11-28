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

# ---- Kubernetes (kind) ----------------------------------------------------
# kind calls `docker`, so put Docker Desktop's CLI on PATH for it.
export PATH := $(dir $(DOCKER)):$(PATH)
CLUSTER := jq
KUBE    := kubectl --context kind-$(CLUSTER)
HELM    := helm --kube-context kind-$(CLUSTER)
TAG     ?= $(shell git rev-parse --short HEAD)

.PHONY: kind-up kind-monitoring kind-deploy kind-down k8s-chaos k8s-bench

kind-up:       ## 3-node cluster with Redis, Postgres, KEDA, Prometheus, Grafana and the chart
	kind create cluster --config deploy/kind/cluster.yaml
	$(KUBE) apply -f deploy/kind/infra.yaml
	helm repo add kedacore https://kedacore.github.io/charts --force-update
	$(HELM) upgrade --install keda kedacore/keda --version 2.21.0 -n keda --create-namespace --wait --timeout 6m
	$(MAKE) kind-monitoring kind-deploy
	@echo "API localhost:17070 | Grafana http://localhost:13000 | Prometheus http://localhost:19090"

kind-monitoring:
	$(KUBE) apply -f deploy/kind/monitoring.yaml
	$(KUBE) -n monitoring create configmap grafana-dashboards --from-file=deploy/grafana/jobqueue.json \
		--dry-run=client -o yaml | $(KUBE) apply -f -

kind-deploy:   ## build the image (tagged with the commit), load it, install or upgrade the chart
	$(DOCKER) build -t jobqueue:$(TAG) .
	kind load docker-image jobqueue:$(TAG) --name $(CLUSTER)
	$(KUBE) -n jq rollout status statefulset/redis --timeout=5m
	$(KUBE) -n jq rollout status statefulset/postgres --timeout=5m
	$(HELM) upgrade --install jq deploy/helm/jobqueue -n jq --set image.tag=$(TAG) --wait --timeout 5m

kind-down:     ## delete the cluster
	kind delete cluster --name $(CLUSTER)

k8s-chaos:     ## pod-kill crash run on kind, then the verifier
	bash chaos/k8s.sh

k8s-bench:     ## throughput at 1/5/10 workers and pickup latency under steady load
	bash bench/k8s.sh

# ---- AWS (Terraform) --------------------------------------------------------
# Needs an AWS CLI login. `aws-bootstrap` once; then per session:
# `aws-push`, `aws-up`, run things, `aws-down`.
AWS_REGION ?= ap-south-1
AWS_ACCOUNT = $(shell aws sts get-caller-identity --query Account --output text)
REGISTRY    = $(AWS_ACCOUNT).dkr.ecr.$(AWS_REGION).amazonaws.com
TF_RUNTIME  := terraform -chdir=deploy/terraform/runtime

.PHONY: aws-bootstrap aws-push aws-up aws-down aws-run

aws-bootstrap: ## once: state bucket, ECR, GitHub OIDC deploy role, budget
	terraform -chdir=deploy/terraform/bootstrap init -input=false
	terraform -chdir=deploy/terraform/bootstrap apply -input=false -auto-approve

aws-push:      ## build the ARM64 image for this commit and push it to ECR
	aws ecr get-login-password --region $(AWS_REGION) | $(DOCKER) login --username AWS --password-stdin $(REGISTRY)
	$(DOCKER) build --platform linux/arm64 -t $(REGISTRY)/jobqueue:$(TAG) .
	$(DOCKER) push $(REGISTRY)/jobqueue:$(TAG)

aws-up:        ## create the runtime stack running image TAG (default: this commit)
	$(TF_RUNTIME) init -input=false -reconfigure -backend-config="bucket=jobqueue-tfstate-$(AWS_ACCOUNT)" \
		-backend-config="key=runtime.tfstate" -backend-config="region=$(AWS_REGION)" -backend-config="use_lockfile=true"
	$(TF_RUNTIME) apply -input=false -auto-approve -var image_tag=$(TAG)

aws-down:      ## destroy the runtime stack (stops the bill)
	$(TF_RUNTIME) destroy -input=false -auto-approve -var image_tag=$(TAG)

aws-run:       ## one-off task, e.g. make aws-run ARGS="jq -addr dns:///server.jq.local:7070 stats"
	bash deploy/aws/run.sh $(ARGS)
