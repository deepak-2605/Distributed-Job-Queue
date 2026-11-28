#!/usr/bin/env bash
# bench/k8s.sh: throughput and latency on kind.
#
# Throughput: with workers paused at 0, preload JOBS jobs; then pin the
# worker count to N (KEDA's paused-replicas annotation), wait until every
# worker pod is ready, and time how long the backlog takes to drain.
# Every job does a real Postgres transaction (the idempotent effect).
#
# Latency: with 5 workers, enqueue at a steady RATE for DURATION seconds and
# read p50/p95/p99 pickup latency (runnable -> leased) from Prometheus.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=${JOBS:-100000}
COUNTS=${COUNTS:-"1 5 10"}
RATE=${RATE:-1000}
DURATION=${DURATION:-60}
QUEUE=default

K="kubectl --context kind-jq -n jq"
PROM=http://localhost:19090
ADDR=dns:///jq-server-headless.jq.svc.cluster.local:7070
DB=postgres://jq:jq@postgres:5432/jq?sslmode=disable
IMAGE=$($K get deploy jq-server -o jsonpath='{.spec.template.spec.containers[0].image}')
OUT=bench/results-kind-$(date +%Y-%m-%d).md
log() { echo "[$(date +%H:%M:%S)] $*" >&2; }

promq() {
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" |
    python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(float(r[0]["value"][1]) if r else 0)'
}
pending() { promq "max(sum by (pod) (jq_queue_jobs{queue=\"$QUEUE\",state=~\"ready_.*|delayed|inflight\"}))" | cut -d. -f1; }
pin_workers() {
  $K annotate scaledobject jq-worker autoscaling.keda.sh/paused-replicas="$1" --overwrite >/dev/null
  for _ in $(seq 1 120); do
    ready=$($K get deploy jq-worker -o jsonpath='{.status.readyReplicas}'); ready=${ready:-0}
    want=$($K get deploy jq-worker -o jsonpath='{.spec.replicas}')
    [ "$want" = "$1" ] && [ "$ready" = "$1" ] && return 0
    sleep 1
  done
  log "workers did not reach $1"; return 1
}
loadgen() { # name, extra args...
  local name=$1; shift
  $K run "$name" --image="$IMAGE" --restart=Never --env="DATABASE_URL=$DB" --command -- \
    /usr/local/bin/loadgen -addr "$ADDR" -queue "$QUEUE" "$@" >/dev/null
  $K wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$name" --timeout=10m >/dev/null
  $K delete pod "$name" >/dev/null
}

{
  echo "# Benchmarks on kind ($(date +%Y-%m-%d))"
  echo
  echo "3-node kind cluster on a laptop (Docker Desktop, 10 CPUs, 8 GB shared by"
  echo "all nodes), 3 server pods, Redis and Postgres in-cluster. Every job is a"
  echo "real Postgres transaction (the idempotent effect); 8 jobs in flight per worker."
  echo
  echo "## Throughput: draining a ${JOBS}-job backlog"
  echo
  echo "| Workers | Seconds | Jobs/s |"
  echo "| --- | --- | --- |"
} >"$OUT"

for n in $COUNTS; do
  pin_workers 0
  log "preloading $JOBS jobs"
  loadgen "bench-fill-$n-$RANDOM" -run "bench-$n-$(date +%s)" -count "$JOBS"
  sleep 6 # let Prometheus scrape the backlog
  log "draining with $n workers"
  start=$(python3 -c 'import time; print(time.time())')
  pin_workers "$n"
  ready_at=$(python3 -c 'import time; print(time.time())')
  while [ "$(pending)" -gt 0 ]; do sleep 1; done
  end=$(python3 -c 'import time; print(time.time())')
  # Prometheus scrapes every 5 s; subtract half a scrape interval of lag.
  secs=$(python3 -c "print(round(max($end - $ready_at - 2.5, 0.1), 1))")
  rate=$(python3 -c "print(int($JOBS / $secs))")
  log "$n workers: ${secs}s, $rate jobs/s"
  echo "| $n | $secs | $rate |" >>"$OUT"
done

log "latency: $RATE jobs/s for ${DURATION}s with 5 workers"
pin_workers 5
sleep 5
loadgen "bench-lat-$RANDOM" -run "bench-lat-$(date +%s)" -count $((RATE * DURATION)) -rate "$RATE"
sleep 6
window="$((DURATION + 10))s"
q() { promq "histogram_quantile($1, sum by (le) (increase(jq_pickup_latency_seconds_bucket{queue=\"$QUEUE\"}[$window])))"; }
p50=$(q 0.5); p95=$(q 0.95); p99=$(q 0.99)
ms() { python3 -c "print(round($1 * 1000, 1))"; }
{
  echo
  echo "## Pickup latency at a steady $RATE jobs/s (5 workers, ${DURATION} s)"
  echo
  echo "Time from a job becoming runnable to a worker leasing it, from the"
  echo "jq_pickup_latency_seconds histogram (bucket boundaries double, so"
  echo "values are interpolated within a bucket)."
  echo
  echo "| p50 | p95 | p99 |"
  echo "| --- | --- | --- |"
  echo "| $(ms "$p50") ms | $(ms "$p95") ms | $(ms "$p99") ms |"
} >>"$OUT"

$K annotate scaledobject jq-worker autoscaling.keda.sh/paused-replicas- >/dev/null
log "KEDA autoscaling restored; results in $OUT"
cat "$OUT"
