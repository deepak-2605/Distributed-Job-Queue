#!/usr/bin/env bash
# chaos/k8s.sh: the crash proof on Kubernetes (kind).
#
# Needs `make kind-up` (cluster, Redis, Postgres, KEDA, Prometheus, chart).
# Turns on worker failpoints and a failure rate, runs loadgen as a pod, and
# while the queue drains force-deletes random worker pods (no grace period,
# like a node dying) and random server pods. KEDA keeps scaling workers on
# backlog throughout. Then runs the verifier as a pod.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=${JOBS:-300000}
QUEUE=${QUEUE:-default}
WORKER_KILL_EVERY=${WORKER_KILL_EVERY:-4}
SERVER_KILL_EVERY=${SERVER_KILL_EVERY:-20}
FAILPOINTS=${FAILPOINTS-after-lease:0.00005,after-effect:0.00005,after-ack:0.00005}
FAIL_RATE=${FAIL_RATE:-0.01}
WORK_TIME=${WORK_TIME:-2ms}
CHAOS_UNTIL_PENDING=${CHAOS_UNTIL_PENDING:-2000}
RUN=${RUN:-k8s-chaos-$(date +%Y%m%d-%H%M%S)}

K="kubectl --context kind-jq -n jq"
PROM=http://localhost:19090
ADDR=dns:///jq-server-headless.jq.svc.cluster.local:7070
DB=postgres://jq:jq@postgres:5432/jq?sslmode=disable
OUT=.run/$RUN
mkdir -p "$OUT"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/chaos.log"; }

IMAGE=$($K get deploy jq-server -o jsonpath='{.spec.template.spec.containers[0].image}')
log "run $RUN: $JOBS jobs on queue $QUEUE, image $IMAGE"

# Workers with crash points and a failure rate (a rolling restart).
# Helm splits --set values on commas, so escape the ones in the failpoint list.
helm --kube-context kind-jq upgrade jq deploy/helm/jobqueue -n jq --reuse-values \
  --set-string worker.queue="$QUEUE" --set-string worker.failpoint="${FAILPOINTS//,/\\,}" \
  --set-string worker.failRate="$FAIL_RATE" --set-string worker.workTime="$WORK_TIME" \
  --wait --timeout 5m >"$OUT/helm.log" 2>&1 || { cat "$OUT/helm.log"; exit 1; }
log "workers redeployed with failpoints"

promq() { # instant query; prints the first value or 0
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" |
    python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(int(float(r[0]["value"][1])) if r else 0)'
}
pending() { promq "max(sum by (pod) (jq_queue_jobs{queue=\"$QUEUE\",state=~\"ready_.*|delayed|inflight\"}))"; }
workers() { $K get deploy jq-worker -o jsonpath='{.status.readyReplicas}'; }
random_pod() { $K get pods -l app="$1" --field-selector=status.phase=Running -o name | awk 'BEGIN{srand()} {a[NR]=$0} END{if (NR) print a[int(rand()*NR)+1]}'; }

$K run "lg-$RUN" --image="$IMAGE" --restart=Never --env="DATABASE_URL=$DB" --command -- \
  /usr/local/bin/loadgen -addr "$ADDR" -run "$RUN" -queue "$QUEUE" -count "$JOBS" >/dev/null

worker_kills=0 server_kills=0 max_workers=0
start=$SECONDS next_w=$((SECONDS + WORKER_KILL_EVERY)) next_s=$((SECONDS + SERVER_KILL_EVERY)) lg_done=0
while true; do
  sleep 1
  phase=$($K get pod "lg-$RUN" -o jsonpath='{.status.phase}')
  if [ "$phase" = Failed ]; then $K logs "lg-$RUN" | tail -5; log "loadgen failed"; exit 1; fi
  [ "$phase" = Succeeded ] && [ $lg_done -eq 0 ] && { lg_done=1; log "loadgen done: $($K logs "lg-$RUN" | grep -o 'enqueued=[0-9]* retries=[0-9]*' | tail -1)"; }

  w=$(workers); w=${w:-0}; [ "$w" -gt "$max_workers" ] && max_workers=$w
  left=$(pending)
  if [ $lg_done -eq 1 ] && [ "$left" -le "$CHAOS_UNTIL_PENDING" ]; then break; fi

  if [ $SECONDS -ge $next_w ]; then
    p=$(random_pod jobqueue-worker)
    [ -n "$p" ] && $K delete "$p" --grace-period=0 --force >/dev/null 2>&1 && worker_kills=$((worker_kills + 1))
    next_w=$((SECONDS + WORKER_KILL_EVERY))
  fi
  if [ $SECONDS -ge $next_s ]; then
    p=$(random_pod jobqueue-server)
    [ -n "$p" ] && $K delete "$p" --grace-period=0 --force >/dev/null 2>&1 && server_kills=$((server_kills + 1))
    next_s=$((SECONDS + SERVER_KILL_EVERY))
  fi
  [ $(((SECONDS - start) % 10)) -eq 0 ] && log "pending $left | workers $w (max $max_workers) | pod kills: worker $worker_kills, server $server_kills"
done
chaos_secs=$((SECONDS - start))
log "chaos stopped after ${chaos_secs}s; verifying"

$K run "vf-$RUN" --image="$IMAGE" --restart=Never --env="DATABASE_URL=$DB" --command -- \
  /usr/local/bin/verify -addr "$ADDR" -run "$RUN" -queue "$QUEUE" -wait 10m >/dev/null
$K wait --for=jsonpath='{.status.phase}'=Succeeded "pod/vf-$RUN" --timeout=11m >/dev/null 2>&1 || true
$K logs "vf-$RUN" | tee "$OUT/verify.txt"
vphase=$($K get pod "vf-$RUN" -o jsonpath='{.status.phase}')
restarts=$($K get pods -l app=jobqueue-worker -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | awk '{s+=$1} END{print s+0}')

{
  echo "run $RUN (Kubernetes, kind: 3 nodes)"
  echo "jobs $JOBS, fail rate $FAIL_RATE, work time $WORK_TIME, failpoints $FAILPOINTS"
  echo "chaos for ${chaos_secs}s: worker pods force-deleted $worker_kills, server pods force-deleted $server_kills, failpoint container restarts (surviving pods) $restarts"
  echo "KEDA: up to $max_workers worker pods"
  $K logs "lg-$RUN" | grep "loadgen done" | sed 's/^time=[^ ]* level=INFO msg="loadgen done" /loadgen: /'
  cat "$OUT/verify.txt"
} >"$OUT/summary.txt"
$K delete pod "lg-$RUN" "vf-$RUN" >/dev/null 2>&1 || true

# Back to a clean deployment.
helm --kube-context kind-jq upgrade jq deploy/helm/jobqueue -n jq --reuse-values \
  --set-string worker.failpoint="" --set-string worker.failRate="0" --set-string worker.workTime="0s" >/dev/null 2>&1 || true
log "summary in $OUT/summary.txt"
[ "$vphase" = Succeeded ]
