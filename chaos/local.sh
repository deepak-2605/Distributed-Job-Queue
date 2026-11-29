#!/usr/bin/env bash
# chaos/local.sh: the crash proof on one machine.
#
# Starts a server and WORKERS demo workers, enqueues JOBS jobs, and while the
# queue is busy keeps breaking things:
#   - kill -9 a random worker every KILL_MIN..KILL_MAX seconds (and restart it)
#   - freeze a random worker (SIGSTOP) longer than its lease, then resume it,
#     so it wakes up as a zombie holding expired leases
#   - kill -9 the server every SERVER_KILL_EVERY seconds (0 disables)
#   - workers also crash themselves at failpoints (after lease, after the
#     effect but before the ack, after the ack), and nack FAIL_RATE of runs
# Then it waits for the queue to drain and runs the verifier.
#
# Needs `make up` (Redis + Postgres) and `make build`. Exit status is the
# verifier's. Logs and a summary go to .run/<run>/.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=${JOBS:-1000000}
WORKERS=${WORKERS:-10}
CONCURRENCY=${CONCURRENCY:-8}
VISIBILITY=${VISIBILITY:-5s}
FREEZE_SECONDS=${FREEZE_SECONDS:-7}   # longer than VISIBILITY on purpose
FREEZE_EVERY=${FREEZE_EVERY:-15}
KILL_MIN=${KILL_MIN:-2}
KILL_MAX=${KILL_MAX:-5}
SERVER_KILL_EVERY=${SERVER_KILL_EVERY:-45}
FAILPOINTS=${FAILPOINTS-after-lease:0.00005,after-effect:0.00005,after-ack:0.00005}
FAIL_RATE=${FAIL_RATE:-0.01}
WORK_TIME=${WORK_TIME:-2ms}  # simulated work, so frozen workers hold jobs in flight
CHAOS_UNTIL_PENDING=${CHAOS_UNTIL_PENDING:-2000} # keep breaking things until this few remain
PORT=${PORT:-7171}
RUN=${RUN:-chaos-$(date +%Y%m%d-%H%M%S)}

ADDR=localhost:$PORT
OUT=.run/$RUN
mkdir -p "$OUT"
BIN=./bin

server_pid=""
worker_pids=()
loadgen_pid=""
kills=0 freezes=0 crashes=0 server_kills=0

cleanup() {
  for p in "${worker_pids[@]:-}" "$loadgen_pid" "$server_pid"; do
    [ -n "$p" ] && kill -CONT "$p" 2>/dev/null || true
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT

log() { echo "[$(date +%H:%M:%S)] $*"; }

start_server() {
  "$BIN/server" -listen ":$PORT" -metrics-addr "" -reap-interval 1s >>"$OUT/server.log" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 50); do
    "$BIN/jq" -addr "$ADDR" -queue "$RUN" stats >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  log "server did not start; see $OUT/server.log"
  exit 1
}

gen=0
start_worker() {
  local i=$1
  gen=$((gen + 1))
  "$BIN/worker" -addr "$ADDR" -queue "$RUN" -id "w$i-g$gen" -concurrency "$CONCURRENCY" \
    -visibility "$VISIBILITY" -fail-rate "$FAIL_RATE" -failpoint "$FAILPOINTS" -work-time "$WORK_TIME" \
    >>"$OUT/worker-$i.log" 2>&1 &
  worker_pids[$i]=$!
}

pending() { # jobs not yet done; a huge number while stats are unavailable (Redis down)
  local out
  out=$("$BIN/jq" -addr "$ADDR" -queue "$RUN" stats 2>/dev/null) || { echo 999999999; return; }
  echo "$out" | awk '
    /ready/    { gsub(",", ""); s += $3 + $5 + $7 }
    /delayed/  { s += $2 }
    /inflight/ { s += $2 }
    END { print s + 0 }'
}

log "run $RUN: $JOBS jobs, $WORKERS workers x $CONCURRENCY, lease $VISIBILITY"
start_server
for i in $(seq 0 $((WORKERS - 1))); do start_worker "$i"; done
"$BIN/loadgen" -addr "$ADDR" -run "$RUN" -count "$JOBS" -run-file .run/last-run >"$OUT/loadgen.log" 2>&1 &
loadgen_pid=$!

start=$SECONDS
next_kill=$((SECONDS + KILL_MIN))
next_freeze=$((SECONDS + FREEZE_EVERY))
next_server_kill=$((SECONDS + SERVER_KILL_EVERY))
loadgen_done=0

while true; do
  sleep 1

  # Restart workers that crashed at a failpoint (exit 3) or died otherwise.
  for i in $(seq 0 $((WORKERS - 1))); do
    p=${worker_pids[$i]}
    if ! kill -0 "$p" 2>/dev/null; then
      st=0; wait "$p" 2>/dev/null || st=$?
      [ "$st" -eq 3 ] && crashes=$((crashes + 1))
      start_worker "$i"
    fi
  done

  if [ $loadgen_done -eq 0 ] && ! kill -0 "$loadgen_pid" 2>/dev/null; then
    st=0; wait "$loadgen_pid" || st=$?
    if [ "$st" -ne 0 ]; then log "loadgen failed (status $st); see $OUT/loadgen.log"; exit 1; fi
    loadgen_done=1
    log "loadgen finished: $(grep -o 'enqueued=[0-9]* retries=[0-9]*' "$OUT/loadgen.log" | tail -1)"
  fi

  left=$(pending)
  if [ $loadgen_done -eq 1 ] && [ "${left:-0}" -le "$CHAOS_UNTIL_PENDING" ]; then
    break
  fi

  if [ $SECONDS -ge $next_kill ]; then
    i=$((RANDOM % WORKERS)); p=${worker_pids[$i]}
    kill -9 "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true
    kills=$((kills + 1)); start_worker "$i"
    next_kill=$((SECONDS + KILL_MIN + RANDOM % (KILL_MAX - KILL_MIN + 1)))
  fi
  if [ $SECONDS -ge $next_freeze ]; then
    i=$((RANDOM % WORKERS)); p=${worker_pids[$i]}
    kill -STOP "$p" 2>/dev/null && { (sleep "$FREEZE_SECONDS"; kill -CONT "$p" 2>/dev/null || true) & }
    freezes=$((freezes + 1)); next_freeze=$((SECONDS + FREEZE_EVERY))
  fi
  if [ "$SERVER_KILL_EVERY" -gt 0 ] && [ $SECONDS -ge $next_server_kill ]; then
    kill -9 "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true
    server_kills=$((server_kills + 1)); start_server
    next_server_kill=$((SECONDS + SERVER_KILL_EVERY))
  fi

  if [ $(((SECONDS - start) % 15)) -eq 0 ]; then
    log "pending $left | worker kills $kills, failpoint crashes $crashes, freezes $freezes, server kills $server_kills"
  fi
done

chaos_secs=$((SECONDS - start))
log "chaos stopped after ${chaos_secs}s; waiting for the queue to drain, then verifying"
sleep "$FREEZE_SECONDS" # let any frozen worker resume
st=0
"$BIN/verify" -addr "$ADDR" -run "$RUN" -wait 10m | tee "$OUT/verify.txt" || st=$?

{
  echo "run $RUN"
  echo "jobs $JOBS, workers $WORKERS x $CONCURRENCY, lease $VISIBILITY, fail rate $FAIL_RATE, work time $WORK_TIME"
  echo "chaos for ${chaos_secs}s: worker kills $kills, failpoint crashes $crashes, worker freezes $freezes, server kills $server_kills"
  grep -E "loadgen done" "$OUT/loadgen.log" | tail -1
  cat "$OUT/verify.txt"
} >"$OUT/summary.txt"
log "summary in $OUT/summary.txt"
log "worker kills $kills, failpoint crashes $crashes, freezes $freezes, server kills $server_kills"
exit $st
