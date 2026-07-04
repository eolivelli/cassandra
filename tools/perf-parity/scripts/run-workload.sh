#!/usr/bin/env bash
#
# run-workload.sh — full perf-parity comparison chain for one workload.
#
# For each requested engine: reset -> start -> load -> [flush+compact] -> mixed run
# -> capture data sizes -> reset. Designed to be launched detached:
#   setsid nohup tools/perf-parity/scripts/run-workload.sh text 10000000 ... > run.log 2>&1 < /dev/null &
#
# Provenance (git SHA, dirty state, JVM_EXTRA_OPTS, heap, env, exact commands) is captured
# into the raw output directory. Raw output goes under build/perf-reports/<run-id>/ by default.
#
# Usage: run-workload.sh <workload> <rows> [options]
#   --engines LIST          comma list: cassandra,opensearch (default: cassandra,opensearch)
#   --label L               run-id label (default: <workload>-<rows>)
#   --out DIR               raw output dir (default: build/perf-reports/<YYYYMMDD-HHMMSS>-<label>)
#   --load-rate N           load phase ops/s (default 5000)
#   --load-threads N        load phase threads (default 8)
#   --mix M                 mixed-run mix (default writes=40,reads=40,searches=20)
#   --rate N                mixed-run ops/s (default 300)
#   --threads N             mixed-run threads (default 16)
#   --duration S            mixed-run measured seconds (default 600)
#   --warmup S              mixed-run warmup seconds (default 60)
#   --seed N                data/ops seed (default 42)
#   --heap H                cassandra server heap (default 4G)
#   --aggregation-mode M    rows|index (cassandra only; default rows)
#   --compact               after cassandra load: nodetool flush + major compact keyspace perfparity
#   --server-timeouts-ms N  patch conf/cassandra.yaml read/range request timeouts to N ms for this
#                           run; restored via `git checkout -- conf/cassandra.yaml` on exit
#
# JVM_EXTRA_OPTS and JAVA_HOME are taken from the environment and recorded verbatim.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
PP="$ROOT/tools/bin/perf-parity"

WORKLOAD="${1:?usage: run-workload.sh <workload> <rows> [options]}"
ROWS="${2:?usage: run-workload.sh <workload> <rows> [options]}"
shift 2

ENGINES="cassandra,opensearch"
LABEL="${WORKLOAD}-${ROWS}"
OUT=""
LOAD_RATE=5000
LOAD_THREADS=8
MIX="writes=40,reads=40,searches=20"
RATE=300
THREADS=16
DURATION=600
WARMUP=60
SEED=42
HEAP=4G
AGG_MODE="rows"
COMPACT=0
SERVER_TIMEOUTS_MS=""

while [ $# -gt 0 ]; do
  case "$1" in
    --engines) ENGINES="$2"; shift 2 ;;
    --label) LABEL="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    --load-rate) LOAD_RATE="$2"; shift 2 ;;
    --load-threads) LOAD_THREADS="$2"; shift 2 ;;
    --mix) MIX="$2"; shift 2 ;;
    --rate) RATE="$2"; shift 2 ;;
    --threads) THREADS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --warmup) WARMUP="$2"; shift 2 ;;
    --seed) SEED="$2"; shift 2 ;;
    --heap) HEAP="$2"; shift 2 ;;
    --aggregation-mode) AGG_MODE="$2"; shift 2 ;;
    --compact) COMPACT=1; shift ;;
    --server-timeouts-ms) SERVER_TIMEOUTS_MS="$2"; shift 2 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

[ -n "$OUT" ] || OUT="$ROOT/build/perf-reports/$(date +%Y%m%d-%H%M%S)-$LABEL"
mkdir -p "$OUT"

log() { printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"; }

# Record and run a command; the exact command line lands in commands.txt and the log.
run_cmd() {
  log "CMD: $*"
  printf '%s\n' "$*" >> "$OUT/commands.txt"
  "$@"
}

restore_yaml() {
  if [ -n "$SERVER_TIMEOUTS_MS" ]; then
    git -C "$ROOT" checkout -- conf/cassandra.yaml || log "WARNING: failed to restore conf/cassandra.yaml"
    log "restored conf/cassandra.yaml"
  fi
}

on_exit() {
  status=$?
  restore_yaml
  if [ $status -ne 0 ]; then
    log "FAILED (exit $status) — see above for the failing phase"
    echo "FAILED exit=$status" >> "$OUT/STATUS.txt"
  else
    log "DONE"
    echo "OK" >> "$OUT/STATUS.txt"
  fi
}
trap on_exit EXIT

# ---- provenance ------------------------------------------------------------
{
  echo "date-utc: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "git-sha: $(git -C "$ROOT" rev-parse HEAD)"
  echo "git-branch: $(git -C "$ROOT" rev-parse --abbrev-ref HEAD)"
  DIRTY="$(git -C "$ROOT" status --short || true)"
  if [ -n "$DIRTY" ]; then echo "git-dirty: yes"; echo "git-dirty-files: $(echo "$DIRTY" | tr '\n' ';')"; else echo "git-dirty: no"; fi
  echo "workload: $WORKLOAD"
  echo "rows: $ROWS"
  echo "engines: $ENGINES"
  echo "load-rate: $LOAD_RATE"
  echo "load-threads: $LOAD_THREADS"
  echo "mix: $MIX"
  echo "rate: $RATE"
  echo "threads: $THREADS"
  echo "duration: $DURATION"
  echo "warmup: $WARMUP"
  echo "seed: $SEED"
  echo "heap: $HEAP"
  echo "aggregation-mode: $AGG_MODE"
  echo "compact: $COMPACT"
  echo "server-timeouts-ms: ${SERVER_TIMEOUTS_MS:-default}"
  echo "JVM_EXTRA_OPTS: ${JVM_EXTRA_OPTS:-}"
  echo "JAVA_HOME: ${JAVA_HOME:-}"
  echo "nproc: $(nproc)"
  echo "mem: $(free -h | awk '/^Mem:/{print $2}')"
  echo "uname: $(uname -srm)"
  echo "cpu: $(lscpu | awk -F': +' '/Model name/{print $2}')"
  echo "docker: $(docker --version 2>/dev/null || echo n/a)"
} > "$OUT/provenance.txt"
log "provenance captured in $OUT/provenance.txt"
cat "$OUT/provenance.txt"

# ---- per-engine chain ------------------------------------------------------
run_cassandra() {
  run_cmd "$PP" cassandra reset || true

  if [ -n "$SERVER_TIMEOUTS_MS" ]; then
    log "patching conf/cassandra.yaml: read/range request timeouts -> ${SERVER_TIMEOUTS_MS}ms"
    sed -i -E "s/^read_request_timeout: .*/read_request_timeout: ${SERVER_TIMEOUTS_MS}ms/" "$ROOT/conf/cassandra.yaml"
    sed -i -E "s/^range_request_timeout: .*/range_request_timeout: ${SERVER_TIMEOUTS_MS}ms/" "$ROOT/conf/cassandra.yaml"
    grep -E '^(read|range)_request_timeout:' "$ROOT/conf/cassandra.yaml" | tee -a "$OUT/commands.txt"
  fi

  run_cmd "$PP" cassandra start --heap "$HEAP"

  run_cmd "$PP" load --engine cassandra --workload "$WORKLOAD" --rows "$ROWS" \
      --rate "$LOAD_RATE" --threads "$LOAD_THREADS" --seed "$SEED" --report "$OUT"

  echo "cassandra $WORKLOAD data-bytes-after-load $(du -sb "$ROOT/build/perf-parity/data" | cut -f1)" >> "$OUT/sizes.txt"

  if [ "$COMPACT" = 1 ]; then
    log "flush + major compact keyspace perfparity"
    run_cmd "$ROOT/bin/nodetool" flush perfparity
    time run_cmd "$ROOT/bin/nodetool" compact perfparity
    echo "cassandra $WORKLOAD data-bytes-after-compact $(du -sb "$ROOT/build/perf-parity/data" | cut -f1)" >> "$OUT/sizes.txt"
  fi

  run_cmd "$PP" run --engine cassandra --workload "$WORKLOAD" --rows "$ROWS" \
      --mix "$MIX" --rate "$RATE" --threads "$THREADS" \
      --duration "$DURATION" --warmup "$WARMUP" --seed "$SEED" \
      --cassandra-aggregation-mode "$AGG_MODE" --report "$OUT"

  echo "cassandra $WORKLOAD data-bytes-after-run $(du -sb "$ROOT/build/perf-parity/data" | cut -f1)" >> "$OUT/sizes.txt"

  run_cmd "$PP" cassandra reset
  restore_yaml
}

run_opensearch() {
  run_cmd "$PP" opensearch reset || true
  run_cmd "$PP" opensearch start --heap "$HEAP"

  run_cmd "$PP" load --engine opensearch --workload "$WORKLOAD" --rows "$ROWS" \
      --rate "$LOAD_RATE" --threads "$LOAD_THREADS" --seed "$SEED" --report "$OUT"

  curl -s 'http://127.0.0.1:9200/_cat/indices?bytes=b&h=index,docs.count,store.size' \
      | sed "s/^/opensearch $WORKLOAD after-load /" >> "$OUT/sizes.txt" || true

  run_cmd "$PP" run --engine opensearch --workload "$WORKLOAD" --rows "$ROWS" \
      --mix "$MIX" --rate "$RATE" --threads "$THREADS" \
      --duration "$DURATION" --warmup "$WARMUP" --seed "$SEED" --report "$OUT"

  curl -s 'http://127.0.0.1:9200/_cat/indices?bytes=b&h=index,docs.count,store.size' \
      | sed "s/^/opensearch $WORKLOAD after-run /" >> "$OUT/sizes.txt" || true

  run_cmd "$PP" opensearch reset
}

IFS=',' read -ra ENGINE_LIST <<< "$ENGINES"
for e in "${ENGINE_LIST[@]}"; do
  log "=== engine: $e ==="
  case "$e" in
    cassandra) run_cassandra ;;
    opensearch) run_opensearch ;;
    *) echo "unknown engine: $e" >&2; exit 2 ;;
  esac
done
