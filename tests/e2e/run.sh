#!/usr/bin/env bash
# End-to-end tests: real flows through flow_runtime (the plugin image built
# from the repository Dockerfile) against real NATS/JetStream, Redis,
# SeaweedFS (S3) and Kafka. See tests/e2e/README.md.
#
# Environment:
#   FLOW_PIPE_TAG    flow-pipe base image tag (default main-ubuntu26.04)
#   E2E_IMAGE        plugin image tag to build/use (default fpsp-e2e:local)
#   E2E_SKIP_BUILD=1 use an existing E2E_IMAGE instead of building it
#   E2E_SUITES       space-separated: core arrow kafka (default all three;
#                    E2E_KAFKA=0 drops kafka from the default)
#   E2E_ONLY         regex: run only the scenarios whose name matches
#   E2E_KEEP=1       leave the services running afterwards
#   E2E_LOG_DIR      where per-scenario logs go (default: a temp dir)
set -uo pipefail

E2E_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export FLOW_PIPE_TAG=${FLOW_PIPE_TAG:-main-ubuntu26.04}
export E2E_IMAGE=${E2E_IMAGE:-fpsp-e2e:local}
export E2E_DRAIN_TIMEOUT_MS=${E2E_DRAIN_TIMEOUT_MS:-5000}
E2E_KAFKA=${E2E_KAFKA:-1}
if [[ -z "${E2E_SUITES:-}" ]]; then
  E2E_SUITES="core arrow"
  [[ "$E2E_KAFKA" == 1 ]] && E2E_SUITES+=" kafka"
fi
E2E_ONLY=${E2E_ONLY:-.}
E2E_LOG_DIR=${E2E_LOG_DIR:-$(mktemp -d -t fpe2e-logs.XXXXXX)}
mkdir -p "$E2E_LOG_DIR"

PROFILES=()
[[ " $E2E_SUITES " == *" kafka "* ]] && PROFILES=(--profile kafka)

dc() { docker compose -f "$E2E_DIR/compose.yml" --project-directory "$E2E_DIR" "${PROFILES[@]}" "$@"; }
drv() { dc exec -T driver python3 /e2e/driver/driver.py "$@"; }
drv_bg() { dc exec -d driver python3 /e2e/driver/driver.py "$@"; }
say() { printf '[run %s] %s\n' "$(date +%T)" "$*"; }
now_ms() { date +%s%3N; }

# ---------------------------------------------------------------------------
# Runtime containers: one per scenario run, named $RT.
# ---------------------------------------------------------------------------
RT=""
RT_N=0
SCEN=""

# rt_start <flow path inside the container> [extra `compose run` args...]
# Starts the runtime detached and waits until its workers run.
rt_start() {
  local flow=$1
  shift
  RT_N=$((RT_N + 1))
  RT="fpe2e-rt-${SCEN}-${RT_N}"
  docker rm -f "$RT" >/dev/null 2>&1 || true
  say "runtime $RT: $flow"
  dc run -d --no-deps --name "$RT" "$@" runtime "$flow" >/dev/null || return 1
  local i
  for i in $(seq 1 150); do
    if docker logs "$RT" 2>&1 | grep -q "runtime started"; then
      return 0
    fi
    if [[ "$(docker inspect -f '{{.State.Running}}' "$RT" 2>/dev/null)" != "true" ]]; then
      # A short job can start, finish and exit between the log check above
      # and this one: look at the log again before calling it a failure.
      if docker logs "$RT" 2>&1 | grep -q "runtime started"; then
        return 0
      fi
      say "runtime $RT exited during start-up"
      docker logs "$RT" 2>&1 | tail -n 40
      return 1
    fi
    sleep 0.1
  done
  say "runtime $RT did not start in 15 s"
  return 1
}

# rt_launch <flow>: starts the runtime without waiting for its workers (for
# flows that may fail in configure()).
rt_launch() {
  RT_N=$((RT_N + 1))
  RT="fpe2e-rt-${SCEN}-${RT_N}"
  docker rm -f "$RT" >/dev/null 2>&1 || true
  dc run -d --no-deps --name "$RT" runtime "$1" >/dev/null
}

# rt_wait <timeout s>: prints the runtime's exit code ("timeout" if it is
# still running after the timeout).
rt_wait() {
  local code
  if code=$(timeout "$1" docker wait "$RT" 2>/dev/null); then
    echo "$code"
  else
    echo timeout
  fi
}

rt_term() { docker kill --signal TERM "$RT" >/dev/null; }

# rt_save: keeps the runtime's log and removes the container.
rt_save() {
  [[ -n "$RT" ]] || return 0
  docker logs "$RT" >"$E2E_LOG_DIR/$RT.log" 2>&1 || true
  docker rm -f "$RT" >/dev/null 2>&1 || true
  RT=""
}

# expect_exit <want> <timeout s>
expect_exit() {
  local code
  code=$(rt_wait "$2")
  if [[ "$code" != "$1" ]]; then
    say "runtime $RT exit code $code, want $1"
    docker logs "$RT" 2>&1 | tail -n 30
    return 1
  fi
  say "runtime $RT exited $code as expected"
}

# term_and_expect <want> <max seconds>: SIGTERM, then the exit code within
# the time limit.
term_and_expect() {
  local t0 t1
  t0=$(now_ms)
  rt_term
  expect_exit "$1" "$(($2 + 5))" || return 1
  t1=$(now_ms)
  say "exit after SIGTERM took $((t1 - t0)) ms (limit $(($2 * 1000)) ms)"
  ((t1 - t0 <= $2 * 1000)) || { say "drain took too long"; return 1; }
}

# run_job <flow> <want exit> [timeout]: runs a job flow to completion. Some
# stages log a failed write and carry on (the job still exits 0), so any
# "[error]" or "[warning]" line in the log fails the run as well.
LAST_ERRORS=""
run_job() {
  rt_start "$1" || return 1
  expect_exit "$2" "${3:-60}" || return 1
  LAST_ERRORS=$(docker logs "$RT" 2>&1 | grep -E "\[(error|warning)\]|FinalizeS3 was not called" | sort -u | head -n 5 || true)
  rt_save
  if [[ -n "$LAST_ERRORS" ]]; then
    say "runtime exited $2 but logged:"
    printf '%s\n' "$LAST_ERRORS"
    return 1
  fi
}

# tz_known: without tzdata the ORC writer cannot write timestamp columns
# ("Time zone file /usr/share/zoneinfo/GMT does not exist"); orc_arrow_sink
# logs it and the job still exits 0. The plugin image installs tzdata, so
# this only fires if that regresses.
tz_known() {
  if [[ "$LAST_ERRORS" == *"Time zone file"* ]]; then
    known "orc_arrow_sink: timestamp columns fail (tzdata missing from the image:" \
      "'Time zone file /usr/share/zoneinfo/GMT does not exist'); the sink only logs it," \
      "the job exits 0 and leaves an empty ORC file"
    return 0
  fi
  return 1
}

log_has() { docker logs "$RT" 2>&1 | grep -q -- "$1"; }

# known <message>: the scenario hit a documented, not-yet-fixed bug. It is
# reported as KNOWN and does not fail the suite.
known() {
  say "KNOWN ISSUE: $*"
  echo "$*" >>"$E2E_LOG_DIR/$SCEN.known"
}

wait_healthy() {
  local svc=$1 i id
  id=$(dc ps -q "$svc")
  for i in $(seq 1 120); do
    if [[ "$(docker inspect -f '{{.State.Health.Status}}' "$id" 2>/dev/null)" == healthy ]]; then
      ((i > 1)) && say "$svc healthy after $((i / 2)) s"
      return 0
    fi
    sleep 0.5
  done
  say "$svc not healthy after 60 s"
  return 1
}

# ---------------------------------------------------------------------------
# Core scenarios: NATS, JetStream, Redis, HTTP, TCP/UDP, files, OpenCV
# ---------------------------------------------------------------------------
F=/e2e/flows

sc_s01_tcp_to_nats_sigterm() {
  drv prepare /data/s01
  drv_bg nats-collect --subject e2e.s01 --out /data/s01/nats.jsonl --pid /data/s01/c.pid
  drv wait-file /data/s01/nats.jsonl.ready
  rt_start $F/s01_tcp_to_nats.yaml
  drv tcp-send --host "$RT" --port 7001 --prefix s01 --count 5000
  drv expect --file /data/s01/nats.jsonl --mode lines --expect s01:0:5000
  # Graceful drain: SIGTERM -> exit 0 well within FLOWPIPE_DRAIN_TIMEOUT_MS.
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s02_nats_to_redis_stream() {
  drv redis-cmd DEL e2e:s02 >/dev/null
  rt_start $F/s02_nats_to_redis_stream.yaml
  drv nats-pub --subject e2e.s02 --prefix s02 --count 3000
  drv expect-redis-stream --stream e2e:s02 --expect s02:0:3000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s03_jetstream_to_redis_pubsub() {
  drv prepare /data/s03
  drv js-add-stream --name E2E_S03 --subject e2e.s03.in
  # Stored before the runtime starts: the durable consumer delivers them.
  drv js-pub --subject e2e.s03.in --prefix s03 --count 500
  drv_bg redis-collect --channel e2e:s03 --out /data/s03/redis.jsonl --pid /data/s03/c.pid
  drv wait-file /data/s03/redis.jsonl.ready
  rt_start $F/s03_jetstream_to_redis_pubsub.yaml
  drv js-pub --subject e2e.s03.in --prefix s03 --start 500 --count 500
  drv expect --file /data/s03/redis.jsonl --expect s03:0:1000
  drv expect-js-consumer --stream E2E_S03 --durable e2e-s03 --acked 1000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s04_redis_stream_to_jetstream() {
  drv redis-cmd DEL e2e:s04 >/dev/null
  drv js-add-stream --name E2E_S04 --subject e2e.s04.out
  drv redis-xadd --stream e2e:s04 --prefix s04 --count 1000
  rt_start $F/s04_redis_stream_to_jetstream.yaml
  drv redis-xadd --stream e2e:s04 --prefix s04 --start 1000 --count 500
  drv expect-js-stream --stream E2E_S04 --prefix s04 --count 1500
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s05_redis_pubsub_to_http() {
  drv prepare /data/s05
  drv_bg http-collect --port 8085 --out /data/s05/http.jsonl --pid /data/s05/c.pid
  drv wait-file /data/s05/http.jsonl.ready
  rt_start $F/s05_redis_pubsub_to_http.yaml
  drv redis-wait-subscribers --channel e2e:s05
  drv redis-publish --channel e2e:s05 --prefix s05 --count 300
  drv expect-http --file /data/s05/http.jsonl --prefix s05 --count 300 --method PUT \
    --path /ingest/s05 --header content-type=text/plain x-e2e-scenario=s05 \
    "authorization=Bearer e2e-token"
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s05b_http_error_fails_flow() {
  drv prepare /data/s05b
  drv_bg http-collect --port 8086 --status 500 --out /data/s05b/http.jsonl --pid /data/s05b/c.pid
  drv wait-file /data/s05b/http.jsonl.ready
  rt_start $F/s05b_http_error.yaml
  drv nats-pub --subject e2e.s05b --prefix s05b --count 1
  expect_exit 1 20
  log_has "500" || { say "runtime log does not name the HTTP status"; return 1; }
}

sc_s06_udp_to_tcp() {
  drv prepare /data/s06
  drv_bg tcp-collect --port 7106 --out /data/s06/tcp.out --pid /data/s06/c.pid
  drv wait-file /data/s06/tcp.out.ready
  rt_start $F/s06_udp_to_tcp.yaml
  drv udp-send --host "$RT" --port 7006 --prefix s06 --count 2000 --interval-ms 0.5
  drv expect --file /data/s06/tcp.out --mode lines --expect s06:0:2000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s07_job_file_to_nats() {
  drv prepare /data/s07
  drv write-records --out /data/s07/input.txt --prefix s07 --count 1000
  drv_bg nats-collect --subject e2e.s07 --out /data/s07/nats.jsonl --pid /data/s07/c.pid
  drv wait-file /data/s07/nats.jsonl.ready
  rt_start $F/s07_job_file_to_nats.yaml
  expect_exit 0 30
  drv expect --file /data/s07/nats.jsonl --mode lines --expect s07:0:1000
  # file_source reads the whole file into one payload: one NATS message.
  [[ "$(drv count --file /data/s07/nats.jsonl --mode messages --prefix s07)" == 1 ]]
}

sc_s08_job_sigterm_143() {
  drv prepare /data/s08
  rt_start $F/s08_job_never_ends.yaml
  drv nats-pub --subject e2e.s08 --prefix s08 --count 50 --newline
  drv expect --file /data/s08/out.txt --mode lines --expect s08:0:50
  term_and_expect 143 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s09_nats_restart() {
  drv redis-cmd DEL e2e:s09 >/dev/null
  # The sink's output is captured by a JetStream stream, so what nats_sink
  # delivers after its reconnect is counted no matter which client
  # reconnects first (a core NATS subscriber that is back later than the
  # sink would miss it).
  drv js-add-stream --name E2E_S09 --subject e2e.s09.out
  rt_start $F/s09_nats_restart.yaml
  # A: before the restart, both directions.
  drv tcp-send --host "$RT" --port 7009 --prefix s09a --count 500
  drv nats-pub --subject e2e.s09.in --prefix s09ia --count 500
  drv expect-js-stream --stream E2E_S09 --mode lines --expect s09a:0:500
  drv expect-redis-stream --stream e2e:s09 --expect s09ia:0:500
  # B: sent to tcp_source while NATS is down (nats_sink publishes into the
  # client's reconnect buffer; nothing can be published to nats_source).
  dc stop nats >/dev/null 2>&1
  drv tcp-send --host "$RT" --port 7009 --prefix s09b --count 500
  sleep 1
  dc start nats >/dev/null 2>&1
  wait_healthy nats
  # nats.c retries every 2 s (ReconnectWait); give both stages time to
  # reconnect and re-subscribe before C.
  sleep 4
  # C: after the restart.
  drv tcp-send --host "$RT" --port 7009 --prefix s09c --count 500
  drv nats-pub --subject e2e.s09.in --prefix s09ic --count 500
  drv expect-js-stream --stream E2E_S09 --mode lines --expect s09a:0:500 s09c:0:500 --ignore s09b
  drv expect-redis-stream --stream e2e:s09 --expect s09ia:0:500 s09ic:0:500
  local b
  b=$(drv expect-js-stream --stream E2E_S09 --mode lines --expect s09b:0:500 --ignore s09a s09c --allow-missing --timeout 1 |
    sed -n 's/.*expected 500, received \([0-9]*\).*missing \([0-9]*\).*/\1 \2/p')
  say "OUTAGE: 500 records sent to nats_sink while NATS was down; received, missing: $b"
  echo "s09 nats outage: sent 500 to nats_sink during the outage; (received-lines missing) = $b" >>"$E2E_LOG_DIR/outage.txt"
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s10_redis_restart() {
  drv redis-cmd DEL e2e:s10 >/dev/null
  rt_start $F/s10_redis_restart.yaml
  drv nats-pub --subject e2e.s10 --prefix s10a --count 500
  drv expect-redis-stream --stream e2e:s10 --expect s10a:0:500
  # Restart (no persistence: the stream starts empty). The sink's next XADD
  # finds the connection dead, reconnects and retries once.
  dc restart redis >/dev/null 2>&1
  wait_healthy redis
  drv nats-pub --subject e2e.s10 --prefix s10b --count 500
  drv expect-redis-stream --stream e2e:s10 --expect s10b:0:500
  echo "s10 redis restart: 500 sent after restart, all 500 stored" >>"$E2E_LOG_DIR/outage.txt"
  # A record arriving while Redis is down cannot be written: the sink throws
  # and the flow fails (exit 1) instead of dropping it silently.
  dc stop redis >/dev/null 2>&1
  drv nats-pub --subject e2e.s10 --prefix s10c --count 1
  local rc=0
  expect_exit 1 30 || rc=1
  dc start redis >/dev/null 2>&1
  wait_healthy redis
  return $rc
}

sc_s11_readonly_uid() {
  rt_start $F/s01_tcp_to_nats.yaml
  local uid
  uid=$(docker exec "$RT" awk '/^Uid:/ {print $2}' /proc/1/status)
  say "runtime process uid: $uid"
  [[ "$uid" == 65532 ]] || return 1
  [[ "$(docker inspect -f '{{.HostConfig.ReadonlyRootfs}}' "$RT")" == true ]] || return 1
  if docker exec "$RT" sh -c 'touch /opt/flow-pipe/plugins/x' 2>/dev/null; then
    say "plugin directory is writable"; return 1
  fi
  if docker exec "$RT" sh -c 'touch /x' 2>/dev/null; then
    say "root filesystem is writable"; return 1
  fi
  docker exec "$RT" sh -c 'touch /tmp/x && rm /tmp/x' || return 1
  docker exec "$RT" sh -c 'grep -q "^CapEff:\s*0000000000000000" /proc/1/status' || {
    say "runtime has effective capabilities"; return 1; }
  say "uid 65532, read-only root, writable /tmp, no capabilities: ok"
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s12_nats_to_udp() {
  drv prepare /data/s12
  drv_bg udp-collect --port 7112 --out /data/s12/udp.jsonl --pid /data/s12/c.pid
  drv wait-file /data/s12/udp.jsonl.ready
  rt_start $F/s12_nats_to_udp.yaml
  drv nats-pub --subject e2e.s12 --prefix s12 --count 2000 --interval-ms 0.2
  drv expect --file /data/s12/udp.jsonl --expect s12:0:2000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s13_unix_sockets() {
  drv prepare /data/s13
  rt_start $F/s13_unix_sockets.yaml
  docker exec "$RT" sh -c 'test -S /tmp/e2e-tcp.sock && test -S /tmp/e2e-udp.sock' || {
    say "unix sockets missing from /tmp"; return 1; }
  drv tcp-send --host "$RT" --port 7013 --prefix s13t --count 3000
  drv udp-send --host "$RT" --port 7013 --prefix s13u --count 1000 --interval-ms 0.5
  drv expect --file /data/s13/tcp.out --mode lines --expect s13t:0:3000
  drv expect --file /data/s13/udp.out --mode lines --expect s13u:0:1000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s14_stream_files() {
  drv prepare /data/s14
  drv write-records --gzip --out /data/s14/input.txt.gz --prefix s14f --count 1000
  drv write-records --out /data/s14/appended.txt --prefix s14pre --count 10
  drv write-records --out /data/s14/tcp.out.gz --prefix stale --count 5
  rt_start $F/s14_stream_files.yaml
  # Chunked so tcp_source emits many payloads: append: false must keep all.
  drv tcp-send --host "$RT" --port 7014 --prefix s14t --count 5000 --chunk 4096
  drv expect --file /data/s14/appended.txt --mode lines --expect s14pre:0:10 s14f:0:1000
  sleep 1
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
  drv expect --file /data/s14/tcp.out.gz --mode lines --expect s14t:0:5000 --timeout 2
}

sc_s15_job_files() {
  drv prepare /data/s15
  drv write-records --out /data/s15/input.txt --prefix s15a --count 2000
  drv write-records --out /data/s15/out.txt.gz --prefix stale --count 3
  drv write-records --gzip --out /data/s15/input2.txt.gz --prefix s15b --count 700
  drv write-records --out /data/s15/appended.txt --prefix s15pre --count 5
  run_job $F/s15_job_files.yaml 0
  drv expect --file /data/s15/out.txt.gz --mode lines --expect s15a:0:2000 --timeout 2
  drv expect --file /data/s15/appended.txt --mode lines --expect s15pre:0:5 s15b:0:700 --timeout 2
}

sc_s16_job_letterbox() {
  drv prepare /data/s16
  drv gen-images --dir /data/s16 --count 1
  run_job $F/s16_job_letterbox.yaml 0
  drv expect-letterbox --file /data/s16/letterboxed.png --width 16 --height 16
}

sc_s17_image_inference() {
  drv prepare /data/s17
  drv gen-images --dir /data/s17 --count 6
  drv_bg nats-collect --subject e2e.s17.out --out /data/s17/out.jsonl --pid /data/s17/c.pid
  drv wait-file /data/s17/out.jsonl.ready
  rt_start $F/s17_image_inference.yaml
  drv nats-pub-files --subject e2e.s17.images /data/s17/gray-00.png /data/s17/gray-01.png \
    /data/s17/gray-02.png /data/s17/corrupt.png /data/s17/gray-03.png /data/s17/gray-04.png \
    /data/s17/gray-05.png
  drv expect-inference --file /data/s17/out.jsonl --count 6 --corrupt 1
  if log_has "failed to decode image"; then
    known "opencv_resize_letterbox_transform: an undecodable image becomes an empty payload" \
      "(logged, not an error); downstream stages skip it, so it vanishes from the flow"
  fi
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_s18_arrow_over_nats() {
  drv prepare /data/s18
  drv gen-table --out /data/s18/input.csv --rows 3000
  rt_start $F/s18_arrow_over_nats.yaml
  drv wait-file /data/s18/out.parquet --min-size 1
  sleep 1
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
  rt_save
  drv arrow-flow --name s18-readback --out /data/flows/s18_readback.json \
    --source parquet_arrow_source --source-path /data/s18/out.parquet \
    --sink csv_arrow_sink --sink-path /data/s18/final.csv
  run_job /data/flows/s18_readback.json 0
  drv expect-table --file /data/s18/final.csv --rows 3000
}

sc_s19_redis_stream_to_file() {
  drv prepare /data/s19
  drv redis-cmd DEL e2e:s19 >/dev/null
  drv redis-xadd --newline --stream e2e:s19 --prefix s19 --count 1000
  rt_start $F/s19_redis_stream_to_file.yaml
  drv redis-xadd --newline --stream e2e:s19 --prefix s19 --start 1000 --count 1000
  drv expect --file /data/s19/out.txt --mode lines --expect s19:0:2000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

# ---------------------------------------------------------------------------
# Arrow scenarios: csv/json/parquet/orc sources and sinks, local and S3
# ---------------------------------------------------------------------------
ROWS=3000

# arrow <name> <source> <source path> <sink> <sink path> [k=v ...]
# Generates a job flow and runs it (expecting exit 0). Optional k=v:
# src_comp, sink_comp, src_extra (JSON), sink_extra (JSON).
arrow() {
  local name=$1 src=$2 src_path=$3 sink=$4 sink_path=$5
  shift 5
  local args=() kv
  for kv in "$@"; do
    case $kv in
      src_comp=*) args+=(--source-compression "${kv#*=}") ;;
      sink_comp=*) args+=(--sink-compression "${kv#*=}") ;;
      src_extra=*) args+=(--source-extra "${kv#*=}") ;;
      sink_extra=*) args+=(--sink-extra "${kv#*=}") ;;
    esac
  done
  drv arrow-flow --name "$name" --out "/data/flows/$name.json" \
    --source "$src" --source-path "$src_path" --sink "$sink" --sink-path "$sink_path" "${args[@]}" \
    || return 1
  run_job "/data/flows/$name.json" 0
}

sc_a01_local_roundtrip() {
  local d=/data/a01
  drv prepare $d
  drv gen-table --out $d/input.csv --rows $ROWS
  arrow a01-csv-parquet csv_arrow_source $d/input.csv parquet_arrow_sink $d/t.parquet sink_comp=COMPRESSION_SNAPPY
  arrow a01-parquet-csv parquet_arrow_source $d/t.parquet csv_arrow_sink $d/parquet.csv
  drv expect-table --file $d/parquet.csv --rows $ROWS
  # Through ORC too (the table has a timestamp column).
  if ! arrow a01-parquet-orc parquet_arrow_source $d/t.parquet orc_arrow_sink $d/t.orc; then
    tz_known && return 0
    return 1
  fi
  arrow a01-orc-csv orc_arrow_source $d/t.orc csv_arrow_sink $d/final.csv
  drv expect-table --file $d/final.csv --rows $ROWS
}

sc_a02_json_roundtrip() {
  local d=/data/a02
  drv prepare $d
  drv gen-table --format json --out $d/input.jsonl --rows $ROWS
  arrow a02-json-parquet json_arrow_source $d/input.jsonl parquet_arrow_sink $d/t.parquet sink_comp=COMPRESSION_ZSTD
  arrow a02-parquet-csv parquet_arrow_source $d/t.parquet csv_arrow_sink $d/parquet.csv
  drv expect-table --json --file $d/parquet.csv --rows $ROWS
  # No timestamp column here, so ORC works in the plugin image (see a01).
  arrow a02-parquet-orc parquet_arrow_source $d/t.parquet orc_arrow_sink $d/t.orc
  arrow a02-orc-csv orc_arrow_source $d/t.orc csv_arrow_sink $d/final.csv
  drv expect-table --json --file $d/final.csv --rows $ROWS
}

sc_a03_compression() {
  local d=/data/a03 c
  drv prepare $d
  drv gen-table --out $d/in.csv.gz --rows $ROWS
  drv gen-table --out $d/in.csv.zst --rows $ROWS
  # CSV in: gzip by extension (AUTO), zstd explicitly. CSV out: zstd by
  # extension, gzip and bz2 explicitly.
  arrow a03-gz-zst csv_arrow_source $d/in.csv.gz csv_arrow_sink $d/out.csv.zst
  drv expect-table --file $d/out.csv.zst --rows $ROWS
  arrow a03-zst-gz csv_arrow_source $d/in.csv.zst csv_arrow_sink $d/out.csv.gz \
    src_comp=COMPRESSION_ZSTD sink_comp=COMPRESSION_GZIP
  drv expect-table --file $d/out.csv.gz --rows $ROWS
  arrow a03-gz-bz2 csv_arrow_source $d/in.csv.gz csv_arrow_sink $d/out.csv.bz2 sink_comp=COMPRESSION_BZ2
  arrow a03-bz2-csv csv_arrow_source $d/out.csv.bz2 csv_arrow_sink $d/out-bz2.csv
  drv expect-table --file $d/out-bz2.csv --rows $ROWS
  for c in UNCOMPRESSED SNAPPY GZIP ZSTD BROTLI LZ4; do
    arrow "a03-parquet-$c" csv_arrow_source $d/in.csv.gz parquet_arrow_sink "$d/t-$c.parquet" \
      "sink_comp=COMPRESSION_$c"
    arrow "a03-parquet-$c-csv" parquet_arrow_source "$d/t-$c.parquet" csv_arrow_sink "$d/parquet-$c.csv"
    drv expect-table --file "$d/parquet-$c.csv" --rows $ROWS
  done
  # ORC from the JSON table (no timestamps, see a01).
  drv gen-table --format json --out $d/in.jsonl --rows $ROWS
  for c in UNCOMPRESSED SNAPPY ZSTD LZ4 GZIP; do
    arrow "a03-orc-$c" json_arrow_source $d/in.jsonl orc_arrow_sink "$d/t-$c.orc" \
      "sink_extra={\"write_options\":{\"compression\":\"COMPRESSION_$c\"}}"
    arrow "a03-orc-$c-csv" orc_arrow_source "$d/t-$c.orc" csv_arrow_sink "$d/orc-$c.csv"
    drv expect-table --json --file "$d/orc-$c.csv" --rows $ROWS
  done
}

sc_a04_parquet_dataset() {
  local d=/data/a04
  drv prepare $d
  drv gen-table --out $d/input.csv --rows $ROWS
  # One payload (table) into a hive-partitioned dataset, read back.
  arrow a04-dataset csv_arrow_source $d/input.csv parquet_arrow_sink $d/ds \
    'sink_extra={"write_opts":{"partition_columns":["flag"]}}'
  arrow a04-dataset-read parquet_arrow_source $d/ds csv_arrow_sink $d/ds.csv
  drv expect-table --file $d/ds.csv --rows $ROWS --drop flag --sort
  # Several payloads (record batches) into one dataset.
  drv arrow-flow --name a04-dataset-batches --out /data/flows/a04-dataset-batches.json \
    --source csv_arrow_source --source-path $d/input.csv \
    --source-extra '{"output_type":"OUTPUT_TYPE_RECORD_BATCH","read_options":{"block_size":16384}}' \
    --sink parquet_arrow_sink --sink-path $d/ds2 \
    --sink-extra '{"write_opts":{"partition_columns":["flag"]}}'
  if ! run_job /data/flows/a04-dataset-batches.json 0; then
    if [[ "$LAST_ERRORS" == *"existing_data_behavior is to error"* ]]; then
      known "parquet_arrow_sink write_opts (hive dataset): every payload after the first fails" \
        "(existing_data_behavior=kError); the sink only logs it and the job exits 0 with" \
        "the first batch only (stages/parquet_arrow_sink/parquet_arrow_sink.cc:471)"
      return 0
    fi
    return 1
  fi
  arrow a04-dataset2-read parquet_arrow_source $d/ds2 csv_arrow_sink $d/ds2.csv
  drv expect-table --file $d/ds2.csv --rows $ROWS --drop flag --sort
}

# Several payloads into one file. parquet_arrow_sink keeps one writer open
# across payloads and must keep every row. The ORC and CSV sinks still open
# their output per payload, so only the last batch survives; reported as a
# known issue.
sc_a05_multi_payload_files() {
  local d=/data/a05 sink ext rc=0
  drv prepare $d
  drv gen-table --format json --out $d/input.jsonl --rows $ROWS
  for sink in parquet orc csv; do
    ext=$sink
    arrow "a05-batches-$sink" json_arrow_source $d/input.jsonl "${sink}_arrow_sink" "$d/batches.$ext" \
      'src_extra={"output_type":"OUTPUT_TYPE_RECORD_BATCH","read_options":{"block_size":16384}}' \
      || { rc=1; continue; }
    if [[ $sink != csv ]]; then
      arrow "a05-batches-$sink-csv" "${sink}_arrow_source" "$d/batches.$ext" csv_arrow_sink "$d/batches-$sink.csv" \
        || { rc=1; continue; }
    else
      drv cat --out "$d/batches-$sink.csv" "$d/batches.$ext"
    fi
    if ! drv expect-table --json --file "$d/batches-$sink.csv" --rows $ROWS; then
      if [[ $sink == parquet ]]; then
        rc=1
      else
        known "${sink}_arrow_sink: with several payloads per run (OUTPUT_TYPE_RECORD_BATCH) the file is" \
          "reopened per payload and only the last batch is kept"
      fi
    fi
  done
  return $rc
}

S3=(--endpoint seaweedfs:8333 --bucket fpe2e)

sc_a06_s3_roundtrip() {
  local d=/data/a06 b=s3://fpe2e/a06
  drv prepare $d
  drv s3 mb "${S3[@]}"
  drv gen-table --out $d/input.csv --rows $ROWS
  drv gen-table --format json --out $d/input.jsonl --rows $ROWS
  drv gen-table --out $d/input.csv.gz --rows $ROWS
  drv s3 put "${S3[@]}" --key a06/input.csv --local $d/input.csv
  drv s3 put "${S3[@]}" --key a06/input.jsonl --local $d/input.jsonl
  drv s3 put "${S3[@]}" --key a06/input.csv.gz --local $d/input.csv.gz
  arrow a06-csv-parquet csv_arrow_source $b/input.csv parquet_arrow_sink $b/t.parquet sink_comp=COMPRESSION_ZSTD
  arrow a06-parquet-csv parquet_arrow_source $b/t.parquet csv_arrow_sink $b/final.csv.gz sink_comp=COMPRESSION_GZIP
  drv s3 get "${S3[@]}" --key a06/final.csv.gz --local $d/final.csv.gz
  drv expect-table --file $d/final.csv.gz --rows $ROWS
  # JSON -> Parquet -> ORC -> CSV, all on S3 (no timestamps: see a01).
  arrow a06-json-parquet json_arrow_source $b/input.jsonl parquet_arrow_sink $b/j.parquet
  arrow a06-jparquet-orc parquet_arrow_source $b/j.parquet orc_arrow_sink $b/j.orc
  arrow a06-jorc-csv orc_arrow_source $b/j.orc csv_arrow_sink $b/json.csv
  drv s3 get "${S3[@]}" --key a06/json.csv --local $d/json.csv
  drv expect-table --json --file $d/json.csv --rows $ROWS
  # Mixed: compressed CSV on S3 -> local Parquet, local -> S3 dataset.
  arrow a06-csvgz-local csv_arrow_source $b/input.csv.gz parquet_arrow_sink $d/local.parquet
  arrow a06-local-csv parquet_arrow_source $d/local.parquet csv_arrow_sink $d/local.csv
  drv expect-table --file $d/local.csv --rows $ROWS
  arrow a06-dataset csv_arrow_source $d/input.csv parquet_arrow_sink $b/ds \
    'sink_extra={"write_opts":{"partition_columns":["flag"]}}'
  arrow a06-dataset-read parquet_arrow_source $b/ds csv_arrow_sink $d/ds.csv
  drv expect-table --file $d/ds.csv --rows $ROWS --drop flag --sort
}

# alltypes_hop <base> <src fmt:dir> <sink fmt:dir>: one chain per Arrow type
# in one job flow. If the job fails (a stage threw for one type), every type
# is re-run on its own so one unsupported type cannot hide the others. An
# exit code above 128 (a signal: crash) fails the scenario.
alltypes_hop() {
  local base=$1 src=$2 sink=$3 name names code n crashed=0
  name="${SCEN%%_*}-${src%%:*}-${sink%%:*}-${sink##*:}"
  names=$(drv alltypes-flow --base "$base" --src "$src" --sink "$sink" --out "/data/flows/$name.json")
  rt_launch "/data/flows/$name.json"
  code=$(rt_wait 120)
  rt_save
  say "hop $src -> $sink: exit $code"
  [[ "$code" == 0 ]] && return 0
  for n in $names; do
    drv alltypes-flow --base "$base" --src "$src" --sink "$sink" --names "$n" \
      --out "/data/flows/$name-$n.json" >/dev/null
    rt_launch "/data/flows/$name-$n.json"
    code=$(rt_wait 60)
    if [[ "$code" == timeout || "$code" -gt 128 ]]; then
      say "CRASH/HANG: $src -> $sink, type $n: exit $code"
      docker logs "$RT" 2>&1 | tail -n 5
      crashed=1
    elif [[ "$code" != 0 ]]; then
      say "type $n: $src -> $sink exit $code: $(docker logs "$RT" 2>&1 | grep -m1 -E 'error\]' | cut -c1-200)"
    fi
    rt_save
  done
  return $crashed
}

alltypes_scenario() {
  local base=$1 out
  drv alltypes-gen --base "$base"
  alltypes_hop "$base" parquet:in parquet:pq
  alltypes_hop "$base" parquet:in orc:orc
  alltypes_hop "$base" orc:orc parquet:orc_pq
  alltypes_hop "$base" parquet:in csv:csv
  alltypes_hop "$base" csv:csv parquet:csv_pq
  out=$(drv alltypes-check --base "$base" --report "/data/${SCEN%%_*}-matrix.json" \
    parquet=pq orc=orc_pq csv=csv_pq) || { echo "$out"; return 1; }
  echo "$out"
  echo "$out" >"$E2E_LOG_DIR/${SCEN}.matrix.txt"
  local corrupt
  corrupt=$(echo "$out" | sed -n 's/.*silently changed values (DIFFERS): //p')
  if [[ -n "$corrupt" && "$corrupt" != none ]]; then
    known "values silently changed by a format round trip (see the matrix): $corrupt"
  fi
  corrupt=$(echo "$out" | sed -n 's/.*after a logged sink error (EMPTY): //p')
  if [[ -n "$corrupt" && "$corrupt" != none ]]; then
    known "csv_arrow_sink failed on these types after writing the header, logged it and exited 0," \
      "leaving a CSV without rows: $corrupt"
  fi
  if echo "$out" | grep -q "^timestamp_us .*no output"; then
    known "orc_arrow_source cannot read back timestamps outside the nanosecond range (1677..2262); the 9999-12-31 edge value makes the whole file unreadable"
  fi
}

# Every Arrow type (one Parquet file per type, generated with pyarrow)
# through Parquet, ORC and CSV, local files.
sc_a07_alltypes_local() {
  drv prepare /data/a07
  alltypes_scenario /data/a07
}

# The same on SeaweedFS S3.
sc_a08_alltypes_s3() {
  drv s3 mb "${S3[@]}"
  alltypes_scenario s3://fpe2e/a08
}

# ---------------------------------------------------------------------------
# Kafka scenarios (suite "kafka")
# ---------------------------------------------------------------------------
kt() {
  local tool=$1
  shift
  dc exec -T kafka "/opt/kafka/bin/$tool" "$@"
}

kafka_ready() {
  local _
  for _ in $(seq 1 90); do
    if kt kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  say "Kafka not ready after 90 s"
  return 1
}

kafka_topic() {
  kt kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$1" >/dev/null 2>&1 || true
  local _
  for _ in $(seq 1 20); do
    kt kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$1" \
      --partitions "$2" --replication-factor 1 >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  say "cannot create topic $1"
  return 1
}

kafka_produce() { # <topic> <prefix> <start> <count>
  drv print-records --prefix "$2" --start "$3" --count "$4" |
    kt kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$1" >/dev/null
}

kafka_consume() { # <topic> <count> <out file in /data>
  kt kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$1" --from-beginning \
    --property print.partition=true --max-messages "$2" --timeout-ms 15000 2>/dev/null |
    dc exec -T driver python3 /e2e/driver/driver.py save-stdin "$3"
}

sc_k1_kafka_to_kafka() {
  drv prepare /data/k1
  kafka_topic e2e-k1-in 3
  kafka_topic e2e-k1-out 3
  kafka_produce e2e-k1-in k1 0 1000
  rt_start $F/k1_kafka_to_kafka.yaml
  kafka_consume e2e-k1-out 1000 /data/k1/out.txt
  drv expect-kafka --file /data/k1/out.txt --expect k1:0:1000 --unordered --min-partitions 2
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_k2_nats_to_kafka_partition() {
  drv prepare /data/k2
  kafka_topic e2e-k2 3
  rt_start $F/k2_nats_to_kafka.yaml
  drv nats-pub --subject e2e.k2 --prefix k2 --count 1000
  kafka_consume e2e-k2 1000 /data/k2/out.txt
  drv expect-kafka --file /data/k2/out.txt --expect k2:0:1000 --partition 2
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_k3_kafka_to_redis_resume() {
  drv redis-cmd DEL e2e:k3 >/dev/null
  kafka_topic e2e-k3 1
  kafka_produce e2e-k3 k3a 0 1000
  rt_start $F/k3_kafka_to_redis.yaml
  drv expect-redis-stream --stream e2e:k3 --expect k3a:0:1000
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
  rt_save
  # Produced while no consumer runs; the group resumes from its committed
  # offset when the runtime comes back.
  kafka_produce e2e-k3 k3b 0 500
  rt_start $F/k3_kafka_to_redis.yaml
  drv expect-redis-stream --stream e2e:k3 --expect k3a:0:1000 k3b:0:500 --allow-duplicates
  local replayed
  replayed=$(drv redis-cmd XLEN e2e:k3)
  replayed=$((replayed - 1500))
  say "RESUME: after a graceful stop and restart, $replayed already-delivered records were replayed"
  echo "k3 consumer group resume: 500 new records all delivered, $replayed replayed" >>"$E2E_LOG_DIR/outage.txt"
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

sc_k4_kafka_restart() {
  drv redis-cmd DEL e2e:k4 >/dev/null
  kafka_topic e2e-k4 1
  rt_start $F/k4_kafka_restart.yaml
  drv nats-pub --subject e2e.k4 --prefix k4a --count 500
  drv expect-redis-stream --stream e2e:k4 --expect k4a:0:500 --timeout 60
  dc stop kafka >/dev/null 2>&1
  drv nats-pub --subject e2e.k4 --prefix k4b --count 500
  sleep 2
  dc start kafka >/dev/null 2>&1
  kafka_ready
  drv nats-pub --subject e2e.k4 --prefix k4c --count 500
  drv expect-redis-stream --stream e2e:k4 --expect k4a:0:500 k4c:0:500 --ignore-prefix k4b \
    --allow-duplicates --timeout 90
  local b total
  b=$(drv redis-cmd XRANGE e2e:k4 - + | grep -o "k4b-[0-9]*" | sort -u | wc -l)
  total=$(drv redis-cmd XLEN e2e:k4)
  say "OUTAGE: 500 records sent to kafka_sink while the broker was down, $b delivered; stream holds $total entries for 1500 sent"
  echo "k4 kafka outage: sent 500 during outage, received $b unique; total entries $total of 1500 sent" >>"$E2E_LOG_DIR/outage.txt"
  if [[ "$(docker inspect -f '{{.State.Running}}' "$RT")" != true ]]; then
    say "runtime died during the broker restart"
    return 1
  fi
  term_and_expect 0 $((E2E_DRAIN_TIMEOUT_MS / 1000))
}

# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
CORE=(s01_tcp_to_nats_sigterm s02_nats_to_redis_stream s03_jetstream_to_redis_pubsub
  s04_redis_stream_to_jetstream s05_redis_pubsub_to_http s05b_http_error_fails_flow
  s06_udp_to_tcp s07_job_file_to_nats s08_job_sigterm_143 s09_nats_restart
  s10_redis_restart s11_readonly_uid s12_nats_to_udp s13_unix_sockets s14_stream_files
  s15_job_files s16_job_letterbox s17_image_inference s18_arrow_over_nats
  s19_redis_stream_to_file)
ARROW=(a01_local_roundtrip a02_json_roundtrip a03_compression a04_parquet_dataset
  a05_multi_payload_files a06_s3_roundtrip a07_alltypes_local a08_alltypes_s3)
KAFKA=(k1_kafka_to_kafka k2_nats_to_kafka_partition k3_kafka_to_redis_resume k4_kafka_restart)

RESULTS=()
FAILED=0

cleanup_scenario() {
  rt_save
  local c
  for c in $(docker ps -aq --filter "name=fpe2e-rt-$SCEN-"); do
    docker logs "$c" >"$E2E_LOG_DIR/$(docker inspect -f '{{.Name}}' "$c" | tr -d /).log" 2>&1 || true
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  dc exec -T driver sh -c "for f in /data/${SCEN%%_*}/*.pid; do [ -f \"\$f\" ] && kill \$(cat \"\$f\") 2>/dev/null; done; true" \
    >/dev/null 2>&1 || true
}

run_scenario() {
  SCEN=$1
  RT_N=0
  local log="$E2E_LOG_DIR/$SCEN.log" t0 t1 rc status
  t0=$(now_ms)
  # set -e inside the subshell: the first failing command fails the scenario.
  (
    set -eo pipefail
    "sc_$SCEN"
  ) >"$log" 2>&1
  rc=$?
  cleanup_scenario >>"$log" 2>&1
  t1=$(now_ms)
  if ((rc != 0)); then
    status=FAIL
    FAILED=1
  elif [[ -s "$E2E_LOG_DIR/$SCEN.known" ]]; then
    status=KNOWN
  else
    status=PASS
  fi
  local line
  line=$(awk -v s="$status" -v n="$SCEN" -v ms="$((t1 - t0))" 'BEGIN { printf "%-6s %-34s %6.1fs", s, n, ms / 1000 }')
  RESULTS+=("$line")
  echo "$line"
  if [[ $status == FAIL ]]; then
    # One short reason per failed scenario, published by CI as an annotation
    # (job logs need a signed-in user; annotations are public): the driver's
    # own messages plus the runtime's errors, without the per-stage info noise.
    {
      grep -vE "\] \[info\] " "$log" | tail -n 40
      cat "$E2E_LOG_DIR"/fpe2e-rt-"$SCEN"-*.log 2>/dev/null |
        grep -E "\[(error|critical|warning)\]" | sort -u | head -n 20
    } >"$E2E_LOG_DIR/$SCEN.failure" || true
    echo "----- $SCEN: driver/run log -----"
    tail -n 80 "$log"
    local f
    for f in "$E2E_LOG_DIR"/fpe2e-rt-"$SCEN"-*.log; do
      [[ -f "$f" ]] || continue
      echo "----- $SCEN: runtime log $(basename "$f") -----"
      tail -n 60 "$f"
    done
    echo "----- end $SCEN -----"
  elif [[ $status == KNOWN ]]; then
    sed 's/^/       known issue: /' "$E2E_LOG_DIR/$SCEN.known"
  fi
}

teardown() {
  if [[ "${E2E_KEEP:-0}" != 1 ]]; then
    dc --profile runtime down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}

main() {
  local t0 t1 s
  t0=$(now_ms)
  if [[ "${E2E_SKIP_BUILD:-0}" != 1 ]]; then
    say "building $E2E_IMAGE (FLOW_PIPE_TAG=$FLOW_PIPE_TAG)"
    if ! dc --profile runtime build runtime >"$E2E_LOG_DIR/build.log" 2>&1; then
      tail -n 80 "$E2E_LOG_DIR/build.log"
      echo "FAIL   image build"
      exit 1
    fi
  fi
  trap teardown EXIT
  dc --profile runtime down -v --remove-orphans >/dev/null 2>&1 || true
  if ! dc build driver >"$E2E_LOG_DIR/driver-build.log" 2>&1; then
    tail -n 40 "$E2E_LOG_DIR/driver-build.log"
    echo "FAIL   driver image build"
    exit 1
  fi
  # CI runners have little disk: the plugin image's build cache alone can
  # leave SeaweedFS read-only and generated files empty. E2E_PRUNE=1 drops
  # the build cache once both images exist.
  if [[ "${E2E_PRUNE:-0}" == 1 ]]; then
    docker builder prune -af >/dev/null 2>&1 || true
  fi
  say "disk: $(df -h --output=avail,pcent / | tail -n 1 | tr -s ' ')"
  say "starting services (suites: $E2E_SUITES)"
  local svcs=(nats redis driver)
  [[ " $E2E_SUITES " == *" arrow "* ]] && svcs+=(seaweedfs)
  [[ " $E2E_SUITES " == *" kafka "* ]] && svcs+=(kafka)
  if ! dc up -d --wait "${svcs[@]}" >"$E2E_LOG_DIR/up.log" 2>&1; then
    cat "$E2E_LOG_DIR/up.log"
    echo "FAIL   services did not start"
    exit 1
  fi
  [[ " $E2E_SUITES " == *" kafka "* ]] && { kafka_ready || exit 1; }
  dc exec -T driver sh -c 'mkdir -p /data/flows && chmod 777 /data /data/flows'
  say "logs: $E2E_LOG_DIR"

  local list=()
  [[ " $E2E_SUITES " == *" core "* ]] && list+=("${CORE[@]}")
  [[ " $E2E_SUITES " == *" arrow "* ]] && list+=("${ARROW[@]}")
  [[ " $E2E_SUITES " == *" kafka "* ]] && list+=("${KAFKA[@]}")
  for s in "${list[@]}"; do
    [[ "$s" =~ $E2E_ONLY ]] || continue
    run_scenario "$s"
  done

  t1=$(now_ms)
  echo
  echo "==== e2e summary ($(((t1 - t0) / 1000)) s) ===="
  printf '%s\n' "${RESULTS[@]}"
  if [[ -f "$E2E_LOG_DIR/outage.txt" ]]; then
    echo "---- outage / resume observations ----"
    cat "$E2E_LOG_DIR/outage.txt"
  fi
  if ((FAILED)); then
    echo "e2e: FAILED (logs in $E2E_LOG_DIR)"
    exit 1
  fi
  echo "e2e: all scenarios passed"
}

main "$@"
