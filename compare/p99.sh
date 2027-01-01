#!/usr/bin/env bash
# Tail latency of a fixed page on one machine: nginx, net-io alone, and
# serve-net, each with 2 and with 4 workers, under the same closed-loop load
# from wrk (2 threads), interleaved, each count and target once per repeat.
# Prints Markdown.
#
#   bash compare/p99.sh [seconds] [repeats] [connection counts...]
set -uo pipefail
cd "$(dirname "$0")" || exit 2
SECS="${1:-10}"
REPEATS="${2:-3}"
shift 2 || true
COUNTS=("${@:-16 64 256}")
read -r -a COUNTS <<< "${COUNTS[*]}"
BIN="$PWD/target/release/serve-net-compare"
[ -x "$BIN" ] || { echo "build first: cargo build --release"; exit 2; }
ulimit -n 65536 || ulimit -n "$(ulimit -Hn)"

ALL=()
cleanup() {
  for p in "${ALL[@]}"; do kill "$p" 2>/dev/null; done
  wait 2>/dev/null
}
trap cleanup EXIT

wait_port() {
  for _ in $(seq 1 200); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

declare -A PORT PIDS
start_nginx() { # name port workers
  local dir="/tmp/p99/$1"
  mkdir -p "$dir"
  cat > "$dir/nginx.conf" <<CONF
worker_processes $3;
daemon off;
pid $dir/nginx.pid;
error_log $dir/error.log warn;
events { worker_connections 4096; }
http {
    access_log off;
    client_body_temp_path $dir/body;
    proxy_temp_path $dir/proxy;
    fastcgi_temp_path $dir/fastcgi;
    uwsgi_temp_path $dir/uwsgi;
    scgi_temp_path $dir/scgi;
    keepalive_requests 1000000;
    keepalive_timeout 300s;
    server {
        listen 127.0.0.1:$2 backlog=4096;
        default_type text/plain;
        location / { return 200 "hello world"; }
    }
}
CONF
  nginx -p "$dir" -e "$dir/error.log" -c "$dir/nginx.conf" & PIDS[$1]=$!
  ALL+=("${PIDS[$1]}")
  PORT[$1]=$2
}
start_bin() { # name port stack workers
  "$BIN" server "$3" "127.0.0.1:$2" "$4" > "/tmp/p99/$1.log" 2>&1 & PIDS[$1]=$!
  ALL+=("${PIDS[$1]}")
  PORT[$1]=$2
}

mkdir -p /tmp/p99
start_nginx nginx-2 8101 2
start_nginx nginx-4 8102 4
start_bin net-io-2 8103 net-io 2
start_bin net-io-4 8104 net-io 4
start_bin serve-net-2 8105 serve-net 2
start_bin serve-net-4 8106 serve-net 4
TARGETS=()
for t in nginx-2 nginx-4 net-io-2 net-io-4 serve-net-2 serve-net-4; do
  if wait_port "${PORT[$t]}"; then TARGETS+=("$t"); else echo "$t did not start"; cat "/tmp/p99/$t.log" 2>/dev/null; fi
done
sleep 1

echo "Linux, $(nproc) CPUs, $(uname -r); ${SECS} s per row after a 2 s warm-up, ${REPEATS} repeats, interleaved."
echo "wrk 2 threads; wrk and the target share the machine; the other targets sit idle."
echo
echo "| repeat | conns | target | requests/s | p50 | p90 | p99 | max | errors |"
echo "|---:|---:|---|---:|---:|---:|---:|---:|---:|"
for r in $(seq 1 "$REPEATS"); do
  for c in "${COUNTS[@]}"; do
    for t in "${TARGETS[@]}"; do
      url="http://127.0.0.1:${PORT[$t]}/"
      wrk -t2 -c"$c" -d2s "$url" > /dev/null 2>&1
      out=$(wrk -t2 -c"$c" -d"${SECS}s" --latency "$url" 2>&1)
      rps=$(echo "$out" | awk '/^Requests\/sec/ {print $2}')
      p50=$(echo "$out" | awk '$1 == "50%" {print $2}')
      p90=$(echo "$out" | awk '$1 == "90%" {print $2}')
      p99=$(echo "$out" | awk '$1 == "99%" {print $2}')
      max=$(echo "$out" | awk '$1 == "Latency" {print $4}')
      errs=$(echo "$out" | awk '/Socket errors|Non-2xx/ {printf "%s ", $0}')
      echo "| $r | $c | $t | $rps | $p50 | $p90 | $p99 | $max | ${errs:-0} |"
    done
  done
done
