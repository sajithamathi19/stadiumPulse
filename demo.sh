#!/usr/bin/env bash
# StadiumPulse one-command demo launcher.
#   ./demo.sh start    start everything in order, wait until each piece is healthy
#   ./demo.sh status   show what is up
#   ./demo.sh stop     stop everything (data is kept)
#   ./demo.sh logs     tail all app logs
#
# Python tools run as `venv/bin/python -m ...` on purpose: the venvs were created at another path,
# so their `streamlit` / `uvicorn` / `dbt` wrapper scripts point to a location that no longer exists.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
LOGS="$ROOT/logs"; mkdir -p "$LOGS"
export NEXT_TELEMETRY_DISABLED=1

green() { printf "\033[32m%s\033[0m\n" "$*"; }
red()   { printf "\033[31m%s\033[0m\n" "$*"; }
step()  { printf "\n\033[1m▶ %s\033[0m\n" "$*"; }

wait_for() {  # wait_for <description> <seconds> <command...>
  local what="$1" secs="$2"; shift 2
  for _ in $(seq 1 "$secs"); do "$@" >/dev/null 2>&1 && { green "  ✓ $what"; return 0; }; sleep 1; done
  red "  ✗ $what did not come up in ${secs}s (see logs in $LOGS)"; return 1
}

start_bg() {  # start_bg <name> <dir> <command...>
  local name="$1" dir="$2"; shift 2
  if [ -f "$LOGS/$name.pid" ] && kill -0 "$(cat "$LOGS/$name.pid")" 2>/dev/null; then
    green "  ✓ $name already running"; return 0
  fi
  # exec: the pid file holds the real process; </dev/null + redirects fully detach it from this terminal
  (cd "$ROOT/$dir" && exec nohup "$@" > "$LOGS/$name.log" 2>&1 < /dev/null) &
  echo $! > "$LOGS/$name.pid"
  disown 2>/dev/null || true
}

kafka_ok()   { docker exec stadiumPulse_kafka kafka-topics --bootstrap-server localhost:9092 --list; }
events_ok()  { curl -sf localhost:8000/pipeline | grep -q '"events_processed":"[1-9]'; }

cmd_start() {
  # An idle local LLM holds ~5 GB; unload it (the RAG chat reloads it on the first question).
  ollama ps 2>/dev/null | awk 'NR>1{print $1}' | while read -r m; do ollama stop "$m" >/dev/null 2>&1; done
  sleep 2
  local free; free=$(memory_pressure | awk -F': ' '/free percentage/{print $2+0}')
  if [ "${free:-100}" -lt 30 ]; then
    red "Only ${free}% memory free. Quit Chrome and other heavy apps first (8 GB Mac)."; exit 1
  fi

  step "Docker"
  docker info >/dev/null 2>&1 || { open -a Docker; }
  wait_for "Docker running" 120 docker info || exit 1

  step "Infrastructure (Zookeeper, Kafka, Redis, ClickHouse)"
  (cd "$ROOT" && docker compose up -d zookeeper kafka redis clickhouse 2>&1 | grep -v "version\` is obsolete")
  wait_for "ClickHouse"  60 sh -c 'curl -s localhost:8123/ping | grep -q Ok'
  wait_for "Redis"       30 docker exec stadiumPulse_redis redis-cli ping
  wait_for "Kafka"       90 kafka_ok || exit 1

  step "Live pipeline"
  start_bg consumer  consumer  venv/bin/python -u consumer.py
  start_bg simulator simulator venv/bin/python -u simulator.py
  start_bg api       api       venv/bin/python -m uvicorn main:app --port 8000
  wait_for "API on :8000"           30 curl -sf localhost:8000/health
  wait_for "events flowing end-to-end" 60 events_ok

  step "Dashboards"
  if [ ! -f "$ROOT/dashboard/.next/BUILD_ID" ]; then
    echo "  building React dashboard (first run only)..."
    (cd "$ROOT/dashboard" && node node_modules/next/dist/bin/next build > "$LOGS/dashboard-build.log" 2>&1) || { red "  ✗ dashboard build failed (see $LOGS/dashboard-build.log)"; exit 1; }
  fi
  start_bg dashboard dashboard node node_modules/next/dist/bin/next start --port 3000
  start_bg streamlit streamlit venv/bin/python -m streamlit run app.py --server.headless true --server.port 8501
  wait_for "Live dashboard on :3000"   60 curl -sf localhost:3000
  wait_for "Analyst app on :8501"      60 curl -sf localhost:8501/_stcore/health

  step "Refresh analytics (dbt gold layer)"
  (cd "$ROOT/dbt/stadiumPulse" && ../venv311/bin/python -m dbt.cli.main run --profiles-dir .. > "$LOGS/dbt.log" 2>&1) \
    && green "  ✓ dbt: $(grep -o 'PASS=[0-9]*' "$LOGS/dbt.log" | tail -1), $(grep -o 'in 0 hours [^(]*' "$LOGS/dbt.log" | tail -1)" \
    || red "  ✗ dbt run failed (see $LOGS/dbt.log); dashboards still work"

  echo
  green "StadiumPulse is running"
  echo "  Live operations dashboard : http://localhost:3000"
  echo "  Analyst app + RAG chat    : http://localhost:8501"
  echo "  API / WebSocket           : http://localhost:8000/health   ws://localhost:8000/ws"
  echo "  Stop with: ./demo.sh stop"
}

cmd_stop() {
  for n in dashboard streamlit api simulator consumer; do
    if [ -f "$LOGS/$n.pid" ]; then kill "$(cat "$LOGS/$n.pid")" 2>/dev/null; rm -f "$LOGS/$n.pid"; fi
  done
  # fallback: the exact command lines this launcher uses (covers stale pid files)
  pkill -f "Python -u consumer.py" 2>/dev/null
  pkill -f "Python -u simulator.py" 2>/dev/null
  pkill -f "uvicorn main:app --port 8000" 2>/dev/null
  pkill -f "next start --port 3000" 2>/dev/null; pkill -f "next-server" 2>/dev/null
  pkill -f "streamlit run app.py --server.headless true --server.port 8501" 2>/dev/null
  ollama stop "${SP_LLM_MODEL:-mistral}" >/dev/null 2>&1
  (cd "$ROOT" && docker compose stop 2>&1 | grep -v "version\` is obsolete")
  green "stopped (ClickHouse data kept)"
}

cmd_status() {
  for n in consumer simulator api dashboard streamlit; do
    if [ -f "$LOGS/$n.pid" ] && kill -0 "$(cat "$LOGS/$n.pid")" 2>/dev/null; then green "  ✓ $n"; else red "  ✗ $n"; fi
  done
  docker ps --filter name=stadiumPulse --format '  {{.Names}}  {{.Status}}' 2>/dev/null
  curl -s localhost:8000/pipeline 2>/dev/null && echo
  memory_pressure | grep "free percentage"
}

case "${1:-start}" in
  start)  cmd_start ;;
  stop)   cmd_stop ;;
  status) cmd_status ;;
  logs)   tail -f "$LOGS"/{consumer,simulator,api,dashboard,streamlit}.log ;;
  *) echo "usage: $0 start|stop|status|logs"; exit 1 ;;
esac
