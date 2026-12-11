#!/usr/bin/env bash
# ClickHouse vs PostgreSQL on identical data: stand-level revenue per hour (the dashboard's gold query shape).
# Server-side timings (ClickHouse system.query_log, Postgres EXPLAIN ANALYZE), warm cache, median of N runs.
# Usage: docker compose --profile benchmark up -d postgres && bench/ch_vs_pg.sh [runs]
set -euo pipefail
RUNS="${1:-9}"
CH() { curl -sf "localhost:8123/" --data-binary "$1"; }
PG() { docker exec -i stadiumPulse_postgres psql -U stadium -d stadiumdb -Atq "$@"; }

echo "1. snapshot: copy pos_transactions into a fixed table (the simulator keeps writing to the live one)"
CH "DROP TABLE IF EXISTS stadiumdb.bench_pos"
CH "CREATE TABLE stadiumdb.bench_pos ENGINE = MergeTree ORDER BY (timestamp, fan_id) AS
    SELECT event_id, timestamp, fan_id, section, stand_id, item, quantity, price, payment_method
    FROM stadiumdb.pos_transactions"
ROWS=$(CH "SELECT count() FROM stadiumdb.bench_pos")
echo "   rows: $ROWS"

echo "2. load the identical rows into Postgres"
PG -c "DROP TABLE IF EXISTS bench_pos; CREATE TABLE bench_pos (event_id text, timestamp timestamp, fan_id int,
        section int, stand_id text, item text, quantity int, price real, payment_method text);"
CH "SELECT * FROM stadiumdb.bench_pos FORMAT CSV" | PG -c "COPY bench_pos FROM STDIN WITH (FORMAT csv)"
PG -c "ANALYZE bench_pos"
echo "   rows: $(PG -c 'SELECT count(*) FROM bench_pos')"

Q_CH="SELECT stand_id, toStartOfHour(timestamp) AS hour, sum(price * quantity) AS revenue, sum(quantity) AS units, uniqExact(fan_id) AS fans FROM stadiumdb.bench_pos GROUP BY stand_id, hour ORDER BY stand_id, hour FORMAT Null"
Q_PG="SELECT stand_id, date_trunc('hour', timestamp) AS hour, sum(price * quantity) AS revenue, sum(quantity) AS units, count(DISTINCT fan_id) AS fans FROM bench_pos GROUP BY stand_id, hour ORDER BY stand_id, hour"

echo "3. results must match before timing means anything"
A=$(CH "SELECT count(), round(sum(revenue)), sum(units), sum(fans) FROM (${Q_CH% FORMAT Null}) FORMAT TSV")
B=$(PG -F $'\t' -c "SELECT count(*), round(sum(revenue)), sum(units), sum(fans) FROM ($Q_PG) t")
echo "   ClickHouse: $A"; echo "   Postgres:   $B"

echo "4. timing ($RUNS runs each, 2 warm-up runs discarded)"
for i in 1 2; do CH "$Q_CH" >/dev/null; PG -c "$Q_PG" >/dev/null; done
CH "SYSTEM FLUSH LOGS" >/dev/null 2>&1 || true
TAG="bench_$(date +%s)"
for i in $(seq 1 "$RUNS"); do CH "$Q_CH SETTINGS log_comment='$TAG'" >/dev/null; done
CH "SYSTEM FLUSH LOGS" >/dev/null
CH_MS=$(CH "SELECT round(quantileExact(0.5)(query_duration_ms)) FROM system.query_log WHERE log_comment='$TAG' AND type='QueryFinish'")
PG_TIMES=$(for i in $(seq 1 "$RUNS"); do PG -c "EXPLAIN (ANALYZE, FORMAT JSON) $Q_PG" | python3 -c "import json,sys; d=json.load(sys.stdin)[0]; print(d['Planning Time']+d['Execution Time'])"; done)
PG_MS=$(printf "%s\n" $PG_TIMES | sort -n | awk '{a[NR]=$1} END{printf "%.0f", a[int((NR+1)/2)]}')
echo
echo "RESULT  rows=$ROWS  ClickHouse median=${CH_MS} ms  Postgres median=${PG_MS} ms  speedup=$(python3 -c "print(f'{$PG_MS/max($CH_MS,1):.1f}x')")"
