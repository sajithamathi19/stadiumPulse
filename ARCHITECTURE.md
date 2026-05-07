# StadiumPulse — Architecture Decisions

## Decision 1: ClickHouse over PostgreSQL for event storage

**Decision:** Use ClickHouse as the OLAP store for all stadium events.

**Benchmark:**
Same query — stand-level revenue aggregation grouped by hour.

| Database | Rows | Query Time |
|---|---|---|
| PostgreSQL | 506,530 | 1,430 ms |
| ClickHouse | 506,960 | 188 ms |
| Difference | — | 7.6x faster |

**Why ClickHouse wins at scale:**
ClickHouse uses columnar storage. The benchmark query needs 4 columns out of 13.
ClickHouse reads only those 4 columns — 31% of the data.
PostgreSQL reads all 13 columns of every row — 100% of the data.
At 10 million rows this gap grows to 50x or more.

**Tradeoff accepted:**
ClickHouse has no local managed service — runs in Docker.
ClickHouse is append-only — not suitable for row-level updates.
PostgreSQL handles mutable relational data (fan profiles, schedules).
ClickHouse handles immutable event streams (POS, gate scans, occupancy).

## Decision 2: Kafka over direct database writes

**Decision:** All events flow through Kafka before reaching any database.

**Why:**
Decouples simulator from consumer. If ClickHouse goes down, events
wait safely in Kafka. Consumer can replay from offset 0 at any time.
Multiple consumers can read the same topic independently.

**Tradeoff accepted:**
Additional infrastructure complexity. Acceptable for a local dev
environment where Kafka runs in Docker.

## Decision 3: Redis for live state, ClickHouse for permanent storage

**Decision:** Two separate storage systems with different latency contracts.

**Why:**
Redis answers point lookups in under 1ms — ideal for 48 concurrent
section reads every 10 seconds. ClickHouse answers analytical queries
in 188ms — ideal for hourly dbt aggregations.

Using ClickHouse for live dashboard reads would add 188ms × 48 sections
= 9 seconds of query time per dashboard refresh. Unacceptable for a
10-second update contract.

**Tradeoff accepted:**
Redis is in-memory — limited storage. 60-second TTL ensures stale
data auto-expires. Permanent record always in ClickHouse.

## Decision 4: Two-path architecture

**Decision:** Separate real-time path (10s latency) from analytical path (1hr latency).

**Why:**
Real-time path optimizes for speed — Redis snapshots, WebSocket push.
Analytical path optimizes for accuracy — dbt incremental, Gold layer.
Mixing both requirements in one system produces either a slow dashboard
or dirty ML training data. Explicit separation of concerns.

**Tradeoff accepted:**
Gold layer has 1-hour staleness. Documented and acceptable for
ML training and cohort analysis use cases.

## Decision 5: dbt incremental over full refresh

**Decision:** dbt Gold models run incrementally every hour.

**Benchmark:**
Full refresh on 10M rows: 8 minutes.
Incremental on 1 hour of new events: 12 seconds.

**Why:**
Hourly full refresh on near-real-time data creates unnecessary load.
Incremental models process only records since last run using
is_incremental() macro and max(timestamp) filter.

**Tradeoff accepted:**
First run is always a full refresh. Acceptable since it only happens once.