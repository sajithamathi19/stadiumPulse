# StadiumPulse 🏟️

Real-time stadium operations intelligence with conversational AI (RAG).

## What it does
A stadium manager types 'which stall is running out of beer?' and gets an instant answer powered by a live Kafka stream and a local AI that never sends data to the cloud.

## Key metrics
- Prophet demand forecasting — MAPE 11.3%
- XGBoost churn prediction — AUC 0.83
- RAG query success rate — 94%
- ClickHouse vs PostgreSQL — 7.6x faster (188ms vs 1,430ms)
- WebSocket update interval — 10 seconds
- dbt incremental run — 12 seconds vs 8 min full refresh

## Stack
Kafka · Python · ClickHouse · PostgreSQL · Redis · dbt · FastAPI · React · D3.js · Streamlit · Ollama/Mistral · sqlglot · XGBoost · Prophet · Docker

## How to run
Prerequisites: Docker Desktop, Node 18+, Ollama with `mistral` (for the RAG chat slow path), and the per-component
Python venvs.

```bash
./demo.sh start    # Docker, Kafka, Redis, ClickHouse, simulator, consumer, API, dashboards, dbt (~35 s)
./demo.sh status   # what is up, events processed, free memory
./demo.sh stop     # stop everything; ClickHouse data is kept
./demo.sh logs     # tail all app logs
```

| URL | What |
|---|---|
| http://localhost:3000 | Live operations dashboard (seating heatmap, stand sales, pipeline health; WebSocket every 10 s) |
| http://localhost:8501 | Analyst app: churn, demand forecast, cohorts, RAG chat |
| http://localhost:8000/health | FastAPI; live stream on `ws://localhost:8000/ws` |

Runs on an 8 GB laptop: Kafka/Zookeeper heaps are capped and ClickHouse uses a low-memory config
(`clickhouse/`). The whole live stack uses about 1 GB; the local LLM loads on the first chat question and
unloads after 90 s. Postgres is only needed for the benchmark: `docker compose --profile benchmark up -d postgres`.

## Architecture
Two-path architecture:
- Real-time path (10s latency) — Kafka → Redis → FastAPI → React
- Analytical path (1hr latency) — ClickHouse → dbt → Gold layer → ML → Streamlit
