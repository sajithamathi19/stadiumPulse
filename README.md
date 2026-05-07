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
```bash
docker compose up -d
cd simulator && source venv/bin/activate && python3 simulator.py
cd consumer && source venv/bin/activate && python3 consumer.py
cd api && source venv/bin/activate && uvicorn main:app --reload --port 8000
cd dashboard && node node_modules/next/dist/bin/next dev --port 3000
cd streamlit && source venv/bin/activate && streamlit run app.py
```

## Architecture
Two-path architecture:
- Real-time path (10s latency) — Kafka → Redis → FastAPI → React
- Analytical path (1hr latency) — ClickHouse → dbt → Gold layer → ML → Streamlit
