# RAG chat text-to-SQL benchmark

Measures the exact pipeline the Streamlit chat runs (`streamlit/rag_sql.py`): keyword fast path, local
Mistral 7B slow path (Ollama), sqlglot guard, and a self-repair loop.

- `questions.py`: 40 analyst questions, each with a hand-written reference query. `id % 3 == 0` is **dev**
  (13 questions, used to improve the prompt); the rest is **test** (27 questions, reported only).
- `run_eval.py`: runs a split, executes the generated SQL, and compares it with the reference result.
  The prediction is correct when every reference column appears among its columns. Rows are compared as a
  multiset, or in order for ORDER BY ... LIMIT. Numbers match within 0.5% relative or 0.01 absolute.
  A blocked or failing query counts as wrong.
- `results/`: per-question SQL, outcome and latency for every run listed below.

| Version | Change (decided on dev only) | Dev | Test |
|---|---|---|---|
| v0 original | Substring keyword matcher, short schema prompt | 38.5% | **63.0%** |
| v1 | + full schema with values, retrieval few-shot, SQL extraction, repair loop | 30.8% | - |
| v2 | few-shot removed (Mistral copied the nearest, different question); repair restates the question | 69.2% | - |
| v3 | + rules: group only by what is asked, attendance → gate_scans, peak → ORDER BY measure DESC | 84.6% | **74.1%** |

The test set was run twice: once for the original, once for v3. Nothing was changed after seeing test
results. The remaining test errors: "how many transactions" answered with SUM(quantity) (2), listing instead
of counting (1), a missing aggregate (1), an invented column (1), unsupported QUALIFY syntax (1), and using the
hourly `top_item` column to rank items (1).

The keyword fast path now fires only when the question asks exactly the stored question. The old substring
match answered "total revenue for each stand" with the single-total query.

## Reproduce
```bash
./demo.sh stop && docker compose up -d clickhouse      # static data, and memory for the LLM (8 GB Mac)
streamlit/venv/bin/python eval/rag/run_eval.py --split dev
streamlit/venv/bin/python eval/rag/run_eval.py --split test --save-metric
```
On an 8 GB Mac, close Chrome first: Mistral (~5 GB) plus Docker otherwise runs out of memory.
