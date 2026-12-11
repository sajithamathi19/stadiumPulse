"""Execution-accuracy benchmark for the StadiumPulse RAG chat (the exact pipeline in streamlit/rag_sql.py).

    streamlit/venv/bin/python eval/rag/run_eval.py --split test     # dev | test | all
Pause the live feed first (./demo.sh stop the simulator/consumer) so answers do not change mid-run.

Per question: fast path (keyword match) or slow path (local LLM) -> sqlglot guard -> execute -> compare with
the reference query's result.
Correct when, for every reference column, the prediction has a column with the same values (extra columns
are fine); rows compared as a multiset, or in order when the reference uses ORDER BY ... LIMIT;
numbers equal within 0.5% relative or 0.01 absolute. A blocked or failing query counts as wrong.
"""
import argparse
import datetime as dt
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "streamlit"))
sys.path.insert(0, str(HERE))
from clickhouse_driver import Client  # noqa: E402
import rag_sql  # noqa: E402
from questions import DEV, QUESTIONS, TEST  # noqa: E402

ch = Client(host="localhost", port=9000, database="stadiumdb")  # same as the app


def norm(v):
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    return v


def same(a, b):
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
        return abs(a - b) <= max(0.01, 0.005 * abs(a))
    return str(norm(a)) == str(norm(b))


def column_matches(gold_col, pred_col, ordered):
    if len(gold_col) != len(pred_col):
        return False
    if not ordered:
        key = lambda v: (str(type(norm(v)) is str), norm(v) if not isinstance(v, (int, float)) else float(v))
        gold_col, pred_col = sorted(gold_col, key=key), sorted(pred_col, key=key)
    return all(same(g, p) for g, p in zip(gold_col, pred_col))


def results_match(gold_rows, pred_rows, ordered):
    if len(gold_rows) != len(pred_rows):
        return False
    if not gold_rows:
        return True
    g_cols, p_cols = list(zip(*gold_rows)), list(zip(*pred_rows))
    return all(any(column_matches(g, p, ordered) for p in p_cols) for g in g_cols)


def run_check(sql):
    try:
        ch.execute(sql)
        return None
    except Exception as e:
        return str(e).split("\n")[0]


def run(cases, label):
    out = HERE / "results" / f"{label}_{rag_sql.os.environ.get('SP_LLM_MODEL', 'mistral')}.jsonl"
    out.parent.mkdir(exist_ok=True)
    correct, recs = 0, []
    for qid, question, gold in cases:
        t0 = time.time()
        sql = rag_sql.keyword_match(question)
        path = "fast" if sql else "slow"
        rec = {"id": qid, "question": question, "path": path, "gold": gold}
        try:
            if sql is None:
                sql = rag_sql.generate_sql(question, check=lambda s: run_check(s))
                ok, err = rag_sql.validate_sql(sql)
                if not ok:
                    raise ValueError(f"blocked by sqlglot: {err}")
            rec["sql"] = sql
            pred = ch.execute(sql)
            gold_rows = ch.execute(gold)
            rec["correct"] = results_match(gold_rows, pred, ordered="ORDER BY" in gold.upper() and "LIMIT" in gold.upper())
            rec["pred_preview"] = str(pred[:3])[:200]
        except Exception as e:
            rec.update(correct=False, error=str(e).split("\n")[0][:200], sql=sql)
        rec["seconds"] = round(time.time() - t0, 2)
        correct += rec["correct"]
        recs.append(rec)
        print(f"{'✓' if rec['correct'] else '✗'} [{path}] {qid:2d} {question[:60]:60s} {rec['seconds']:5.1f}s"
              + (f"  {rec.get('error', '')[:70]}" if not rec["correct"] else ""))
    out.write_text("\n".join(json.dumps(r, default=str) for r in recs) + "\n")
    acc = 100 * correct / len(cases)
    fast = [r for r in recs if r["path"] == "fast"]
    print(f"\n{label}: {correct}/{len(cases)} = {acc:.1f}%   (fast path {sum(r['correct'] for r in fast)}/{len(fast)}, "
          f"slow path {sum(r['correct'] for r in recs if r['path'] == 'slow')}/{len(recs) - len(fast)})  -> {out.name}")
    return acc, correct, len(cases)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--split", default="dev", choices=["dev", "test", "all"])
    ap.add_argument("--save-metric", action="store_true", help="write the test accuracy to stadiumdb.model_metrics")
    a = ap.parse_args()
    cases = {"dev": DEV, "test": TEST, "all": QUESTIONS}[a.split]
    acc, c, n = run(cases, a.split)
    if a.save_metric and a.split == "test":
        now = dt.datetime.now().replace(microsecond=0)
        ch.execute("ALTER TABLE stadiumdb.model_metrics DELETE WHERE model = 'rag_sql'")
        ch.execute("INSERT INTO stadiumdb.model_metrics VALUES", [
            {"model": "rag_sql", "metric": "execution_accuracy", "value": acc,
             "detail": json.dumps({"correct": c, "n": n, "split": "test",
                                   "llm": rag_sql.os.environ.get("SP_LLM_MODEL", "mistral")}), "evaluated_at": now}])
