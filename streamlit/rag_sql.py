"""Text-to-SQL for the StadiumPulse RAG chat: keyword fast path, local LLM slow path, sqlglot guard.

Shared by streamlit/app.py and the accuracy benchmark in eval/rag/, so the benchmark measures exactly
what the app runs.
"""
import os
import re

import sqlglot

KNOWN_SCHEMA = {
    'gold_stand_hour': ['stand_id', 'hour_bucket', 'total_revenue', 'total_units_sold', 'unique_fans', 'avg_transaction_value', 'top_item', 'dbt_updated_at'],
    'gold_section_hour': ['section', 'hour_bucket', 'avg_density_pct', 'peak_density_pct', 'min_density_pct', 'avg_fan_count', 'peak_fan_count', 'dominant_density', 'high_density_count', 'dbt_updated_at'],
    'churn_scores': ['fan_id', 'churn_probability', 'risk_level', 'games_attended', 'avg_spend', 'section_zone', 'scored_at'],
    'churn_shap_values': ['fan_id', 'feature_name', 'shap_value', 'scored_at'],
    'pos_transactions': ['event_id', 'fan_id', 'section', 'stand_id', 'item', 'quantity', 'price', 'payment_method', 'timestamp', 'processing_time', 'is_duplicate', 'is_late_arrival'],
    'gate_scans': ['event_id', 'fan_id', 'gate', 'section_assigned', 'ticket_type', 'entry_status', 'timestamp', 'processing_time', 'is_duplicate', 'is_late_arrival'],
    'weather_events': ['event_id', 'temperature_f', 'humidity_pct', 'condition', 'wind_mph', 'timestamp', 'processing_time', 'is_duplicate', 'is_late_arrival'],
    'prophet_forecasts': ['stand_id', 'predicted_units', 'lower_bound', 'upper_bound', 'forecast_time', 'created_at'],
}

def validate_sql(sql):
    sql_upper = sql.strip().upper()
    if not sql_upper.startswith('SELECT'):
        return False, "Only SELECT queries allowed. Injection attempt blocked."
    try:
        parsed = sqlglot.parse_one(sql, dialect='clickhouse')
        tables = [t.name.lower() for t in parsed.find_all(sqlglot.exp.Table)]
        for table in tables:
            if table and table not in KNOWN_SCHEMA:
                return False, f"Unknown table '{table}'. Hallucination blocked."
        columns = [c.name.lower() for c in parsed.find_all(sqlglot.exp.Column) if c.name]
        aliases = {a.alias.lower() for a in parsed.find_all(sqlglot.exp.Alias) if a.alias}
        all_known = set()
        for cols in KNOWN_SCHEMA.values():
            all_known.update([c.lower() for c in cols])
        sql_functions = {'count', 'sum', 'avg', 'max', 'min', 'round', 'distinct',
                        'now', 'todate', 'todatetime', 'tostartofahour', 'datediff', 'topk', 'abs'}
        for col in columns:
            if col not in all_known and col not in sql_functions and col not in aliases:
                return False, f"Unknown column '{col}'. Hallucination blocked."
        return True, None
    except Exception as e:
        return False, f"SQL parse error: {e}"

KEYWORD_PAIRS = {
    "which stand has highest sales": "SELECT stand_id, round(sum(total_revenue), 2) as total_revenue FROM stadiumdb.gold_stand_hour GROUP BY stand_id ORDER BY total_revenue DESC LIMIT 1",
    "top selling stand": "SELECT stand_id, round(sum(total_revenue), 2) as total_revenue FROM stadiumdb.gold_stand_hour GROUP BY stand_id ORDER BY total_revenue DESC LIMIT 1",
    "most crowded section": "SELECT section, round(avg(avg_density_pct), 1) as avg_density FROM stadiumdb.gold_section_hour GROUP BY section ORDER BY avg_density DESC LIMIT 5",
    "which section is most crowded": "SELECT section, round(avg(avg_density_pct), 1) as avg_density FROM stadiumdb.gold_section_hour GROUP BY section ORDER BY avg_density DESC LIMIT 5",
    "high risk fans": "SELECT fan_id, round(churn_probability * 100, 1) as churn_pct, section_zone FROM stadiumdb.churn_scores WHERE risk_level = 'high' ORDER BY churn_probability DESC LIMIT 10",
    "fans likely to churn": "SELECT fan_id, round(churn_probability * 100, 1) as churn_pct, section_zone FROM stadiumdb.churn_scores WHERE risk_level = 'high' ORDER BY churn_probability DESC LIMIT 10",
    "churn risk": "SELECT risk_level, count(*) as count FROM stadiumdb.churn_scores GROUP BY risk_level ORDER BY count DESC",
    "total revenue": "SELECT round(sum(total_revenue), 2) as total_revenue FROM stadiumdb.gold_stand_hour",
    "best selling item": "SELECT item, sum(quantity) as total_units FROM stadiumdb.pos_transactions GROUP BY item ORDER BY total_units DESC LIMIT 5",
    "most popular item": "SELECT item, sum(quantity) as total_units FROM stadiumdb.pos_transactions GROUP BY item ORDER BY total_units DESC LIMIT 5",
    "busiest gate": "SELECT gate, count(*) as entries FROM stadiumdb.gate_scans WHERE entry_status = 'valid' GROUP BY gate ORDER BY entries DESC LIMIT 1",
    "how many fans": "SELECT count(DISTINCT fan_id) as unique_fans FROM stadiumdb.gate_scans",
    "total fans": "SELECT count(DISTINCT fan_id) as unique_fans FROM stadiumdb.gate_scans",
    "season ticket holders": "SELECT count(DISTINCT fan_id) as season_holders FROM stadiumdb.gate_scans WHERE ticket_type = 'season'",
    "current weather": "SELECT condition, temperature_f, humidity_pct, wind_mph FROM stadiumdb.weather_events ORDER BY timestamp DESC LIMIT 1",
    "stand forecast": "SELECT stand_id, round(predicted_units, 0) as predicted_units, forecast_time FROM stadiumdb.prophet_forecasts ORDER BY forecast_time DESC LIMIT 5",
    "stockout prediction": "SELECT stand_id, round(predicted_units, 0) as predicted_units, forecast_time FROM stadiumdb.prophet_forecasts ORDER BY forecast_time DESC LIMIT 5",
}

_STOP = {"which", "what", "is", "the", "a", "an", "has", "have", "are", "of", "me", "show", "list", "our",
         "there", "do", "does", "tell", "please", "get", "give", "find", "in", "right", "now", "currently"}


def _content(text):
    return {w for w in re.findall(r"[a-z0-9]+", text.lower()) if w not in _STOP}


def keyword_match(question):
    """Fast path: answer from a verified query only when the question asks exactly that (same content words).
    The old substring match sent "total revenue for each stand" to the single-total query."""
    q = _content(question)
    for keyword, sql in KEYWORD_PAIRS.items():
        if _content(keyword) == q:
            return sql
    return None


SCHEMA_CONTEXT = """You write ClickHouse SQL for a stadium analytics warehouse. Data is a simulated 30-game season
plus tonight's live game.

Tables (write the full name, including stadiumdb.):
- stadiumdb.gold_stand_hour: one row per concession stand per hour. stand_id ('A1','B2','C1','D3','E2'), hour_bucket DateTime,
  total_revenue, total_units_sold, unique_fans, avg_transaction_value, top_item
- stadiumdb.gold_section_hour: one row per seating section per hour. section (101-148), hour_bucket, avg_density_pct,
  peak_density_pct, min_density_pct, avg_fan_count, peak_fan_count, high_density_count
- stadiumdb.pos_transactions: one row per concession purchase. fan_id, section, stand_id, item ('beer','hot dog','nachos',
  'soda','pretzel'), quantity, price (unit price), payment_method ('card','cash','app'), timestamp
- stadiumdb.gate_scans: one row per ticket scan. fan_id, gate ('Gate A','Gate B','Gate C','Gate D'), section_assigned,
  ticket_type ('season','single','group'), entry_status ('valid','invalid'), timestamp
- stadiumdb.weather_events: one row per weather reading. temperature_f, humidity_pct, condition ('clear','cloudy','rainy','windy'),
  wind_mph, timestamp
- stadiumdb.churn_scores: one row per fan. fan_id, churn_probability (0-1), risk_level ('high','medium','low'), games_attended,
  avg_spend, section_zone ('lower_bowl','upper_deck')
- stadiumdb.prophet_forecasts: next-game demand forecast, one row per stand per 10-minute bucket. stand_id, predicted_units,
  lower_bound, upper_bound, forecast_time

Rules:
- Revenue or transaction value from pos_transactions is price * quantity. Units sold is sum(quantity).
- Use only the tables and columns above. A single total needs no GROUP BY. "Top N" means ORDER BY ... DESC LIMIT N.
- "X by Y" or "for each Y": GROUP BY only Y; do not add other grouping columns.
- Attendance, attended, entered, scans -> gate_scans. Bought, purchases, sales of items -> pos_transactions.
- Churn risk level is churn_scores.risk_level; a fan's spend is churn_scores.avg_spend (no join needed).
- Peak, highest, most -> ORDER BY that measure DESC (for forecasts: predicted_units).
- Answer with one SELECT statement only, no explanation."""

# Retrieval of the verified pairs as few-shot examples was tried and dropped: with only 17 pairs the nearest
# example is usually a different question, and Mistral copied it (dev accuracy fell 38.5% -> 30.8%).
FEWSHOT_K = 0


def retrieve_examples(question, k=FEWSHOT_K):
    """RAG step: the k verified question -> SQL pairs most similar to the question (word overlap)."""
    q = _content(question)
    scored = sorted(KEYWORD_PAIRS.items(), key=lambda kv: -len(q & _content(kv[0])) / (len(q | _content(kv[0])) or 1))
    return scored[:k]


def extract_sql(text):
    """Pull the SQL statement out of a model reply that may contain prose or a code fence."""
    m = re.search(r"```(?:sql)?\s*(.*?)```", text, re.S | re.I)
    if m:
        text = m.group(1)
    m = re.search(r"\b(SELECT|WITH)\b.*", text, re.S | re.I)
    sql = m.group(0) if m else text
    sql = re.split(r";|\n\s*\n", sql)[0]           # stop at ';' or a blank line (prose usually follows)
    return sql.strip()


def _chat(messages):
    import ollama
    # Explicit client timeout: without it the chat spinner hangs forever if the model is slow to load.
    # keep_alive / num_ctx keep the model's memory footprint small on an 8 GB laptop.
    r = ollama.Client(timeout=120).chat(
        model=os.environ.get('SP_LLM_MODEL', 'mistral'), keep_alive='90s',
        options={'temperature': 0, 'num_ctx': 2048, 'num_predict': 300, 'seed': 7}, messages=messages)
    return r['message']['content']


SQL_REPAIR_RETRIES = 2


def generate_sql(question, check=None):
    """Slow path: retrieve similar verified examples, ask the local LLM, extract the SQL, and repair it.
    check(sql) -> error string or None (e.g. run the query); sqlglot validation always runs first."""
    examples = "\n\n".join(f"Question: {q}\nSQL: {sql}" for q, sql in retrieve_examples(question)) if FEWSHOT_K else ""
    prefix = f"Verified examples:\n{examples}\n\n" if examples else ""
    messages = [{'role': 'system', 'content': SCHEMA_CONTEXT},
                {'role': 'user', 'content': f"{prefix}Question: {question}\nSQL:"}]
    sql = extract_sql(_chat(messages))
    for _ in range(SQL_REPAIR_RETRIES):
        ok, err = validate_sql(sql)
        if ok and check is not None:
            err = check(sql)
            ok = err is None
        if ok:
            break
        messages += [{'role': 'assistant', 'content': sql},
                     {'role': 'user', 'content': f"That query failed: {str(err)[:300]}\nWrite a corrected query for the same question: {question}\nSQL:"}]
        sql = extract_sql(_chat(messages))
    return sql
