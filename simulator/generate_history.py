"""Generate a 30-game season of realistic history into ClickHouse (see stadium_model.py for the rules).

    ml/venv/bin/python simulator/generate_history.py            # back up current tables, regenerate
    ml/venv/bin/python simulator/generate_history.py --restore  # put the backed-up tables back

Existing tables are MOVED to database stadiumdb_legacy (not deleted) the first time this runs.
"""
import random
import sys
from pathlib import Path

from clickhouse_driver import Client

sys.path.insert(0, str(Path(__file__).resolve().parent))
import stadium_model as sm  # noqa: E402

ch = Client(host="localhost", port=9000)
EVENT_TABLES = ["pos_transactions", "gate_scans", "section_occupancy", "weather_events", "city_events"]
DERIVED_TABLES = ["gold_stand_hour", "gold_section_hour", "churn_scores", "churn_shap_values",
                  "prophet_forecasts", "bench_pos"]


def tables_in(db):
    return {r[0] for r in ch.execute(f"SELECT name FROM system.tables WHERE database = '{db}' AND engine != 'View'")}


def backup_and_recreate():
    ch.execute("CREATE DATABASE IF NOT EXISTS stadiumdb_legacy")
    legacy = tables_in("stadiumdb_legacy")
    current = tables_in("stadiumdb")
    for t in EVENT_TABLES + DERIVED_TABLES:
        if t in current and t not in legacy:
            ddl = ch.execute(f"SHOW CREATE TABLE stadiumdb.{t}")[0][0]
            ch.execute(f"RENAME TABLE stadiumdb.{t} TO stadiumdb_legacy.{t}")
            if t in EVENT_TABLES:  # recreate empty with the identical schema; derived tables are rebuilt by dbt/ML
                ch.execute(ddl)
            print(f"  backed up {t} -> stadiumdb_legacy.{t}")
        elif t in EVENT_TABLES:
            ch.execute(f"TRUNCATE TABLE IF EXISTS stadiumdb.{t}")
    for t in ["churn_scores", "churn_shap_values", "prophet_forecasts"]:
        if t not in tables_in("stadiumdb") and t in tables_in("stadiumdb_legacy"):
            ddl = ch.execute(f"SHOW CREATE TABLE stadiumdb_legacy.{t}")[0][0].replace("stadiumdb_legacy.", "stadiumdb.")
            ch.execute(ddl)
    ch.execute("DROP TABLE IF EXISTS stadiumdb.games")
    ch.execute("""CREATE TABLE stadiumdb.games (game_id UInt16, start_time DateTime, temperature_f Float32,
                  condition String, home_win UInt8, final_score_diff Int16, attendance UInt32)
                  ENGINE = MergeTree ORDER BY game_id""")
    ch.execute("DROP TABLE IF EXISTS stadiumdb.game_context")
    ch.execute("""CREATE TABLE stadiumdb.game_context (game_id UInt16, bucket DateTime, minute Int16, phase String,
                  score_diff Int16, temperature_f Float32) ENGINE = MergeTree ORDER BY (game_id, bucket)""")


def restore():
    for t in EVENT_TABLES + DERIVED_TABLES:
        if t in tables_in("stadiumdb_legacy"):
            ch.execute(f"DROP TABLE IF EXISTS stadiumdb.{t}")
            ch.execute(f"RENAME TABLE stadiumdb_legacy.{t} TO stadiumdb.{t}")
            print(f"  restored {t}")
    for t in ["games", "game_context"]:
        ch.execute(f"DROP TABLE IF EXISTS stadiumdb.{t}")


def insert(table, rows):
    cols = list(rows[0].keys())
    for i in range(0, len(rows), 50000):
        ch.execute(f"INSERT INTO stadiumdb.{table} ({', '.join(cols)}) VALUES", rows[i:i + 50000])
    print(f"  {table}: {len(rows):,} rows")


if __name__ == "__main__":
    if "--restore" in sys.argv:
        restore()
        sys.exit(0)
    print("backing up current tables")
    backup_and_recreate()
    print("simulating season")
    buf, games_rows, ctx_rows, _fans, _results = sm.simulate(random.Random(sm.SEED))
    print("writing")
    for table, rows in buf.items():
        insert(table, rows)
    insert("games", games_rows)
    insert("game_context", ctx_rows)
