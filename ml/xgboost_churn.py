# xgboost_churn.py
# Season-ticket churn model with an honest, leakage-free evaluation.
#
#   Features : behaviour in games 1-20 only (attendance rate, recent trend, spend, crowding, ticket, zone, recency)
#   Label    : the fan did not attend any of games 24-30  (future behaviour, never a function of the features)
#   Split    : stratified 75/25 by fan; hyper-parameters chosen by 5-fold CV grid search on the training fans only
#   Report   : held-out AUC / precision / recall, compared with a one-feature baseline (attendance rate)
#   Output   : churn_scores + churn_shap_values for every active fan (scored on their latest 20-game window),
#              and the measured metrics in model_metrics (read by the Streamlit app) and ml/metrics/churn.json
#
# Run: ml/venv/bin/python ml/xgboost_churn.py

import json
import logging
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb
from clickhouse_driver import Client
from sklearn.metrics import precision_score, recall_score, roc_auc_score
from sklearn.model_selection import GridSearchCV, StratifiedKFold, train_test_split

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)
clickhouse = Client(host="localhost", port=9000, database="stadiumdb")

FEATURE_GAMES = 20          # features come from this many games ...
LABEL_GAMES = (24, 30)      # ... and the label from these later games (3-game gap, like a renewal window)
FEATURES = ["attendance_rate", "last5_rate", "trend", "spend_per_game", "txns_per_game",
            "avg_section_density", "season_ticket", "group_ticket", "upper_deck", "games_since_last_visit"]


def q(sql, params=None):
    rows, cols = clickhouse.execute(sql, params or {}, with_column_types=True)
    return pd.DataFrame(rows, columns=[c[0] for c in cols])


def create_tables():
    clickhouse.execute("""CREATE TABLE IF NOT EXISTS churn_scores (fan_id UInt32, churn_probability Float32,
        risk_level String, games_attended UInt32, avg_spend Float32, section_zone String, scored_at DateTime64(6))
        ENGINE = MergeTree ORDER BY fan_id""")
    clickhouse.execute("""CREATE TABLE IF NOT EXISTS churn_shap_values (fan_id UInt32, feature_name String,
        shap_value Float32, scored_at DateTime64(6)) ENGINE = MergeTree ORDER BY (fan_id, feature_name)""")
    clickhouse.execute("""CREATE TABLE IF NOT EXISTS model_metrics (model String, metric String, value Float64,
        detail String, evaluated_at DateTime) ENGINE = MergeTree ORDER BY (model, metric, evaluated_at)""")


def build_features(first_game, last_game):
    """Per-fan behaviour over games [first_game, last_game]; ratios, so windows of equal length are comparable."""
    n = last_game - first_game + 1
    params = {"g0": first_game, "g1": last_game, "l5": last_game - 4}
    scans = q("""
        WITH g AS (SELECT game_id, start_time FROM games WHERE game_id BETWEEN %(g0)s AND %(g1)s)
        SELECT s.fan_id AS fan_id,
               uniqExact(g.game_id) AS games_attended,
               uniqExactIf(g.game_id, g.game_id >= %(l5)s) AS last5,
               uniqExactIf(g.game_id, g.game_id < %(g0)s + 5) AS first5,
               max(g.game_id) AS last_game_seen,
               any(s.ticket_type) AS ticket_type,
               any(s.section_assigned) AS section
        FROM gate_scans s
        INNER JOIN g ON toDate(s.timestamp) = toDate(g.start_time)
        WHERE s.entry_status = 'valid'
        GROUP BY s.fan_id""", params)
    spend = q("""
        WITH g AS (SELECT game_id, start_time FROM games WHERE game_id BETWEEN %(g0)s AND %(g1)s)
        SELECT p.fan_id AS fan_id, sum(p.price * p.quantity) AS spend, count() AS txns
        FROM pos_transactions p
        INNER JOIN g ON toDate(p.timestamp) = toDate(g.start_time)
        GROUP BY p.fan_id""", params)
    density = q("""
        WITH g AS (SELECT game_id, start_time FROM games WHERE game_id BETWEEN %(g0)s AND %(g1)s)
        SELECT o.section AS section, avg(o.density_pct) AS avg_section_density
        FROM section_occupancy o
        INNER JOIN g ON toDate(o.timestamp) = toDate(g.start_time)
        GROUP BY o.section""", params)
    df = scans.merge(spend, on="fan_id", how="left").merge(density, on="section", how="left").fillna(0)
    df["attendance_rate"] = df.games_attended / n
    df["last5_rate"] = df.last5 / 5
    df["trend"] = df.last5_rate - df.first5 / 5
    df["spend_per_game"] = df.spend / df.games_attended
    df["txns_per_game"] = df.txns / df.games_attended
    df["season_ticket"] = (df.ticket_type == "season").astype(int)
    df["group_ticket"] = (df.ticket_type == "group").astype(int)
    df["upper_deck"] = (df.section > 120).astype(int)
    df["games_since_last_visit"] = last_game - df.last_game_seen
    df["section_zone"] = np.where(df.upper_deck == 1, "upper_deck", "lower_bowl")
    return df


def build_training_set():
    df = build_features(1, FEATURE_GAMES)
    later = q("""
        SELECT DISTINCT s.fan_id AS fan_id FROM gate_scans s
        INNER JOIN (SELECT game_id, start_time FROM games WHERE game_id BETWEEN %(a)s AND %(b)s) g
          ON toDate(s.timestamp) = toDate(g.start_time)
        WHERE s.entry_status = 'valid'""", {"a": LABEL_GAMES[0], "b": LABEL_GAMES[1]})
    df["churned"] = (~df.fan_id.isin(later.fan_id)).astype(int)
    logger.info(f"training fans: {len(df)}, churn rate {df.churned.mean():.1%}")
    return df


def train_and_evaluate(df):
    X, y = df[FEATURES].astype(float), df.churned
    X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.25, random_state=42, stratify=y)
    grid = GridSearchCV(
        xgb.XGBClassifier(eval_metric="auc", random_state=42, n_jobs=2),
        {"max_depth": [3, 4, 5], "learning_rate": [0.03, 0.1], "n_estimators": [150, 400], "min_child_weight": [1, 5]},
        scoring="roc_auc", cv=StratifiedKFold(5, shuffle=True, random_state=42), n_jobs=1)
    grid.fit(X_tr, y_tr)
    model = grid.best_estimator_
    p = model.predict_proba(X_te)[:, 1]
    pred = (p >= 0.5).astype(int)
    metrics = {
        "auc": roc_auc_score(y_te, p),
        "precision": precision_score(y_te, pred, zero_division=0),
        "recall": recall_score(y_te, pred, zero_division=0),
        "cv_auc": grid.best_score_,
        "baseline_auc": roc_auc_score(y_te, -X_te.attendance_rate),   # "fans who come less churn more"
        "n_train": len(X_tr), "n_test": len(X_te), "churn_rate": float(y.mean()),
        "best_params": grid.best_params_,
    }
    logger.info("held-out AUC %.3f (baseline %.3f), precision %.3f, recall %.3f, 5-fold CV AUC %.3f, params %s",
                metrics["auc"], metrics["baseline_auc"], metrics["precision"], metrics["recall"],
                metrics["cv_auc"], metrics["best_params"])
    # refit on all labelled fans for scoring
    final = xgb.XGBClassifier(eval_metric="auc", random_state=42, n_jobs=2, **grid.best_params_).fit(X, y)
    return final, metrics


def risk_level(prob):
    return "high" if prob >= 0.7 else ("medium" if prob >= 0.4 else "low")


def score_current_fans(model):
    last = q("SELECT max(game_id) AS g FROM games").g.iloc[0]
    df = build_features(last - FEATURE_GAMES + 1, last)   # same-length window ending at the latest game
    X = df[FEATURES].astype(float)
    probs = model.predict_proba(X)[:, 1]
    contribs = model.get_booster().predict(xgb.DMatrix(X), pred_contribs=True)[:, :-1]  # exact TreeSHAP
    now = datetime.now()
    clickhouse.execute("TRUNCATE TABLE churn_scores")
    clickhouse.execute("TRUNCATE TABLE churn_shap_values")
    clickhouse.execute("INSERT INTO churn_scores VALUES", [
        {"fan_id": int(r.fan_id), "churn_probability": float(pr), "risk_level": risk_level(pr),
         "games_attended": int(r.games_attended), "avg_spend": float(r.spend_per_game),
         "section_zone": r.section_zone, "scored_at": now}
        for r, pr in zip(df.itertuples(), probs)])
    clickhouse.execute("INSERT INTO churn_shap_values VALUES", [
        {"fan_id": int(fid), "feature_name": f, "shap_value": float(v), "scored_at": now}
        for fid, row in zip(df.fan_id, contribs) for f, v in zip(FEATURES, row)])
    counts = pd.Series([risk_level(p) for p in probs]).value_counts().to_dict()
    logger.info(f"scored {len(df)} fans (games {last - FEATURE_GAMES + 1}-{last}): {counts}")


def save_metrics(m):
    now = datetime.now().replace(microsecond=0)
    detail = json.dumps({k: m[k] for k in ("n_train", "n_test", "churn_rate", "best_params")})
    clickhouse.execute("ALTER TABLE model_metrics DELETE WHERE model = 'xgboost_churn'")
    clickhouse.execute("INSERT INTO model_metrics VALUES", [
        {"model": "xgboost_churn", "metric": k, "value": float(m[k]), "detail": detail, "evaluated_at": now}
        for k in ("auc", "precision", "recall", "cv_auc", "baseline_auc")])
    out = Path(__file__).parent / "metrics"
    out.mkdir(exist_ok=True)
    (out / "churn.json").write_text(json.dumps({**m, "evaluated_at": now.isoformat()}, indent=2, default=float))


def main():
    create_tables()
    df = build_training_set()
    model, metrics = train_and_evaluate(df)
    save_metrics(metrics)
    score_current_fans(model)


if __name__ == "__main__":
    main()
