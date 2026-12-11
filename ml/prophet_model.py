# prophet_model.py
# Concession demand forecast per stand, per 10-minute bucket, with an honest held-out evaluation.
#
#   Data     : units sold per stand per 10-minute bucket, joined with game context (phase, temperature, score)
#   Split    : train on games 1-24, test on games 25-30 (later games, never seen in training)
#   Compared : seasonal naive  - same bucket of the previous game
#              Prophet v1      - time-of-night seasonality only
#              Prophet v2      - plus regressors: game phase, temperature, score differential, "losing by > 5"
#   Metric   : MAPE over every stand x bucket in the test games (buckets with 0 units are skipped)
#   Output   : measured metrics -> model_metrics + ml/metrics/prophet.json;
#              next-game forecasts per stand -> prophet_forecasts; Redis stockout alert for the next bucket
#
# Run: ml/venv/bin/python ml/prophet_model.py

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from clickhouse_driver import Client
from prophet import Prophet

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("cmdstanpy").setLevel(logging.WARNING)
logging.getLogger("prophet").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)
clickhouse = Client(host="localhost", port=9000, database="stadiumdb")

STANDS = ["A1", "B2", "C1", "D3", "E2"]
TEST_GAMES = (25, 30)
PHASES = ["pregame", "q1", "q2", "halftime", "q3", "q4"]
REGRESSORS = [f"ph_{p}" for p in PHASES[1:]] + ["temperature_f", "score_diff", "losing"]
# candidates, chosen on the validation games only; the test games are scored once with the winner
CANDIDATES = {"v2_additive": ("additive", REGRESSORS),
              "v2_multiplicative": ("multiplicative", REGRESSORS),
              "v3_multiplicative_crowd": ("multiplicative", REGRESSORS + ["in_building"])}
SLOTS = [f"slot_{m}" for m in range(-50, 170, 10)]   # one per 10-minute bucket of a game (first slot = baseline)
CANDIDATES["v4_multiplicative_slots"] = ("multiplicative", SLOTS + ["temperature_f", "score_diff", "losing", "in_building"])
CANDIDATES["v5_flat_slots"] = ("multiplicative", CANDIDATES["v4_multiplicative_slots"][1], "flat")
# log(units) turns "crowd x slot share x temperature" into a sum Prophet can fit; prev-game attendance sets the scale
CANDIDATES["v6_log_slots"] = ("additive", SLOTS + ["temperature_f", "score_diff", "losing", "log_prev_attendance"], "flat", "log")
VALID_GAMES = (19, 24)


def q(sql, params=None):
    rows, cols = clickhouse.execute(sql, params or {}, with_column_types=True)
    return pd.DataFrame(rows, columns=[c[0] for c in cols])


def create_tables():
    clickhouse.execute("""CREATE TABLE IF NOT EXISTS prophet_forecasts (stand_id String, predicted_units Float32,
        lower_bound Float32, upper_bound Float32, forecast_time DateTime64(6), created_at DateTime64(6) DEFAULT now())
        ENGINE = MergeTree ORDER BY (stand_id, forecast_time)""")
    clickhouse.execute("""CREATE TABLE IF NOT EXISTS model_metrics (model String, metric String, value Float64,
        detail String, evaluated_at DateTime) ENGINE = MergeTree ORDER BY (model, metric, evaluated_at)""")


def add_features(df):
    for p in PHASES[1:]:
        df[f"ph_{p}"] = (df.phase == p).astype(float)
    df["losing"] = (df.score_diff < -5).astype(float)
    for m in range(-50, 170, 10):
        df[f"slot_{m}"] = (df.minute == m).astype(float)
    df["score_diff"] = df.score_diff.astype(float)
    df["temperature_f"] = df.temperature_f.astype(float)
    if "in_building" in df:
        df["in_building"] = df.in_building.astype(float)
    return df


def load_history():
    sales = q("""SELECT stand_id, toStartOfTenMinutes(timestamp) AS bucket, toFloat64(sum(quantity)) AS y
                 FROM pos_transactions WHERE is_duplicate = 0 GROUP BY stand_id, bucket""")
    ctx = q("SELECT game_id, bucket, minute, phase, score_diff, temperature_f FROM game_context")
    att = q("SELECT game_id + 1 AS game_id, log(attendance) AS log_prev_attendance FROM games")
    ctx = ctx.merge(att, on="game_id", how="left")
    ctx["log_prev_attendance"] = ctx.log_prev_attendance.fillna(ctx.log_prev_attendance.median())
    # fans in the building at the start of each bucket (cumulative valid gate scans): known live, at forecast time
    scans = q("""SELECT toDate(timestamp) AS d, toStartOfTenMinutes(timestamp) AS bucket, count() AS n
                 FROM gate_scans WHERE entry_status = 'valid' GROUP BY d, bucket ORDER BY bucket""")
    scans["in_building"] = scans.groupby("d").n.cumsum() - scans.n
    ctx["d"] = ctx.bucket.dt.date
    scans["d"] = pd.to_datetime(scans.d).dt.date
    ctx = pd.merge_asof(ctx.sort_values("bucket"), scans[["bucket", "d", "in_building"]].sort_values("bucket"),
                        on="bucket", by="d", direction="backward").fillna({"in_building": 0})
    grid = ctx.merge(pd.DataFrame({"stand_id": STANDS}), how="cross")          # every stand x bucket, zeros kept
    df = grid.merge(sales, on=["stand_id", "bucket"], how="left").fillna({"y": 0.0})
    df = add_features(df).rename(columns={"bucket": "ds"}).sort_values(["stand_id", "ds"])
    logger.info(f"{len(df)} stand x 10-minute buckets over {df.game_id.nunique()} games")
    return df


class LogProphet:
    """Fits Prophet on log1p(y) and back-transforms predictions."""
    def __init__(self, model):
        self.m = model

    def predict(self, df):
        f = self.m.predict(df)
        for c in ("yhat", "yhat_lower", "yhat_upper"):
            f[c] = np.expm1(f[c])
        return f


def fit(train, regressors, mode="additive", growth="linear", target="raw"):
    if target == "log":
        return LogProphet(fit(train.assign(y=np.log1p(train.y)), regressors, mode, growth))
    m = Prophet(growth=growth, daily_seasonality=False, weekly_seasonality=False, yearly_seasonality=False,
                changepoint_prior_scale=0.05, interval_width=0.9, seasonality_mode=mode)
    # a game always starts at 19:30, so a "time of night" seasonality learns the in-game demand curve
    if not any(r.startswith("slot_") for r in regressors):   # slot regressors replace the coarse seasonality
        m.add_seasonality(name="night", period=1, fourier_order=10)
    for r in regressors:
        m.add_regressor(r)
    m.fit(train[["ds", "y"] + regressors])
    return m


def mape(y, yhat):
    mask = y > 0
    return float(np.mean(np.abs(y[mask] - yhat[mask]) / y[mask]) * 100)


def score(df, train_last, eval_games, configs):
    """MAPE of seasonal naive + each Prophet config, trained on games <= train_last, scored on eval_games."""
    rows = []
    for stand in STANDS:
        s = df[df.stand_id == stand]
        train = s[s.game_id <= train_last]
        ev = s[s.game_id.between(*eval_games)].copy()
        prev = s[["game_id", "minute", "y"]].assign(game_id=lambda d: d.game_id + 1).rename(columns={"y": "naive"})
        ev = ev.merge(prev, on=["game_id", "minute"], how="left")
        ev["v1"] = fit(train, []).predict(ev[["ds"]]).yhat.clip(lower=0).values
        for name, (mode, regs, *growth) in configs.items():
            ev[name] = fit(train, regs, mode, *growth).predict(ev[["ds"] + regs]).yhat.clip(lower=0).values
        rows.append(ev)
    t = pd.concat(rows)
    return {k: mape(t.y, t[k]) for k in ["naive", "v1", *configs]}, int((t.y > 0).sum())


def evaluate(df):
    val, _ = score(df, VALID_GAMES[0] - 1, VALID_GAMES, CANDIDATES)
    logger.info("validation MAPE (games %d-%d): %s", *VALID_GAMES, {k: round(v, 1) for k, v in val.items()})
    best = min(CANDIDATES, key=lambda k: val[k])
    logger.info(f"selected on validation: {best}")
    test, n = score(df, TEST_GAMES[0] - 1, TEST_GAMES, {best: CANDIDATES[best]})
    metrics = {"mape_naive": test["naive"], "mape_v1": test["v1"], "mape_best": test[best], "best_config": best,
               "validation": val, "n_test_buckets": n, "test_games": f"{TEST_GAMES[0]}-{TEST_GAMES[1]}"}
    logger.info("held-out TEST MAPE (games %s): seasonal naive %.1f%%, Prophet v1 %.1f%%, %s %.1f%%",
                metrics["test_games"], test["naive"], test["v1"], best, test[best])
    return metrics


def save_metrics(m):
    now = datetime.now().replace(microsecond=0)
    detail = json.dumps({k: m[k] for k in ("n_test_buckets", "test_games", "best_config")})
    clickhouse.execute("ALTER TABLE model_metrics DELETE WHERE model = 'prophet_demand'")
    clickhouse.execute("INSERT INTO model_metrics VALUES", [
        {"model": "prophet_demand", "metric": k, "value": float(m[k]), "detail": detail, "evaluated_at": now}
        for k in ("mape_naive", "mape_v1", "mape_best")])
    out = Path(__file__).parent / "metrics"
    out.mkdir(exist_ok=True)
    (out / "prophet.json").write_text(json.dumps({**m, "evaluated_at": now.isoformat()}, indent=2))


def forecast_next_game(df, best):
    """Refit v2 on all games and forecast every bucket of the next game (tied score; last game's temperature and crowd curve)."""
    games = q("SELECT game_id, start_time, temperature_f, attendance FROM games ORDER BY game_id")
    last = games.iloc[-1]
    start = pd.Timestamp(last.start_time) + pd.Timedelta(days=3.5)
    start = start.replace(hour=19, minute=30)
    template = df[(df.game_id == last.game_id) & (df.stand_id == STANDS[0])][["minute", "phase", "in_building"]]
    fut = template.assign(ds=[start + pd.Timedelta(minutes=int(mn)) for mn in template.minute],
                          score_diff=0, temperature_f=float(last.temperature_f),
                          log_prev_attendance=float(np.log(last.attendance)))
    fut = add_features(fut)
    now = datetime.now()
    clickhouse.execute("TRUNCATE TABLE prophet_forecasts")
    for stand in STANDS:
        mode, regs, *growth = CANDIDATES[best]
        fc = fit(df[df.stand_id == stand], regs, mode, *growth).predict(fut[["ds"] + regs])
        clickhouse.execute("INSERT INTO prophet_forecasts VALUES", [
            {"stand_id": stand, "predicted_units": float(max(0, r.yhat)), "lower_bound": float(max(0, r.yhat_lower)),
             "upper_bound": float(max(0, r.yhat_upper)), "forecast_time": r.ds.to_pydatetime(), "created_at": now}
            for r in fc.itertuples()])
        peak = fc.loc[fc.yhat.idxmax()]
        logger.info(f"stand {stand}: next game peak {peak.yhat:.0f} units at {peak.ds:%H:%M}")


def main():
    create_tables()
    df = load_history()
    metrics = evaluate(df)
    save_metrics(metrics)
    forecast_next_game(df, metrics["best_config"])


if __name__ == "__main__":
    main()
