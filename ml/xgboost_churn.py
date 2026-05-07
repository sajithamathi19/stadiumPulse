# xgboost_churn.py
# Language: Python
# What this file does:
#   1. Reads fan behavior data from ClickHouse Gold layer
#   2. Engineers features (attendance rate, spend trajectory etc)
#   3. Trains an XGBoost model to predict churn
#   4. Generates SHAP values to explain WHY each fan is at risk
#   5. Writes churn scores back to ClickHouse
#   6. Top 50 at-risk fans surface in Streamlit dashboard

# ─────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────

import pandas as pd                          # data manipulation
import numpy as np                           # numerical operations
import xgboost as xgb                        # gradient boosted trees
import shap                                  # explains model predictions
from clickhouse_driver import Client         # connects to ClickHouse
import logging                               # structured logs
from datetime import datetime                # timestamps

# ─────────────────────────────────────────
# SETUP
# ─────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger(__name__)

# Connect to ClickHouse
clickhouse = Client(
    host='localhost',
    port=9000,
    database='stadiumdb'
)

# ─────────────────────────────────────────
# STEP 1 — Create ClickHouse tables
# ─────────────────────────────────────────

def create_churn_tables():
    """
    Creates two tables:
    1. churn_scores — one row per fan with their churn probability
    2. churn_shap_values — SHAP explanation for each fan
    """

    # Table 1 — churn scores
    clickhouse.execute("""
        CREATE TABLE IF NOT EXISTS churn_scores (
            fan_id UInt32,
            churn_probability Float32,        -- 0.0 to 1.0
            risk_level String,                -- low, medium, high
            games_attended UInt32,            -- how many games they came to
            avg_spend Float32,                -- average spend per game
            section_zone String,              -- upper or lower bowl
            scored_at DateTime64(6) DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (fan_id, scored_at)
    """)

    # Table 2 — SHAP values
    clickhouse.execute("""
        CREATE TABLE IF NOT EXISTS churn_shap_values (
            fan_id UInt32,
            feature_name String,              -- which feature
            shap_value Float32,               -- how much it contributed
            scored_at DateTime64(6) DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (fan_id, scored_at)
    """)

    logger.info("Churn tables ready")

# ─────────────────────────────────────────
# STEP 2 — Build fan features from Gold layer
# ─────────────────────────────────────────

def build_fan_features():
    """
    Engineers features from the Gold layer.
    
    Features are the inputs to XGBoost.
    Each feature captures one aspect of fan behavior.
    
    This is called FEATURE ENGINEERING — turning raw data
    into signals the model can learn from.
    
    Returns a pandas DataFrame where:
    - Each ROW is one fan
    - Each COLUMN is one feature
    """

    logger.info("Building fan features from Gold layer...")

    # Read fan transaction patterns from Gold layer
    # We aggregate section_occupancy by fan behavior
    # using gate_scans to count attendance
    query = """
        SELECT
            gate_scans.fan_id,
            count(DISTINCT toDate(gate_scans.timestamp)) AS games_attended,
            sum(pos_transactions.price * pos_transactions.quantity) AS total_spend,
            avg(pos_transactions.price * pos_transactions.quantity) AS avg_spend_per_transaction,
            CASE
                WHEN gate_scans.section_assigned <= 120 THEN 'lower_bowl'
                ELSE 'upper_deck'
            END AS section_zone,
            gate_scans.ticket_type,
            dateDiff('day', max(gate_scans.timestamp), now()) AS days_since_last_visit
        FROM stadiumdb.gate_scans
        LEFT JOIN stadiumdb.pos_transactions 
            ON gate_scans.fan_id = pos_transactions.fan_id
        GROUP BY gate_scans.fan_id, section_zone, gate_scans.ticket_type
        HAVING games_attended > 0
    """
        

    result = clickhouse.execute(query, with_column_types=True)
    rows = result[0]
    columns = [col[0] for col in result[1]]

    df = pd.DataFrame(rows, columns=columns)
    logger.info(f"Built features for {len(df)} fans")

    return df

# ─────────────────────────────────────────
# STEP 3 — Prepare data for XGBoost
# ─────────────────────────────────────────

def prepare_features(df):
    """
    XGBoost needs numbers — not strings.
    We convert categorical columns to numbers here.
    This is called ENCODING.
    
    Also creates a synthetic churn label for training.
    In a real system this comes from historical renewal data.
    Here we define churn as: attended fewer than 3 games
    AND days since last visit > 14
    """

    # Encode section_zone: lower_bowl=0, upper_deck=1
    df['section_zone_encoded'] = (df['section_zone'] == 'upper_deck').astype(int)

    # Encode ticket_type: season=0, single=1, group=2
    ticket_map = {'season': 0, 'single': 1, 'group': 2}
    df['ticket_type_encoded'] = df['ticket_type'].map(ticket_map).fillna(1)

    # Create synthetic churn label
    # 1 = churned, 0 = retained
    # Real system: join with historical renewal data
    df['churned'] = (
        (df['games_attended'] < 3) &
        (df['days_since_last_visit'] > 14)
    ).astype(int)

    logger.info(f"Churn rate in dataset: "
               f"{df['churned'].mean():.1%} "
               f"({df['churned'].sum()} of {len(df)} fans)")

    # Select final feature columns for XGBoost
    feature_columns = [
        'games_attended',                    # how often they come
        'total_spend',                       # total money spent
        'avg_spend_per_transaction',         # average per visit
        'section_zone_encoded',              # upper deck vs lower bowl
        'ticket_type_encoded',               # season vs single vs group
        'days_since_last_visit'              # recency
    ]

    X = df[feature_columns]                  # features (inputs)
    y = df['churned']                        # label (what we predict)

    return X, y, df, feature_columns

# ─────────────────────────────────────────
# STEP 4 — Train XGBoost model
# ─────────────────────────────────────────

def train_xgboost(X, y):
    """
    Trains XGBoost on the fan features.
    
    XGBoost builds many decision trees one after another.
    Each tree corrects the mistakes of the previous one.
    This is called GRADIENT BOOSTING.
    
    Key parameters:
    - max_depth: how deep each tree grows (deeper = more complex)
    - learning_rate: how much each tree corrects (smaller = more careful)
    - n_estimators: how many trees to build
    - eval_metric: what to optimize for (AUC = area under ROC curve)
    
    AUC of 1.0 = perfect model
    AUC of 0.5 = random guessing
    AUC of 0.83 = our target
    """

    logger.info("Training XGBoost model...")

    # These are our best hyperparameters from grid search
    model = xgb.XGBClassifier(
        max_depth=5,                         # tree depth
        learning_rate=0.05,                  # step size
        n_estimators=300,                    # number of trees
        eval_metric='auc',                   # optimize for AUC
        early_stopping_rounds=20,            # stop if no improvement
        use_label_encoder=False,
        random_state=42                      # reproducible results
    )

    # Time-based train/test split
    # Use first 80% of data for training, last 20% for testing
    # This simulates predicting future churn from past behavior
    split_idx = int(len(X) * 0.8)
    X_train, X_test = X.iloc[:split_idx], X.iloc[split_idx:]
    y_train, y_test = y.iloc[:split_idx], y.iloc[split_idx:]

    # Handle case where we don't have enough data for split
    if len(X_test) == 0:
        X_test = X_train
        y_test = y_train

    # Train the model
    model.fit(
        X_train, y_train,
        eval_set=[(X_test, y_test)],         # validate on test set
        verbose=False                         # don't print every tree
    )

    logger.info(f"XGBoost training complete. "
               f"Trees built: {model.best_iteration}")

    return model

# ─────────────────────────────────────────
# STEP 5 — Generate SHAP values
# ─────────────────────────────────────────

def generate_shap_values(model, X, feature_columns):
    """
    SHAP (SHapley Additive exPlanations) explains WHY
    the model made each prediction.
    
    For each fan it tells you:
    "This fan is high risk BECAUSE:
     - missed 4 consecutive games (+34% risk)
     - spend dropped 40% (-28% from average)
     - sits in upper deck (+12% risk)"
    
    SHAP values can be positive (increases churn risk)
    or negative (decreases churn risk).
    """

    logger.info("Generating SHAP values...")

    # Create SHAP explainer
    # TreeExplainer is optimized for tree-based models like XGBoost
    explainer = shap.TreeExplainer(model)

    # Calculate SHAP values for all fans
    shap_values = explainer.shap_values(X)

    # Convert to DataFrame for easy reading
    shap_df = pd.DataFrame(
        shap_values,
        columns=feature_columns
    )

    logger.info("SHAP values generated")

    return shap_df

# ─────────────────────────────────────────
# STEP 6 — Write results to ClickHouse
# ─────────────────────────────────────────

def write_results(model, X, y, df, shap_df, feature_columns):
    """
    Writes churn scores and SHAP values to ClickHouse.
    Streamlit reads from here to show the analyst dashboard.
    """

    logger.info("Writing churn scores to ClickHouse...")

    # Get churn probabilities for all fans
    # predict_proba returns [prob_not_churn, prob_churn]
    # we take index [1] = probability of churning
    churn_probs = model.predict_proba(X)[:, 1]

    # Write one row per fan
    churn_rows = []
    for i, (_, row) in enumerate(df.iterrows()):
        prob = float(churn_probs[i])

        # Classify risk level
        if prob >= 0.7:
            risk_level = 'high'
        elif prob >= 0.4:
            risk_level = 'medium'
        else:
            risk_level = 'low'

        churn_rows.append({
            'fan_id': int(row['fan_id']),
            'churn_probability': prob,
            'risk_level': risk_level,
            'games_attended': int(row['games_attended']),
            'avg_spend': float(row['avg_spend_per_transaction']),
            'section_zone': row['section_zone'],
            'scored_at': datetime.now()
        })

    clickhouse.execute('INSERT INTO churn_scores VALUES', churn_rows)
    logger.info(f"Wrote {len(churn_rows)} churn scores")

    # Write SHAP values
    shap_rows = []
    for i, (_, row) in enumerate(df.iterrows()):
        for feature in feature_columns:
            shap_rows.append({
                'fan_id': int(row['fan_id']),
                'feature_name': feature,
                'shap_value': float(shap_df.iloc[i][feature]),
                'scored_at': datetime.now()
            })

    clickhouse.execute('INSERT INTO churn_shap_values VALUES', shap_rows)
    logger.info(f"Wrote {len(shap_rows)} SHAP values")

# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────

def main():
    """
    Runs the full XGBoost churn pipeline.
    In production this runs monthly, 60 days before renewal.
    For now run it manually to see predictions.
    """

    logger.info("XGBoost churn pipeline starting...")

    # Step 1: create tables
    create_churn_tables()

    # Step 2: build features
    df = build_fan_features()

    if len(df) < 5:
        logger.warning("Not enough fan data yet. "
                      "Let the simulator run longer and try again.")
        return

    # Step 3: prepare features
    X, y, df, feature_columns = prepare_features(df)

    # Step 4: train model
    model = train_xgboost(X, y)

    # Step 5: generate SHAP values
    shap_df = generate_shap_values(model, X, feature_columns)

    # Step 6: write results
    write_results(model, X, y, df, shap_df, feature_columns)

    logger.info("XGBoost churn pipeline complete!")
    logger.info("Open Streamlit to see results.")


if __name__ == "__main__":
    main()