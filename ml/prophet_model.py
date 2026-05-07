# prophet_forecast.py
# Language: Python
# What this file does:
#   1. Reads historical sales data from ClickHouse Gold layer
#   2. Trains a Prophet model for each concession stand
#   3. Predicts demand for the next 10 minutes
#   4. Writes predictions back to ClickHouse
#   5. Sets a Redis alert if stockout is predicted

# ─────────────────────────────────────────
# IMPORTS — what each library does
# ─────────────────────────────────────────

import pandas as pd                          # data manipulation — rows and columns
from prophet import Prophet                  # Facebook's time series forecasting model
from clickhouse_driver import Client         # connects to ClickHouse database
import redis                                 # connects to Redis for alerts
import json                                  # converts Python dicts to JSON strings
import logging                               # prints structured logs
from datetime import datetime, timedelta     # date and time calculations

# ─────────────────────────────────────────
# SETUP — logging and connections
# ─────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger(__name__)

# Connect to ClickHouse
# This is the same connection your consumer uses
clickhouse = Client(
    host='localhost',
    port=9000,
    database='stadiumdb'
)

# Connect to Redis
# This is where we write stockout alerts
# The React dashboard reads these alerts
redis_client = redis.Redis(
    host='localhost',
    port=6379,
    decode_responses=True                    # returns strings not bytes
)

# These are your 5 concession stands
STANDS = ["A1", "B2", "C1", "D3", "E2"]

# ─────────────────────────────────────────
# STEP 1 — Read historical data from Gold layer
# ─────────────────────────────────────────

def get_stand_history(stand_id):
    """
    Reads hourly sales history for one stand from the Gold layer.
    Prophet needs at least 2 data points to train.
    We read the last 24 hours of data.
    
    Returns a pandas DataFrame with two columns:
    - ds: the timestamp (Prophet always expects this column name)
    - y:  the value to forecast (Prophet always expects this column name)
    """
    
    logger.info(f"Reading history for stand {stand_id}")
    
    # Query the Gold table we built with dbt
    # gold_stand_hour has one row per stand per hour
    query = """
        SELECT 
            hour_bucket AS ds,
            total_units_sold AS y
        FROM stadiumdb.gold_stand_hour
        WHERE stand_id = %(stand_id)s
        ORDER BY hour_bucket ASC
    """
    
    # Execute query and get results
    result = clickhouse.execute(
        query,
        {'stand_id': stand_id},
        with_column_types=True               # returns column names too
    )
    
    rows = result[0]                         # actual data rows
    columns = [col[0] for col in result[1]] # column names
    
    # Convert to pandas DataFrame
    # DataFrame is like an Excel spreadsheet in Python
    df = pd.DataFrame(rows, columns=columns)
    
    logger.info(f"Stand {stand_id}: got {len(df)} hours of history")
    
    return df

# ─────────────────────────────────────────
# STEP 2 — Train Prophet and make forecast
# ─────────────────────────────────────────

def forecast_stand(stand_id, df):
    """
    Trains a Prophet model on historical data and forecasts
    the next 10 minutes of demand for this stand.
    
    Prophet works like this:
    - You give it historical data (ds=timestamp, y=value)
    - It learns the patterns (halftime spike, quarter patterns)
    - It predicts future values with confidence intervals
    
    Returns the forecasted units for the next 10 minutes.
    """
    
    # Need at least 2 rows to train
    if len(df) < 2:
        logger.warning(f"Stand {stand_id}: not enough data to forecast")
        return None
    
    logger.info(f"Training Prophet for stand {stand_id}...")
    
    # Create Prophet model
    # daily_seasonality=False because a game is not a full day
    # weekly_seasonality=False because we care about within-game patterns
    model = Prophet(
        daily_seasonality=False,
        weekly_seasonality=False,
        yearly_seasonality=False,
        changepoint_prior_scale=0.1,         # how flexible the trend line is
        interval_width=0.95                  # 95% confidence interval
    )
    
    # Train the model on historical data
    # fit() = "learn the patterns from this data"
    model.fit(df)
    
    # Create a future DataFrame for the next 10 minutes
    # make_future_dataframe adds future timestamps to predict
    future = model.make_future_dataframe(
        periods=1,                           # 1 period ahead
        freq='10min'                         # each period = 10 minutes
    )
    
    # Generate the forecast
    # predict() = "what do you think will happen in the future?"
    forecast = model.predict(future)
    
    # Get the last row — that's our 10-minute-ahead prediction
    next_prediction = forecast.iloc[-1]
    
    predicted_units = max(0, round(next_prediction['yhat']))      # predicted value
    lower_bound = max(0, round(next_prediction['yhat_lower']))    # lower estimate
    upper_bound = max(0, round(next_prediction['yhat_upper']))    # upper estimate
    
    logger.info(f"Stand {stand_id}: predicted {predicted_units} units "
               f"(range: {lower_bound} to {upper_bound})")
    
    return {
        'stand_id': stand_id,
        'predicted_units': predicted_units,
        'lower_bound': lower_bound,
        'upper_bound': upper_bound,
        'forecast_time': datetime.now().isoformat()
    }

# ─────────────────────────────────────────
# STEP 3 — Check for stockout risk
# ─────────────────────────────────────────

def check_stockout_risk(forecast, stand_id):
    """
    Compares the forecast against simulated inventory levels.
    In a real stadium this would read from an inventory system.
    Here we simulate inventory levels in Redis.
    
    If predicted demand > 80% of current inventory → ALERT
    """
    
    if forecast is None:
        return
    
    # Read current inventory from Redis
    # In Circle 1 your consumer writes stand sales to Redis
    # We use that to estimate remaining inventory
    stand_key = f"stand:{stand_id}:live"
    stand_data = redis_client.get(stand_key)
    
    if not stand_data:
        logger.warning(f"No Redis data for stand {stand_id}")
        return
    
    stand_info = json.loads(stand_data)
    
    # Simulate inventory: assume each stand starts with 200 units
    # and subtract what's been sold so far
    # In a real system this comes from an inventory management system
    starting_inventory = 200
    total_sales = stand_info.get('total_sales', 0)
    avg_price = 8.0                          # average item price
    units_sold = total_sales / avg_price     # estimate units sold from revenue
    remaining_inventory = max(0, starting_inventory - units_sold)
    
    predicted_units = forecast['predicted_units']
    
    # STOCKOUT ALERT LOGIC
    # If we predict selling more than 80% of what's left → alert
    if remaining_inventory > 0:
        demand_ratio = predicted_units / remaining_inventory
    else:
        demand_ratio = 1.0                   # no inventory = definite stockout
    
    if demand_ratio >= 0.8:
        # Write alert to Redis
        # FastAPI reads this and turns the dashboard red
        alert_key = f"alert:stockout:{stand_id}"
        alert_data = {
            'stand_id': stand_id,
            'predicted_units': predicted_units,
            'remaining_inventory': round(remaining_inventory),
            'demand_ratio': round(demand_ratio, 2),
            'message': f"Stand {stand_id} may run out in ~10 minutes!",
            'timestamp': datetime.now().isoformat()
        }
        redis_client.setex(alert_key, 600, json.dumps(alert_data))  # TTL 10 min
        logger.warning(f"STOCKOUT ALERT: Stand {stand_id} "
                      f"predicted {predicted_units} units, "
                      f"only {round(remaining_inventory)} remaining!")
    else:
        logger.info(f"Stand {stand_id}: inventory OK "
                   f"({round(remaining_inventory)} remaining, "
                   f"predicted {predicted_units} demand)")

# ─────────────────────────────────────────
# STEP 4 — Write forecast to ClickHouse
# ─────────────────────────────────────────

def write_forecast_to_clickhouse(forecast):
    """
    Writes the forecast result to ClickHouse.
    Streamlit analyst dashboard reads from here.
    This creates a permanent record of every prediction.
    """
    
    if forecast is None:
        return
    
    clickhouse.execute(
        'INSERT INTO prophet_forecasts VALUES',
        [{
            'stand_id': forecast['stand_id'],
            'predicted_units': forecast['predicted_units'],
            'lower_bound': forecast['lower_bound'],
            'upper_bound': forecast['upper_bound'],
            'forecast_time': datetime.now(),
            'created_at': datetime.now()
        }]
    )
    
    logger.info(f"Forecast written to ClickHouse for stand {forecast['stand_id']}")

# ─────────────────────────────────────────
# STEP 5 — Create the ClickHouse table
# ─────────────────────────────────────────

def create_forecast_table():
    """
    Creates the prophet_forecasts table in ClickHouse if it doesn't exist.
    This table stores every prediction we ever make.
    """
    
    clickhouse.execute("""
        CREATE TABLE IF NOT EXISTS prophet_forecasts (
            stand_id String,
            predicted_units Float32,
            lower_bound Float32,
            upper_bound Float32,
            forecast_time DateTime64(6),
            created_at DateTime64(6) DEFAULT now()
        ) ENGINE = MergeTree()
        ORDER BY (stand_id, forecast_time)
    """)
    
    logger.info("prophet_forecasts table ready")

# ─────────────────────────────────────────
# MAIN — runs everything for all 5 stands
# ─────────────────────────────────────────

def main():
    """
    Runs the full Prophet pipeline for all 5 stands.
    In production this runs every 10 minutes via cron.
    For now run it manually to see predictions.
    """
    
    logger.info("Prophet forecast pipeline starting...")
    
    # Create table if it doesn't exist
    create_forecast_table()
    
    # Run forecast for each stand
    for stand_id in STANDS:
        logger.info(f"Processing stand {stand_id}...")
        
        # Step 1: get history
        df = get_stand_history(stand_id)
        
        # Step 2: train and forecast
        forecast = forecast_stand(stand_id, df)
        
        # Step 3: check stockout risk
        check_stockout_risk(forecast, stand_id)
        
        # Step 4: write to ClickHouse
        if forecast:
            write_forecast_to_clickhouse(forecast)
    
    logger.info("Prophet forecast pipeline complete!")


if __name__ == "__main__":
    main()