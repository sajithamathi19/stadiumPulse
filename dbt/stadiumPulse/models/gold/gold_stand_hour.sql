-- gold_stand_hour.sql
-- This is a GOLD model -- the final aggregated analytics table
-- It answers: how much did each stand sell per hour?
-- Prophet will read this table to forecast future demand

-- This is an INCREMENTAL model
-- First run: processes ALL rows
-- Every run after: processes ONLY new rows since last run
-- That is why it goes from 8 minutes to 12 seconds

{{
    config(
        materialized='incremental',
        unique_key='stand_hour_id',
        engine='MergeTree()',
        order_by='(stand_id, hour_bucket)'
    )
}}

-- ref() tells dbt this model depends on stg_pos_transactions
-- dbt will always run stg_pos_transactions BEFORE this model
-- because this model reads from it

SELECT
    -- Unique ID for each row (stand + hour combination)
    concat(stand_id, '_', toString(toStartOfHour(event_time))) AS stand_hour_id,

    -- Which stand
    stand_id,                                            -- A1, B2, C1, D3, E2

    -- Round timestamp down to the hour
    -- 16:47:23 becomes 16:00:00
    toStartOfHour(event_time) AS hour_bucket,

    -- Aggregated metrics for this stand in this hour
    count(*) AS total_transactions,                      -- how many purchases
    sum(quantity) AS total_units_sold,                   -- total items sold
    sum(total_amount) AS total_revenue,                  -- total $ made
    avg(total_amount) AS avg_transaction_value,          -- average $ per purchase
    countDistinct(fan_id) AS unique_fans,                -- how many different fans

    -- Most popular item this hour per stand
    -- Prophet uses this to forecast what to stock
    topK(1)(item) AS top_item,                           -- ClickHouse topK function

    -- Current time so we know when this row was created
    now() AS dbt_updated_at

FROM {{ ref('stg_pos_transactions') }}                   -- reads from staging model

-- INCREMENTAL LOGIC
-- this block only runs on the 2nd, 3rd, 4th... run
-- it filters to only NEW rows since the last run
-- on the first run this block is ignored entirely
{% if is_incremental() %}
    WHERE event_time > (
        SELECT max(hour_bucket) FROM {{ this }}          -- {{ this }} = this table itself
    )
{% endif %}

GROUP BY
    stand_id,
    toStartOfHour(event_time)