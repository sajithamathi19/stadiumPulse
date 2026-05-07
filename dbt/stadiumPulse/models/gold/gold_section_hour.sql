-- gold_section_hour.sql
-- This is the second GOLD model
-- It answers: how crowded was each section per hour?
-- XGBoost churn model reads this to learn fan attendance patterns
-- A fan who stops showing up to their section = churn risk

{{
    config(
        materialized='incremental',
        unique_key='section_hour_id',
        engine='MergeTree()',
        order_by='(section, hour_bucket)'
    )
}}

SELECT
    -- Unique ID for each row (section + hour combination)
    concat(toString(section), '_', toString(toStartOfHour(event_time))) AS section_hour_id,

    -- Which section
    section,                                             -- 101 to 148

    -- Round timestamp down to the hour
    toStartOfHour(event_time) AS hour_bucket,

    -- Aggregated occupancy metrics for this section this hour
    avg(density_pct) AS avg_density_pct,                 -- average crowding this hour
    max(density_pct) AS peak_density_pct,                -- busiest moment this hour
    min(density_pct) AS min_density_pct,                 -- quietest moment this hour
    avg(current_count) AS avg_fan_count,                 -- average fans in section
    max(current_count) AS peak_fan_count,                -- most fans at one time

    -- Most common density status this hour
    -- was this section mostly green, yellow, or red?
    topK(1)(density_category) AS dominant_density,       -- low, medium, or high

    -- How many times was this section in the red this hour?
    -- security needs to know this
    countIf(density_category = 'high') AS high_density_count,

    -- Current time so we know when this row was created
    now() AS dbt_updated_at

FROM {{ ref('stg_section_occupancy') }}                  -- reads from staging model

-- INCREMENTAL LOGIC
-- same pattern as gold_stand_hour
-- only processes new rows since last run
{% if is_incremental() %}
    WHERE event_time > (
        SELECT max(hour_bucket) FROM {{ this }}
    )
{% endif %}

GROUP BY
    section,
    toStartOfHour(event_time)