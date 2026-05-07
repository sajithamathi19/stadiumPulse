-- stg_weather.sql
-- Cleans raw weather events
-- Weather is used as a feature in Prophet demand forecasting
-- Hot weather = more beer sales. Rainy weather = fewer fans.

SELECT
    -- Identity
    event_id,                                    -- unique ID for this reading

    -- Weather conditions
    temperature_f,                               -- temperature in Fahrenheit
    humidity_pct,                                -- humidity percentage
    condition,                                   -- clear, cloudy, rainy, windy
    wind_mph,                                    -- wind speed

    -- Derived feature for ML model
    -- Prophet will use this as a regressor
    CASE
        WHEN temperature_f >= 80 THEN 'hot'      -- high beer demand expected
        WHEN temperature_f >= 60 THEN 'warm'     -- normal demand
        WHEN temperature_f >= 40 THEN 'cool'     -- lower demand
        ELSE 'cold'                              -- lowest demand
    END AS temp_category,

    -- When
    timestamp AS event_time,                     -- when this reading was taken
    processing_time,                             -- when consumer received it

    -- Quality flags
    is_duplicate,
    is_late_arrival
FROM {{ source('stadiumdb', 'weather_events') }}    -- raw ClickHouse table                    -- raw ClickHouse table

WHERE is_duplicate = 0                           -- filter out duplicates