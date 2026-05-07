-- stg_city_events.sql
-- Cleans raw city events
-- Nearby competing events affect stadium attendance and concession demand
-- A Yankees game nearby = fewer fans at our venue = lower concession sales

SELECT
    -- Identity
    event_id,                                    -- unique ID for this event

    -- Event details
    event_name,                                  -- Concert at MSG, Yankees Game etc
    distance_miles,                              -- how far from our stadium
    expected_attendance,                         -- how many people at that event

    -- Derived feature for ML model
    -- Closer + bigger event = more competition = lower our attendance
    CASE
        WHEN distance_miles <= 2 
             AND expected_attendance >= 10000 
             THEN 'high_competition'             -- big nearby event, bad for us
        WHEN distance_miles <= 5 
             AND expected_attendance >= 5000 
             THEN 'medium_competition'           -- moderate competition
        ELSE 'low_competition'                   -- not much competition
    END AS competition_level,

    -- When
    timestamp AS event_time,                     -- when this was recorded
    processing_time,                             -- when consumer received it

    -- Quality flags
    is_duplicate,
    is_late_arrival

FROM {{ source('stadiumdb', 'city_events') }}       -- raw ClickHouse table                       -- raw ClickHouse table

WHERE is_duplicate = 0                           -- filter out duplicates