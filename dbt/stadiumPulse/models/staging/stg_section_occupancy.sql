-- stg_section_occupancy.sql
-- Cleans raw section occupancy events
-- Every 2 seconds the simulator sends how full each section is

SELECT
    -- Identity
    event_id,                                    -- unique ID for this reading
    
    -- Where
    section,                                     -- section number 101-148

    -- Occupancy numbers
    capacity,                                    -- max fans this section holds (200)
    current_count,                               -- how many fans are there right now
    density_pct,                                 -- current_count / capacity * 100

    -- Density category -- makes querying easier later
    CASE
        WHEN density_pct >= 75 THEN 'high'       -- red on dashboard
        WHEN density_pct >= 50 THEN 'medium'     -- yellow on dashboard
        ELSE 'low'                               -- green on dashboard
    END AS density_category,

    -- When
    timestamp AS event_time,                     -- when this reading was taken
    processing_time,                             -- when consumer received it

    -- Quality flags
    is_duplicate,
    is_late_arrival

FROM {{ source('stadiumdb', 'section_occupancy') }}                -- raw ClickHouse table

WHERE is_duplicate = 0                           -- filter out duplicates