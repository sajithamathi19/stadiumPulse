-- stg_gate_scans.sql
-- Cleans raw gate scan events
-- Every fan entry/exit through the 4 gates comes through here

SELECT
    -- Identity
    event_id,                                    -- unique ID for this scan
    fan_id,                                      -- which fan scanned in

    -- Where they entered
    gate,                                        -- Gate A, B, C, or D
    section_assigned,                            -- which section their ticket is for

    -- Ticket info
    ticket_type,                                 -- season, single, or group
    entry_status,                                -- valid or invalid

    -- When
    timestamp AS event_time,                     -- when the scan happened
    processing_time,                             -- when consumer received it

    -- Quality flags
    is_duplicate,
    is_late_arrival

FROM {{ source('stadiumdb', 'gate_scans') }}                        -- raw ClickHouse table

WHERE is_duplicate = 0                           -- filter out duplicates