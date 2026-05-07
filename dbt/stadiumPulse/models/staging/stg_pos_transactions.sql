-- stg_pos_transactions.sql
-- This is a STAGING model (Silver layer)
-- It reads raw data from ClickHouse and cleans it up
-- "stg_" prefix means staging — this is the naming convention

-- source() tells dbt exactly which raw table to read from
-- ref() is used when referencing OTHER dbt models
-- here we use source() because pos_transactions is a raw table, not a dbt model

SELECT
    -- Identity
    event_id,                                    -- unique ID for every event
    fan_id,                                      -- which fan made this purchase

    -- Where
    section,                                     -- which section of the stadium
    stand_id,                                    -- which concession stand

    -- What they bought
    item,                                        -- beer, hotdog, nachos etc
    quantity,                                    -- how many they bought
    price,                                       -- price per item
    quantity * price AS total_amount,            -- calculated total for this transaction

    -- When (we use event_time not processing_time for accuracy)
    timestamp AS event_time,                     -- when the purchase actually happened
    processing_time,                             -- when our consumer received it

    -- Quality flags
    is_duplicate,                                -- 1 if this was a duplicate event
    is_late_arrival,                             -- 1 if this arrived late

    -- Payment
    payment_method                               -- card, cash, or app
FROM {{ source('stadiumdb', 'pos_transactions') }}  -- raw ClickHouse table                 -- raw ClickHouse table

WHERE is_duplicate = 0                           -- filter out all duplicate events