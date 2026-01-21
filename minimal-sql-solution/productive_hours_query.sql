-- =============================================================================
-- ShyftOff Productive Hours Pipeline
-- Converts event data into 30-minute interval productive hours
-- =============================================================================
-- 
-- Requirements:
-- - Natural key: Extension + Interval Start
-- - Intervals on :00 or :30 minutes
-- - Productive = time FROM a productive event TO the next event
-- - Productive events: REMVCEON, ONLINE, or (OFFLINE with Details='Backoffice')
-- - Max 0.5 hours per interval
-- =============================================================================

-- Start transaction for cleanup safety
BEGIN TRANSACTION;

-- =============================================================================
-- STEP 1: Create staging table and load CSV data
-- =============================================================================
DROP TABLE IF EXISTS stg_events_raw;
CREATE TEMP TABLE stg_events_raw (
    done_on         TIMESTAMP NOT NULL,
    extension       VARCHAR(100) NOT NULL,
    action    VARCHAR(50) NOT NULL,
    details         VARCHAR(255)
);

-- Load CSV (adjust path as needed for your environment)
-- Adjust the path to your CSV file location
\COPY stg_events_raw (done_on, extension, action, details) FROM 'shyftoff_events.csv' WITH (FORMAT CSV, HEADER true, NULL 'None');

-- =============================================================================
-- STEP 2: Deduplicate and clean data
-- (Some rows are duplicates with 2 vs 3 decimal microseconds)
-- =============================================================================
DROP TABLE IF EXISTS stg_events_clean;
CREATE TEMP TABLE stg_events_clean AS
SELECT DISTINCT
    done_on,
    extension,
    action,
    -- Normalize details: NULL and 'None' should be treated the same
    CASE WHEN TRIM(details) = 'None' OR TRIM(details) = '' THEN NULL 
         ELSE TRIM(details) 
    END AS details
FROM stg_events_raw ORDER BY done_on ASC;

CREATE INDEX idx_clean_ext_time ON stg_events_clean(extension, done_on);

-- =============================================================================
-- STEP 3: Calculate productive periods using LEAD window function
-- Each event's productive time = time from current event to next event
-- (only if current event is a "productive" action)
-- =============================================================================
DROP TABLE IF EXISTS stg_productive_periods;
CREATE TEMP TABLE stg_productive_periods AS
SELECT 
    extension,
    done_on AS period_start,
    LEAD(done_on) OVER (PARTITION BY extension ORDER BY done_on) AS period_end,
    action,
    details,
    -- Flag productive events
    CASE 
        WHEN action IN ('REMVCEON', 'ONLINE') THEN TRUE
        WHEN action = 'OFFLINE' AND details = 'Backoffice' THEN TRUE
        ELSE FALSE
    END AS is_productive
FROM stg_events_clean;

-- Remove non-productive periods and periods with no end (last event per extension)
DELETE FROM stg_productive_periods 
WHERE is_productive = FALSE OR period_end IS NULL;

-- =============================================================================
-- STEP 4: Generate 30-minute interval boundaries
-- We need all possible intervals that overlap with our data range
-- =============================================================================
DROP TABLE IF EXISTS stg_intervals;
CREATE TEMP TABLE stg_intervals AS
WITH RECURSIVE 
date_bounds AS (
    SELECT 
        DATE_TRUNC('hour', MIN(period_start)) AS min_ts,
        DATE_TRUNC('hour', MAX(period_end)) + INTERVAL '1 hour' AS max_ts
    FROM stg_productive_periods
),
interval_gen AS (
    SELECT min_ts AS interval_start FROM date_bounds
    UNION ALL
    SELECT interval_start + INTERVAL '30 minutes'
    FROM interval_gen, date_bounds
    WHERE interval_start + INTERVAL '30 minutes' <= max_ts
)
SELECT 
    interval_start,
    interval_start + INTERVAL '30 minutes' AS interval_end
FROM interval_gen;

CREATE INDEX idx_intervals ON stg_intervals(interval_start, interval_end);

-- =============================================================================
-- STEP 5: Split productive periods across 30-minute intervals
-- A period spanning multiple intervals contributes to each proportionally
-- =============================================================================
DROP TABLE IF EXISTS stg_interval_contributions;
CREATE TEMP TABLE stg_interval_contributions AS
SELECT 
    p.extension,
    i.interval_start,
    -- Calculate overlap: MAX(period_start, interval_start) to MIN(period_end, interval_end)
    EXTRACT(EPOCH FROM (
        LEAST(p.period_end, i.interval_end) - GREATEST(p.period_start, i.interval_start)
    )) / 3600.0 AS productive_hours
FROM stg_productive_periods p
JOIN stg_intervals i 
    ON p.period_start < i.interval_end 
    AND p.period_end > i.interval_start;

-- =============================================================================
-- STEP 6: Final aggregation - sum per extension+interval, cap at 0.5
-- =============================================================================
-- Create results as a table (not view) so we can query it after commit
DROP TABLE IF EXISTS productive_hours_results;
CREATE TABLE productive_hours_results AS
SELECT 
    extension AS "Extension",
    interval_start AS "Interval",
    LEAST(SUM(productive_hours), 0.5)::NUMERIC(5,4) AS "Productive Hours"
FROM stg_interval_contributions
GROUP BY extension, interval_start
HAVING SUM(productive_hours) > 0
ORDER BY extension, interval_start;

-- =============================================================================
-- Query the final result (sample)
-- =============================================================================
SELECT COUNT(*) AS total_rows FROM productive_hours_results;
SELECT * FROM productive_hours_results LIMIT 20;

-- =============================================================================
-- CLEANUP: Drop temp tables (they auto-drop on session end anyway)
-- =============================================================================
DROP TABLE IF EXISTS stg_interval_contributions;
DROP TABLE IF EXISTS stg_intervals;
DROP TABLE IF EXISTS stg_productive_periods;
DROP TABLE IF EXISTS stg_events_clean;
DROP TABLE IF EXISTS stg_events_raw;

COMMIT;

-- =============================================================================
-- Now you can query the results table:
--   SELECT * FROM productive_hours_results LIMIT 50 OFFSET 1000;
--
-- To cleanup when done:
--   DROP TABLE productive_hours_results;
-- =============================================================================


-- =============================================================================
-- =============================================================================
-- REFERENCE: Single CTE-based query (commented out)
-- This version shows the logic as a single query without temp tables
-- To use: replace stg_events_clean with your actual source table name
-- =============================================================================
-- =============================================================================
/*
WITH RECURSIVE
events_with_next AS (
    SELECT extension, done_on AS period_start,
        LEAD(done_on) OVER (PARTITION BY extension ORDER BY done_on) AS period_end,
        action, details
    FROM your_events_table  -- Replace with actual table
),
productive_periods AS (
    SELECT extension, period_start, period_end
    FROM events_with_next
    WHERE period_end IS NOT NULL
      AND (action IN ('REMVCEON', 'ONLINE')
           OR (action = 'OFFLINE' AND details = 'Backoffice'))
),
date_bounds AS (
    SELECT DATE_TRUNC('hour', MIN(period_start)) AS min_ts,
           DATE_TRUNC('hour', MAX(period_end)) + INTERVAL '1 hour' AS max_ts
    FROM productive_periods
),
intervals AS (
    SELECT min_ts AS interval_start, min_ts + INTERVAL '30 minutes' AS interval_end
    FROM date_bounds WHERE min_ts IS NOT NULL
    UNION ALL
    SELECT interval_start + INTERVAL '30 minutes', interval_end + INTERVAL '30 minutes'
    FROM intervals, date_bounds
    WHERE interval_start + INTERVAL '30 minutes' < max_ts
),
interval_contributions AS (
    SELECT p.extension, i.interval_start,
        EXTRACT(EPOCH FROM (LEAST(p.period_end, i.interval_end) - GREATEST(p.period_start, i.interval_start))) / 3600.0 AS productive_hours
    FROM productive_periods p
    JOIN intervals i ON p.period_start < i.interval_end AND p.period_end > i.interval_start
)
SELECT extension, interval_start, LEAST(SUM(productive_hours), 0.5) AS productive_hours
FROM interval_contributions
GROUP BY extension, interval_start
HAVING SUM(productive_hours) > 0
ORDER BY extension, interval_start;
*/

-- =============================================================================
-- REFERENCE: Alerting Query (for use with the full pipeline)
-- =============================================================================
/*
-- Check for missing intervals in the past 24 hours:
WITH expected_intervals AS (
    SELECT generate_series(
        DATE_TRUNC('hour', NOW() - INTERVAL '24 hours'),
        DATE_TRUNC('hour', NOW()),
        INTERVAL '30 minutes'
    ) AS interval_start
),
actual_intervals AS (
    SELECT DISTINCT "Interval" AS interval_start
    FROM productive_hours_results
    WHERE "Interval" >= NOW() - INTERVAL '24 hours'
)
SELECT e.interval_start AS "Missing Interval"
FROM expected_intervals e
LEFT JOIN actual_intervals a ON e.interval_start = a.interval_start
WHERE a.interval_start IS NULL
ORDER BY e.interval_start;
*/
