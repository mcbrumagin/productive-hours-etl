-- =============================================================================
-- ShyftOff Data Pipeline - Functions and Views
-- =============================================================================
-- 
-- Core ETL transformation logic for converting raw events into 30-minute
-- interval productive hours.
--
-- Requirements:
-- - Natural key: Extension + Interval Start
-- - Intervals on :00 or :30 minutes
-- - Productive = time FROM a productive event TO the next event
-- - Productive events: REMVCEON, ONLINE, or (OFFLINE with Details='Backoffice')
-- - Max 0.5 hours per interval
-- =============================================================================

\connect shyftoff;

-- =============================================================================
-- FUNCTION: Transform raw events to productive hours
-- =============================================================================
-- This function performs the full ETL:
-- 1. Deduplicates raw events
-- 2. Calculates productive periods using LEAD window function
-- 3. Splits periods across 30-minute intervals
-- 4. Aggregates and caps at 0.5 hours per interval
-- 5. Upserts results to prod.productive_hours
-- =============================================================================

CREATE OR REPLACE FUNCTION staging.transform_productive_hours(
    p_include_simulated BOOLEAN DEFAULT FALSE
)
RETURNS TABLE (
    rows_processed BIGINT,
    intervals_created BIGINT
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_rows_processed BIGINT;
    v_intervals_created BIGINT;
BEGIN
    -- =========================================================================
    -- Step 1: Create temp table with deduplicated events from source(s)
    -- =========================================================================
    DROP TABLE IF EXISTS tmp_events_clean;
    
    IF p_include_simulated THEN
        CREATE TEMP TABLE tmp_events_clean AS
        SELECT DISTINCT
            done_on,
            extension,
            action,
            CASE 
                WHEN TRIM(details) = 'None' OR TRIM(details) = '' THEN NULL 
                ELSE TRIM(details) 
            END AS details
        FROM (
            SELECT done_on, extension, action, details FROM raw.events
            UNION ALL
            SELECT done_on, extension, action, details FROM simulator.events
        ) combined;
    ELSE
        CREATE TEMP TABLE tmp_events_clean AS
        SELECT DISTINCT
            done_on,
            extension,
            action,
            CASE 
                WHEN TRIM(details) = 'None' OR TRIM(details) = '' THEN NULL 
                ELSE TRIM(details) 
            END AS details
        FROM raw.events;
    END IF;
    
    CREATE INDEX ON tmp_events_clean(extension, done_on);
    
    GET DIAGNOSTICS v_rows_processed = ROW_COUNT;
    
    -- =========================================================================
    -- Step 2: Calculate productive hours per interval using CTE pipeline
    -- =========================================================================
    DROP TABLE IF EXISTS tmp_interval_results;
    
    CREATE TEMP TABLE tmp_interval_results AS
    WITH RECURSIVE
    -- Add next event timestamp per extension
    events_with_next AS (
        SELECT 
            extension,
            done_on AS period_start,
            LEAD(done_on) OVER (PARTITION BY extension ORDER BY done_on) AS period_end,
            action,
            details
        FROM tmp_events_clean
    ),
    
    -- Filter to productive periods only
    productive_periods AS (
        SELECT 
            extension,
            period_start,
            period_end
        FROM events_with_next
        WHERE period_end IS NOT NULL
          AND (
              action IN ('REMVCEON', 'ONLINE')
              OR (action = 'OFFLINE' AND details = 'Backoffice')
          )
    ),
    
    -- Generate interval boundaries (recursive CTE)
    date_bounds AS (
        SELECT 
            DATE_TRUNC('hour', MIN(period_start)) AS min_ts,
            DATE_TRUNC('hour', MAX(period_end)) + INTERVAL '1 hour' AS max_ts
        FROM productive_periods
    ),
    intervals AS (
        SELECT 
            min_ts AS interval_start,
            min_ts + INTERVAL '30 minutes' AS interval_end
        FROM date_bounds
        WHERE min_ts IS NOT NULL
        
        UNION ALL
        
        SELECT 
            interval_start + INTERVAL '30 minutes',
            interval_end + INTERVAL '30 minutes'
        FROM intervals, date_bounds
        WHERE interval_start + INTERVAL '30 minutes' < max_ts
    ),
    
    -- Calculate overlap between periods and intervals
    interval_contributions AS (
        SELECT 
            p.extension,
            i.interval_start,
            EXTRACT(EPOCH FROM (
                LEAST(p.period_end, i.interval_end) - GREATEST(p.period_start, i.interval_start)
            )) / 3600.0 AS productive_hours
        FROM productive_periods p
        JOIN intervals i 
            ON p.period_start < i.interval_end 
            AND p.period_end > i.interval_start
    )
    
    -- Final aggregation with cap
    SELECT 
        extension,
        interval_start,
        LEAST(SUM(productive_hours), 0.5)::NUMERIC(5,4) AS productive_hours
    FROM interval_contributions
    GROUP BY extension, interval_start
    HAVING SUM(productive_hours) > 0;
    
    GET DIAGNOSTICS v_intervals_created = ROW_COUNT;
    
    -- =========================================================================
    -- Step 3: Upsert results to production table (idempotent)
    -- =========================================================================
    
    -- Clear existing data (full refresh approach)
    TRUNCATE prod.productive_hours;
    
    -- Insert new results
    INSERT INTO prod.productive_hours (extension, interval_start, productive_hours)
    SELECT extension, interval_start, productive_hours
    FROM tmp_interval_results;
    
    -- =========================================================================
    -- Cleanup temp tables
    -- =========================================================================
    DROP TABLE IF EXISTS tmp_events_clean;
    DROP TABLE IF EXISTS tmp_interval_results;
    
    RETURN QUERY SELECT v_rows_processed, v_intervals_created;
END;
$$;

COMMENT ON FUNCTION staging.transform_productive_hours IS 
'Transforms raw events into 30-minute interval productive hours. 
Set p_include_simulated=TRUE to include simulator.events data.';


-- =============================================================================
-- FUNCTION: Check for data gaps in past N hours
-- =============================================================================

CREATE OR REPLACE FUNCTION prod.check_data_gaps(
    p_lookback_hours INTEGER DEFAULT 24
)
RETURNS TABLE (
    missing_interval TIMESTAMP,
    alert_reason TEXT
)
LANGUAGE plpgsql
AS $$
BEGIN
    RETURN QUERY
    WITH 
    -- Generate expected intervals for lookback period
    expected_intervals AS (
        SELECT generate_series(
            DATE_TRUNC('hour', NOW() - (p_lookback_hours || ' hours')::INTERVAL),
            DATE_TRUNC('hour', NOW()),
            INTERVAL '30 minutes'
        ) AS interval_start
    ),
    
    -- Get actual intervals with data
    actual_intervals AS (
        SELECT DISTINCT interval_start
        FROM prod.productive_hours
        WHERE interval_start >= NOW() - (p_lookback_hours || ' hours')::INTERVAL
    )
    
    -- Find missing intervals
    SELECT 
        e.interval_start AS missing_interval,
        'No productive data recorded'::TEXT AS alert_reason
    FROM expected_intervals e
    LEFT JOIN actual_intervals a ON e.interval_start = a.interval_start
    WHERE a.interval_start IS NULL
    ORDER BY e.interval_start;
END;
$$;

COMMENT ON FUNCTION prod.check_data_gaps IS 
'Returns intervals within the past N hours that have no productive data recorded.';


-- =============================================================================
-- VIEW: Convenient access to productive hours
-- =============================================================================

CREATE OR REPLACE VIEW prod.vw_productive_hours AS
SELECT 
    extension AS "Extension",
    interval_start AS "Interval",
    productive_hours AS "Productive Hours"
FROM prod.productive_hours
ORDER BY extension, interval_start;

COMMENT ON VIEW prod.vw_productive_hours IS 
'Formatted view of productive hours matching the required output structure.';


-- =============================================================================
-- VIEW: Combined events (raw + simulator) for testing
-- =============================================================================

CREATE OR REPLACE VIEW staging.vw_all_events AS
SELECT 'raw' AS source, * FROM raw.events
UNION ALL
SELECT 'simulator' AS source, * FROM simulator.events;

COMMENT ON VIEW staging.vw_all_events IS 
'Combined view of raw and simulated events for testing purposes.';
