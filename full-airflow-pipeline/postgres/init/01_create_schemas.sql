-- =============================================================================
-- ShyftOff Data Pipeline - Schema Creation
-- =============================================================================
-- This script runs on first container startup against the 'shyftoff' database
-- =============================================================================

\connect shyftoff;

-- Raw data schema (CSV imports land here)
CREATE SCHEMA IF NOT EXISTS raw;
COMMENT ON SCHEMA raw IS 'Raw ingested data from CSV files';

-- Staging schema (cleaned/deduplicated data)
CREATE SCHEMA IF NOT EXISTS staging;
COMMENT ON SCHEMA staging IS 'Cleaned and deduplicated staging data';

-- Production schema (final transformed data)
CREATE SCHEMA IF NOT EXISTS prod;
COMMENT ON SCHEMA prod IS 'Production-ready transformed data';

-- Simulator schema (isolated test data - easy to truncate/drop)
CREATE SCHEMA IF NOT EXISTS simulator;
COMMENT ON SCHEMA simulator IS 'Simulated test data - safe to truncate or drop';

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA raw TO shyftoff;
GRANT ALL PRIVILEGES ON SCHEMA staging TO shyftoff;
GRANT ALL PRIVILEGES ON SCHEMA prod TO shyftoff;
GRANT ALL PRIVILEGES ON SCHEMA simulator TO shyftoff;
