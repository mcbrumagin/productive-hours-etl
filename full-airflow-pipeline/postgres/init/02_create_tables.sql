-- =============================================================================
-- ShyftOff Data Pipeline - Table Creation
-- =============================================================================

\connect shyftoff;

-- =============================================================================
-- RAW SCHEMA - CSV Import Target
-- =============================================================================

DROP TABLE IF EXISTS raw.events CASCADE;
CREATE TABLE raw.events (
    id              BIGSERIAL PRIMARY KEY,
    done_on         TIMESTAMP NOT NULL,
    extension       VARCHAR(100) NOT NULL,
    action          VARCHAR(50) NOT NULL,
    details         VARCHAR(255),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_raw_events_ext_time ON raw.events(extension, done_on);
CREATE INDEX idx_raw_events_done_on ON raw.events(done_on);

COMMENT ON TABLE raw.events IS 'Raw event data imported from CSV files';
COMMENT ON COLUMN raw.events.done_on IS 'Timestamp when the event occurred';
COMMENT ON COLUMN raw.events.extension IS 'User/agent identifier';
COMMENT ON COLUMN raw.events.action IS 'Event type: ONLINE, OFFLINE, REMVCEON, REMVCEOFF, LOGON, LOGOFF, CALLSMODE, etc.';
COMMENT ON COLUMN raw.events.details IS 'Additional event details: None, Backoffice, EOD, Break, etc.';

-- =============================================================================
-- SIMULATOR SCHEMA - Test Data (mirrors raw.events structure)
-- =============================================================================

DROP TABLE IF EXISTS simulator.events CASCADE;
CREATE TABLE simulator.events (
    id              BIGSERIAL PRIMARY KEY,
    done_on         TIMESTAMP NOT NULL,
    extension       VARCHAR(100) NOT NULL,
    action          VARCHAR(50) NOT NULL,
    details         VARCHAR(255),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_sim_events_ext_time ON simulator.events(extension, done_on);
CREATE INDEX idx_sim_events_done_on ON simulator.events(done_on);

COMMENT ON TABLE simulator.events IS 'Simulated event data for testing - safe to truncate';

-- =============================================================================
-- PRODUCTION SCHEMA - Final Output
-- =============================================================================

DROP TABLE IF EXISTS prod.productive_hours CASCADE;
CREATE TABLE prod.productive_hours (
    id              BIGSERIAL PRIMARY KEY,
    extension       VARCHAR(100) NOT NULL,
    interval_start  TIMESTAMP NOT NULL,
    productive_hours NUMERIC(5,4) NOT NULL,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_productive_hours_natural_key UNIQUE (extension, interval_start),
    CONSTRAINT chk_productive_hours_max CHECK (productive_hours <= 0.5)
);

CREATE INDEX idx_prod_hours_interval ON prod.productive_hours(interval_start);
CREATE INDEX idx_prod_hours_extension ON prod.productive_hours(extension);

COMMENT ON TABLE prod.productive_hours IS 'Final 30-minute interval productive hours per extension';
COMMENT ON COLUMN prod.productive_hours.interval_start IS '30-minute interval start (always :00 or :30)';
COMMENT ON COLUMN prod.productive_hours.productive_hours IS 'Total productive hours in interval (max 0.5)';

-- =============================================================================
-- PRODUCTION SCHEMA - Alert History
-- =============================================================================

DROP TABLE IF EXISTS prod.alert_log CASCADE;
CREATE TABLE prod.alert_log (
    id              BIGSERIAL PRIMARY KEY,
    alert_type      VARCHAR(50) NOT NULL,
    missing_interval TIMESTAMP,
    message         TEXT,
    notified_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    notification_channel VARCHAR(50),
    notification_status VARCHAR(20) DEFAULT 'logged'
);

CREATE INDEX idx_alert_log_time ON prod.alert_log(notified_at);

COMMENT ON TABLE prod.alert_log IS 'History of data gap alerts';
