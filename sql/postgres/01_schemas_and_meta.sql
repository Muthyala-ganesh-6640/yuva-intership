-- ============================================================================
-- Guwahati OTA Analytics Warehouse - PostgreSQL Schemas, Meta, Staging & Quarantine
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS dw;

-- ----------------------------------------------------------------------------
-- Control & Metadata Layer
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS meta.watermarks (
    source_name        VARCHAR(64) PRIMARY KEY,
    high_watermark_ts  TIMESTAMPTZ NOT NULL,
    last_batch_id      VARCHAR(64),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    batch_id           VARCHAR(64) PRIMARY KEY,
    run_date           DATE NOT NULL,
    mode               VARCHAR(32) NOT NULL, -- 'incremental' | 'backfill' | 'stretch_5x'
    status             VARCHAR(24) NOT NULL, -- 'RUNNING' | 'SUCCESS' | 'FAILED'
    started_at         TIMESTAMPTZ NOT NULL,
    finished_at        TIMESTAMPTZ,
    duration_sec       NUMERIC(10,3),
    rows_extracted     BIGINT DEFAULT 0,
    rows_loaded        BIGINT DEFAULT 0,
    rows_quarantined   BIGINT DEFAULT 0,
    error_message      TEXT
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    dq_id              BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL REFERENCES meta.pipeline_runs(batch_id),
    run_date           DATE NOT NULL,
    table_name         VARCHAR(64) NOT NULL,
    check_name         VARCHAR(64) NOT NULL,
    status             VARCHAR(16) NOT NULL, -- 'PASS' | 'WARN' | 'FAIL'
    failed_count       BIGINT NOT NULL DEFAULT 0,
    total_count        BIGINT NOT NULL DEFAULT 0,
    threshold          VARCHAR(64),
    details            TEXT,
    checked_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS meta.reconciliation (
    recon_id             BIGSERIAL PRIMARY KEY,
    batch_id             VARCHAR(64) NOT NULL REFERENCES meta.pipeline_runs(batch_id),
    run_date             DATE NOT NULL,
    entity_name          VARCHAR(64) NOT NULL,
    raw_source_rows      BIGINT NOT NULL,
    eligible_source_rows BIGINT NOT NULL,
    wh_rows              BIGINT NOT NULL,
    quarantined_rows     BIGINT NOT NULL,
    raw_source_inr       NUMERIC(18,2) NOT NULL,
    eligible_source_inr  NUMERIC(18,2) NOT NULL,
    wh_inr               NUMERIC(18,2) NOT NULL,
    quarantined_inr      NUMERIC(18,2) NOT NULL,
    diff_pct             NUMERIC(10,6) NOT NULL,
    status               VARCHAR(16) NOT NULL, -- 'PASS' | 'FAIL'
    reconciled_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS meta.alerts (
    alert_id           BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64),
    run_date           DATE,
    severity           VARCHAR(16) NOT NULL, -- 'INFO' | 'WARNING' | 'CRITICAL'
    alert_type         VARCHAR(64) NOT NULL,
    message            TEXT NOT NULL,
    payload_json       JSONB,
    delivered_via      VARCHAR(64) NOT NULL DEFAULT 'log+db',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ----------------------------------------------------------------------------
-- Quarantine Layer
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quarantine.records (
    quarantine_id      BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    run_date           DATE NOT NULL,
    source_table       VARCHAR(64) NOT NULL,
    natural_key        VARCHAR(128),
    reason_code        VARCHAR(64) NOT NULL,
    reason_detail      TEXT,
    raw_payload_json   TEXT NOT NULL,
    quarantined_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reprocessed_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_quarantine_batch_run
    ON quarantine.records (batch_id, run_date, source_table);
CREATE INDEX IF NOT EXISTS idx_quarantine_reason
    ON quarantine.records (reason_code, quarantined_at);

-- ----------------------------------------------------------------------------
-- Staging Layer (UNLOGGED for high-throughput batch loads; re-extractable)
-- ----------------------------------------------------------------------------
CREATE UNLOGGED TABLE IF NOT EXISTS staging.bookings (
    stg_id             BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    run_date           DATE NOT NULL,
    booking_id         VARCHAR(64),
    property_code      VARCHAR(32),
    guest_id           VARCHAR(64),
    guest_name         VARCHAR(150),
    guest_email        VARCHAR(150),
    guest_phone        VARCHAR(40),
    guest_city         VARCHAR(80),
    loyalty_tier       VARCHAR(24),
    raw_room_type      VARCHAR(100),
    booking_date       VARCHAR(32),
    checkin_date       VARCHAR(32),
    checkout_date      VARCHAR(32),
    channel            VARCHAR(40),
    booking_status     VARCHAR(32),
    rooms_booked       INTEGER,
    rate_amount        NUMERIC(14,2),
    currency           VARCHAR(16),
    discount_amount    NUMERIC(14,2),
    source_updated_at  TIMESTAMPTZ,
    source_file        VARCHAR(255),
    record_hash        CHAR(64) NOT NULL,
    dq_status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    dq_reason          VARCHAR(64),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNLOGGED TABLE IF NOT EXISTS staging.room_inventory (
    stg_id             BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    run_date           DATE NOT NULL,
    property_code      VARCHAR(32),
    raw_room_type      VARCHAR(100),
    snapshot_date      VARCHAR(32),
    total_rooms        INTEGER,
    available_rooms    INTEGER,
    sold_rooms         INTEGER,
    blocked_rooms      INTEGER,
    adr_amount         NUMERIC(14,2),
    currency           VARCHAR(16),
    source_updated_at  TIMESTAMPTZ,
    source_file        VARCHAR(255),
    record_hash        CHAR(64) NOT NULL,
    dq_status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    dq_reason          VARCHAR(64),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNLOGGED TABLE IF NOT EXISTS staging.guest_stays (
    stg_id             BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    run_date           DATE NOT NULL,
    stay_id            VARCHAR(64),
    booking_id         VARCHAR(64),
    property_code      VARCHAR(32),
    guest_id           VARCHAR(64),
    raw_room_type      VARCHAR(100),
    checkin_date       VARCHAR(32),
    checkout_date      VARCHAR(32),
    stay_status        VARCHAR(32),
    actual_nights      INTEGER,
    room_revenue       NUMERIC(14,2),
    incidental_charges NUMERIC(14,2),
    currency           VARCHAR(16),
    source_updated_at  TIMESTAMPTZ,
    source_file        VARCHAR(255),
    record_hash        CHAR(64) NOT NULL,
    dq_status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    dq_reason          VARCHAR(64),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNLOGGED TABLE IF NOT EXISTS staging.reviews (
    stg_id             BIGSERIAL PRIMARY KEY,
    batch_id           VARCHAR(64) NOT NULL,
    run_date           DATE NOT NULL,
    review_id          VARCHAR(64),
    booking_id         VARCHAR(64),
    property_code      VARCHAR(32),
    guest_id           VARCHAR(64),
    review_date        VARCHAR(32),
    rating             NUMERIC(4,2),
    cleanliness_score  NUMERIC(4,2),
    service_score      NUMERIC(4,2),
    value_score        NUMERIC(4,2),
    review_text        TEXT,
    source_updated_at  TIMESTAMPTZ,
    source_endpoint    VARCHAR(255),
    record_hash        CHAR(64) NOT NULL,
    dq_status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    dq_reason          VARCHAR(64),
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
