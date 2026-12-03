-- ============================================================================
-- Guwahati OTA Analytics Warehouse - SQLite Local Runtime Schema
-- Mirrors PostgreSQL Star Schema, Meta, Staging & Quarantine tables
-- ============================================================================

PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA temp_store = MEMORY;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS meta_watermarks (
    source_name        TEXT PRIMARY KEY,
    high_watermark_ts  TEXT NOT NULL,
    last_batch_id      TEXT,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_pipeline_runs (
    batch_id           TEXT PRIMARY KEY,
    run_date           TEXT NOT NULL,
    mode               TEXT NOT NULL,
    status             TEXT NOT NULL,
    started_at         TEXT NOT NULL,
    finished_at        TEXT,
    duration_sec       REAL,
    rows_extracted     INTEGER DEFAULT 0,
    rows_loaded        INTEGER DEFAULT 0,
    rows_quarantined   INTEGER DEFAULT 0,
    error_message      TEXT
);

CREATE TABLE IF NOT EXISTS meta_dq_results (
    dq_id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    table_name         TEXT NOT NULL,
    check_name         TEXT NOT NULL,
    status             TEXT NOT NULL,
    failed_count       INTEGER NOT NULL DEFAULT 0,
    total_count        INTEGER NOT NULL DEFAULT 0,
    threshold          TEXT,
    details            TEXT,
    checked_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_reconciliation (
    recon_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id             TEXT NOT NULL,
    run_date             TEXT NOT NULL,
    entity_name          TEXT NOT NULL,
    raw_source_rows      INTEGER NOT NULL,
    eligible_source_rows INTEGER NOT NULL,
    wh_rows              INTEGER NOT NULL,
    quarantined_rows     INTEGER NOT NULL,
    raw_source_inr       REAL NOT NULL,
    eligible_source_inr  REAL NOT NULL,
    wh_inr               REAL NOT NULL,
    quarantined_inr      REAL NOT NULL,
    diff_pct             REAL NOT NULL,
    status               TEXT NOT NULL,
    reconciled_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_alerts (
    alert_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT,
    run_date           TEXT,
    severity           TEXT NOT NULL,
    alert_type         TEXT NOT NULL,
    message            TEXT NOT NULL,
    payload_json       TEXT,
    delivered_via      TEXT NOT NULL DEFAULT 'log+db',
    created_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine_records (
    quarantine_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    source_table       TEXT NOT NULL,
    natural_key        TEXT,
    reason_code        TEXT NOT NULL,
    reason_detail      TEXT,
    raw_payload_json   TEXT NOT NULL,
    quarantined_at     TEXT NOT NULL,
    reprocessed_at     TEXT
);

CREATE TABLE IF NOT EXISTS stg_bookings (
    stg_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    booking_id         TEXT,
    property_code      TEXT,
    guest_id           TEXT,
    guest_name         TEXT,
    guest_email        TEXT,
    guest_phone        TEXT,
    guest_city         TEXT,
    loyalty_tier       TEXT,
    raw_room_type      TEXT,
    booking_date       TEXT,
    checkin_date       TEXT,
    checkout_date      TEXT,
    channel            TEXT,
    booking_status     TEXT,
    rooms_booked       INTEGER,
    rate_amount        REAL,
    currency           TEXT,
    discount_amount    REAL,
    source_updated_at  TEXT,
    source_file        TEXT,
    record_hash        TEXT NOT NULL,
    dq_status          TEXT NOT NULL DEFAULT 'PENDING',
    dq_reason          TEXT,
    ingested_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_room_inventory (
    stg_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    property_code      TEXT,
    raw_room_type      TEXT,
    snapshot_date      TEXT,
    total_rooms        INTEGER,
    available_rooms    INTEGER,
    sold_rooms         INTEGER,
    blocked_rooms      INTEGER,
    adr_amount         REAL,
    currency           TEXT,
    source_updated_at  TEXT,
    source_file        TEXT,
    record_hash        TEXT NOT NULL,
    dq_status          TEXT NOT NULL DEFAULT 'PENDING',
    dq_reason          TEXT,
    ingested_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_guest_stays (
    stg_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    stay_id            TEXT,
    booking_id         TEXT,
    property_code      TEXT,
    guest_id           TEXT,
    raw_room_type      TEXT,
    checkin_date       TEXT,
    checkout_date      TEXT,
    stay_status        TEXT,
    actual_nights      INTEGER,
    room_revenue       REAL,
    incidental_charges REAL,
    currency           TEXT,
    source_updated_at  TEXT,
    source_file        TEXT,
    record_hash        TEXT NOT NULL,
    dq_status          TEXT NOT NULL DEFAULT 'PENDING',
    dq_reason          TEXT,
    ingested_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_reviews (
    stg_id             INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    run_date           TEXT NOT NULL,
    review_id          TEXT,
    booking_id         TEXT,
    property_code      TEXT,
    guest_id           TEXT,
    review_date        TEXT,
    rating             REAL,
    cleanliness_score  REAL,
    service_score      REAL,
    value_score        REAL,
    review_text        TEXT,
    source_updated_at  TEXT,
    source_endpoint    TEXT,
    record_hash        TEXT NOT NULL,
    dq_status          TEXT NOT NULL DEFAULT 'PENDING',
    dq_reason          TEXT,
    ingested_at        TEXT NOT NULL
);

-- Dimensions
CREATE TABLE IF NOT EXISTS dim_date (
    date_key          INTEGER PRIMARY KEY,
    full_date         TEXT NOT NULL UNIQUE,
    year              INTEGER NOT NULL,
    quarter           INTEGER NOT NULL,
    month             INTEGER NOT NULL,
    month_name        TEXT NOT NULL,
    day_of_month      INTEGER NOT NULL,
    day_of_week       INTEGER NOT NULL,
    day_name          TEXT NOT NULL,
    is_weekend        INTEGER NOT NULL,
    is_holiday_assam  INTEGER NOT NULL DEFAULT 0,
    season            TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_property (
    property_sk       INTEGER PRIMARY KEY AUTOINCREMENT,
    property_code     TEXT NOT NULL UNIQUE,
    property_name     TEXT NOT NULL,
    neighborhood      TEXT NOT NULL,
    city              TEXT NOT NULL DEFAULT 'Guwahati',
    star_rating       REAL NOT NULL,
    total_rooms       INTEGER NOT NULL,
    is_active         INTEGER NOT NULL DEFAULT 1,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_room_type (
    room_type_sk      INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_code    TEXT NOT NULL UNIQUE,
    canonical_name    TEXT NOT NULL,
    tier_rank         INTEGER NOT NULL,
    max_occupancy     INTEGER NOT NULL,
    has_ac            INTEGER NOT NULL DEFAULT 1,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ref_room_type_mapping (
    property_code     TEXT NOT NULL,
    raw_room_type     TEXT NOT NULL,
    canonical_code    TEXT NOT NULL,
    PRIMARY KEY (property_code, raw_room_type),
    FOREIGN KEY (canonical_code) REFERENCES dim_room_type(canonical_code)
);

CREATE TABLE IF NOT EXISTS dim_guest (
    guest_sk            INTEGER PRIMARY KEY AUTOINCREMENT,
    canonical_guest_key TEXT NOT NULL UNIQUE,
    full_name           TEXT NOT NULL,
    email_norm          TEXT,
    phone_norm          TEXT,
    city                TEXT,
    loyalty_tier        TEXT NOT NULL DEFAULT 'Bronze',
    first_seen_at       TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_guest_id_map (
    source_guest_id     TEXT PRIMARY KEY,
    canonical_guest_key TEXT NOT NULL,
    guest_sk            INTEGER NOT NULL,
    updated_at          TEXT NOT NULL,
    FOREIGN KEY (guest_sk) REFERENCES dim_guest(guest_sk)
);

CREATE TABLE IF NOT EXISTS dim_fx_rate (
    fx_date           TEXT NOT NULL,
    from_currency     TEXT NOT NULL,
    to_currency       TEXT NOT NULL,
    rate              REAL NOT NULL,
    source            TEXT NOT NULL DEFAULT 'RBI_REF',
    PRIMARY KEY (fx_date, from_currency, to_currency)
);

-- Facts
CREATE TABLE IF NOT EXISTS fact_bookings (
    booking_id         TEXT PRIMARY KEY,
    booking_date_key   INTEGER NOT NULL,
    checkin_date_key   INTEGER NOT NULL,
    checkout_date_key  INTEGER NOT NULL,
    property_sk        INTEGER NOT NULL,
    room_type_sk       INTEGER NOT NULL,
    guest_sk           INTEGER NOT NULL,
    channel            TEXT NOT NULL,
    booking_status     TEXT NOT NULL,
    rooms_booked       INTEGER NOT NULL,
    nights             INTEGER NOT NULL,
    rate_orig          REAL NOT NULL,
    currency_orig      TEXT NOT NULL,
    fx_rate_used       REAL NOT NULL,
    gross_amount_inr   REAL NOT NULL,
    discount_inr       REAL NOT NULL DEFAULT 0,
    net_amount_inr     REAL NOT NULL,
    record_hash        TEXT NOT NULL,
    source_updated_at  TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    loaded_at          TEXT NOT NULL,
    FOREIGN KEY (property_sk) REFERENCES dim_property(property_sk),
    FOREIGN KEY (room_type_sk) REFERENCES dim_room_type(room_type_sk),
    FOREIGN KEY (guest_sk) REFERENCES dim_guest(guest_sk)
);

CREATE TABLE IF NOT EXISTS fact_room_inventory (
    inventory_nk       TEXT PRIMARY KEY,
    snapshot_date_key  INTEGER NOT NULL,
    property_sk        INTEGER NOT NULL,
    room_type_sk       INTEGER NOT NULL,
    total_rooms        INTEGER NOT NULL,
    available_rooms    INTEGER NOT NULL,
    sold_rooms         INTEGER NOT NULL,
    blocked_rooms      INTEGER NOT NULL DEFAULT 0,
    occupancy_pct      REAL NOT NULL,
    adr_orig           REAL NOT NULL,
    currency_orig      TEXT NOT NULL,
    fx_rate_used       REAL NOT NULL,
    adr_inr            REAL NOT NULL,
    record_hash        TEXT NOT NULL,
    source_updated_at  TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    loaded_at          TEXT NOT NULL,
    FOREIGN KEY (property_sk) REFERENCES dim_property(property_sk),
    FOREIGN KEY (room_type_sk) REFERENCES dim_room_type(room_type_sk)
);

CREATE TABLE IF NOT EXISTS fact_guest_stays (
    stay_id            TEXT PRIMARY KEY,
    booking_id         TEXT NOT NULL,
    checkin_date_key   INTEGER NOT NULL,
    checkout_date_key  INTEGER NOT NULL,
    property_sk        INTEGER NOT NULL,
    room_type_sk       INTEGER NOT NULL,
    guest_sk           INTEGER NOT NULL,
    stay_status        TEXT NOT NULL,
    actual_nights      INTEGER NOT NULL,
    room_revenue_inr   REAL NOT NULL,
    incidental_inr     REAL NOT NULL DEFAULT 0,
    total_folio_inr    REAL NOT NULL,
    currency_orig      TEXT NOT NULL,
    fx_rate_used       REAL NOT NULL,
    record_hash        TEXT NOT NULL,
    source_updated_at  TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    loaded_at          TEXT NOT NULL,
    FOREIGN KEY (property_sk) REFERENCES dim_property(property_sk),
    FOREIGN KEY (room_type_sk) REFERENCES dim_room_type(room_type_sk),
    FOREIGN KEY (guest_sk) REFERENCES dim_guest(guest_sk)
);

CREATE TABLE IF NOT EXISTS fact_reviews (
    review_id          TEXT PRIMARY KEY,
    booking_id         TEXT NOT NULL,
    review_date_key    INTEGER NOT NULL,
    property_sk        INTEGER NOT NULL,
    guest_sk           INTEGER NOT NULL,
    rating             REAL NOT NULL,
    cleanliness_score  REAL,
    service_score      REAL,
    value_score        REAL,
    review_text        TEXT,
    sentiment_bucket   TEXT NOT NULL,
    record_hash        TEXT NOT NULL,
    source_updated_at  TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    loaded_at          TEXT NOT NULL,
    FOREIGN KEY (property_sk) REFERENCES dim_property(property_sk),
    FOREIGN KEY (guest_sk) REFERENCES dim_guest(guest_sk)
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_quarantine_batch ON quarantine_records (batch_id, run_date, source_table);
CREATE INDEX IF NOT EXISTS idx_stg_bookings_batch ON stg_bookings (batch_id, dq_status, booking_id);
CREATE INDEX IF NOT EXISTS idx_stg_inventory_batch ON stg_room_inventory (batch_id, dq_status, property_code);
CREATE INDEX IF NOT EXISTS idx_stg_stays_batch ON stg_guest_stays (batch_id, dq_status, stay_id);
CREATE INDEX IF NOT EXISTS idx_stg_reviews_batch ON stg_reviews (batch_id, dq_status, review_id);
CREATE INDEX IF NOT EXISTS idx_dim_guest_email ON dim_guest (email_norm);
CREATE INDEX IF NOT EXISTS idx_dim_guest_phone ON dim_guest (phone_norm);
CREATE INDEX IF NOT EXISTS idx_fact_bookings_prop_date ON fact_bookings (property_sk, booking_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_bookings_batch ON fact_bookings (batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_inv_prop_date ON fact_room_inventory (property_sk, snapshot_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_inv_batch ON fact_room_inventory (batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_stays_prop_date ON fact_guest_stays (property_sk, checkin_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_stays_booking ON fact_guest_stays (booking_id);
CREATE INDEX IF NOT EXISTS idx_fact_stays_batch ON fact_guest_stays (batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_reviews_prop_date ON fact_reviews (property_sk, review_date_key);
CREATE INDEX IF NOT EXISTS idx_fact_reviews_batch ON fact_reviews (batch_id);
