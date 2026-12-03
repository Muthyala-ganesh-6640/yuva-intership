-- ============================================================================
-- Guwahati OTA Analytics Warehouse - Conformed Dimension Tables (Star Schema)
-- ============================================================================

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key          INTEGER PRIMARY KEY, -- YYYYMMDD
    full_date         DATE NOT NULL UNIQUE,
    year              SMALLINT NOT NULL,
    quarter           SMALLINT NOT NULL,
    month             SMALLINT NOT NULL,
    month_name        VARCHAR(16) NOT NULL,
    day_of_month      SMALLINT NOT NULL,
    day_of_week       SMALLINT NOT NULL, -- 0=Mon .. 6=Sun
    day_name          VARCHAR(16) NOT NULL,
    is_weekend        BOOLEAN NOT NULL,
    is_holiday_assam  BOOLEAN NOT NULL DEFAULT FALSE,
    season            VARCHAR(24) NOT NULL -- 'Winter Peak' | 'Bihu Festive' | 'Monsoon' | 'Regular'
);

CREATE TABLE IF NOT EXISTS dw.dim_property (
    property_sk       SERIAL PRIMARY KEY,
    property_code     VARCHAR(32) NOT NULL UNIQUE,
    property_name     VARCHAR(120) NOT NULL,
    neighborhood      VARCHAR(80) NOT NULL,
    city              VARCHAR(64) NOT NULL DEFAULT 'Guwahati',
    star_rating       NUMERIC(2,1) NOT NULL,
    total_rooms       INTEGER NOT NULL,
    is_active         BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dw.dim_room_type (
    room_type_sk      SERIAL PRIMARY KEY,
    canonical_code    VARCHAR(32) NOT NULL UNIQUE,
    canonical_name    VARCHAR(80) NOT NULL,
    tier_rank         SMALLINT NOT NULL,
    max_occupancy     SMALLINT NOT NULL,
    has_ac            BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dw.ref_room_type_mapping (
    property_code     VARCHAR(32) NOT NULL,
    raw_room_type     VARCHAR(100) NOT NULL,
    canonical_code    VARCHAR(32) NOT NULL REFERENCES dw.dim_room_type(canonical_code),
    PRIMARY KEY (property_code, raw_room_type)
);

CREATE TABLE IF NOT EXISTS dw.dim_guest (
    guest_sk            BIGSERIAL PRIMARY KEY,
    canonical_guest_key VARCHAR(128) NOT NULL UNIQUE,
    full_name           VARCHAR(150) NOT NULL,
    email_norm          VARCHAR(150),
    phone_norm          VARCHAR(24),
    city                VARCHAR(80),
    loyalty_tier        VARCHAR(24) NOT NULL DEFAULT 'Bronze',
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dw.dim_guest_id_map (
    source_guest_id     VARCHAR(64) PRIMARY KEY,
    canonical_guest_key VARCHAR(128) NOT NULL,
    guest_sk            BIGINT NOT NULL REFERENCES dw.dim_guest(guest_sk),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dw.dim_fx_rate (
    fx_date           DATE NOT NULL,
    from_currency     VARCHAR(10) NOT NULL,
    to_currency       VARCHAR(10) NOT NULL,
    rate              NUMERIC(12,6) NOT NULL,
    source            VARCHAR(40) NOT NULL DEFAULT 'RBI_REF',
    PRIMARY KEY (fx_date, from_currency, to_currency)
);
