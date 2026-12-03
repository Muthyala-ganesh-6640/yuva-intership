-- ============================================================================
-- Guwahati OTA Analytics Warehouse - Range-Partitioned Fact Tables
-- ============================================================================

-- 1. Bookings Fact (Range-partitioned by booking_date_key YYYYMMDD)
CREATE TABLE IF NOT EXISTS dw.fact_bookings (
    booking_id         VARCHAR(64) NOT NULL,
    booking_date_key   INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    checkin_date_key   INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    checkout_date_key  INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    property_sk        INTEGER NOT NULL REFERENCES dw.dim_property(property_sk),
    room_type_sk       INTEGER NOT NULL REFERENCES dw.dim_room_type(room_type_sk),
    guest_sk           BIGINT NOT NULL REFERENCES dw.dim_guest(guest_sk),
    channel            VARCHAR(40) NOT NULL,
    booking_status     VARCHAR(32) NOT NULL,
    rooms_booked       INTEGER NOT NULL,
    nights             INTEGER NOT NULL,
    rate_orig          NUMERIC(14,2) NOT NULL,
    currency_orig      VARCHAR(10) NOT NULL,
    fx_rate_used       NUMERIC(12,6) NOT NULL,
    gross_amount_inr   NUMERIC(14,2) NOT NULL,
    discount_inr       NUMERIC(14,2) NOT NULL DEFAULT 0,
    net_amount_inr     NUMERIC(14,2) NOT NULL,
    record_hash        CHAR(64) NOT NULL,
    source_updated_at  TIMESTAMPTZ NOT NULL,
    batch_id           VARCHAR(64) NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (booking_id, booking_date_key)
) PARTITION BY RANGE (booking_date_key);

-- 2. Room Inventory Snapshot Fact (Range-partitioned by snapshot_date_key)
CREATE TABLE IF NOT EXISTS dw.fact_room_inventory (
    inventory_nk       VARCHAR(128) NOT NULL,
    snapshot_date_key  INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    property_sk        INTEGER NOT NULL REFERENCES dw.dim_property(property_sk),
    room_type_sk       INTEGER NOT NULL REFERENCES dw.dim_room_type(room_type_sk),
    total_rooms        INTEGER NOT NULL,
    available_rooms    INTEGER NOT NULL,
    sold_rooms         INTEGER NOT NULL,
    blocked_rooms      INTEGER NOT NULL DEFAULT 0,
    occupancy_pct      NUMERIC(6,2) NOT NULL,
    adr_orig           NUMERIC(14,2) NOT NULL,
    currency_orig      VARCHAR(10) NOT NULL,
    fx_rate_used       NUMERIC(12,6) NOT NULL,
    adr_inr            NUMERIC(14,2) NOT NULL,
    record_hash        CHAR(64) NOT NULL,
    source_updated_at  TIMESTAMPTZ NOT NULL,
    batch_id           VARCHAR(64) NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (inventory_nk, snapshot_date_key)
) PARTITION BY RANGE (snapshot_date_key);

-- 3. Guest Stays Fact (Range-partitioned by checkin_date_key)
CREATE TABLE IF NOT EXISTS dw.fact_guest_stays (
    stay_id            VARCHAR(64) NOT NULL,
    booking_id         VARCHAR(64) NOT NULL,
    checkin_date_key   INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    checkout_date_key  INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    property_sk        INTEGER NOT NULL REFERENCES dw.dim_property(property_sk),
    room_type_sk       INTEGER NOT NULL REFERENCES dw.dim_room_type(room_type_sk),
    guest_sk           BIGINT NOT NULL REFERENCES dw.dim_guest(guest_sk),
    stay_status        VARCHAR(32) NOT NULL,
    actual_nights      INTEGER NOT NULL,
    room_revenue_inr   NUMERIC(14,2) NOT NULL,
    incidental_inr     NUMERIC(14,2) NOT NULL DEFAULT 0,
    total_folio_inr    NUMERIC(14,2) NOT NULL,
    currency_orig      VARCHAR(10) NOT NULL,
    fx_rate_used       NUMERIC(12,6) NOT NULL,
    record_hash        CHAR(64) NOT NULL,
    source_updated_at  TIMESTAMPTZ NOT NULL,
    batch_id           VARCHAR(64) NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (stay_id, checkin_date_key)
) PARTITION BY RANGE (checkin_date_key);

-- 4. Reviews Fact (Range-partitioned by review_date_key)
CREATE TABLE IF NOT EXISTS dw.fact_reviews (
    review_id          VARCHAR(64) NOT NULL,
    booking_id         VARCHAR(64) NOT NULL,
    review_date_key    INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    property_sk        INTEGER NOT NULL REFERENCES dw.dim_property(property_sk),
    guest_sk           BIGINT NOT NULL REFERENCES dw.dim_guest(guest_sk),
    rating             NUMERIC(4,2) NOT NULL,
    cleanliness_score  NUMERIC(4,2),
    service_score      NUMERIC(4,2),
    value_score        NUMERIC(4,2),
    review_text        TEXT,
    sentiment_bucket   VARCHAR(16) NOT NULL,
    record_hash        CHAR(64) NOT NULL,
    source_updated_at  TIMESTAMPTZ NOT NULL,
    batch_id           VARCHAR(64) NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (review_id, review_date_key)
) PARTITION BY RANGE (review_date_key);

-- Monthly partitions for 2025-2027 + Default catch-all partitions
CREATE OR REPLACE FUNCTION dw.ensure_monthly_partitions(p_year INT)
RETURNS VOID AS $$
DECLARE
    m INT;
    start_key INT;
    end_key INT;
    suffix TEXT;
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['fact_bookings', 'fact_room_inventory', 'fact_guest_stays', 'fact_reviews']
    LOOP
        FOR m IN 1..12 LOOP
            start_key := p_year * 10000 + m * 100 + 1;
            IF m = 12 THEN
                end_key := (p_year + 1) * 10000 + 101;
            ELSE
                end_key := p_year * 10000 + (m + 1) * 100 + 1;
            END IF;
            suffix := format('%s_%s_%s', tbl, p_year, lpad(m::TEXT, 2, '0'));
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS dw.%I PARTITION OF dw.%I FOR VALUES FROM (%s) TO (%s) WITH (fillfactor = 90)',
                suffix, tbl, start_key, end_key
            );
        END LOOP;
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS dw.%I PARTITION OF dw.%I DEFAULT WITH (fillfactor = 90)',
            tbl || '_default', tbl
        );
    END LOOP;
END;
$$ LANGUAGE plpgsql;

SELECT dw.ensure_monthly_partitions(2025);
SELECT dw.ensure_monthly_partitions(2026);
SELECT dw.ensure_monthly_partitions(2027);
SELECT dw.ensure_monthly_partitions(2028);
SELECT dw.ensure_monthly_partitions(2029);
