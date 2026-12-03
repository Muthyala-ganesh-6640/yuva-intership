-- ============================================================================
-- Guwahati OTA Analytics Warehouse - Performance Indexes & Tuning
-- ============================================================================

-- Staging lookup indexes for fast batch filtering & deduplication
CREATE INDEX IF NOT EXISTS idx_stg_bookings_batch
    ON staging.bookings (batch_id, dq_status, booking_id);
CREATE INDEX IF NOT EXISTS idx_stg_inventory_batch
    ON staging.room_inventory (batch_id, dq_status, property_code, raw_room_type, snapshot_date);
CREATE INDEX IF NOT EXISTS idx_stg_stays_batch
    ON staging.guest_stays (batch_id, dq_status, stay_id);
CREATE INDEX IF NOT EXISTS idx_stg_reviews_batch
    ON staging.reviews (batch_id, dq_status, review_id);

-- Dimension lookup indexes for guest entity resolution & FX joins
CREATE INDEX IF NOT EXISTS idx_dim_guest_email ON dw.dim_guest (email_norm);
CREATE INDEX IF NOT EXISTS idx_dim_guest_phone ON dw.dim_guest (phone_norm);
CREATE INDEX IF NOT EXISTS idx_dim_guest_map_sk ON dw.dim_guest_id_map (guest_sk);

-- Fact query & reconciliation indexes (B-tree for selective predicates, BRIN for append/load time)
CREATE INDEX IF NOT EXISTS idx_fact_bookings_prop_date
    ON dw.fact_bookings (property_sk, booking_date_key) INCLUDE (net_amount_inr, rooms_booked);
CREATE INDEX IF NOT EXISTS idx_fact_bookings_guest
    ON dw.fact_bookings (guest_sk);
CREATE INDEX IF NOT EXISTS idx_fact_bookings_batch
    ON dw.fact_bookings (batch_id);
CREATE INDEX IF NOT EXISTS idx_fact_bookings_loaded_brin
    ON dw.fact_bookings USING brin (loaded_at);

CREATE INDEX IF NOT EXISTS idx_fact_inv_prop_date
    ON dw.fact_room_inventory (property_sk, snapshot_date_key) INCLUDE (available_rooms, sold_rooms, adr_inr);
CREATE INDEX IF NOT EXISTS idx_fact_inv_batch
    ON dw.fact_room_inventory (batch_id);

CREATE INDEX IF NOT EXISTS idx_fact_stays_prop_date
    ON dw.fact_guest_stays (property_sk, checkin_date_key) INCLUDE (total_folio_inr);
CREATE INDEX IF NOT EXISTS idx_fact_stays_booking
    ON dw.fact_guest_stays (booking_id);
CREATE INDEX IF NOT EXISTS idx_fact_stays_batch
    ON dw.fact_guest_stays (batch_id);

CREATE INDEX IF NOT EXISTS idx_fact_reviews_prop_date
    ON dw.fact_reviews (property_sk, review_date_key) INCLUDE (rating);
CREATE INDEX IF NOT EXISTS idx_fact_reviews_booking
    ON dw.fact_reviews (booking_id);
CREATE INDEX IF NOT EXISTS idx_fact_reviews_batch
    ON dw.fact_reviews (batch_id);
