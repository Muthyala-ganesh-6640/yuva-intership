"""Dimension resolution (guest deduplication, room mapping) and idempotent fact upserts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from hotel_etl.config import PipelineConfig
from hotel_etl.db import WarehouseDB


@dataclass
class LoadSummary:
    batch_id: str
    run_date: str
    guests_resolved: int = 0
    facts_upserted: dict[str, int] = field(default_factory=dict)

    @property
    def total_loaded(self) -> int:
        return sum(self.facts_upserted.values())


def _norm_currency_sql(col: str) -> str:
    return (
        f"CASE WHEN UPPER(TRIM({col})) IN ('INR', 'RS.', 'RS', 'RUPEES') THEN 'INR' "
        f"ELSE UPPER(TRIM({col})) END"
    )


def _date_key_sql(col: str) -> str:
    if True:
        return f"CAST(REPLACE({col}, '-', '') AS INTEGER)"


def _nights_sql(db: WarehouseDB, checkin_col: str, checkout_col: str) -> str:
    if db.backend == "sqlite":
        return f"MAX(1, CAST(julianday({checkout_col}) - julianday({checkin_col}) AS INTEGER))"
    return f"GREATEST(1, ({checkout_col}::date - {checkin_col}::date))"


def _round2(db: WarehouseDB, expr: str) -> str:
    if db.backend == "sqlite":
        return f"ROUND({expr}, 2)"
    return f"ROUND(({expr})::numeric, 2)"


def _resolve_guests(db: WarehouseDB, conn: Any, batch_id: str) -> int:
    """Deduplicate guest profiles via canonical email/phone and populate dim_guest + id_map."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    st_bk = db.tbl("staging", "bookings")
    st_stays = db.tbl("staging", "guest_stays")
    st_rev = db.tbl("staging", "reviews")
    dim_g = db.tbl("dw", "dim_guest")
    dim_gmap = db.tbl("dw", "dim_guest_id_map")

    if db.backend == "sqlite":
        phone_digits = "REPLACE(REPLACE(REPLACE(REPLACE(TRIM(COALESCE(guest_phone,'')), '-', ''), '+', ''), ' ', ''), '.', '')"
        phone_norm_expr = (
            f"CASE WHEN LENGTH({phone_digits}) >= 10 "
            f"THEN SUBSTR({phone_digits}, LENGTH({phone_digits}) - 9, 10) "
            f"ELSE NULLIF({phone_digits}, '') END"
        )
        name_clean = "TRIM(REPLACE(REPLACE(COALESCE(guest_name, 'Unknown Guest'), '  ', ' '), '  ', ' '))"
    else:
        phone_digits = "REGEXP_REPLACE(COALESCE(guest_phone, ''), '[^0-9]', '', 'g')"
        phone_norm_expr = (
            f"CASE WHEN LENGTH({phone_digits}) >= 10 "
            f"THEN RIGHT({phone_digits}, 10) "
            f"ELSE NULLIF({phone_digits}, '') END"
        )
        name_clean = "REGEXP_REPLACE(TRIM(COALESCE(guest_name, 'Unknown Guest')), '\\s+', ' ', 'g')"

    email_norm_expr = "NULLIF(LOWER(TRIM(COALESCE(guest_email, ''))), '')"
    canon_key_expr = (
        f"COALESCE("
        f"CASE WHEN {email_norm_expr} IS NOT NULL THEN 'email:' || {email_norm_expr} END, "
        f"CASE WHEN {phone_norm_expr} IS NOT NULL THEN 'phone:' || {phone_norm_expr} END, "
        f"'id:' || guest_id)"
    )

    # 1. Upsert canonical golden guest profiles from valid bookings in batch
    upsert_guest_sql = f"""
        INSERT INTO {dim_g} (
            canonical_guest_key, full_name, email_norm, phone_norm, city, loyalty_tier, first_seen_at, updated_at
        )
        SELECT
            canonical_guest_key,
            MAX(full_name) AS full_name,
            MAX(email_norm) AS email_norm,
            MAX(phone_norm) AS phone_norm,
            MAX(city) AS city,
            MAX(loyalty_tier) AS loyalty_tier,
            {p} AS first_seen_at,
            {p} AS updated_at
        FROM (
            SELECT
                {canon_key_expr} AS canonical_guest_key,
                {name_clean} AS full_name,
                {email_norm_expr} AS email_norm,
                {phone_norm_expr} AS phone_norm,
                guest_city AS city,
                COALESCE(loyalty_tier, 'Bronze') AS loyalty_tier
            FROM {st_bk}
            WHERE batch_id = {p} AND dq_status = 'VALID'
        ) src
        GROUP BY canonical_guest_key
        ON CONFLICT (canonical_guest_key) DO UPDATE SET
            full_name = COALESCE(EXCLUDED.full_name, {dim_g}.full_name),
            phone_norm = COALESCE(EXCLUDED.phone_norm, {dim_g}.phone_norm),
            city = COALESCE(EXCLUDED.city, {dim_g}.city),
            loyalty_tier = EXCLUDED.loyalty_tier,
            updated_at = EXCLUDED.updated_at
    """
    cur = db.execute(conn, upsert_guest_sql, (now_iso, now_iso, batch_id))
    resolved = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0

    # 2. Map every source_guest_id seen in bookings to its golden guest_sk
    map_sql = f"""
        INSERT INTO {dim_gmap} (source_guest_id, canonical_guest_key, guest_sk, updated_at)
        SELECT DISTINCT
            b.guest_id,
            {canon_key_expr.replace('guest_email', 'b.guest_email').replace('guest_phone', 'b.guest_phone').replace('guest_id', 'b.guest_id')} AS canonical_guest_key,
            g.guest_sk,
            {p}
        FROM {st_bk} b
        JOIN {dim_g} g
          ON g.canonical_guest_key = {canon_key_expr.replace('guest_email', 'b.guest_email').replace('guest_phone', 'b.guest_phone').replace('guest_id', 'b.guest_id')}
        WHERE b.batch_id = {p} AND b.dq_status = 'VALID'
        ON CONFLICT (source_guest_id) DO UPDATE SET
            canonical_guest_key = EXCLUDED.canonical_guest_key,
            guest_sk = EXCLUDED.guest_sk,
            updated_at = EXCLUDED.updated_at
    """
    db.execute(conn, map_sql, (now_iso, batch_id))

    # 3. Fallback for any guest_id appearing only in stays or reviews
    for st_tbl in (st_stays, st_rev):
        fb_guest_sql = f"""
            INSERT INTO {dim_g} (canonical_guest_key, full_name, loyalty_tier, first_seen_at, updated_at)
            SELECT DISTINCT 'id:' || s.guest_id, 'Guest ' || s.guest_id, 'Bronze', {p}, {p}
            FROM {st_tbl} s
            WHERE s.batch_id = {p} AND s.dq_status = 'VALID' AND s.guest_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM {dim_gmap} gm WHERE gm.source_guest_id = s.guest_id)
            ON CONFLICT (canonical_guest_key) DO NOTHING
        """
        db.execute(conn, fb_guest_sql, (now_iso, now_iso, batch_id))

        fb_map_sql = f"""
            INSERT INTO {dim_gmap} (source_guest_id, canonical_guest_key, guest_sk, updated_at)
            SELECT DISTINCT s.guest_id, g.canonical_guest_key, g.guest_sk, {p}
            FROM {st_tbl} s
            JOIN {dim_g} g ON g.canonical_guest_key = 'id:' || s.guest_id
            WHERE s.batch_id = {p} AND s.dq_status = 'VALID' AND s.guest_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM {dim_gmap} gm WHERE gm.source_guest_id = s.guest_id)
            ON CONFLICT (source_guest_id) DO NOTHING
        """
        db.execute(conn, fb_map_sql, (now_iso, batch_id))

    return resolved


def load_dimensions_and_facts(
    cfg: PipelineConfig,
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date: str,
) -> LoadSummary:
    """Resolve dimensions and perform idempotent upserts into all 4 fact tables."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    summary = LoadSummary(batch_id=batch_id, run_date=run_date)

    summary.guests_resolved = _resolve_guests(db, conn, batch_id)

    st_bk = db.tbl("staging", "bookings")
    st_inv = db.tbl("staging", "room_inventory")
    st_stays = db.tbl("staging", "guest_stays")
    st_rev = db.tbl("staging", "reviews")

    dim_prop = db.tbl("dw", "dim_property")
    dim_rt = db.tbl("dw", "dim_room_type")
    ref_rt = db.tbl("dw", "ref_room_type_mapping")
    dim_gmap = db.tbl("dw", "dim_guest_id_map")
    dim_fx = db.tbl("dw", "dim_fx_rate")

    fact_bk = db.tbl("dw", "fact_bookings")
    fact_inv = db.tbl("dw", "fact_room_inventory")
    fact_stays = db.tbl("dw", "fact_guest_stays")
    fact_rev = db.tbl("dw", "fact_reviews")

    curr_bk = _norm_currency_sql("st.currency")
    nights_bk = _nights_sql(db, "st.checkin_date", "st.checkout_date")
    fx_date_bk = "st.booking_date" if db.backend == "sqlite" else "st.booking_date::date"

    bk_conflict = "(booking_id)" if db.backend == "sqlite" else "(booking_id, booking_date_key)"
    bk_sql = f"""
        INSERT INTO {fact_bk} (
            booking_id, booking_date_key, checkin_date_key, checkout_date_key,
            property_sk, room_type_sk, guest_sk, channel, booking_status,
            rooms_booked, nights, rate_orig, currency_orig, fx_rate_used,
            gross_amount_inr, discount_inr, net_amount_inr,
            record_hash, source_updated_at, batch_id, loaded_at
        )
        SELECT
            st.booking_id,
            {_date_key_sql('st.booking_date')},
            {_date_key_sql('st.checkin_date')},
            {_date_key_sql('st.checkout_date')},
            dp.property_sk,
            dr.room_type_sk,
            gm.guest_sk,
            st.channel,
            st.booking_status,
            st.rooms_booked,
            {nights_bk} AS nights,
            st.rate_amount,
            {curr_bk} AS currency_orig,
            fx.rate AS fx_rate_used,
            {_round2(db, f'st.rate_amount * {nights_bk} * st.rooms_booked * fx.rate')} AS gross_amount_inr,
            {_round2(db, 'COALESCE(st.discount_amount, 0) * fx.rate')} AS discount_inr,
            {_round2(db, f'(st.rate_amount * {nights_bk} * st.rooms_booked - COALESCE(st.discount_amount, 0)) * fx.rate')} AS net_amount_inr,
            st.record_hash,
            st.source_updated_at,
            st.batch_id,
            {p}
        FROM {st_bk} st
        JOIN {dim_prop} dp ON dp.property_code = st.property_code
        JOIN {ref_rt} rm ON rm.property_code = st.property_code AND rm.raw_room_type = st.raw_room_type
        JOIN {dim_rt} dr ON dr.canonical_code = rm.canonical_code
        JOIN {dim_gmap} gm ON gm.source_guest_id = st.guest_id
        JOIN {dim_fx} fx ON fx.fx_date = {fx_date_bk} AND fx.from_currency = {curr_bk} AND fx.to_currency = 'INR'
        WHERE st.batch_id = {p} AND st.dq_status = 'VALID'
        ON CONFLICT {bk_conflict} DO UPDATE SET
            checkin_date_key = EXCLUDED.checkin_date_key,
            checkout_date_key = EXCLUDED.checkout_date_key,
            property_sk = EXCLUDED.property_sk,
            room_type_sk = EXCLUDED.room_type_sk,
            guest_sk = EXCLUDED.guest_sk,
            channel = EXCLUDED.channel,
            booking_status = EXCLUDED.booking_status,
            rooms_booked = EXCLUDED.rooms_booked,
            nights = EXCLUDED.nights,
            rate_orig = EXCLUDED.rate_orig,
            currency_orig = EXCLUDED.currency_orig,
            fx_rate_used = EXCLUDED.fx_rate_used,
            gross_amount_inr = EXCLUDED.gross_amount_inr,
            discount_inr = EXCLUDED.discount_inr,
            net_amount_inr = EXCLUDED.net_amount_inr,
            record_hash = EXCLUDED.record_hash,
            source_updated_at = EXCLUDED.source_updated_at,
            batch_id = EXCLUDED.batch_id,
            loaded_at = EXCLUDED.loaded_at
    """
    cur_bk = db.execute(conn, bk_sql, (now_iso, batch_id))
    summary.facts_upserted["bookings"] = cur_bk.rowcount if cur_bk.rowcount and cur_bk.rowcount >= 0 else 0

    # 2. Fact Room Inventory
    curr_inv = _norm_currency_sql("st.currency")
    fx_date_inv = "st.snapshot_date" if db.backend == "sqlite" else "st.snapshot_date::date"
    inv_conflict = "(inventory_nk)" if db.backend == "sqlite" else "(inventory_nk, snapshot_date_key)"
    inv_sql = f"""
        INSERT INTO {fact_inv} (
            inventory_nk, snapshot_date_key, property_sk, room_type_sk,
            total_rooms, available_rooms, sold_rooms, blocked_rooms,
            occupancy_pct, adr_orig, currency_orig, fx_rate_used, adr_inr,
            record_hash, source_updated_at, batch_id, loaded_at
        )
        SELECT
            dp.property_code || '|' || dr.canonical_code || '|' || st.run_date || '|' || st.snapshot_date AS inventory_nk,
            {_date_key_sql('st.snapshot_date')},
            dp.property_sk,
            dr.room_type_sk,
            st.total_rooms,
            st.available_rooms,
            st.sold_rooms,
            COALESCE(st.blocked_rooms, 0),
            {_round2(db, '(st.sold_rooms * 100.0) / st.total_rooms')} AS occupancy_pct,
            st.adr_amount,
            {curr_inv},
            fx.rate,
            {_round2(db, 'st.adr_amount * fx.rate')} AS adr_inr,
            st.record_hash,
            st.source_updated_at,
            st.batch_id,
            {p}
        FROM {st_inv} st
        JOIN {dim_prop} dp ON dp.property_code = st.property_code
        JOIN {ref_rt} rm ON rm.property_code = st.property_code AND rm.raw_room_type = st.raw_room_type
        JOIN {dim_rt} dr ON dr.canonical_code = rm.canonical_code
        JOIN {dim_fx} fx ON fx.fx_date = {fx_date_inv} AND fx.from_currency = {curr_inv} AND fx.to_currency = 'INR'
        WHERE st.batch_id = {p} AND st.dq_status = 'VALID'
        ON CONFLICT {inv_conflict} DO UPDATE SET
            total_rooms = EXCLUDED.total_rooms,
            available_rooms = EXCLUDED.available_rooms,
            sold_rooms = EXCLUDED.sold_rooms,
            blocked_rooms = EXCLUDED.blocked_rooms,
            occupancy_pct = EXCLUDED.occupancy_pct,
            adr_orig = EXCLUDED.adr_orig,
            currency_orig = EXCLUDED.currency_orig,
            fx_rate_used = EXCLUDED.fx_rate_used,
            adr_inr = EXCLUDED.adr_inr,
            record_hash = EXCLUDED.record_hash,
            source_updated_at = EXCLUDED.source_updated_at,
            batch_id = EXCLUDED.batch_id,
            loaded_at = EXCLUDED.loaded_at
    """
    cur_inv = db.execute(conn, inv_sql, (now_iso, batch_id))
    summary.facts_upserted["room_inventory"] = cur_inv.rowcount if cur_inv.rowcount and cur_inv.rowcount >= 0 else 0

    # 3. Fact Guest Stays
    curr_st = _norm_currency_sql("st.currency")
    fx_date_st = "st.checkin_date" if db.backend == "sqlite" else "st.checkin_date::date"
    stays_conflict = "(stay_id)" if db.backend == "sqlite" else "(stay_id, checkin_date_key)"
    stays_sql = f"""
        INSERT INTO {fact_stays} (
            stay_id, booking_id, checkin_date_key, checkout_date_key,
            property_sk, room_type_sk, guest_sk, stay_status, actual_nights,
            room_revenue_inr, incidental_inr, total_folio_inr,
            currency_orig, fx_rate_used, record_hash, source_updated_at, batch_id, loaded_at
        )
        SELECT
            st.stay_id,
            st.booking_id,
            {_date_key_sql('st.checkin_date')},
            {_date_key_sql('st.checkout_date')},
            dp.property_sk,
            dr.room_type_sk,
            gm.guest_sk,
            st.stay_status,
            st.actual_nights,
            {_round2(db, 'st.room_revenue * fx.rate')},
            {_round2(db, 'COALESCE(st.incidental_charges, 0) * fx.rate')},
            {_round2(db, '(st.room_revenue + COALESCE(st.incidental_charges, 0)) * fx.rate')},
            {curr_st},
            fx.rate,
            st.record_hash,
            st.source_updated_at,
            st.batch_id,
            {p}
        FROM {st_stays} st
        JOIN {dim_prop} dp ON dp.property_code = st.property_code
        JOIN {ref_rt} rm ON rm.property_code = st.property_code AND rm.raw_room_type = st.raw_room_type
        JOIN {dim_rt} dr ON dr.canonical_code = rm.canonical_code
        JOIN {dim_gmap} gm ON gm.source_guest_id = st.guest_id
        JOIN {dim_fx} fx ON fx.fx_date = {fx_date_st} AND fx.from_currency = {curr_st} AND fx.to_currency = 'INR'
        WHERE st.batch_id = {p} AND st.dq_status = 'VALID'
        ON CONFLICT {stays_conflict} DO UPDATE SET
            booking_id = EXCLUDED.booking_id,
            checkout_date_key = EXCLUDED.checkout_date_key,
            property_sk = EXCLUDED.property_sk,
            room_type_sk = EXCLUDED.room_type_sk,
            guest_sk = EXCLUDED.guest_sk,
            stay_status = EXCLUDED.stay_status,
            actual_nights = EXCLUDED.actual_nights,
            room_revenue_inr = EXCLUDED.room_revenue_inr,
            incidental_inr = EXCLUDED.incidental_inr,
            total_folio_inr = EXCLUDED.total_folio_inr,
            currency_orig = EXCLUDED.currency_orig,
            fx_rate_used = EXCLUDED.fx_rate_used,
            record_hash = EXCLUDED.record_hash,
            source_updated_at = EXCLUDED.source_updated_at,
            batch_id = EXCLUDED.batch_id,
            loaded_at = EXCLUDED.loaded_at
    """
    cur_stays = db.execute(conn, stays_sql, (now_iso, batch_id))
    summary.facts_upserted["guest_stays"] = cur_stays.rowcount if cur_stays.rowcount and cur_stays.rowcount >= 0 else 0

    # 4. Fact Reviews
    rev_conflict = "(review_id)" if db.backend == "sqlite" else "(review_id, review_date_key)"
    rev_sql = f"""
        INSERT INTO {fact_rev} (
            review_id, booking_id, review_date_key, property_sk, guest_sk,
            rating, cleanliness_score, service_score, value_score, review_text,
            sentiment_bucket, record_hash, source_updated_at, batch_id, loaded_at
        )
        SELECT
            st.review_id,
            st.booking_id,
            {_date_key_sql('st.review_date')},
            dp.property_sk,
            gm.guest_sk,
            st.rating,
            st.cleanliness_score,
            st.service_score,
            st.value_score,
            st.review_text,
            CASE
                WHEN st.rating >= 4.0 THEN 'POSITIVE'
                WHEN st.rating >= 3.0 THEN 'NEUTRAL'
                ELSE 'NEGATIVE'
            END AS sentiment_bucket,
            st.record_hash,
            st.source_updated_at,
            st.batch_id,
            {p}
        FROM {st_rev} st
        JOIN {dim_prop} dp ON dp.property_code = st.property_code
        JOIN {dim_gmap} gm ON gm.source_guest_id = st.guest_id
        WHERE st.batch_id = {p} AND st.dq_status = 'VALID'
        ON CONFLICT {rev_conflict} DO UPDATE SET
            booking_id = EXCLUDED.booking_id,
            property_sk = EXCLUDED.property_sk,
            guest_sk = EXCLUDED.guest_sk,
            rating = EXCLUDED.rating,
            cleanliness_score = EXCLUDED.cleanliness_score,
            service_score = EXCLUDED.service_score,
            value_score = EXCLUDED.value_score,
            review_text = EXCLUDED.review_text,
            sentiment_bucket = EXCLUDED.sentiment_bucket,
            record_hash = EXCLUDED.record_hash,
            source_updated_at = EXCLUDED.source_updated_at,
            batch_id = EXCLUDED.batch_id,
            loaded_at = EXCLUDED.loaded_at
    """
    cur_rev = db.execute(conn, rev_sql, (now_iso, batch_id))
    summary.facts_upserted["reviews"] = cur_rev.rowcount if cur_rev.rowcount and cur_rev.rowcount >= 0 else 0

    return summary
