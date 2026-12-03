"""Automated set-based data quality checks and quarantine routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from hotel_etl.alerting import emit_alert
from hotel_etl.config import PipelineConfig
from hotel_etl.db import WarehouseDB


@dataclass
class DQSummary:
    batch_id: str
    run_date: str
    total_checked: int = 0
    total_quarantined: int = 0
    quarantined_by_reason: dict[str, int] = field(default_factory=dict)
    checks_failed: int = 0


def _mark_and_record(
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date: str,
    table_label: str,
    stg_tbl: str,
    check_name: str,
    reason_code: str,
    where_predicate: str,
    total_in_table: int,
    webhook_url: str | None,
) -> int:
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    upd_sql = (
        f"UPDATE {stg_tbl} "
        f"SET dq_status = 'QUARANTINED', dq_reason = {p} "
        f"WHERE batch_id = {p} AND dq_status = 'PENDING' AND ({where_predicate})"
    )
    cur = db.execute(conn, upd_sql, (reason_code, batch_id))
    failed_cnt = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0

    status = "FAIL" if failed_cnt > 0 else "PASS"
    dq_tbl = db.tbl("meta", "dq_results")
    db.execute(
        conn,
        f"INSERT INTO {dq_tbl} "
        "(batch_id, run_date, table_name, check_name, status, failed_count, total_count, threshold, details, checked_at) "
        f"VALUES ({p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p})",
        (
            batch_id, run_date, table_label, check_name, status,
            failed_cnt, total_in_table, "0 failed rows",
            f"reason_code={reason_code}" if failed_cnt else "ok",
            now_iso,
        ),
    )

    if failed_cnt > 0:
        emit_alert(
            db, conn, batch_id, run_date,
            severity="WARNING",
            alert_type=f"DQ_{check_name.upper()}",
            message=f"{table_label}: {failed_cnt} rows failed check '{check_name}' ({reason_code})",
            payload={"table": table_label, "check": check_name, "reason_code": reason_code, "failed_count": failed_cnt},
            webhook_url=webhook_url,
        )
    return failed_cnt


def _dedup_in_batch(
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date: str,
    table_label: str,
    stg_tbl: str,
    nk_expr: str,
    total_in_table: int,
    webhook_url: str | None,
) -> int:
    """Quarantine older/lower-stg_id duplicate natural keys within the same batch."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()

    # Keep the latest record per natural key (highest source_updated_at, tie-broken by stg_id)
    dedup_sql = (
        f"UPDATE {stg_tbl} "
        f"SET dq_status = 'QUARANTINED', dq_reason = 'DUPLICATE_IN_BATCH' "
        f"WHERE batch_id = {p} AND dq_status = 'PENDING' "
        f"AND stg_id NOT IN ("
        f"  SELECT keep_id FROM ("
        f"    SELECT stg_id AS keep_id, "
        f"           ROW_NUMBER() OVER (PARTITION BY {nk_expr} ORDER BY source_updated_at DESC, stg_id DESC) AS rn "
        f"    FROM {stg_tbl} "
        f"    WHERE batch_id = {p} AND dq_status = 'PENDING'"
        f"  ) ranked WHERE rn = 1"
        f")"
    )
    cur = db.execute(conn, dedup_sql, (batch_id, batch_id))
    failed_cnt = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0

    status = "FAIL" if failed_cnt > 0 else "PASS"
    dq_tbl = db.tbl("meta", "dq_results")
    db.execute(
        conn,
        f"INSERT INTO {dq_tbl} "
        "(batch_id, run_date, table_name, check_name, status, failed_count, total_count, threshold, details, checked_at) "
        f"VALUES ({p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p})",
        (
            batch_id, run_date, table_label, "duplicate_natural_key", status,
            failed_cnt, total_in_table, "0 duplicates",
            "reason_code=DUPLICATE_IN_BATCH" if failed_cnt else "ok",
            now_iso,
        ),
    )
    if failed_cnt > 0:
        emit_alert(
            db, conn, batch_id, run_date,
            severity="WARNING",
            alert_type="DQ_DUPLICATE_IN_BATCH",
            message=f"{table_label}: quarantined {failed_cnt} duplicate records in batch",
            payload={"table": table_label, "failed_count": failed_cnt},
            webhook_url=webhook_url,
        )
    return failed_cnt


def _route_to_quarantine(db: WarehouseDB, conn: Any, batch_id: str, run_date: str) -> dict[str, int]:
    """Copy all QUARANTINED rows across the 4 staging tables into quarantine_records."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    q_tbl = db.tbl("quarantine", "records")
    json_fn = "json_object" if db.backend == "sqlite" else "json_build_object"

    st_bk = db.tbl("staging", "bookings")
    st_inv = db.tbl("staging", "room_inventory")
    st_stays = db.tbl("staging", "guest_stays")
    st_rev = db.tbl("staging", "reviews")

    inserts = [
        (
            f"INSERT INTO {q_tbl} (batch_id, run_date, source_table, natural_key, reason_code, reason_detail, raw_payload_json, quarantined_at) "
            f"SELECT batch_id, run_date, 'bookings', COALESCE(booking_id, 'NULL_KEY'), dq_reason, "
            f"'Failed automated DQ rule in stg_bookings', "
            f"{json_fn}('booking_id', booking_id, 'property_code', property_code, 'guest_id', guest_id, "
            f"'raw_room_type', raw_room_type, 'rate_amount', rate_amount, 'currency', currency, "
            f"'checkin_date', checkin_date, 'checkout_date', checkout_date), {p} "
            f"FROM {st_bk} WHERE batch_id = {p} AND dq_status = 'QUARANTINED'"
        ),
        (
            f"INSERT INTO {q_tbl} (batch_id, run_date, source_table, natural_key, reason_code, reason_detail, raw_payload_json, quarantined_at) "
            f"SELECT batch_id, run_date, 'room_inventory', "
            f"COALESCE(property_code,'') || '|' || COALESCE(raw_room_type,'') || '|' || COALESCE(snapshot_date,''), "
            f"dq_reason, 'Failed automated DQ rule in stg_room_inventory', "
            f"{json_fn}('property_code', property_code, 'raw_room_type', raw_room_type, 'snapshot_date', snapshot_date, "
            f"'total_rooms', total_rooms, 'available_rooms', available_rooms, 'sold_rooms', sold_rooms, "
            f"'adr_amount', adr_amount, 'currency', currency), {p} "
            f"FROM {st_inv} WHERE batch_id = {p} AND dq_status = 'QUARANTINED'"
        ),
        (
            f"INSERT INTO {q_tbl} (batch_id, run_date, source_table, natural_key, reason_code, reason_detail, raw_payload_json, quarantined_at) "
            f"SELECT batch_id, run_date, 'guest_stays', COALESCE(stay_id, 'NULL_KEY'), dq_reason, "
            f"'Failed automated DQ rule in stg_guest_stays', "
            f"{json_fn}('stay_id', stay_id, 'booking_id', booking_id, 'property_code', property_code, "
            f"'room_revenue', room_revenue, 'incidental_charges', incidental_charges, 'currency', currency), {p} "
            f"FROM {st_stays} WHERE batch_id = {p} AND dq_status = 'QUARANTINED'"
        ),
        (
            f"INSERT INTO {q_tbl} (batch_id, run_date, source_table, natural_key, reason_code, reason_detail, raw_payload_json, quarantined_at) "
            f"SELECT batch_id, run_date, 'reviews', COALESCE(review_id, 'NULL_KEY'), dq_reason, "
            f"'Failed automated DQ rule in stg_reviews', "
            f"{json_fn}('review_id', review_id, 'booking_id', booking_id, 'property_code', property_code, "
            f"'rating', rating, 'review_date', review_date), {p} "
            f"FROM {st_rev} WHERE batch_id = {p} AND dq_status = 'QUARANTINED'"
        ),
    ]
    for sql in inserts:
        db.execute(conn, sql, (now_iso, batch_id))

    rows = db.fetchall(
        conn,
        f"SELECT reason_code, COUNT(*) AS cnt FROM {q_tbl} WHERE batch_id = {p} GROUP BY reason_code",
        (batch_id,),
    )
    return {r["reason_code"]: int(r["cnt"]) for r in rows}


def run_quality_checks(
    cfg: PipelineConfig,
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date: str,
) -> DQSummary:
    """Execute row-count, null-key, duplicate, RI, and range checks; quarantine failures."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    summary = DQSummary(batch_id=batch_id, run_date=run_date)

    st_bk = db.tbl("staging", "bookings")
    st_inv = db.tbl("staging", "room_inventory")
    st_stays = db.tbl("staging", "guest_stays")
    st_rev = db.tbl("staging", "reviews")

    dim_prop = db.tbl("dw", "dim_property")
    ref_rt = db.tbl("dw", "ref_room_type_mapping")
    fact_bk = db.tbl("dw", "fact_bookings")
    dq_tbl = db.tbl("meta", "dq_results")

    tables = [
        ("bookings", st_bk),
        ("room_inventory", st_inv),
        ("guest_stays", st_stays),
        ("reviews", st_rev),
    ]

    counts: dict[str, int] = {}
    for label, st in tables:
        cnt = db.fetchone(conn, f"SELECT COUNT(*) AS cnt FROM {st} WHERE batch_id = {p}", (batch_id,))["cnt"]
        counts[label] = int(cnt)
        summary.total_checked += int(cnt)
        rc_status = "PASS" if cnt > 0 else "WARN"
        db.execute(
            conn,
            f"INSERT INTO {dq_tbl} "
            "(batch_id, run_date, table_name, check_name, status, failed_count, total_count, threshold, details, checked_at) "
            f"VALUES ({p}, {p}, {p}, 'row_count_nonzero', {p}, {p}, {p}, '>0', {p}, {p})",
            (batch_id, run_date, label, rc_status, 0 if cnt > 0 else 1, cnt, "rows=" + str(cnt), now_iso),
        )
        if cnt == 0:
            emit_alert(
                db, conn, batch_id, run_date, "WARNING", "DQ_ROW_COUNT_ZERO",
                f"{label}: extracted 0 rows for run_date={run_date}",
                {"table": label}, cfg.alert_webhook_url,
            )

    # Clear prior quarantine rows for this batch_id (in case of retry)
    q_tbl = db.tbl("quarantine", "records")
    db.execute(conn, f"DELETE FROM {q_tbl} WHERE batch_id = {p}", (batch_id,))

    # --- 1. BOOKINGS CHECKS ---
    date_fmt = (
        "{col} IS NULL OR {col} NOT GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'"
        if db.backend == "sqlite"
        else "{col} IS NULL OR {col} !~ '^\\d{{4}}-\\d{{2}}-\\d{{2}}$'"
    )
    bk_rules = [
        ("null_primary_key", "NULL_PRIMARY_KEY", "booking_id IS NULL OR TRIM(booking_id) = ''"),
        ("null_foreign_keys", "NULL_FOREIGN_KEY", "property_code IS NULL OR guest_id IS NULL"),
        ("invalid_date_format", "INVALID_DATE_FORMAT", f"({date_fmt.format(col='booking_date')}) OR ({date_fmt.format(col='checkin_date')}) OR ({date_fmt.format(col='checkout_date')})"),
        ("orphan_property_ref", "ORPHAN_PROPERTY_REF", f"NOT EXISTS (SELECT 1 FROM {dim_prop} dp WHERE dp.property_code = {st_bk}.property_code)"),
        ("unmapped_room_type", "UNMAPPED_ROOM_TYPE", f"NOT EXISTS (SELECT 1 FROM {ref_rt} rm WHERE rm.property_code = {st_bk}.property_code AND rm.raw_room_type = {st_bk}.raw_room_type)"),
        ("out_of_range_amount", "OUT_OF_RANGE_AMOUNT", "rate_amount IS NULL OR rate_amount <= 0 OR rate_amount > 500000 OR rooms_booked IS NULL OR rooms_booked <= 0"),
        ("invalid_date_range", "INVALID_DATE_RANGE", "checkout_date IS NULL OR checkin_date IS NULL OR checkout_date <= checkin_date"),
        ("unknown_currency", "UNKNOWN_CURRENCY", "UPPER(TRIM(COALESCE(currency,''))) NOT IN ('INR', 'RS.', 'RS', 'RUPEES', 'USD')"),
    ]
    for chk, rsn, pred in bk_rules:
        if _mark_and_record(db, conn, batch_id, run_date, "bookings", st_bk, chk, rsn, pred, counts["bookings"], cfg.alert_webhook_url):
            summary.checks_failed += 1
    if _dedup_in_batch(db, conn, batch_id, run_date, "bookings", st_bk, "booking_id", counts["bookings"], cfg.alert_webhook_url):
        summary.checks_failed += 1

    # --- 2. ROOM INVENTORY CHECKS ---
    inv_rules = [
        ("null_primary_key", "NULL_PRIMARY_KEY", "property_code IS NULL OR raw_room_type IS NULL OR snapshot_date IS NULL"),
        ("invalid_date_format", "INVALID_DATE_FORMAT", date_fmt.format(col="snapshot_date")),
        ("orphan_property_ref", "ORPHAN_PROPERTY_REF", f"NOT EXISTS (SELECT 1 FROM {dim_prop} dp WHERE dp.property_code = {st_inv}.property_code)"),
        ("unmapped_room_type", "UNMAPPED_ROOM_TYPE", f"NOT EXISTS (SELECT 1 FROM {ref_rt} rm WHERE rm.property_code = {st_inv}.property_code AND rm.raw_room_type = {st_inv}.raw_room_type)"),
        ("negative_inventory", "NEGATIVE_INVENTORY", "total_rooms IS NULL OR total_rooms <= 0 OR available_rooms < 0 OR blocked_rooms < 0"),
        ("sold_exceeds_total", "INVENTORY_SOLD_EXCEEDS_TOTAL", "sold_rooms < 0 OR sold_rooms > total_rooms"),
        ("out_of_range_adr", "OUT_OF_RANGE_AMOUNT", "adr_amount IS NULL OR adr_amount <= 0 OR adr_amount > 500000"),
        ("unknown_currency", "UNKNOWN_CURRENCY", "UPPER(TRIM(COALESCE(currency,''))) NOT IN ('INR', 'RS.', 'RS', 'RUPEES', 'USD')"),
    ]
    for chk, rsn, pred in inv_rules:
        if _mark_and_record(db, conn, batch_id, run_date, "room_inventory", st_inv, chk, rsn, pred, counts["room_inventory"], cfg.alert_webhook_url):
            summary.checks_failed += 1
    if _dedup_in_batch(db, conn, batch_id, run_date, "room_inventory", st_inv, "property_code || '|' || raw_room_type || '|' || snapshot_date", counts["room_inventory"], cfg.alert_webhook_url):
        summary.checks_failed += 1

    # --- 3. GUEST STAYS CHECKS ---
    stays_rules = [
        ("null_primary_key", "NULL_PRIMARY_KEY", "stay_id IS NULL OR TRIM(stay_id) = '' OR booking_id IS NULL"),
        ("invalid_date_format", "INVALID_DATE_FORMAT", f"({date_fmt.format(col='checkin_date')}) OR ({date_fmt.format(col='checkout_date')})"),
        ("orphan_property_ref", "ORPHAN_PROPERTY_REF", f"NOT EXISTS (SELECT 1 FROM {dim_prop} dp WHERE dp.property_code = {st_stays}.property_code)"),
        ("unmapped_room_type", "UNMAPPED_ROOM_TYPE", f"NOT EXISTS (SELECT 1 FROM {ref_rt} rm WHERE rm.property_code = {st_stays}.property_code AND rm.raw_room_type = {st_stays}.raw_room_type)"),
        (
            "orphan_booking_ref",
            "ORPHAN_BOOKING_REF",
            f"NOT EXISTS (SELECT 1 FROM {st_bk} sb WHERE sb.batch_id = {st_stays}.batch_id AND sb.dq_status = 'PENDING' AND sb.booking_id = {st_stays}.booking_id) "
            f"AND NOT EXISTS (SELECT 1 FROM {fact_bk} fb WHERE fb.booking_id = {st_stays}.booking_id)",
        ),
        ("out_of_range_revenue", "OUT_OF_RANGE_AMOUNT", "room_revenue IS NULL OR room_revenue < 0 OR incidental_charges < 0 OR actual_nights IS NULL OR actual_nights <= 0"),
        ("unknown_currency", "UNKNOWN_CURRENCY", "UPPER(TRIM(COALESCE(currency,''))) NOT IN ('INR', 'RS.', 'RS', 'RUPEES', 'USD')"),
    ]
    for chk, rsn, pred in stays_rules:
        if _mark_and_record(db, conn, batch_id, run_date, "guest_stays", st_stays, chk, rsn, pred, counts["guest_stays"], cfg.alert_webhook_url):
            summary.checks_failed += 1
    if _dedup_in_batch(db, conn, batch_id, run_date, "guest_stays", st_stays, "stay_id", counts["guest_stays"], cfg.alert_webhook_url):
        summary.checks_failed += 1

    # --- 4. REVIEWS CHECKS ---
    rev_rules = [
        ("null_primary_key", "NULL_PRIMARY_KEY", "review_id IS NULL OR TRIM(review_id) = '' OR booking_id IS NULL"),
        ("invalid_date_format", "INVALID_DATE_FORMAT", date_fmt.format(col="review_date")),
        ("orphan_property_ref", "ORPHAN_PROPERTY_REF", f"NOT EXISTS (SELECT 1 FROM {dim_prop} dp WHERE dp.property_code = {st_rev}.property_code)"),
        (
            "orphan_booking_ref",
            "ORPHAN_BOOKING_REF",
            f"NOT EXISTS (SELECT 1 FROM {st_bk} sb WHERE sb.batch_id = {st_rev}.batch_id AND sb.dq_status = 'PENDING' AND sb.booking_id = {st_rev}.booking_id) "
            f"AND NOT EXISTS (SELECT 1 FROM {fact_bk} fb WHERE fb.booking_id = {st_rev}.booking_id)",
        ),
        ("out_of_range_rating", "OUT_OF_RANGE_RATING", "rating IS NULL OR rating < 1.0 OR rating > 5.0"),
    ]
    for chk, rsn, pred in rev_rules:
        if _mark_and_record(db, conn, batch_id, run_date, "reviews", st_rev, chk, rsn, pred, counts["reviews"], cfg.alert_webhook_url):
            summary.checks_failed += 1
    if _dedup_in_batch(db, conn, batch_id, run_date, "reviews", st_rev, "review_id", counts["reviews"], cfg.alert_webhook_url):
        summary.checks_failed += 1

    # Mark remaining PENDING rows as VALID
    for _, st in tables:
        db.execute(conn, f"UPDATE {st} SET dq_status = 'VALID' WHERE batch_id = {p} AND dq_status = 'PENDING'", (batch_id,))

    # Move QUARANTINED rows into quarantine_records
    summary.quarantined_by_reason = _route_to_quarantine(db, conn, batch_id, run_date)
    summary.total_quarantined = sum(summary.quarantined_by_reason.values())
    return summary
