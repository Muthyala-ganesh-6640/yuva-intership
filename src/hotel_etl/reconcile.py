"""Daily source vs. warehouse reconciliation (<0.1% variance SLA)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from hotel_etl.alerting import emit_alert
from hotel_etl.config import PipelineConfig
from hotel_etl.db import WarehouseDB


class ReconciliationError(RuntimeError):
    """Raised when warehouse totals diverge from eligible source totals beyond tolerance."""


@dataclass
class EntityRecon:
    entity_name: str
    raw_source_rows: int
    eligible_source_rows: int
    wh_rows: int
    quarantined_rows: int
    raw_source_inr: float
    eligible_source_inr: float
    wh_inr: float
    quarantined_inr: float
    diff_pct: float
    status: str


def _norm_curr(col: str) -> str:
    return (
        f"CASE WHEN UPPER(TRIM(COALESCE({col}, ''))) IN ('INR', 'RS.', 'RS', 'RUPEES') THEN 'INR' "
        f"ELSE UPPER(TRIM(COALESCE({col}, ''))) END"
    )


def reconcile_batch(
    cfg: PipelineConfig,
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date: str,
    raise_on_fail: bool = True,
) -> list[EntityRecon]:
    """Compare raw source, quarantined, eligible source, and warehouse totals for a batch."""
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    recon_tbl = db.tbl("meta", "reconciliation")
    db.execute(conn, f"DELETE FROM {recon_tbl} WHERE batch_id = {p}", (batch_id,))

    dim_fx = db.tbl("dw", "dim_fx_rate")
    st_bk = db.tbl("staging", "bookings")
    st_inv = db.tbl("staging", "room_inventory")
    st_stays = db.tbl("staging", "guest_stays")
    st_rev = db.tbl("staging", "reviews")

    fact_bk = db.tbl("dw", "fact_bookings")
    fact_inv = db.tbl("dw", "fact_room_inventory")
    fact_stays = db.tbl("dw", "fact_guest_stays")
    fact_rev = db.tbl("dw", "fact_reviews")

    if db.backend == "sqlite":
        nights_bk = "MAX(1, CAST(julianday(st.checkout_date) - julianday(st.checkin_date) AS INTEGER))"
        fx_bk_d = "st.booking_date"
        fx_inv_d = "st.snapshot_date"
        fx_st_d = "st.checkin_date"
        r2 = lambda expr: f"ROUND({expr}, 2)"
    else:
        nights_bk = (
            "GREATEST(1, (CASE WHEN st.checkout_date ~ '^\\d{4}-\\d{2}-\\d{2}$' AND st.checkin_date ~ '^\\d{4}-\\d{2}-\\d{2}$' "
            "THEN (st.checkout_date::date - st.checkin_date::date) ELSE 1 END))"
        )
        fx_bk_d = "CASE WHEN st.booking_date ~ '^\\d{4}-\\d{2}-\\d{2}$' THEN st.booking_date::date END"
        fx_inv_d = "CASE WHEN st.snapshot_date ~ '^\\d{4}-\\d{2}-\\d{2}$' THEN st.snapshot_date::date END"
        fx_st_d = "CASE WHEN st.checkin_date ~ '^\\d{4}-\\d{2}-\\d{2}$' THEN st.checkin_date::date END"
        r2 = lambda expr: f"ROUND(({expr})::numeric, 2)"

    specs = [
        (
            "bookings",
            f"""
            SELECT
                COUNT(*) AS raw_rows,
                SUM(CASE WHEN st.dq_status = 'VALID' THEN 1 ELSE 0 END) AS elig_rows,
                SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN 1 ELSE 0 END) AS quar_rows,
                COALESCE(SUM({r2(f'(COALESCE(st.rate_amount, 0) * {nights_bk} * COALESCE(st.rooms_booked, 1) - COALESCE(st.discount_amount, 0)) * COALESCE(fx.rate, 1.0)')}), 0) AS raw_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'VALID' THEN {r2(f'(st.rate_amount * {nights_bk} * st.rooms_booked - COALESCE(st.discount_amount, 0)) * fx.rate')} ELSE 0 END), 0) AS elig_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN {r2(f'(COALESCE(st.rate_amount, 0) * {nights_bk} * COALESCE(st.rooms_booked, 1) - COALESCE(st.discount_amount, 0)) * COALESCE(fx.rate, 1.0)')} ELSE 0 END), 0) AS quar_inr
            FROM {st_bk} st
            LEFT JOIN {dim_fx} fx
              ON fx.fx_date = {fx_bk_d} AND fx.from_currency = {_norm_curr('st.currency')} AND fx.to_currency = 'INR'
            WHERE st.batch_id = {p}
            """,
            f"SELECT COUNT(*) AS wh_rows, COALESCE(SUM(net_amount_inr), 0) AS wh_inr FROM {fact_bk} WHERE batch_id = {p}",
        ),
        (
            "room_inventory",
            f"""
            SELECT
                COUNT(*) AS raw_rows,
                SUM(CASE WHEN st.dq_status = 'VALID' THEN 1 ELSE 0 END) AS elig_rows,
                SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN 1 ELSE 0 END) AS quar_rows,
                COALESCE(SUM({r2('COALESCE(st.adr_amount, 0) * COALESCE(fx.rate, 1.0)')}), 0) AS raw_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'VALID' THEN {r2('st.adr_amount * fx.rate')} ELSE 0 END), 0) AS elig_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN {r2('COALESCE(st.adr_amount, 0) * COALESCE(fx.rate, 1.0)')} ELSE 0 END), 0) AS quar_inr
            FROM {st_inv} st
            LEFT JOIN {dim_fx} fx
              ON fx.fx_date = {fx_inv_d} AND fx.from_currency = {_norm_curr('st.currency')} AND fx.to_currency = 'INR'
            WHERE st.batch_id = {p}
            """,
            f"SELECT COUNT(*) AS wh_rows, COALESCE(SUM(adr_inr), 0) AS wh_inr FROM {fact_inv} WHERE batch_id = {p}",
        ),
        (
            "guest_stays",
            f"""
            SELECT
                COUNT(*) AS raw_rows,
                SUM(CASE WHEN st.dq_status = 'VALID' THEN 1 ELSE 0 END) AS elig_rows,
                SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN 1 ELSE 0 END) AS quar_rows,
                COALESCE(SUM({r2('(COALESCE(st.room_revenue, 0) + COALESCE(st.incidental_charges, 0)) * COALESCE(fx.rate, 1.0)')}), 0) AS raw_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'VALID' THEN {r2('(st.room_revenue + COALESCE(st.incidental_charges, 0)) * fx.rate')} ELSE 0 END), 0) AS elig_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN {r2('(COALESCE(st.room_revenue, 0) + COALESCE(st.incidental_charges, 0)) * COALESCE(fx.rate, 1.0)')} ELSE 0 END), 0) AS quar_inr
            FROM {st_stays} st
            LEFT JOIN {dim_fx} fx
              ON fx.fx_date = {fx_st_d} AND fx.from_currency = {_norm_curr('st.currency')} AND fx.to_currency = 'INR'
            WHERE st.batch_id = {p}
            """,
            f"SELECT COUNT(*) AS wh_rows, COALESCE(SUM(total_folio_inr), 0) AS wh_inr FROM {fact_stays} WHERE batch_id = {p}",
        ),
        (
            "reviews",
            f"""
            SELECT
                COUNT(*) AS raw_rows,
                SUM(CASE WHEN st.dq_status = 'VALID' THEN 1 ELSE 0 END) AS elig_rows,
                SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN 1 ELSE 0 END) AS quar_rows,
                COALESCE(SUM(COALESCE(st.rating, 0)), 0) AS raw_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'VALID' THEN st.rating ELSE 0 END), 0) AS elig_inr,
                COALESCE(SUM(CASE WHEN st.dq_status = 'QUARANTINED' THEN COALESCE(st.rating, 0) ELSE 0 END), 0) AS quar_inr
            FROM {st_rev} st
            WHERE st.batch_id = {p}
            """,
            f"SELECT COUNT(*) AS wh_rows, COALESCE(SUM(rating), 0) AS wh_inr FROM {fact_rev} WHERE batch_id = {p}",
        ),
    ]

    results: list[EntityRecon] = []
    failures: list[EntityRecon] = []

    for entity_name, src_sql, wh_sql in specs:
        s = db.fetchone(conn, src_sql, (batch_id,)) or {}
        w = db.fetchone(conn, wh_sql, (batch_id,)) or {}

        raw_rows = int(s.get("raw_rows") or 0)
        elig_rows = int(s.get("elig_rows") or 0)
        quar_rows = int(s.get("quar_rows") or 0)
        wh_rows = int(w.get("wh_rows") or 0)

        raw_inr = round(float(s.get("raw_inr") or 0.0), 2)
        elig_inr = round(float(s.get("elig_inr") or 0.0), 2)
        quar_inr = round(float(s.get("quar_inr") or 0.0), 2)
        wh_inr = round(float(w.get("wh_inr") or 0.0), 2)

        if elig_inr == 0.0 and wh_inr == 0.0:
            diff_pct = 0.0
        elif elig_inr == 0.0:
            diff_pct = 100.0
        else:
            diff_pct = round(abs(wh_inr - elig_inr) / abs(elig_inr) * 100.0, 6)

        row_mismatch = wh_rows != elig_rows
        status = "PASS" if (not row_mismatch and diff_pct < cfg.recon_tolerance_pct) else "FAIL"

        rec = EntityRecon(
            entity_name=entity_name,
            raw_source_rows=raw_rows,
            eligible_source_rows=elig_rows,
            wh_rows=wh_rows,
            quarantined_rows=quar_rows,
            raw_source_inr=raw_inr,
            eligible_source_inr=elig_inr,
            wh_inr=wh_inr,
            quarantined_inr=quar_inr,
            diff_pct=diff_pct,
            status=status,
        )
        results.append(rec)

        db.execute(
            conn,
            f"INSERT INTO {recon_tbl} ("
            "batch_id, run_date, entity_name, raw_source_rows, eligible_source_rows, "
            "wh_rows, quarantined_rows, raw_source_inr, eligible_source_inr, wh_inr, "
            "quarantined_inr, diff_pct, status, reconciled_at"
            f") VALUES ({','.join([p]*14)})",
            (
                batch_id, run_date, entity_name, raw_rows, elig_rows,
                wh_rows, quar_rows, raw_inr, elig_inr, wh_inr,
                quar_inr, diff_pct, status, now_iso,
            ),
        )

        if status == "FAIL":
            failures.append(rec)
            emit_alert(
                db, conn, batch_id, run_date,
                severity="CRITICAL",
                alert_type="RECONCILIATION_MISMATCH",
                message=(
                    f"{entity_name} reconciliation FAILED: wh_rows={wh_rows} vs elig_rows={elig_rows}, "
                    f"wh_inr={wh_inr:.2f} vs elig_inr={elig_inr:.2f} (diff={diff_pct:.4f}%)"
                ),
                payload=rec.__dict__,
                webhook_url=cfg.alert_webhook_url,
            )

    if failures and raise_on_fail:
        # Roll back the main ETL transaction first so locks are released (SQLite)
        # and failed fact/watermark writes are discarded before recording audit alerts.
        conn.rollback()
        with db.session() as audit_conn:
            for rec in failures:
                db.execute(
                    audit_conn,
                    f"INSERT INTO {recon_tbl} ("
                    "batch_id, run_date, entity_name, raw_source_rows, eligible_source_rows, "
                    "wh_rows, quarantined_rows, raw_source_inr, eligible_source_inr, wh_inr, "
                    "quarantined_inr, diff_pct, status, reconciled_at"
                    f") VALUES ({','.join([p]*14)})",
                    (
                        batch_id, run_date, rec.entity_name, rec.raw_source_rows, rec.eligible_source_rows,
                        rec.wh_rows, rec.quarantined_rows, rec.raw_source_inr, rec.eligible_source_inr, rec.wh_inr,
                        rec.quarantined_inr, rec.diff_pct, rec.status, now_iso,
                    ),
                )
                emit_alert(
                    db, audit_conn, batch_id, run_date,
                    severity="CRITICAL",
                    alert_type="RECONCILIATION_MISMATCH",
                    message=(
                        f"{rec.entity_name} reconciliation FAILED: wh_rows={rec.wh_rows} vs elig_rows={rec.eligible_source_rows}, "
                        f"wh_inr={rec.wh_inr:.2f} vs elig_inr={rec.eligible_source_inr:.2f} (diff={rec.diff_pct:.4f}%)"
                    ),
                    payload=rec.__dict__,
                    webhook_url=cfg.alert_webhook_url,
                )
        raise ReconciliationError(
            f"Reconciliation failed for batch {batch_id}: {[f.entity_name for f in failures]}"
        )
    return results
