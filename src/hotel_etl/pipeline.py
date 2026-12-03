"""End-to-end pipeline orchestration: incremental runs, retries, and backfills."""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any

from hotel_etl.alerting import emit_alert
from hotel_etl.config import PipelineConfig
from hotel_etl.db import WarehouseDB, init_warehouse
from hotel_etl.extract import advance_watermarks, extract_to_staging
from hotel_etl.quality import DQSummary, run_quality_checks
from hotel_etl.reconcile import EntityRecon, reconcile_batch
from hotel_etl.transform_load import LoadSummary, load_dimensions_and_facts

logger = logging.getLogger("hotel_etl.pipeline")


@dataclass
class RunResult:
    batch_id: str
    run_date: str
    mode: str
    status: str
    duration_sec: float
    rows_extracted: int
    rows_loaded: int
    rows_quarantined: int
    dq_summary: DQSummary
    load_summary: LoadSummary
    reconciliation: list[EntityRecon]


def run_single_day(
    cfg: PipelineConfig,
    db: WarehouseDB,
    run_date_str: str,
    mode: str = "incremental",
    batch_id: str | None = None,
) -> RunResult:
    """Execute extract -> DQ/quarantine -> star-schema upsert -> reconcile -> watermark."""
    t0 = time.perf_counter()
    bid = batch_id or f"{run_date_str}_{mode}_{uuid.uuid4().hex[:8]}"
    started_iso = datetime.now(timezone.utc).isoformat()
    p = db.ph
    runs_tbl = db.tbl("meta", "pipeline_runs")

    with db.session() as conn:
        db.execute(
            conn,
            f"INSERT INTO {runs_tbl} (batch_id, run_date, mode, status, started_at) "
            f"VALUES ({p}, {p}, {p}, 'RUNNING', {p}) "
            "ON CONFLICT (batch_id) DO UPDATE SET status = 'RUNNING', started_at = EXCLUDED.started_at, error_message = NULL",
            (bid, run_date_str, mode, started_iso),
        )

    try:
        with db.session() as conn:
            ext = extract_to_staging(cfg, db, conn, bid, run_date_str, mode=mode)
            dq = run_quality_checks(cfg, db, conn, bid, run_date_str)
            ld = load_dimensions_and_facts(cfg, db, conn, bid, run_date_str)
            recon = reconcile_batch(cfg, db, conn, bid, run_date_str, raise_on_fail=True)

            # Advance high-watermarks ONLY after DQ, upsert, and reconciliation succeed
            advance_watermarks(db, conn, bid, ext.max_ts_by_source)

            elapsed = round(time.perf_counter() - t0, 3)
            finished_iso = datetime.now(timezone.utc).isoformat()
            db.execute(
                conn,
                f"UPDATE {runs_tbl} SET status = 'SUCCESS', finished_at = {p}, duration_sec = {p}, "
                f"rows_extracted = {p}, rows_loaded = {p}, rows_quarantined = {p} "
                f"WHERE batch_id = {p}",
                (finished_iso, elapsed, ext.total_rows, ld.total_loaded, dq.total_quarantined, bid),
            )

        logger.info(
            "Batch %s (%s, %s) SUCCESS in %.2fs: extracted=%d loaded=%d quarantined=%d",
            bid, run_date_str, mode, elapsed, ext.total_rows, ld.total_loaded, dq.total_quarantined,
        )
        return RunResult(
            batch_id=bid,
            run_date=run_date_str,
            mode=mode,
            status="SUCCESS",
            duration_sec=elapsed,
            rows_extracted=ext.total_rows,
            rows_loaded=ld.total_loaded,
            rows_quarantined=dq.total_quarantined,
            dq_summary=dq,
            load_summary=ld,
            reconciliation=recon,
        )
    except Exception as exc:
        elapsed = round(time.perf_counter() - t0, 3)
        finished_iso = datetime.now(timezone.utc).isoformat()
        with db.session() as err_conn:
            db.execute(
                err_conn,
                f"UPDATE {runs_tbl} SET status = 'FAILED', finished_at = {p}, duration_sec = {p}, error_message = {p} "
                f"WHERE batch_id = {p}",
                (finished_iso, elapsed, str(exc), bid),
            )
            emit_alert(
                db, err_conn, bid, run_date_str,
                severity="CRITICAL",
                alert_type="PIPELINE_RUN_FAILED",
                message=f"Pipeline failed for {run_date_str} ({mode}): {exc}",
                payload={"batch_id": bid, "error": str(exc)},
                webhook_url=cfg.alert_webhook_url,
            )
        raise


def run_backfill(
    cfg: PipelineConfig,
    db: WarehouseDB,
    start_date: date,
    end_date: date,
    mode: str = "backfill",
) -> list[RunResult]:
    """Deterministically process or re-process an inclusive date range [start_date, end_date]."""
    if end_date < start_date:
        raise ValueError(f"end_date {end_date} must be >= start_date {start_date}")
    results: list[RunResult] = []
    cur = start_date
    while cur <= end_date:
        res = run_single_day(cfg, db, cur.isoformat(), mode=mode)
        results.append(res)
        cur += timedelta(days=1)
    return results


def initialize_and_run_day(
    cfg: PipelineConfig,
    run_date_str: str,
    mode: str = "incremental",
) -> RunResult:
    db = init_warehouse(cfg)
    return run_single_day(cfg, db, run_date_str, mode=mode)


def get_quarantine_summary(db: WarehouseDB) -> list[dict[str, Any]]:
    """Return un-reprocessed quarantine counts grouped by source_table and reason_code."""
    q_tbl = db.tbl("quarantine", "records")
    with db.session() as conn:
        return db.fetchall(
            conn,
            f"SELECT source_table, reason_code, COUNT(*) AS cnt "
            f"FROM {q_tbl} WHERE reprocessed_at IS NULL "
            f"GROUP BY source_table, reason_code ORDER BY cnt DESC",
        )


def mark_quarantine_reprocessed(db: WarehouseDB, run_date_str: str) -> int:
    """Mark quarantine rows for a resolved run_date as reprocessed."""
    q_tbl = db.tbl("quarantine", "records")
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    with db.session() as conn:
        cur = db.execute(
            conn,
            f"UPDATE {q_tbl} SET reprocessed_at = {p} WHERE run_date = {p} AND reprocessed_at IS NULL",
            (now_iso, run_date_str),
        )
        return cur.rowcount if cur.rowcount and cur.rowcount >= 0 else 0
