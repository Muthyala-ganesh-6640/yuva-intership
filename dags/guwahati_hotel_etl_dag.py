"""Apache Airflow DAG for the Guwahati OTA Nightly Hotel Batch ETL Pipeline.

Supports:
- Nightly watermark-based incremental ingestion (02:00 IST / 20:30 UTC)
- Automatic retries with exponential backoff
- Failure alert callback (DB meta.alerts + webhook + structured log)
- Backfill mode via `airflow dags backfill` or DAG Run `params` (start_date, end_date, mode)
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from hotel_etl.alerting import emit_alert
from hotel_etl.config import PipelineConfig
from hotel_etl.db import init_warehouse
from hotel_etl.extract import advance_watermarks, extract_to_staging
from hotel_etl.pipeline import run_backfill
from hotel_etl.quality import run_quality_checks
from hotel_etl.reconcile import reconcile_batch
from hotel_etl.transform_load import load_dimensions_and_facts

logger = logging.getLogger("airflow.guwahati_hotel_etl")


def notify_pipeline_failure(context: dict[str, Any]) -> None:
    """Airflow on_failure_callback: persist CRITICAL alert and trigger webhook."""
    cfg = PipelineConfig()
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    run_date = str(context.get("ds", ""))
    batch_id = f"af_{run_date}_{dag_run.run_id[:16]}" if dag_run else f"af_{run_date}"

    logger.critical(
        "Airflow task failed: dag=%s task=%s ds=%s err=%s",
        ti.dag_id if ti else "guwahati_hotel_nightly_etl",
        ti.task_id if ti else "unknown",
        run_date,
        exc,
    )
    try:
        db = init_warehouse(cfg)
        runs_tbl = db.tbl("meta", "pipeline_runs")
        p = db.ph
        with db.session() as conn:
            db.execute(
                conn,
                f"UPDATE {runs_tbl} SET status = 'FAILED', error_message = {p} WHERE batch_id = {p}",
                (str(exc), batch_id),
            )
            emit_alert(
                db,
                conn,
                batch_id=batch_id,
                run_date=run_date,
                severity="CRITICAL",
                alert_type="AIRFLOW_TASK_FAILURE",
                message=f"Task {ti.task_id if ti else 'unknown'} failed for {run_date}: {exc}",
                payload={"dag_id": ti.dag_id if ti else None, "task_id": ti.task_id if ti else None},
                webhook_url=cfg.alert_webhook_url,
            )
    except Exception as alert_err:
        logger.error("Failed to persist failure alert to warehouse: %s", alert_err)


def _resolve_batch_context(**context: Any) -> tuple[PipelineConfig, str, str, str]:
    cfg = PipelineConfig()
    params = context.get("params", {})
    dag_run = context.get("dag_run")
    run_type = getattr(dag_run, "run_type", None) if dag_run else None
    mode = "backfill" if run_type == "backfill" else params.get("mode", "incremental")
    run_date = context["ds"]
    batch_id = f"af_{run_date}_{dag_run.run_id[:16]}" if dag_run else f"af_{run_date}"
    return cfg, batch_id, run_date, mode


def task_init_warehouse(**context: Any) -> None:
    cfg = PipelineConfig()
    init_warehouse(cfg)


def task_run_or_backfill(**context: Any) -> dict[str, Any]:
    """Execute either single-day task stages or explicit date-range backfill."""
    params = context.get("params", {})
    mode = params.get("mode", "incremental")
    start_override = params.get("start_date")
    end_override = params.get("end_date")

    if mode == "backfill" and start_override and end_override:
        cfg = PipelineConfig()
        db = init_warehouse(cfg)
        results = run_backfill(
            cfg,
            db,
            start_date=date.fromisoformat(start_override),
            end_date=date.fromisoformat(end_override),
            mode="backfill",
        )
        return {
            "mode": "backfill_range",
            "days": len(results),
            "rows_loaded": sum(r.rows_loaded for r in results),
            "rows_quarantined": sum(r.rows_quarantined for r in results),
        }
    return {"mode": "single_day", "run_date": context["ds"]}


def task_extract_to_staging(**context: Any) -> dict[str, Any]:
    from datetime import timezone

    ti = context["ti"]
    dispatch = ti.xcom_pull(task_ids="check_execution_mode")
    if dispatch and dispatch.get("mode") == "backfill_range":
        return {"skipped": True, "reason": "Handled by date-range backfill"}

    cfg, batch_id, run_date, mode = _resolve_batch_context(**context)
    db = init_warehouse(cfg)
    runs_tbl = db.tbl("meta", "pipeline_runs")
    p = db.ph
    started_iso = datetime.now(timezone.utc).isoformat()
    with db.session() as conn:
        db.execute(
            conn,
            f"INSERT INTO {runs_tbl} (batch_id, run_date, mode, status, started_at) "
            f"VALUES ({p}, {p}, {p}, 'RUNNING', {p}) "
            "ON CONFLICT (batch_id) DO UPDATE SET status = 'RUNNING', started_at = EXCLUDED.started_at, error_message = NULL",
            (batch_id, run_date, mode, started_iso),
        )
        ext = extract_to_staging(cfg, db, conn, batch_id, run_date, mode=mode)
    return {
        "batch_id": batch_id,
        "run_date": run_date,
        "started_at": started_iso,
        "total_rows": ext.total_rows,
        "max_ts_by_source": ext.max_ts_by_source,
    }


def task_quality_and_quarantine(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    ext_meta = ti.xcom_pull(task_ids="extract_to_staging")
    if ext_meta.get("skipped"):
        return {"skipped": True}

    cfg = PipelineConfig()
    db = init_warehouse(cfg)
    with db.session() as conn:
        dq = run_quality_checks(cfg, db, conn, ext_meta["batch_id"], ext_meta["run_date"])
    return {
        "total_checked": dq.total_checked,
        "total_quarantined": dq.total_quarantined,
        "quarantined_by_reason": dq.quarantined_by_reason,
    }


def task_load_star_schema(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    ext_meta = ti.xcom_pull(task_ids="extract_to_staging")
    if ext_meta.get("skipped"):
        return {"skipped": True}

    cfg = PipelineConfig()
    db = init_warehouse(cfg)
    with db.session() as conn:
        ld = load_dimensions_and_facts(cfg, db, conn, ext_meta["batch_id"], ext_meta["run_date"])
    return {"total_loaded": ld.total_loaded, "facts_upserted": ld.facts_upserted}


def task_reconcile_and_watermark(**context: Any) -> dict[str, Any]:
    from datetime import timezone

    ti = context["ti"]
    ext_meta = ti.xcom_pull(task_ids="extract_to_staging")
    if ext_meta.get("skipped"):
        return {"skipped": True}

    dq_meta = ti.xcom_pull(task_ids="quality_and_quarantine") or {}
    load_meta = ti.xcom_pull(task_ids="load_star_schema") or {}
    cfg = PipelineConfig()
    db = init_warehouse(cfg)
    runs_tbl = db.tbl("meta", "pipeline_runs")
    p = db.ph
    finished_iso = datetime.now(timezone.utc).isoformat()
    with db.session() as conn:
        recon = reconcile_batch(cfg, db, conn, ext_meta["batch_id"], ext_meta["run_date"], raise_on_fail=True)
        advance_watermarks(db, conn, ext_meta["batch_id"], ext_meta["max_ts_by_source"])
        db.execute(
            conn,
            f"UPDATE {runs_tbl} SET status = 'SUCCESS', finished_at = {p}, "
            f"rows_extracted = {p}, rows_loaded = {p}, rows_quarantined = {p} WHERE batch_id = {p}",
            (
                finished_iso,
                int(ext_meta.get("total_rows", 0)),
                int(load_meta.get("total_loaded", 0)),
                int(dq_meta.get("total_quarantined", 0)),
                ext_meta["batch_id"],
            ),
        )
    return {
        "reconciled": [
            {"entity": r.entity_name, "diff_pct": r.diff_pct, "status": r.status}
            for r in recon
        ]
    }


default_args = {
    "owner": "guwahati-ota-data-eng",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_failure_callback": notify_pipeline_failure,
}

with DAG(
    dag_id="guwahati_hotel_nightly_etl",
    description="Nightly incremental & backfill ETL for 14 Guwahati properties into Star Schema DW",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="30 20 * * *",  # 02:00 AM IST daily
    catchup=False,
    max_active_runs=1,
    tags=["guwahati", "hospitality", "star-schema", "etl"],
    params={
        "mode": Param("incremental", enum=["incremental", "backfill"]),
        "start_date": Param(None, type=["null", "string"]),
        "end_date": Param(None, type=["null", "string"]),
    },
) as dag:
    t_init = PythonOperator(task_id="init_warehouse", python_callable=task_init_warehouse)
    t_mode = PythonOperator(task_id="check_execution_mode", python_callable=task_run_or_backfill)
    t_extract = PythonOperator(task_id="extract_to_staging", python_callable=task_extract_to_staging)
    t_dq = PythonOperator(task_id="quality_and_quarantine", python_callable=task_quality_and_quarantine)
    t_load = PythonOperator(task_id="load_star_schema", python_callable=task_load_star_schema)
    t_recon = PythonOperator(task_id="reconcile_and_advance_watermark", python_callable=task_reconcile_and_watermark)

    t_init >> t_mode >> t_extract >> t_dq >> t_load >> t_recon
