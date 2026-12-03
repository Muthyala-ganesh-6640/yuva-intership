"""Comprehensive pytest suite for the Guwahati Hotel Batch ETL pipeline."""

from __future__ import annotations

import ast
from datetime import date
from pathlib import Path

import pytest

from hotel_etl.config import PipelineConfig
from hotel_etl.db import init_warehouse
from hotel_etl.extract import get_watermarks
from hotel_etl.generator import generate_day
from hotel_etl.pipeline import run_backfill, run_single_day
from hotel_etl.reconcile import ReconciliationError, reconcile_batch


def _make_cfg(tmp_path: Path) -> PipelineConfig:
    return PipelineConfig(
        db_url=f"sqlite:///{tmp_path / 'warehouse.db'}",
        data_dir=tmp_path / "data",
        api_base_url="local",
        batch_size=500,
    )


def test_schema_and_reference_seed(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    db = init_warehouse(cfg)
    with db.session() as conn:
        props = db.fetchone(conn, "SELECT COUNT(*) AS cnt FROM dim_property")["cnt"]
        rts = db.fetchone(conn, "SELECT COUNT(*) AS cnt FROM dim_room_type")["cnt"]
        aliases = db.fetchone(conn, "SELECT COUNT(*) AS cnt FROM ref_room_type_mapping")["cnt"]
        dates = db.fetchone(conn, "SELECT COUNT(*) AS cnt FROM dim_date")["cnt"]

    assert props == 14
    assert rts == 5
    assert aliases == 14 * 5
    assert dates >= 1095


def test_end_to_end_incremental_dq_quarantine_and_idempotency(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_d = date(2026, 11, 15)
    generate_day(
        cfg.data_dir,
        run_d,
        bookings_per_day=300,
        inventory_per_day=210,
        stays_per_day=150,
        reviews_per_day=100,
        inject_defects=True,
        seed=7,
    )
    db = init_warehouse(cfg)

    # First incremental run
    res1 = run_single_day(cfg, db, run_d.isoformat(), mode="incremental")
    assert res1.status == "SUCCESS"
    assert res1.rows_extracted == 760
    assert res1.rows_quarantined > 0
    assert res1.rows_loaded + res1.rows_quarantined == res1.rows_extracted
    for rec in res1.reconciliation:
        assert rec.status == "PASS"
        assert rec.diff_pct < 0.1

    with db.session() as conn:
        bk_cnt_1 = db.fetchone(conn, "SELECT COUNT(*) AS c FROM fact_bookings")["c"]
        dup_bk = db.fetchone(
            conn,
            "SELECT COUNT(*) AS c FROM (SELECT booking_id FROM fact_bookings GROUP BY booking_id HAVING COUNT(*) > 1)",
        )["c"]
        usd_cnt = db.fetchone(conn, "SELECT COUNT(*) AS c FROM fact_bookings WHERE currency_orig = 'USD'")["c"]
        inr_fx_ok = db.fetchone(
            conn,
            "SELECT COUNT(*) AS c FROM fact_bookings WHERE currency_orig = 'USD' AND net_amount_inr > rate_orig",
        )["c"]
        alerts_cnt = db.fetchone(conn, "SELECT COUNT(*) AS c FROM meta_alerts")["c"]
        wm = get_watermarks(db, conn)

    assert dup_bk == 0
    assert usd_cnt > 0 and inr_fx_ok == usd_cnt
    assert alerts_cnt > 0
    assert set(wm.keys()) == {"bookings", "room_inventory", "guest_stays", "reviews"}

    # Second incremental run on SAME day should extract 0 rows due to watermarks
    res_inc_noop = run_single_day(cfg, db, run_d.isoformat(), mode="incremental")
    assert res_inc_noop.rows_extracted == 0
    assert res_inc_noop.rows_loaded == 0

    # Backfill re-run on SAME day must be 100% idempotent (zero duplicate facts, identical counts)
    res_bf = run_single_day(cfg, db, run_d.isoformat(), mode="backfill")
    assert res_bf.status == "SUCCESS"
    assert res_bf.rows_extracted == 760
    with db.session() as conn:
        bk_cnt_2 = db.fetchone(conn, "SELECT COUNT(*) AS c FROM fact_bookings")["c"]
        stay_cnt = db.fetchone(conn, "SELECT COUNT(*) AS c FROM fact_guest_stays")["c"]
        rev_cnt = db.fetchone(conn, "SELECT COUNT(*) AS c FROM fact_reviews")["c"]
    assert bk_cnt_2 == bk_cnt_1
    assert stay_cnt > 0 and rev_cnt > 0


def test_guest_deduplication_merges_profile_variants(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_d = date(2026, 11, 16)
    generate_day(
        cfg.data_dir,
        run_d,
        bookings_per_day=500,
        inventory_per_day=140,
        stays_per_day=100,
        reviews_per_day=50,
        inject_defects=False,
        seed=99,
    )
    db = init_warehouse(cfg)
    run_single_day(cfg, db, run_d.isoformat(), mode="incremental")

    with db.session() as conn:
        distinct_source_ids = db.fetchone(conn, "SELECT COUNT(*) AS c FROM dim_guest_id_map")["c"]
        golden_guests = db.fetchone(conn, "SELECT COUNT(*) AS c FROM dim_guest")["c"]
        dup_emails = db.fetchone(
            conn,
            "SELECT COUNT(*) AS c FROM (SELECT email_norm FROM dim_guest WHERE email_norm IS NOT NULL GROUP BY email_norm HAVING COUNT(*) > 1)",
        )["c"]

    # Mutated G-ALT-* profiles collapse onto canonical golden guest records
    assert distinct_source_ids > golden_guests
    assert dup_emails == 0


def test_reconciliation_failure_triggers_critical_alert(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_d = date(2026, 11, 17)
    generate_day(
        cfg.data_dir,
        run_d,
        bookings_per_day=100,
        inventory_per_day=70,
        stays_per_day=50,
        reviews_per_day=30,
        inject_defects=False,
        seed=11,
    )
    db = init_warehouse(cfg)
    res = run_single_day(cfg, db, run_d.isoformat(), mode="incremental")

    # Tamper with warehouse fact table to simulate >0.1% drift
    with db.session() as conn:
        conn.execute("UPDATE fact_bookings SET net_amount_inr = net_amount_inr * 1.5 WHERE batch_id = ?", (res.batch_id,))

    with pytest.raises(ReconciliationError):
        with db.session() as conn:
            reconcile_batch(cfg, db, conn, res.batch_id, run_d.isoformat(), raise_on_fail=True)

    with db.session() as conn:
        crit = db.fetchone(
            conn,
            "SELECT COUNT(*) AS c FROM meta_alerts WHERE severity = 'CRITICAL' AND alert_type = 'RECONCILIATION_MISMATCH'",
        )["c"]
    assert crit >= 1


def test_backfill_multi_day_range(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    for d in (date(2026, 11, 18), date(2026, 11, 19), date(2026, 11, 20)):
        generate_day(
            cfg.data_dir, d,
            bookings_per_day=100, inventory_per_day=70, stays_per_day=50, reviews_per_day=25,
            inject_defects=True, seed=5,
        )
    db = init_warehouse(cfg)
    results = run_backfill(cfg, db, date(2026, 11, 18), date(2026, 11, 20), mode="backfill")
    assert len(results) == 3
    assert all(r.status == "SUCCESS" for r in results)


def test_airflow_dag_file_valid_ast() -> None:
    dag_path = Path(__file__).resolve().parents[1] / "dags" / "guwahati_hotel_etl_dag.py"
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None
    assert "guwahati_hotel_nightly_etl" in source
    assert "on_failure_callback" in source
    assert "retries" in source


def test_mock_api_pagination_and_cli(tmp_path: Path) -> None:
    from hotel_etl.cli import main as cli_main
    from hotel_etl.mock_api import query_reviews_page

    db_url = f"sqlite:///{tmp_path / 'cli_wh.db'}"
    data_dir = tmp_path / "cli_data"
    assert cli_main(["--db-url", db_url, "--data-dir", str(data_dir), "init-db"]) == 0
    assert cli_main([
        "--db-url", db_url, "--data-dir", str(data_dir),
        "generate", "--start-date", "2026-11-01", "--days", "1", "--multiplier", "1",
    ]) == 0

    page1 = query_reviews_page(data_dir / "api_store", run_date="2026-11-01", page=1, page_size=500)
    page2 = query_reviews_page(data_dir / "api_store", run_date="2026-11-01", page=2, page_size=500)
    assert page1["total"] == 1500
    assert page1["has_more"] is True
    assert len(page1["items"]) == 500
    assert len(page2["items"]) == 500

    assert cli_main([
        "--db-url", db_url, "--data-dir", str(data_dir),
        "run", "--run-date", "2026-11-01", "--mode", "incremental",
    ]) == 0
    assert cli_main(["--db-url", db_url, "--data-dir", str(data_dir), "quarantine-report"]) == 0


def test_fastapi_app_routes_and_handlers(tmp_path: Path) -> None:
    from hotel_etl.mock_api import create_app

    data_dir = tmp_path / "http_data"
    run_d = date(2026, 11, 21)
    generate_day(
        data_dir, run_d,
        bookings_per_day=80, inventory_per_day=70, stays_per_day=40, reviews_per_day=120,
        inject_defects=True, seed=19,
    )
    app = create_app(data_dir)
    routes = {r.path: r.endpoint for r in app.routes if hasattr(r, "endpoint")}
    assert {"/health", "/api/v1/reviews", "/api/v1/fx-rates"}.issubset(routes.keys())

    def _call_async(fn, **kwargs):
        coro = fn(**kwargs)
        try:
            coro.send(None)
        except StopIteration as stop:
            return stop.value
        raise AssertionError("Unexpected suspension in FastAPI handler")

    assert _call_async(routes["/health"]) == {"status": "ok"}

    fx = _call_async(routes["/api/v1/fx-rates"], fx_date="2026-11-21")
    assert fx["quote"] == "INR" and fx["rate"] > 80.0

    p1 = _call_async(routes["/api/v1/reviews"], run_date="2026-11-21", updated_since=None, page=1, page_size=50)
    p2 = _call_async(routes["/api/v1/reviews"], run_date="2026-11-21", updated_since=None, page=2, page_size=50)
    p3 = _call_async(routes["/api/v1/reviews"], run_date="2026-11-21", updated_since=None, page=3, page_size=50)
    assert p1["total"] == 120
    assert p1["has_more"] is True
    assert p3["has_more"] is False
    assert len(p1["items"]) + len(p2["items"]) + len(p3["items"]) == 120


def test_invalid_date_format_quarantined_and_reprocessed(tmp_path: Path) -> None:
    import csv
    from hotel_etl.pipeline import get_quarantine_summary, mark_quarantine_reprocessed

    cfg = _make_cfg(tmp_path)
    run_d = date(2026, 11, 22)
    generate_day(
        cfg.data_dir, run_d,
        bookings_per_day=40, inventory_per_day=70, stays_per_day=20, reviews_per_day=10,
        inject_defects=False, seed=22,
    )
    # Append a booking row with malformed date format
    bk_csv = cfg.raw_dir / "bookings" / "bookings_2026-11-22.csv"
    with bk_csv.open("a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([
            "BK-BAD-DATE-1", "GHW-01", "G-000001", "Test Guest", "t@example.com",
            "9864000001", "Guwahati", "Bronze", "Deluxe AC",
            "not-a-date", "2026-11-23", "2026-11-25", "DirectWeb",
            "CONFIRMED", 1, 4500.0, "INR", 0.0, "2026-11-22T10:00:00+00:00",
        ])

    db = init_warehouse(cfg)
    res = run_single_day(cfg, db, run_d.isoformat(), mode="incremental")
    assert res.status == "SUCCESS"
    assert res.dq_summary.quarantined_by_reason.get("INVALID_DATE_FORMAT") == 1

    pending = get_quarantine_summary(db)
    assert any(r["reason_code"] == "INVALID_DATE_FORMAT" for r in pending)
    marked = mark_quarantine_reprocessed(db, run_d.isoformat())
    assert marked == 1
    assert get_quarantine_summary(db) == []


def test_postgres_ddl_partition_syntax_guard() -> None:
    pg_dir = Path(__file__).resolve().parents[1] / "sql" / "postgres"
    part_sql = (pg_dir / "03_facts_partitioned.sql").read_text(encoding="utf-8")
    # Parent partitioned tables must NOT have WITH (fillfactor = ...) on the PARTITION BY clause
    assert "PARTITION BY RANGE (booking_date_key) WITH" not in part_sql
    assert "PARTITION BY RANGE (snapshot_date_key) WITH" not in part_sql
    assert "PARTITION BY RANGE (checkin_date_key) WITH" not in part_sql
    assert "PARTITION BY RANGE (review_date_key) WITH" not in part_sql
    assert "ensure_monthly_partitions(2028)" in part_sql
    assert "ensure_monthly_partitions(2029)" in part_sql
