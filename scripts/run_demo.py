"""End-to-end 450,000-row baseline run, idempotency verification, and live DQ report generator."""

from __future__ import annotations

import json
import logging
import time
from datetime import date
from pathlib import Path

from hotel_etl.config import PipelineConfig
from hotel_etl.db import init_warehouse
from hotel_etl.generator import generate_dataset
from hotel_etl.pipeline import run_backfill


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    root = Path(__file__).resolve().parents[1]
    data_dir = root / "data" / "baseline"
    db_path = data_dir / "warehouse.db"
    if db_path.exists():
        db_path.unlink()

    cfg = PipelineConfig(
        db_url=f"sqlite:///{db_path}",
        data_dir=data_dir,
        api_base_url="local",
        batch_size=10000,
    )

    t0 = time.perf_counter()
    start_d = date(2026, 11, 1)
    end_d = date(2026, 11, 30)

    print("Generating 30-day baseline dataset (450,000 rows across 14 Guwahati properties)...")
    gen_stats = generate_dataset(cfg.data_dir, start_date=start_d, num_days=30, volume_multiplier=1)
    total_gen = sum(s.total_rows for s in gen_stats)
    t_gen = time.perf_counter() - t0
    print(f"Generated {total_gen:,} rows in {t_gen:.2f}s")

    db = init_warehouse(cfg)
    t_etl_start = time.perf_counter()
    results = run_backfill(cfg, db, start_d, end_d, mode="incremental")
    t_etl = time.perf_counter() - t_etl_start

    total_ext = sum(r.rows_extracted for r in results)
    total_loaded = sum(r.rows_loaded for r in results)
    total_quar = sum(r.rows_quarantined for r in results)

    # Verify idempotency by re-running a 3-day backfill window
    with db.session() as conn:
        pre_counts = {
            t: db.fetchone(conn, f"SELECT COUNT(*) AS c FROM {t}")["c"]
            for t in ("fact_bookings", "fact_room_inventory", "fact_guest_stays", "fact_reviews")
        }

    bf_results = run_backfill(cfg, db, date(2026, 11, 15), date(2026, 11, 17), mode="backfill")

    with db.session() as conn:
        post_counts = {
            t: db.fetchone(conn, f"SELECT COUNT(*) AS c FROM {t}")["c"]
            for t in ("fact_bookings", "fact_room_inventory", "fact_guest_stays", "fact_reviews")
        }
        dup_checks = {
            "fact_bookings": db.fetchone(conn, "SELECT COUNT(*) AS c FROM (SELECT booking_id FROM fact_bookings GROUP BY booking_id HAVING COUNT(*) > 1)")["c"],
            "fact_room_inventory": db.fetchone(conn, "SELECT COUNT(*) AS c FROM (SELECT inventory_nk FROM fact_room_inventory GROUP BY inventory_nk HAVING COUNT(*) > 1)")["c"],
            "fact_guest_stays": db.fetchone(conn, "SELECT COUNT(*) AS c FROM (SELECT stay_id FROM fact_guest_stays GROUP BY stay_id HAVING COUNT(*) > 1)")["c"],
            "fact_reviews": db.fetchone(conn, "SELECT COUNT(*) AS c FROM (SELECT review_id FROM fact_reviews GROUP BY review_id HAVING COUNT(*) > 1)")["c"],
        }
        quar_breakdown = db.fetchall(
            conn,
            "SELECT source_table, reason_code, COUNT(*) AS cnt FROM quarantine_records GROUP BY source_table, reason_code ORDER BY cnt DESC",
        )
        recon_summary = db.fetchall(
            conn,
            "SELECT entity_name, COUNT(*) AS checks, SUM(raw_source_rows) AS raw_rows, "
            "SUM(eligible_source_rows) AS elig_rows, SUM(wh_rows) AS wh_rows, "
            "SUM(quarantined_rows) AS quar_rows, MAX(diff_pct) AS max_diff_pct, "
            "SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_checks "
            "FROM meta_reconciliation GROUP BY entity_name ORDER BY entity_name",
        )
        guest_stats = db.fetchone(
            conn,
            "SELECT (SELECT COUNT(*) FROM dim_guest_id_map) AS raw_ids, (SELECT COUNT(*) FROM dim_guest) AS golden_guests",
        )
        currency_mix = db.fetchall(
            conn,
            "SELECT currency_orig, COUNT(*) AS cnt, ROUND(SUM(net_amount_inr), 2) AS total_inr FROM fact_bookings GROUP BY currency_orig",
        )
        alerts_total = db.fetchone(conn, "SELECT COUNT(*) AS c FROM meta_alerts")["c"]
        dq_total = db.fetchone(conn, "SELECT COUNT(*) AS total, SUM(CASE WHEN status='PASS' THEN 1 ELSE 0 END) AS passed, SUM(CASE WHEN status!='PASS' THEN 1 ELSE 0 END) AS flagged FROM meta_dq_results")

    assert pre_counts == post_counts, f"Idempotency failed: {pre_counts} != {post_counts}"
    assert all(v == 0 for v in dup_checks.values()), f"Duplicates found: {dup_checks}"

    summary = {
        "total_generated": total_gen,
        "total_extracted": total_ext,
        "total_loaded": total_loaded,
        "total_quarantined": total_quar,
        "etl_duration_sec": round(t_etl, 2),
        "throughput_rows_per_sec": round(total_ext / t_etl, 1),
        "idempotency_pre_counts": pre_counts,
        "idempotency_post_counts": post_counts,
        "backfill_3day_loaded": sum(r.rows_loaded for r in bf_results),
        "duplicate_fact_keys": dup_checks,
        "quarantine_breakdown": quar_breakdown,
        "reconciliation_summary": recon_summary,
        "guest_deduplication": guest_stats,
        "currency_mix_bookings": currency_mix,
        "alerts_logged": alerts_total,
        "dq_checks": dq_total,
    }

    out_json = root / "docs" / "baseline_metrics.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"Baseline ETL complete in {t_etl:.2f}s ({summary['throughput_rows_per_sec']} rows/sec)")
    print(f"Extracted: {total_ext:,} | Loaded: {total_loaded:,} | Quarantined: {total_quar:,}")
    print(f"Duplicates: {dup_checks} | Idempotency exact match: {pre_counts == post_counts}")
    print(f"Guest profiles collapsed: {guest_stats['raw_ids']:,} source IDs -> {guest_stats['golden_guests']:,} golden guests")
    print(f"Saved metrics to {out_json}")


if __name__ == "__main__":
    main()
