"""Stretch Benchmark: 5x Winter Holiday & Long-Weekend Peak Volume (2,250,000 rows).

Tests batch-size tuning (2,000 vs 10,000 vs 50,000) and executes a full
2,250,000-row 5x run against the 30-minute (1,800s) SLA window.
"""

from __future__ import annotations

import json
import logging
import shutil
import time
from datetime import date
from pathlib import Path

from hotel_etl.config import PipelineConfig
from hotel_etl.db import init_warehouse
from hotel_etl.generator import generate_dataset
from hotel_etl.pipeline import run_backfill


def _benchmark_batch_size(root: Path, data_dir: Path, batch_size: int) -> dict[str, float]:
    db_path = root / "data" / f"tune_{batch_size}.db"
    if db_path.exists():
        db_path.unlink()
    cfg = PipelineConfig(
        db_url=f"sqlite:///{db_path}",
        data_dir=data_dir,
        api_base_url="local",
        batch_size=batch_size,
    )
    db = init_warehouse(cfg)
    t0 = time.perf_counter()
    # 5-day 5x slice = 375,000 rows
    results = run_backfill(cfg, db, date(2026, 12, 20), date(2026, 12, 24), mode="stretch_5x")
    elapsed = round(time.perf_counter() - t0, 3)
    rows = sum(r.rows_extracted for r in results)
    if db_path.exists():
        db_path.unlink()
    return {
        "batch_size": batch_size,
        "rows": rows,
        "duration_sec": elapsed,
        "rows_per_sec": round(rows / elapsed, 1),
    }


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    root = Path(__file__).resolve().parents[1]
    stretch_dir = root / "data" / "stretch_5x"
    if stretch_dir.exists():
        shutil.rmtree(stretch_dir)

    start_d = date(2026, 12, 20)
    end_d = date(2027, 1, 18)  # 30 days covering Christmas, New Year, & Magh Bihu long weekend

    print("Generating 5x peak winter holiday dataset (30 days * 75,000 = 2,250,000 rows)...")
    t_gen0 = time.perf_counter()
    stats = generate_dataset(stretch_dir, start_date=start_d, num_days=30, volume_multiplier=5)
    t_gen = round(time.perf_counter() - t_gen0, 2)
    total_gen = sum(s.total_rows for s in stats)
    print(f"Generated {total_gen:,} rows in {t_gen}s")

    print("Tuning batch sizes on 5-day peak slice (375,000 rows)...")
    tuning_results = []
    for bsize in (2000, 10000, 50000):
        res = _benchmark_batch_size(root, stretch_dir, bsize)
        tuning_results.append(res)
        print(f"  batch_size={bsize:>5} -> {res['duration_sec']}s ({res['rows_per_sec']} rows/sec)")

    best = max(tuning_results, key=lambda x: x["rows_per_sec"])
    best_batch = int(best["batch_size"])
    print(f"Selected optimal batch_size={best_batch} for full 2,250,000-row run...")

    db_path = stretch_dir / "warehouse_5x.db"
    cfg = PipelineConfig(
        db_url=f"sqlite:///{db_path}",
        data_dir=stretch_dir,
        api_base_url="local",
        batch_size=best_batch,
    )
    db = init_warehouse(cfg)
    t0 = time.perf_counter()
    results = run_backfill(cfg, db, start_d, end_d, mode="stretch_5x")
    total_sec = round(time.perf_counter() - t0, 2)

    total_ext = sum(r.rows_extracted for r in results)
    total_loaded = sum(r.rows_loaded for r in results)
    total_quar = sum(r.rows_quarantined for r in results)

    with db.session() as conn:
        dup_bk = db.fetchone(conn, "SELECT COUNT(*) AS c FROM (SELECT booking_id FROM fact_bookings GROUP BY booking_id HAVING COUNT(*) > 1)")["c"]
        max_diff = db.fetchone(conn, "SELECT MAX(diff_pct) AS m, SUM(CASE WHEN status='FAIL' THEN 1 ELSE 0 END) AS f FROM meta_reconciliation")

    assert dup_bk == 0
    assert max_diff["f"] == 0
    assert total_sec < 1800.0, f"Exceeded 30-minute SLA: {total_sec}s"

    payload = {
        "total_generated": total_gen,
        "total_extracted": total_ext,
        "total_loaded": total_loaded,
        "total_quarantined": total_quar,
        "optimal_batch_size": best_batch,
        "batch_size_tuning": tuning_results,
        "full_run_duration_sec": total_sec,
        "full_run_duration_min": round(total_sec / 60.0, 2),
        "sla_limit_sec": 1800,
        "sla_headroom_pct": round((1.0 - total_sec / 1800.0) * 100.0, 2),
        "throughput_rows_per_sec": round(total_ext / total_sec, 1),
        "duplicate_bookings": dup_bk,
        "max_reconciliation_diff_pct": float(max_diff["m"]),
        "failed_reconciliations": int(max_diff["f"]),
    }

    out_path = root / "docs" / "benchmark_results.json"
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(
        f"5x Stretch Run COMPLETE: {total_ext:,} rows in {total_sec}s ({payload['full_run_duration_min']} min) "
        f"| SLA headroom: {payload['sla_headroom_pct']}% | max recon diff: {payload['max_reconciliation_diff_pct']}%"
    )


if __name__ == "__main__":
    main()
