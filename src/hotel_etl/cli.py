"""CLI entrypoint for Guwahati Hotel Batch ETL pipeline."""

from __future__ import annotations

import argparse
import logging
from datetime import date

from hotel_etl.config import PipelineConfig
from hotel_etl.db import init_warehouse
from hotel_etl.generator import generate_dataset
from hotel_etl.pipeline import get_quarantine_summary, run_backfill, run_single_day


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    parser = argparse.ArgumentParser(description="Guwahati OTA Hotel Batch ETL CLI")
    parser.add_argument("--db-url", default=None, help="SQLite or PostgreSQL connection URL")
    parser.add_argument("--data-dir", default=None, help="Raw/API data root directory")
    parser.add_argument("--batch-size", type=int, default=None, help="Staging insert batch size")

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="Create warehouse schema and seed reference dimensions")

    gen_p = sub.add_parser("generate", help="Generate synthetic multi-day dataset")
    gen_p.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    gen_p.add_argument("--days", type=int, default=30)
    gen_p.add_argument("--multiplier", type=int, default=1, help="Volume multiplier (e.g., 5 for 5x peak)")

    run_p = sub.add_parser("run", help="Run nightly incremental ETL for one date")
    run_p.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    run_p.add_argument("--mode", default="incremental", choices=["incremental", "backfill", "stretch_5x"])

    bf_p = sub.add_parser("backfill", help="Run idempotent backfill for a date range")
    bf_p.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    bf_p.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    bf_p.add_argument("--mode", default="backfill", choices=["backfill", "stretch_5x"])

    sub.add_parser("quarantine-report", help="Print un-reprocessed quarantine breakdown")

    args = parser.parse_args(argv)
    cfg = PipelineConfig()
    if args.db_url:
        cfg.db_url = args.db_url
    if args.data_dir:
        from pathlib import Path

        cfg.data_dir = Path(args.data_dir)
    if args.batch_size:
        cfg.batch_size = args.batch_size

    if args.command == "init-db":
        init_warehouse(cfg)
        print("Warehouse initialized.")
        return 0

    if args.command == "generate":
        stats = generate_dataset(
            cfg.data_dir,
            start_date=date.fromisoformat(args.start_date),
            num_days=args.days,
            volume_multiplier=args.multiplier,
        )
        total = sum(s.total_rows for s in stats)
        print(f"Generated {len(stats)} days, {total:,} total rows in {cfg.data_dir}")
        return 0

    db = init_warehouse(cfg)
    if args.command == "run":
        res = run_single_day(cfg, db, args.run_date, mode=args.mode)
        print(
            f"Run {res.batch_id} {res.status} in {res.duration_sec}s | "
            f"extracted={res.rows_extracted:,} loaded={res.rows_loaded:,} quarantined={res.rows_quarantined:,}"
        )
        return 0

    if args.command == "backfill":
        results = run_backfill(
            cfg,
            db,
            start_date=date.fromisoformat(args.start_date),
            end_date=date.fromisoformat(args.end_date),
            mode=args.mode,
        )
        print(
            f"Backfill complete: {len(results)} days | "
            f"extracted={sum(r.rows_extracted for r in results):,} "
            f"loaded={sum(r.rows_loaded for r in results):,} "
            f"quarantined={sum(r.rows_quarantined for r in results):,}"
        )
        return 0

    if args.command == "quarantine-report":
        rows = get_quarantine_summary(db)
        if not rows:
            print("No un-reprocessed quarantine records.")
        else:
            for r in rows:
                print(f"{r['source_table']} | {r['reason_code']} | {r['cnt']}")
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
