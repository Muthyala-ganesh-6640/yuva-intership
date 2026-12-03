# Guwahati OTA ("Brahmaputra Stays") — Nightly Hotel Batch Data Pipeline

Incremental, monitored Python + SQL ETL pipeline ingesting daily files (`bookings`, `room_inventory`, `guest_stays`) and paginated API extracts (`reviews`) across **14 Guwahati properties** into a Star Schema analytics warehouse.

## Key Capabilities
- **Star Schema Warehouse**: `dim_date`, `dim_property`, `dim_room_type`, `dim_guest` (deduplicated golden profiles), `dim_fx_rate`, `ref_room_type_mapping`, plus `fact_bookings`, `fact_room_inventory`, `fact_guest_stays`, and `fact_reviews`.
- **Data Standardization**: Multi-currency normalization (`USD` & `INR` -> `INR` via daily FX rates), deterministic guest entity resolution, and property-specific room-type canonicalization.
- **Watermark Incremental Loads & Idempotency**: Transactional high-watermark tracking in `meta_watermarks` with SHA-256 payload hashing and `ON CONFLICT DO UPDATE` upserts so any date can be safely re-run or backfilled with **zero duplicate facts**.
- **Automated Data Quality & Quarantine**: Checks row counts, null keys, in-batch duplicates, referential integrity, and out-of-range values; routes failed records to `quarantine_records` with reason codes and emits alerts.
- **Daily Reconciliation**: Compares source totals vs. warehouse + quarantine totals per entity and date, failing and alerting if discrepancy exceeds `0.1%`.
- **Orchestration & Containerization**: Apache Airflow DAG (`dags/guwahati_hotel_etl_dag.py`) with retries, failure callbacks, and date-range backfill mode, plus `Dockerfile` and `docker-compose.yml` (PostgreSQL 16 + Mock API + Airflow).
- **5x Peak Volume Benchmark**: Tested at baseline (`450,000` rows) and winter holiday / long-weekend peak (`2,250,000` rows) with tuned batching, indexing, and partitioning well within the 30-minute SLA.

## Project Layout
```text
├── dags/
│   └── guwahati_hotel_etl_dag.py      # Airflow DAG (nightly + backfill + alerts)
├── sql/
│   ├── postgres/                      # Production PostgreSQL DDLs (range partitioning, BRIN/B-tree)
│   └── sqlite/                        # Local runnable warehouse DDLs
├── src/hotel_etl/
│   ├── config.py                      # Settings, 14 Guwahati properties, canonical mappings
│   ├── db.py                          # Dual backend adapter (PostgreSQL & SQLite)
│   ├── generator.py                   # Realistic data generator (baseline 450k & 5x 2.25M)
│   ├── mock_api.py                    # FastAPI paginated Reviews & FX Rate API
│   ├── extract.py                     # File + API incremental extractor with watermarks
│   ├── quality.py                     # Automated DQ checks & quarantine router
│   ├── transform_load.py              # Dedup, FX conversion, room mapping, idempotent upserts
│   ├── reconcile.py                   # Daily source vs warehouse reconciliation (<0.1% SLA)
│   ├── alerting.py                    # Alert persistence + webhook/log notifier
│   ├── pipeline.py                    # End-to-end runner (incremental, backfill, retry)
│   └── cli.py                         # CLI entrypoint
├── scripts/
│   ├── run_demo.py                    # End-to-end 450k baseline + idempotency + backfill demo
│   └── benchmark_stretch.py           # 5x (2.25M rows) holiday surge + batch-size tuning
├── tests/                             # Automated pytest suite
├── docs/
│   ├── data_model.md                  # Mermaid ERD & Star Schema specification
│   ├── data_quality_report.md         # Live-generated DQ, quarantine & reconciliation report
│   └── runbook.md                     # Monitoring, failure recovery, backfill & trade-offs
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## Quick Start (Local)
```bash
python -m pytest -v
python scripts/run_demo.py
python scripts/benchmark_stretch.py
```

## Quick Start (Docker + PostgreSQL + Airflow)
```bash
docker compose up --build
```
