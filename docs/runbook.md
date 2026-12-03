# Guwahati OTA Batch ETL Pipeline — Operations Runbook

This runbook covers daily monitoring, alerting, failure recovery, backfill execution, quarantine triage, and architectural trade-offs for the Guwahati Hotel Batch ETL pipeline (`guwahati_hotel_nightly_etl`).

---

## 1. Operational Schedule & SLAs
- **Schedule**: Nightly at `02:00 IST` (`20:30 UTC`) via [guwahati_hotel_etl_dag.py](file:///d:/yuva%20internship/dags/guwahati_hotel_etl_dag.py).
- **Runtime SLA**: `< 30 minutes` (`1,800s`), validated up to 5x winter holiday peak (`2,250,000` rows completed in `79.14s` / `1.32 min`).
- **Data Quality & Reconciliation SLAs**:
  - Zero duplicate natural keys in `fact_bookings`, `fact_room_inventory`, `fact_guest_stays`, and `fact_reviews`.
  - Daily source-vs-warehouse reconciliation variance `< 0.1%` (`HOTEL_RECON_TOLERANCE_PCT=0.1`).
  - `100%` of DQ rule failures quarantined and logged in `meta_alerts`.

---

## 2. Monitoring Queries

### 2.1 Check Latest Pipeline Runs
```sql
SELECT batch_id, run_date, mode, status, duration_sec,
       rows_extracted, rows_loaded, rows_quarantined, error_message
FROM meta.pipeline_runs   -- or meta_pipeline_runs in SQLite
ORDER BY started_at DESC
LIMIT 20;
```

### 2.2 Check Daily Reconciliation Health
```sql
SELECT run_date, entity_name, raw_source_rows, eligible_source_rows,
       wh_rows, quarantined_rows, diff_pct, status
FROM meta.reconciliation
WHERE run_date >= CURRENT_DATE - INTERVAL '7 days'
ORDER BY run_date DESC, entity_name;
```

### 2.3 Inspect Active Alerts & Quarantine Trends
```sql
-- Recent CRITICAL/WARNING alerts
SELECT created_at, severity, alert_type, run_date, message
FROM meta.alerts
ORDER BY created_at DESC
LIMIT 30;

-- Quarantine breakdown by reason code
SELECT run_date, source_table, reason_code, COUNT(*) AS failed_rows
FROM quarantine.records
GROUP BY run_date, source_table, reason_code
ORDER BY run_date DESC, failed_rows DESC;
```

### 2.4 Check High-Watermarks
```sql
SELECT source_name, high_watermark_ts, last_batch_id, updated_at
FROM meta.watermarks
ORDER BY source_name;
```

---

## 3. Failure Scenarios & Recovery Procedures

### Scenario A: Transient Extract / API / Database Error
- **Behavior**: Airflow retries automatically (`retries=3`, exponential backoff starting at `5 min`). Because `meta.watermarks` is updated **only after** reconciliation succeeds, no watermark is prematurely advanced.
- **Manual Recovery**:
  1. Inspect `meta.pipeline_runs.error_message` and Airflow task logs.
  2. Fix upstream file drop or API health (`GET /health` on `mock-api:8000`).
  3. Re-run the failed date (safe & idempotent):
     ```bash
     python -m hotel_etl.cli run --run-date 2026-11-15 --mode backfill
     ```

### Scenario B: Reconciliation Failure (`RECONCILIATION_MISMATCH`, `diff_pct >= 0.1%`)
- **Behavior**: `reconcile_batch` rolls back the uncommitted fact/watermark writes for that batch, persists the `FAIL` row in `meta.reconciliation` and a `CRITICAL` alert in `meta.alerts`, and fails the task so the warehouse never serves partial/corrupted totals.
- **Recovery**:
  1. Query `meta.reconciliation` for the failing `batch_id` to isolate which entity (`bookings`, `room_inventory`, `guest_stays`, `reviews`) drifted.
  2. Verify `dim_fx_rate` has entries for the batch's `fx_date` and check whether a duplicate/corrupt record slipped past staging rules.
  3. After fixing the root cause or reference data, re-run the affected date in `backfill` mode.

### Scenario C: Unexpected Room Type Alias (`UNMAPPED_ROOM_TYPE` Quarantine Spike)
- **Symptom**: `WARNING` alert `DQ_UNMAPPED_ROOM_TYPE` appears when one of the 14 Guwahati properties introduces a new PMS room name.
- **Recovery**:
  1. Inspect quarantined payloads:
     ```sql
     SELECT natural_key, raw_payload_json
     FROM quarantine.records
     WHERE reason_code = 'UNMAPPED_ROOM_TYPE' AND reprocessed_at IS NULL;
     ```
  2. Insert the new mapping into `dw.ref_room_type_mapping (property_code, raw_room_type, canonical_code)`.
  3. Re-run the affected `run_date` via `--mode backfill` and mark `reprocessed_at = NOW()` on resolved quarantine rows.

### Scenario D: Missing Upstream Daily File (`DQ_ROW_COUNT_ZERO`)
- **Recovery**: Once the property PMS file arrives in `data/raw/<entity>/`, trigger a backfill for that `run_date` (`--mode backfill`). Watermarks will advance automatically if the recovered data is newer than the current high-watermark.

---

## 4. Backfill Procedures

### Option 1: CLI Date-Range Backfill
```bash
python -m hotel_etl.cli backfill --start-date 2026-11-01 --end-date 2026-11-10 --mode backfill
```

### Option 2: Airflow CLI Backfill
```bash
airflow dags backfill \
  --start-date 2026-11-01 \
  --end-date 2026-11-10 \
  guwahati_hotel_nightly_etl
```

### Option 3: Airflow UI "Trigger DAG w/ Config"
```json
{
  "mode": "backfill",
  "start_date": "2026-11-01",
  "end_date": "2026-11-10"
}
```
> [!IMPORTANT]
> Backfill mode ignores `high_watermark_ts` during extraction for the requested `[start_date, end_date]` window, performs idempotent `ON CONFLICT DO UPDATE` upserts, and **never moves `meta.watermarks` backwards** if `max_ts <= current_watermark`.

---

## 5. Incremental Strategy & Performance Trade-Offs (Architecture Justification)

### 5.1 Watermark Incremental + Idempotent Upserts vs. Full Reload / Log CDC
- **Why High-Watermark + `ON CONFLICT DO UPDATE`**:
  - Nightly processing scales with daily delta (`O(daily_rows)`) rather than full historical volume (`O(total_rows)`), keeping runtime flat as multi-year history grows.
  - Because `ON CONFLICT DO UPDATE` uses deterministic natural keys (`booking_id`, `inventory_nk`, `stay_id`, `review_id`) and a SHA-256 `record_hash`, **any day can be re-run safely** with zero duplicate facts.
- **Why not Full Truncate & Reload**: Truncating and reloading 450k–2.25M+ rows nightly wastes I/O, risks analyst downtime if a late file fails mid-load, and breaks the 30-minute SLA as history grows beyond 1 year.
- **Why not Debezium / Log-based CDC**: The 14 Guwahati properties emit heterogeneous daily CSV/JSONL exports plus a paginated REST API without shared database binlogs. Watermark-based extraction fits the actual source boundary while remaining simple to operate. *Trade-off*: Hard source deletions without status flags (`CANCELLED`/`DELETED`) are not captured unless a periodic snapshot diff or tombstone feed is added.

### 5.2 Set-Based SQL Staging (`UNLOGGED` Tables) vs. Row-by-Row Python
- Moving DQ checks, quarantine routing, guest deduplication, FX joins, and fact upserts into **set-based SQL** inside the warehouse eliminated Python per-row round-trips, achieving **`21,614.6 rows/sec`** on the 450k baseline (`20.82s`) and **`28,430.6 rows/sec`** on the 2.25M 5x run (`79.14s`).
- In PostgreSQL ([01_schemas_and_meta.sql](file:///d:/yuva%20internship/sql/postgres/01_schemas_and_meta.sql)), `staging.*` tables are `UNLOGGED`, avoiding WAL write amplification during staging ingestion. *Trade-off*: Unlogged tables are truncated after an unclean Postgres crash—acceptable because staging is strictly transient and re-extractable from raw files/API.

### 5.3 Partitioning, Indexing & Batch-Size Tuning (5x Stretch Results)
- **Range Partitioning (`PARTITION BY RANGE (date_key)`)**: Monthly partitions in [03_facts_partitioned.sql](file:///d:/yuva%20internship/sql/postgres/03_facts_partitioned.sql) localize `ON CONFLICT` index lookups and analyst date-range scans to active month partitions, and allow instant archival via `DROP/DETACH PARTITION`. *Trade-off*: PostgreSQL partitioned unique constraints require the partition key (`booking_date_key`, etc.) in the primary key, assuming creation/snapshot dates are immutable.
- **Hybrid Indexing (`B-Tree + INCLUDE` + `BRIN`)**: Covering B-tree indexes `(property_sk, date_key) INCLUDE (...)` accelerate property-level BI reports via index-only scans, while `BRIN (loaded_at)` provides tiny-footprint batch lineage filtering. `fillfactor = 90` leaves headroom for HOT updates during idempotent re-runs.
- **Empirical Batch-Size Tuning (`375,000`-row 5-day 5x peak slice)**:

| Staging Batch Size | Duration (s) | Throughput (rows/sec) | Trade-Off |
| ---: | ---: | ---: | :--- |
| `2,000` | `12.805s` | `29,285.4` | Lowest memory, higher commit/IPC overhead |
| `10,000` | `11.710s` | `32,023.9` | Balanced default for regular nightly loads |
| `50,000` | `11.384s` | `32,941.0` | Optimal throughput for 5x peak surge (~25 MB buffer) |

With `batch_size = 50,000`, the full **2,250,000-row 5x winter holiday run** completed in **`79.14s` (`1.32 minutes`)**—well inside the **`30-minute` (`1,800s`)** SLA (`95.6%` headroom).
