# Guwahati OTA Analytics Warehouse — Data Quality & Reconciliation Report

This report summarizes the observed automated data quality, quarantine, standardization, and reconciliation outcomes from the **30-day baseline run (450,000 rows)** and the **5x peak winter holiday simulation (2,250,000 rows)** recorded in [baseline_metrics.json](file:///d:/yuva%20internship/docs/baseline_metrics.json) and [benchmark_results.json](file:///d:/yuva%20internship/docs/benchmark_results.json).

---

## 1. Executive Summary (Baseline 30-Day Run + 3-Day Idempotency Backfill)

| Metric | Observed Value | Target / SLA | Status |
| :--- | ---: | :--- | :--- |
| Baseline Raw Rows Extracted (30 days) | `450,000` | ~450,000 rows | PASS |
| Baseline Valid Rows Loaded (30 days) | `448,302` | Clean rows loaded | PASS |
| Baseline Rows Quarantined (30 days) | `1,698` (`0.38%`) | 100% bad rows isolated | PASS |
| Duplicate Natural Keys in Fact Tables | `0` across all 4 facts | `0` duplicates | PASS |
| Idempotent Backfill Re-Run (3 days, 44,845 valid rows) | Exact count match (`pre == post`) | Zero duplicate facts | PASS |
| Max Daily Reconciliation Variance | `0.000000%` | `< 0.1%` | PASS |
| Failed Daily Reconciliation Checks (132 total checks) | `0` | `0` | PASS |
| Quality Failure Alerts Logged (`meta_alerts`) | `462` (100% of DQ failures) | Every DQ failure alerted | PASS |
| Guest Entity Resolution Collapse | `35,013` source IDs → `4,000` golden guests | Deduplicated `dim_guest` | PASS |

---

## 2. Standardization Outcomes

### 2.1 Multi-Currency Normalization (`fact_bookings`)
Source feeds deliver rates in `"INR"`, `"inr"`, `"Rs."`, `"USD"`, and `"usd"`. All valid monetary records are preserved in original currency (`currency_orig`, `rate_orig`) and normalized to `INR` via `dim_fx_rate`:

| Original Currency | Loaded Bookings | Normalized Total (`net_amount_inr`) |
| :--- | ---: | ---: |
| `INR` (normalized from `INR`, `inr`, `Rs.`) | `122,672` | ₹3,513,335,622.11 |
| `USD` (converted via daily `dim_fx_rate`) | `40,900` | ₹1,546,030,359.55 |
| **Total** | **`163,572`** | **₹5,059,365,981.66** |

### 2.2 Guest Profile Deduplication (`dim_guest` & `dim_guest_id_map`)
- Source systems across the 14 properties generated **`35,013` distinct `source_guest_id`s** (including `G-ALT-*` duplicates with uppercase/padded emails and `+91-` / leading-`0` phone variations).
- Deterministic canonicalization collapsed all `35,013` source IDs onto **`4,000` golden guest profiles** (`0` duplicate normalized emails in `dim_guest`).

### 2.3 Property Room-Type Canonicalization
- All 70 property-specific room labels across `GHW-01` through `GHW-14` (e.g., `"Deluxe AC"`, `"Delux Room"`, `"Superior Deluxe"`, `"DLX River"`, `"Maharaja Suite"`) mapped into the 5 conformed categories (`STD`, `DLX`, `EXEC`, `SUITE`, `FAM`) via `ref_room_type_mapping`.

---

## 3. Quarantine Breakdown by Reason Code

Across the 33 executed batches (30 baseline days + 3 idempotency backfill re-run days), every failing record was routed to `quarantine_records` with its raw JSON payload and reason code:

| Source Table | Reason Code | Quarantined Rows (33 Batches) | Root Cause / Rule Triggered |
| :--- | :--- | ---: | :--- |
| `bookings` | `OUT_OF_RANGE_AMOUNT` | `288` | `rate_amount <= 0` or `> 500,000`, or `rooms_booked <= 0` |
| `bookings` | `INVALID_DATE_RANGE` | `284` | `checkout_date <= checkin_date` |
| `bookings` | `ORPHAN_PROPERTY_REF` | `264` | Unknown `property_code` (e.g., `GHW-99`) absent from `dim_property` |
| `bookings` | `NULL_PRIMARY_KEY` | `257` | Missing or empty `booking_id` |
| `bookings` | `UNKNOWN_CURRENCY` | `232` | Unsupported currency code (e.g., `EUR`) not in `INR`/`USD` |
| `bookings` | `DUPLICATE_IN_BATCH` | `231` | Duplicate `booking_id` within same batch (older timestamp quarantined) |
| `room_inventory` | `INVENTORY_SOLD_EXCEEDS_TOTAL` | `66` | `sold_rooms > total_rooms` or `< 0` |
| `room_inventory` | `NEGATIVE_INVENTORY` | `33` | `available_rooms < 0` or `total_rooms <= 0` |
| `guest_stays` | `NULL_PRIMARY_KEY` | `33` | Missing/empty `stay_id` or `booking_id` |
| `guest_stays` | `ORPHAN_BOOKING_REF` | `33` | `booking_id` absent from valid batch bookings & `fact_bookings` |
| `guest_stays` | `OUT_OF_RANGE_AMOUNT` | `33` | Negative `room_revenue` or `incidental_charges` |
| `reviews` | `NULL_PRIMARY_KEY` | `33` | Missing/empty `review_id` or `booking_id` |
| `reviews` | `ORPHAN_BOOKING_REF` | `33` | `booking_id` absent from valid batch bookings & `fact_bookings` |
| `reviews` | `OUT_OF_RANGE_RATING` | `33` | Rating outside `[1.0, 5.0]` (e.g., `6.2`) |

> [!NOTE]
> Out of `1,056` automated DQ rule evaluations logged in `meta_dq_results`, `594` passed with zero defects and all `462` rule detections generated corresponding structured `WARNING` alerts in `meta_alerts` and log streams.

---

## 4. Daily Reconciliation Summary (`meta_reconciliation`)

Every batch verifies conservation of rows (`eligible_source_rows == wh_rows` and `raw_source_rows == eligible_source_rows + quarantined_rows`) and monetary/metric totals (`diff_pct < 0.1%`):

| Entity | Batches Checked | Raw Rows | Eligible Rows | Warehouse Rows | Quarantined Rows | Max Variance (%) | Failed Checks |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bookings` | `33` | `181,500` | `179,944` | `179,944` | `1,556` | `0.000000%` | `0` |
| `room_inventory` | `33` | `148,500` | `148,401` | `148,401` | `99` | `0.000000%` | `0` |
| `guest_stays` | `33` | `115,500` | `115,401` | `115,401` | `99` | `0.000000%` | `0` |
| `reviews` | `33` | `49,500` | `49,401` | `49,401` | `99` | `0.000000%` | `0` |

---

## 5. Stretch Validation: 5x Winter Holiday & Long-Weekend Peak (`2,250,000` Rows)

Simulated 30 peak days (`2026-12-20` to `2027-01-18`, `75,000` rows/day) at **5x normal volume**:

- **Total Extracted**: `2,250,000` rows
- **Total Loaded**: `2,242,843` rows (`0` duplicate facts)
- **Total Quarantined**: `7,157` rows
- **Tuned Batch Size**: `50,000` rows (`28,430.6 rows/sec` end-to-end)
- **Total Elapsed Runtime**: **`79.14s` (`1.32 minutes`)** against the **`30-minute` (`1,800s`) SLA** (`95.6%` headroom)
- **Max Reconciliation Variance**: `0.0%` (`0` failed checks)
