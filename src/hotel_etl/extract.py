"""Watermark-aware incremental & backfill extraction into staging tables."""

from __future__ import annotations

import csv
import hashlib
import json
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from hotel_etl.config import PipelineConfig
from hotel_etl.db import WarehouseDB


@dataclass
class ExtractResult:
    batch_id: str
    run_date: str
    rows_by_source: dict[str, int] = field(default_factory=dict)
    max_ts_by_source: dict[str, str] = field(default_factory=dict)

    @property
    def total_rows(self) -> int:
        return sum(self.rows_by_source.values())


def _hash_fields(*vals: Any) -> str:
    h = hashlib.sha256()
    for v in vals:
        h.update(str(v if v is not None else "").encode("utf-8"))
        h.update(b"|")
    return h.hexdigest()


def _safe_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    return int(float(val))


def _safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def get_watermarks(db: WarehouseDB, conn: Any) -> dict[str, str]:
    wm_tbl = db.tbl("meta", "watermarks")
    rows = db.fetchall(conn, f"SELECT source_name, high_watermark_ts FROM {wm_tbl}")
    return {r["source_name"]: str(r["high_watermark_ts"]) for r in rows}


def advance_watermarks(
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    max_ts_by_source: dict[str, str],
) -> None:
    """Monotonically advance high-watermarks after successful load + reconciliation."""
    wm_tbl = db.tbl("meta", "watermarks")
    p = db.ph
    now_iso = datetime.now(timezone.utc).isoformat()
    current = get_watermarks(db, conn)

    for src, max_ts in max_ts_by_source.items():
        if not max_ts:
            continue
        prev = current.get(src, "")
        if prev and max_ts <= prev:
            continue
        sql = (
            f"INSERT INTO {wm_tbl} (source_name, high_watermark_ts, last_batch_id, updated_at) "
            f"VALUES ({p}, {p}, {p}, {p}) "
            "ON CONFLICT (source_name) DO UPDATE SET "
            "high_watermark_ts = EXCLUDED.high_watermark_ts, "
            "last_batch_id = EXCLUDED.last_batch_id, "
            "updated_at = EXCLUDED.updated_at"
        )
        db.execute(conn, sql, (src, max_ts, batch_id, now_iso))


def _flush_batch(db: WarehouseDB, conn: Any, sql: str, buf: list[tuple[Any, ...]]) -> None:
    if buf:
        db.executemany(conn, sql, buf)
        buf.clear()


def _fetch_reviews_from_api(
    cfg: PipelineConfig,
    run_date_str: str,
    updated_since: str | None,
) -> list[dict[str, Any]]:
    """Fetch paginated reviews via FastAPI HTTP service or in-process TestClient."""
    all_items: list[dict[str, Any]] = []
    page = 1
    page_size = 50000

    if cfg.api_base_url == "local":
        from hotel_etl.mock_api import query_reviews_page

        while True:
            body = query_reviews_page(
                store_dir=cfg.api_store_dir,
                run_date=run_date_str,
                updated_since=updated_since,
                page=page,
                page_size=page_size,
            )
            all_items.extend(body["items"])
            if not body["has_more"]:
                break
            page += 1
        return all_items

    if httpx is not None:
        with httpx.Client(base_url=cfg.api_base_url, timeout=30.0) as client:
            while True:
                params = {
                    "run_date": run_date_str,
                    "page": page,
                    "page_size": page_size,
                }
                if updated_since:
                    params["updated_since"] = updated_since
                resp = client.get("/api/v1/reviews", params=params)
                resp.raise_for_status()
                body = resp.json()
                all_items.extend(body["items"])
                if not body["has_more"]:
                    break
                page += 1
        return all_items

    base = cfg.api_base_url.rstrip("/")
    while True:  # pragma: no cover - stdlib fallback when httpx unavailable
        q: dict[str, Any] = {"run_date": run_date_str, "page": page, "page_size": page_size}
        if updated_since:
            q["updated_since"] = updated_since
        url = f"{base}/api/v1/reviews?{urllib.parse.urlencode(q)}"
        with urllib.request.urlopen(url, timeout=30.0) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        all_items.extend(body["items"])
        if not body["has_more"]:
            break
        page += 1
    return all_items


def extract_to_staging(
    cfg: PipelineConfig,
    db: WarehouseDB,
    conn: Any,
    batch_id: str,
    run_date_str: str,
    mode: str = "incremental",
) -> ExtractResult:
    """Extract bookings, room_inventory, guest_stays files & reviews API into staging."""
    ignore_wm = mode in ("backfill", "stretch_5x")
    watermarks = {} if ignore_wm else get_watermarks(db, conn)
    now_iso = datetime.now(timezone.utc).isoformat()
    p = db.ph
    bsize = cfg.batch_size

    res = ExtractResult(batch_id=batch_id, run_date=run_date_str)

    # Clear any stale staging data for this batch_id
    for tbl_name in ("bookings", "room_inventory", "guest_stays", "reviews"):
        st = db.tbl("staging", tbl_name)
        db.execute(conn, f"DELETE FROM {st} WHERE batch_id = {p}", (batch_id,))

    # 1. Bookings CSV
    bk_file = cfg.raw_dir / "bookings" / f"bookings_{run_date_str}.csv"
    bk_wm = watermarks.get("bookings", "")
    bk_cnt = 0
    bk_max_ts = ""
    if bk_file.exists():
        st_bk = db.tbl("staging", "bookings")
        bk_sql = (
            f"INSERT INTO {st_bk} ("
            "batch_id, run_date, booking_id, property_code, guest_id, guest_name, "
            "guest_email, guest_phone, guest_city, loyalty_tier, raw_room_type, "
            "booking_date, checkin_date, checkout_date, channel, booking_status, "
            "rooms_booked, rate_amount, currency, discount_amount, source_updated_at, "
            "source_file, record_hash, dq_status, ingested_at"
            f") VALUES ({','.join([p]*25)})"
        )
        buf: list[tuple[Any, ...]] = []
        with bk_file.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                ts = row["source_updated_at"]
                if bk_wm and ts <= bk_wm:
                    continue
                if ts > bk_max_ts:
                    bk_max_ts = ts
                rhash = _hash_fields(
                    row["booking_id"], row["property_code"], row["guest_id"],
                    row["raw_room_type"], row["checkin_date"], row["checkout_date"],
                    row["booking_status"], row["rooms_booked"], row["rate_amount"],
                    row["currency"], row["discount_amount"], ts,
                )
                buf.append((
                    batch_id, run_date_str,
                    row["booking_id"] or None, row["property_code"] or None,
                    row["guest_id"] or None, row["guest_name"], row["guest_email"],
                    row["guest_phone"], row["guest_city"], row["loyalty_tier"],
                    row["raw_room_type"], row["booking_date"], row["checkin_date"],
                    row["checkout_date"], row["channel"], row["booking_status"],
                    _safe_int(row["rooms_booked"]), _safe_float(row["rate_amount"]),
                    row["currency"], _safe_float(row["discount_amount"]),
                    ts, bk_file.name, rhash, "PENDING", now_iso,
                ))
                bk_cnt += 1
                if len(buf) >= bsize:
                    _flush_batch(db, conn, bk_sql, buf)
        _flush_batch(db, conn, bk_sql, buf)
    res.rows_by_source["bookings"] = bk_cnt
    res.max_ts_by_source["bookings"] = bk_max_ts

    # 2. Room Inventory CSV
    inv_file = cfg.raw_dir / "room_inventory" / f"inventory_{run_date_str}.csv"
    inv_wm = watermarks.get("room_inventory", "")
    inv_cnt = 0
    inv_max_ts = ""
    if inv_file.exists():
        st_inv = db.tbl("staging", "room_inventory")
        inv_sql = (
            f"INSERT INTO {st_inv} ("
            "batch_id, run_date, property_code, raw_room_type, snapshot_date, "
            "total_rooms, available_rooms, sold_rooms, blocked_rooms, adr_amount, "
            "currency, source_updated_at, source_file, record_hash, dq_status, ingested_at"
            f") VALUES ({','.join([p]*16)})"
        )
        buf = []
        with inv_file.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                ts = row["source_updated_at"]
                if inv_wm and ts <= inv_wm:
                    continue
                if ts > inv_max_ts:
                    inv_max_ts = ts
                rhash = _hash_fields(
                    row["property_code"], row["raw_room_type"], row["snapshot_date"],
                    row["total_rooms"], row["available_rooms"], row["sold_rooms"],
                    row["blocked_rooms"], row["adr_amount"], row["currency"], ts,
                )
                buf.append((
                    batch_id, run_date_str,
                    row["property_code"] or None, row["raw_room_type"] or None,
                    row["snapshot_date"] or None,
                    _safe_int(row["total_rooms"]), _safe_int(row["available_rooms"]),
                    _safe_int(row["sold_rooms"]), _safe_int(row["blocked_rooms"]),
                    _safe_float(row["adr_amount"]), row["currency"],
                    ts, inv_file.name, rhash, "PENDING", now_iso,
                ))
                inv_cnt += 1
                if len(buf) >= bsize:
                    _flush_batch(db, conn, inv_sql, buf)
        _flush_batch(db, conn, inv_sql, buf)
    res.rows_by_source["room_inventory"] = inv_cnt
    res.max_ts_by_source["room_inventory"] = inv_max_ts

    # 3. Guest Stays JSONL
    stays_file = cfg.raw_dir / "guest_stays" / f"stays_{run_date_str}.jsonl"
    stays_wm = watermarks.get("guest_stays", "")
    stays_cnt = 0
    stays_max_ts = ""
    if stays_file.exists():
        st_stays = db.tbl("staging", "guest_stays")
        stays_sql = (
            f"INSERT INTO {st_stays} ("
            "batch_id, run_date, stay_id, booking_id, property_code, guest_id, "
            "raw_room_type, checkin_date, checkout_date, stay_status, actual_nights, "
            "room_revenue, incidental_charges, currency, source_updated_at, "
            "source_file, record_hash, dq_status, ingested_at"
            f") VALUES ({','.join([p]*19)})"
        )
        buf = []
        with stays_file.open("r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                row = json.loads(line)
                ts = row["source_updated_at"]
                if stays_wm and ts <= stays_wm:
                    continue
                if ts > stays_max_ts:
                    stays_max_ts = ts
                rhash = _hash_fields(
                    row["stay_id"], row["booking_id"], row["property_code"],
                    row["stay_status"], row["actual_nights"], row["room_revenue"],
                    row["incidental_charges"], row["currency"], ts,
                )
                buf.append((
                    batch_id, run_date_str,
                    row.get("stay_id") or None, row.get("booking_id") or None,
                    row.get("property_code") or None, row.get("guest_id") or None,
                    row.get("raw_room_type"), row.get("checkin_date"), row.get("checkout_date"),
                    row.get("stay_status"), _safe_int(row.get("actual_nights")),
                    _safe_float(row.get("room_revenue")), _safe_float(row.get("incidental_charges")),
                    row.get("currency"), ts, stays_file.name, rhash, "PENDING", now_iso,
                ))
                stays_cnt += 1
                if len(buf) >= bsize:
                    _flush_batch(db, conn, stays_sql, buf)
        _flush_batch(db, conn, stays_sql, buf)
    res.rows_by_source["guest_stays"] = stays_cnt
    res.max_ts_by_source["guest_stays"] = stays_max_ts

    # 4. Reviews API
    rev_wm = watermarks.get("reviews", "")
    rev_items = _fetch_reviews_from_api(cfg, run_date_str, rev_wm or None)
    rev_cnt = 0
    rev_max_ts = ""
    if rev_items:
        st_rev = db.tbl("staging", "reviews")
        rev_sql = (
            f"INSERT INTO {st_rev} ("
            "batch_id, run_date, review_id, booking_id, property_code, guest_id, "
            "review_date, rating, cleanliness_score, service_score, value_score, "
            "review_text, source_updated_at, source_endpoint, record_hash, dq_status, ingested_at"
            f") VALUES ({','.join([p]*17)})"
        )
        buf = []
        for row in rev_items:
            ts = row["source_updated_at"]
            if ts > rev_max_ts:
                rev_max_ts = ts
            rhash = _hash_fields(
                row["review_id"], row["booking_id"], row["property_code"],
                row["rating"], row.get("review_text", ""), ts,
            )
            buf.append((
                batch_id, run_date_str,
                row.get("review_id") or None, row.get("booking_id") or None,
                row.get("property_code") or None, row.get("guest_id") or None,
                row.get("review_date"), _safe_float(row.get("rating")),
                _safe_float(row.get("cleanliness_score")), _safe_float(row.get("service_score")),
                _safe_float(row.get("value_score")), row.get("review_text"),
                ts, "/api/v1/reviews", rhash, "PENDING", now_iso,
            ))
            rev_cnt += 1
            if len(buf) >= bsize:
                _flush_batch(db, conn, rev_sql, buf)
        _flush_batch(db, conn, rev_sql, buf)
    res.rows_by_source["reviews"] = rev_cnt
    res.max_ts_by_source["reviews"] = rev_max_ts

    return res
