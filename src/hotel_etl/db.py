"""Dual-backend database adapter (PostgreSQL & SQLite) with schema initialization."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from hotel_etl.config import (
    ASSAM_HOLIDAYS,
    CANONICAL_ROOM_TYPES,
    GUWAHATI_PROPERTIES,
    PROPERTY_ROOM_ALIASES,
    PipelineConfig,
)


class WarehouseDB:
    """Thin database adapter supporting SQLite (local) and PostgreSQL (Docker/prod)."""

    def __init__(self, db_url: str):
        self.db_url = db_url
        if db_url.startswith("sqlite:///"):
            self.backend = "sqlite"
            self.sqlite_path = db_url.removeprefix("sqlite:///")
            if self.sqlite_path != ":memory:":
                Path(self.sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        elif db_url.startswith("postgresql"):
            self.backend = "postgres"
            self.sqlite_path = ""
        else:
            raise ValueError(f"Unsupported db_url scheme: {db_url}")

    def tbl(self, schema: str, name: str) -> str:
        """Resolve table name for current backend ('meta.watermarks' vs 'meta_watermarks')."""
        if self.backend == "postgres":
            return f"{schema}.{name}"
        if schema == "dw":
            return name
        if schema == "staging":
            return name.replace("staging_", "stg_") if name.startswith("staging_") else f"stg_{name}"
        if schema == "quarantine":
            return "quarantine_records" if name == "records" else f"quarantine_{name}"
        return f"{schema}_{name}"

    @property
    def ph(self) -> str:
        """Parameter placeholder ('?' for SQLite, '%s' for psycopg2)."""
        return "?" if self.backend == "sqlite" else "%s"

    def connect(self) -> Any:
        if self.backend == "sqlite":
            conn = sqlite3.connect(self.sqlite_path, timeout=60.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = NORMAL")
            conn.execute("PRAGMA temp_store = MEMORY")
            conn.execute("PRAGMA cache_size = -64000")
            conn.execute("PRAGMA foreign_keys = ON")
            return conn
        import psycopg2  # type: ignore

        conn = psycopg2.connect(self.db_url.replace("postgresql+psycopg2://", "postgresql://"))
        return conn

    @contextmanager
    def session(self) -> Iterator[Any]:
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def execute(self, conn: Any, sql: str, params: tuple[Any, ...] | list[Any] = ()) -> Any:
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur

    def executemany(self, conn: Any, sql: str, rows: list[tuple[Any, ...]]) -> None:
        if not rows:
            return
        cur = conn.cursor()
        if self.backend == "sqlite":
            cur.executemany(sql, rows)
        else:
            from psycopg2.extras import execute_batch  # type: ignore

            execute_batch(cur, sql, rows, page_size=5000)

    def fetchall(self, conn: Any, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cur = conn.cursor()
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def fetchone(self, conn: Any, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        rows = self.fetchall(conn, sql, params)
        return rows[0] if rows else None


def _season_for_month(month: int) -> str:
    if month in (12, 1):
        return "Winter Peak"
    if month == 4:
        return "Bihu Festive"
    if month in (6, 7, 8, 9):
        return "Monsoon"
    return "Regular"


def init_warehouse(cfg: PipelineConfig) -> WarehouseDB:
    """Create warehouse schema and seed reference dimensions idempotently."""
    db = WarehouseDB(cfg.db_url)
    with db.session() as conn:
        if db.backend == "sqlite":
            ddl_path = cfg.sql_dir / "sqlite" / "01_schema.sql"
            conn.executescript(ddl_path.read_text(encoding="utf-8"))
        else:
            for fname in (
                "01_schemas_and_meta.sql",
                "02_dimensions.sql",
                "03_facts_partitioned.sql",
                "04_indexes_and_tuning.sql",
            ):
                ddl_path = cfg.sql_dir / "postgres" / fname
                cur = conn.cursor()
                cur.execute(ddl_path.read_text(encoding="utf-8"))

        _seed_reference_data(db, conn)
    return db


def _seed_reference_data(db: WarehouseDB, conn: Any) -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    p = db.ph

    # 1. Seed 14 Guwahati properties
    prop_tbl = db.tbl("dw", "dim_property")
    prop_sql = (
        f"INSERT INTO {prop_tbl} "
        "(property_code, property_name, neighborhood, city, star_rating, total_rooms, is_active, updated_at) "
        f"VALUES ({p}, {p}, {p}, 'Guwahati', {p}, {p}, {'1' if db.backend == 'sqlite' else 'TRUE'}, {p}) "
        "ON CONFLICT (property_code) DO UPDATE SET "
        "property_name = EXCLUDED.property_name, neighborhood = EXCLUDED.neighborhood, "
        "star_rating = EXCLUDED.star_rating, total_rooms = EXCLUDED.total_rooms, updated_at = EXCLUDED.updated_at"
    )
    db.executemany(
        conn,
        prop_sql,
        [(code, name, hood, stars, rooms, now_iso) for code, name, hood, stars, rooms in GUWAHATI_PROPERTIES],
    )

    # 2. Seed canonical room types
    rt_tbl = db.tbl("dw", "dim_room_type")
    rt_sql = (
        f"INSERT INTO {rt_tbl} "
        "(canonical_code, canonical_name, tier_rank, max_occupancy, has_ac, updated_at) "
        f"VALUES ({p}, {p}, {p}, {p}, {p}, {p}) "
        "ON CONFLICT (canonical_code) DO UPDATE SET "
        "canonical_name = EXCLUDED.canonical_name, tier_rank = EXCLUDED.tier_rank, "
        "max_occupancy = EXCLUDED.max_occupancy, updated_at = EXCLUDED.updated_at"
    )
    db.executemany(
        conn,
        rt_sql,
        [
            (code, name, rank, occ, (1 if has_ac else 0) if db.backend == "sqlite" else has_ac, now_iso)
            for code, name, rank, occ, has_ac in CANONICAL_ROOM_TYPES
        ],
    )

    # 3. Seed property room type alias mappings
    map_tbl = db.tbl("dw", "ref_room_type_mapping")
    map_sql = (
        f"INSERT INTO {map_tbl} (property_code, raw_room_type, canonical_code) "
        f"VALUES ({p}, {p}, {p}) "
        "ON CONFLICT (property_code, raw_room_type) DO UPDATE SET canonical_code = EXCLUDED.canonical_code"
    )
    alias_rows = [
        (prop_code, raw_name, canon_code)
        for prop_code, mapping in PROPERTY_ROOM_ALIASES.items()
        for raw_name, canon_code in mapping.items()
    ]
    db.executemany(conn, map_sql, alias_rows)

    # 4. Seed dim_date (2024-01-01 to 2029-12-31) if empty
    date_tbl = db.tbl("dw", "dim_date")
    existing_dates = db.fetchone(conn, f"SELECT COUNT(*) AS cnt FROM {date_tbl}")
    if not existing_dates or existing_dates["cnt"] == 0:
        cur_d = date(2024, 1, 1)
        end_d = date(2029, 12, 31)
        date_rows: list[tuple[Any, ...]] = []
        fx_rows: list[tuple[Any, ...]] = []
        while cur_d <= end_d:
            d_str = cur_d.isoformat()
            d_key = int(cur_d.strftime("%Y%m%d"))
            dow = cur_d.weekday()
            is_wknd = dow >= 4  # Fri/Sat/Sun travel weekend or Sat/Sun; keep >=5 standard weekend
            is_wknd_val = (1 if dow >= 5 else 0) if db.backend == "sqlite" else (dow >= 5)
            is_hol = d_str in ASSAM_HOLIDAYS
            is_hol_val = (1 if is_hol else 0) if db.backend == "sqlite" else is_hol
            date_rows.append((
                d_key,
                d_str,
                cur_d.year,
                (cur_d.month - 1) // 3 + 1,
                cur_d.month,
                cur_d.strftime("%B"),
                cur_d.day,
                dow,
                cur_d.strftime("%A"),
                is_wknd_val,
                is_hol_val,
                _season_for_month(cur_d.month),
            ))
            # Deterministic daily USD->INR rate around 84.0 - 85.2
            day_offset = (cur_d - date(2025, 1, 1)).days
            usd_inr = round(83.85 + ((day_offset % 45) * 0.03), 4)
            fx_rows.append((d_str, "USD", "INR", usd_inr, "RBI_REF"))
            fx_rows.append((d_str, "INR", "INR", 1.0, "BASE"))
            cur_d += timedelta(days=1)

        date_sql = (
            f"INSERT INTO {date_tbl} "
            "(date_key, full_date, year, quarter, month, month_name, day_of_month, "
            "day_of_week, day_name, is_weekend, is_holiday_assam, season) "
            f"VALUES ({','.join([p]*12)}) ON CONFLICT (date_key) DO NOTHING"
        )
        db.executemany(conn, date_sql, date_rows)

        fx_tbl = db.tbl("dw", "dim_fx_rate")
        fx_sql = (
            f"INSERT INTO {fx_tbl} (fx_date, from_currency, to_currency, rate, source) "
            f"VALUES ({p}, {p}, {p}, {p}, {p}) "
            "ON CONFLICT (fx_date, from_currency, to_currency) DO UPDATE SET rate = EXCLUDED.rate"
        )
        db.executemany(conn, fx_sql, fx_rows)
