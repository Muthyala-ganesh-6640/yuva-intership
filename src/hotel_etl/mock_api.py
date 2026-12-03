"""Paginated FastAPI mock service for guest reviews and FX reference rates."""

from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query

DATA_DIR = Path(os.getenv("HOTEL_DATA_DIR", "data"))


def query_reviews_page(
    store_dir: Path,
    run_date: str | None = None,
    updated_since: str | None = None,
    page: int = 1,
    page_size: int = 5000,
) -> dict[str, Any]:
    """Read and paginate reviews from api_store with watermark filtering."""
    files = (
        [store_dir / f"reviews_{run_date}.json"]
        if run_date
        else sorted(store_dir.glob("reviews_*.json"))
    )
    records: list[dict[str, Any]] = []
    for path in files:
        if not path.exists():
            continue
        payload = json.loads(path.read_text(encoding="utf-8"))
        for row in payload.get("reviews", []):
            if updated_since and row.get("source_updated_at", "") <= updated_since:
                continue
            records.append(row)

    total = len(records)
    start = (page - 1) * page_size
    end = start + page_size
    items = records[start:end]
    return {
        "page": page,
        "page_size": page_size,
        "total": total,
        "has_more": end < total,
        "items": items,
    }


def create_app(data_dir: Path | None = None) -> FastAPI:
    store_dir = (data_dir or DATA_DIR) / "api_store"
    app = FastAPI(title="Guwahati OTA Reviews & FX API", version="1.0.0")

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/v1/reviews")
    async def get_reviews(
        run_date: str | None = Query(default=None, description="Target YYYY-MM-DD file"),
        updated_since: str | None = Query(default=None, description="ISO-8601 watermark timestamp"),
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=5000, ge=1, le=50000),
    ) -> dict[str, Any]:
        return query_reviews_page(
            store_dir=store_dir,
            run_date=run_date,
            updated_since=updated_since,
            page=page,
            page_size=page_size,
        )

    @app.get("/api/v1/fx-rates")
    async def get_fx_rate(fx_date: str = Query(...)) -> dict[str, Any]:
        d = date.fromisoformat(fx_date)
        offset = (d - date(2025, 1, 1)).days
        usd_inr = round(83.85 + ((offset % 45) * 0.03), 4)
        return {
            "fx_date": fx_date,
            "base": "USD",
            "quote": "INR",
            "rate": usd_inr,
            "source": "RBI_REF",
        }

    return app


app = create_app()
