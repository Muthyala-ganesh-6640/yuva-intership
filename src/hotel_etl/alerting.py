"""Structured alerting: persists to meta.alerts, emits JSON logs, and optionally POSTs webhook."""

from __future__ import annotations

import json
import logging
import urllib.request
from datetime import datetime, timezone
from typing import Any

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from hotel_etl.db import WarehouseDB

logger = logging.getLogger("hotel_etl.alerts")


def emit_alert(
    db: WarehouseDB,
    conn: Any,
    batch_id: str | None,
    run_date: str | None,
    severity: str,
    alert_type: str,
    message: str,
    payload: dict[str, Any] | None = None,
    webhook_url: str | None = None,
) -> None:
    """Log, persist, and optionally dispatch a pipeline/DQ alert."""
    now_iso = datetime.now(timezone.utc).isoformat()
    payload_str = json.dumps(payload or {}, default=str)
    delivered_via = "log+db"

    log_fn = logger.critical if severity == "CRITICAL" else (
        logger.warning if severity == "WARNING" else logger.info
    )
    log_fn(
        "[ALERT][%s][%s] batch=%s run_date=%s msg=%s payload=%s",
        severity,
        alert_type,
        batch_id,
        run_date,
        message,
        payload_str,
    )

    if webhook_url:
        body = {
            "severity": severity,
            "alert_type": alert_type,
            "batch_id": batch_id,
            "run_date": run_date,
            "message": message,
            "payload": payload or {},
            "timestamp": now_iso,
        }
        try:
            if httpx is not None:
                resp = httpx.post(webhook_url, json=body, timeout=3.0)
                if resp.status_code < 400:
                    delivered_via = "log+db+webhook"
            else:  # pragma: no cover
                req = urllib.request.Request(
                    webhook_url,
                    data=json.dumps(body).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=3.0) as resp:
                    if resp.status < 400:
                        delivered_via = "log+db+webhook"
        except Exception as exc:  # pragma: no cover - network fallback
            logger.warning("Webhook alert delivery failed: %s", exc)

    alerts_tbl = db.tbl("meta", "alerts")
    p = db.ph
    if db.backend == "postgres":
        sql = (
            f"INSERT INTO {alerts_tbl} "
            "(batch_id, run_date, severity, alert_type, message, payload_json, delivered_via, created_at) "
            f"VALUES ({p}, {p}, {p}, {p}, {p}, {p}::jsonb, {p}, {p})"
        )
    else:
        sql = (
            f"INSERT INTO {alerts_tbl} "
            "(batch_id, run_date, severity, alert_type, message, payload_json, delivered_via, created_at) "
            f"VALUES ({p}, {p}, {p}, {p}, {p}, {p}, {p}, {p})"
        )
    db.execute(
        conn,
        sql,
        (batch_id, run_date, severity, alert_type, message, payload_str, delivered_via, now_iso),
    )
