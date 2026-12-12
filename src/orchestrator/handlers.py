"""Lambda-кроки"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

import boto3

from src.common.config import Settings, daily_summary_key
from src.common.logging import get_logger

log = get_logger(__name__)


class ResultNotReadyError(Exception):
    pass


def start_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    day = event.get("date") or (datetime.now(UTC).date() - timedelta(days=1)).isoformat()
    date.fromisoformat(day)
    log.info("daily_aggregation_started", date=day)
    return {"date": day, "started_at": datetime.now(UTC).isoformat()}


def check_handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    settings = Settings()
    day = date.fromisoformat(event["date"])
    s3 = boto3.client("s3")
    try:
        obj = s3.get_object(Bucket=settings.reports_bucket, Key=daily_summary_key(day))
    except s3.exceptions.NoSuchKey as exc:
        raise ResultNotReadyError(f"summary for {day} not found") from exc
    summary = json.loads(obj["Body"].read())
    message = f"DailyAggregation {day}: оброблено {summary['total']} подій"
    log.info("daily_aggregation_checked", date=day.isoformat(), total=summary["total"])
    return {"date": day.isoformat(), "total": summary["total"], "message": message}
