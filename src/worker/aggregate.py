"""ECS-задача агрегація DailyAggregation"""

from __future__ import annotations

import argparse
import json
import os
from datetime import date
from typing import Any

import boto3
from sqlalchemy.orm import Session

from src.common.config import Settings, daily_summary_key
from src.common.logging import get_logger
from src.worker.repositories import rds

log = get_logger(__name__)


def run_aggregation(day: date, settings: Settings) -> dict[str, Any]:
    with Session(rds.make_engine(settings)) as session:
        rows = rds.aggregate_day(session, day)
    summary = {"date": day.isoformat(), "total": sum(r["count"] for r in rows), "by_type": rows}
    boto3.client("s3").put_object(
        Bucket=settings.reports_bucket,
        Key=daily_summary_key(day),
        Body=json.dumps(summary).encode(),
    )
    log.info("daily_aggregation_done", date=day.isoformat(), total=summary["total"])
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default=os.environ.get("AGG_DATE"))
    args = parser.parse_args(argv)
    run_aggregation(date.fromisoformat(args.date), Settings())


if __name__ == "__main__":  # pragma: no cover
    main()
