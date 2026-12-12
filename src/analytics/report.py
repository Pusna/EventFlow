"""Щоденний звіт"""

from __future__ import annotations

import argparse
from datetime import UTC, date, datetime, timedelta
from typing import Any

import boto3
from pyathena import connect

from src.common.config import Settings
from src.common.logging import get_logger

log = get_logger(__name__)


def query_daily_counts(day: date, settings: Settings) -> list[tuple[str, int]]:
    sql = (
        f'SELECT event_type, count(*) AS cnt FROM "{settings.athena_database}".'
        f'"{settings.athena_table}" '
        "WHERE year = %(y)s AND month = %(m)s AND day = %(d)s "
        "GROUP BY event_type ORDER BY cnt DESC"
    )
    conn = connect(
        s3_staging_dir=f"s3://{settings.reports_bucket}/athena-results/",
        work_group=settings.athena_workgroup,
        region_name=settings.aws_region,
    )
    with conn.cursor() as cursor:
        cursor.execute(sql, {"y": f"{day:%Y}", "m": f"{day:%m}", "d": f"{day:%d}"})
        return [(str(r[0]), int(r[1])) for r in cursor.fetchall()]


def build_csv(rows: list[tuple[str, int]]) -> str:
    return "event_type,count\n" + "".join(f"{t},{n}\n" for t, n in rows)


def send_report(day: date, settings: Settings) -> dict[str, Any]:
    rows = query_daily_counts(day, settings)
    key = f"reports/date={day.isoformat()}/report.csv"
    boto3.client("s3").put_object(
        Bucket=settings.reports_bucket, Key=key, Body=build_csv(rows).encode()
    )
    total = sum(n for _, n in rows)
    lines = "\n".join(f"  {t}: {n}" for t, n in rows) or "  (подій немає)"
    boto3.client("ses").send_email(
        Source=settings.report_sender,
        Destination={"ToAddresses": [settings.report_recipient]},
        Message={
            "Subject": {"Data": f"EventFlow: звіт за {day.isoformat()}"},
            "Body": {
                "Text": {
                    "Data": f"Подій за {day.isoformat()}: {total}\n{lines}\n\n"
                    f"CSV: s3://{settings.reports_bucket}/{key}"
                }
            },
        },
    )
    log.info("daily_report_sent", date=day.isoformat(), total=total, key=key)
    return {"date": day.isoformat(), "total": total, "s3_key": key}


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    day = event.get("date") or (datetime.now(UTC).date() - timedelta(days=1)).isoformat()
    return send_report(date.fromisoformat(day), Settings())


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date")
    args = parser.parse_args(argv)
    print(handler({"date": args.date} if args.date else {}))


if __name__ == "__main__":  # pragma: no cover
    main()
