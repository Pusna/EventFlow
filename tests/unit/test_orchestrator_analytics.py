from datetime import date

import boto3
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from src.analytics import report
from src.common.config import Settings
from src.common.models import EnrichedEvent
from src.orchestrator import handlers, local_run
from src.worker.repositories import rds
from tests.unit.conftest import Resources


def test_start_handler_defaults_to_yesterday() -> None:
    assert handlers.start_handler({"date": "2026-01-02"})["date"] == "2026-01-02"
    assert date.fromisoformat(handlers.start_handler({})["date"]) < date.today()
    with pytest.raises(ValueError):
        handlers.start_handler({"date": "bad"})


def test_check_handler_raises_when_summary_missing(aws: Resources) -> None:
    with pytest.raises(handlers.ResultNotReadyError):
        handlers.check_handler({"date": "2026-01-02"})


def test_local_run_executes_all_steps(aws: Resources, tmp_path, monkeypatch) -> None:
    url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    rds.Base.metadata.create_all(create_engine(url))
    monkeypatch.setenv("DATABASE_URL", url)
    event = EnrichedEvent(event_type="click", user_id="u1")
    with Session(create_engine(url)) as s:
        rds.save_events(s, [event])
    day = event.received_at.date().isoformat()

    result = local_run.run(day)
    local_run.main(["--date", day])

    assert result["total"] == 1
    assert "1 подій" in result["message"]


def test_daily_report_queries_athena_and_sends_email(aws: Resources, monkeypatch) -> None:
    monkeypatch.setenv("REPORT_SENDER", "reports@example.com")
    monkeypatch.setenv("REPORT_RECIPIENT", "me@example.com")
    boto3.client("ses").verify_email_identity(EmailAddress="reports@example.com")

    result = report.handler({"date": "2026-01-02"})
    report.main([])

    assert result["s3_key"] == "reports/date=2026-01-02/report.csv"
    body = boto3.client("s3").get_object(Bucket=aws.reports_bucket, Key=result["s3_key"])["Body"]
    assert body.read().decode().startswith("event_type,count")
    stats = boto3.client("ses").get_send_quota()
    assert stats["SentLast24Hours"] == 2


def test_build_csv() -> None:
    assert report.build_csv([("click", 3)]) == "event_type,count\nclick,3\n"


def test_query_daily_counts_parses_rows(monkeypatch) -> None:
    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return None

        def execute(self, sql, params):
            assert params == {"y": "2026", "m": "01", "d": "02"}

        def fetchall(self):
            return [("click", "5")]

    class FakeConn:
        def cursor(self):
            return FakeCursor()

    monkeypatch.setattr(report, "connect", lambda **kw: FakeConn())
    rows = report.query_daily_counts(date(2026, 1, 2), Settings(reports_bucket="r"))
    assert rows == [("click", 5)]
