import json
from datetime import date
from unittest.mock import MagicMock

import boto3
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from src.common.config import Settings, daily_summary_key
from src.common.models import EnrichedEvent
from src.worker import aggregate, main
from src.worker.consumers.sqs import SqsConsumer
from src.worker.repositories import opensearch, rds
from tests.unit.conftest import Resources


@pytest.fixture
def db_url(tmp_path, monkeypatch: pytest.MonkeyPatch) -> str:
    url = f"sqlite:///{tmp_path / 'test.db'}"
    rds.Base.metadata.create_all(create_engine(url))
    monkeypatch.setenv("DATABASE_URL", url)
    return url


@pytest.fixture
def bulk(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    mock = MagicMock(side_effect=lambda client, actions: (len(actions), []))
    monkeypatch.setattr(opensearch.helpers, "bulk", mock)
    return mock


def _event(event_type: str = "click", user: str = "u1") -> EnrichedEvent:
    return EnrichedEvent(event_type=event_type, user_id=user, device={"browser": "Chrome"})


def test_poll_once_saves_indexes_publishes_and_deletes(aws: Resources, db_url: str, bulk) -> None:
    sqs = boto3.client("sqs")
    events = [_event(), _event("view", "u2")]
    for e in events:
        sqs.send_message(QueueUrl=aws.tasks_queue_url, MessageBody=e.model_dump_json())
    settings = Settings()
    consumer = SqsConsumer(settings, create_engine(db_url), MagicMock())

    assert consumer.poll_once(wait_seconds=0) == 2
    assert consumer.poll_once(wait_seconds=0) == 0

    with Session(create_engine(db_url)) as s:
        assert len(s.scalars(select(rds.EventRow)).all()) == 2
        hourly = s.scalars(select(rds.HourlyAggregate)).all()
        assert sorted(h.event_type for h in hourly) == ["click", "view"]
    actions = bulk.call_args.args[1]
    assert {a["_id"] for a in actions} == {e.event_id for e in events}
    assert consumer.processed == 2


def test_duplicate_delivery_is_idempotent(aws: Resources, db_url: str, bulk) -> None:
    consumer = SqsConsumer(Settings(), create_engine(db_url), MagicMock())
    e = _event()
    assert consumer.handle([e]) == [e.event_id]
    assert consumer.handle([e]) == []
    with Session(create_engine(db_url)) as s:
        assert s.scalars(select(rds.HourlyAggregate)).one().count == 1


def test_daily_aggregation_writes_summary(aws: Resources, db_url: str, monkeypatch) -> None:
    engine = create_engine(db_url)
    events = [_event(), _event(user="u2"), _event("view")]
    with Session(engine) as s:
        rds.save_events(s, events)
    day = events[0].received_at.date()

    summary = aggregate.run_aggregation(day, Settings())
    monkeypatch.setenv("AGG_DATE", day.isoformat())
    aggregate.main([])

    assert summary["total"] == 3
    obj = boto3.client("s3").get_object(Bucket=aws.reports_bucket, Key=daily_summary_key(day))
    assert json.loads(obj["Body"].read())["total"] == 3
    with Session(engine) as s:
        click = s.get(rds.DailyAggregate, (day, "click"))
        assert click is not None and click.count == 2 and click.unique_users == 2
        assert rds.aggregate_day(s, date(2000, 1, 1)) == []


def test_indexing_skipped_without_opensearch(aws: Resources, db_url: str, bulk) -> None:
    consumer = SqsConsumer(Settings(), create_engine(db_url), None)
    assert len(consumer.handle([_event()])) == 1
    bulk.assert_not_called()


def test_database_url_from_secret(aws: Resources) -> None:
    arn = boto3.client("secretsmanager").create_secret(
        Name="db",
        SecretString=json.dumps(
            {"username": "u", "password": "p", "host": "h", "port": 5432, "dbname": "d"}
        ),
    )["ARN"]
    url = rds.get_database_url(Settings(database_url="", db_secret_arn=arn))
    assert url == "postgresql+psycopg://u:p@h:5432/d"


def test_opensearch_client_local_and_aws() -> None:
    local = opensearch.make_client(Settings(opensearch_url="http://localhost:9200"))
    assert local.transport.hosts[0]["host"] == "localhost"
    aws_client = opensearch.make_client(
        Settings(opensearch_url="https://search-x.eu-central-1.es.amazonaws.com")
    )
    assert aws_client.transport.kwargs["http_auth"] is not None


def test_health_endpoint_and_ssm(aws: Resources, db_url: str, monkeypatch) -> None:
    boto3.client("ssm").put_parameter(Name="/eventflow/OPENSEARCH_INDEX", Value="ev", Type="String")
    monkeypatch.setenv("SSM_PREFIX", "/eventflow")
    monkeypatch.setenv("OPENSEARCH_URL", "http://localhost:9200")
    monkeypatch.delenv("OPENSEARCH_INDEX", raising=False)
    monkeypatch.setattr(SqsConsumer, "run", lambda self, stop: None)

    with TestClient(main.create_app()) as client:
        assert client.get("/health").json() == {"status": "ok", "processed": 0}
    import os

    assert os.environ["OPENSEARCH_INDEX"] == "ev"
    monkeypatch.delenv("OPENSEARCH_INDEX")
