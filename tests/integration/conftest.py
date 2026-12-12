"""Інтеграційні тести"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import boto3
import pytest
import requests
from alembic import command
from alembic.config import Config

MOTO_URL = os.environ.get("MOTO_URL", "http://localhost:5000")
DATABASE_URL = os.environ.get(
    "INTEGRATION_DATABASE_URL", "postgresql+psycopg://eventflow:eventflow@localhost:5433/eventflow"
)
OPENSEARCH_URL = os.environ.get("INTEGRATION_OPENSEARCH_URL", "http://localhost:9200")
ROOT = Path(__file__).resolve().parents[2]


def _reachable(url: str) -> bool:
    try:
        requests.get(url, timeout=2)
    except requests.ConnectionError:
        return False
    return True


@pytest.fixture(scope="session", autouse=True)
def moto_server() -> None:
    if not _reachable(f"{MOTO_URL}/moto-api/"):
        pytest.skip(f"moto-сервер недоступний ({MOTO_URL}); запустіть docker compose up -d")


@pytest.fixture(autouse=True)
def aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ENDPOINT_URL", MOTO_URL)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-central-1")
    monkeypatch.setenv("DATABASE_URL", DATABASE_URL)


@pytest.fixture(scope="session")
def migrated_db() -> str:
    os.environ["DATABASE_URL"] = DATABASE_URL
    command.upgrade(Config(str(ROOT / "src/worker/alembic.ini")), "head")
    return DATABASE_URL


@pytest.fixture
def resources(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, str]]:
    suffix = uuid.uuid4().hex[:8]
    sqs = boto3.client("sqs", endpoint_url=MOTO_URL)
    res = {
        "INGEST_QUEUE_URL": sqs.create_queue(QueueName=f"it-ingest-{suffix}")["QueueUrl"],
        "TASKS_QUEUE_URL": sqs.create_queue(QueueName=f"it-tasks-{suffix}")["QueueUrl"],
        "INGEST_STREAM_NAME": f"it-stream-{suffix}",
        "RAW_BUCKET": f"it-raw-{suffix}",
        "REPORTS_BUCKET": f"it-reports-{suffix}",
        "EVENTS_TABLE": f"it-events-{suffix}",
        "EVENT_BUS_NAME": "default",
        "OPENSEARCH_INDEX": f"it-events-{suffix}",
    }
    s3 = boto3.client("s3", endpoint_url=MOTO_URL, region_name="eu-central-1")
    for bucket in (res["RAW_BUCKET"], res["REPORTS_BUCKET"]):
        s3.create_bucket(
            Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"}
        )
    boto3.client("dynamodb", endpoint_url=MOTO_URL, region_name="eu-central-1").create_table(
        TableName=res["EVENTS_TABLE"],
        KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    boto3.client("kinesis", endpoint_url=MOTO_URL, region_name="eu-central-1").create_stream(
        StreamName=res["INGEST_STREAM_NAME"], ShardCount=1
    )
    for key, value in res.items():
        monkeypatch.setenv(key, value)
    yield res


@pytest.fixture
def opensearch_url() -> str:
    if not _reachable(OPENSEARCH_URL):
        pytest.skip("OpenSearch не запущено (docker compose --profile search up -d)")
    return OPENSEARCH_URL
