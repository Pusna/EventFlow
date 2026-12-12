from __future__ import annotations

import base64
import json

import boto3
import pytest
from opensearchpy import OpenSearch
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from src.common.config import Settings
from src.ingest.handler import handler as ingest
from src.processor.handler import handler as processor
from src.worker.consumers.sqs import SqsConsumer
from src.worker.repositories import rds

pytestmark = pytest.mark.integration


def _post(n: int) -> list[str]:
    ids = []
    for i in range(n):
        resp = ingest(
            {
                "body": json.dumps({"event_type": "click", "user_id": f"u{i}"}),
                "headers": {"User-Agent": "Mozilla/5.0 (X11; Linux) Firefox/133"},
                "requestContext": {"identity": {"sourceIp": "192.0.2.1"}},
            }
        )
        assert resp["statusCode"] == 202
        ids.append(json.loads(resp["body"])["event_id"])
    return ids


def _sqs_records(queue_url: str) -> list[dict]:
    msgs = boto3.client("sqs").receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)
    return [{"messageId": m["MessageId"], "body": m["Body"]} for m in msgs["Messages"]]


def _kinesis_records(stream: str) -> list[dict]:
    kinesis = boto3.client("kinesis")
    shard = kinesis.describe_stream(StreamName=stream)["StreamDescription"]["Shards"][0]
    it = kinesis.get_shard_iterator(
        StreamName=stream, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    return [
        {
            "kinesis": {
                "sequenceNumber": r["SequenceNumber"],
                "data": base64.b64encode(r["Data"]).decode(),
            }
        }
        for r in kinesis.get_records(ShardIterator=it)["Records"]
    ]


def _assert_stores(ids: list[str], resources: dict[str, str], db_url: str) -> None:
    s3 = boto3.client("s3")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=resources["RAW_BUCKET"])["Contents"]]
    lines = "".join(
        s3.get_object(Bucket=resources["RAW_BUCKET"], Key=k)["Body"].read().decode() for k in keys
    )
    assert {json.loads(x)["event_id"] for x in lines.splitlines()} == set(ids)
    table = boto3.resource("dynamodb").Table(resources["EVENTS_TABLE"])
    assert all("Item" in table.get_item(Key={"event_id": i}) for i in ids)

    consumer = SqsConsumer(Settings(), create_engine(db_url), None)
    assert consumer.poll_once(wait_seconds=1) == len(ids)
    with Session(create_engine(db_url)) as session:
        rows = session.scalars(select(rds.EventRow).where(rds.EventRow.event_id.in_(ids))).all()
        assert len(rows) == len(ids)
        assert {r.browser for r in rows} == {"Firefox"}


def test_sqs_mode_end_to_end(resources: dict[str, str], migrated_db: str) -> None:
    ids = _post(3)
    result = processor({"Records": _sqs_records(resources["INGEST_QUEUE_URL"])})
    assert result["batchItemFailures"] == []
    _assert_stores(ids, resources, migrated_db)


def test_kinesis_mode_end_to_end(
    resources: dict[str, str], migrated_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAM_MODE", "kinesis")
    ids = _post(2)
    processor({"Records": _kinesis_records(resources["INGEST_STREAM_NAME"])})
    _assert_stores(ids, resources, migrated_db)


def test_worker_indexes_into_opensearch(
    resources: dict[str, str], migrated_db: str, opensearch_url: str
) -> None:
    ids = _post(2)
    processor({"Records": _sqs_records(resources["INGEST_QUEUE_URL"])})
    search = OpenSearch(hosts=[opensearch_url])
    consumer = SqsConsumer(Settings(), create_engine(migrated_db), search)
    assert consumer.poll_once(wait_seconds=1) == 2
    search.indices.refresh(index=resources["OPENSEARCH_INDEX"])
    count = search.count(
        index=resources["OPENSEARCH_INDEX"], body={"query": {"ids": {"values": ids}}}
    )
    assert count["count"] == 2
