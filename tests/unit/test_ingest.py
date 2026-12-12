import json

import boto3
import pytest

from src.ingest import handler as ingest
from tests.unit.conftest import Resources


def _api_event(body: object) -> dict:
    return {
        "body": json.dumps(body),
        "headers": {"User-Agent": "Mozilla/5.0 (Windows NT 10.0) Chrome/120"},
        "requestContext": {"identity": {"sourceIp": "10.0.0.1"}},
    }


def test_valid_event_goes_to_sqs(aws: Resources) -> None:
    resp = ingest.handler(_api_event({"event_type": "click", "user_id": "u1"}))

    assert resp["statusCode"] == 202
    event_id = json.loads(resp["body"])["event_id"]
    msgs = boto3.client("sqs").receive_message(QueueUrl=aws.ingest_queue_url)["Messages"]
    body = json.loads(msgs[0]["Body"])
    assert body["event_id"] == event_id
    assert body["source_ip"] == "10.0.0.1"
    assert "Chrome" in body["user_agent"]


def test_valid_event_goes_to_kinesis(aws: Resources, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAM_MODE", "kinesis")
    resp = ingest.handler(_api_event({"event_type": "view", "user_id": "u2"}))

    assert resp["statusCode"] == 202
    kinesis = boto3.client("kinesis")
    shard = kinesis.describe_stream(StreamName=aws.stream_name)["StreamDescription"]["Shards"][0]
    it = kinesis.get_shard_iterator(
        StreamName=aws.stream_name, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
    )["ShardIterator"]
    records = kinesis.get_records(ShardIterator=it)["Records"]
    assert json.loads(records[0]["Data"])["event_id"] == json.loads(resp["body"])["event_id"]


@pytest.mark.parametrize("body", [{"user_id": "u1"}, {"event_type": "", "user_id": "u1"}])
def test_invalid_event_returns_400(aws: Resources, body: dict) -> None:
    resp = ingest.handler(_api_event(body))
    assert resp["statusCode"] == 400
    assert json.loads(resp["body"])["errors"]
