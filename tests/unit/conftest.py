"""Фікстури unit-тестів"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

import boto3
import pytest
from moto import mock_aws


@dataclass
class Resources:
    ingest_queue_url: str
    tasks_queue_url: str
    raw_bucket: str
    reports_bucket: str
    events_table: str
    stream_name: str
    topic_arn: str


@pytest.fixture(autouse=True)
def aws_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key, value in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_DEFAULT_REGION": "eu-central-1",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)


@pytest.fixture
def aws(monkeypatch: pytest.MonkeyPatch) -> Iterator[Resources]:
    with mock_aws():
        sqs = boto3.client("sqs")
        s3 = boto3.client("s3")
        res = Resources(
            ingest_queue_url=sqs.create_queue(QueueName="ingest")["QueueUrl"],
            tasks_queue_url=sqs.create_queue(QueueName="tasks")["QueueUrl"],
            raw_bucket="raw",
            reports_bucket="reports",
            events_table="events",
            stream_name="ingest-stream",
            topic_arn=boto3.client("sns").create_topic(Name="alerts")["TopicArn"],
        )
        for bucket in (res.raw_bucket, res.reports_bucket):
            s3.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
            )
        boto3.client("dynamodb").create_table(
            TableName=res.events_table,
            KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        boto3.client("kinesis").create_stream(StreamName=res.stream_name, ShardCount=1)
        env = {
            "INGEST_QUEUE_URL": res.ingest_queue_url,
            "INGEST_STREAM_NAME": res.stream_name,
            "TASKS_QUEUE_URL": res.tasks_queue_url,
            "RAW_BUCKET": res.raw_bucket,
            "REPORTS_BUCKET": res.reports_bucket,
            "EVENTS_TABLE": res.events_table,
            "ALERTS_TOPIC_ARN": res.topic_arn,
        }
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        yield res
