import base64
import json

import boto3

from src.common.models import Event
from src.processor import handler as processor
from tests.unit.conftest import Resources


def _event(**kw: object) -> Event:
    return Event(event_type="click", user_id="u1", source_ip="1.2.3.4", **kw)


def test_sqs_batch_fans_out_to_s3_dynamodb_and_tasks(aws: Resources) -> None:
    events = [_event(user_agent="Mozilla/5.0 (iPhone) Mobile Safari") for _ in range(12)]
    records = [{"messageId": str(i), "body": e.model_dump_json()} for i, e in enumerate(events)]

    result = processor.handler({"Records": records})

    assert result == {"batchItemFailures": []}
    objects = boto3.client("s3").list_objects_v2(Bucket=aws.raw_bucket)["Contents"]
    assert objects[0]["Key"].startswith("year=")
    assert "/month=" in objects[0]["Key"] and "/hour=" in objects[0]["Key"]
    item = (
        boto3.resource("dynamodb")
        .Table(aws.events_table)
        .get_item(Key={"event_id": events[0].event_id})["Item"]
    )
    assert item["status"] == "processed"
    sqs = boto3.client("sqs")
    attrs = sqs.get_queue_attributes(
        QueueUrl=aws.tasks_queue_url, AttributeNames=["ApproximateNumberOfMessages"]
    )["Attributes"]
    assert attrs["ApproximateNumberOfMessages"] == "12"
    task = json.loads(sqs.receive_message(QueueUrl=aws.tasks_queue_url)["Messages"][0]["Body"])
    assert task["device"] == {"browser": "Safari", "os": "iOS", "is_mobile": True}
    assert task["geo"]["country"] == "unknown"


def test_kinesis_records_and_invalid_record_reported(aws: Resources) -> None:
    good = _event()
    records = [
        {
            "kinesis": {
                "sequenceNumber": "1",
                "data": base64.b64encode(good.model_dump_json().encode()).decode(),
            }
        },
        {"kinesis": {"sequenceNumber": "2", "data": base64.b64encode(b"{}").decode()}},
    ]

    result = processor.handler({"Records": records})

    assert result == {"batchItemFailures": [{"itemIdentifier": "2"}]}
    table = boto3.resource("dynamodb").Table(aws.events_table)
    assert table.get_item(Key={"event_id": good.event_id})["Item"]["user_id"] == "u1"


def test_parse_user_agent_variants() -> None:
    assert processor.parse_user_agent(None) == {
        "browser": "other",
        "os": "other",
        "is_mobile": False,
    }
    ua = "Mozilla/5.0 (Windows NT 10.0) Chrome/120 Edg/120"
    assert processor.parse_user_agent(ua)["browser"] == "Edge"
    assert processor.parse_user_agent("curl/8.0")["browser"] == "curl"
