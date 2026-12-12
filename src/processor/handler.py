"""Lambda Processor: тригер SQS або Kinesis"""

from __future__ import annotations

import base64
import json
import uuid
from collections import defaultdict
from typing import Any

import boto3
from pydantic import ValidationError

from src.common.config import Settings
from src.common.logging import get_logger
from src.common.models import EnrichedEvent, Event

log = get_logger(__name__)


def parse_user_agent(ua: str | None) -> dict[str, Any]:
    ua = ua or ""
    browser = "other"
    for name in ("Edg", "OPR", "Chrome", "Firefox", "Safari", "curl", "python"):
        if name in ua:
            browser = {"Edg": "Edge", "OPR": "Opera"}.get(name, name)
            break
    os_name = "other"
    for token, name in (
        ("Android", "Android"),
        ("iPhone", "iOS"),
        ("iPad", "iOS"),
        ("Windows", "Windows"),
        ("Mac OS", "macOS"),
        ("Linux", "Linux"),
    ):
        if token in ua:
            os_name = name
            break
    return {"browser": browser, "os": os_name, "is_mobile": "Mobile" in ua or os_name == "iOS"}


def lookup_geo(ip: str | None) -> dict[str, Any]:
    return {"ip": ip, "country": "unknown", "city": "unknown"}


def enrich(event: Event) -> EnrichedEvent:
    return EnrichedEvent(
        **event.model_dump(),
        geo=lookup_geo(event.source_ip),
        device=parse_user_agent(event.user_agent),
    )


def _read_record(record: dict[str, Any]) -> tuple[str, str]:
    if "kinesis" in record:
        data = base64.b64decode(record["kinesis"]["data"]).decode()
        return record["kinesis"]["sequenceNumber"], data
    return record["messageId"], record["body"]


def s3_key(event: EnrichedEvent) -> str:
    t = event.received_at
    return f"year={t:%Y}/month={t:%m}/day={t:%d}/hour={t:%H}/"


def process(events: list[EnrichedEvent], settings: Settings) -> None:
    by_prefix: dict[str, list[EnrichedEvent]] = defaultdict(list)
    for e in events:
        by_prefix[s3_key(e)].append(e)
    s3 = boto3.client("s3")
    for prefix, items in by_prefix.items():
        body = "\n".join(e.model_dump_json() for e in items) + "\n"
        s3.put_object(
            Bucket=settings.raw_bucket, Key=f"{prefix}{uuid.uuid4()}.json", Body=body.encode()
        )

    table = boto3.resource("dynamodb").Table(settings.events_table)
    with table.batch_writer(overwrite_by_pkeys=["event_id"]) as batch:
        for e in events:
            batch.put_item(
                Item={
                    "event_id": e.event_id,
                    "event_type": e.event_type,
                    "user_id": e.user_id,
                    "timestamp": e.timestamp.isoformat(),
                    "received_at": e.received_at.isoformat(),
                    "status": "processed",
                    "properties": json.dumps(e.properties),
                }
            )

    sqs = boto3.client("sqs")
    for i in range(0, len(events), 10):
        chunk = events[i : i + 10]
        sqs.send_message_batch(
            QueueUrl=settings.tasks_queue_url,
            Entries=[
                {"Id": str(n), "MessageBody": e.model_dump_json()} for n, e in enumerate(chunk)
            ],
        )


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    events: list[EnrichedEvent] = []
    failures: list[dict[str, str]] = []
    for record in event.get("Records", []):
        record_id, body = _read_record(record)
        try:
            events.append(enrich(Event.model_validate_json(body)))
        except ValidationError:
            log.warning("invalid_record", record_id=record_id)
            failures.append({"itemIdentifier": record_id})
    if events:
        process(events, Settings())
    log.info("batch_processed", processed=len(events), failed=len(failures))
    return {"batchItemFailures": failures}
