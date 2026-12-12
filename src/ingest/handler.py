from __future__ import annotations

import json
from typing import Any

import boto3
from pydantic import ValidationError

from src.common.config import Settings
from src.common.logging import get_logger
from src.common.models import Event, EventIn

log = get_logger(__name__)


def _response(status: int, body: dict[str, Any]) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def publish(event: Event, settings: Settings) -> None:
    data = event.model_dump_json()
    if settings.stream_mode == "kinesis":
        boto3.client("kinesis").put_record(
            StreamName=settings.ingest_stream_name,
            Data=data.encode(),
            PartitionKey=event.user_id,
        )
    else:
        boto3.client("sqs").send_message(QueueUrl=settings.ingest_queue_url, MessageBody=data)


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    try:
        payload = EventIn.model_validate_json(event.get("body") or "")
    except ValidationError as exc:
        return _response(400, {"errors": exc.errors(include_url=False, include_context=False)})

    identity = (event.get("requestContext") or {}).get("identity") or {}
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    accepted = Event(
        **payload.model_dump(),
        source_ip=identity.get("sourceIp"),
        user_agent=headers.get("user-agent") or identity.get("userAgent"),
    )
    publish(accepted, Settings())
    log.info("event_accepted", event_id=accepted.event_id, event_type=accepted.event_type)
    return _response(202, {"event_id": accepted.event_id})
