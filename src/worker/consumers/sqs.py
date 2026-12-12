"""SQS-консюмер воркера"""

from __future__ import annotations

import json
import threading
from collections import Counter
from typing import Any

import boto3
from opensearchpy import OpenSearch
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from src.common.config import Settings
from src.common.logging import get_logger
from src.common.models import EnrichedEvent
from src.worker.repositories import opensearch, rds

log = get_logger(__name__)

EVENT_SOURCE = "eventflow.worker"


class SqsConsumer:
    def __init__(self, settings: Settings, engine: Engine, search: OpenSearch | None) -> None:
        self.settings = settings
        self.engine = engine
        self.search = search
        self.sqs = boto3.client("sqs")
        self.events = boto3.client("events")
        self.processed = 0

    def handle(self, events: list[EnrichedEvent]) -> list[str]:
        """Обробляє пачку подій повертає id щойно збережених"""
        with Session(self.engine) as session:
            new_ids = rds.save_events(session, events)
        if self.search is not None:
            opensearch.index_events(self.search, self.settings.opensearch_index, events)
        else:
            log.info("opensearch_skipped", count=len(events))
        detail = {
            "processed": len(events),
            "new": len(new_ids),
            "event_types": dict(Counter(e.event_type for e in events)),
        }
        self.events.put_events(
            Entries=[
                {
                    "Source": EVENT_SOURCE,
                    "DetailType": "EventsProcessed",
                    "Detail": json.dumps(detail),
                    "EventBusName": self.settings.event_bus_name,
                }
            ]
        )
        self.processed += len(events)
        log.info("batch_done", **detail)
        return new_ids

    def poll_once(self, wait_seconds: int = 20) -> int:
        resp = self.sqs.receive_message(
            QueueUrl=self.settings.tasks_queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=wait_seconds,
        )
        messages: list[dict[str, Any]] = resp.get("Messages", [])
        if not messages:
            return 0
        events = [EnrichedEvent.model_validate_json(m["Body"]) for m in messages]
        self.handle(events)
        self.sqs.delete_message_batch(
            QueueUrl=self.settings.tasks_queue_url,
            Entries=[
                {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]} for i, m in enumerate(messages)
            ],
        )
        return len(messages)

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once()
            except Exception:
                log.exception("poll_failed")
                stop.wait(5)
