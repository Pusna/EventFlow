"""Конфігурація з змінних оточення"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    stream_mode: str = field(default_factory=lambda: _env("STREAM_MODE", "sqs"))
    ingest_queue_url: str = field(default_factory=lambda: _env("INGEST_QUEUE_URL"))
    ingest_stream_name: str = field(default_factory=lambda: _env("INGEST_STREAM_NAME"))
    raw_bucket: str = field(default_factory=lambda: _env("RAW_BUCKET"))
    reports_bucket: str = field(default_factory=lambda: _env("REPORTS_BUCKET"))
    events_table: str = field(default_factory=lambda: _env("EVENTS_TABLE"))
    tasks_queue_url: str = field(default_factory=lambda: _env("TASKS_QUEUE_URL"))
    event_bus_name: str = field(default_factory=lambda: _env("EVENT_BUS_NAME", "default"))
    alerts_topic_arn: str = field(default_factory=lambda: _env("ALERTS_TOPIC_ARN"))
    database_url: str = field(default_factory=lambda: _env("DATABASE_URL"))
    db_secret_arn: str = field(default_factory=lambda: _env("DB_SECRET_ARN"))
    opensearch_url: str = field(default_factory=lambda: _env("OPENSEARCH_URL"))
    opensearch_index: str = field(default_factory=lambda: _env("OPENSEARCH_INDEX", "events"))
    ssm_prefix: str = field(default_factory=lambda: _env("SSM_PREFIX"))
    report_sender: str = field(default_factory=lambda: _env("REPORT_SENDER"))
    report_recipient: str = field(default_factory=lambda: _env("REPORT_RECIPIENT"))
    athena_database: str = field(default_factory=lambda: _env("ATHENA_DATABASE", "eventflow"))
    athena_table: str = field(default_factory=lambda: _env("ATHENA_TABLE", "raw"))
    athena_workgroup: str = field(default_factory=lambda: _env("ATHENA_WORKGROUP", "primary"))
    aws_region: str = field(default_factory=lambda: _env("AWS_DEFAULT_REGION", "eu-central-1"))


def daily_summary_key(day: date) -> str:
    return f"daily/date={day.isoformat()}/summary.json"
