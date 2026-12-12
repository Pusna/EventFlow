"""Спільні моделі подій"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field


def utc_now() -> datetime:
    return datetime.now(UTC)


class EventIn(BaseModel):
    """Подія від клієнта"""

    event_type: str = Field(min_length=1, max_length=100)
    user_id: str = Field(min_length=1, max_length=200)
    timestamp: datetime = Field(default_factory=utc_now)
    properties: dict[str, Any] = Field(default_factory=dict)


class Event(EventIn):
    """Подія після прийому в Ingest"""

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    received_at: datetime = Field(default_factory=utc_now)
    source_ip: str | None = None
    user_agent: str | None = None


class EnrichedEvent(Event):
    """Подія після обробки в Processor"""

    geo: dict[str, Any] = Field(default_factory=dict)
    device: dict[str, Any] = Field(default_factory=dict)
