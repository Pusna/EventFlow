"""Сховище агрегатів у PostgreSQL(RDS)"""

from __future__ import annotations

import json
from collections import Counter
from datetime import date, datetime
from typing import Any

import boto3
from sqlalchemy import JSON, Date, DateTime, Integer, String, create_engine, func, select
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from src.common.config import Settings
from src.common.models import EnrichedEvent


class Base(DeclarativeBase):
    pass


class EventRow(Base):
    __tablename__ = "events"

    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(100), index=True)
    user_id: Mapped[str] = mapped_column(String(200))
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    browser: Mapped[str | None] = mapped_column(String(50))
    os: Mapped[str | None] = mapped_column(String(50))
    country: Mapped[str | None] = mapped_column(String(50))
    properties: Mapped[dict[str, Any]] = mapped_column(JSON)


class HourlyAggregate(Base):
    __tablename__ = "hourly_aggregates"

    hour: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(100), primary_key=True)
    count: Mapped[int] = mapped_column(Integer)


class DailyAggregate(Base):
    __tablename__ = "daily_aggregates"

    day: Mapped[date] = mapped_column(Date, primary_key=True)
    event_type: Mapped[str] = mapped_column(String(100), primary_key=True)
    count: Mapped[int] = mapped_column(Integer)
    unique_users: Mapped[int] = mapped_column(Integer)


def get_database_url(settings: Settings) -> str:
    if settings.database_url:
        return settings.database_url
    secret = json.loads(
        boto3.client("secretsmanager").get_secret_value(SecretId=settings.db_secret_arn)[
            "SecretString"
        ]
    )
    return (
        f"postgresql+psycopg://{secret['username']}:{secret['password']}"
        f"@{secret['host']}:{secret['port']}/{secret.get('dbname', 'eventflow')}"
    )


def make_engine(settings: Settings) -> Engine:
    return create_engine(get_database_url(settings), pool_pre_ping=True)


def _insert(session: Session) -> Any:
    dialect = session.get_bind().dialect.name
    return (sqlite if dialect == "sqlite" else postgresql).insert


def save_events(session: Session, events: list[EnrichedEvent]) -> list[str]:

    if not events:
        return []
    insert = _insert(session)
    rows = [
        {
            "event_id": e.event_id,
            "event_type": e.event_type,
            "user_id": e.user_id,
            "timestamp": e.timestamp,
            "received_at": e.received_at,
            "browser": e.device.get("browser"),
            "os": e.device.get("os"),
            "country": e.geo.get("country"),
            "properties": e.properties,
        }
        for e in events
    ]
    stmt = insert(EventRow).values(rows).on_conflict_do_nothing().returning(EventRow.event_id)
    new_ids = set(session.scalars(stmt).all())

    counts = Counter(
        (e.received_at.replace(minute=0, second=0, microsecond=0), e.event_type)
        for e in events
        if e.event_id in new_ids
    )
    for (hour, event_type), n in counts.items():
        upsert = insert(HourlyAggregate).values(hour=hour, event_type=event_type, count=n)
        session.execute(
            upsert.on_conflict_do_update(
                index_elements=["hour", "event_type"],
                set_={"count": HourlyAggregate.count + upsert.excluded.count},
            )
        )
    session.commit()
    return [e.event_id for e in events if e.event_id in new_ids]


def aggregate_day(session: Session, day: date) -> list[dict[str, Any]]:
    day_col = func.date(EventRow.received_at, type_=Date)
    rows = session.execute(
        select(
            EventRow.event_type,
            func.count().label("count"),
            func.count(EventRow.user_id.distinct()).label("unique_users"),
        )
        .where(day_col == day)
        .group_by(EventRow.event_type)
    ).all()
    result = [
        {"event_type": r.event_type, "count": r.count, "unique_users": r.unique_users} for r in rows
    ]
    insert = _insert(session)
    for r in result:
        stmt = insert(DailyAggregate).values(day=day, **r)
        session.execute(
            stmt.on_conflict_do_update(
                index_elements=["day", "event_type"],
                set_={"count": stmt.excluded.count, "unique_users": stmt.excluded.unique_users},
            )
        )
    session.commit()
    return result
