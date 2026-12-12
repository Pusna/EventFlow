from __future__ import annotations

import argparse
import json
from datetime import date
from typing import Any

import boto3

from src.common.config import Settings
from src.orchestrator.handlers import check_handler, start_handler
from src.worker.aggregate import run_aggregation


def run(day: str | None = None) -> dict[str, Any]:
    settings = Settings()
    state = start_handler({"date": day} if day else {})
    run_aggregation(date.fromisoformat(state["date"]), settings)
    result = check_handler(state)
    boto3.client("sns").publish(
        TopicArn=settings.alerts_topic_arn,
        Subject="EventFlow DailyAggregation",
        Message=result["message"],
    )
    return result


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date")
    args = parser.parse_args(argv)
    print(json.dumps(run(args.date), ensure_ascii=False))


if __name__ == "__main__":  # pragma: no cover
    main()
