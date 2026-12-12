from __future__ import annotations

import base64
import time

import boto3

from src.common.config import Settings
from src.common.logging import get_logger
from src.processor.handler import handler

log = get_logger(__name__)


def poll_sqs(settings: Settings) -> None:
    sqs = boto3.client("sqs")
    while True:
        messages = sqs.receive_message(
            QueueUrl=settings.ingest_queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5
        ).get("Messages", [])
        if not messages:
            continue
        records = [{"messageId": m["MessageId"], "body": m["Body"]} for m in messages]
        failed = {f["itemIdentifier"] for f in handler({"Records": records})["batchItemFailures"]}
        done = [m for m in messages if m["MessageId"] not in failed]
        if done:
            sqs.delete_message_batch(
                QueueUrl=settings.ingest_queue_url,
                Entries=[
                    {"Id": str(i), "ReceiptHandle": m["ReceiptHandle"]} for i, m in enumerate(done)
                ],
            )


def poll_kinesis(settings: Settings) -> None:
    kinesis = boto3.client("kinesis")
    shard_id = kinesis.describe_stream(StreamName=settings.ingest_stream_name)["StreamDescription"][
        "Shards"
    ][0]["ShardId"]
    iterator = kinesis.get_shard_iterator(
        StreamName=settings.ingest_stream_name, ShardId=shard_id, ShardIteratorType="LATEST"
    )["ShardIterator"]
    while True:
        resp = kinesis.get_records(ShardIterator=iterator, Limit=100)
        iterator = resp["NextShardIterator"]
        if not resp["Records"]:
            time.sleep(1)
            continue
        records = [
            {
                "kinesis": {
                    "sequenceNumber": r["SequenceNumber"],
                    "data": base64.b64encode(r["Data"]).decode(),
                }
            }
            for r in resp["Records"]
        ]
        handler({"Records": records})


def main() -> None:
    settings = Settings()
    log.info("poller_started", mode=settings.stream_mode)
    while True:
        try:
            poll_kinesis(settings) if settings.stream_mode == "kinesis" else poll_sqs(settings)
        except Exception:
            log.exception("poller_failed")
            time.sleep(3)


if __name__ == "__main__":
    main()
