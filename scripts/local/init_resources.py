"""Створення ресурсів"""

from __future__ import annotations

import json
from typing import Any

import boto3

POOL_NAME = "eventflow"
CLIENT_NAME = "api"
DEMO_USER = "demo"
DEMO_PASSWORD = "Demo#12345"
SENDER = "reports@eventflow.local"
RECIPIENT = "me@eventflow.local"


def queue_with_dlq(sqs: Any, name: str) -> str:
    dlq_url = sqs.create_queue(QueueName=f"{name}-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    redrive = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "5"})
    url: str = sqs.create_queue(
        QueueName=name, Attributes={"RedrivePolicy": redrive, "VisibilityTimeout": "60"}
    )["QueueUrl"]
    return url


def get_or_create_pool() -> tuple[str, str]:
    cognito = boto3.client("cognito-idp")
    pools = cognito.list_user_pools(MaxResults=60)["UserPools"]
    pool_id = next((p["Id"] for p in pools if p["Name"] == POOL_NAME), None)
    if pool_id is None:
        pool_id = cognito.create_user_pool(PoolName=POOL_NAME)["UserPool"]["Id"]
        cognito.create_user_pool_client(
            UserPoolId=pool_id,
            ClientName=CLIENT_NAME,
            ExplicitAuthFlows=["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
        )
        cognito.admin_create_user(
            UserPoolId=pool_id, Username=DEMO_USER, TemporaryPassword="Temp#12345"
        )
        cognito.admin_set_user_password(
            UserPoolId=pool_id, Username=DEMO_USER, Password=DEMO_PASSWORD, Permanent=True
        )
    clients = cognito.list_user_pool_clients(UserPoolId=pool_id, MaxResults=10)
    return pool_id, clients["UserPoolClients"][0]["ClientId"]


def main() -> None:
    sqs = boto3.client("sqs")
    queue_with_dlq(sqs, "eventflow-ingest")
    queue_with_dlq(sqs, "eventflow-tasks")

    kinesis = boto3.client("kinesis")
    if "eventflow-ingest" not in kinesis.list_streams()["StreamNames"]:
        kinesis.create_stream(StreamName="eventflow-ingest", ShardCount=1)

    s3 = boto3.client("s3")
    existing = {b["Name"] for b in s3.list_buckets()["Buckets"]}
    for bucket in ("eventflow-raw", "eventflow-reports"):
        if bucket not in existing:
            s3.create_bucket(
                Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"}
            )

    dynamodb = boto3.client("dynamodb")
    if "eventflow-events" not in dynamodb.list_tables()["TableNames"]:
        dynamodb.create_table(
            TableName="eventflow-events",
            KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    boto3.client("sns").create_topic(Name="alerts")
    events = boto3.client("events")
    if not any(b["Name"] == "eventflow" for b in events.list_event_buses()["EventBuses"]):
        events.create_event_bus(Name="eventflow")
    boto3.client("ssm").put_parameter(
        Name="/eventflow/config/OPENSEARCH_INDEX", Value="events", Type="String", Overwrite=True
    )
    ses = boto3.client("ses")
    ses.verify_email_identity(EmailAddress=SENDER)
    ses.verify_email_identity(EmailAddress=RECIPIENT)

    pool_id, client_id = get_or_create_pool()
    print(json.dumps({"status": "ready", "user_pool_id": pool_id, "client_id": client_id}))


if __name__ == "__main__":
    main()
