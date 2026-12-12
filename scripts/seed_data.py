"""Тестові дані та перевірка всього ланцюжка обробки"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time

import boto3
import psycopg
import requests

from scripts.local.init_resources import DEMO_PASSWORD, DEMO_USER, POOL_NAME

LOCAL_ENV = {
    "AWS_ENDPOINT_URL": "http://localhost:5000",
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "eu-central-1",
}
API_URL = os.environ.get("API_URL", "http://localhost:8000/events")
PG_DSN = os.environ.get("PG_DSN", "postgresql://eventflow:eventflow@localhost:5433/eventflow")
OPENSEARCH_URL = os.environ.get("OPENSEARCH_LOCAL_URL", "http://localhost:9200")
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0) Mobile Safari/604.1",
    "Mozilla/5.0 (X11; Linux x86_64) Firefox/133.0",
]


def get_token() -> str:
    cognito = boto3.client("cognito-idp")
    pool = next(
        p["Id"]
        for p in cognito.list_user_pools(MaxResults=60)["UserPools"]
        if p["Name"] == POOL_NAME
    )
    client = cognito.list_user_pool_clients(UserPoolId=pool)["UserPoolClients"][0]["ClientId"]
    result = cognito.initiate_auth(
        ClientId=client,
        AuthFlow="USER_PASSWORD_AUTH",
        AuthParameters={"USERNAME": DEMO_USER, "PASSWORD": DEMO_PASSWORD},
    )
    token: str = result["AuthenticationResult"]["IdToken"]
    return token


def send_events(count: int, token: str) -> list[str]:
    ids = []
    for i in range(count):
        resp = requests.post(
            API_URL,
            json={
                "event_type": random.choice(["page_view", "click", "purchase"]),
                "user_id": f"user-{i % 5}",
                "properties": {"seq": i},
            },
            headers={"Authorization": f"Bearer {token}", "User-Agent": random.choice(USER_AGENTS)},
            timeout=10,
        )
        assert resp.status_code == 202, resp.text
        ids.append(resp.json()["event_id"])
    return ids


def found_in_s3(ids: set[str]) -> int:
    s3 = boto3.client("s3")
    seen: set[str] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="eventflow-raw"):
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket="eventflow-raw", Key=obj["Key"])["Body"].read().decode()
            seen |= {json.loads(line)["event_id"] for line in body.splitlines() if line}
    return len(ids & seen)


def found_in_dynamodb(ids: set[str]) -> int:
    table = boto3.resource("dynamodb").Table("eventflow-events")
    return sum("Item" in table.get_item(Key={"event_id": i}) for i in ids)


def found_in_postgres(ids: set[str]) -> int:
    with psycopg.connect(PG_DSN) as conn:
        row = conn.execute(
            "SELECT count(*) FROM events WHERE event_id = ANY(%s)", (list(ids),)
        ).fetchone()
    return int(row[0]) if row else 0


def found_in_opensearch(ids: set[str]) -> int | None:
    try:
        resp = requests.post(
            f"{OPENSEARCH_URL}/events/_count",
            json={"query": {"ids": {"values": list(ids)}}},
            timeout=3,
        )
    except requests.ConnectionError:
        return None
    return int(resp.json().get("count", 0)) if resp.ok else 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    os.environ.update({k: os.environ.get(k, v) for k, v in LOCAL_ENV.items()})

    started = time.monotonic()
    ids = set(send_events(args.count, get_token()))
    print(f"Надіслано {len(ids)} подій на {API_URL}: 202 Accepted")

    checks = {
        "S3": found_in_s3,
        "DynamoDB": found_in_dynamodb,
        "Postgres": found_in_postgres,
        "OpenSearch": found_in_opensearch,
    }
    results: dict[str, int | None] = {}
    while time.monotonic() - started < args.timeout:
        results = {name: check(ids) for name, check in checks.items()}
        if all(v is None or v == len(ids) for v in results.values()):
            break
        time.sleep(2)
    elapsed = time.monotonic() - started
    ok = True
    for name, value in results.items():
        if value is None:
            print(f"  {name:<11} пропущено (OpenSearch не запущено)")
        else:
            ok &= value == len(ids)
            print(f"  {name:<11} {value}/{len(ids)}")
    print(f"{'OK' if ok else 'FAIL'}: за {elapsed:.1f} с (ліміт {args.timeout} с)")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
