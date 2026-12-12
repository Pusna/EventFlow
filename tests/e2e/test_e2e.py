"""E2E (один сценарій): повністю піднятий docker compose"""

from __future__ import annotations

import os
import time

import psycopg
import pytest
import requests

from scripts.seed_data import API_URL, LOCAL_ENV, PG_DSN, get_token

pytestmark = pytest.mark.e2e


def test_event_reaches_postgres_within_60_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    try:
        requests.get(API_URL.rsplit("/", 1)[0] + "/docs", timeout=2)
    except requests.ConnectionError:
        pytest.skip("docker compose не запущено")
    for key, value in LOCAL_ENV.items():
        monkeypatch.setenv(key, os.environ.get(key, value))

    unauthorized = requests.post(API_URL, json={"event_type": "e2e", "user_id": "x"}, timeout=10)
    assert unauthorized.status_code == 401

    resp = requests.post(
        API_URL,
        json={"event_type": "e2e", "user_id": "e2e-user"},
        headers={"Authorization": f"Bearer {get_token()}"},
        timeout=10,
    )
    assert resp.status_code == 202
    event_id = resp.json()["event_id"]

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with psycopg.connect(PG_DSN) as conn:
            if conn.execute("SELECT 1 FROM events WHERE event_id = %s", (event_id,)).fetchone():
                return
        time.sleep(1)
    pytest.fail(f"подія {event_id} не з'явилася в Postgres за 60 с")
