"""Навантажувальний тест для POST /events"""

from __future__ import annotations

import os
import random

from locust import HttpUser, between, task

from scripts.seed_data import LOCAL_ENV, get_token


class EventUser(HttpUser):
    wait_time = between(0.01, 0.1)

    def on_start(self) -> None:
        token = os.environ.get("EVENTFLOW_TOKEN")
        if not token:
            os.environ.update({k: os.environ.get(k, v) for k, v in LOCAL_ENV.items()})
            token = get_token()
        self.client.headers["Authorization"] = f"Bearer {token}"

    @task
    def post_event(self) -> None:
        self.client.post(
            "/events",
            json={
                "event_type": random.choice(["page_view", "click", "purchase"]),
                "user_id": f"user-{random.randint(1, 1000)}",
                "properties": {"load_test": True},
            },
        )
