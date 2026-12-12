"""Воркер: FastAPI для health-check"""

from __future__ import annotations

import os
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import boto3
from fastapi import FastAPI

from src.common.config import Settings
from src.worker.consumers.sqs import SqsConsumer
from src.worker.repositories import opensearch, rds


def load_ssm_parameters(prefix: str) -> None:
    if not prefix:
        return
    ssm = boto3.client("ssm")
    for page in ssm.get_paginator("get_parameters_by_path").paginate(Path=prefix):
        for p in page["Parameters"]:
            os.environ.setdefault(p["Name"].rsplit("/", 1)[-1], p["Value"])


def create_app() -> FastAPI:
    state: dict[str, Any] = {}

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        load_ssm_parameters(os.environ.get("SSM_PREFIX", ""))
        settings = Settings()
        search = opensearch.make_client(settings) if settings.opensearch_url else None
        consumer = SqsConsumer(settings, rds.make_engine(settings), search)
        stop = threading.Event()
        thread = threading.Thread(target=consumer.run, args=(stop,), daemon=True)
        thread.start()
        state["consumer"] = consumer
        yield
        stop.set()

    app = FastAPI(title="EventFlow worker", lifespan=lifespan)

    @app.get("/health")
    def health() -> dict[str, Any]:
        consumer = state.get("consumer")
        return {"status": "ok", "processed": consumer.processed if consumer else 0}

    return app


app = create_app()
