"""Індексація подій в OpenSearch"""

from __future__ import annotations

from typing import Any

import boto3
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection, helpers

from src.common.config import Settings
from src.common.models import EnrichedEvent


def make_client(settings: Settings) -> OpenSearch:
    kwargs: dict[str, Any] = {"hosts": [settings.opensearch_url], "timeout": 30}
    if "amazonaws.com" in settings.opensearch_url:
        credentials = boto3.Session().get_credentials()
        kwargs.update(
            http_auth=AWSV4SignerAuth(credentials, settings.aws_region, "es"),
            connection_class=RequestsHttpConnection,
            use_ssl=True,
            verify_certs=True,
        )
    return OpenSearch(**kwargs)


def index_events(client: OpenSearch, index: str, events: list[EnrichedEvent]) -> int:

    actions = [
        {"_index": index, "_id": e.event_id, "_source": e.model_dump(mode="json")} for e in events
    ]

    success, _ = helpers.bulk(client, actions)
    return int(success)
