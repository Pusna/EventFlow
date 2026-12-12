"""Локальний аналог API Gateway + Cognito Authorizer для Lambda Ingest"""

from __future__ import annotations

import json
import os
from functools import cache
from typing import Any

import boto3
import jwt
import requests
from fastapi import FastAPI, Request, Response

from scripts.local.init_resources import POOL_NAME
from src.common.logging import get_logger
from src.ingest.handler import handler

log = get_logger(__name__)

app = FastAPI(title="EventFlow local API Gateway")


@cache
def pool_keys() -> tuple[str, str, jwt.PyJWKSet]:
    cognito = boto3.client("cognito-idp")
    pool_id = next(
        p["Id"]
        for p in cognito.list_user_pools(MaxResults=60)["UserPools"]
        if p["Name"] == POOL_NAME
    )
    client_id = cognito.list_user_pool_clients(UserPoolId=pool_id)["UserPoolClients"][0]["ClientId"]
    jwks = requests.get(
        f"{os.environ['AWS_ENDPOINT_URL']}/{pool_id}/.well-known/jwks.json", timeout=5
    ).json()
    return pool_id, client_id, jwt.PyJWKSet.from_dict(jwks)


def verify(token: str) -> dict[str, Any]:
    _, client_id, keys = pool_keys()
    key = keys[jwt.get_unverified_header(token)["kid"]].key
    claims: dict[str, Any] = jwt.decode(token, key, algorithms=["RS256"], audience=client_id)
    return claims


@app.post("/events")
async def post_event(request: Request) -> Response:
    auth = request.headers.get("authorization", "")
    try:
        claims = verify(auth.removeprefix("Bearer ").strip())
    except Exception as exc:
        log.warning("unauthorized", reason=repr(exc))
        return Response(json.dumps({"message": "Unauthorized"}), 401, media_type="application/json")
    event = {
        "body": (await request.body()).decode(),
        "headers": dict(request.headers),
        "requestContext": {
            "identity": {"sourceIp": request.client.host if request.client else None},
            "authorizer": {"claims": claims},
        },
    }
    result = handler(event)
    return Response(result["body"], result["statusCode"], media_type="application/json")
