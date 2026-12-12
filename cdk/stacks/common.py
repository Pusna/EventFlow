"""Спільні хелпери: Lambda, шар залежностей, налаштування"""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import jsii
from aws_cdk import (
    AssetHashType,
    BundlingOptions,
    Duration,
    ILocalBundling,
    RemovalPolicy,
)
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from constructs import Construct

ROOT = Path(__file__).resolve().parents[2]


LAMBDA_PACKAGES = ("pydantic", "structlog", "pyathena")


def lambda_requirements() -> list[str]:
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"][
        "dependencies"
    ]
    return [d for d in deps if re.split(r"[=<>\[]", d)[0] in LAMBDA_PACKAGES]


@jsii.implements(ILocalBundling)
class PipLocalBundling:
    def __init__(self, requirements: list[str]) -> None:
        self.requirements = requirements

    def try_bundle(self, output_dir: str, *args: Any, **kwargs: Any) -> bool:
        cmd = [
            sys.executable, "-m", "pip", "install", "--quiet",
            "--platform", "manylinux2014_x86_64", "--only-binary=:all:",
            "--python-version", "3.12", "--implementation", "cp",
            "--target", str(Path(output_dir) / "python"),
            *self.requirements,
        ]  # fmt: skip
        return subprocess.run(cmd, check=False).returncode == 0


def deps_layer(scope: Construct) -> lambda_.LayerVersion:
    reqs = lambda_requirements()
    return lambda_.LayerVersion(
        scope,
        "DepsLayer",
        compatible_runtimes=[lambda_.Runtime.PYTHON_3_12],
        code=lambda_.Code.from_asset(
            str(Path(__file__).parent),
            asset_hash_type=AssetHashType.CUSTOM,
            asset_hash=hashlib.sha256("\n".join(reqs).encode()).hexdigest(),
            bundling=BundlingOptions(
                image=lambda_.Runtime.PYTHON_3_12.bundling_image,
                command=["bash", "-c", "pip install -t /asset-output/python " + " ".join(reqs)],
                local=PipLocalBundling(reqs),
            ),
        ),
    )


def src_code() -> lambda_.Code:
    """Код Lambda"""
    return lambda_.Code.from_asset(
        str(ROOT),
        exclude=["*", "!src", "!src/**", "src/worker", "**/__pycache__"],
    )


def python_function(
    scope: Construct,
    id_: str,
    handler: str,
    layer: lambda_.ILayerVersion,
    environment: dict[str, str],
    timeout: Duration | None = None,
    **kwargs: Any,
) -> lambda_.Function:
    log_group = logs.LogGroup(
        scope,
        f"{id_}Logs",
        retention=logs.RetentionDays.TWO_WEEKS,
        removal_policy=RemovalPolicy.DESTROY,
    )
    return lambda_.Function(
        scope,
        id_,
        runtime=lambda_.Runtime.PYTHON_3_12,
        handler=handler,
        code=src_code(),
        layers=[layer],
        environment=environment,
        timeout=timeout or Duration.seconds(30),
        memory_size=256,
        tracing=lambda_.Tracing.ACTIVE,  # X-Ray
        log_group=log_group,
        **kwargs,
    )
