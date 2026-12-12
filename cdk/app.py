from __future__ import annotations

from typing import Any

import aws_cdk as cdk

from stacks.analytics_stack import AnalyticsStack
from stacks.ingest_stack import IngestStack
from stacks.network_stack import NetworkStack
from stacks.processing_stack import ProcessingStack
from stacks.storage_stack import StorageStack


def flag(app: cdk.App, name: str) -> bool:
    value: Any = app.node.try_get_context(name)
    return str(value).lower() == "true"


app = cdk.App()
use_kinesis = flag(app, "use_kinesis")
use_nat = flag(app, "use_nat")
domain_name = app.node.try_get_context("domain_name") or None
alert_email = str(app.node.try_get_context("alert_email"))
budget_usd = int(app.node.try_get_context("budget_usd") or 10)

network = NetworkStack(app, "EventFlowNetwork", use_nat=use_nat)
storage = StorageStack(app, "EventFlowStorage", network=network)
ingest = IngestStack(
    app, "EventFlowIngest", storage=storage, use_kinesis=use_kinesis, domain_name=domain_name
)
ProcessingStack(
    app,
    "EventFlowProcessing",
    network=network,
    storage=storage,
    ingest=ingest,
    alert_email=alert_email,
)
AnalyticsStack(
    app, "EventFlowAnalytics", storage=storage, alert_email=alert_email, budget_usd=budget_usd
)

cdk.Tags.of(app).add("project", "eventflow")
app.synth()
