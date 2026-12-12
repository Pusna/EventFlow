"""Аналітика: Glue Data Catalog + Crawler, Athena workgroup, Lambda щоденного звіту"""

from __future__ import annotations

import json
from typing import Any

from aws_cdk import Duration, Stack
from aws_cdk import aws_athena as athena
from aws_cdk import aws_budgets as budgets
from aws_cdk import aws_ce as ce
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as events_targets
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_ses as ses
from constructs import Construct

from stacks.common import deps_layer, python_function
from stacks.storage_stack import StorageStack

DATABASE = "eventflow"
TABLE = "raw"


class AnalyticsStack(Stack):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        storage: StorageStack,
        alert_email: str,
        budget_usd: int,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, id_, **kwargs)
        raw = storage.raw_bucket

        database = glue.CfnDatabase(
            self, "Database", catalog_id=self.account, database_input={"name": DATABASE}
        )
        columns = [
            ("event_id", "string"),
            ("event_type", "string"),
            ("user_id", "string"),
            ("timestamp", "string"),
            ("received_at", "string"),
            ("source_ip", "string"),
            ("user_agent", "string"),
            ("geo", "struct<ip:string,country:string,city:string>"),
            ("device", "struct<browser:string,os:string,is_mobile:boolean>"),
        ]
        table = glue.CfnTable(
            self,
            "RawTable",
            catalog_id=self.account,
            database_name=DATABASE,
            table_input=glue.CfnTable.TableInputProperty(
                name=TABLE,
                table_type="EXTERNAL_TABLE",
                parameters={"classification": "json"},
                partition_keys=[
                    {"name": p, "type": "string"} for p in ("year", "month", "day", "hour")
                ],
                storage_descriptor=glue.CfnTable.StorageDescriptorProperty(
                    location=f"s3://{raw.bucket_name}/",
                    input_format="org.apache.hadoop.mapred.TextInputFormat",
                    output_format="org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    serde_info=glue.CfnTable.SerdeInfoProperty(
                        serialization_library="org.openx.data.jsonserde.JsonSerDe"
                    ),
                    columns=[{"name": n, "type": t} for n, t in columns],
                ),
            ),
        )
        table.add_resource_dependency(database)

        crawler_role = iam.Role(
            self,
            "CrawlerRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole")
            ],
        )
        raw.grant_read(crawler_role)

        glue.CfnCrawler(
            self,
            "Crawler",
            role=crawler_role.role_arn,
            targets=glue.CfnCrawler.TargetsProperty(
                catalog_targets=[
                    glue.CfnCrawler.CatalogTargetProperty(database_name=DATABASE, tables=[TABLE])
                ]
            ),
            schema_change_policy=glue.CfnCrawler.SchemaChangePolicyProperty(
                update_behavior="LOG", delete_behavior="LOG"
            ),
            schedule=glue.CfnCrawler.ScheduleProperty(schedule_expression="cron(0 1 * * ? *)"),
        ).add_resource_dependency(table)

        workgroup = athena.CfnWorkGroup(
            self,
            "WorkGroup",
            name="eventflow",
            recursive_delete_option=True,
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                enforce_work_group_configuration=True,
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{storage.reports_bucket.bucket_name}/athena-results/",
                    encryption_configuration=athena.CfnWorkGroup.EncryptionConfigurationProperty(
                        encryption_option="SSE_KMS", kms_key=storage.key.key_arn
                    ),
                ),
            ),
        )

        ses.EmailIdentity(self, "SenderIdentity", identity=ses.Identity.email(alert_email))

        report_fn = python_function(
            self,
            "DailyReportFn",
            "src.analytics.report.handler",
            deps_layer(self),
            {
                "REPORTS_BUCKET": storage.reports_bucket.bucket_name,
                "ATHENA_DATABASE": DATABASE,
                "ATHENA_TABLE": TABLE,
                "ATHENA_WORKGROUP": workgroup.name,
                "REPORT_SENDER": alert_email,
                "REPORT_RECIPIENT": alert_email,
            },
            timeout=Duration.minutes(5),
            dead_letter_queue_enabled=True,
        )
        raw.grant_read(report_fn)
        storage.reports_bucket.grant_read_write(report_fn)
        report_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "athena:StartQueryExecution",
                    "athena:GetQueryExecution",
                    "athena:GetQueryResults",
                    "athena:StopQueryExecution",
                    "athena:GetWorkGroup",
                ],
                resources=[
                    self.format_arn(
                        service="athena", resource="workgroup", resource_name=workgroup.name
                    )
                ],
            )
        )
        report_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["glue:GetDatabase", "glue:GetTable", "glue:GetPartition*"],
                resources=[
                    self.format_arn(service="glue", resource="catalog"),
                    self.format_arn(service="glue", resource="database", resource_name=DATABASE),
                    self.format_arn(
                        service="glue", resource="table", resource_name=f"{DATABASE}/{TABLE}"
                    ),
                ],
            )
        )
        report_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ses:SendEmail"],
                resources=[
                    self.format_arn(service="ses", resource="identity", resource_name=alert_email)
                ],
            )
        )
        events.Rule(
            self,
            "DailyReportSchedule",
            schedule=events.Schedule.cron(minute="0", hour="3"),
            targets=[events_targets.LambdaFunction(report_fn)],
        )

        subscriber = budgets.CfnBudget.SubscriberProperty(
            subscription_type="EMAIL", address=alert_email
        )
        budgets.CfnBudget(
            self,
            "MonthlyBudget",
            budget=budgets.CfnBudget.BudgetDataProperty(
                budget_name="eventflow-monthly",
                budget_type="COST",
                time_unit="MONTHLY",
                budget_limit=budgets.CfnBudget.SpendProperty(amount=budget_usd, unit="USD"),
            ),
            notifications_with_subscribers=[
                budgets.CfnBudget.NotificationWithSubscribersProperty(
                    notification=budgets.CfnBudget.NotificationProperty(
                        notification_type=kind,
                        comparison_operator="GREATER_THAN",
                        threshold=threshold,
                        threshold_type="PERCENTAGE",
                    ),
                    subscribers=[subscriber],
                )
                for kind, threshold in (("ACTUAL", 80), ("FORECASTED", 100))
            ],
        )

        monitor = ce.CfnAnomalyMonitor(
            self,
            "AnomalyMonitor",
            monitor_name="eventflow-services",
            monitor_type="DIMENSIONAL",
            monitor_dimension="SERVICE",
        )
        ce.CfnAnomalySubscription(
            self,
            "AnomalySubscription",
            subscription_name="eventflow-anomalies",
            frequency="DAILY",
            monitor_arn_list=[monitor.attr_monitor_arn],
            subscribers=[
                ce.CfnAnomalySubscription.SubscriberProperty(type="EMAIL", address=alert_email)
            ],
            threshold_expression=json.dumps(
                {
                    "Dimensions": {
                        "Key": "ANOMALY_TOTAL_IMPACT_ABSOLUTE",
                        "MatchOptions": ["GREATER_THAN_OR_EQUAL"],
                        "Values": ["5"],
                    }
                }
            ),
        )
