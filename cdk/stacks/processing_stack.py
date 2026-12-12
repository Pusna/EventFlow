"""Стек обробки подій"""

from __future__ import annotations

from typing import Any

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as events_targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_lambda_event_sources as sources
from aws_cdk import aws_logs as logs
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subs
from aws_cdk import aws_sqs as sqs
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from stacks.common import ROOT, deps_layer, python_function
from stacks.ingest_stack import IngestStack
from stacks.network_stack import NetworkStack
from stacks.storage_stack import StorageStack

SSM_PREFIX = "/eventflow/config"


class ProcessingStack(Stack):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        network: NetworkStack,
        storage: StorageStack,
        ingest: IngestStack,
        alert_email: str,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, id_, **kwargs)
        layer = deps_layer(self)

        self.alerts = sns.Topic(self, "AlertsTopic", topic_name="alerts")
        self.alerts.add_subscription(subs.EmailSubscription(alert_email))
        bus = events.EventBus(self, "Bus", event_bus_name="eventflow")

        processor = python_function(
            self,
            "ProcessorFn",
            "src.processor.handler.handler",
            layer,
            {
                "RAW_BUCKET": storage.raw_bucket.bucket_name,
                "EVENTS_TABLE": storage.events_table.table_name,
                "TASKS_QUEUE_URL": storage.tasks_queue.queue_url,
            },
            timeout=Duration.seconds(60),
        )
        storage.raw_bucket.grant_put(processor)
        storage.events_table.grant_write_data(processor)
        storage.tasks_queue.grant_send_messages(processor)
        if ingest.stream is not None:
            processor_dlq = sqs.Queue(
                self,
                "ProcessorDlq",
                encryption=sqs.QueueEncryption.KMS,
                encryption_master_key=storage.key,
                retention_period=Duration.days(14),
                enforce_ssl=True,
            )
            processor.add_event_source(
                sources.KinesisEventSource(
                    ingest.stream,
                    batch_size=100,
                    starting_position=lambda_.StartingPosition.LATEST,
                    retry_attempts=3,
                    bisect_batch_on_error=True,
                    report_batch_item_failures=True,
                    on_failure=sources.SqsDlq(processor_dlq),
                )
            )
        else:
            assert ingest.queue is not None

            processor.add_event_source(
                sources.SqsEventSource(
                    ingest.queue,
                    batch_size=100,
                    max_batching_window=Duration.seconds(5),
                    report_batch_item_failures=True,
                )
            )

        index_param = ssm.StringParameter(
            self,
            "OpenSearchIndexParam",
            parameter_name=f"{SSM_PREFIX}/OPENSEARCH_INDEX",
            string_value="events",
        )

        cluster = ecs.Cluster(
            self, "Cluster", vpc=network.vpc, container_insights_v2=ecs.ContainerInsights.ENABLED
        )
        task_def = ecs.FargateTaskDefinition(self, "WorkerTask", cpu=256, memory_limit_mib=512)
        container = task_def.add_container(
            "worker",
            image=ecs.ContainerImage.from_asset(str(ROOT), file="src/worker/Dockerfile"),
            logging=ecs.LogDrivers.aws_logs(
                stream_prefix="worker",
                log_group=logs.LogGroup(
                    self,
                    "WorkerLogs",
                    retention=logs.RetentionDays.TWO_WEEKS,
                    removal_policy=RemovalPolicy.DESTROY,
                ),
            ),
            environment={
                "TASKS_QUEUE_URL": storage.tasks_queue.queue_url,
                "REPORTS_BUCKET": storage.reports_bucket.bucket_name,
                "EVENT_BUS_NAME": bus.event_bus_name,
                "OPENSEARCH_URL": f"https://{storage.search.domain_endpoint}",
                "DB_SECRET_ARN": storage.db_secret.secret_arn,
                "SSM_PREFIX": SSM_PREFIX,
                "AWS_DEFAULT_REGION": self.region,
            },
            port_mappings=[ecs.PortMapping(container_port=8080)],
        )
        role = task_def.task_role
        storage.tasks_queue.grant_consume_messages(role)
        storage.reports_bucket.grant_put(role)
        storage.db_secret.grant_read(role)
        storage.search.grant_read_write(role)
        bus.grant_put_events_to(role)
        index_param.grant_read(role)
        role.add_to_principal_policy(
            iam.PolicyStatement(
                actions=["ssm:GetParametersByPath"],
                resources=[
                    self.format_arn(
                        service="ssm", resource="parameter", resource_name=SSM_PREFIX[1:]
                    )
                ],
            )
        )

        ecs.FargateService(
            self,
            "WorkerService",
            cluster=cluster,
            task_definition=task_def,
            desired_count=1,
            min_healthy_percent=0,
            circuit_breaker=ecs.DeploymentCircuitBreaker(rollback=True),
            assign_public_ip=not network.use_nat,
            vpc_subnets=network.worker_subnets,
            security_groups=[network.worker_sg],
        )

        lambda_env = {"REPORTS_BUCKET": storage.reports_bucket.bucket_name}
        start_fn = python_function(
            self, "AggStartFn", "src.orchestrator.handlers.start_handler", layer, lambda_env
        )
        check_fn = python_function(
            self, "AggCheckFn", "src.orchestrator.handlers.check_handler", layer, lambda_env
        )
        storage.reports_bucket.grant_read(check_fn)

        notify_failure = tasks.SnsPublish(
            self,
            "NotifyFailure",
            topic=self.alerts,
            subject="EventFlow DailyAggregation FAILED",
            message=sfn.TaskInput.from_json_path_at("$.error.Cause"),
        ).next(sfn.Fail(self, "Failed"))

        def with_retry(task: sfn.TaskStateBase) -> None:

            task.add_retry(
                errors=["States.ALL"],
                interval=Duration.seconds(10),
                max_attempts=3,
                backoff_rate=2.0,
            )
            task.add_catch(notify_failure, result_path="$.error")

        start = tasks.LambdaInvoke(
            self, "StartJob", lambda_function=start_fn, payload_response_only=True
        )
        aggregate = tasks.EcsRunTask(
            self,
            "AggregateTask",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            cluster=cluster,
            task_definition=task_def,
            launch_target=tasks.EcsFargateLaunchTarget(
                platform_version=ecs.FargatePlatformVersion.LATEST
            ),
            assign_public_ip=not network.use_nat,
            subnets=network.worker_subnets,
            security_groups=[network.worker_sg],
            container_overrides=[
                tasks.ContainerOverride(
                    container_definition=container,
                    command=["python", "-m", "src.worker.aggregate"],
                    environment=[
                        tasks.TaskEnvironmentVariable(
                            name="AGG_DATE", value=sfn.JsonPath.string_at("$.date")
                        )
                    ],
                )
            ],
            result_path=sfn.JsonPath.DISCARD,
        )
        check = tasks.LambdaInvoke(
            self, "CheckResult", lambda_function=check_fn, payload_response_only=True
        )
        notify = tasks.SnsPublish(
            self,
            "Notify",
            topic=self.alerts,
            subject="EventFlow DailyAggregation",
            message=sfn.TaskInput.from_json_path_at("$.message"),
        )
        for step in (start, aggregate, check, notify):
            with_retry(step)

        self.state_machine = sfn.StateMachine(
            self,
            "DailyAggregation",
            state_machine_name="DailyAggregation",
            definition_body=sfn.DefinitionBody.from_chainable(
                start.next(aggregate).next(check).next(notify).next(sfn.Succeed(self, "Done"))
            ),
            timeout=Duration.hours(1),
            tracing_enabled=True,
            logs=sfn.LogOptions(
                destination=logs.LogGroup(
                    self,
                    "StateMachineLogs",
                    retention=logs.RetentionDays.TWO_WEEKS,
                    removal_policy=RemovalPolicy.DESTROY,
                ),
                level=sfn.LogLevel.ERROR,
            ),
        )

        events.Rule(
            self,
            "DailyAggregationSchedule",
            schedule=events.Schedule.cron(minute="0", hour="2"),
            targets=[events_targets.SfnStateMachine(self.state_machine)],
        )

        events.Rule(
            self,
            "WorkerEventsRule",
            event_bus=bus,
            event_pattern=events.EventPattern(
                source=["eventflow.worker"],
                detail_type=["EventsProcessed"],
                detail={"processed": [{"numeric": [">", 0]}]},
            ),
            targets=[
                events_targets.CloudWatchLogGroup(
                    logs.LogGroup(
                        self,
                        "WorkerEventsLogs",
                        retention=logs.RetentionDays.TWO_WEEKS,
                        removal_policy=RemovalPolicy.DESTROY,
                    )
                )
            ],
        )

        events.Rule(
            self,
            "StateMachineFailedRule",
            event_pattern=events.EventPattern(
                source=["aws.states"],
                detail_type=["Step Functions Execution Status Change"],
                detail={
                    "status": ["FAILED", "TIMED_OUT", "ABORTED"],
                    "stateMachineArn": [self.state_machine.state_machine_arn],
                },
            ),
            targets=[events_targets.SnsTopic(self.alerts)],
        )
