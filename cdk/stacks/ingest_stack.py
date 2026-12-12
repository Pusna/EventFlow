"""Стек прийому подій (Ingest)"""

from __future__ import annotations

from typing import Any

from aws_cdk import CfnOutput, Duration, RemovalPolicy, Stack
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_certificatemanager as acm
from aws_cdk import aws_cognito as cognito
from aws_cdk import aws_kinesis as kinesis
from aws_cdk import aws_logs as logs
from aws_cdk import aws_route53 as route53
from aws_cdk import aws_route53_targets as targets
from aws_cdk import aws_sqs as sqs
from constructs import Construct

from stacks.common import deps_layer, python_function
from stacks.storage_stack import StorageStack, encrypted_queue


class IngestStack(Stack):
    def __init__(
        self,
        scope: Construct,
        id_: str,
        *,
        storage: StorageStack,
        use_kinesis: bool,
        domain_name: str | None,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, id_, **kwargs)

        self.stream: kinesis.Stream | None = None
        self.queue: sqs.Queue | None = None
        env: dict[str, str] = {}
        if use_kinesis:
            self.stream = kinesis.Stream(
                self,
                "IngestStream",
                shard_count=1,
                encryption=kinesis.StreamEncryption.KMS,
                encryption_key=storage.key,
                removal_policy=RemovalPolicy.DESTROY,
            )
            env = {"STREAM_MODE": "kinesis", "INGEST_STREAM_NAME": self.stream.stream_name}
        else:
            # Visibility timeout ≥ 6 × timeout processor Lambda
            self.queue, self.queue_dlq = encrypted_queue(
                self, "IngestQueue", storage.key, Duration.seconds(360)
            )
            env = {"STREAM_MODE": "sqs", "INGEST_QUEUE_URL": self.queue.queue_url}

        fn = python_function(self, "IngestFn", "src.ingest.handler.handler", deps_layer(self), env)
        if self.stream:
            self.stream.grant_write(fn)
        if self.queue:
            self.queue.grant_send_messages(fn)

        self.user_pool = cognito.UserPool(
            self,
            "UserPool",
            self_sign_up_enabled=False,
            sign_in_aliases=cognito.SignInAliases(username=True, email=True),
            removal_policy=RemovalPolicy.DESTROY,
        )
        self.user_pool_client = self.user_pool.add_client(
            "ApiClient",
            auth_flows=cognito.AuthFlow(user_password=True, admin_user_password=True),
        )

        access_logs = logs.LogGroup(
            self,
            "ApiAccessLogs",
            retention=logs.RetentionDays.TWO_WEEKS,
            removal_policy=RemovalPolicy.DESTROY,
        )
        self.api = apigw.RestApi(
            self,
            "Api",
            rest_api_name="eventflow",
            cloud_watch_role=True,
            endpoint_types=[apigw.EndpointType.REGIONAL],
            deploy_options=apigw.StageOptions(
                stage_name="v1",
                tracing_enabled=True,
                logging_level=apigw.MethodLoggingLevel.INFO,
                metrics_enabled=True,
                access_log_destination=apigw.LogGroupLogDestination(access_logs),
                access_log_format=apigw.AccessLogFormat.json_with_standard_fields(
                    caller=True,
                    http_method=True,
                    ip=True,
                    protocol=True,
                    request_time=True,
                    resource_path=True,
                    response_length=True,
                    status=True,
                    user=True,
                ),
            ),
        )
        authorizer = apigw.CognitoUserPoolsAuthorizer(
            self, "Authorizer", cognito_user_pools=[self.user_pool]
        )
        self.api.root.add_resource("events").add_method(
            "POST",
            apigw.LambdaIntegration(fn),
            authorizer=authorizer,
            authorization_type=apigw.AuthorizationType.COGNITO,
        )

        if domain_name:
            zone = route53.PublicHostedZone(self, "Zone", zone_name=domain_name)
            api_domain = f"api.{domain_name}"
            certificate = acm.Certificate(
                self,
                "Certificate",
                domain_name=api_domain,
                validation=acm.CertificateValidation.from_dns(zone),
            )
            self.api.add_domain_name(
                "CustomDomain",
                domain_name=api_domain,
                certificate=certificate,
                endpoint_type=apigw.EndpointType.REGIONAL,
                security_policy=apigw.SecurityPolicy.TLS_1_2,
            )
            route53.ARecord(
                self,
                "ApiAlias",
                zone=zone,
                record_name="api",
                target=route53.RecordTarget.from_alias(targets.ApiGateway(self.api)),
            )
            CfnOutput(self, "ApiDomain", value=f"https://{api_domain}/events")

        CfnOutput(self, "UserPoolId", value=self.user_pool.user_pool_id)
        CfnOutput(self, "UserPoolClientId", value=self.user_pool_client.user_pool_client_id)
