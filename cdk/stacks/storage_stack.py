"""Сховища: KMS-ключ, S3, DynamoDB, RDS PostgreSQL, OpenSearch, черга задач SQS"""

from __future__ import annotations

from typing import Any

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_kms as kms
from aws_cdk import aws_opensearchservice as opensearch
from aws_cdk import aws_rds as rds
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from constructs import Construct

from stacks.network_stack import NetworkStack


def encrypted_queue(
    scope: Construct, id_: str, key: kms.IKey, visibility: Duration
) -> tuple[sqs.Queue, sqs.Queue]:
    """Черга SQS з KMS-шифруванням і DLQ (після 5 невдалих спроб)."""
    dlq = sqs.Queue(
        scope,
        f"{id_}Dlq",
        encryption=sqs.QueueEncryption.KMS,
        encryption_master_key=key,
        retention_period=Duration.days(14),
        enforce_ssl=True,
    )
    queue = sqs.Queue(
        scope,
        id_,
        encryption=sqs.QueueEncryption.KMS,
        encryption_master_key=key,
        visibility_timeout=visibility,
        dead_letter_queue=sqs.DeadLetterQueue(queue=dlq, max_receive_count=5),
        enforce_ssl=True,
    )
    return queue, dlq


class StorageStack(Stack):
    def __init__(self, scope: Construct, id_: str, *, network: NetworkStack, **kwargs: Any) -> None:
        super().__init__(scope, id_, **kwargs)

        self.key = kms.Key(
            self,
            "DataKey",
            alias="alias/eventflow",
            enable_key_rotation=True,
            removal_policy=RemovalPolicy.DESTROY,
            pending_window=Duration.days(7),
        )

        bucket_defaults: dict[str, Any] = {
            "encryption": s3.BucketEncryption.KMS,
            "encryption_key": self.key,
            "bucket_key_enabled": True,
            "block_public_access": s3.BlockPublicAccess.BLOCK_ALL,
            "enforce_ssl": True,
            "removal_policy": RemovalPolicy.DESTROY,
            "auto_delete_objects": True,
        }

        self.raw_bucket = s3.Bucket(
            self,
            "RawBucket",
            versioned=True,
            lifecycle_rules=[
                s3.LifecycleRule(
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=Duration.days(30),
                        ),
                        s3.Transition(
                            storage_class=s3.StorageClass.GLACIER,
                            transition_after=Duration.days(90),
                        ),
                    ],
                    noncurrent_version_expiration=Duration.days(30),
                )
            ],
            **bucket_defaults,
        )

        self.reports_bucket = s3.Bucket(self, "ReportsBucket", **bucket_defaults)

        self.events_table = dynamodb.Table(
            self,
            "EventsTable",
            partition_key=dynamodb.Attribute(name="event_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            encryption=dynamodb.TableEncryption.CUSTOMER_MANAGED,
            encryption_key=self.key,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.tasks_queue, self.tasks_dlq = encrypted_queue(
            self, "TasksQueue", self.key, Duration.seconds(120)
        )

        self.db = rds.DatabaseInstance(
            self,
            "Postgres",
            engine=rds.DatabaseInstanceEngine.postgres(version=rds.PostgresEngineVersion.VER_16),
            instance_type=ec2.InstanceType.of(ec2.InstanceClass.T4G, ec2.InstanceSize.MICRO),
            vpc=network.vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_ISOLATED),
            security_groups=[network.db_sg],
            credentials=rds.Credentials.from_generated_secret("eventflow"),
            database_name="eventflow",
            allocated_storage=20,
            storage_encrypted=True,
            storage_encryption_key=self.key,
            multi_az=False,
            backup_retention=Duration.days(1),
            deletion_protection=False,
            removal_policy=RemovalPolicy.DESTROY,
        )
        assert self.db.secret is not None
        self.db_secret = self.db.secret

        self.search = opensearch.Domain(
            self,
            "Search",
            version=opensearch.EngineVersion.OPENSEARCH_2_19,
            capacity=opensearch.CapacityConfig(
                data_nodes=1,
                data_node_instance_type="t3.small.search",
                multi_az_with_standby_enabled=False,
            ),
            ebs=opensearch.EbsOptions(volume_size=10, volume_type=ec2.EbsDeviceVolumeType.GP3),
            vpc=network.vpc,
            vpc_subnets=[
                ec2.SubnetSelection(
                    subnet_type=ec2.SubnetType.PRIVATE_ISOLATED,
                    one_per_az=True,
                    availability_zones=[network.vpc.availability_zones[0]],
                )
            ],
            security_groups=[network.search_sg],
            encryption_at_rest=opensearch.EncryptionAtRestOptions(enabled=True),
            node_to_node_encryption=True,
            enforce_https=True,
            tls_security_policy=opensearch.TLSSecurityPolicy.TLS_1_2,
            removal_policy=RemovalPolicy.DESTROY,
        )
