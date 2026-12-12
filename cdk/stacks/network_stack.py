"""Мережа: VPC, підмережі, Security Groups"""

from __future__ import annotations

from typing import Any

from aws_cdk import Stack
from aws_cdk import aws_ec2 as ec2
from constructs import Construct


class NetworkStack(Stack):
    def __init__(self, scope: Construct, id_: str, *, use_nat: bool, **kwargs: Any) -> None:
        super().__init__(scope, id_, **kwargs)

        subnets = [
            ec2.SubnetConfiguration(name="public", subnet_type=ec2.SubnetType.PUBLIC),
            ec2.SubnetConfiguration(name="isolated", subnet_type=ec2.SubnetType.PRIVATE_ISOLATED),
        ]
        if use_nat:
            subnets.append(
                ec2.SubnetConfiguration(
                    name="private", subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS
                )
            )
        self.vpc = ec2.Vpc(
            self,
            "Vpc",
            max_azs=2,
            nat_gateways=1 if use_nat else 0,
            subnet_configuration=subnets,
        )
        self.use_nat = use_nat
        self.worker_subnets = ec2.SubnetSelection(
            subnet_type=(ec2.SubnetType.PRIVATE_WITH_EGRESS if use_nat else ec2.SubnetType.PUBLIC)
        )

        self.worker_sg = ec2.SecurityGroup(
            self, "WorkerSg", vpc=self.vpc, description="EventFlow worker: no inbound"
        )
        self.db_sg = ec2.SecurityGroup(
            self,
            "DbSg",
            vpc=self.vpc,
            description="RDS: only from worker",
            allow_all_outbound=False,
        )
        self.db_sg.add_ingress_rule(self.worker_sg, ec2.Port.tcp(5432), "Postgres from worker")
        self.search_sg = ec2.SecurityGroup(
            self,
            "SearchSg",
            vpc=self.vpc,
            description="OpenSearch: only from worker",
            allow_all_outbound=False,
        )
        self.search_sg.add_ingress_rule(self.worker_sg, ec2.Port.tcp(443), "HTTPS from worker")
