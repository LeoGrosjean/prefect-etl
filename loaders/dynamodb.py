"""
DynamoDBLoader — writes a single item to Amazon DynamoDB.

Validation tiers
─────────────────
  Tier 1  field_validator   table_name non-empty — YAML parse time, free
  Tier 2  preflight()       dynamodb.describe_table — verifies table exists
  Tier 3  validate_input()  checks incoming data is a dict with partition key — inside task

Dependency injection
─────────────────────
build() creates the boto3 Table resource via get_session() and injects it.
Tests skip build():

    loader = DynamoDBLoader(config=cfg, table=mock_table)
"""

from __future__ import annotations

from typing import Any, ClassVar, Literal

from pydantic import field_validator

from utils.aws import get_session
from base.base_component import BaseLoader, BaseLoaderConfig
from base.registry import register


@register
class DynamoDBLoader(BaseLoader):
    """
    Writes a single item to an Amazon DynamoDB table.

    The incoming data must be a dict that includes the table's partition key.
    Credentials are resolved via get_session().
    """

    component_tags: ClassVar[frozenset[str]] = frozenset({"dynamodb", "aws", "cloud"})

    class Config(BaseLoaderConfig):
        type:       Literal["DynamoDBLoader"] = "DynamoDBLoader"
        table_name: str
        region:     str = "us-east-1"
        aws_credentials_block: str | None = None  # Prefect block name; None = use env/instance role
        profile_name: str | None = None # for local aws profile .aws/credentials

        @field_validator("table_name")
        @classmethod
        def _table_name_not_empty(cls, v: str) -> str:
            if not v.strip():
                raise ValueError("table_name must be a non-empty string")
            return v

        def preflight(self) -> None:
            """Check credentials TTL, then verify table exists and is ACTIVE."""
            from botocore.exceptions import ClientError
            from utils.aws import check_profile_expiry, get_session

            check_profile_expiry(self.profile_name)

            client = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).client("dynamodb")
            try:
                resp = client.describe_table(TableName=self.table_name)
            except ClientError as e:
                code = e.response["Error"]["Code"]
                raise ValueError(
                    f"DynamoDBLoader preflight failed ({code}): "
                    f"table '{self.table_name}' in region '{self.region}'"
                ) from e
            status = resp["Table"]["TableStatus"]
            if status != "ACTIVE":
                raise ValueError(
                    f"DynamoDBLoader preflight: table '{self.table_name}' "
                    f"exists but is not ACTIVE (status: {status})"
                )

        def build(self) -> "DynamoDBLoader":
            from utils.aws import get_session

            table = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).resource("dynamodb").Table(self.table_name)
            return DynamoDBLoader(config=self, table=table)

    def __init__(self, config: "DynamoDBLoader.Config", table: Any) -> None:
        super().__init__(config)
        self.table = table

    def run(self, data: Any) -> None:
        self.table.put_item(Item=data)

    def validate_input(self, data: Any = None) -> None:
        if not isinstance(data, dict):
            raise ValueError(
                f"DynamoDBLoader expects a dict (got {type(data).__name__}). "
                "The dict must include the table's partition key."
            )
