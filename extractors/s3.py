"""
S3Extractor — reads an object from Amazon S3.

Validation tiers
─────────────────
  Tier 1  field_validator   bucket/key non-empty strings — runs at YAML parse time, free
  Tier 2  preflight()       s3.head_object — verifies the object exists before the flow
  Tier 3  validate_input()  no-op for extractors (no incoming data to check)

Dependency injection
─────────────────────
build() creates the boto3 client via get_session() and injects it.
Tests skip build() entirely:

    extractor = S3Extractor(config=cfg, client=mock_s3)
"""

from __future__ import annotations

from typing import Any, ClassVar, Literal

from pydantic import field_validator

from utils.aws import get_session
from base.base_component import BaseExtractor, BaseExtractorConfig
from base.registry import register


@register
class S3Extractor(BaseExtractor):
    """
    Reads a UTF-8 text object from Amazon S3 and returns its content as a string.

    Credentials are resolved via get_session(): either from a named Prefect
    AwsCredentials block or from boto3's default credential chain.
    """

    component_tags: ClassVar[frozenset[str]] = frozenset({"s3", "aws", "text", "remote"})

    class Config(BaseExtractorConfig):
        type:   Literal["S3Extractor"] = "S3Extractor"
        bucket: str
        key:    str                   # e.g. "data/input.txt"
        region: str = "us-east-1"
        aws_credentials_block: str | None = None  # Prefect block name; None = use env/instance role
        profile_name: str | None = None # for local aws profile .aws/credentials

        @field_validator("bucket", "key")
        @classmethod
        def _not_empty(cls, v: str) -> str:
            if not v.strip():
                raise ValueError("must be a non-empty string")
            return v

        def preflight(self) -> None:
            """Check credentials TTL, then verify object exists and is accessible."""
            from botocore.exceptions import ClientError
            from utils.aws import check_profile_expiry, get_session

            check_profile_expiry(self.profile_name)

            client = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).client("s3")
            try:
                client.head_object(Bucket=self.bucket, Key=self.key)
            except ClientError as e:
                code = e.response["Error"]["Code"]
                raise ValueError(
                    f"S3Extractor preflight failed ({code}): "
                    f"s3://{self.bucket}/{self.key}"
                ) from e

        def build(self) -> "S3Extractor":
            from utils.aws import get_session

            client = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).client("s3")
            return S3Extractor(config=self, client=client)

    def __init__(self, config: "S3Extractor.Config", client: Any) -> None:
        super().__init__(config)
        self.client = client

    def run(self, data: Any = None) -> str:
        response = self.client.get_object(
            Bucket=self.config.bucket,
            Key=self.config.key,
        )
        return response["Body"].read().decode("utf-8")
