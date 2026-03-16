"""
BedrockTransformer — summarises text using Amazon Bedrock.

Validation tiers
─────────────────
  Tier 1  field_validator   model_id non-empty, max_tokens in range — YAML parse time
  Tier 2  preflight()       bedrock.get_foundation_model — verifies model is accessible
  Tier 3  validate_input()  checks incoming data is a non-empty string — inside task

Dependency injection
─────────────────────
build() creates the boto3 bedrock-runtime client via get_session() and injects it.
Tests skip build():

    transformer = BedrockTransformer(config=cfg, client=mock_bedrock)
"""

from __future__ import annotations

import json
from typing import Any, ClassVar, Literal

from pydantic import field_validator

from utils.aws import get_session
from base.base_component import BaseTransformer, BaseTransformerConfig
from base.registry import register


@register
class BedrockTransformer(BaseTransformer):
    """
    Sends input text to an Amazon Bedrock model and returns the response.

    Defaults to Claude 3 Haiku on Bedrock. The system prompt and max tokens
    are configurable per pipeline. Credentials are resolved via get_session().
    """

    component_tags: ClassVar[frozenset[str]] = frozenset({"llm", "bedrock", "aws", "text"})

    class Config(BaseTransformerConfig):
        type:          Literal["BedrockTransformer"] = "BedrockTransformer"
        model_id:      str = "anthropic.claude-3-haiku-20240307-v1:0"
        region:        str = "us-east-1"
        system_prompt: str = "You are a concise summariser. Reply with a short summary only."
        max_tokens:    int = 512
        aws_credentials_block: str | None = None  # Prefect block name; None = use env/instance role
        profile_name: str | None = None # for local aws profile .aws/credentials

        @field_validator("model_id")
        @classmethod
        def _model_id_not_empty(cls, v: str) -> str:
            if not v.strip():
                raise ValueError("model_id must be a non-empty string")
            return v

        @field_validator("max_tokens")
        @classmethod
        def _max_tokens_range(cls, v: int) -> int:
            if not (1 <= v <= 4096):
                raise ValueError("max_tokens must be between 1 and 4096")
            return v

        def preflight(self) -> None:
            """Check credentials TTL, then verify model is accessible."""
            from botocore.exceptions import ClientError
            from utils.aws import check_profile_expiry, get_session

            check_profile_expiry(self.profile_name)  # fails fast if expired

            client = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).client("bedrock")
            try:
                client.get_foundation_model(modelIdentifier=self.model_id)
            except ClientError as e:
                code = e.response["Error"]["Code"]
                raise ValueError(
                    f"BedrockTransformer preflight failed ({code}): "
                    f"model '{self.model_id}' in region '{self.region}'"
                ) from e

        def build(self) -> "BedrockTransformer":
            # preflight() already confirmed credentials are valid — no TTL check here
            from utils.aws import get_session

            client = get_session(
                region=self.region,
                profile_name=self.profile_name,
                aws_credentials_block=self.aws_credentials_block,
            ).client("bedrock-runtime")
            return BedrockTransformer(config=self, client=client)

    def __init__(self, config: "BedrockTransformer.Config", client: Any) -> None:
        super().__init__(config)
        self.client = client

    def run(self, data: str) -> str:
        cfg = self.config
        body = json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": cfg.max_tokens,
            "system": cfg.system_prompt,
            "messages": [{"role": "user", "content": data}],
        })
        response = self.client.invoke_model(
            modelId=cfg.model_id,
            body=body,
            contentType="application/json",
            accept="application/json",
        )
        result = json.loads(response["body"].read())
        return result["content"][0]["text"]

    def validate_input(self, data: Any = None) -> None:
        if not isinstance(data, str) or not data.strip():
            raise ValueError("BedrockTransformer expects a non-empty string.")
