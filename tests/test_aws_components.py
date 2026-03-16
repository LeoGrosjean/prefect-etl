"""
Tests for AWS components.

moto is used where it supports the service:
  - S3:       full support — tests build(), preflight(), run()
  - DynamoDB: full support — tests build(), preflight(), run() with dict payload
  - Bedrock:  NOT supported by moto (neither control nor data plane) — all
              Bedrock tests use MagicMock or unittest.mock.patch("boto3.client")

Run:
    pytest tests/ -v
"""

from __future__ import annotations

import io
import json
import unittest.mock
from unittest.mock import MagicMock

import boto3
import pytest
from moto import mock_aws

from extractors.s3 import S3Extractor
from transformers.bedrock import BedrockTransformer
from loaders.dynamodb import DynamoDBLoader


# ── constants ─────────────────────────────────────────────────────────────────

REGION  = "us-east-1"
BUCKET  = "test-bucket"
KEY     = "data/input.txt"
TABLE   = "test-table"
CONTENT = "Hello from S3."


# ── config helpers ────────────────────────────────────────────────────────────

def s3_cfg(**kwargs) -> S3Extractor.Config:
    return S3Extractor.Config(bucket=BUCKET, key=KEY, region=REGION, **kwargs)

def bedrock_cfg(**kwargs) -> BedrockTransformer.Config:
    return BedrockTransformer.Config(region=REGION, **kwargs)

def dynamo_cfg(**kwargs) -> DynamoDBLoader.Config:
    return DynamoDBLoader.Config(table_name=TABLE, region=REGION, **kwargs)


# ── S3Extractor ───────────────────────────────────────────────────────────────

class TestS3Extractor:

    @mock_aws
    def test_build_and_run(self):
        """build() creates a real boto3 client; run() retrieves the object."""
        s3 = boto3.client("s3", region_name=REGION)
        s3.create_bucket(Bucket=BUCKET)
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=CONTENT.encode())

        assert s3_cfg().build().run() == CONTENT

    @mock_aws
    def test_preflight_passes_when_object_exists(self):
        s3 = boto3.client("s3", region_name=REGION)
        s3.create_bucket(Bucket=BUCKET)
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=b"x")

        s3_cfg().preflight()  # should not raise

    @mock_aws
    def test_preflight_fails_when_object_missing(self):
        boto3.client("s3", region_name=REGION).create_bucket(Bucket=BUCKET)

        with pytest.raises(ValueError, match="preflight failed"):
            s3_cfg().preflight()

    @mock_aws
    def test_preflight_fails_when_bucket_missing(self):
        with pytest.raises(ValueError, match="preflight failed"):
            s3_cfg().preflight()

    def test_field_validator_rejects_empty_bucket(self):
        with pytest.raises(Exception, match="non-empty"):
            S3Extractor.Config(bucket="", key=KEY)

    def test_field_validator_rejects_empty_key(self):
        with pytest.raises(Exception, match="non-empty"):
            S3Extractor.Config(bucket=BUCKET, key="")


# ── BedrockTransformer ────────────────────────────────────────────────────────
#
# Neither bedrock (control plane) nor bedrock-runtime (data plane) is
# implemented in moto. All Bedrock tests use MagicMock.

class TestBedrockTransformer:

    def _mock_bedrock_response(self, text: str) -> dict:
        body = json.dumps({"content": [{"text": text}]}).encode()
        return {"body": io.BytesIO(body)}

    def test_preflight_passes_when_client_succeeds(self):
        mock_session = MagicMock()
        mock_session.client.return_value.get_foundation_model.return_value = {}
        with unittest.mock.patch("transformers.bedrock.get_session", return_value=mock_session):
            bedrock_cfg().preflight()  # should not raise

    def test_preflight_fails_when_client_raises(self):
        from botocore.exceptions import ClientError
        mock_session = MagicMock()
        mock_session.client.return_value.get_foundation_model.side_effect = ClientError(
            {"Error": {"Code": "AccessDeniedException", "Message": "denied"}},
            "GetFoundationModel",
        )
        with unittest.mock.patch("transformers.bedrock.get_session", return_value=mock_session):
            with pytest.raises(ValueError, match="preflight failed"):
                bedrock_cfg().preflight()

    def test_run_returns_model_text(self):
        mock_client = MagicMock()
        mock_client.invoke_model.return_value = self._mock_bedrock_response("A concise summary.")

        transformer = BedrockTransformer(config=bedrock_cfg(), client=mock_client)
        assert transformer.run("Some long document.") == "A concise summary."

    def test_invoke_model_uses_correct_model_id(self):
        mock_client = MagicMock()
        mock_client.invoke_model.return_value = self._mock_bedrock_response("ok")

        model_id = "anthropic.claude-3-haiku-20240307-v1:0"
        BedrockTransformer(config=bedrock_cfg(model_id=model_id), client=mock_client).run("x")

        assert mock_client.invoke_model.call_args.kwargs["modelId"] == model_id

    def test_system_prompt_sent_in_body(self):
        mock_client = MagicMock()
        mock_client.invoke_model.return_value = self._mock_bedrock_response("ok")

        BedrockTransformer(config=bedrock_cfg(system_prompt="Be brief."), client=mock_client).run("x")

        body = json.loads(mock_client.invoke_model.call_args.kwargs["body"])
        assert body["system"] == "Be brief."

    def test_validate_input_rejects_empty_string(self):
        transformer = BedrockTransformer(config=bedrock_cfg(), client=MagicMock())
        with pytest.raises(ValueError, match="non-empty string"):
            transformer.validate_input("")

    def test_field_validator_rejects_empty_model_id(self):
        with pytest.raises(Exception, match="non-empty"):
            bedrock_cfg(model_id="")

    def test_field_validator_rejects_out_of_range_max_tokens(self):
        with pytest.raises(Exception, match="4096"):
            bedrock_cfg(max_tokens=9999)


# ── DynamoDBLoader ────────────────────────────────────────────────────────────

class TestDynamoDBLoader:

    def _create_table(self):
        """Create the test table — must be called inside a @mock_aws context."""
        boto3.resource("dynamodb", region_name=REGION).create_table(
            TableName=TABLE,
            KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    @mock_aws
    def test_build_and_run_dict(self):
        """build() creates a real Table resource; run() writes and we verify."""
        self._create_table()
        dynamo_cfg().build().run({"id": "abc", "summary": "hello"})

        item = boto3.resource("dynamodb", region_name=REGION) \
            .Table(TABLE).get_item(Key={"id": "abc"})["Item"]
        assert item["summary"] == "hello"

    @mock_aws
    def test_preflight_passes_when_table_active(self):
        self._create_table()
        dynamo_cfg().preflight()  # should not raise

    @mock_aws
    def test_preflight_fails_when_table_missing(self):
        with pytest.raises(ValueError, match="preflight failed"):
            dynamo_cfg().preflight()

    def test_validate_input_raises_on_non_dict(self):
        loader = DynamoDBLoader(config=dynamo_cfg(), table=MagicMock())
        with pytest.raises(ValueError, match="expects a dict"):
            loader.validate_input("plain string")

    def test_validate_input_raises_on_none(self):
        loader = DynamoDBLoader(config=dynamo_cfg(), table=MagicMock())
        with pytest.raises(ValueError, match="expects a dict"):
            loader.validate_input(None)

    def test_field_validator_rejects_empty_table_name(self):
        with pytest.raises(Exception, match="non-empty"):
            DynamoDBLoader.Config(table_name="", region=REGION)
