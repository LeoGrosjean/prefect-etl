"""
utils/aws.py — AWS session resolution with ~/.aws/credentials TTL awareness.

Resolution order
─────────────────
1. profile_name set              → read ~/.aws/credentials, check token expiry,
                                   raise early with a clear message if expired
2. aws_credentials_block set     → load AwsCredentials block from Prefect server
3. nothing set                   → boto3 default chain (env vars / instance role)

TTL check for named profiles
──────────────────────────────
AWS SSO and assume-role profiles write temporary credentials to
~/.aws/credentials with an x_security_token_expires field (ISO-8601 UTC).
check_profile_expiry() reads that field and raises a clear error if the
token has expired or is about to, so you get a fast failure at preflight
time rather than a confusing AuthFailure deep inside a Prefect task.

If the profile has no expiry field (long-lived IAM user keys), the check
is a no-op.

Usage in a component Config
────────────────────────────
    from utils.aws import get_session

    class Config(BaseExtractorConfig):
        type:         Literal["S3Extractor"] = "S3Extractor"
        bucket:       str
        region:       str = "eu-west-3"
        profile_name: str | None = None   # e.g. "aws"

        def preflight(self) -> None:
            from utils.aws import check_profile_expiry
            check_profile_expiry(self.profile_name)   # no-op if no expiry field
            ...

        def build(self) -> "S3Extractor":
            session = get_session(region=self.region, profile_name=self.profile_name)
            return S3Extractor(config=self, client=session.client("s3"))
"""

from __future__ import annotations

import configparser
from datetime import datetime, timezone, timedelta
from pathlib import Path

import boto3

# Warn this many seconds before actual expiry so in-flight tasks
# don't get credentials that expire mid-run.
TTL_BUFFER_SECONDS = 60

# Standard location — respects AWS_SHARED_CREDENTIALS_FILE if set
import os
_CREDENTIALS_FILE = Path(
    os.environ.get("AWS_SHARED_CREDENTIALS_FILE", Path.home() / ".aws" / "credentials")
)


# ── Public API ────────────────────────────────────────────────────────────────

def get_session(
    region: str,
    profile_name: str | None = None,
    aws_credentials_block: str | None = None,
) -> boto3.Session:
    """
    Return an authenticated boto3 Session.

    Priority:
      1. aws_credentials_block → Prefect AwsCredentials block
      2. profile_name          → named profile from ~/.aws/credentials
      3. fallback              → boto3 default credential chain
    """
    if aws_credentials_block is not None:
        from prefect_aws import AwsCredentials
        creds = AwsCredentials.load(aws_credentials_block)
        if not creds.region_name:
            creds.region_name = region
        return creds.get_boto3_session()

    if profile_name is not None:
        return boto3.Session(profile_name=profile_name, region_name=region)

    return boto3.Session(region_name=region)


def check_profile_expiry(profile_name: str | None) -> None:
    """
    Read ~/.aws/credentials and raise ValueError if the named profile's
    temporary credentials have expired or are within TTL_BUFFER_SECONDS
    of expiring.

    No-op when:
      - profile_name is None
      - the profile has no x_security_token_expires field (long-lived keys)
      - ~/.aws/credentials does not exist

    Call this in preflight() so expiry is caught before any task runs.

    Raises:
        ValueError: credentials are expired or about to expire,
                    with the exact expiry time and profile name so the
                    user knows exactly what to refresh.
    """
    if profile_name is None:
        return

    expiry = _read_profile_expiry(profile_name)
    if expiry is None:
        return   # long-lived keys — no expiry to check

    now    = datetime.now(tz=timezone.utc)
    cutoff = expiry - timedelta(seconds=TTL_BUFFER_SECONDS)

    if now >= cutoff:
        expires_in = (expiry - now).total_seconds()
        if expires_in <= 0:
            raise ValueError(
                f"AWS credentials for profile '{profile_name}' expired at "
                f"{expiry.isoformat()}. Run your login command to refresh them.\n"
                f"  e.g.  aws sso login --profile {profile_name}"
            )
        raise ValueError(
            f"AWS credentials for profile '{profile_name}' expire in "
            f"{int(expires_in)}s (at {expiry.isoformat()}). "
            f"Refresh before running the pipeline.\n"
            f"  e.g.  aws sso login --profile {profile_name}"
        )


def get_profile_ttl(profile_name: str) -> int | None:
    """
    Return the number of seconds until the profile's credentials expire,
    or None if the profile has no expiry (long-lived keys).
    Negative value means already expired.
    """
    expiry = _read_profile_expiry(profile_name)
    if expiry is None:
        return None
    return int((expiry - datetime.now(tz=timezone.utc)).total_seconds())


# ── Internals ─────────────────────────────────────────────────────────────────

def _read_profile_expiry(profile_name: str) -> datetime | None:
    """
    Parse ~/.aws/credentials and return the expiry datetime for the given
    profile, or None if the file / profile / field doesn't exist.

    ~/.aws/credentials is INI format:
        [aws]
        aws_access_key_id     = ASIA...
        aws_secret_access_key = ...
        aws_session_token     = ...
        x_security_token_expires = 2024-06-01T14:30:00+00:00
    """
    if not _CREDENTIALS_FILE.exists():
        return None

    config = configparser.ConfigParser()
    config.read(_CREDENTIALS_FILE)

    if profile_name not in config:
        return None

    expiry_str = config[profile_name].get("x_security_token_expires")
    if not expiry_str:
        return None

    expiry = datetime.fromisoformat(expiry_str.strip())
    # Ensure timezone-aware — treat naive datetimes as UTC
    if expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=timezone.utc)
    return expiry