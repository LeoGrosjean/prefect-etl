# Prefect ETL Framework

A component-based ETL framework built on Prefect. Data scientists write self-contained
components (Extractors, Transformers, Loaders) — the framework handles registration,
config validation, Prefect wiring, and AWS credential resolution automatically.

---

## Table of contents

- [Quick start](#quick-start)
- [Project structure](#project-structure)
- [Core concepts](#core-concepts)
- [Writing a component](#writing-a-component)
- [Pipeline config (YAML)](#pipeline-config-yaml)
- [Validation tiers](#validation-tiers)
- [AWS credentials](#aws-credentials)
- [Dev workflow](#dev-workflow)
- [Running flows](#running-flows)
- [Testing](#testing)
- [Component catalogue](#component-catalogue)
- [Remote Prefect server](#remote-prefect-server)

---

## Quick start

```bash
# install
brew install go-task           # task runner (https://taskfile.dev)
uv sync && uv add --dev 'moto[s3,dynamodb]' pytest

# start prefect server (terminal 1)
task server

# run the local demo pipeline (terminal 2)
task flow:word-count

# open the UI
task server:open
```

---

## Project structure

```
├── base_component.py       framework — base classes, do not edit
├── registry.py             framework — component registry, do not edit
├── config_models.py        framework — discriminated union builder, do not edit
├── tasks.py                framework — Prefect task factories
├── flow.py                 generic flow entrypoint
├── utils/
│   └── aws.py              AWS session helper with TTL-aware profile support
│
├── extractors/             DS writes here
│   ├── text_file.py
│   └── s3.py
├── transformers/           DS writes here
│   ├── word_count.py
│   └── bedrock.py
├── loaders/                DS writes here
│   ├── json_file.py
│   └── dynamodb.py
│
├── configs/                one YAML file per pipeline
│   ├── word_count.yaml
│   └── aws_pipeline.yaml
│
└── tests/
    ├── conftest.py
    └── test_aws_components.py
```

**Rule of thumb:** data scientists only touch `extractors/`, `transformers/`, `loaders/`,
and `configs/`. Everything else is framework.

---

## Core concepts

### The three roles

| Role | Base class | Contract |
|---|---|---|
| Extractor | `BaseExtractor` | `run(data=None) → Any` — reads from a source, returns raw data |
| Transformer | `BaseTransformer` | `run(data) → Any` — pure transformation, no I/O side-effects |
| Loader | `BaseLoader` | `run(data) → None` — writes to a sink, returns nothing |

### How it fits together

```
YAML config
    │  Pydantic validates fields (Tier 1)
    ▼
PipelineConfig
    │  preflight_all() checks connectivity (Tier 2)
    ▼
etl_flow()
    ├── extract task  → cfg.build() → component.run()
    ├── transform task → cfg.build() → component.run(data)
    └── load task     → cfg.build() → component.run(data)
                                           │
                                      validate_input() (Tier 3)
```

Each Prefect task receives a **Config object** (a plain Pydantic model — serialisable,
safe across remote workers). `cfg.build()` is called inside the task, on the worker,
so boto3 clients and other stateful objects are never serialised across task boundaries.

---

## Writing a component

### Minimal transformer

```python
# transformers/my_transformer.py

from typing import Any, ClassVar, Literal
from base_component import BaseTransformer, BaseTransformerConfig
from registry import register


@register
class UpperCaseTransformer(BaseTransformer):
    """Converts input text to uppercase."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"text", "normalise"})

    class Config(BaseTransformerConfig):
        type: Literal["UpperCaseTransformer"] = "UpperCaseTransformer"
        # declare your config fields here — no other params needed

        def build(self) -> "UpperCaseTransformer":
            return UpperCaseTransformer(self)

    def run(self, data: str) -> str:
        return data.upper()

    def validate_input(self, data: Any = None) -> None:   # optional
        if not isinstance(data, str):
            raise ValueError("Expected a string.")
```

Drop the file in `transformers/` — autodiscovery picks it up automatically.
Use it in a YAML:

```yaml
transformers:
  - type: UpperCaseTransformer
```

### Extractor with connectivity check

```python
@register
class PostgresExtractor(BaseExtractor):
    """Runs a SQL query and returns rows as a list of dicts."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"postgres", "sql", "remote"})

    class Config(BaseExtractorConfig):
        type:     Literal["PostgresExtractor"] = "PostgresExtractor"
        dsn:      str           # e.g. "postgresql://user:pass@host/db"
        query:    str

        @model_validator(mode="after")
        def _dsn_not_empty(self) -> "PostgresExtractor.Config":
            if not self.dsn.strip():
                raise ValueError("dsn must be non-empty")
            return self

        def preflight(self) -> None:
            """Tier 2 — verify the database is reachable before the flow starts."""
            import psycopg2
            try:
                psycopg2.connect(self.dsn).close()
            except Exception as e:
                raise ValueError(f"PostgresExtractor preflight failed: {e}") from e

        def build(self) -> "PostgresExtractor":
            return PostgresExtractor(self)

    def run(self, data=None) -> list[dict]:
        import psycopg2, psycopg2.extras
        with psycopg2.connect(self.config.dsn) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(self.config.query)
                return [dict(row) for row in cur.fetchall()]
```

### AWS component (with DI)

AWS components inject the boto3 client in `build()` so tests can mock it directly:

```python
@register
class S3Extractor(BaseExtractor):
    """Reads a UTF-8 object from S3."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"s3", "aws", "text"})

    class Config(BaseExtractorConfig):
        type:         Literal["S3Extractor"] = "S3Extractor"
        bucket:       str
        key:          str
        region:       str = "eu-west-3"
        profile_name: str | None = None   # named ~/.aws/credentials profile

        def preflight(self) -> None:
            from utils.aws import check_profile_expiry, get_session
            from botocore.exceptions import ClientError
            check_profile_expiry(self.profile_name)           # raises if token expired
            client = get_session(self.region, self.profile_name).client("s3")
            try:
                client.head_object(Bucket=self.bucket, Key=self.key)
            except ClientError as e:
                raise ValueError(f"S3Extractor preflight failed: {e}") from e

        def build(self) -> "S3Extractor":
            from utils.aws import get_session
            client = get_session(self.region, self.profile_name).client("s3")
            return S3Extractor(config=self, client=client)

    def __init__(self, config, client):
        super().__init__(config)
        self.client = client

    def run(self, data=None) -> str:
        resp = self.client.get_object(Bucket=self.config.bucket, Key=self.config.key)
        return resp["Body"].read().decode("utf-8")
```

Test without AWS credentials:

```python
def test_run():
    mock_s3 = MagicMock()
    mock_s3.get_object.return_value = {"Body": io.BytesIO(b"hello")}
    extractor = S3Extractor(config=cfg, client=mock_s3)   # bypass build()
    assert extractor.run() == "hello"
```

---

## Pipeline config (YAML)

Every pipeline is a single YAML file. The `type` field routes to the right component —
extra or misspelled fields raise a `ValidationError` immediately on load.

```yaml
pipeline_name: my_pipeline         # shown in Prefect UI as the run name
extra_prefect_tags: [prod, nightly] # added to every Prefect task tag

extractor:
  type: TextFileExtractor           # must match the class name exactly
  path: data/input.txt

transformers:                       # ordered list — run sequentially
  - type: WordCountTransformer
    top_n: 10
    lowercase: true

loader:
  type: JsonFileLoader
  output_path: output/result.json
```

Run it:

```bash
task flow -- configs/my_pipeline.yaml
# or directly:
uv run python flow.py configs/my_pipeline.yaml
```

---

## Validation tiers

Three moments, three kinds of checks — each firing at the right time:

| Tier | Where | When | Use for |
|---|---|---|---|
| 1 | `@field_validator` / `@model_validator` on Config | YAML parse time | Field format, non-empty strings, value ranges |
| 2 | `preflight()` on Config | Before flow submission | Connectivity — file exists, table is ACTIVE, token not expired |
| 3 | `validate_input()` on component | Inside the Prefect task | Data shape — correct type from the previous step |

If Tier 2 fails, the flow is never submitted to Prefect. You get a clear `ValueError`
locally before any worker is allocated.

---

## AWS credentials

`utils/aws.py` provides `get_session()` and `check_profile_expiry()`. Three strategies,
pick one per component:

### A — Named profile (`~/.aws/credentials`)

```yaml
extractor:
  type: S3Extractor
  bucket: my-bucket
  key: data/input.txt
  profile_name: aws          # reads [aws] from ~/.aws/credentials
```

`check_profile_expiry("aws")` reads the `x_security_token_expires` field written by
`aws sso login` and raises before the flow if the token is expired or within 60 seconds
of expiring:

```
ValueError: AWS credentials for profile 'aws' expired at 2024-06-01T14:30:00+00:00.
  e.g.  aws sso login --profile aws
```

### B — Prefect AwsCredentials block

```yaml
extractor:
  type: S3Extractor
  aws_credentials_block: prod-aws-creds   # block name stored in Prefect server
```

Register once:
```bash
task server:register-blocks
task server:aws-creds   # reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from env
```

### C — Enterprise HTTP endpoint (short-lived keys with TTL)

```yaml
extractor:
  type: S3Extractor
  auth_url: https://auth.corp.example/aws-creds
  sa_username_block: etl-sa-username   # Prefect Secret block
  sa_password_block: etl-sa-password   # Prefect Secret block
```

Register SA credentials:
```bash
task server:secrets   # interactive — value never appears in shell history
```

---

## Dev workflow

### First time

```bash
# 1. install deps
task install

# 2. start the server (keep this terminal open)
task server

# 3. first-time server setup (new terminal)
task server:register-blocks
task server:variables

# 4. run the local demo — no AWS needed
task flow:word-count

# 5. open the UI
task server:open
```

### Daily workflow

```bash
# check server is up
task server:status

# run a pipeline
task flow:word-count
task flow:aws
task flow -- configs/my_pipeline.yaml

# run tests
task test
task test:watch   # re-runs on file change

# see what components are available
task docs
```

### All available tasks

```
task                      # list all tasks
task install              # install dependencies
task server               # start Prefect server (blocking)
task server:bg            # start in background, tail log
task server:stop          # stop background server
task server:open          # open UI in browser
task server:status        # health check
task server:register-blocks  # register prefect-aws block types
task server:variables     # set Prefect Variables
task server:secrets       # create SA Secret blocks (interactive)
task server:secrets:ci    # create SA Secret blocks from env vars (CI)
task server:aws-creds     # create AwsCredentials block from env vars
task server:setup         # full first-time setup
task flow:word-count      # run local demo pipeline
task flow:aws             # run AWS pipeline
task flow -- <yaml>       # run any pipeline
task test                 # run all tests
task test:watch           # run tests in watch mode
task test:cov             # run tests with coverage report
task docs                 # print component catalogue
task clean                # remove outputs, cache, Prefect local state
```

---

## Running flows

### Local (no server)

Prefect runs in ephemeral mode — no UI, no persistence. Useful for quick local testing:

```bash
PREFECT_API_URL="" uv run python flow.py configs/word_count.yaml
```

### Against a shared server

Set two env vars — everything else is automatic:

```bash
# .env (gitignored)
PREFECT_API_URL=http://prefect.corp.example:4200/api
PREFECT_API_AUTH_STRING=admin:yourpassword
```

```bash
task flow:word-count   # submits to the remote server
```

### CI/CD (GitLab)

```yaml
# .gitlab-ci.yml
run-pipeline:
  script:
    - task flow:aws
  variables:
    PREFECT_API_URL: $PREFECT_API_URL
    PREFECT_API_AUTH_STRING: $PREFECT_API_AUTH_STRING
    ETL_SA_USERNAME: $ETL_SA_USERNAME
    ETL_SA_PASSWORD: $ETL_SA_PASSWORD
```

---

## Testing

Tests use `moto` to simulate AWS services — no real credentials needed.

```bash
task test          # all tests
task test:watch    # re-run on change
task test:cov      # with coverage
```

### Test pattern for AWS components

```python
from moto import mock_aws

class TestS3Extractor:

    @mock_aws
    def test_build_and_run(self):
        # create a real mocked S3 bucket
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="my-bucket")
        s3.put_object(Bucket="my-bucket", Key="data/file.txt", Body=b"hello")

        # build() creates a real boto3 client against the moto interceptor
        assert S3Extractor.Config(bucket="my-bucket", key="data/file.txt").build().run() == "hello"

    def test_run_with_mock_client(self):
        # skip build() entirely — inject the mock directly
        mock_client = MagicMock()
        mock_client.get_object.return_value = {"Body": io.BytesIO(b"hello")}
        extractor = S3Extractor(config=cfg, client=mock_client)
        assert extractor.run() == "hello"
```

Bedrock runtime (`invoke_model`) is not yet implemented in moto — those tests
use `MagicMock` scoped to the client only. Bedrock control plane (`get_foundation_model`)
is supported and uses `@mock_aws`.

---

## Component catalogue

Print all registered components with their tags and config fields:

```bash
task docs
```

Or from a Python shell:

```python
from registry import autodiscover, print_docs, generate_docs
from base_component import ComponentKind

autodiscover("extractors", "transformers", "loaders")

print_docs()                              # full catalogue
print_docs(ComponentKind.TRANSFORMER)     # one kind only

docs = generate_docs()                    # structured data for tooling
for kind, entries in docs.items():
    for d in entries:
        print(repr(d))   # <transformer WordCountTransformer  #nlp #stats #text>
```

---

## Remote Prefect server

The server and this ETL repo are independent. The server only needs to be running and
reachable — this repo has no deployment dependency on it.

```
infra-repo/    server deployment, docker-compose, bootstrap scripts
etl-repo/      this repo — flows, components, configs
```

The only contract between them is `PREFECT_API_URL` and `PREFECT_API_AUTH_STRING`.
Set those two values and any flow in this repo submits to the remote server automatically.
