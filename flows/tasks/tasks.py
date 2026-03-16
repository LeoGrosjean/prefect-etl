"""
Shared Prefect task factories and preflight helper.

All flows import from here — task logic is defined once.
"""

from __future__ import annotations

from typing import Any

from prefect import task, get_run_logger

from base.base_component import BaseExtractorConfig, BaseTransformerConfig, BaseLoaderConfig
from base.registry import prefect_tags_for


# ── Pre-flight ────────────────────────────────────────────────────────────────

def preflight_all(config: Any) -> None:
    """
    Run preflight() on every component config in the pipeline.
    Call after Pydantic validation, before flow submission.

    preflight() is a no-op by default — components override it when they
    need a connectivity check (s3.head_object, dynamodb.describe_table, etc.).
    A failing preflight raises ValueError immediately, before any Prefect
    task is scheduled or any worker is allocated.
    """
    for cfg in [config.extractor, *config.transformers, config.loader]:
        cfg.preflight()


# ── Task factories ────────────────────────────────────────────────────────────
# Each task receives a Config (Pydantic model — serialisable, safe for remote
# workers) and calls .build() inside the task body so the boto3 client is
# created on the worker, never serialised across the task boundary.

def make_extract_task(cfg: BaseExtractorConfig, extra_tags: list[str] | None = None):
    tags = sorted(prefect_tags_for(cfg) | frozenset(extra_tags or []))

    @task(name=cfg.type, tags=tags)
    def _extract() -> Any:
        logger = get_run_logger()
        logger.info(f"Extracting  →  {cfg.type}")
        component = cfg.build()
        component.validate_input()
        return component.run()

    return _extract


def make_transform_task(cfg: BaseTransformerConfig, extra_tags: list[str] | None = None):
    tags = sorted(prefect_tags_for(cfg) | frozenset(extra_tags or []))

    @task(name=cfg.type, tags=tags)
    def _transform(data: Any) -> Any:
        logger = get_run_logger()
        logger.info(f"Transforming  →  {cfg.type}")
        component = cfg.build()
        component.validate_input(data)
        return component.run(data)

    return _transform


def make_load_task(cfg: BaseLoaderConfig, extra_tags: list[str] | None = None):
    tags = sorted(prefect_tags_for(cfg) | frozenset(extra_tags or []))

    @task(name=cfg.type, tags=tags)
    def _load(data: Any) -> None:
        logger = get_run_logger()
        logger.info(f"Loading  →  {cfg.type}")
        component = cfg.build()
        component.validate_input(data)
        component.run(data)

    return _load
