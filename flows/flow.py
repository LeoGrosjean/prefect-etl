"""
Generic ETL flow — works for any pipeline YAML.

Run:
    python flow.py configs/word_count.yaml
    python flow.py configs/aws_pipeline.yaml
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from prefect import flow

from base.registry import autodiscover
from base.config_models import get_pipeline_config_class
from flows.tasks.tasks import preflight_all, make_extract_task, make_transform_task, make_load_task


# PipelineConfig is built dynamically after autodiscover(), so we type it
# as Any here. The actual validation happens inside run() before this is called.

@flow(name="etl_pipeline")
def etl_flow(config: Any) -> Any:
    """Generic ETL flow: extract → transform(s) → load."""
    extra = config.extra_prefect_tags
    data  = make_extract_task(config.extractor, extra)()

    for transformer_cfg in config.transformers:
        data = make_transform_task(transformer_cfg, extra)(data)

    make_load_task(config.loader, extra)(data)
    return data


def run(yaml_path: str | Path) -> Any:
    """
    Full startup sequence:
      1. autodiscover   — imports component packages, fires @register decorators
      2. PipelineConfig — Pydantic field validation (free, always)
      3. preflight_all  — connectivity checks (explicit, before flow submission)
      4. etl_flow       — Prefect schedules and executes tasks
    """
    autodiscover("extractors", "transformers", "loaders")
    PipelineConfig = get_pipeline_config_class()

    config = PipelineConfig(**yaml.safe_load(Path(yaml_path).read_text()))  # Tier 1
    preflight_all(config)                                                    # Tier 2
    return etl_flow(
        config,                                 # visible in Prefect UI
    )


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: uv run -m flows.flow <path/to/config.yaml>")
        sys.exit(1)
    run(sys.argv[1])
