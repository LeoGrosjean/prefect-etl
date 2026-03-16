"""
Pipeline config — validates construction params only.

Execution topology (sequential, parallel, fan-out) is defined in
your Prefect flow, not here. This config only answers the question:
"which component, with which params?"

YAML shape
──────────
pipeline_name: my_pipeline

extractor:
  type: ReadmeExtractor
  path: README.md

transformers:
  - type: LLMSummaryTransformer
    model: gpt-4o-mini
  - type: LabelExtractorTransformer

loader:
  type: DynamoDBLoader
  table_name: my-table
  region: eu-west-1

extra_prefect_tags: [my_pipeline, nightly]
"""

from __future__ import annotations

from typing import Annotated, Union

from pydantic import BaseModel, Field

from base.base_component import BaseExtractorConfig, BaseLoaderConfig, BaseTransformerConfig
from base.registry import all_of_kind, ComponentKind


def _discriminated_union(kind: ComponentKind, base: type) -> type:
    configs = [
        cls.Config                              # type: ignore[attr-defined]
        for cls in all_of_kind(kind).values()
        if hasattr(cls, "Config") and issubclass(cls.Config, base)
    ]
    if not configs:
        raise RuntimeError(
            f"No configs found for '{kind.value}'. "
            "Call registry.autodiscover() before get_pipeline_config_class().\n"
            "    from registry import autodiscover\n"
            "    autodiscover('extractors', 'transformers', 'loaders')"
        )
    return Annotated[Union[tuple(configs)], Field(discriminator="type")]  # type: ignore[arg-type]


def get_pipeline_config_class() -> type[BaseModel]:
    """
    Return PipelineConfig built from the current registry state.
    Call after autodiscover().
    """
    ExtractorConfig   = _discriminated_union(ComponentKind.EXTRACTOR,   BaseExtractorConfig)
    TransformerConfig = _discriminated_union(ComponentKind.TRANSFORMER,  BaseTransformerConfig)
    LoaderConfig      = _discriminated_union(ComponentKind.LOADER,       BaseLoaderConfig)

    class PipelineConfig(BaseModel):
        """Validated construction params for one ETL pipeline run."""
        model_config = {"extra": "forbid"}

        pipeline_name:      str
        extractor:          ExtractorConfig             # type: ignore[valid-type]
        loader:             LoaderConfig                # type: ignore[valid-type]
        transformers:       list[TransformerConfig] = []  # type: ignore[valid-type]
        extra_prefect_tags: list[str] = []

    return PipelineConfig
