from __future__ import annotations

from pathlib import Path
from typing import ClassVar, Literal

from pydantic import model_validator

from base.base_component import BaseExtractor, BaseExtractorConfig
from base.registry import register


@register
class TextFileExtractor(BaseExtractor):
    """Reads a plain-text file from disk and returns its content as a string."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"file", "text", "local"})

    class Config(BaseExtractorConfig):
        type: Literal["TextFileExtractor"] = "TextFileExtractor"
        path: str

        @model_validator(mode="after")
        def _file_exists(self) -> "TextFileExtractor.Config":
            if not Path(self.path).is_file():
                raise ValueError(f"TextFileExtractor: file not found: '{self.path}'")
            return self

        def build(self) -> "TextFileExtractor":
            return TextFileExtractor(self)

    def run(self, data=None) -> str:
        return Path(self.config.path).read_text(encoding="utf-8")
