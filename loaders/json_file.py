from __future__ import annotations

import json
from pathlib import Path
from typing import Any, ClassVar, Literal

from base.base_component import BaseLoader, BaseLoaderConfig
from base.registry import register


@register
class JsonFileLoader(BaseLoader):
    """Writes the pipeline result to a JSON file."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"file", "json", "local"})

    class Config(BaseLoaderConfig):
        type: Literal["JsonFileLoader"] = "JsonFileLoader"
        output_path: str = "output.json"
        indent: int = 2

        def build(self) -> "JsonFileLoader":
            return JsonFileLoader(self)

    def run(self, data: Any) -> None:
        out = Path(self.config.output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(
            json.dumps(data, indent=self.config.indent, ensure_ascii=False, default=str),
            encoding="utf-8",
        )

    def validate_input(self, data: Any = None) -> None:
        if data is None:
            raise ValueError("JsonFileLoader: received None — nothing to write.")
