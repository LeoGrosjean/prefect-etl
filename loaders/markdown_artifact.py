import json
from typing import ClassVar, Literal, Any

from base.base_component import BaseLoader, BaseLoaderConfig
from base.registry import register


@register
class MarkdownArtifactLoader(BaseLoader):
    """Saves the result as a Prefect markdown artifact — readable via Prefect UI and API."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"prefect", "artifact", "local"})

    class Config(BaseLoaderConfig):
        type:        Literal["MarkdownArtifactLoader"] = "MarkdownArtifactLoader"
        artifact_key: str = "result"
        description:  str = ""

        def build(self) -> "MarkdownArtifactLoader":
            return MarkdownArtifactLoader(self)

    def run(self, data: Any) -> None:
        from prefect.artifacts import create_markdown_artifact
        content = data if isinstance(data, str) else f"```json\n{json.dumps(data, indent=2)}\n```"
        create_markdown_artifact(
            key=self.config.artifact_key,
            markdown=content,
            description=self.config.description or self.config.artifact_key,
        )

    def validate_input(self, data: Any = None) -> None:
        if data is None:
            raise ValueError("MarkdownArtifactLoader: received None.")