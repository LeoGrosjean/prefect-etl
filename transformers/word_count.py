from __future__ import annotations

from collections import Counter
from typing import Any, ClassVar, Literal

from base.base_component import BaseTransformer, BaseTransformerConfig
from base.registry import register


@register
class WordCountTransformer(BaseTransformer):
    """Counts word frequencies in the input text and returns a sorted dict."""

    component_tags: ClassVar[frozenset[str]] = frozenset({"text", "nlp", "stats"})

    class Config(BaseTransformerConfig):
        type: Literal["WordCountTransformer"] = "WordCountTransformer"
        top_n: int = 10          # how many top words to keep
        lowercase: bool = True   # normalise case before counting

        def build(self) -> "WordCountTransformer":
            return WordCountTransformer(self)

    def run(self, data: str) -> dict:
        text = data.lower() if self.config.lowercase else data
        words = [w.strip(".,!?;:\"'()[]") for w in text.split()]
        words = [w for w in words if w]
        counts = Counter(words).most_common(self.config.top_n)
        return {
            "top_words": dict(counts),
            "total_words": len(words),
            "unique_words": len(set(words)),
        }

    def validate_input(self, data: Any = None) -> None:
        if not isinstance(data, str) or not data.strip():
            raise ValueError("WordCountTransformer expects a non-empty string.")
