"""
ETL abstract base classes.

Hierarchy
─────────
BaseETLComponent              shared metadata, doc interface, tag helpers
    BaseExtractor             pipeline head  — produces data
    BaseTransformer           pipeline body  — transforms data → data
    BaseLoader                pipeline tail  — consumes data, returns None

How to write a new component (DS guide)
────────────────────────────────────────
1.  Pick the right base class.
2.  Declare component_tags (drives Prefect task tags + registry filtering).
3.  Write a Config inner class — only its own fields, strictly typed.
4.  Implement run() and validate_input() (optional pre-flight guard).
5.  Decorate with @register.

Example
───────
    from base_component import BaseTransformer, BaseTransformerConfig
    from registry import register
    from typing import ClassVar, Literal

    @register
    class UpperCaseTransformer(BaseTransformer):
        '''Converts input text to uppercase.'''

        component_tags: ClassVar[frozenset[str]] = frozenset({"text", "normalise"})

        class Config(BaseTransformerConfig):
            type: Literal["UpperCaseTransformer"] = "UpperCaseTransformer"
            # No extra params needed.

        def run(self, data: str) -> str:
            return data.upper()

That's it. The registry, Pydantic validation, Prefect wiring, and doc
generation are all automatic.
"""

from __future__ import annotations

import dataclasses
import enum
from abc import ABC, abstractmethod
from typing import Any, ClassVar, get_args

from pydantic import BaseModel


# ── Kind enum ─────────────────────────────────────────────────────────────────

class ComponentKind(str, enum.Enum):
    EXTRACTOR   = "extractor"
    TRANSFORMER = "transformer"
    LOADER      = "loader"


# ── Doc dataclass — the structured documentation interface ────────────────────

@dataclasses.dataclass(frozen=True)
class ComponentDoc:
    """
    Structured documentation for one registered component.
    Generated entirely from class-level declarations — never instantiates anything.

    Shell usage
    ───────────
        from registry import autodiscover, print_docs
        autodiscover("extractors", "transformers", "loaders")
        print_docs()                          # full catalogue
        print_docs(ComponentKind.TRANSFORMER) # one kind only
    """
    name:          str
    kind:          ComponentKind
    tags:          tuple[str, ...]
    description:   str                          # full class docstring
    config_fields: tuple[tuple[str, str, str], ...]
    # each entry: (field_name, type_str, default_str)
    # default_str is "required" when no default is set

    def render(self) -> str:
        """Human-readable card — designed to be read in a terminal or REPL."""
        w = 56
        tag_str = "  ".join(f"#{t}" for t in self.tags) or "(none)"

        if self.config_fields:
            col_w = max(len(name) for name, *_ in self.config_fields) + 2
            cfg_lines = [
                f"    {'field':<{col_w}}  {'type':<18}  default",
                f"    {'─'*col_w}  {'─'*18}  {'─'*12}",
            ]
            for fname, ftype, fdefault in self.config_fields:
                cfg_lines.append(f"    {fname:<{col_w}}  {ftype:<18}  {fdefault}")
            cfg_block = "\n".join(cfg_lines)
        else:
            cfg_block = "    (no config fields)"

        doc_lines = [f"│  {line}" for line in self.description.splitlines()] or ["│  (no description)"]

        return "\n".join([
            f"┌{'─' * w}",
            f"│  {self.kind.value.upper()}  ·  {self.name}",
            f"├{'─' * w}",
            *doc_lines,
            "│",
            f"│  tags    {tag_str}",
            "│",
            "│  config",
            cfg_block,
            f"└{'─' * w}",
        ])

    def __repr__(self) -> str:
        """Compact one-liner for REPL inspection."""
        tags = " ".join(f"#{t}" for t in self.tags)
        return f"<{self.kind.value} {self.name}  {tags}>"


# ── Base config classes (one per role) ────────────────────────────────────────
#
#   Rules for all three:
#   - extra = "forbid"    → no typos silently accepted in YAML
#   - type discriminator  → Pydantic routes the right subclass automatically
#   - build() enforced    → __init_subclass__ raises at class-definition time
#     if a concrete subclass forgets to implement it (Pydantic + ABC don't mix,
#     so we guard explicitly rather than relying on @abstractmethod)

class _BaseComponentConfig(BaseModel):
    """Shared plumbing for all config base classes. Not used directly."""
    model_config = {"extra": "forbid"}
    type: str  # overridden as Literal["ClassName"] in each concrete Config

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # Enforce build() only on concrete leaf configs — those that pin `type`
        # to a specific string via Literal["ClassName"]. Role-level ABCs
        # (BaseExtractorConfig etc.) declare `type: str` with no args, so
        # get_args() returns () and they are skipped correctly.
        type_hint = cls.__annotations__.get("type")
        is_concrete = bool(type_hint is not None and get_args(type_hint))
        if is_concrete and not callable(getattr(cls, "build", None)):
            raise TypeError(
                f"{cls.__name__} must implement build(self) -> <Component>."
            )


class BaseExtractorConfig(_BaseComponentConfig):
    """Base config for all extractors. Subclasses declare their own fields."""

    def build(self) -> "BaseExtractor":
        raise NotImplementedError  # concrete subclasses must override

    def preflight(self) -> None:
        """
        Optional connectivity / existence check run explicitly before the flow.
        Override to verify the source is reachable (e.g. s3.head_object).
        Raises ValueError if the check fails.
        Default: no-op.
        """


class BaseTransformerConfig(_BaseComponentConfig):
    """Base config for all transformers. Subclasses declare their own fields."""

    def build(self) -> "BaseTransformer":
        raise NotImplementedError

    def preflight(self) -> None:
        """
        Optional connectivity check run explicitly before the flow.
        Override to verify the model endpoint is reachable.
        Default: no-op.
        """


class BaseLoaderConfig(_BaseComponentConfig):
    """Base config for all loaders. Subclasses declare their own fields."""

    def build(self) -> "BaseLoader":
        raise NotImplementedError

    def preflight(self) -> None:
        """
        Optional connectivity / existence check run explicitly before the flow.
        Override to verify the sink is reachable (e.g. dynamodb.describe_table).
        Default: no-op.
        """


# ── Shared component root ─────────────────────────────────────────────────────

class BaseETLComponent(ABC):
    """
    Root ABC. Do not subclass directly — use BaseExtractor, BaseTransformer,
    or BaseLoader.
    """

    component_type: ClassVar[ComponentKind]         # set by each role ABC
    component_tags: ClassVar[frozenset[str]] = frozenset()

    # ── Optional pre-flight guard (overridable, not mandatory) ───────────────

    def validate_input(self, data: Any = None) -> None:
        """
        Override to raise ValueError early if data or component state is invalid.
        Called inside the Prefect task before run(), on the worker that executes it.
        For config-time validation use @model_validator on the Config class instead.
        """

    # ── Class-level doc generation (no instantiation needed) ─────────────────

    @classmethod
    def doc(cls) -> "ComponentDoc":
        """
        Return a structured ComponentDoc for shell exploration and tooling.
        Never instantiates the component — all data is class-level.
        """
        import inspect
        from pydantic.fields import PydanticUndefined

        config_cls = getattr(cls, "Config", None)
        config_fields: tuple[tuple[str, str, str], ...] = ()

        if config_cls is not None:
            rows = []
            for fname, field in config_cls.model_fields.items():
                if fname == "type":
                    continue
                # type string
                annotation = config_cls.__annotations__.get(fname, field.annotation)
                type_str = (
                    getattr(annotation, "__name__", None)
                    or str(annotation).replace("typing.", "")
                )
                # default string
                if field.default is not PydanticUndefined:
                    default_str = repr(field.default)
                elif field.default_factory is not None:  # type: ignore[misc]
                    default_str = f"{field.default_factory()}  (factory)"
                else:
                    default_str = "required"
                rows.append((fname, type_str, default_str))
            config_fields = tuple(rows)

        # Full docstring, dedented — not just the first line
        description = inspect.cleandoc(cls.__doc__ or "").strip()

        return ComponentDoc(
            name=cls.__name__,
            kind=cls.component_type,
            tags=tuple(sorted(cls.component_tags)),
            description=description,
            config_fields=config_fields,
        )

    # ── Tag helpers ──────────────────────────────────────────────────────────

    @classmethod
    def has_tag(cls, tag: str) -> bool:
        return tag in cls.component_tags

    @classmethod
    def has_all_tags(cls, *tags: str) -> bool:
        return frozenset(tags) <= cls.component_tags

    @classmethod
    def has_any_tag(cls, *tags: str) -> bool:
        return bool(frozenset(tags) & cls.component_tags)

    def __repr__(self) -> str:
        return (
            f"<{type(self).__name__} "
            f"kind={self.component_type.value} "
            f"tags={sorted(self.component_tags)}>"
        )


# ── Role ABCs ─────────────────────────────────────────────────────────────────

class BaseExtractor(BaseETLComponent):
    """
    Pipeline head — reads raw data from a source.

    Contract
    ────────
    - run(data=None) → Any    data param exists for interface consistency; ignore it
    - Never transform the data; only read and return it
    - State comes entirely from self.config (set by build())
    """
    component_type: ClassVar[ComponentKind] = ComponentKind.EXTRACTOR

    def __init__(self, config: BaseExtractorConfig) -> None:
        self.config = config

    @abstractmethod
    def run(self, data: Any = None) -> Any:
        """Extract and return raw data from the source."""


class BaseTransformer(BaseETLComponent):
    """
    Pipeline body — transforms data, no I/O side-effects.

    Contract
    ────────
    - run(data) → Any    receives previous step output, returns transformed result
    - No writes, no network calls; pure transformation only
    """
    component_type: ClassVar[ComponentKind] = ComponentKind.TRANSFORMER

    def __init__(self, config: BaseTransformerConfig) -> None:
        self.config = config

    @abstractmethod
    def run(self, data: Any) -> Any:
        """Transform *data* and return the result."""


class BaseLoader(BaseETLComponent):
    """
    Pipeline tail — writes to a sink, returns None.

    Contract
    ────────
    - run(data) → None    receives final payload, performs side-effect
    - Return value is ignored by the flow runner
    """
    component_type: ClassVar[ComponentKind] = ComponentKind.LOADER

    def __init__(self, config: BaseLoaderConfig) -> None:
        self.config = config

    @abstractmethod
    def run(self, data: Any) -> None:
        """Write *data* to the target sink."""
