"""
Component registry.

Public API
──────────
    @register               class decorator — registers a component
    autodiscover(...)       import packages so @register decorators fire
    all_of_kind(kind)       all registered classes for a kind
    prefect_tags_for(cfg)   full Prefect tag set derived from a config object
    generate_docs()         structured catalogue as ComponentDoc objects
    print_docs()            human-readable catalogue to stdout

Nothing here has side-effects at import time.
"""

from __future__ import annotations

import importlib
import pkgutil
from typing import Mapping

from base.base_component import (
    BaseETLComponent,
    BaseExtractor,
    BaseTransformer,
    BaseLoader,
    ComponentDoc,
    ComponentKind,
)

# ── Registry ──────────────────────────────────────────────────────────────────

_REGISTRY: dict[ComponentKind, dict[str, type[BaseETLComponent]]] = {
    ComponentKind.EXTRACTOR:   {},
    ComponentKind.TRANSFORMER: {},
    ComponentKind.LOADER:      {},
}

_DISCOVERED: set[str] = set()   # guards against double-autodiscover


# ── Registration ──────────────────────────────────────────────────────────────

def register(cls: type[BaseETLComponent]) -> type[BaseETLComponent]:
    """
    Class decorator — infers ComponentKind from the MRO, no string needed.

        @register
        class WordCountTransformer(BaseTransformer):
            component_tags = frozenset({"text", "stats"})
            class Config(BaseTransformerConfig):
                type: Literal["WordCountTransformer"] = "WordCountTransformer"
            def run(self, data): ...

    Raises TypeError  — class doesn't inherit a role ABC.
    Raises ValueError — duplicate class name within the same kind.
    """
    if issubclass(cls, BaseExtractor):
        kind = ComponentKind.EXTRACTOR
    elif issubclass(cls, BaseTransformer):
        kind = ComponentKind.TRANSFORMER
    elif issubclass(cls, BaseLoader):
        kind = ComponentKind.LOADER
    else:
        raise TypeError(
            f"{cls.__name__} must inherit from BaseExtractor, BaseTransformer, "
            "or BaseLoader to be registered."
        )

    name = cls.__name__
    if name in _REGISTRY[kind]:
        raise ValueError(f"Duplicate: '{name}' is already registered as {kind.value}.")

    _REGISTRY[kind][name] = cls
    return cls


def autodiscover(*package_paths: str) -> None:
    """
    Import all modules in the given packages so their @register decorators fire.

    Safe to call multiple times — already-discovered packages are skipped.

        autodiscover("extractors", "transformers", "loaders")
    """
    for package in package_paths:
        if package in _DISCOVERED:
            continue
        _DISCOVERED.add(package)
        mod = importlib.import_module(package)
        pkg_path = getattr(mod, "__path__", None)
        if pkg_path:
            for _, module_name, _ in pkgutil.walk_packages(
                pkg_path, prefix=f"{package}."
            ):
                importlib.import_module(module_name)


# ── Read API ──────────────────────────────────────────────────────────────────

def all_of_kind(kind: ComponentKind) -> Mapping[str, type[BaseETLComponent]]:
    """Return a read-only view of all registered classes for a given kind."""
    return _REGISTRY[kind]


def prefect_tags_for(cfg) -> frozenset[str]:
    """
    Prefect task tag set for a component config:
        component_tags  ∪  {kind}

    The class name is already the task `name=` in the Prefect UI — no need
    to also put it in tags. Tags are for filtering by capability or role:
        "transformer", "llm", "text", "stats" — not "WordCountTransformer".

    Example:
        prefect_tags_for(word_count_cfg)
        → frozenset({"transformer", "text", "nlp", "stats"})
    """
    kind = _kind_for_config(cfg)
    cls  = _REGISTRY[kind].get(cfg.type)
    if cls is None:
        raise KeyError(f"No {kind.value} named '{cfg.type}' in registry.")
    return cls.component_tags | frozenset({cls.component_type.value})


def _kind_for_config(cfg) -> ComponentKind:
    """Infer ComponentKind from the config's base class."""
    from base.base_component import BaseExtractorConfig, BaseTransformerConfig, BaseLoaderConfig
    if isinstance(cfg, BaseExtractorConfig):
        return ComponentKind.EXTRACTOR
    if isinstance(cfg, BaseTransformerConfig):
        return ComponentKind.TRANSFORMER
    if isinstance(cfg, BaseLoaderConfig):
        return ComponentKind.LOADER
    raise TypeError(f"Cannot determine kind for config type {type(cfg).__name__}")


# ── Doc generation ────────────────────────────────────────────────────────────

def generate_docs(
    kind: ComponentKind | None = None,
) -> dict[ComponentKind, list[ComponentDoc]]:
    """
    Structured docs for all registered components — no instantiation.

        docs = generate_docs()
        for kind, entries in docs.items():
            for d in entries:
                print(d.render())
    """
    kinds = [kind] if kind else list(ComponentKind)
    return {k: [cls.doc() for cls in _REGISTRY[k].values()] for k in kinds}


def print_docs(kind: ComponentKind | None = None) -> None:
    """Print a human-readable component catalogue to stdout."""
    for k, entries in generate_docs(kind).items():
        print(f"\n{'═' * 52}")
        print(f"  {k.value.upper()}S  ({len(entries)} registered)")
        print(f"{'═' * 52}")
        for entry in entries:
            print(entry.render())
