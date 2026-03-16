import pytest
from base.registry import autodiscover


@pytest.fixture(scope="session", autouse=True)
def discover_components():
    autodiscover("extractors", "transformers", "loaders")
