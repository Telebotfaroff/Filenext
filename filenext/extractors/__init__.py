"""Built-in adapters and default registry."""
from filenext.extractors.base import ExtractorRegistry
from filenext.extractors.veporn import VePornExtractor
from filenext.extractors.direct import DirectMediaExtractor

def build_registry() -> ExtractorRegistry:
    registry = ExtractorRegistry()
    registry.register(VePornExtractor())
    registry.register(DirectMediaExtractor())
    return registry

__all__ = ["build_registry", "ExtractorRegistry", "VePornExtractor"]
