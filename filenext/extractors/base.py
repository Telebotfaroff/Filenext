"""Contracts and registry for pluggable website extractors."""
from __future__ import annotations
from abc import ABC, abstractmethod
from urllib.parse import urlparse
from filenext.models import ExtractedMedia

class ExtractionError(Exception):
    pass

class BaseExtractor(ABC):
    hosts: tuple[str, ...] = ()

    @abstractmethod
    async def extract(self, url: str) -> ExtractedMedia:
        raise NotImplementedError

    def matches(self, url: str) -> bool:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
        return any(host == item or host.endswith("." + item) for item in self.hosts)

class ExtractorRegistry:
    def __init__(self):
        self._extractors: list[BaseExtractor] = []

    def register(self, extractor: BaseExtractor) -> None:
        if extractor not in self._extractors:
            self._extractors.append(extractor)

    def resolve(self, url: str) -> BaseExtractor:
        for extractor in self._extractors:
            if extractor.matches(url):
                return extractor
        raise ExtractionError("No website adapter supports this URL yet. Add an adapter under filenext/extractors/.")

    async def extract(self, url: str) -> ExtractedMedia:
        return await self.resolve(url).extract(url)
