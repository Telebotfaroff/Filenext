"""Generic direct-media adapter. Site pages should use dedicated adapters."""
from urllib.parse import urlparse
from filenext.extractors.base import BaseExtractor, ExtractionError
from filenext.models import ExtractedMedia

class DirectMediaExtractor(BaseExtractor):
    hosts = ("*",)

    def matches(self, url: str) -> bool:
        parsed = urlparse(url)
        return parsed.scheme in {"http", "https"} and parsed.path.lower().endswith((".mp4", ".m4v", ".webm", ".mov"))

    async def extract(self, url: str) -> ExtractedMedia:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ExtractionError("A valid HTTP(S) URL is required.")
        name = parsed.path.rsplit("/", 1)[-1] or "video"
        return ExtractedMedia(name.rsplit(".", 1)[0].replace("-", " ").replace("_", " ").title(), url, url, is_direct=True)
