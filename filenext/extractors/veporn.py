"""VePorn adapter. Uses schema.org VideoObject JSON-LD and bounded HTML reads."""
from __future__ import annotations
import json
from html.parser import HTMLParser
from urllib.parse import urljoin, urlparse
import httpx
from filenext.extractors.base import BaseExtractor, ExtractionError
from filenext.models import ExtractedMedia

class _JSONLD(HTMLParser):
    def __init__(self):
        super().__init__()
        self.active = False
        self.parts = []
        self.docs = []
    def handle_starttag(self, tag, attrs):
        if tag.lower() == "script" and "ld+json" in dict(attrs).get("type", "").lower():
            self.active, self.parts = True, []
    def handle_data(self, data):
        if self.active: self.parts.append(data)
    def handle_endtag(self, tag):
        if tag.lower() == "script" and self.active:
            self.docs.append("".join(self.parts)); self.active = False

def _videos(value):
    if isinstance(value, list):
        for item in value: yield from _videos(item)
    elif isinstance(value, dict):
        types = value.get("@type", [])
        if isinstance(types, str): types = [types]
        if "VideoObject" in types: yield value
        if "@graph" in value: yield from _videos(value["@graph"])

class VePornExtractor(BaseExtractor):
    hosts = ("veporn.com",)
    def __init__(self, timeout: float = 25, max_page_bytes: int = 2 * 1024 * 1024):
        self.timeout, self.max_page_bytes = timeout, max_page_bytes

    async def extract(self, url: str) -> ExtractedMedia:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or not self.matches(url):
            raise ExtractionError("URL is not a valid VePorn URL.")
        if parsed.path.lower().endswith(".mp4"):
            return ExtractedMedia(parsed.path.rsplit("/",1)[-1], url, url, is_direct=True)
        headers = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131 Safari/537.36"}
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=httpx.Timeout(self.timeout, connect=8)) as client:
            try:
                async with client.stream("GET", url) as response:
                    response.raise_for_status()
                    page = bytearray()
                    async for block in response.aiter_bytes():
                        if len(page) + len(block) > self.max_page_bytes:
                            raise ExtractionError("VePorn page exceeds the configured size limit.")
                        page.extend(block)
                    page_url = str(response.url)
            except httpx.HTTPError as exc:
                raise ExtractionError(f"Could not fetch VePorn page: {exc}") from exc
        parser = _JSONLD()
        parser.feed(bytes(page).decode("utf-8", errors="replace"))
        video = None
        for doc in parser.docs:
            try: data = json.loads(doc)
            except (ValueError, TypeError): continue
            video = next((v for v in _videos(data) if v.get("contentUrl")), None)
            if video: break
        if not video: raise ExtractionError("No VideoObject with contentUrl found.")
        media_url = urljoin(page_url, str(video["contentUrl"]))
        media = urlparse(media_url)
        if media.scheme not in {"http", "https"}: raise ExtractionError("Extracted media URL is not HTTP(S).")
        thumb = video.get("thumbnailUrl")
        if isinstance(thumb, list): thumb = thumb[0] if thumb else None
        return ExtractedMedia(str(video.get("name") or parsed.path.rsplit("/",1)[-1]), media_url, page_url,
                              video.get("duration"), urljoin(page_url, str(thumb)) if thumb else None, False)
