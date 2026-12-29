"""VePorn video-page and direct-MP4 extractor.

The page extractor reads schema.org VideoObject JSON-LD. Direct CDN MP4 URLs
are returned as-is, so they can be handed to a streaming downloader without
fetching the page or requiring browser cookies.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx


DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


class VePornExtractionError(Exception):
    """Raised when a VePorn page cannot be converted to a media URL."""


@dataclass(frozen=True, slots=True)
class ExtractedMedia:
    title: str
    download_url: str
    source_page: str
    duration: str | None = None
    thumbnail_url: str | None = None
    is_direct: bool = False


def _is_veporn_host(host: str) -> bool:
    host = host.lower().rstrip(".")
    return host == "veporn.com" or host.endswith(".veporn.com")


def _is_direct_mp4(url: str) -> bool:
    parsed = urlparse(url)
    return parsed.scheme in {"http", "https"} and parsed.path.lower().endswith(".mp4")


def _iter_video_objects(value: Any):
    """Yield VideoObject dictionaries from JSON-LD objects and @graph arrays."""
    if isinstance(value, list):
        for item in value:
            yield from _iter_video_objects(item)
    elif isinstance(value, dict):
        types = value.get("@type", [])
        if isinstance(types, str):
            types = [types]
        if "VideoObject" in types:
            yield value
        graph = value.get("@graph")
        if graph is not None:
            yield from _iter_video_objects(graph)


def _find_video_object(soup_html: str) -> dict[str, Any] | None:
    # Keep the parser dependency-free; HTMLParser is sufficient for script tags.
    from html.parser import HTMLParser

    class JsonLdParser(HTMLParser):
        def __init__(self):
            super().__init__()
            self.in_jsonld = False
            self.parts: list[str] = []
            self.documents: list[str] = []

        def handle_starttag(self, tag, attrs):
            if tag.lower() == "script":
                attrs = dict(attrs)
                if "ld+json" in attrs.get("type", "").lower():
                    self.in_jsonld = True
                    self.parts = []

        def handle_data(self, data):
            if self.in_jsonld:
                self.parts.append(data)

        def handle_endtag(self, tag):
            if tag.lower() == "script" and self.in_jsonld:
                self.documents.append("".join(self.parts))
                self.in_jsonld = False
                self.parts = []

    parser = JsonLdParser()
    parser.feed(soup_html)
    for document in parser.documents:
        try:
            parsed = json.loads(document)
        except (json.JSONDecodeError, TypeError):
            continue
        for video in _iter_video_objects(parsed):
            if video.get("contentUrl"):
                return video
    return None


class VePornExtractor:
    """Extract VePorn page metadata and its independently usable media URL."""

    def __init__(
        self,
        *,
        timeout: float = 25.0,
        user_agent: str = DEFAULT_USER_AGENT,
        max_page_bytes: int = 2 * 1024 * 1024,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.timeout = timeout
        self.user_agent = user_agent
        self.max_page_bytes = max_page_bytes
        self.transport = transport

    async def extract(self, url: str, *, validate_media: bool = True) -> ExtractedMedia:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise VePornExtractionError("A valid HTTP(S) URL is required.")
        if not _is_veporn_host(parsed.hostname):
            raise VePornExtractionError("URL is not hosted on vePorn.com.")

        # Direct CDN links need no page request, cookies, or media probe.
        if _is_direct_mp4(url):
            return ExtractedMedia(
                title=self._title_from_url(parsed.path),
                download_url=url,
                source_page=url,
                is_direct=True,
            )

        headers = {"User-Agent": self.user_agent, "Accept": "text/html,application/xhtml+xml"}
        limits = httpx.Limits(max_connections=4, max_keepalive_connections=2)
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout, connect=8.0),
            limits=limits,
            follow_redirects=True,
            headers=headers,
            transport=self.transport,
        ) as client:
            try:
                async with client.stream("GET", url) as response:
                    response.raise_for_status()
                    content_type = response.headers.get("content-type", "").lower()
                    if content_type and "html" not in content_type and "xhtml" not in content_type:
                        raise VePornExtractionError(
                            f"Expected an HTML page, received content-type: {content_type}."
                        )

                    # Bound page memory independently of response Content-Length.
                    page = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(page) + len(chunk) > self.max_page_bytes:
                            raise VePornExtractionError(
                                f"VePorn page exceeds the {self.max_page_bytes}-byte size limit."
                            )
                        page.extend(chunk)
                    page_url = str(response.url)
                    encoding = response.encoding or "utf-8"
            except VePornExtractionError:
                raise
            except httpx.HTTPError as exc:
                raise VePornExtractionError(f"Could not fetch VePorn page: {exc}") from exc

            html = bytes(page).decode(encoding, errors="replace")
            video = _find_video_object(html)
            if not video:
                raise VePornExtractionError("No VideoObject with contentUrl was found on this page.")

            media_url = urljoin(page_url, str(video["contentUrl"]))
            media_parsed = urlparse(media_url)
            if media_parsed.scheme not in {"http", "https"}:
                raise VePornExtractionError("The extracted media URL is not HTTP(S).")

            if validate_media:
                await self._validate_media(client, media_url, referer=page_url)

            name = str(video.get("name") or self._title_from_url(parsed.path))
            thumbnail = video.get("thumbnailUrl")
            if isinstance(thumbnail, list):
                thumbnail = thumbnail[0] if thumbnail else None
            return ExtractedMedia(
                title=name,
                download_url=media_url,
                source_page=page_url,
                duration=video.get("duration"),
                thumbnail_url=urljoin(page_url, str(thumbnail)) if thumbnail else None,
                is_direct=False,
            )

    async def _validate_media(
        self, client: httpx.AsyncClient, media_url: str, *, referer: str
    ) -> None:
        headers = {"Range": "bytes=0-0", "Referer": referer}
        try:
            async with client.stream("GET", media_url, headers=headers) as response:
                if response.status_code not in {200, 206}:
                    raise VePornExtractionError(
                        f"Media URL validation failed with HTTP {response.status_code}."
                    )
                content_type = response.headers.get("content-type", "").lower()
                if "video/" not in content_type and not _is_direct_mp4(media_url):
                    raise VePornExtractionError(
                        f"Extracted URL does not look like video (content-type: {content_type or 'unknown'})."
                    )
                # Read at most one byte. Never buffer the complete media file.
                if not response.is_stream_consumed:
                    async for chunk in response.aiter_raw():
                        if chunk:
                            break
        except httpx.HTTPError as exc:
            raise VePornExtractionError(f"Could not validate media URL: {exc}") from exc

    @staticmethod
    def _title_from_url(path: str) -> str:
        slug = path.rstrip("/").split("/")[-1] or "VePorn video"
        return slug.replace("-", " ").strip().title()
