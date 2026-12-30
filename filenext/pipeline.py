"""Orchestrates extraction, streaming download, and FileNext delivery."""
from __future__ import annotations

import re
import uuid
from io import BytesIO

from PIL import Image, ImageOps
import logging
from dataclasses import replace
from pathlib import Path
from typing import Awaitable, Callable

import httpx

from filenext.extractors import build_registry
from filenext.uploaders import FileNextUploader, UploadResult
from filenext.downloader import download_to_file
from filenext.duplicate_store import DuplicateStore, canonicalize_source_url, sha256_file

log = logging.getLogger(__name__)

THUMBNAIL_MAX_BYTES = 9 * 1024 * 1024
TELEGRAM_THUMBNAIL_MAX_SIDE = 2560


def safe_filename(title: str) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', " ", title).strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:150] or "video"
    if not Path(cleaned).suffix:
        cleaned += ".mp4"
    return cleaned


class MediaPipeline:
    def __init__(self, api_key: str, *, temp_dir: str = "storage/tmp", workers: int = 4, delete_after_upload: bool = True, database_url: str | None = None):
        self.registry = build_registry()
        self.uploader = FileNextUploader(api_key, workers=workers)
        self.temp_dir = Path(temp_dir)
        self.delete_after_upload = delete_after_upload
        self.duplicates = DuplicateStore(database_url)

    async def start(self) -> None:
        if await self.duplicates.connect():
            log.info("Neon duplicate registry connected and schema is ready.")
        else:
            log.info("DATABASE_URL is not configured; persistent duplicate detection is disabled.")

    async def close(self) -> None:
        await self.duplicates.close()

    async def _fetch_thumbnail(self, url: str | None) -> bytes | None:
        if not url:
            return None
        try:
            async with httpx.AsyncClient(
                follow_redirects=True,
                timeout=httpx.Timeout(12, connect=5),
                headers={"User-Agent": "Mozilla/5.0 FileNextBot/1.0"},
            ) as client:
                async with client.stream("GET", url) as response:
                    response.raise_for_status()
                    content_type = response.headers.get("content-type", "").split(";", 1)[0].lower()
                    if not content_type.startswith("image/"):
                        return None
                    data = bytearray()
                    async for block in response.aiter_bytes():
                        if len(data) + len(block) > THUMBNAIL_MAX_BYTES:
                            return None
                        data.extend(block)
                    if not data:
                        return None

                    # Validate the image and retain its native resolution whenever
                    # possible. Telegram will generate its own display sizes.
                    with Image.open(BytesIO(data)) as source:
                        source.load()
                        image = ImageOps.exif_transpose(source)
                        if image.width < 320 or image.height < 180:
                            log.warning("Skipping low-resolution thumbnail (%sx%s)", image.width, image.height)
                            return None

                        image_format = (source.format or "").upper()
                        if image_format in {"JPEG", "PNG"} and len(data) <= THUMBNAIL_MAX_BYTES:
                            return bytes(data)

                        # Telegram photo posts work most reliably with JPEG/PNG.
                        # Convert WebP/AVIF and other formats at high quality.
                        image = image.convert("RGB")
                        if max(image.size) > TELEGRAM_THUMBNAIL_MAX_SIDE:
                            image.thumbnail((TELEGRAM_THUMBNAIL_MAX_SIDE, TELEGRAM_THUMBNAIL_MAX_SIDE), Image.Resampling.LANCZOS)
                        output = BytesIO()
                        image.save(output, format="JPEG", quality=94, subsampling=0, optimize=True)
                        return output.getvalue() if output.tell() <= THUMBNAIL_MAX_BYTES else None
        except (httpx.HTTPError, ValueError, OSError):
            log.warning("Could not validate or prepare source thumbnail", exc_info=True)
            return None

    async def _process(self, url: str, *, with_thumbnail: bool, progress_callback: Callable[[dict], Awaitable[None]] | None = None, telegram_upload_callback=None):
        canonical_url = canonicalize_source_url(url)
        if self.duplicates.configured:
            known_source = await self.duplicates.find_by_source(canonical_url)
            if known_source:
                log.info("Duplicate source skipped before download: %s", canonical_url)
                return replace(known_source.result, duplicate=True), None

        media = await self.registry.extract(url)
        if progress_callback:
            await progress_callback({"phase":"download", "filename":safe_filename(media.title), "media_title":media.title, "duration":media.duration, "source_page":media.source_page})
        self.temp_dir.mkdir(parents=True, exist_ok=True)
        filename = safe_filename(media.title)
        path = self.temp_dir / f"{uuid.uuid4().hex}_{filename}"
        await download_to_file(media, path, progress_callback=progress_callback)

        if self.duplicates.configured:
            sha256 = await __import__("asyncio").to_thread(sha256_file, path)
            known_content = await self.duplicates.find_by_hash(sha256)
            if known_content:
                await self.duplicates.link_source(
                    canonical_url, media.source_page, media.title, known_content.media_id,
                )
                if self.delete_after_upload:
                    path.unlink(missing_ok=True)
                thumbnail = await self._fetch_thumbnail(media.thumbnail_url) if with_thumbnail else None
                log.info("Exact-content duplicate skipped after SHA-256 match: %s", media.title)
                return replace(known_content.result, duplicate=True), thumbnail

        result = await self.uploader.upload(path, name=filename, progress_callback=progress_callback)
        thumbnail = await self._fetch_thumbnail(media.thumbnail_url) if with_thumbnail else None
        if telegram_upload_callback:
            try:
                await telegram_upload_callback(path, media, result, thumbnail)
            except Exception:
                # FileNext already confirmed the upload. Telegram delivery is
                # best-effort, so the FileNext result remains successful and
                # cleanup can proceed normally.
                log.exception("Telegram video delivery failed: %s", path)
        if self.duplicates.configured:
            try:
                await self.duplicates.save_uploaded(
                    canonical_url, media.source_page, media.title, sha256, result,
                )
            except Exception:
                log.exception("Upload succeeded but duplicate record could not be saved to Neon.")

        # Delete only after FileNext confirms success; retain failed uploads for recovery.
        if self.delete_after_upload:
            path.unlink(missing_ok=True)

        return result, thumbnail

    async def iter_collection_pages(self, url: str):
        extractor = self.registry.resolve(url)
        iterator = getattr(extractor, "iter_collection_pages", None)
        if not iterator:
            raise ValueError("This website does not support category or profile collections.")
        async for page_number, video_urls in iterator(url):
            yield page_number, video_urls

    async def process(self, url: str, *, progress_callback=None, telegram_upload_callback=None) -> UploadResult:
        result, _ = await self._process(url, with_thumbnail=False, progress_callback=progress_callback, telegram_upload_callback=telegram_upload_callback)
        return result

    async def process_with_thumbnail(self, url: str, *, progress_callback=None, telegram_upload_callback=None) -> tuple[UploadResult, bytes | None]:
        """Process media and return an optional bounded image for Telegram preview."""
        return await self._process(url, with_thumbnail=True, progress_callback=progress_callback, telegram_upload_callback=telegram_upload_callback)
