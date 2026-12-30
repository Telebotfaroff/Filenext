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

    async def _process(self, url: str, *, with_thumbnail: bool, progress_callback=None,
                       telegram_upload_callback=None, destination: str = "filenext", telegram_chat_id: int | None = None):
        if destination not in {"filenext", "telegram", "both"}:
            raise ValueError("Invalid upload destination")
        want_fn = destination in {"filenext", "both"}
        want_tg = destination in {"telegram", "both"}
        if want_tg and (telegram_upload_callback is None or telegram_chat_id is None):
            raise RuntimeError("Telegram uploader is not available.")
        canonical_url = canonicalize_source_url(url)
        use_db = self.duplicates.configured
        known_fn = await self.duplicates.find_by_source(canonical_url) if use_db and want_fn else None
        known_tg = await self.duplicates.find_telegram_delivery(telegram_chat_id, canonical_url) if use_db and want_tg else None
        if (not want_fn or known_fn) and (not want_tg or known_tg):
            result = known_fn.result if known_fn else UploadResult("", "", known_tg["title"], known_tg["size_bytes"])
            return replace(result, duplicate=True), None

        media = await self.registry.extract(url)
        filename = safe_filename(media.title)
        if progress_callback:
            await progress_callback({"phase": "download", "filename": filename, "media_title": media.title,
                                     "duration": getattr(media, "duration", None), "source_page": getattr(media, "source_page", url)})
        self.temp_dir.mkdir(parents=True, exist_ok=True)
        path = self.temp_dir / f"{uuid.uuid4().hex}_{filename}"
        await download_to_file(media, path, progress_callback=progress_callback)
        size = path.stat().st_size
        sha256 = await __import__("asyncio").to_thread(sha256_file, path) if use_db else None
        if use_db and want_fn and not known_fn:
            known_fn = await self.duplicates.find_by_hash(sha256)
            if known_fn:
                await self.duplicates.link_source(canonical_url, media.source_page, media.title, known_fn.media_id)
        if use_db and want_tg and not known_tg:
            known_tg = await self.duplicates.find_telegram_delivery(telegram_chat_id, canonical_url, sha256)
            if known_tg:
                await self.duplicates.save_telegram_delivery(telegram_chat_id, canonical_url, sha256, media.title, size)

        uploaded = False
        result = known_fn.result if known_fn else UploadResult("", "", filename, size)
        if want_fn and not known_fn:
            result = await self.uploader.upload(path, name=filename, progress_callback=progress_callback)
            uploaded = True
            if use_db:
                try:
                    await self.duplicates.save_uploaded(canonical_url, media.source_page, media.title, sha256, result)
                except Exception:
                    log.exception("FileNext upload succeeded but duplicate record could not be saved.")
        thumbnail = await self._fetch_thumbnail(media.thumbnail_url) if with_thumbnail else None
        if want_tg and not known_tg:
            # Do not silently mark a failed Telegram delivery as complete.
            await telegram_upload_callback(path, media, result, thumbnail)
            uploaded = True
            if use_db:
                try:
                    await self.duplicates.save_telegram_delivery(telegram_chat_id, canonical_url, sha256, media.title, size)
                except Exception:
                    log.exception("Telegram upload succeeded but duplicate record could not be saved.")
        if self.delete_after_upload:
            path.unlink(missing_ok=True)
        return replace(result, duplicate=not uploaded), thumbnail

    async def iter_collection_pages(self, url: str):
        extractor = self.registry.resolve(url)
        iterator = getattr(extractor, "iter_collection_pages", None)
        if not iterator:
            raise ValueError("This website does not support category or profile collections.")
        async for page_number, video_urls in iterator(url):
            yield page_number, video_urls

    async def process(self, url: str, *, progress_callback=None, telegram_upload_callback=None, destination="filenext", telegram_chat_id=None) -> UploadResult:
        result, _ = await self._process(url, with_thumbnail=False, progress_callback=progress_callback, telegram_upload_callback=telegram_upload_callback, destination=destination, telegram_chat_id=telegram_chat_id)
        return result

    async def process_with_thumbnail(self, url: str, *, progress_callback=None, telegram_upload_callback=None, destination="filenext", telegram_chat_id=None) -> tuple[UploadResult, bytes | None]:
        """Process media and return an optional bounded image for Telegram preview."""
        return await self._process(url, with_thumbnail=True, progress_callback=progress_callback, telegram_upload_callback=telegram_upload_callback, destination=destination, telegram_chat_id=telegram_chat_id)
