"""Orchestrates extraction, streaming download, and FileNext delivery."""
from __future__ import annotations
import asyncio
import re
import tempfile
from pathlib import Path
from filenext.extractors import build_registry
from filenext.uploaders import FileNextUploader, UploadResult
from filenext.downloader import download_to_file

def safe_filename(title: str) -> str:
    cleaned = re.sub(r"[\\/:*?\"<>|\x00-\x1f]+", " ", title).strip(" .")
    cleaned = re.sub(r"\s+", " ", cleaned)[:150] or "video"
    if not Path(cleaned).suffix: cleaned += ".mp4"
    return cleaned

class MediaPipeline:
    def __init__(self, api_key: str, *, temp_dir: str = "storage/tmp", workers: int = 4):
        self.registry = build_registry()
        self.uploader = FileNextUploader(api_key, workers=workers)
        self.temp_dir = Path(temp_dir)

    async def process(self, url: str) -> UploadResult:
        media = await self.registry.extract(url)
        self.temp_dir.mkdir(parents=True, exist_ok=True)
        filename = safe_filename(media.title)
        path = self.temp_dir / f"{next(tempfile._get_candidate_names())}_{filename}"
        try:
            await download_to_file(media, path)
            return await self.uploader.upload(path, name=filename)
        finally:
            path.unlink(missing_ok=True)
