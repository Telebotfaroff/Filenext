"""Disk-streaming downloader; memory use does not scale with media size."""
from __future__ import annotations
import os
from pathlib import Path
import httpx
from filenext.models import ExtractedMedia

class DownloadError(Exception): pass

async def download_to_file(media: ExtractedMedia, destination: Path, *, chunk_bytes: int = 1024 * 1024) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": "Mozilla/5.0 FileNextBot/1.0", "Referer": media.source_page}
    total = 0
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(60, connect=15)) as client:
            async with client.stream("GET", media.download_url, headers=headers) as response:
                response.raise_for_status()
                with destination.open("wb") as output:
                    async for block in response.aiter_bytes(chunk_size=chunk_bytes):
                        if block:
                            output.write(block); total += len(block)
        if total == 0: raise DownloadError("The source returned an empty file.")
        return total
    except Exception:
        try: destination.unlink(missing_ok=True)
        except OSError: pass
        raise
