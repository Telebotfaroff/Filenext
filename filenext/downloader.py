"""Disk-streaming downloader with validation before any upload."""
from __future__ import annotations

import asyncio
import json
import math
import re
import time
from typing import Awaitable, Callable
from pathlib import Path

import httpx
from filenext.models import ExtractedMedia
from filenext.video_inspection import inspect_video, VideoInspectionError


class DownloadError(Exception):
    pass


def _positive_seconds(value) -> float:
    try:
        seconds = float(value)
        return seconds if math.isfinite(seconds) and seconds > 0 else 0
    except (TypeError, ValueError):
        return 0


def _source_duration(value) -> float:
    if not value:
        return 0
    raw = str(value).strip()
    match = re.fullmatch(r"P(?:(\d+(?:\.\d+)?)D)?(?:T(?:(\d+(?:\.\d+)?)H)?(?:(\d+(?:\.\d+)?)M)?(?:(\d+(?:\.\d+)?)S)?)?", raw, re.I)
    if match:
        return sum(float(part or 0) * factor for part, factor in zip(match.groups(), (86400, 3600, 60, 1)))
    if re.fullmatch(r"\d+(?::\d{1,2}){1,2}", raw):
        return sum(int(part) * 60 ** index for index, part in enumerate(reversed(raw.split(":"))))
    return _positive_seconds(raw)


async def validate_video_file(path: Path, expected_duration=None) -> None:
    """Require real video metadata; reject clearly incomplete clips without re-encoding."""
    try:
        process = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-select_streams", "v:0",
            "-read_intervals", "%+#1", "-show_entries", "packet=size:stream=codec_type,width,height,duration:format=duration",
            "-of", "json", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        try:
            metadata = await asyncio.wait_for(asyncio.to_thread(inspect_video, path), timeout=30)
        except VideoInspectionError as exc:
            raise DownloadError(str(exc)) from exc
        except asyncio.TimeoutError as exc:
            raise DownloadError("Video validation timed out.") from exc
        _validate_expected_duration(metadata["duration"], expected_duration)
        return
    try:
        output, _ = await asyncio.wait_for(process.communicate(), timeout=30)
    except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
        if process.returncode is None:
            process.kill()
        await process.communicate()
        if isinstance(exc, asyncio.CancelledError):
            raise
        raise DownloadError("Video validation timed out.") from exc
    if process.returncode:
        raise DownloadError("The downloaded file is not a playable video (possibly an error page or broken CDN response).")
    try:
        data = json.loads(output)
        stream = (data.get("streams") or [{}])[0]
        actual = _positive_seconds(stream.get("duration")) or _positive_seconds(data.get("format", {}).get("duration"))
        packet = (data.get("packets") or [{}])[0]
        valid = int(packet.get("size") or 0) > 0 and stream.get("codec_type") == "video" and int(stream.get("width") or 0) > 0 and int(stream.get("height") or 0) > 0 and actual > 0
    except (ValueError, TypeError, AttributeError):
        valid = False
        actual = 0
    if not valid:
        raise DownloadError("The downloaded file has no valid video stream or duration.")
    _validate_expected_duration(actual, expected_duration)


def _validate_expected_duration(actual: float, expected_duration) -> None:
    expected = _source_duration(expected_duration)
    # Allow inaccurate website metadata, but reject a short preview in place of a long video.
    if expected >= 60 and actual < expected * 0.5 and expected - actual > 30:
        raise DownloadError(f"The CDN returned only {actual:.1f}s of an expected {expected:.1f}s video.")


def _expected_length(response: httpx.Response) -> int:
    raw = response.headers.get("content-length", "0")
    try:
        length = int(raw or 0)
    except ValueError as exc:
        raise DownloadError("The CDN returned an invalid Content-Length.") from exc
    if length < 0:
        raise DownloadError("The CDN returned an invalid size.")
    if response.status_code == 206:
        match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("content-range", ""), re.I)
        if not match:
            raise DownloadError("The CDN returned an incomplete partial response.")
        first, last, total = map(int, match.groups())
        if first != 0 or last + 1 != total or (length and length != total):
            raise DownloadError("The CDN returned only part of the requested video.")
        return total
    if response.status_code != 200:
        raise DownloadError(f"Unexpected video response: HTTP {response.status_code}.")
    return length


async def download_to_file(media: ExtractedMedia, destination: Path, *, chunk_bytes: int = 1024 * 1024, progress_callback: Callable[[dict], Awaitable[None]] | None = None) -> int:
    destination.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": media.download_user_agent or "Mozilla/5.0 FileNextBot/1.0",
               "Referer": media.download_referer or media.source_page,
               "Accept": "video/*, application/octet-stream;q=0.9, */*;q=0.1", "Accept-Encoding": "identity"}
    total = 0
    started = time.monotonic()
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(60, connect=15)) as client:
            async with client.stream("GET", media.download_url, headers=headers) as response:
                response.raise_for_status()
                content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                if content_type.startswith(("text/", "image/")) or content_type in {"application/json", "application/xml", "application/xhtml+xml", "application/problem+json"} or content_type.endswith(("+json", "+xml")):
                    raise DownloadError(f"The CDN returned {content_type} instead of a video.")
                expected = _expected_length(response)
                encoding = response.headers.get("content-encoding", "identity").lower()
                if encoding != "identity":
                    expected = 0  # Encoded byte length differs from the decoded file size.
                with destination.open("wb") as output:
                    async for block in response.aiter_bytes(chunk_size=chunk_bytes):
                        if block:
                            output.write(block)
                            total += len(block)
                            if progress_callback:
                                elapsed = max(time.monotonic() - started, 0.001)
                                speed = total / elapsed
                                await progress_callback({"phase": "download", "bytes_done": total, "bytes_total": expected, "speed": speed, "eta": (expected-total)/speed if expected > total and speed else None})
        if total == 0:
            raise DownloadError("The source returned an empty file.")
        if expected and total != expected:
            raise DownloadError(f"Incomplete video download ({total} of {expected} bytes).")
        await validate_video_file(destination, media.duration)
        return total
    except BaseException:
        try:
            destination.unlink(missing_ok=True)
        except OSError:
            pass
        raise
