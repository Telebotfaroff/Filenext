"""Sequential Telegram video delivery through WZGram's MTProto client."""
from __future__ import annotations

import asyncio
import inspect
import json
import math
import logging
from io import BytesIO
from pathlib import Path
from typing import Callable

from PIL import Image, ImageOps
from pyrogram import Client, enums
from filenext.video_inspection import inspect_video, extract_frame, VideoInspectionError


log = logging.getLogger(__name__)


async def probe_video(path: Path) -> dict:
    """Read video metadata without decoding or loading the file into memory."""
    try:
        process = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error", "-select_streams", "v:0",
            "-show_entries", "stream=width,height,duration:format=duration", "-of", "json", str(path),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            output, _ = await asyncio.wait_for(process.communicate(), timeout=20)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if process.returncode is None:
                process.kill()
            await process.communicate()
            raise
        if process.returncode:
            return {}
        data = json.loads(output)
        stream = (data.get("streams") or [{}])[0]
        def positive(value):
            try:
                number = float(value)
                return number if math.isfinite(number) and number > 0 else 0
            except (TypeError, ValueError):
                return 0
        seconds = positive(stream.get("duration")) or positive(data.get("format", {}).get("duration"))
        return {"duration": max(1, round(seconds)) if seconds else 0,
                "width": int(positive(stream.get("width"))),
                "height": int(positive(stream.get("height")))}
    except OSError:
        try:
            metadata = await asyncio.wait_for(asyncio.to_thread(inspect_video, path), timeout=20)
            metadata["duration"] = max(1, round(metadata["duration"]))
            return metadata
        except (VideoInspectionError, asyncio.TimeoutError):
            log.warning("Could not inspect video metadata using PyAV.")
            return {}
    except (ValueError, asyncio.TimeoutError):
        log.warning("Could not probe video metadata; using available source duration.")
        return {}


async def extract_poster_frame(video: Path) -> bytes | None:
    """Extract one bounded JPEG frame when the source poster is unavailable."""
    try:
        process = await asyncio.create_subprocess_exec(
            "ffmpeg", "-v", "error", "-i", str(video), "-map", "0:v:0",
            "-frames:v", "1", "-vf", "scale=1280:1280:force_original_aspect_ratio=decrease",
            "-f", "image2pipe", "-c:v", "mjpeg", "-q:v", "3", "pipe:1",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            output, _ = await asyncio.wait_for(process.communicate(), timeout=20)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if process.returncode is None:
                process.kill()
            await process.communicate()
            raise
        return output if process.returncode == 0 and output else None
    except OSError:
        try:
            return await asyncio.wait_for(asyncio.to_thread(extract_frame, video), timeout=20)
        except (VideoInspectionError, asyncio.TimeoutError):
            log.warning("Could not extract a fallback frame using PyAV.")
            return None
    except asyncio.TimeoutError:
        log.warning("Could not extract a fallback thumbnail frame.")
        return None


class TelegramUploader:
    """Own a persistent, upload-only MTProto session for the bot."""

    def __init__(self, api_id: int | str, api_hash: str, bot_token: str, *, workdir: str | Path = "storage/wzgram"):
        self.api_id = int(api_id)
        if self.api_id <= 0 or not api_hash or not bot_token:
            raise ValueError("Valid Telegram API ID, API hash and bot token are required.")
        self.api_hash = api_hash
        self.bot_token = bot_token
        self.workdir = Path(workdir)
        self.started = False
        self._client: Client | None = None
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            if self.started:
                return
            self.workdir.mkdir(parents=True, exist_ok=True)
            # Separate bot sessions without embedding the credential in filenames.
            bot_id = self.bot_token.partition(":")[0]
            session_name = f"filenext-{bot_id}" if bot_id.isdecimal() else "filenext-bot"
            client = Client(
                session_name,
                api_id=self.api_id,
                api_hash=self.api_hash,
                bot_token=self.bot_token,
                workdir=self.workdir,
                no_updates=True,
                max_concurrent_transmissions=1,
            )
            await client.start()
            self._client = client
            self.started = True

    async def stop(self) -> None:
        async with self._lock:
            client = self._client
            self.started = False
            self._client = None
            if client is not None:
                await client.stop()

    @staticmethod
    def _prepare_thumbnail(data: bytes | None) -> BytesIO | None:
        if not data:
            return None
        try:
            with Image.open(BytesIO(data)) as source:
                image = ImageOps.exif_transpose(source).convert("RGB")
                image.thumbnail((320, 320), Image.Resampling.LANCZOS)
                for quality in (90, 75, 60, 45):
                    output = BytesIO()
                    image.save(output, "JPEG", quality=quality, optimize=True)
                    if output.tell() < 200_000:
                        output.name = "thumb.jpg"
                        output.seek(0)
                        return output
                    output.close()
        except (OSError, ValueError, Image.DecompressionBombError):
            return None
        return None

    @staticmethod
    def _prepare_photo(data: bytes | None) -> BytesIO | None:
        if not data:
            return None
        try:
            with Image.open(BytesIO(data)) as source:
                image = ImageOps.exif_transpose(source).convert("RGB")
                image.thumbnail((2560, 2560), Image.Resampling.LANCZOS)
                output = BytesIO()
                image.save(output, "JPEG", quality=94, subsampling=0, optimize=True)
                output.name = "poster.jpg"
                output.seek(0)
                return output
        except (OSError, ValueError, Image.DecompressionBombError):
            return None

    async def send_thumbnail(self, chat_id: int | str, video: str | Path, *, caption: str, thumb: bytes | None):
        """Send a separate high-resolution photo, not the 320px video thumbnail."""
        async with self._lock:
            if not self.started or self._client is None:
                raise RuntimeError("Telegram uploader is not started.")
            photo = await asyncio.to_thread(self._prepare_photo, thumb)
            if photo is None:
                frame = await extract_poster_frame(Path(video))
                photo = await asyncio.to_thread(self._prepare_photo, frame)
            if photo is None:
                raise ValueError("No thumbnail or fallback frame was available.")
            try:
                message = await self._client.send_photo(
                    chat_id=chat_id, photo=photo, caption=caption, parse_mode=enums.ParseMode.HTML,
                )
                if message is None:
                    raise RuntimeError("Telegram thumbnail upload did not complete.")
                return message
            finally:
                photo.close()

    async def send_video(
        self,
        chat_id: int | str,
        path: str | Path,
        *,
        caption: str = "",
        thumb: bytes | None = None,
        duration: int | None = None,
        progress: Callable | None = None,
    ):
        video = Path(path)
        if not video.is_file() or video.stat().st_size == 0:
            raise ValueError("Telegram video must be a non-empty local file.")
        async with self._lock:
            if not self.started or self._client is None:
                raise RuntimeError("Telegram uploader is not started.")

            async def report(current: int, total: int) -> None:
                if progress:
                    result = progress(current, total)
                    if inspect.isawaitable(result):
                        await result

            metadata = await probe_video(video)
            actual_duration = metadata.get("duration") or max(0, int(duration or 0))
            dimensions = {key: metadata[key] for key in ("width", "height") if metadata.get(key)}
            if not actual_duration:
                raise ValueError("Video duration could not be determined. Install ffprobe or check the media file.")
            thumbnail = self._prepare_thumbnail(thumb)
            try:
                message = await self._client.send_video(
                    chat_id=chat_id,
                    video=str(video),
                    caption=caption,
                    parse_mode=enums.ParseMode.HTML,
                    duration=actual_duration,
                    **dimensions,
                    thumb=thumbnail,
                    supports_streaming=True,
                    progress=report if progress else None,
                )
                if message is None:
                    raise RuntimeError("Telegram video upload did not complete.")
                return message
            finally:
                if thumbnail is not None:
                    thumbnail.close()
