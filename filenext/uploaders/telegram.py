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
    except (OSError, ValueError, asyncio.TimeoutError):
        log.warning("Could not probe video metadata; using available source duration.")
        return {}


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
