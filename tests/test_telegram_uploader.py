import asyncio
import tempfile
import shutil
import subprocess
import unittest
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock, patch

from PIL import Image
from pyrogram.enums import ParseMode

from filenext.uploaders import TelegramUploader
from filenext.uploaders.telegram import probe_video
from filenext.bot import app


class TelegramUploaderTests(unittest.IsolatedAsyncioTestCase):
    async def test_bot_import_and_lifecycle(self):
        self.assertIs(app.TelegramUploader, TelegramUploader)
        with tempfile.TemporaryDirectory() as workdir:
            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                uploader = TelegramUploader("12345", "dummy_hash", "12345:dummy", workdir=workdir)
                await uploader.start()
                await uploader.start()
                self.assertTrue(uploader.started)
                client.start.assert_awaited_once()
                self.assertTrue(client_type.call_args.kwargs["no_updates"])
                await uploader.stop()
                await uploader.stop()
                self.assertFalse(uploader.started)
                client.stop.assert_awaited_once()

    async def test_video_upload_and_progress(self):
        with tempfile.TemporaryDirectory() as workdir:
            path = Path(workdir) / "video.mp4"
            path.write_bytes(b"sample-video")
            raw = BytesIO()
            Image.new("RGB", (640, 360), "blue").save(raw, "PNG")
            seen = []
            uploader = TelegramUploader("12345", "dummy_hash", "12345:dummy", workdir=workdir)

            async def send(**kwargs):
                self.assertEqual(kwargs["chat_id"], -1001234567)
                self.assertEqual(kwargs["video"], str(path))
                self.assertEqual(kwargs["parse_mode"], ParseMode.HTML)
                self.assertEqual(kwargs["duration"], 12)
                self.assertTrue(kwargs["supports_streaming"])
                with Image.open(kwargs["thumb"]) as image:
                    self.assertEqual(image.format, "JPEG")
                    self.assertLessEqual(max(image.size), 320)
                await kwargs["progress"](10, 12)
                return object()

            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                client.send_video = AsyncMock(side_effect=send)
                await uploader.start()
                await uploader.send_video(
                    -1001234567, path, caption="<b>Sample</b>",
                    thumb=raw.getvalue(), duration=12,
                    progress=lambda current, total: seen.append((current, total)),
                )
                self.assertEqual(seen, [(10, 12)])
                await uploader.stop()

    async def test_serializes_uploads(self):
        with tempfile.TemporaryDirectory() as workdir:
            path = Path(workdir) / "video.mp4"
            path.write_bytes(b"video")
            uploader = TelegramUploader("12345", "dummy_hash", "12345:dummy", workdir=workdir)
            active = peak = 0

            async def send(**kwargs):
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                await asyncio.sleep(0.01)
                active -= 1
                return object()

            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                client.send_video = AsyncMock(side_effect=send)
                await uploader.start()
                await asyncio.gather(*(uploader.send_video(-1001234567, path, duration=12) for _ in range(3)))
                self.assertEqual(peak, 1)
                await uploader.stop()

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg tools required")
    async def test_real_video_probe_and_upload_metadata(self):
        with tempfile.TemporaryDirectory() as workdir:
            path = Path(workdir) / "sample.mp4"
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                            "color=c=blue:s=320x240:r=10", "-t", "3",
                            "-c:v", "mpeg4", str(path)], check=True)
            self.assertEqual(await probe_video(path), {"duration": 3, "width": 320, "height": 240})
            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                client.send_video = AsyncMock(return_value=object())
                uploader = TelegramUploader("12345", "dummy", "12345:dummy", workdir=workdir)
                await uploader.start()
                await uploader.send_video(123, path, duration=60)
                kwargs = client.send_video.call_args.kwargs
                self.assertEqual((kwargs["duration"], kwargs["width"], kwargs["height"]), (3, 320, 240))
                await uploader.stop()

    async def test_separate_photo_uses_full_poster_and_caption(self):
        with tempfile.TemporaryDirectory() as workdir:
            raw = BytesIO()
            Image.new("RGB", (1280, 720), "blue").save(raw, "PNG")
            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                async def send(**kwargs):
                    self.assertEqual(kwargs["chat_id"], 123)
                    self.assertEqual(kwargs["caption"], "<b>Same caption</b>")
                    self.assertEqual(kwargs["parse_mode"], ParseMode.HTML)
                    with Image.open(kwargs["photo"]) as image:
                        self.assertEqual(image.size, (1280, 720))
                    return object()
                client.send_photo = AsyncMock(side_effect=send)
                uploader = TelegramUploader("12345", "dummy", "12345:dummy", workdir=workdir)
                await uploader.start()
                await uploader.send_thumbnail(123, Path(workdir) / "sample.mp4", caption="<b>Same caption</b>", thumb=raw.getvalue())
                client.send_photo.assert_awaited_once()
                await uploader.stop()

    @unittest.skipUnless(shutil.which("ffmpeg"), "FFmpeg required")
    async def test_separate_photo_falls_back_to_video_frame(self):
        with tempfile.TemporaryDirectory() as workdir:
            path = Path(workdir) / "sample.mp4"
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                            "color=c=blue:s=320x240:r=10", "-t", "1",
                            "-c:v", "mpeg4", str(path)], check=True)
            with patch("filenext.uploaders.telegram.Client") as client_type:
                client = client_type.return_value
                client.start = AsyncMock()
                client.stop = AsyncMock()
                async def send(**kwargs):
                    with Image.open(kwargs["photo"]) as image:
                        self.assertGreater(image.width, 0)
                    return object()
                client.send_photo = AsyncMock(side_effect=send)
                uploader = TelegramUploader("12345", "dummy", "12345:dummy", workdir=workdir)
                await uploader.start()
                await uploader.send_thumbnail(123, path, caption="Sample", thumb=None)
                client.send_photo.assert_awaited_once()
                await uploader.stop()
