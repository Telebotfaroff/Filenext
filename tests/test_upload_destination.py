import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from filenext.pipeline import MediaPipeline
from filenext.downloader import DownloadError
from filenext.uploaders.filenext import UploadResult
from filenext.bot import app


class UploadDestinationTests(unittest.IsolatedAsyncioTestCase):
    async def test_modes_and_cleanup(self):
        for mode in ("filenext", "telegram", "both"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                media = SimpleNamespace(title="sample.mp4", thumbnail_url=None, duration=12,
                                        source_page="https://example.com/video")
                pipeline = MediaPipeline("dummy", temp_dir=tmp)
                pipeline.registry = SimpleNamespace(extract=AsyncMock(return_value=media))
                pipeline.uploader = SimpleNamespace(upload=AsyncMock(return_value=UploadResult(
                    "id", "https://example.com/share", "sample.mp4", 5)))
                telegram = AsyncMock()
                async def download(media, path, **kwargs):
                    Path(path).write_bytes(b"video")
                with patch("filenext.pipeline.download_to_file", side_effect=download):
                    result = await pipeline.process("https://example.com/video", destination=mode,
                        telegram_upload_callback=telegram, telegram_chat_id=123)
                self.assertEqual(pipeline.uploader.upload.await_count, int(mode != "telegram"))
                self.assertEqual(telegram.await_count, int(mode != "filenext"))
                self.assertEqual(bool(result.share_url), mode != "telegram")
                self.assertFalse(result.duplicate)
                self.assertEqual(list(Path(tmp).glob("*")), [])

    async def test_telegram_failure_keeps_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = MediaPipeline("dummy", temp_dir=tmp)
            pipeline.registry = SimpleNamespace(extract=AsyncMock(return_value=SimpleNamespace(
                title="sample.mp4", thumbnail_url=None, duration=12, source_page="https://example.com/video")))
            pipeline.uploader = SimpleNamespace(upload=AsyncMock())
            async def download(media, path, **kwargs):
                Path(path).write_bytes(b"video")
            with patch("filenext.pipeline.download_to_file", side_effect=download):
                with self.assertRaisesRegex(RuntimeError, "delivery failed"):
                    await pipeline.process("https://example.com/video", destination="telegram",
                        telegram_upload_callback=AsyncMock(side_effect=RuntimeError("delivery failed")),
                        telegram_chat_id=123)
            pipeline.uploader.upload.assert_not_awaited()
            self.assertEqual(len(list(Path(tmp).glob("*"))), 1)

    async def test_both_reuses_existing_filenext_but_delivers_to_new_chat(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = MediaPipeline("dummy", temp_dir=tmp)
            pipeline.registry = SimpleNamespace(extract=AsyncMock(return_value=SimpleNamespace(
                title="sample.mp4", thumbnail_url=None, duration=12, source_page="https://example.com/video")))
            existing = UploadResult("id", "https://example.com/share", "sample.mp4", 5)
            pipeline.duplicates = SimpleNamespace(configured=True,
                find_by_source=AsyncMock(return_value=SimpleNamespace(result=existing)),
                find_telegram_delivery=AsyncMock(return_value=None), save_telegram_delivery=AsyncMock())
            pipeline.uploader = SimpleNamespace(upload=AsyncMock())
            telegram = AsyncMock()
            async def download(media, path, **kwargs):
                Path(path).write_bytes(b"video")
            with patch("filenext.pipeline.download_to_file", side_effect=download):
                result = await pipeline.process("https://example.com/video", destination="both",
                    telegram_upload_callback=telegram, telegram_chat_id=123)
            pipeline.uploader.upload.assert_not_awaited()
            telegram.assert_awaited_once()
            pipeline.duplicates.save_telegram_delivery.assert_awaited_once()
            self.assertEqual(result.share_url, existing.share_url)
            self.assertFalse(result.duplicate)

    async def test_telegram_duplicate_skips_download(self):
        pipeline = MediaPipeline("dummy")
        pipeline.duplicates = SimpleNamespace(configured=True, find_telegram_delivery=AsyncMock(
            return_value={"title": "sample.mp4", "size_bytes": 5}))
        pipeline.registry = SimpleNamespace(extract=AsyncMock())
        callback = AsyncMock()
        result = await pipeline.process("https://example.com/video", destination="telegram",
            telegram_upload_callback=callback, telegram_chat_id=123)
        self.assertTrue(result.duplicate)
        callback.assert_not_awaited()
        pipeline.registry.extract.assert_not_awaited()

    async def test_selector_persists_modes_and_uses_channel(self):
        for mode in ("filenext", "telegram", "both"):
            store = SimpleNamespace(configured=True, set_upload_destination=AsyncMock(),
                get_upload_destination=AsyncMock(return_value=mode),
                get_upload_channel=AsyncMock(return_value={"channel_id": -100123, "channel_title": "FileNext"}),
                get_telegram_channel=AsyncMock(return_value={"channel_id": -100456, "channel_title": "Telegram"}),
                get_separate_thumbnail=AsyncMock(return_value=False))
            pipe = SimpleNamespace(duplicates=store, process_with_thumbnail=AsyncMock())
            with patch.object(app, "pipeline", pipe), patch.object(app, "telegram_uploader", SimpleNamespace(started=True)):
                await app._set_destination(123, mode)
                store.set_upload_destination.assert_awaited_once_with(123, mode)
                text, keyboard = await app._destination_panel(123)
                self.assertIn(app.DESTINATION_LABELS[mode], text)
                self.assertEqual(sum(button.text.startswith("✅") for row in keyboard.inline_keyboard for button in row), 1)
                await app._process_selected(None, 123, {"state": {}}, "https://example.com/video", None)
                kwargs = pipe.process_with_thumbnail.call_args.kwargs
                self.assertEqual(kwargs["destination"], mode)
                self.assertEqual(kwargs["telegram_chat_id"], None if mode == "filenext" else -100456)

    async def test_prevents_unavailable_telegram_mode(self):
        store = SimpleNamespace(configured=True, set_upload_destination=AsyncMock())
        with patch.object(app, "pipeline", SimpleNamespace(duplicates=store)), patch.object(app, "telegram_uploader", None):
            with self.assertRaisesRegex(RuntimeError, "WZGram"):
                await app._set_destination(123, "telegram")
            store.set_upload_destination.assert_not_awaited()

    async def test_telegram_channel_unset_does_not_reuse_filenext_channel(self):
        store = SimpleNamespace(configured=True,
            get_upload_destination=AsyncMock(return_value="both"),
            get_upload_channel=AsyncMock(return_value={"channel_id": -100123, "channel_title": "FileNext"}),
            get_telegram_channel=AsyncMock(return_value=None), get_separate_thumbnail=AsyncMock(return_value=False))
        pipe = SimpleNamespace(duplicates=store, process_with_thumbnail=AsyncMock())
        job = {"state": {}}
        with patch.object(app, "pipeline", pipe), patch.object(app, "telegram_uploader", SimpleNamespace(started=True)):
            await app._process_selected(None, 123, job, "https://example.com/video", None)
        self.assertEqual(job["upload_channel"]["channel_id"], -100123)
        self.assertEqual(pipe.process_with_thumbnail.call_args.kwargs["telegram_chat_id"], 123)

    def test_duration_sources(self):
        self.assertEqual(app._duration_seconds("PT34M4S"), 2044)
        self.assertEqual(app._duration_seconds("01:02:03"), 3723)
        self.assertEqual(app._duration_seconds("12.5"), 12)
        self.assertIsNone(app._duration_seconds(None))

    async def test_separate_thumbnail_same_caption_and_target(self):
        media = SimpleNamespace(title="Sample & video", duration="PT12S")
        result = UploadResult("id", "https://example.com/share", "sample.mp4", 5)
        for enabled in (False, True):
            uploader = SimpleNamespace(started=True, send_video=AsyncMock(), send_thumbnail=AsyncMock())
            with patch.object(app, "telegram_uploader", uploader):
                callback = app._telegram_callback(None, -100456, {"state": {}}, separate_thumbnail=enabled)
                await callback(Path("sample.mp4"), media, result, b"poster")
            self.assertEqual(uploader.send_thumbnail.await_count, int(enabled))
            if enabled:
                video = uploader.send_video.call_args
                photo = uploader.send_thumbnail.call_args
                self.assertEqual(video.args[0], photo.args[0])
                self.assertEqual(video.kwargs["caption"], photo.kwargs["caption"])
                self.assertEqual(photo.kwargs["thumb"], b"poster")

    async def test_thumbnail_failure_does_not_fail_uploaded_video(self):
        media = SimpleNamespace(title="Sample", duration=12)
        result = UploadResult("id", "", "sample.mp4", 5)
        uploader = SimpleNamespace(started=True, send_video=AsyncMock(),
                                   send_thumbnail=AsyncMock(side_effect=RuntimeError("photo failed")))
        job = {"state": {}}
        with patch.object(app, "telegram_uploader", uploader):
            with self.assertLogs(app.log, level="ERROR"):
                await app._telegram_callback(None, 123, job, separate_thumbnail=True)(Path("sample.mp4"), media, result, None)
        uploader.send_video.assert_awaited_once()
        self.assertIn("Video delivered", job["state"]["last_error"])

    async def test_thumbnail_command_persists_setting(self):
        store = SimpleNamespace(configured=True,
            get_upload_destination=AsyncMock(return_value="both"),
            get_upload_channel=AsyncMock(return_value=None),
            get_telegram_channel=AsyncMock(return_value=None),
            get_separate_thumbnail=AsyncMock(return_value=True),
            set_separate_thumbnail=AsyncMock())
        update = SimpleNamespace(effective_user=SimpleNamespace(id=123), message=SimpleNamespace(reply_text=AsyncMock()))
        with patch.object(app, "pipeline", SimpleNamespace(duplicates=store)):
            await app.thumbnail_command(update, SimpleNamespace(args=["on"]))
        store.set_separate_thumbnail.assert_awaited_once_with(123, True)
        self.assertIn("Separate thumbnail: <b>ON</b>", update.message.reply_text.call_args.args[0])

    async def test_invalid_download_never_reaches_either_uploader(self):
        with tempfile.TemporaryDirectory() as tmp:
            pipeline = MediaPipeline("dummy", temp_dir=tmp)
            pipeline.registry = SimpleNamespace(extract=AsyncMock(return_value=SimpleNamespace(
                title="sample.mp4", thumbnail_url=None, duration="PT40M4S", source_page="https://example.com/video")))
            pipeline.uploader = SimpleNamespace(upload=AsyncMock())
            telegram = AsyncMock()
            with patch("filenext.pipeline.download_to_file", side_effect=DownloadError("Invalid video")):
                with self.assertRaisesRegex(DownloadError, "Invalid video"):
                    await pipeline.process("https://example.com/video", destination="both",
                        telegram_upload_callback=telegram, telegram_chat_id=123)
            pipeline.uploader.upload.assert_not_awaited()
            telegram.assert_not_awaited()
