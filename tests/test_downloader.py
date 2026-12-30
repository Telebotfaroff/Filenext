import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from filenext.downloader import DownloadError, download_to_file
from filenext.models import ExtractedMedia


class DownloaderTests(unittest.IsolatedAsyncioTestCase):
    async def _download(self, path, payload, headers=None, status=200, duration=None):
        async def handler(request):
            return httpx.Response(status, content=payload, headers=headers or {}, request=request)
        transport = httpx.MockTransport(handler)
        import filenext.downloader as module
        original = module.httpx.AsyncClient
        def client_factory(*args, **kwargs):
            kwargs["transport"] = transport
            return original(*args, **kwargs)
        with patch.object(module.httpx, "AsyncClient", side_effect=client_factory):
            return await download_to_file(
                ExtractedMedia("video", "https://cdn.example/video.mp4", "https://example/page", duration),
                path,
            )

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg required")
    async def test_streams_content_to_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, path = Path(tmp) / "source.mp4", Path(tmp) / "download.mp4"
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "color=c=blue:s=320x240:r=10",
                            "-t", "2", "-c:v", "mpeg4", "-movflags", "+faststart", str(source)], check=True)
            payload = source.read_bytes()
            size = await self._download(path, payload, {"content-type": "application/octet-stream"})
            self.assertEqual(size, len(payload))
            self.assertEqual(path.read_bytes(), payload)
            with self.assertRaisesRegex(DownloadError, "expected"):
                await self._download(path, payload, {"content-type": "video/mp4"}, duration="PT40M4S")
            self.assertFalse(path.exists())

    async def test_http_200_html_error_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "video.mp4"
            with self.assertRaisesRegex(DownloadError, "text/html"):
                await self._download(path, b"<html>Error</html>" + b" " * 4096, {"content-type": "text/html"})
            self.assertFalse(path.exists())

    @unittest.skipUnless(shutil.which("ffprobe"), "FFprobe required")
    async def test_disguised_error_response_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "video.mp4"
            with self.assertRaisesRegex(DownloadError, "not a playable video|no valid video"):
                await self._download(path, b"<html>Error</html>" + b" " * 4096, {"content-type": "video/mp4"})
            self.assertFalse(path.exists())

    async def test_partial_content_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "video.mp4"
            with self.assertRaisesRegex(DownloadError, "part of the requested video"):
                await self._download(path, b"x" * 4096, {"content-type": "video/mp4", "content-range": "bytes 0-4095/5000000"}, status=206)
            self.assertFalse(path.exists())

    async def test_content_length_mismatch_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "video.mp4"
            with self.assertRaisesRegex(DownloadError, "Incomplete video download"):
                await self._download(path, b"x" * 4096, {"content-type": "video/mp4", "content-length": "5000000"})
            self.assertFalse(path.exists())
