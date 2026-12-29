import tempfile
import unittest
from pathlib import Path
import httpx
from filenext.downloader import download_to_file
from filenext.models import ExtractedMedia

class DownloaderTests(unittest.IsolatedAsyncioTestCase):
    async def test_streams_content_to_disk(self):
        async def handler(request):
            return httpx.Response(200, content=b"video-bytes", request=request)
        transport = httpx.MockTransport(handler)
        # Injecting transport is deliberately supported by the HTTP client in production tests.
        import filenext.downloader as module
        original = module.httpx.AsyncClient
        def client_factory(*args, **kwargs):
            kwargs["transport"] = transport
            return original(*args, **kwargs)
        module.httpx.AsyncClient = client_factory
        try:
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "video.mp4"
                size = await download_to_file(ExtractedMedia("video", "https://cdn.example/video.mp4", "https://example/page"), path)
                self.assertEqual(size, 11)
                self.assertEqual(path.read_bytes(), b"video-bytes")
        finally:
            module.httpx.AsyncClient = original
