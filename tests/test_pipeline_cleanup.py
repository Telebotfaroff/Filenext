import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from filenext.pipeline import MediaPipeline
from filenext.uploaders.filenext import UploadResult


class PipelineCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def _run_pipeline(self, delete_after_upload=True, upload_error=None):
        with tempfile.TemporaryDirectory() as tmp:
            registry = SimpleNamespace(extract=AsyncMock(return_value=SimpleNamespace(
                title="sample.mp4", thumbnail_url=None
            )))
            uploader = SimpleNamespace(upload=AsyncMock())
            if upload_error:
                uploader.upload.side_effect = upload_error
            else:
                uploader.upload.return_value = UploadResult("id", "https://videonext.in/s/id", "sample.mp4", 5)

            async def fake_download(media, path, **kwargs):
                Path(path).write_bytes(b"video")
                return 5

            with patch("filenext.pipeline.build_registry", return_value=registry), \
                 patch("filenext.pipeline.FileNextUploader", return_value=uploader), \
                 patch("filenext.pipeline.download_to_file", side_effect=fake_download):
                pipeline = MediaPipeline("test-key", temp_dir=tmp, delete_after_upload=delete_after_upload)
                if upload_error:
                    with self.assertRaises(RuntimeError):
                        await pipeline.process("https://example.com/page")
                else:
                    await pipeline.process("https://example.com/page")
                files = [(file.name, file.read_bytes()) for file in Path(tmp).glob("*")]
                return files

    async def test_successful_upload_deletes_local_video_by_default(self):
        files = await self._run_pipeline()
        self.assertEqual(files, [])

    async def test_can_keep_successful_local_video(self):
        files = await self._run_pipeline(delete_after_upload=False)
        self.assertEqual(len(files), 1)
        self.assertEqual(files[0][1], b"video")

    async def test_failed_upload_keeps_local_video_for_recovery(self):
        files = await self._run_pipeline(upload_error=RuntimeError("upload failed"))
        self.assertEqual(len(files), 1)


if __name__ == "__main__":
    unittest.main()