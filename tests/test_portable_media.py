import tempfile
import unittest
from fractions import Fraction
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock, patch

import av
from PIL import Image

from filenext.downloader import DownloadError, validate_video_file
from filenext.uploaders.telegram import extract_poster_frame, probe_video


def make_sample(path: Path):
    # A synthetic silent video, generated with PyAV itself: no FFmpeg binary.
    with av.open(str(path), mode="w") as container:
        stream = container.add_stream("mpeg4", rate=10)
        stream.width = 320
        stream.height = 240
        stream.pix_fmt = "yuv420p"
        for index in range(20):
            frame = av.VideoFrame(320, 240, "yuv420p")
            for plane, value in zip(frame.planes, (80, 128, 128)):
                plane.update(bytes([value]) * plane.buffer_size)
            frame.pts = index
            frame.time_base = Fraction(1, 10)
            for packet in stream.encode(frame):
                container.mux(packet)
        for packet in stream.encode():
            container.mux(packet)


class PortableMediaTests(unittest.IsolatedAsyncioTestCase):
    async def test_full_fallback_without_system_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.mp4"
            make_sample(path)
            with patch("asyncio.create_subprocess_exec", AsyncMock(side_effect=FileNotFoundError("ffprobe"))):
                await validate_video_file(path, "PT2S")
                metadata = await probe_video(path)
                self.assertEqual(metadata, {"duration": 2, "width": 320, "height": 240})
                jpeg = await extract_poster_frame(path)
                with Image.open(BytesIO(jpeg)) as poster:
                    self.assertEqual(poster.size, (320, 240))
                    self.assertEqual(poster.format, "JPEG")
                with self.assertRaisesRegex(DownloadError, "expected"):
                    await validate_video_file(path, "PT40M4S")

    async def test_invalid_file_still_rejected_without_system_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fake.mp4"
            path.write_bytes(b"<html>Error</html>" + b" " * 4096)
            with patch("asyncio.create_subprocess_exec", AsyncMock(side_effect=FileNotFoundError("ffprobe"))):
                with self.assertRaisesRegex(DownloadError, "not a playable video"):
                    await validate_video_file(path)
