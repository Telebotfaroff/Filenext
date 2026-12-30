"""Portable local media inspection using PyAV's bundled FFmpeg libraries."""
from __future__ import annotations

import math
from io import BytesIO
from pathlib import Path

from PIL import Image


class VideoInspectionError(ValueError):
    pass


def _positive(value) -> float:
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else 0.0
    except (ValueError, TypeError, OverflowError):
        return 0.0


def inspect_video(path: Path) -> dict:
    """Read the stream headers and at least one non-empty video packet."""
    try:
        import av
    except ImportError as exc:
        raise VideoInspectionError("PyAV is missing; reinstall requirements.txt to enable video validation.") from exc
    try:
        with av.open(str(path), mode="r") as container:
            stream = next(iter(container.streams.video), None)
            if stream is None:
                raise VideoInspectionError("The file has no video stream.")
            width = int(stream.codec_context.width or 0)
            height = int(stream.codec_context.height or 0)
            duration = _positive(stream.duration * stream.time_base) if stream.duration is not None and stream.time_base is not None else 0
            duration = duration or _positive(container.duration / av.time_base if container.duration is not None else None)
            has_packet = False
            for index, packet in enumerate(container.demux(stream)):
                if packet.size > 0:
                    has_packet = True
                    break
                if index >= 127:
                    break
            if not has_packet or width <= 0 or height <= 0 or duration <= 0:
                raise VideoInspectionError("The file has no valid video packet, dimensions or duration.")
            return {"duration": duration, "width": width, "height": height}
    except VideoInspectionError:
        raise
    except (av.FFmpegError, OSError, ValueError, TypeError, OverflowError) as exc:
        raise VideoInspectionError("The downloaded file is not a playable video.") from exc


def extract_frame(path: Path) -> bytes:
    """Decode one frame and scale it to a bounded JPEG without a CLI binary."""
    try:
        import av
    except ImportError as exc:
        raise VideoInspectionError("PyAV is missing; reinstall requirements.txt.") from exc
    try:
        with av.open(str(path), mode="r") as container:
            stream = next(iter(container.streams.video), None)
            if stream is None:
                raise VideoInspectionError("No video stream for thumbnail.")
            for frame in container.decode(stream):
                scale = min(1.0, 1280 / max(frame.width, frame.height))
                width = max(1, int(frame.width * scale))
                height = max(1, int(frame.height * scale))
                rgb = frame.reformat(width=width, height=height, format="rgb24")
                plane = rgb.planes[0]
                image = Image.frombytes("RGB", (width, height), bytes(plane), "raw", "RGB", plane.line_size, 1)
                buffer = BytesIO()
                image.save(buffer, format="JPEG", quality=90)
                return buffer.getvalue()
            raise VideoInspectionError("No video frame could be decoded.")
    except VideoInspectionError:
        raise
    except (av.FFmpegError, OSError, ValueError, TypeError, OverflowError) as exc:
        raise VideoInspectionError("Could not decode a video thumbnail.") from exc
