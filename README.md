# FileNext

Python project for extracting media metadata and handing direct media URLs to a downloader.

## VePorn extractor

The VePorn adapter supports:

- VePorn video pages using schema.org `VideoObject` JSON-LD.
- Direct `.mp4` URLs hosted on VePorn domains; these bypass page extraction.
- Optional media validation with a one-byte HTTP Range request. Validation does not download the full video.
- Metadata including title, duration, and thumbnail URL.

Install dependencies:

```bash
pip install -r requirements.txt
```

Example:

```python
import asyncio
from filenext.extractors import VePornExtractor

async def main():
    media = await VePornExtractor().extract(
        "https://veporn.com/intense-movie-night-129180"
    )
    print(media.title)
    print(media.download_url)
    print(media.duration)

asyncio.run(main())
```

For a known direct CDN MP4 URL, pass that URL to `extract()`; no page request or session cookie is needed. The returned `download_url` should be consumed by a streaming downloader rather than loaded fully into memory.

## Low-memory server notes

The VePorn extractor is designed to keep memory independent of the video file size:

- HTML is streamed and capped at 2 MiB by default (`max_page_bytes` is configurable).
- Media validation requests only `Range: bytes=0-0` and reads at most the first returned chunk.
- Direct CDN MP4 URLs bypass page fetching and validation entirely.
- The extractor does not download or buffer video content.

For the eventual downloader/uploader on a 2 GB instance, preserve this property end-to-end: stream fixed-size chunks (for example, 256 KiB–1 MiB), never use `response.content`, `response.read()`, `await response.aread()`, or collect chunks into a list for the complete video. Start with one active download and one active upload, then increase concurrency only after measuring peak RSS. Limit temporary disk usage separately; streaming to disk avoids RAM growth but still consumes storage.
