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
