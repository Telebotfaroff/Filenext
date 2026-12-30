# FileNext Downloader Bot

A Python downloader pipeline with independent website adapters and FileNext chunked uploads. Telegram acts as the control plane and can also receive video files through WZGram; choose FileNext only, Telegram only, or both.

## Current capabilities

- VePorn single-video extraction via schema.org VideoObject JSON-LD.
- VePorn category (`/category/...`) and pornstar (`/pornstar/...`) collection scraping with paginated discovery.
- Collection mode starts downloading posts found on page 1 while a bounded background scanner discovers later pages; videos are downloaded and uploaded sequentially to keep disk/RAM usage controlled.
- Direct MP4/M4V/WebM/MOV URL handling.
- Site adapters are registered independently; add another adapter without changing the downloader or uploader.
- Streaming downloads to temporary disk in 1 MiB blocks.
- FileNext chunked uploads with **4 parallel workers**, using the server-provided part size (benchmark baseline: 10 MiB).
- Per-user one-job-at-a-time protection.
- Optional automatic cleanup of local videos after successful FileNext uploads (`DELETE_AFTER_UPLOAD=true` by default). Set it to `false` to retain successful local copies in `storage/tmp`.

## Run

Python 3.11+ is recommended.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Set `TELEGRAM_BOT_TOKEN` and `FILENEXT_API_KEY` in the process environment (or your host's secret manager). Then:

```bash
python -m filenext.bot.app
```

Do not commit `.env` or credentials.

## Persistent duplicate detection (Neon)

Set `DATABASE_URL` to a Neon PostgreSQL connection string to enable the persistent duplicate registry. The bot creates its tables and index automatically on startup; no manual SQL migration is needed. Leave it blank to run without cross-restart duplicate detection until Neon is configured.

- Canonical source URL checks skip known posts before downloading.
- SHA-256 checks catch byte-identical videos discovered through different post URLs.
- A duplicate reuses the original FileNext file ID and share URL; it is not uploaded again.
- Source aliases are recorded so the same video found in a category and a pornstar collection is recognized.
- SHA-256 is calculated in bounded 4 MiB chunks to keep memory usage predictable.

The database stores source URLs, titles, file sizes, SHA-256 fingerprints and FileNext identifiers/share URLs. It does not store video bytes.

## VePorn collections

Send a VePorn category or pornstar listing URL (for example `/category/babe` or `/pornstar/blake-blossom`). The bot extracts video-post links from the first listing page and immediately starts processing them. While those videos are downloading/uploading, a background task follows pagination and queues newly discovered post URLs. Duplicate posts are skipped. Each post is processed one at a time according to the selected upload destination. The scanner is bounded to 100 listing pages per request; a failed later page does not discard posts already found.

## Add another website

1. Create `filenext/extractors/yoursite.py`.
2. Implement a class inheriting `BaseExtractor` and set its supported `hosts`.
3. Implement `async def extract(self, url) -> ExtractedMedia`, returning title, direct download URL and source page.
4. Register it in `filenext/extractors/__init__.py` before the generic direct-media adapter.
5. Add isolated tests under `tests/`.

The generic direct-file adapter is deliberately last so site-specific adapters get first chance to handle their own hosts.

## Configuration

| Variable | Default | Purpose |
|---|---:|---|
| `TELEGRAM_BOT_TOKEN` | required | Telegram control bot |
| `FILENEXT_API_KEY` | required | FileNext API authentication |
| `DATABASE_URL` | empty | Neon PostgreSQL connection string for persistent duplicate detection |
| `UPLOAD_WORKERS` | 4 | Parallel FileNext parts (maximum 4) |
| `DELETE_AFTER_UPLOAD` | true | Delete local video after FileNext confirms success; `false` keeps it on disk |
| `LOG_LEVEL` | INFO | Logging level |
| `TELEGRAM_API_ID` / `API_ID` | empty | Telegram API ID for WZGram MTProto uploads |
| `TELEGRAM_API_HASH` / `API_HASH` | empty | Telegram API hash for WZGram MTProto uploads |
| `WZGRAM_WORKDIR` | `storage/wzgram` | Persistent WZGram bot session directory |

The downloader streams to disk and does not hold the complete video in RAM. Four uploader workers each hold one part in memory; with 10 MiB parts this is approximately 40 MiB of part payload plus HTTP/runtime overhead. Only one job per user is allowed by the initial bot implementation.

## Tests

```bash
python -m unittest discover -s tests -v
```

## Architecture

- `filenext/extractors/`: pluggable website adapters and registry.
- `filenext/downloader.py`: bounded-memory streaming download.
- `filenext/uploaders/filenext.py`: FileNext chunked uploader.
- `filenext/pipeline.py`: extraction → download → upload orchestration.
- `filenext/bot/`: Telegram control interface.

The upload benchmark workflow is separate and manually triggered; it is not run automatically on every push.


### Telegram live transfer notifications

The bot maintains one compact status message per job with live crawling, download, and selected upload details. It displays the current filename, bytes transferred and total size, transfer speed, ETA, upload part counts/workers, and (for category/profile jobs) pages scanned, posts discovered, completed uploads, and failures. The status message refreshes automatically every 10 seconds and includes a **Refresh status** button for manual updates. Edits are throttled to avoid Telegram flood limits; delivery follows the selected destination.

## Upload channels and video metadata

Configure FileNext links with `/setchannel @username` and Telegram videos independently with `/settgchannel @username`. Numeric channel IDs are supported, or forward a channel post and reply to it with either command. The bot must be a channel admin. Use `/channel` to view both channels and `/removechannel` or `/removetgchannel` to remove one. The existing FileNext channel is preserved. Telegram videos go to the user's private chat until a Telegram channel is configured; they never implicitly use the FileNext channel.

Use `/destination` to select FileNext only, Telegram only or both. Settings are stored per user in Neon. Telegram video uploads use FFprobe to read actual duration and resolution, with source duration as a fallback. FFmpeg/FFprobe are used when installed; on hosts without system tools, PyAV (installed by requirements.txt) provides the fallback for validation, metadata, and thumbnail frames. If neither source yields a duration the upload fails with a clear error instead of publishing a video with zero duration.


Legacy `/telegram on` selects both; `/telegram off` selects FileNext only. All modes work with single, collection, and ADL transfers. `DATABASE_URL` is required for persistence.

### Separate Telegram thumbnail photo

Use /thumbnail on (or the Thumbnail toggle under /destination) to send a separate, high-quality photo immediately after each successful Telegram video upload. The two posts use the identical caption and Telegram video channel. The setting defaults to off, persists per user in Neon, and applies to single, collection and ADL uploads. If a source poster is unavailable, FFmpeg extracts a frame. Photo failures are logged without retrying an already delivered video. /thumbnail off restores video-only delivery; FileNext link posts are unchanged.

### Interactive reply keyboard

Send /start or /menu to display the persistent keyboard. Shortcuts open interactive panels for downloads, collections, ADL start/stop, live jobs, CPU/RAM, channel setup, destinations, thumbnails and cancellation. Channel setup accepts a channel ID, @username or forwarded channel post. URL transfers run in the background so menu and cancel buttons stay responsive.

### Download validation

All newly downloaded video files are checked before uploading to either destination. HTML/JSON error responses, incomplete HTTP ranges, byte-count mismatches, invalid video streams and severe duration mismatches are rejected and deleted instead of being uploaded. FFprobe is preferred when available; PyAV provides validation on hosts without FFprobe. Legacy duplicate entries under 64 KiB without validation are ignored so accidental tiny uploads can be retried; verified small clips remain valid. Existing remote uploads are not deleted automatically.

### Embedded media links

If a video page's contentUrl returns an HTML player rather than a direct media response, the extractor reads the bounded player document and tries explicitly declared MP4/WebM sources (including plain player configuration fields). The chosen media source is validated via a range request, and the player URL is used as its download referer. Original page title, thumbnail and duration are preserved. Players that do not expose a direct source in HTML fail clearly rather than uploading HTML as a video.

BotNext uses `python -u bot.py`. Rebuild with `pip install -r requirements.txt`; no system FFmpeg installation is required when PyAV's wheel is available.
