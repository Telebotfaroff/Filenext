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

## Telegram upload channel

Each Telegram user can configure one destination channel with `/setchannel @channelusername`, `/setchannel -100...`, or by forwarding a post from a private channel to the bot with `/setchannel`. The bot verifies that it can post before saving the channel. The setting is stored per Telegram user in the Neon table `filenext_upload_channels` and survives restarts.

Use /destination (or the **Upload destination** menu) to select **FileNext only**, **Telegram only**, or **both**. The choice is saved per user in Neon and applies to single, collection, and ADL transfers. Telegram uploads use WZGram with `API_ID` and `API_HASH` (or their `TELEGRAM_` aliases). A configured channel receives the selected deliveries; otherwise FileNext results return to the requesting chat and Telegram videos go to the user's private chat. Telegram-only mode does not upload to FileNext. Existing /telegram on selects both, and /telegram off selects FileNext only. Use /channel to view the saved channel and /removechannel to disconnect it. `DATABASE_URL` is required.
