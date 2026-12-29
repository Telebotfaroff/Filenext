"""Minimal Telegram control bot; video files are never sent to Telegram."""
from __future__ import annotations

import asyncio
import logging
import os
from io import BytesIO

from telegram import Update
from telegram.constants import ChatAction
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters

from filenext.pipeline import MediaPipeline
from filenext.extractors.veporn import VePornExtractor

log = logging.getLogger(__name__)
pipeline: MediaPipeline | None = None
user_locks: dict[int, asyncio.Lock] = {}
global_job = asyncio.Semaphore(1)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Send a video URL, VePorn category URL, or pornstar page URL. I will download it "
        "and return a FileNext share link. Videos are never uploaded to Telegram."
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Commands:\n/start — introduction\n/help — help\n\n"
        "Send a video URL, direct video URL, VePorn category, or pornstar page to start a job. "
        "When the website provides a thumbnail, it will appear as the Telegram preview."
    )


async def handle_url(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:
        return
    user_id = update.effective_user.id
    lock = user_locks.setdefault(user_id, asyncio.Lock())
    if lock.locked():
        await update.message.reply_text("You already have a job running. Please wait for it to finish.")
        return
    url = update.message.text.strip()
    if not url.startswith(("http://", "https://")):
        await update.message.reply_text("Please send a valid HTTP(S) video URL.")
        return

    status = await update.message.reply_text("Queued: waiting for the downloader…")
    async with lock:
        async with global_job:
            try:
                if VePornExtractor.is_collection_url(url):
                    await status.edit_text("Scanning page 1 and starting downloads; later pages will be scanned in the background…")
                    total = 0
                    async for page_number, video_urls in pipeline.iter_collection_pages(url):
                        if page_number == 1:
                            await status.edit_text(
                                f"Found {len(video_urls)} video posts on page 1. Starting downloads; scanning later pages in the background…"
                            )
                        elif video_urls:
                            await status.edit_text(
                                f"Collection scan: page {page_number} found {len(video_urls)} more posts. "
                                f"Completed/started: {total}. Continuing…"
                            )
                        for video_url in video_urls:
                            try:
                                result, thumbnail = await pipeline.process_with_thumbnail(video_url)
                                total += 1
                                caption = (
                                    f"Upload complete ({total})!\n\nFile: {result.name}\n"
                                    f"Size: {result.size / 1024 / 1024:.2f} MiB\n\n"
                                    f"FileNext link: {result.share_url}"
                                )
                                if thumbnail:
                                    try:
                                        await context.bot.send_photo(
                                            chat_id=update.effective_chat.id,
                                            photo=BytesIO(thumbnail), caption=caption[:1024],
                                        )
                                    except Exception:
                                        log.exception("Could not send collection thumbnail preview")
                                        await update.effective_chat.send_message(caption)
                                else:
                                    await update.effective_chat.send_message(caption)
                            except Exception as item_exc:
                                log.exception("Collection item failed: %s", video_url)
                                await update.effective_chat.send_message(
                                    f"Post failed: {str(item_exc)[:350]}\n{video_url}"
                                )
                    await status.edit_text(f"Collection finished. Successfully uploaded {total} video(s).")
                else:
                    await status.edit_text("Processing: extracting metadata and downloading…")
                    await context.bot.send_chat_action(
                        chat_id=update.effective_chat.id, action=ChatAction.TYPING
                    )
                    result, thumbnail = await pipeline.process_with_thumbnail(url)
                    caption = (
                        f"Upload complete!\n\nFile: {result.name}\n"
                        f"Size: {result.size / 1024 / 1024:.2f} MiB\n\n"
                        f"FileNext link: {result.share_url}"
                    )
                    if thumbnail:
                        try:
                            await context.bot.send_photo(
                                chat_id=update.effective_chat.id,
                                photo=BytesIO(thumbnail),
                                caption=caption[:1024],
                            )
                            await status.delete()
                        except Exception:
                            log.exception("Could not send Telegram thumbnail preview")
                            await status.edit_text(caption)
                    else:
                        await status.edit_text(caption)
            except Exception as exc:
                log.exception("Media job failed for user %s", user_id)
                message = str(exc).replace(
                    os.environ.get("FILENEXT_API_KEY", "___never_match___"), "[redacted]"
                )
                await status.edit_text(f"Job failed: {message[:700]}")


def main():
    global pipeline
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    key = os.environ.get("FILENEXT_API_KEY", "")
    if not token or not key:
        raise SystemExit("Set TELEGRAM_BOT_TOKEN and FILENEXT_API_KEY environment variables.")
    delete_after_upload = os.environ.get("DELETE_AFTER_UPLOAD", "true").strip().lower() in {"1", "true", "yes", "on"}
    pipeline = MediaPipeline(key, workers=int(os.environ.get("UPLOAD_WORKERS", "4")), delete_after_upload=delete_after_upload)
    app = Application.builder().token(token).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_url))
    log.info("FileNext bot starting; upload workers=%s delete_after_upload=%s", pipeline.uploader.workers, pipeline.delete_after_upload)
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    main()
