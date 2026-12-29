"""Minimal Telegram control bot; video files are never sent to Telegram."""
from __future__ import annotations
import asyncio
import logging
import os
from telegram import Update
from telegram.constants import ChatAction
from telegram.ext import Application,CommandHandler,MessageHandler,ContextTypes,filters
from filenext.pipeline import MediaPipeline

log=logging.getLogger(__name__)
pipeline:MediaPipeline|None=None
user_locks:dict[int,asyncio.Lock]={}
global_job=asyncio.Semaphore(1)

async def start(update:Update,context:ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Send a supported video page URL or direct video URL. I will download it and return a FileNext share link. Videos are never uploaded to Telegram.")

async def help_command(update:Update,context:ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("Commands:\n/start — introduction\n/help — help\n\nSend a VePorn page URL or direct MP4 URL to start a job. More site adapters can be added independently.")

async def handle_url(update:Update,context:ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:return
    user_id=update.effective_user.id
    lock=user_locks.setdefault(user_id,asyncio.Lock())
    if lock.locked():
        await update.message.reply_text("You already have a job running. Please wait for it to finish.")
        return
    url=update.message.text.strip()
    if not url.startswith(("http://","https://")):
        await update.message.reply_text("Please send a valid HTTP(S) video URL."); return
    status=await update.message.reply_text("Queued: waiting for the downloader…")
    async with lock:
        async with global_job:
            try:
                await status.edit_text("Processing: extracting metadata and downloading…")
                await context.bot.send_chat_action(chat_id=update.effective_chat.id,action=ChatAction.TYPING)
                result=await pipeline.process(url)
                await status.edit_text(f"Upload complete!\n\nFile: {result.name}\nSize: {result.size/1024/1024:.2f} MiB\n\n{result.share_url}")
            except Exception as exc:
                log.exception("Media job failed for user %s",user_id)
                message=str(exc).replace(os.environ.get("FILENEXT_API_KEY","___never_match___"),"[redacted]")
                await status.edit_text(f"Job failed: {message[:700]}")

def main():
    global pipeline
    token=os.environ.get("TELEGRAM_BOT_TOKEN",""); key=os.environ.get("FILENEXT_API_KEY","")
    if not token or not key: raise SystemExit("Set TELEGRAM_BOT_TOKEN and FILENEXT_API_KEY environment variables.")
    pipeline=MediaPipeline(key,workers=int(os.environ.get("UPLOAD_WORKERS","4")))
    app=Application.builder().token(token).build()
    app.add_handler(CommandHandler("start",start)); app.add_handler(CommandHandler("help",help_command))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND,handle_url))
    log.info("FileNext bot starting; upload workers=%s",pipeline.uploader.workers)
    app.run_polling(drop_pending_updates=True)

if __name__=="__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL","INFO")); main()
