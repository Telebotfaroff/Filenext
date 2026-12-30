"""Telegram control bot with throttled live download/upload status."""
from __future__ import annotations

import asyncio
import html
import logging
import os
import random
import re
import time
from io import BytesIO

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, BotCommand
from telegram.constants import ChatAction
from telegram.error import BadRequest, RetryAfter, TelegramError, TimedOut, NetworkError
from telegram.request import HTTPXRequest
from telegram.ext import Application, CommandHandler, MessageHandler, CallbackQueryHandler, ContextTypes, filters

from filenext.pipeline import MediaPipeline
from filenext.extractors.veporn import VePornExtractor
from filenext.ram_guard import RamGuard
from filenext.uploaders.telegram import TelegramUploader

log = logging.getLogger(__name__)
pipeline: MediaPipeline | None = None
telegram_uploader: TelegramUploader | None = None
ram_guard = RamGuard()
user_locks: dict[int, asyncio.Lock] = {}
active_processes: dict[int, set[asyncio.Task]] = {}
global_job = asyncio.Semaphore(1)
AUTO_REFRESH_SECONDS = 10
MIN_EDIT_INTERVAL = 3.0


def _fmt_size(value: int | float | None) -> str:
    if not value:
        return "—"
    amount = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if amount < 1024 or unit == "TiB":
            return f"{amount:.2f} {unit}"
        amount /= 1024
    return f"{amount:.2f} TiB"


def _fmt_time(seconds: float | int | None) -> str:
    if seconds is None or seconds < 0:
        return "Calculating…"
    seconds = int(seconds)
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours}h {minutes}m {secs}s" if hours else (f"{minutes}m {secs}s" if minutes else f"{secs}s")


def _fmt_duration(value) -> str | None:
    """Normalize ISO-8601, numeric, or clock-style durations for captions."""
    if value is None or value == "":
        return None
    seconds = None
    if isinstance(value, (int, float)):
        seconds = float(value)
    else:
        raw = str(value).strip()
        # ISO-8601 duration, e.g. PT34M4S or P1DT2H3M4S.
        match = re.fullmatch(
            r"P(?:(\d+(?:\.\d+)?)D)?(?:T(?:(\d+(?:\.\d+)?)H)?"
            r"(?:(\d+(?:\.\d+)?)M)?(?:(\d+(?:\.\d+)?)S)?)?",
            raw,
            flags=re.IGNORECASE,
        )
        if match and any(part is not None for part in match.groups()):
            days, hours, minutes, secs = (float(part or 0) for part in match.groups())
            seconds = days * 86400 + hours * 3600 + minutes * 60 + secs
        elif re.fullmatch(r"\d+(?:\.\d+)?", raw):
            seconds = float(raw)
        elif re.fullmatch(r"\d+(?::\d{1,2}){1,2}", raw):
            parts = [int(part) for part in raw.split(":")]
            seconds = parts[-1] + parts[-2] * 60
            if len(parts) == 3:
                seconds += parts[0] * 3600
        else:
            return raw
    total = max(0, int(round(seconds)))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


def _bar(done: int, total: int, width: int = 12) -> str:
    ratio = min(1.0, done / total) if total > 0 else 0.0
    filled = round(ratio * width)
    return "▰" * filled + "▱" * (width - filled)


def _render(job: dict) -> str:
    state = job["state"]
    phase = state.get("phase", "queued")
    filename = html.escape(str(state.get("filename", "Waiting for extraction…"))[:100])

    phase_labels = {
        "queued": "🕓 QUEUED",
        "paused_ram": "🧮 PAUSED • RAM LIMIT",
        "extracting": "🔎 PREPARING",
        "crawling": "🕷 SCANNING",
        "download": "⬇️ DOWNLOADING",
        "download_done": "📦 DOWNLOAD READY",
        "upload": "☁️ UPLOADING TO FILENEXT",
        "telegram_upload": "📤 UPLOADING TO TELEGRAM",
        "finished": "🎉 COMPLETED",
        "failed": "⚠️ FAILED",
        "cancelled": "🛑 CANCELLED",
    }
    phase_label = phase_labels.get(
        phase, f"⚙️ {html.escape(str(state.get('message', 'PROCESSING')).upper())}"
    )
    lines = [
        "<b>⚡️ FILENEXT  •  TRANSFER HUB</b>",
        "<code>━━━━━━━━━━━━━━━━━━━━</code>",
        f"<b>{phase_label}</b>",
    ]

    if state.get("destination"):
        lines.append(f"📍 {html.escape(state['destination'])}")

    if job.get("collection"):
        lines += [
            "",
            "<b>🕷 COLLECTION OVERVIEW</b>",
            f"├ 📄 Pages scanned: <b>{state.get('pages', 0)}</b>",
            f"├ 🎬 Posts discovered: <b>{state.get('discovered', 0)}</b>",
            f"├ ✅ Uploaded: <b>{state.get('uploaded', 0)}</b>",
            f"├ ♻️ Duplicates skipped: <b>{state.get('duplicates', 0)}</b>",
            f"└ ❌ Failed: <b>{state.get('failed', 0)}</b>",
        ]
    elif job.get("adl"):
        lines += [
            "",
            "<b>🎲 RANDOM UPLOAD LOOP</b>",
            f"├ ✅ Uploaded: <b>{state.get('uploaded', 0)}</b>",
            f"├ ♻️ Duplicates: <b>{state.get('duplicates', 0)}</b>",
            f"└ ❌ Failed: <b>{state.get('failed', 0)}</b>",
        ]

    lines += ["", "<b>🎞 CURRENT FILE</b>", f"└ <code>{filename}</code>"]

    if phase in {"download", "download_done"}:
        done, total = int(state.get("bytes_done", 0)), int(state.get("bytes_total", 0))
        pct = min(100.0, done / total * 100) if total else 0.0
        lines += [
            "",
            "<b>⬇️ DOWNLOAD PROGRESS</b>",
            f"<code>{_bar(done, total, 10)}</code>  <b>{pct:.1f}%</b>",
            f"├ 📥 Received: <b>{_fmt_size(done)} / {_fmt_size(total) if total else 'Unknown'}</b>",
            f"├ 🚀 Speed: <b>{_fmt_size(state.get('speed'))}/s</b>",
            f"└ ⏱️ Time left: <b>{_fmt_time(state.get('eta'))}</b>",
        ]
    elif phase in {"upload", "telegram_upload"}:
        done, total = int(state.get("bytes_done", 0)), int(state.get("bytes_total", 0))
        pct = min(100.0, done / total * 100) if total else 0.0
        lines += [
            "",
            f"<b>{'📤 TELEGRAM UPLOAD' if phase == 'telegram_upload' else '☁️ FILENEXT UPLOAD'}</b>",
            f"<code>{_bar(done, total, 10)}</code>  <b>{pct:.1f}%</b>",
            f"├ 📤 Sent: <b>{_fmt_size(done)} / {_fmt_size(total)}</b>",
            f"├ 🚀 Speed: <b>{_fmt_size(state.get('speed'))}/s</b>",
            f"├ ⏱️ Time left: <b>{_fmt_time(state.get('eta'))}</b>",
            f"└ 🧩 Parts: <b>{state.get('parts_done', 0)}/{state.get('parts_total', 0)}</b>  •  👷 Workers: <b>{state.get('workers', 4)}</b>",
        ]
    elif phase == "crawling":
        lines += [
            "",
            "<b>🌐 COLLECTION SCAN</b>",
            f"├ 📄 Page: <b>{state.get('pages', 0)}</b>",
            f"└ 🎬 Videos found: <b>{state.get('discovered', 0)}</b>",
            "<i>✨ New posts are added as pages are scanned.</i>",
        ]
    elif phase not in {"finished", "failed", "cancelled"}:
        lines += ["", f"<i>💬 {html.escape(str(state.get('message', 'Getting everything ready…')))}</i>"]

    if state.get("last_error"):
        lines += ["", f"<b>🚨 Last error:</b> {html.escape(str(state['last_error'])[:180])}"]

    lines += ["", "<code>━━━━━━━━━━━━━━━━━━━━</code>"]
    if job.get("finished") or phase in {"finished", "failed", "cancelled"}:
        footer = {
            "finished": "🎉 <i>All done! Transfer session closed.</i>",
            "failed": "⚠️ <i>Transfer stopped. Check the error above.</i>",
            "cancelled": "🛑 <i>Process cancelled.</i>",
        }.get(phase, "🔒 <i>Transfer session closed.</i>")
        lines.append(footer)
    else:
        lines.append(f"🔄 <i>Live updates every {AUTO_REFRESH_SECONDS}s</i>  •  🛡 <i>Telegram-safe</i>")
    return "\n".join(lines)[:3900]

def _keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh status", callback_data="job_refresh"), InlineKeyboardButton("🛑 Cancel this", callback_data="job_cancel")],
        [InlineKeyboardButton("🛑 Cancel ALL processes", callback_data="job_cancel_all")],
    ])


async def _edit_status(context: ContextTypes.DEFAULT_TYPE, job: dict, *, force: bool = False):
    now = time.monotonic()
    if now - job["last_edit"] < (MIN_EDIT_INTERVAL if force else AUTO_REFRESH_SECONDS - 0.25):
        return False
    try:
        await context.bot.edit_message_text(
            chat_id=job["chat_id"], message_id=job["message_id"], text=_render(job),
            parse_mode="HTML", reply_markup=None if job.get("finished") or job["state"].get("phase") in {"finished", "failed"} else _keyboard(),
            disable_web_page_preview=True,
        )
        job["last_edit"] = time.monotonic()
        return True
    except BadRequest as exc:
        if "Message is not modified" in str(exc):
            job["last_edit"] = now
            return False
        log.warning("Status edit rejected for message %s (finished=%s, phase=%s): %s",
                    job.get("message_id"), job.get("finished"), job["state"].get("phase"), exc)
    except RetryAfter as exc:
        await asyncio.sleep(float(exc.retry_after) + 0.5)
    except TelegramError:
        log.exception("Could not refresh status message")
    return False


async def _auto_refresh(context: ContextTypes.DEFAULT_TYPE, job: dict):
    while not job["finished"]:
        await asyncio.sleep(AUTO_REFRESH_SECONDS)
        if not job["finished"]:
            await _edit_status(context, job)


async def _collect_system_stats() -> dict:
    """Collect host and bot-process CPU/RAM usage without blocking Telegram polling."""
    def collect():
        import psutil

        process = psutil.Process(os.getpid())
        cpu_percent = psutil.cpu_percent(interval=0.25)
        process_cpu = process.cpu_percent(interval=0.25)
        memory = psutil.virtual_memory()
        process_memory = process.memory_info().rss
        return {
            "cpu": cpu_percent,
            "process_cpu": process_cpu,
            "ram_used": memory.used,
            "ram_total": memory.total,
            "ram_percent": memory.percent,
            "process_ram": process_memory,
            "process_ram_percent": process.memory_percent(),
            "cores": psutil.cpu_count(logical=True) or 1,
        }

    stats = await asyncio.to_thread(collect)
    guard = ram_guard.snapshot()
    stats.update(ram_limit_mb=guard["limit_mb"], ram_limit_percent=guard["limit_percent"], ram_paused=guard["paused"], ram_source=guard["source"])
    return stats


def _render_system_stats(stats: dict) -> str:
    return "\n".join([
        "<b>🖥️ FILENEXT • SYSTEM MONITOR</b>",
        "<code>━━━━━━━━━━━━━━━━━━━━</code>",
        "<b>⚙️ CPU USAGE</b>",
        f"├ 🧠 Server CPU: <b>{stats['cpu']:.1f}%</b>",
        f"├ 🤖 Bot process: <b>{stats['process_cpu']:.1f}%</b>",
        f"└ 🔢 Logical cores: <b>{stats['cores']}</b>",
        "",
        "<b>🧮 RAM USAGE</b>",
        f"├ 📊 Server RAM: <b>{_fmt_size(stats['ram_used'])} / {_fmt_size(stats['ram_total'])}</b>",
        f"├ 📈 Server usage: <b>{stats['ram_percent']:.1f}%</b>",
        f"├ 🤖 Bot RAM: <b>{_fmt_size(stats['process_ram'])}</b>",
        f"└ 📦 Bot RAM share: <b>{stats['process_ram_percent']:.1f}%</b>",
        "",
        "<b>🛡️ RAM PROTECTION</b>",
        f"├ 🎚️ Configured limit: <b>{stats.get('ram_limit_mb', 0) or 'Disabled'}{' MB' if stats.get('ram_limit_mb', 0) else ''}</b>",
        f"├ 📍 Measurement: <b>{html.escape(str(stats.get('ram_source', 'unknown')))}</b>",
        f"├ 📈 Usage against limit: <b>{stats.get('ram_limit_percent', 0):.1f}%</b>",
        f"└ 🚦 Status: <b>{'DISABLED' if not stats.get('ram_limit_mb') else ('PAUSED — waiting for RAM to fall' if stats.get('ram_paused') else 'ACTIVE')}</b>",
        "",
        "<code>━━━━━━━━━━━━━━━━━━━━</code>",
        "<i>🔄 Tap refresh for the latest snapshot.</i>",
    ])


def _system_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh system stats", callback_data="system_refresh")]
    ])


async def setram_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args or len(context.args) != 1:
        await update.message.reply_text("Usage: /setram 1024\nUse /setram 0 to disable RAM protection.")
        return
    try:
        limit_mb = int(context.args[0])
        ram_guard.set_limit(limit_mb)
        await ram_guard.check()
    except (ValueError, OSError) as exc:
        await update.message.reply_text(f"⚠️ Invalid RAM limit: {html.escape(str(exc))}")
        return
    if limit_mb == 0:
        await update.message.reply_text("🛡️ RAM protection disabled.")
    else:
        await update.message.reply_text(f"🛡️ RAM protection set to <b>{limit_mb} MB</b>. New downloads pause at 90% and resume at 80%.", parse_mode="HTML")


async def system_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        stats = await _collect_system_stats()
        await update.message.reply_text(
            _render_system_stats(stats), parse_mode="HTML", reply_markup=_system_keyboard()
        )
    except Exception as exc:
        log.exception("Could not collect system usage")
        await update.message.reply_text(
            f"⚠️ Could not read system metrics: {html.escape(str(exc)[:200])}"
        )


async def refresh_system_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    await _answer_callback_safely(query, "Refreshing CPU and RAM…")
    try:
        stats = await _collect_system_stats()
        await query.edit_message_text(
            _render_system_stats(stats), parse_mode="HTML", reply_markup=_system_keyboard()
        )
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            log.warning("Could not update system monitor message: %s", exc)
    except Exception:
        log.exception("Could not refresh system usage")


async def _answer_callback_safely(query, text: str, *, show_alert: bool = False):
    """Acknowledge a Telegram callback without allowing expired queries to crash the handler."""
    try:
        await query.answer(text, show_alert=show_alert)
    except BadRequest as exc:
        message = str(exc).lower()
        if "query is too old" in message or "query_id_invalid" in message or "query id is invalid" in message:
            log.debug("Ignoring expired callback query")
            return
        log.warning("Could not answer callback query: %s", exc)
    except TelegramError:
        log.exception("Could not answer callback query")


async def refresh_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    jobs = context.application.bot_data.get("active_statuses", {})
    message = query.message
    job = jobs.get(message.message_id) if message else None
    if not job:
        await _answer_callback_safely(query, "This job is no longer active.", show_alert=True)
        return
    if job.get("finished") or job["state"].get("phase") in {"finished", "failed"}:
        await _answer_callback_safely(query, "This transfer is already finished.", show_alert=True)
        return
    if query.from_user.id != job["owner_id"]:
        await _answer_callback_safely(query, "Only the person who started this job can refresh it.", show_alert=True)
        return
    changed = await _edit_status(context, job, force=True)
    await _answer_callback_safely(
        query,
        "Status refreshed." if changed else "Status was refreshed recently. Try again in a moment."
    )


async def _cancel_tasks(user_id: int | None = None):
    targets = []
    for owner, tasks in list(active_processes.items()):
        if user_id is not None and owner != user_id:
            continue
        for task in list(tasks):
            if task is not asyncio.current_task() and not task.done():
                task.cancel()
                targets.append(task)
    if targets:
        await asyncio.gather(*targets, return_exceptions=True)
    return len(targets)


async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    count = await _cancel_tasks(update.effective_user.id)
    await update.message.reply_text("Cancellation requested." if count else "You have no active process.")


async def cancel_all_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    count = await _cancel_tasks()
    await update.message.reply_text(f"Cancellation requested for {count} process(es)." if count else "No active processes.")


async def cancel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    if query.data == "job_cancel_all":
        await _answer_callback_safely(query, "Cancelling all active processes.", show_alert=True)
        await _cancel_tasks()
        return
    if query.data == "job_cancel_user":
        await _answer_callback_safely(query, "Cancelling your active process(es).", show_alert=True)
        await _cancel_tasks(query.from_user.id)
        return
    job = context.application.bot_data.get("active_statuses", {}).get(query.message.message_id if query.message else -1)
    if not job or job.get("finished"):
        await _answer_callback_safely(query, "This process is no longer active.", show_alert=True)
        return
    if query.from_user.id != job["owner_id"]:
        await _answer_callback_safely(query, "Only the process owner can cancel it.", show_alert=True)
        return
    task = job.get("task")
    if task and not task.done():
        await _answer_callback_safely(query, "Cancellation requested.", show_alert=True)
        task.cancel()
    else:
        await _answer_callback_safely(query, "This process is no longer running.", show_alert=True)


async def _publish_upload_channel(context: ContextTypes.DEFAULT_TYPE, user_id: int, result, thumbnail: bytes | None = None, metadata: dict | None = None, *, channel: dict | None) -> bool | None:
    """Publish to the configured channel; return None only when no channel is configured."""
    if not channel:
        return None
    try:
        chat_id = int(channel["channel_id"])
        title = (metadata or {}).get("media_title") or result.name
        duration = (metadata or {}).get("duration")
        header = '<a href="https://t.me/lokidevx">☁️ DEVX</a> · <b>FILENEXT VIDEO</b>'
        lines = [header, "", f"🎬 <b>{html.escape(str(title))}</b>"]
        formatted_duration = _fmt_duration(duration)
        if formatted_duration:
            lines.append(f"⏱ {html.escape(formatted_duration)}")
        lines.extend(["", f"🔗 {html.escape(result.share_url)}"])
        post = "\n".join(lines)
        if thumbnail:
            await context.bot.send_photo(
                chat_id=chat_id, photo=BytesIO(thumbnail), caption=post[:1024], parse_mode="HTML"
            )
        else:
            log.warning("No thumbnail available for channel post; sending text fallback to channel for user %s", user_id)
            await context.bot.send_message(chat_id=chat_id, text=post, parse_mode="HTML", disable_web_page_preview=True)
        log.info("Published FileNext %s post to configured channel %s for user %s",
                 "thumbnail" if thumbnail else "text fallback", chat_id, user_id)
        return True
    except Exception:
        log.exception("Could not publish FileNext result to the user's configured upload channel")
        return False


async def _send_result_to_user(context, chat_id: int, thumbnail: bytes | None, caption: str, *, label: str):
    """Send a result preview to the user only when no upload channel is configured."""
    if thumbnail:
        try:
            await context.bot.send_photo(
                chat_id=chat_id, photo=BytesIO(thumbnail),
                caption=caption[:1024], parse_mode="HTML",
            )
            return
        except Exception:
            log.exception("%s thumbnail preview failed", label)
    await context.bot.send_message(
        chat_id=chat_id, text=caption,
        parse_mode="HTML", disable_web_page_preview=True,
    )


async def _configure_channel(update: Update, context: ContextTypes.DEFAULT_TYPE, *, telegram: bool, target_override: str | None = None):
    if not pipeline or not pipeline.duplicates.configured:
        await update.message.reply_text("Persistent channel settings require DATABASE_URL.")
        return
    message = update.message
    command = "/settgchannel" if telegram else "/setchannel"
    kind = "Telegram video" if telegram else "FileNext link"
    chat = None
    forwarded = getattr(message, "reply_to_message", None) or message
    origin = getattr(forwarded, "forward_origin", None)
    forwarded_chat = getattr(origin, "chat", None)
    if forwarded_chat is not None:
        chat = forwarded_chat
    elif target_override is not None or (context.args and len(context.args) == 1):
        target = (target_override if target_override is not None else context.args[0]).strip()
        try:
            chat = await context.bot.get_chat(int(target) if target.lstrip("-").isdigit() else target)
        except (ValueError, TelegramError) as exc:
            await message.reply_text(f"Could not access that channel: {str(exc)[:250]}")
            return
    else:
        await message.reply_text(f"Use {command} @username or {command} -1001234567890. You can also forward a channel post and reply to it with {command}. Make the bot a channel admin first.")
        return
    if chat.type != "channel":
        await message.reply_text("Please choose a Telegram channel, not a group or private chat.")
        return
    try:
        await context.bot.send_message(chat_id=chat.id, text=f"✅ {kind} channel connected.", disable_web_page_preview=True)
        setter = pipeline.duplicates.set_telegram_channel if telegram else pipeline.duplicates.set_upload_channel
        await setter(update.effective_user.id, int(chat.id), chat.title or str(chat.id), getattr(chat, "username", None))
        label = f"@{chat.username}" if getattr(chat, "username", None) else str(chat.id)
        await message.reply_text(f"✅ {kind} channel saved: <b>{html.escape(label)}</b>", parse_mode="HTML")
        context.application.bot_data.get("pending_channel_setup", {}).pop(update.effective_user.id, None)
    except Exception as exc:
        log.exception("Could not configure upload channel")
        await message.reply_text("Could not save channel. Check bot admin permissions.\n" + f"<code>{html.escape(str(exc)[:220])}</code>", parse_mode="HTML")


async def setchannel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _configure_channel(update, context, telegram=False)


async def settgchannel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _configure_channel(update, context, telegram=True)


def _channel_label(channel):
    if not channel:
        return "Private chat"
    label = f"@{channel['channel_username']}" if channel.get("channel_username") else str(channel["channel_id"])
    return f"{html.escape(channel['channel_title'])} (<code>{html.escape(label)}</code>)"


async def _channels_panel(user_id: int):
    if not pipeline or not pipeline.duplicates.configured:
        return "DATABASE_URL is required for channel settings.", _back_keyboard()
    fn = await pipeline.duplicates.get_upload_channel(user_id)
    tg = await pipeline.duplicates.get_telegram_channel(user_id)
    text = (
        "<b>📢 UPLOAD CHANNELS</b>\n\n"
        f"☁️ FileNext links: {_channel_label(fn)}\n"
        f"📤 Telegram videos: {_channel_label(tg)}\n\n"
        "Choose a channel below to connect or change it."
    )
    markup = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Set FileNext", callback_data="menu:set_fn_channel"),
         InlineKeyboardButton("➕ Set Telegram", callback_data="menu:set_tg_channel")],
        [InlineKeyboardButton("🗑 Remove FileNext", callback_data="menu:removechannel"),
         InlineKeyboardButton("🗑 Remove Telegram", callback_data="menu:removetgchannel")],
        [InlineKeyboardButton("📤 Upload destination", callback_data="menu:destination")],
        [InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")],
    ])
    return text, markup


async def channel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text, markup = await _channels_panel(update.effective_user.id)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


async def removechannel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    removed = bool(pipeline and pipeline.duplicates.configured and await pipeline.duplicates.remove_upload_channel(update.effective_user.id))
    await update.message.reply_text("✅ FileNext channel removed." if removed else "No FileNext channel configured.")


async def removetgchannel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    removed = bool(pipeline and pipeline.duplicates.configured and await pipeline.duplicates.remove_telegram_channel(update.effective_user.id))
    await update.message.reply_text("✅ Telegram channel removed. Videos will go to your private chat." if removed else "No Telegram channel configured.")


DESTINATION_LABELS = {"filenext": "☁️ FileNext only", "telegram": "📤 Telegram only", "both": "🔄 Both FileNext + Telegram"}


async def _destination_panel(user_id: int):
    if not pipeline or not pipeline.duplicates.configured:
        return "DATABASE_URL is required to save upload destinations.", _back_keyboard()
    mode = await pipeline.duplicates.get_upload_destination(user_id)
    channel = await pipeline.duplicates.get_upload_channel(user_id)
    tg_channel = await pipeline.duplicates.get_telegram_channel(user_id)
    status = "Ready" if telegram_uploader and telegram_uploader.started else "Not connected"
    separate_thumbnail = await pipeline.duplicates.get_separate_thumbnail(user_id)
    text = (
        "<b>📤 UPLOAD DESTINATION</b>\n\n"
        f"Current: <b>{DESTINATION_LABELS[mode]}</b>\n"
        f"☁️ FileNext: {_channel_label(channel)}\n"
        f"📤 Telegram: {_channel_label(tg_channel)}\n"
        f"WZGram: <b>{status}</b>\n"
        f"🖼 Separate thumbnail: <b>{'ON' if separate_thumbnail else 'OFF'}</b>\n\n"
        "Choose where future videos should be uploaded."
    )
    rows = [[InlineKeyboardButton(("✅ " if mode == value else "") + label,
                                  callback_data=f"menu:destination_{value}")]
            for value, label in DESTINATION_LABELS.items()]
    rows.append([InlineKeyboardButton("🖼 Thumbnail: " + ("ON ✅" if separate_thumbnail else "OFF"), callback_data="menu:thumbnail_" + ("off" if separate_thumbnail else "on"))])
    rows.append([InlineKeyboardButton("📢 Upload channel", callback_data="menu:channel"),
                 InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")])
    return text, InlineKeyboardMarkup(rows)


async def _set_destination(user_id: int, mode: str):
    if not pipeline or not pipeline.duplicates.configured:
        raise RuntimeError("DATABASE_URL is required to save upload destinations.")
    if mode in {"telegram", "both"} and not (telegram_uploader and telegram_uploader.started):
        raise RuntimeError("WZGram is not connected. Check API_ID and API_HASH and restart the bot.")
    await pipeline.duplicates.set_upload_destination(user_id, mode)


async def destination_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if context.args:
        mode = context.args[0].lower()
        if mode not in DESTINATION_LABELS:
            await update.message.reply_text("Usage: /destination filenext, /destination telegram, or /destination both")
            return
        try:
            await _set_destination(update.effective_user.id, mode)
        except RuntimeError as exc:
            await update.message.reply_text(str(exc))
            return
    text, markup = await _destination_panel(update.effective_user.id)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


async def thumbnail_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not pipeline or not pipeline.duplicates.configured:
        await update.message.reply_text("DATABASE_URL is required to save thumbnail settings.")
        return
    value = context.args[0].lower() if context.args else "status"
    if value in {"on", "off"}:
        await pipeline.duplicates.set_separate_thumbnail(update.effective_user.id, value == "on")
    elif value != "status":
        await update.message.reply_text("Usage: /thumbnail on, /thumbnail off, or /thumbnail")
        return
    text, markup = await _destination_panel(update.effective_user.id)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


async def telegram_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Legacy switch: on means both, off means FileNext only."""
    value = context.args[0].lower() if context.args else "status"
    if value in {"on", "enable", "enabled", "off", "disable", "disabled"}:
        mode = "both" if value in {"on", "enable", "enabled"} else "filenext"
        try:
            await _set_destination(update.effective_user.id, mode)
        except RuntimeError as exc:
            await update.message.reply_text(str(exc))
            return
    elif value not in {"status", "show"}:
        await update.message.reply_text("Usage: /telegram on, /telegram off, or /destination")
        return
    text, markup = await _destination_panel(update.effective_user.id)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


def _duration_seconds(value) -> int | None:
    formatted = _fmt_duration(value)
    if formatted and re.fullmatch(r"\d+(?::\d{2}){1,2}", formatted):
        return sum(int(part) * (60 ** index) for index, part in enumerate(reversed(formatted.split(":"))))
    return None


def _telegram_callback(context, chat_id: int, job: dict, *, separate_thumbnail: bool = False):
    async def deliver(path, media, result, thumbnail):
        if not telegram_uploader or not telegram_uploader.started:
            raise RuntimeError("WZGram is not connected.")
        duration = _fmt_duration(media.duration)
        caption = (
            '<a href="https://t.me/lokidevx">☁️ DEVX</a> · <b>TELEGRAM VIDEO</b>\n\n'
            f'🎬 <b>{html.escape(str(media.title))}</b>'
            + (f'\n⏱ {html.escape(duration)}' if duration else '')
            + (f'\n\n🔗 {html.escape(result.share_url)}' if result.share_url else '')
        )
        started = time.monotonic()
        def progress(current: int, total: int):
            speed = current / max(time.monotonic() - started, 0.01)
            job["state"].update(
                phase="telegram_upload", bytes_done=current, bytes_total=total,
                speed=speed, eta=(total-current)/speed if speed else None,
                message="Uploading video to Telegram…",
            )
        await telegram_uploader.send_video(
            chat_id, path, caption=caption,
            thumb=thumbnail, duration=_duration_seconds(media.duration),
            progress=progress,
        )
        if separate_thumbnail:
            try:
                job["state"].update(message="Sending separate thumbnail…")
                await telegram_uploader.send_thumbnail(chat_id, path, caption=caption, thumb=thumbnail)
            except Exception:
                # The video is already delivered. Do not retry/repost it because a photo failed.
                log.exception("Separate Telegram thumbnail upload failed")
                job["state"]["last_error"] = "Video delivered; separate thumbnail could not be sent."
    return deliver


async def _process_selected(context, user_id: int, job: dict, url: str, progress):
    # Snapshot selection per item. A change applies to the next item, not mid-transfer.
    mode = await pipeline.duplicates.get_upload_destination(user_id)
    channel = await pipeline.duplicates.get_upload_channel(user_id)
    job["upload_channel"] = channel
    job["state"]["destination"] = DESTINATION_LABELS[mode]
    tg_channel = await pipeline.duplicates.get_telegram_channel(user_id) if mode in {"telegram", "both"} else None
    target = int(tg_channel["channel_id"]) if tg_channel else int(user_id)
    if mode in {"telegram", "both"}:
        if not telegram_uploader or not telegram_uploader.started:
            raise RuntimeError("WZGram is not connected. Check API_ID and API_HASH.")
        separate_thumbnail = await pipeline.duplicates.get_separate_thumbnail(user_id)
        callback = _telegram_callback(context, target, job, separate_thumbnail=separate_thumbnail)
    else:
        callback = None
    return await pipeline.process_with_thumbnail(
        url, progress_callback=progress, telegram_upload_callback=callback,
        destination=mode, telegram_chat_id=target if callback else None,
    )


# Persistent shortcuts send ordinary text; intercept them before the URL/count handler.
REPLY_ROWS = [
    [("⬇️ Download", "download"), ("🕷 Collection", "collection")],
    [("▶️ ADL", "adl"), ("🛑 Stop ADL", "stopadl")],
    [("📋 Live jobs", "jobs"), ("🖥 System", "system")],
    [("📤 Destination", "destination"), ("📢 Channels", "channel")],
    [("🖼 Thumbnail", "destination"), ("⚙️ Settings", "settings")],
    [("🛑 Cancel", "cancelmine"), ("🏠 Menu", "home")],
]
REPLY_ACTIONS = {label: action for row in REPLY_ROWS for label, action in row}
REPLY_PATTERN = re.compile(r"^(?:" + "|".join(re.escape(label) for label in REPLY_ACTIONS) + r")$")


def _reply_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [[label for label, _ in row] for row in REPLY_ROWS],
        resize_keyboard=True, is_persistent=True, one_time_keyboard=False,
        input_field_placeholder="Send a video URL or choose an action",
    )


def _main_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⬇️ Download video", callback_data="menu:download"),
         InlineKeyboardButton("🕷 Collection", callback_data="menu:collection")],
        [InlineKeyboardButton("🎲 Random upload (ADL)", callback_data="menu:adl"),
         InlineKeyboardButton("📋 Live jobs", callback_data="menu:jobs")],
        [InlineKeyboardButton("🖥 System monitor", callback_data="menu:system"),
         InlineKeyboardButton("📢 Channels", callback_data="menu:channel")],
        [InlineKeyboardButton("📤 Upload destination", callback_data="menu:destination")],
        [InlineKeyboardButton("⚙️ Settings & controls", callback_data="menu:settings"),
         InlineKeyboardButton("❔ Help", callback_data="menu:help")],
    ])


def _back_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")]])


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    _clear_pending_inputs(context, update.effective_user.id)
    await update.message.reply_text(
        "<b>⚡ FILENEXT CONTROL CENTER</b>\n"
        "<code>━━━━━━━━━━━━━━━━━━━━</code>\n"
        "Choose a shortcut below or send a supported video or collection URL.",
        parse_mode="HTML", reply_markup=_reply_keyboard(),
    )


async def reply_menu_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    action = REPLY_ACTIONS.get(update.message.text.strip())
    if action is None:
        return
    text, markup = await _menu_page(action, update.effective_user.id, context)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=markup)


async def menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    await _answer_callback_safely(query, "Opening menu…")
    action = query.data.split(":", 1)[1]
    if action == "adl_start":
        await adl_command(update, context)
        return
    text, markup = await _menu_page(action, query.from_user.id, context)
    try:
        await query.edit_message_text(text, parse_mode="HTML", reply_markup=markup)
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


def _clear_pending_inputs(context, user_id: int):
    data = context.application.bot_data
    data.get("pending_channel_setup", {}).pop(user_id, None)
    pending = data.get("pending_collection_counts", {}).pop(user_id, None)
    if pending:
        data.get("collection_choices", {}).pop(pending.get("selection_message_id"), None)


async def _menu_page(action: str, user_id: int, context: ContextTypes.DEFAULT_TYPE):
    if action in {"home", "download", "collection", "cancelmine", "channel", "set_fn_channel", "set_tg_channel"}:
        _clear_pending_inputs(context, user_id)
    if action == "home":
        text = "<b>⚡ FILENEXT CONTROL CENTER</b>\n<code>━━━━━━━━━━━━━━━━━━━━</code>\nChoose an action below."
        markup = _main_menu_keyboard()
    elif action == "download":
        text = "<b>⬇️ DOWNLOAD VIDEO</b>\n\nSend a direct video URL or a supported video-page URL in this chat. I’ll show live download and upload progress here."
        markup = _back_keyboard()
    elif action == "collection":
        text = "<b>🕷 COLLECTION MODE</b>\n\nSend a VePorn category or pornstar page URL. I’ll scan it first, show the number of videos found, then let you choose <b>Download all</b> or a custom count."
        markup = _back_keyboard()
    elif action == "adl":
        task = context.application.bot_data.get("adl_tasks", {}).get(user_id)
        running = bool(task and not task.done())
        text = ("<b>🎲 RANDOM UPLOAD LOOP</b>\n\n🟢 ADL is currently running." if running else
                "<b>🎲 RANDOM UPLOAD LOOP</b>\n\n⚪ ADL is stopped.\n\nADL randomly selects videos from the single VePorn /videos feed page and uploads one at a time.\n\nTap Start ADL to begin.")
        rows = [[InlineKeyboardButton("🛑 Stop ADL", callback_data="menu:stopadl")]] if running else [[InlineKeyboardButton("▶️ Start ADL", callback_data="menu:adl_start")]]
        rows.append([InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")])
        markup = InlineKeyboardMarkup(rows)
    elif action == "stopadl":
        task = context.application.bot_data.get("adl_tasks", {}).get(user_id)
        if task and not task.done():
            task.cancel()
            text = "<b>🛑 ADL stop requested.</b> The current operation is being cancelled."
        else:
            text = "ADL is not running."
        markup = _back_keyboard()
    elif action == "jobs":
        jobs = context.application.bot_data.get("active_statuses", {})
        active = [j for j in jobs.values() if j.get("owner_id") == user_id and not j.get("finished")]
        text = "<b>📋 LIVE JOBS</b>\n\n" + (f"🟢 You have <b>{len(active)}</b> active transfer(s)." if active else "No active transfers right now.")
        rows = []
        if active:
            rows.append([InlineKeyboardButton("🛑 Cancel my jobs", callback_data="menu:cancelmine")])
        rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="menu:jobs"), InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")])
        markup = InlineKeyboardMarkup(rows)
    elif action == "cancelmine":
        count = await _cancel_tasks(user_id)
        text = f"🛑 Cancellation requested for {count} process(es)." if count else "No active processes."
        markup = _back_keyboard()
    elif action == "system":
        stats = await _collect_system_stats()
        text = _render_system_stats(stats)
        markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 Refresh", callback_data="system_refresh")],
            [InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")],
        ])
    elif action == "channel":
        text, markup = await _channels_panel(user_id)
    elif action in {"set_fn_channel", "set_tg_channel"}:
        context.application.bot_data.setdefault("pending_channel_setup", {})[user_id] = action == "set_tg_channel"
        kind = "Telegram video" if action == "set_tg_channel" else "FileNext link"
        text = f"<b>📢 SET {kind.upper()} CHANNEL</b>\n\nSend a channel ID (starting with -100), @username, or forward a post from the channel. Make sure the bot is a channel admin."
        markup = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel setup", callback_data="menu:channel")]])
    elif action == "destination":
        text, markup = await _destination_panel(user_id)
    elif action in {"thumbnail_on", "thumbnail_off"}:
        if pipeline and pipeline.duplicates.configured:
            await pipeline.duplicates.set_separate_thumbnail(user_id, action == "thumbnail_on")
        text, markup = await _destination_panel(user_id)
    elif action.startswith("destination_") or action in {"telegram_on", "telegram_off"}:
        mode = {"telegram_on": "both", "telegram_off": "filenext"}.get(action, action.removeprefix("destination_"))
        if mode not in DESTINATION_LABELS:
            text, markup = "Unknown destination.", _back_keyboard()
        else:
            try:
                await _set_destination(user_id, mode)
                text, markup = await _destination_panel(user_id)
            except RuntimeError as exc:
                text, markup = html.escape(str(exc)), _back_keyboard()
    elif action in {"removechannel", "removetgchannel"}:
        if pipeline and pipeline.duplicates.configured:
            remover = pipeline.duplicates.remove_telegram_channel if action == "removetgchannel" else pipeline.duplicates.remove_upload_channel
            await remover(user_id)
        text, markup = await _channels_panel(user_id)
    elif action == "settings":
        text = "<b>⚙️ SETTINGS & CONTROLS</b>\n\n/setram MB — configure RAM protection\n/destination — choose upload destination\n/thumbnail — configure separate Telegram photo\n/setchannel — set FileNext link channel\n/settgchannel — set Telegram video channel\n/removechannel — remove FileNext channel\n/removetgchannel — remove Telegram channel\n/cancel — cancel your processes\n/cancelall — cancel all users’ processes"
        markup = InlineKeyboardMarkup([
            [InlineKeyboardButton("📤 Destination & thumbnail", callback_data="menu:destination")],
            [InlineKeyboardButton("📢 Channels", callback_data="menu:channel"), InlineKeyboardButton("🖥 System", callback_data="menu:system")],
            [InlineKeyboardButton("🛑 Cancel my jobs", callback_data="menu:cancelmine")],
            [InlineKeyboardButton("⬅️ Main menu", callback_data="menu:home")],
        ])
    elif action == "help":
        text = "<b>❔ HELP</b>\n\n• Send a video URL for a single upload.\n• Send a category/pornstar URL to scan a collection.\n• Use ADL for continuous random uploads.\n• Open Live jobs to cancel your active work.\n• System monitor shows CPU, RAM and RAM guard status."
        markup = _back_keyboard()
    else:
        text, markup = "Unknown menu action.", _back_keyboard()
    return text, markup


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "<b>FileNext Help</b>\nSend a video URL to upload it, or a collection URL to scan and choose videos. Use the buttons in /start for navigation and controls.",
        parse_mode="HTML", reply_markup=_main_menu_keyboard(),
    )


async def _collection_keyboard(message_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⬇️ Download all", callback_data=f"collection_all:{message_id}")],
        [InlineKeyboardButton("🎯 Custom video count", callback_data=f"collection_custom:{message_id}")],
    ])


async def _send_collection_status(context, chat_id: int, urls: list[str], page_count: int):
    message = await context.bot.send_message(
        chat_id=chat_id,
        text=(
            "<b>🕷 COLLECTION READY</b>\n\n"
            f"📄 Pages available: <b>{page_count}</b>\n"
            f"🎬 Videos found: <b>{len(urls)}</b>\n\n"
            "Choose how many videos to download."
        ),
        parse_mode="HTML",
        reply_markup=await _collection_keyboard(0),
    )
    # Callback data uses the actual message ID so each selection is tied to this scan.
    await message.edit_reply_markup(reply_markup=InlineKeyboardMarkup([
        [InlineKeyboardButton("⬇️ Download all", callback_data=f"collection_all:{message.message_id}")],
        [InlineKeyboardButton("🎯 Custom video count", callback_data=f"collection_custom:{message.message_id}")],
    ]))
    context.application.bot_data.setdefault("collection_choices", {})[message.message_id] = {
        "chat_id": chat_id, "urls": urls, "page_count": page_count,
        "created_at": time.monotonic(),
    }
    return message


async def _run_collection_download(context, *, chat_id: int, user_id: int, urls: list[str]):
    current_task = asyncio.current_task()
    active_processes.setdefault(user_id, set()).add(current_task)
    current_task.add_done_callback(lambda task: active_processes.get(user_id, set()).discard(task))
    lock = user_locks.setdefault(user_id, asyncio.Lock())
    if lock.locked():
        await context.bot.send_message(chat_id=chat_id, text="You already have a job running. Please wait for it to finish.")
        return
    job = {
        "chat_id": chat_id, "message_id": 0, "owner_id": user_id,
        "collection": True, "finished": False, "last_edit": 0.0, "task": current_task,
        "state": {"phase": "queued", "message": "Waiting for the downloader…",
                  "pages": 0, "discovered": len(urls), "uploaded": 0, "duplicates": 0, "failed": 0},
    }
    status = await context.bot.send_message(chat_id=chat_id, text=_render(job), parse_mode="HTML", reply_markup=_keyboard())
    job["message_id"] = status.message_id
    jobs = context.application.bot_data.setdefault("active_statuses", {})
    jobs[status.message_id] = job
    refresh_task = asyncio.create_task(_auto_refresh(context, job))

    async def progress(data: dict):
        job["state"].update(data)

    try:
        async with lock:
            async with global_job:
                for index, video_url in enumerate(urls, 1):
                    state = job["state"]
                    try:
                        state.update(phase="extracting", message=f"Extracting video {index} of {len(urls)}")
                        if ram_guard.paused:
                            state.update(phase="paused_ram", message="RAM limit reached; waiting for memory to fall below 80%.")
                        await ram_guard.wait_until_allowed()
                        result, thumbnail = await _process_selected(context, user_id, job, video_url, progress)
                        if result.duplicate:
                            state["duplicates"] = state.get("duplicates", 0) + 1
                            state.update(phase="crawling", message=f"Duplicate skipped {index} of {len(urls)}")
                            caption_title = f"<b>♻️ Duplicate skipped ({index}/{len(urls)})</b>"
                        else:
                            state["uploaded"] = state.get("uploaded", 0) + 1
                            state.update(phase="crawling", message=f"Uploaded {index} of {len(urls)}")
                            caption_title = f"<b>✅ Upload complete ({index}/{len(urls)})</b>"
                        if not result.share_url:
                            continue
                        caption = (
                            f"{caption_title}\n\n"
                            f"<b>File:</b> <code>{html.escape(result.name)}</code>\n"
                            f"<b>Size:</b> {_fmt_size(result.size)}\n<b>FileNext:</b> {result.share_url}"
                        )
                        channel_result = await _publish_upload_channel(
                            context, user_id, result, thumbnail, state, channel=job["upload_channel"]
                        )
                        if channel_result is None:
                            await _send_result_to_user(
                                context, chat_id, thumbnail, caption, label="Collection"
                            )
                        elif channel_result is False:
                            log.error("Collection result was not delivered: configured channel publish failed.")
                    except Exception as item_exc:
                        log.exception("Collection item failed: %s", video_url)
                        state["failed"] = state.get("failed", 0) + 1
                        state["last_error"] = str(item_exc)[:180]
                job["state"].update(
                    phase="finished",
                    message=f"Collection complete • {job['state'].get('uploaded', 0)} uploaded • {job['state'].get('failed', 0)} failed",
                )
    except asyncio.CancelledError:
        job["state"].update(phase="cancelled", message="Process cancelled by user")
        raise
    except Exception as exc:
        log.exception("Collection download failed")
        job["state"].update(phase="failed", message="Collection download failed", last_error=str(exc)[:300])
    finally:
        job["finished"] = True
        wait = MIN_EDIT_INTERVAL - (time.monotonic() - job["last_edit"])
        if wait > 0:
            await asyncio.sleep(wait)
        await _edit_status(context, job, force=True)
        refresh_task.cancel()
        await asyncio.gather(refresh_task, return_exceptions=True)


async def collection_choice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    try:
        action, raw_id = query.data.split(":", 1)
        message_id = int(raw_id)
    except (ValueError, AttributeError):
        await _answer_callback_safely(query, "Invalid collection selection.", show_alert=True)
        return
    choices = context.application.bot_data.get("collection_choices", {})
    choice = choices.get(message_id)
    if not choice:
        await _answer_callback_safely(query, "This collection selection has expired.", show_alert=True)
        return
    if query.from_user.id in user_locks and user_locks[query.from_user.id].locked():
        await _answer_callback_safely(query, "You already have a job running.", show_alert=True)
        return
    urls = choice["urls"]
    if action == "collection_custom":
        context.application.bot_data.setdefault("pending_collection_counts", {})[query.from_user.id] = {
            **choice, "selection_message_id": message_id,
        }
        await _answer_callback_safely(query, "Send the number of videos you want.")
        await query.message.reply_text(
            f"🎯 Send a number from 1 to {len(urls)}.\n"
            "Example: <code>25</code>",
            parse_mode="HTML",
        )
        return
    if action == "collection_all":
        context.application.bot_data.get("collection_choices", {}).pop(message_id, None)
        await _answer_callback_safely(query, f"Starting all {len(urls)} videos.")
        await query.message.edit_reply_markup(reply_markup=None)
        asyncio.create_task(_run_collection_download(
            context, chat_id=choice["chat_id"], user_id=query.from_user.id, urls=urls,
        ))


async def handle_url(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message:
        return
    setup = context.application.bot_data.get("pending_channel_setup", {})
    user_id = update.effective_user.id
    if user_id in setup:
        text = (update.message.text or "").strip()
        forwarded_chat = getattr(getattr(update.message, "forward_origin", None), "chat", None)
        if forwarded_chat is None and not re.fullmatch(r"(?:-100\d+|@[A-Za-z0-9_]+)", text):
            await update.message.reply_text("Send a channel ID, @username, or forwarded channel post. Tap Menu to cancel.")
            return
        await _configure_channel(update, context, telegram=setup[user_id], target_override=text)
        return
    if not update.message.text:
        return
    current_task = asyncio.current_task()
    if any(task is not current_task and not task.done() for task in active_processes.get(update.effective_user.id, ())):
        await update.message.reply_text("You already have an active process. Use Live jobs or Cancel.")
        return
    active_processes.setdefault(update.effective_user.id, set()).add(current_task)
    current_task.add_done_callback(lambda task: active_processes.get(update.effective_user.id, set()).discard(task))
    user_id = update.effective_user.id
    text = update.message.text.strip()

    pending = context.application.bot_data.get("pending_collection_counts", {}).get(user_id)
    if pending:
        try:
            count = int(text)
        except ValueError:
            await update.message.reply_text("Please send a whole number, for example 25.")
            return
        total = len(pending["urls"])
        if count < 1 or count > total:
            await update.message.reply_text(f"Choose a number between 1 and {total}.")
            return
        context.application.bot_data["pending_collection_counts"].pop(user_id, None)
        context.application.bot_data.get("collection_choices", {}).pop(pending["selection_message_id"], None)
        await update.message.reply_text(f"✅ Selected {count} of {total} videos. Starting download…")
        asyncio.create_task(_run_collection_download(
            context, chat_id=pending["chat_id"], user_id=user_id, urls=pending["urls"][:count],
        ))
        return

    lock = user_locks.setdefault(user_id, asyncio.Lock())
    if lock.locked():
        await update.message.reply_text("You already have a job running. Please wait for it to finish.")
        return
    url = text
    if not url.startswith(("http://", "https://")):
        await update.message.reply_text("Please send a valid HTTP(S) video URL.")
        return

    if VePornExtractor.is_collection_url(url):
        async with lock:
            scan = await update.message.reply_text(
                "🕷 Scanning collection pages…\n\nNo downloads will start until you choose an option.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🛑 Cancel scan", callback_data="job_cancel_user")],
                    [InlineKeyboardButton("🛑 Cancel ALL processes", callback_data="job_cancel_all")],
                ]),
            )
            urls, page_count = [], 0
            last_edit = 0.0
            try:
                async for page_number, page_urls in pipeline.iter_collection_pages(url):
                    page_count = page_number
                    urls.extend(page_urls)
                    now = time.monotonic()
                    if now - last_edit >= AUTO_REFRESH_SECONDS:
                        await scan.edit_text(
                            f"🕷 <b>Scanning collection…</b>\n\n"
                            f"📄 Pages scanned: <b>{page_count}</b>\n"
                            f"🎬 Videos found: <b>{len(urls)}</b>\n\n"
                            "No downloads have started.",
                            parse_mode="HTML",
                        )
                        last_edit = now
                if not urls:
                    await scan.edit_text("No videos were found in this collection.")
                    return
                await scan.edit_text(
                    f"🕷 <b>COLLECTION SCAN COMPLETE</b>\n\n"
                    f"📄 Pages available: <b>{page_count}</b>\n"
                    f"🎬 Videos found: <b>{len(urls)}</b>\n\n"
                    "Choose how many videos to download.",
                    parse_mode="HTML",
                    reply_markup=InlineKeyboardMarkup([
                        [InlineKeyboardButton("⬇️ Download all", callback_data=f"collection_all:{scan.message_id}")],
                        [InlineKeyboardButton("🎯 Custom video count", callback_data=f"collection_custom:{scan.message_id}")],
                    ]),
                )
                context.application.bot_data.setdefault("collection_choices", {})[scan.message_id] = {
                    "chat_id": update.effective_chat.id, "urls": urls,
                    "page_count": page_count, "created_at": time.monotonic(),
                }
            except asyncio.CancelledError:
                await scan.edit_text("🛑 Collection scan cancelled.")
                raise
            except Exception as exc:
                log.exception("Collection scan failed")
                await scan.edit_text(f"Collection scan failed: {html.escape(str(exc)[:300])}")
        return

    job = {"chat_id": update.effective_chat.id, "message_id": 0, "owner_id": user_id,
           "collection": False, "finished": False, "last_edit": 0.0, "task": current_task,
           "state": {"phase": "queued", "message": "Waiting for the downloader…"}}
    status = await update.message.reply_text(_render(job), parse_mode="HTML", reply_markup=_keyboard())
    job["message_id"] = status.message_id
    jobs = context.application.bot_data.setdefault("active_statuses", {})
    jobs[status.message_id] = job
    if len(jobs) > 50:
        for old_id in list(jobs)[:-50]:
            jobs.pop(old_id, None)
    refresh_task = asyncio.create_task(_auto_refresh(context, job))

    async def progress(data: dict):
        job["state"].update(data)

    try:
        async with lock:
            async with global_job:
                if ram_guard.paused:
                    job["state"].update(phase="paused_ram", message="RAM limit reached; waiting for memory to fall below 80%.")
                await ram_guard.wait_until_allowed()
                job["state"].update(phase="extracting", message="Extracting metadata…")
                await context.bot.send_chat_action(chat_id=update.effective_chat.id, action=ChatAction.TYPING)
                result, thumbnail = await _process_selected(context, user_id, job, url, progress)
                job["state"].update(
                    phase="finished",
                    message="Duplicate detected — existing delivery reused" if result.duplicate else "Upload complete",
                )
                if not result.share_url:
                    return
                caption_title = "<b>♻️ Duplicate detected — existing upload reused</b>" if result.duplicate else "<b>✅ Upload complete</b>"
                caption = (f"{caption_title}\n\n<b>File:</b> <code>{html.escape(result.name)}</code>\n"
                           f"<b>Size:</b> {_fmt_size(result.size)}\n<b>FileNext:</b> {result.share_url}")
                channel_result = await _publish_upload_channel(
                    context, user_id, result, thumbnail, job["state"], channel=job["upload_channel"]
                )
                if channel_result is None:
                    await _send_result_to_user(
                        context, update.effective_chat.id, thumbnail, caption, label="Single upload"
                    )
                elif channel_result is False:
                    log.error("Single-upload result was not delivered: configured channel publish failed.")
    except asyncio.CancelledError:
        job["state"].update(phase="cancelled", message="Process cancelled by user")
        raise
    except Exception as exc:
        log.exception("Media job failed for user %s", user_id)
        message = str(exc).replace(os.environ.get("FILENEXT_API_KEY", "___never_match___"), "[redacted]")
        job["state"].update(phase="failed", message="Job failed", last_error=message[:350])
    finally:
        job["finished"] = True
        wait = MIN_EDIT_INTERVAL - (time.monotonic() - job["last_edit"])
        if wait > 0:
            await asyncio.sleep(wait)
        await _edit_status(context, job, force=True)
        refresh_task.cancel()
        await asyncio.gather(refresh_task, return_exceptions=True)




async def adl_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start a continuous one-at-a-time random upload loop from VePorn /videos."""
    message = update.effective_message
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    tasks = context.application.bot_data.setdefault("adl_tasks", {})
    existing = tasks.get(user_id)
    if existing and not existing.done():
        await message.reply_text("🎲 ADL is already running. Use /stopadl to stop it.")
        return
    lock = user_locks.setdefault(user_id, asyncio.Lock())
    if lock.locked() or any(not task.done() for task in active_processes.get(user_id, ())):
        await message.reply_text("You already have another job running. Finish or cancel it before starting ADL.")
        return

    job = {
        "chat_id": chat_id, "message_id": 0, "owner_id": user_id,
        "collection": False, "adl": True, "finished": False,
        "last_edit": 0.0, "task": None,
        "state": {
            "phase": "queued", "message": "Starting the random upload loop…",
            "uploaded": 0, "duplicates": 0, "failed": 0,
        },
    }
    status = await message.reply_text(
        _render(job), parse_mode="HTML", reply_markup=_keyboard()
    )
    job["message_id"] = status.message_id
    jobs = context.application.bot_data.setdefault("active_statuses", {})
    jobs[status.message_id] = job
    if len(jobs) > 50:
        for old_id in list(jobs)[:-50]:
            jobs.pop(old_id, None)

    async def worker():
        current_task = asyncio.current_task()
        job["task"] = current_task
        seen: set[str] = set()
        uploaded = duplicates = failed = 0
        refresh_task = asyncio.create_task(_auto_refresh(context, job))
        active_processes.setdefault(user_id, set()).add(current_task)
        try:
            async with lock:
                while True:
                    if ram_guard.paused:
                        job["state"].update(
                            phase="paused_ram",
                            message="RAM limit reached; waiting for memory to fall below 80%.",
                        )
                        await _edit_status(context, job)
                    await ram_guard.wait_until_allowed()
                    job["state"].update(
                        phase="crawling", message="Scanning the current VePorn /videos feed…"
                    )
                    await _edit_status(context, job)
                    extractor = pipeline.registry.resolve("https://veporn.com/videos")
                    candidates = await extractor.list_video_urls("https://veporn.com/videos")
                    fresh = [url for url in candidates if url not in seen]
                    if not fresh:
                        job["state"].update(
                            phase="crawling",
                            message="No new videos on this feed page. Checking again in 60 seconds.",
                        )
                        await _edit_status(context, job, force=True)
                        await asyncio.sleep(60)
                        continue

                    video_url = random.choice(fresh)
                    seen.add(video_url)
                    job["state"].update(
                        phase="extracting",
                        message=f"Preparing video {len(seen)} from the current feed…",
                        filename="Preparing video…",
                        last_error="",
                    )
                    await _edit_status(context, job, force=True)

                    adl_metadata = {}
                    async def adl_progress(data: dict):
                        adl_metadata.update(data)
                        job["state"].update(data)
                        await _edit_status(context, job)

                    try:
                        result, thumbnail = await _process_selected(context, user_id, job, video_url, adl_progress)
                        if result.duplicate:
                            duplicates += 1
                            outcome = "♻️ Duplicate found — existing delivery reused"
                        else:
                            uploaded += 1
                            outcome = "✅ Upload complete"

                        job["state"].update(
                            phase="crawling",
                            uploaded=uploaded,
                            duplicates=duplicates,
                            failed=failed,
                            message=f"{outcome}. Selecting the next video…",
                            filename=result.name,
                            last_error="",
                        )
                        if not result.share_url:
                            await _edit_status(context, job, force=True)
                            continue
                        caption = (
                            f"<b>{outcome}</b>\\n\\n"
                            f"<b>File:</b> <code>{html.escape(result.name)}</code>\\n"
                            f"<b>Size:</b> {_fmt_size(result.size)}\\n"
                            f"<b>FileNext:</b> {result.share_url}\\n\\n"
                            f"🎲 ADL totals: {uploaded} uploaded • {duplicates} duplicates • {failed} failed"
                        )
                        channel_result = await _publish_upload_channel(
                            context, user_id, result, thumbnail, adl_metadata, channel=job["upload_channel"]
                        )
                        if channel_result is None:
                            await _send_result_to_user(
                                context, chat_id, thumbnail, caption, label="ADL"
                            )
                        elif channel_result is False:
                            log.error("ADL result was not delivered: configured channel publish failed.")
                        await _edit_status(context, job, force=True)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        failed += 1
                        log.exception("ADL item failed: %s", video_url)
                        job["state"].update(
                            phase="crawling", uploaded=uploaded,
                            duplicates=duplicates, failed=failed,
                            message="This video failed. Moving to the next one…",
                            last_error=str(exc)[:180],
                        )
                        await _edit_status(context, job, force=True)
                        await context.bot.send_message(
                            chat_id=chat_id,
                            text=f"⚠️ ADL item failed: {html.escape(str(exc)[:250])}",
                        )
        except asyncio.CancelledError:
            log.info("ADL stopped for user %s", user_id)
            job["state"].update(
                phase="cancelled", uploaded=uploaded,
                duplicates=duplicates, failed=failed,
                message="ADL stopped by user.",
            )
            raise
        except Exception as exc:
            log.exception("ADL loop crashed")
            job["state"].update(
                phase="failed", uploaded=uploaded,
                duplicates=duplicates, failed=failed,
                message="ADL stopped because of an error.",
                last_error=str(exc)[:250],
            )
        finally:
            job["finished"] = True
            wait = MIN_EDIT_INTERVAL - (time.monotonic() - job["last_edit"])
            if wait > 0:
                await asyncio.sleep(wait)
            await _edit_status(context, job, force=True)
            refresh_task.cancel()
            await asyncio.gather(refresh_task, return_exceptions=True)
            active_processes.get(user_id, set()).discard(current_task)
            if tasks.get(user_id) is current_task:
                tasks.pop(user_id, None)

    task = asyncio.create_task(worker(), name=f"adl-{user_id}")
    tasks[user_id] = task
    job["task"] = task
    active_processes.setdefault(user_id, set()).add(task)


async def stopadl_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    task = context.application.bot_data.get("adl_tasks", {}).get(update.effective_user.id)
    if not task or task.done():
        await update.message.reply_text("ADL is not running.")
        return
    task.cancel()
    await update.message.reply_text("🛑 ADL stop requested. The current operation will be cancelled safely.")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    """Log update failures without allowing transient Telegram network errors to kill polling."""
    error = context.error
    if isinstance(error, (TimedOut, NetworkError)):
        log.warning("Transient Telegram network error while processing update: %s", error)
        return
    log.exception("Unhandled Telegram update error", exc_info=error)


async def post_init(application: Application):
    """Initialize persistent services and publish Telegram's native command menu."""
    if pipeline:
        try:
            await pipeline.start()
        except Exception:
            log.exception("Could not initialize Neon duplicate registry; configured DB requests will retry on demand.")
    if telegram_uploader:
        try:
            await telegram_uploader.start()
        except Exception:
            log.exception("WZGram Telegram uploader could not start; Telegram video delivery is disabled.")
    await application.bot.set_my_commands([
        BotCommand("setchannel", "Set the FileNext upload channel"),
        BotCommand("channel", "Show both upload channels"),
        BotCommand("settgchannel", "Set Telegram video channel"),
        BotCommand("removetgchannel", "Remove Telegram video channel"),
        BotCommand("removechannel", "Remove the saved upload channel"),
        BotCommand("telegram", "Enable or disable Telegram video upload"),
        BotCommand("destination", "Select FileNext, Telegram or both"),
        BotCommand("thumbnail", "Enable or disable separate Telegram thumbnail"),
        BotCommand("start", "Start the bot"),
        BotCommand("menu", "Restore the reply keyboard"),
        BotCommand("help", "Show help and available features"),
        BotCommand("system", "Show CPU and RAM usage"),
        BotCommand("setram", "Set the RAM safety limit in MB"),
        BotCommand("cancel", "Cancel your active download or upload"),
        BotCommand("cancelall", "Cancel all active processes"),
        BotCommand("adl", "Start random VePorn upload loop"),
        BotCommand("stopadl", "Stop random upload loop"),
    ])
    await ram_guard.start()
    log.info("Telegram command menu registered; RAM guard started")


async def post_shutdown(application: Application):
    if telegram_uploader:
        await telegram_uploader.stop()
    if pipeline:
        await pipeline.close()


def main():
    global pipeline, telegram_uploader
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    key = os.environ.get("FILENEXT_API_KEY", "")
    if not token or not key:
        raise SystemExit("Set TELEGRAM_BOT_TOKEN and FILENEXT_API_KEY environment variables.")
    delete_after_upload = os.environ.get("DELETE_AFTER_UPLOAD", "true").strip().lower() in {"1", "true", "yes", "on"}
    pipeline = MediaPipeline(
        key,
        workers=int(os.environ.get("UPLOAD_WORKERS", "4")),
        delete_after_upload=delete_after_upload,
        database_url=os.environ.get("DATABASE_URL"),
    )
    api_id = os.environ.get("TELEGRAM_API_ID") or os.environ.get("API_ID")
    api_hash = os.environ.get("TELEGRAM_API_HASH") or os.environ.get("API_HASH")
    if api_id and api_hash:
        try:
            telegram_uploader = TelegramUploader(
                api_id, api_hash, token,
                workdir=os.environ.get("WZGRAM_WORKDIR", "storage/wzgram"),
            )
        except ValueError:
            log.exception("Invalid WZGram configuration; Telegram video delivery is disabled.")
    else:
        log.info("TELEGRAM_API_ID/API_ID and TELEGRAM_API_HASH/API_HASH are not set; WZGram video delivery is disabled.")
    # Telegram API calls can be slow on mobile/Colab networks. Use explicit
    # timeouts for normal requests and long polling, rather than PTB's short defaults.
    telegram_request = HTTPXRequest(
        connection_pool_size=16, connect_timeout=20, read_timeout=60,
        write_timeout=60, pool_timeout=20,
    )
    polling_request = HTTPXRequest(
        connection_pool_size=4, connect_timeout=20, read_timeout=75,
        write_timeout=30, pool_timeout=20,
    )
    app = (Application.builder().token(token)
           .request(telegram_request)
           .get_updates_request(polling_request)
           .post_init(post_init).post_shutdown(post_shutdown).build())
    app.add_handler(CommandHandler(["start", "menu"], start))
    app.add_handler(CallbackQueryHandler(menu_callback, pattern=r"^menu:"))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler(["system", "stats"], system_command))
    app.add_handler(CommandHandler("setram", setram_command))
    app.add_handler(CommandHandler("setchannel", setchannel_command))
    app.add_handler(CommandHandler("settgchannel", settgchannel_command))
    app.add_handler(CommandHandler("removetgchannel", removetgchannel_command))
    app.add_handler(CommandHandler("channel", channel_command))
    app.add_handler(CommandHandler("removechannel", removechannel_command))
    app.add_handler(CommandHandler("telegram", telegram_command))
    app.add_handler(CommandHandler("destination", destination_command))
    app.add_handler(CommandHandler("thumbnail", thumbnail_command))
    app.add_handler(CallbackQueryHandler(refresh_system_stats, pattern="^system_refresh$"))
    app.add_handler(CallbackQueryHandler(refresh_status, pattern="^job_refresh$"))
    app.add_handler(CallbackQueryHandler(cancel_callback, pattern="^job_cancel($|_all$|_user$)"))
    app.add_handler(CommandHandler("cancel", cancel_command))
    app.add_handler(CommandHandler("cancelall", cancel_all_command))
    app.add_handler(CommandHandler("adl", adl_command))
    app.add_handler(CommandHandler("stopadl", stopadl_command))
    app.add_handler(CallbackQueryHandler(collection_choice, pattern="^collection_(all|custom):"))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(REPLY_PATTERN), reply_menu_handler))
    app.add_handler(MessageHandler((filters.TEXT | filters.FORWARDED) & ~filters.COMMAND, handle_url, block=False))
    app.add_error_handler(error_handler)
    log.info("FileNext bot starting; upload workers=%s delete_after_upload=%s", pipeline.uploader.workers, pipeline.delete_after_upload)
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    main()
