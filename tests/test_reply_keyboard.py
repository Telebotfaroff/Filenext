import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import ReplyKeyboardMarkup
from filenext.bot import app


def context():
    return SimpleNamespace(application=SimpleNamespace(bot_data={}), args=None)


class ReplyKeyboardTests(unittest.IsolatedAsyncioTestCase):
    def test_all_buttons_are_mapped_and_persistent(self):
        keyboard = app._reply_keyboard()
        self.assertIsInstance(keyboard, ReplyKeyboardMarkup)
        self.assertTrue(keyboard.is_persistent)
        self.assertTrue(keyboard.resize_keyboard)
        labels = [button.text for row in keyboard.keyboard for button in row]
        self.assertEqual(set(labels), set(app.REPLY_ACTIONS))
        for label in labels:
            self.assertIsNotNone(app.REPLY_PATTERN.fullmatch(label))
        self.assertIsNone(app.REPLY_PATTERN.fullmatch("https://example.com/video"))
        self.assertIsNone(app.REPLY_PATTERN.fullmatch("15"))

    async def test_start_installs_reply_keyboard(self):
        update = SimpleNamespace(effective_user=SimpleNamespace(id=123),
                                 message=SimpleNamespace(reply_text=AsyncMock()))
        await app.start(update, context())
        self.assertIsInstance(update.message.reply_text.call_args.kwargs["reply_markup"], ReplyKeyboardMarkup)

    async def test_every_shortcut_uses_shared_menu(self):
        ctx = context()
        for label, action in app.REPLY_ACTIONS.items():
            update = SimpleNamespace(effective_user=SimpleNamespace(id=123),
                                     message=SimpleNamespace(text=label, reply_text=AsyncMock()))
            with patch.object(app, "_menu_page", AsyncMock(return_value=("Test", app._back_keyboard()))) as page:
                await app.reply_menu_handler(update, ctx)
                page.assert_awaited_once_with(action, 123, ctx)
                update.message.reply_text.assert_awaited_once()

    async def test_adl_panel_has_actual_start_action(self):
        text, markup = await app._menu_page("adl", 123, context())
        self.assertIn("menu:adl_start", [button.callback_data for row in markup.inline_keyboard for button in row])
        query = SimpleNamespace(data="menu:adl_start", from_user=SimpleNamespace(id=123), answer=AsyncMock())
        update = SimpleNamespace(callback_query=query)
        with patch.object(app, "adl_command", AsyncMock()) as start:
            await app.menu_callback(update, context())
            start.assert_awaited_once()

    async def test_channel_setup_routes_to_correct_setter(self):
        ctx = context()
        await app._menu_page("set_tg_channel", 123, ctx)
        self.assertTrue(ctx.application.bot_data["pending_channel_setup"][123])
        update = SimpleNamespace(effective_user=SimpleNamespace(id=123),
            message=SimpleNamespace(text="-10012345", forward_origin=None, reply_text=AsyncMock()))
        with patch.object(app, "_configure_channel", AsyncMock()) as configure:
            await app.handle_url(update, ctx)
            configure.assert_awaited_once_with(update, ctx, telegram=True, target_override="-10012345")
        # The Home shortcut cancels pending channel/count inputs.
        ctx.application.bot_data["pending_collection_counts"] = {123: {"selection_message_id": 7}}
        ctx.application.bot_data["collection_choices"] = {7: {}}
        await app._menu_page("home", 123, ctx)
        self.assertNotIn(123, ctx.application.bot_data["pending_channel_setup"])
        self.assertNotIn(123, ctx.application.bot_data["pending_collection_counts"])

    async def test_active_job_does_not_block_reply_shortcut(self):
        update = SimpleNamespace(effective_user=SimpleNamespace(id=123),
                                 message=SimpleNamespace(text="📋 Live jobs", reply_text=AsyncMock()))
        ctx = context()
        ctx.application.bot_data["active_statuses"] = {7: {"owner_id": 123, "finished": False}}
        await app.reply_menu_handler(update, ctx)
        self.assertIn("1</b> active", update.message.reply_text.call_args.args[0])

    async def test_queued_transfer_can_be_cancelled_without_leaking_refresh(self):
        ctx = context()
        semaphore = asyncio.Semaphore(0)
        update = SimpleNamespace(effective_user=SimpleNamespace(id=123),
            effective_chat=SimpleNamespace(id=123),
            message=SimpleNamespace(text="https://example.com/video", reply_text=AsyncMock(return_value=SimpleNamespace(message_id=7))))
        with patch.object(app, "global_job", semaphore), patch.object(app, "active_processes", {}), \
             patch.object(app, "user_locks", {}), patch.object(app, "_edit_status", AsyncMock()), \
             patch.object(app, "MIN_EDIT_INTERVAL", 0):
            task = asyncio.create_task(app.handle_url(update, ctx))
            for _ in range(30):
                if 7 in ctx.application.bot_data.get("active_statuses", {}):
                    break
                await asyncio.sleep(0)
            await asyncio.sleep(0)
            await app._cancel_tasks(123)
            await asyncio.gather(task, return_exceptions=True)
            job = ctx.application.bot_data["active_statuses"][7]
            self.assertTrue(job["finished"])
            self.assertEqual(job["state"]["phase"], "cancelled")
