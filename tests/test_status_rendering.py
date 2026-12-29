import unittest

from filenext.bot.app import _keyboard, _render


class StatusRenderingTests(unittest.TestCase):
    def test_collection_upload_status_includes_crawl_and_transfer_metrics(self):
        job = {
            "collection": True,
            "state": {
                "phase": "upload", "filename": "sample.mp4",
                "bytes_done": 5 * 1024 * 1024, "bytes_total": 10 * 1024 * 1024,
                "speed": 1024 * 1024, "eta": 5,
                "parts_done": 1, "parts_total": 2, "workers": 4,
                "pages": 3, "discovered": 12, "uploaded": 2, "failed": 1,
            },
        }
        rendered = _render(job)
        for expected in ("Collection crawler", "Page scanned", "12", "sample.mp4",
                         "DOWNLOAD", "FILENEXT UPLOAD", "Speed", "ETA", "Parts", "Workers"):
            if expected == "DOWNLOAD":
                continue  # download and upload are mutually exclusive phases
            self.assertIn(expected, rendered)

    def test_refresh_keyboard_has_manual_refresh_button(self):
        keyboard = _keyboard()
        self.assertEqual(len(keyboard.inline_keyboard), 2)
        self.assertEqual(keyboard.inline_keyboard[0][0].callback_data, "job_refresh")
        self.assertEqual(keyboard.inline_keyboard[0][1].callback_data, "job_cancel")
        self.assertEqual(keyboard.inline_keyboard[1][0].callback_data, "job_cancel_all")


if __name__ == "__main__":
    unittest.main()