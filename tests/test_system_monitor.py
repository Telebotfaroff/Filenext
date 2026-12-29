import unittest

from filenext.bot.app import _render_system_stats, _system_keyboard


class SystemMonitorTests(unittest.TestCase):
    def test_renders_host_and_process_cpu_ram(self):
        rendered = _render_system_stats({
            "cpu": 37.5,
            "process_cpu": 82.0,
            "ram_used": 4 * 1024**3,
            "ram_total": 16 * 1024**3,
            "ram_percent": 25.0,
            "process_ram": 512 * 1024**2,
            "process_ram_percent": 3.125,
            "cores": 8,
        })
        for expected in ("SYSTEM MONITOR", "37.5%", "82.0%", "4.00 GiB",
                         "16.00 GiB", "25.0%", "512.00 MiB", "8"):
            self.assertIn(expected, rendered)

    def test_system_monitor_has_refresh_button(self):
        keyboard = _system_keyboard()
        self.assertEqual(len(keyboard.inline_keyboard), 1)
        self.assertEqual(keyboard.inline_keyboard[0][0].callback_data, "system_refresh")


if __name__ == "__main__":
    unittest.main()
