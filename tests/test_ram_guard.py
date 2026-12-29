import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from filenext.ram_guard import RamGuard


class RamGuardTests(unittest.IsolatedAsyncioTestCase):
    async def test_pauses_at_90_percent_and_resumes_at_80_percent(self):
        with tempfile.TemporaryDirectory() as directory:
            guard = RamGuard(Path(directory) / "ram.json")
            guard.set_limit(100)
            with patch("filenext.ram_guard.read_memory_usage", return_value=(91 * 1024**2, 200 * 1024**2, "test")):
                await guard.check()
            self.assertTrue(guard.paused)
            self.assertFalse(guard._allowed.is_set())

            with patch("filenext.ram_guard.read_memory_usage", return_value=(85 * 1024**2, 200 * 1024**2, "test")):
                await guard.check()
            self.assertTrue(guard.paused)

            with patch("filenext.ram_guard.read_memory_usage", return_value=(80 * 1024**2, 200 * 1024**2, "test")):
                await guard.check()
            self.assertFalse(guard.paused)
            self.assertTrue(guard._allowed.is_set())

    async def test_limit_persists_and_zero_disables_protection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ram.json"
            guard = RamGuard(path)
            guard.set_limit(1024)
            self.assertEqual(RamGuard(path).limit_mb, 1024)
            guard.set_limit(0)
            with patch("filenext.ram_guard.read_memory_usage", return_value=(999 * 1024**2, 1024 * 1024**2, "test")):
                await guard.check()
            self.assertFalse(guard.paused)
            self.assertTrue(guard._allowed.is_set())

    async def test_rejects_invalid_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            guard = RamGuard(Path(directory) / "ram.json")
            for value in (-1, 1048577):
                with self.assertRaises(ValueError):
                    guard.set_limit(value)


if __name__ == "__main__":
    unittest.main()
