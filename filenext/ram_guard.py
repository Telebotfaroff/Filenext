"""Configurable RAM safety guard for download scheduling."""
from __future__ import annotations
import asyncio
import json
import logging
from pathlib import Path

log = logging.getLogger(__name__)
SETTINGS_PATH = Path("storage/ram_limit.json")
CHECK_INTERVAL = 5
PAUSE_AT = 0.90
RESUME_AT = 0.80

def read_memory_usage():
    candidates = [
        (Path("/sys/fs/cgroup/memory.current"), Path("/sys/fs/cgroup/memory.max"), "cgroup v2"),
        (Path("/sys/fs/cgroup/memory/memory.usage_in_bytes"), Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"), "cgroup v1"),
    ]
    for usage_path, limit_path, source in candidates:
        try:
            used = int(usage_path.read_text().strip())
            raw_limit = limit_path.read_text().strip()
            if raw_limit != "max":
                limit = int(raw_limit)
                if 0 < limit < (1 << 60):
                    return used, limit, source
        except (OSError, ValueError):
            pass
    try:
        import psutil
        memory = psutil.virtual_memory()
        return int(memory.used), int(memory.total), "host"
    except Exception:
        return 0, 0, "unavailable"

class RamGuard:
    def __init__(self, settings_path=SETTINGS_PATH):
        self.settings_path = Path(settings_path)
        self.limit_mb = 0
        self.paused = False
        self.used_bytes = self.capacity_bytes = 0
        self.source = "unavailable"
        self._allowed = asyncio.Event()
        self._allowed.set()
        self._task = None
        try:
            self.limit_mb = max(0, int(json.loads(self.settings_path.read_text()).get("limit_mb", 0)))
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            pass

    def set_limit(self, limit_mb):
        if limit_mb < 0 or limit_mb > 1048576:
            raise ValueError("RAM limit must be between 0 and 1048576 MB.")
        self.limit_mb = limit_mb
        self.settings_path.parent.mkdir(parents=True, exist_ok=True)
        self.settings_path.write_text(json.dumps({"limit_mb": limit_mb}) + "\\n")

    async def start(self):
        if self._task is None or self._task.done():
            await self.check()
            self._task = asyncio.create_task(self._monitor())

    async def _monitor(self):
        while True:
            await asyncio.sleep(CHECK_INTERVAL)
            await self.check()

    async def stop(self):
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def check(self):
        self.used_bytes, self.capacity_bytes, self.source = await asyncio.to_thread(read_memory_usage)
        if self.limit_mb:
            limit = self.limit_mb * 1024 * 1024
            if not self.paused and self.used_bytes >= limit * PAUSE_AT:
                self.paused = True
                self._allowed.clear()
                log.warning("RAM guard paused new downloads at %.1f%%", self.used_bytes / limit * 100)
            elif self.paused and self.used_bytes <= limit * RESUME_AT:
                self.paused = False
                self._allowed.set()
                log.info("RAM guard resumed downloads at %.1f%%", self.used_bytes / limit * 100)
        else:
            self.paused = False
            self._allowed.set()
        return self.snapshot()

    async def wait_until_allowed(self):
        await self._allowed.wait()

    def snapshot(self):
        limit = self.limit_mb * 1024 * 1024
        return {"limit_mb": self.limit_mb, "paused": self.paused, "used_bytes": self.used_bytes,
                "capacity_bytes": self.capacity_bytes, "source": self.source,
                "limit_percent": self.used_bytes / limit * 100 if limit else 0.0}
