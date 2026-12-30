"""Neon-backed duplicate registry for source aliases and exact video hashes."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

from filenext.uploaders.filenext import UploadResult

SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS filenext_media_files (
        id BIGSERIAL PRIMARY KEY,
        sha256 CHAR(64) NOT NULL UNIQUE,
        title TEXT NOT NULL,
        size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
        file_id TEXT NOT NULL,
        share_url TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS filenext_media_sources (
        id BIGSERIAL PRIMARY KEY,
        canonical_url TEXT NOT NULL UNIQUE,
        source_host TEXT NOT NULL,
        source_page TEXT NOT NULL,
        source_title TEXT NOT NULL,
        media_id BIGINT NOT NULL REFERENCES filenext_media_files(id) ON DELETE CASCADE,
        first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS filenext_media_sources_media_id_idx ON filenext_media_sources(media_id)",
    "ALTER TABLE filenext_media_files ADD COLUMN IF NOT EXISTS validated_video BOOLEAN NOT NULL DEFAULT FALSE",
    """
    CREATE TABLE IF NOT EXISTS filenext_upload_channels (
        user_id BIGINT PRIMARY KEY,
        channel_id BIGINT NOT NULL,
        channel_title TEXT NOT NULL DEFAULT '',
        channel_username TEXT,
        telegram_upload_enabled BOOLEAN NOT NULL DEFAULT FALSE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "ALTER TABLE filenext_upload_channels ADD COLUMN IF NOT EXISTS telegram_upload_enabled BOOLEAN NOT NULL DEFAULT FALSE",
    """
    CREATE TABLE IF NOT EXISTS filenext_telegram_channels (
        user_id BIGINT PRIMARY KEY,
        channel_id BIGINT NOT NULL,
        channel_title TEXT NOT NULL DEFAULT '',
        channel_username TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS filenext_upload_destinations (
        user_id BIGINT PRIMARY KEY,
        destination TEXT NOT NULL CHECK (destination IN ('filenext', 'telegram', 'both'))
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS filenext_telegram_preferences (
        user_id BIGINT PRIMARY KEY,
        separate_thumbnail BOOLEAN NOT NULL DEFAULT FALSE
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS filenext_telegram_deliveries (
        chat_id BIGINT NOT NULL,
        canonical_url TEXT NOT NULL,
        sha256 CHAR(64) NOT NULL,
        title TEXT NOT NULL,
        size_bytes BIGINT NOT NULL,
        PRIMARY KEY (chat_id, canonical_url)
    )
    """,
    "CREATE INDEX IF NOT EXISTS filenext_telegram_delivery_hash_idx ON filenext_telegram_deliveries(chat_id, sha256)",
    "ALTER TABLE filenext_telegram_deliveries ADD COLUMN IF NOT EXISTS validated_video BOOLEAN NOT NULL DEFAULT FALSE",
)


@dataclass(frozen=True, slots=True)
class DuplicateRecord:
    media_id: int
    result: UploadResult


def canonicalize_source_url(url: str) -> str:
    """Normalize a source URL while ignoring fragments and query parameters."""
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("A valid HTTP(S) source URL is required.")
    host = parts.hostname.lower().removeprefix("www.")
    port = parts.port
    netloc = host if not port or (scheme, port) in {("http", 80), ("https", 443)} else f"{host}:{port}"
    path = parts.path.rstrip("/") or "/"
    return urlunsplit(("https", netloc, path, "", ""))


def sha256_file(path: str | Path, *, chunk_size: int = 4 * 1024 * 1024) -> str:
    """Hash a file in bounded chunks without loading the whole video into memory."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


class DuplicateStore:
    """Async Neon registry. No DATABASE_URL means duplicate detection stays disabled."""

    def __init__(self, database_url: str | None):
        self.database_url = (database_url or "").strip()
        self._pool = None

    @property
    def configured(self) -> bool:
        return bool(self.database_url)

    async def connect(self) -> bool:
        if not self.configured:
            return False
        if self._pool is None:
            import asyncpg
            self._pool = await asyncpg.create_pool(
                dsn=self.database_url, min_size=1, max_size=4, command_timeout=20,
            )
        try:
            async with self._pool.acquire() as connection:
                for statement in SCHEMA:
                    await connection.execute(statement)
        except Exception:
            await self._pool.close()
            self._pool = None
            raise
        return True

    async def _get_pool(self):
        if not self.configured:
            return None
        if self._pool is None:
            await self.connect()
        return self._pool

    @staticmethod
    def _record(row) -> DuplicateRecord | None:
        if not row:
            return None
        return DuplicateRecord(
            media_id=int(row["media_id"]),
            result=UploadResult(
                file_id=str(row["file_id"]),
                share_url=str(row["share_url"]),
                name=str(row["title"]),
                size=int(row["size_bytes"]),
            ),
        )

    async def find_by_source(self, canonical_url: str) -> DuplicateRecord | None:
        pool = await self._get_pool()
        if pool is None:
            return None
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                """
                SELECT f.id AS media_id, f.file_id, f.share_url, f.title, f.size_bytes
                FROM filenext_media_sources s
                JOIN filenext_media_files f ON f.id = s.media_id
                WHERE s.canonical_url = $1 AND (f.validated_video OR f.size_bytes >= 65536)
                """, canonical_url,
            )
        return self._record(row)

    async def find_by_hash(self, sha256: str) -> DuplicateRecord | None:
        pool = await self._get_pool()
        if pool is None:
            return None
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                """
                SELECT id AS media_id, file_id, share_url, title, size_bytes
                FROM filenext_media_files WHERE sha256 = $1 AND (validated_video OR size_bytes >= 65536)
                """, sha256,
            )
        return self._record(row)

    async def link_source(self, canonical_url: str, source_page: str, title: str, media_id: int) -> None:
        pool = await self._get_pool()
        if pool is None:
            return
        host = urlsplit(source_page).hostname or "unknown"
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_media_sources
                    (canonical_url, source_host, source_page, source_title, media_id)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (canonical_url) DO UPDATE SET
                    source_host = EXCLUDED.source_host,
                    source_page = EXCLUDED.source_page,
                    source_title = EXCLUDED.source_title,
                    media_id = EXCLUDED.media_id,
                    last_seen_at = NOW()
                """, canonical_url, host, source_page, title, media_id,
            )

    async def save_uploaded(
        self, canonical_url: str, source_page: str, title: str,
        sha256: str, result: UploadResult,
    ) -> None:
        pool = await self._get_pool()
        if pool is None:
            return
        host = urlsplit(source_page).hostname or "unknown"
        async with pool.acquire() as connection:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    INSERT INTO filenext_media_files
                        (sha256, title, size_bytes, file_id, share_url, validated_video)
                    VALUES ($1, $2, $3, $4, $5, TRUE)
                    ON CONFLICT (sha256) DO UPDATE SET updated_at = NOW(),
                        file_id = EXCLUDED.file_id, share_url = EXCLUDED.share_url,
                        size_bytes = EXCLUDED.size_bytes, validated_video = TRUE
                    RETURNING id
                    """, sha256, result.name, result.size, result.file_id, result.share_url,
                )
                await connection.execute(
                    """
                    INSERT INTO filenext_media_sources
                        (canonical_url, source_host, source_page, source_title, media_id)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (canonical_url) DO UPDATE SET
                        source_host = EXCLUDED.source_host,
                        source_page = EXCLUDED.source_page,
                        source_title = EXCLUDED.source_title,
                        media_id = EXCLUDED.media_id,
                        last_seen_at = NOW()
                    """, canonical_url, host, source_page, title, int(row["id"]),
                )

    async def get_separate_thumbnail(self, user_id: int) -> bool:
        pool = await self._get_pool()
        if pool is None:
            return False
        async with pool.acquire() as connection:
            enabled = await connection.fetchval(
                "SELECT separate_thumbnail FROM filenext_telegram_preferences WHERE user_id = $1", user_id
            )
        return bool(enabled)

    async def set_separate_thumbnail(self, user_id: int, enabled: bool) -> None:
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to save thumbnail preferences.")
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_telegram_preferences (user_id, separate_thumbnail) VALUES ($1, $2)
                ON CONFLICT (user_id) DO UPDATE SET separate_thumbnail = EXCLUDED.separate_thumbnail
                """, user_id, enabled,
            )

    async def get_upload_destination(self, user_id: int) -> str:
        pool = await self._get_pool()
        if pool is None:
            return "filenext"
        async with pool.acquire() as connection:
            value = await connection.fetchval(
                "SELECT destination FROM filenext_upload_destinations WHERE user_id = $1", user_id
            )
            if value:
                return value
            # Preserve existing Telegram-on settings for old users.
            enabled = await connection.fetchval(
                "SELECT telegram_upload_enabled FROM filenext_upload_channels WHERE user_id = $1", user_id
            )
            return "both" if enabled else "filenext"

    async def set_upload_destination(self, user_id: int, destination: str) -> None:
        if destination not in {"filenext", "telegram", "both"}:
            raise ValueError("Invalid upload destination")
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to save upload destinations.")
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_upload_destinations (user_id, destination) VALUES ($1, $2)
                ON CONFLICT (user_id) DO UPDATE SET destination = EXCLUDED.destination
                """, user_id, destination,
            )

    async def find_telegram_delivery(self, chat_id: int, canonical_url: str, sha256: str | None = None):
        pool = await self._get_pool()
        if pool is None:
            return None
        async with pool.acquire() as connection:
            return await connection.fetchrow(
                """
                SELECT title, size_bytes, sha256 FROM filenext_telegram_deliveries
                WHERE chat_id = $1 AND (canonical_url = $2 OR sha256 = $3)
                    AND (validated_video OR size_bytes >= 65536)
                LIMIT 1
                """, chat_id, canonical_url, sha256,
            )

    async def save_telegram_delivery(self, chat_id: int, canonical_url: str, sha256: str, title: str, size: int):
        pool = await self._get_pool()
        if pool is None:
            return
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_telegram_deliveries (chat_id, canonical_url, sha256, title, size_bytes, validated_video)
                VALUES ($1, $2, $3, $4, $5, TRUE)
                ON CONFLICT (chat_id, canonical_url) DO UPDATE SET
                    sha256 = EXCLUDED.sha256, title = EXCLUDED.title, size_bytes = EXCLUDED.size_bytes,
                    validated_video = TRUE
                """, chat_id, canonical_url, sha256, title, size,
            )

    async def set_telegram_channel(self, user_id: int, channel_id: int, title: str, username: str | None = None):
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to save a Telegram channel.")
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_telegram_channels (user_id, channel_id, channel_title, channel_username)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (user_id) DO UPDATE SET channel_id = EXCLUDED.channel_id,
                    channel_title = EXCLUDED.channel_title, channel_username = EXCLUDED.channel_username,
                    updated_at = NOW()
                """, user_id, channel_id, title, username,
            )

    async def get_telegram_channel(self, user_id: int) -> dict | None:
        pool = await self._get_pool()
        if pool is None:
            return None
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT channel_id, channel_title, channel_username FROM filenext_telegram_channels WHERE user_id = $1",
                user_id,
            )
        return dict(row) if row else None

    async def remove_telegram_channel(self, user_id: int) -> bool:
        pool = await self._get_pool()
        if pool is None:
            return False
        async with pool.acquire() as connection:
            result = await connection.execute(
                "DELETE FROM filenext_telegram_channels WHERE user_id = $1", user_id
            )
        return result.endswith("1")

    async def set_upload_channel(self, user_id: int, channel_id: int, title: str, username: str | None = None) -> None:
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to save an upload channel.")
        async with pool.acquire() as connection:
            await connection.execute(
                """
                INSERT INTO filenext_upload_channels (user_id, channel_id, channel_title, channel_username)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (user_id) DO UPDATE SET
                    channel_id = EXCLUDED.channel_id,
                    channel_title = EXCLUDED.channel_title,
                    channel_username = EXCLUDED.channel_username,
                    updated_at = NOW()
                """, user_id, channel_id, title, username,
            )

    async def get_upload_channel(self, user_id: int) -> dict | None:
        pool = await self._get_pool()
        if pool is None:
            return None
        async with pool.acquire() as connection:
            row = await connection.fetchrow(
                "SELECT channel_id, channel_title, channel_username, telegram_upload_enabled FROM filenext_upload_channels WHERE user_id = $1",
                user_id,
            )
        return dict(row) if row else None

    async def set_telegram_upload(self, user_id: int, enabled: bool) -> bool:
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to manage Telegram upload settings.")
        async with pool.acquire() as connection:
            result = await connection.execute(
                "UPDATE filenext_upload_channels SET telegram_upload_enabled = $2, updated_at = NOW() WHERE user_id = $1",
                user_id, enabled,
            )
        return result.endswith("1")

    async def remove_upload_channel(self, user_id: int) -> bool:
        pool = await self._get_pool()
        if pool is None:
            raise RuntimeError("DATABASE_URL is required to manage an upload channel.")
        async with pool.acquire() as connection:
            result = await connection.execute(
                "DELETE FROM filenext_upload_channels WHERE user_id = $1", user_id,
            )
        return result.endswith("1")

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
