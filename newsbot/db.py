"""Асинхронный слой хранения на SQLite (aiosqlite)."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from pathlib import Path

import aiosqlite

from .models import (
    MAX_DELIVERY_ATTEMPTS,
    Channel,
    ChannelInfo,
    DeliveryState,
    MediaItem,
    NewPost,
    PendingPost,
    PostMirrorState,
    User,
    UserChannel,
)
from .utils import iso_utc, join_int_ids, parse_channel_ref, parse_int_ids, utcnow

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_id      INTEGER NOT NULL UNIQUE,
    username   TEXT,
    first_name TEXT,
    enabled    INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    key             TEXT NOT NULL UNIQUE,
    tg_id           INTEGER,
    username        TEXT,
    title           TEXT,
    source          TEXT NOT NULL DEFAULT 'user',
    last_message_id INTEGER NOT NULL DEFAULT 0,
    last_checked_at TEXT,
    last_error      TEXT,
    created_at      TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_username
    ON channels(lower(username)) WHERE username IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_tg_id
    ON channels(tg_id) WHERE tg_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS user_channels (
    user_id        INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    channel_id     INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    added_at       TEXT NOT NULL,
    min_message_id INTEGER NOT NULL DEFAULT 0,
    muted_until    TEXT,
    PRIMARY KEY (user_id, channel_id)
);

CREATE TABLE IF NOT EXISTS posts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    message_id  INTEGER NOT NULL,
    text        TEXT NOT NULL DEFAULT '',
    posted_at   TEXT NOT NULL,
    url         TEXT,
    has_media   INTEGER NOT NULL DEFAULT 0,
    source_message_ids TEXT NOT NULL DEFAULT '',
    mirror_chat_id     INTEGER,
    mirror_message_ids TEXT,
    mirror_requested_at TEXT,
    media_state        TEXT NOT NULL DEFAULT 'pending',
    created_at  TEXT NOT NULL,
    notified_at TEXT,
    media_json  TEXT,
    UNIQUE (channel_id, message_id)
);

CREATE INDEX IF NOT EXISTS idx_posts_channel_posted
    ON posts(channel_id, posted_at);
CREATE INDEX IF NOT EXISTS idx_posts_posted ON posts(posted_at);

CREATE TABLE IF NOT EXISTS post_deliveries (
    post_id      INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    attempts     INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT,
    delivered_at TEXT,
    closed_at    TEXT,
    PRIMARY KEY (post_id, user_id)
);
"""

# Индекс ссылается на posts.notified_at, поэтому создаётся после миграции
# старой базы, а не вместе со схемой.
PENDING_INDEX = """
CREATE INDEX IF NOT EXISTS idx_posts_pending
    ON posts(notified_at) WHERE notified_at IS NULL;
"""


def _user_from_row(row: aiosqlite.Row) -> User:
    return User(
        id=row["id"],
        tg_id=row["tg_id"],
        username=row["username"],
        first_name=row["first_name"],
        enabled=bool(row["enabled"]),
    )


def _channel_from_row(row: aiosqlite.Row) -> Channel:
    return Channel(
        id=row["id"],
        key=row["key"],
        tg_id=row["tg_id"],
        username=row["username"],
        title=row["title"],
        source=row["source"],
        last_message_id=row["last_message_id"],
        last_checked_at=row["last_checked_at"],
        last_error=row["last_error"],
        created_at=row["created_at"],
    )


def _delivery_from_row(row: aiosqlite.Row) -> DeliveryState:
    return DeliveryState(
        post_id=row["post_id"],
        user_id=row["user_id"],
        attempts=row["attempts"],
        last_error=row["last_error"],
        delivered_at=row["delivered_at"],
        closed_at=row["closed_at"],
    )


def is_delivery_closed(state: DeliveryState | None) -> bool:
    """Пара (пост, пользователь) больше не требует попыток доставки."""
    return state is not None and state.is_closed


def _media_from_json(raw: str | None) -> tuple[MediaItem, ...]:
    """Разбирает сохранённый список медиафайлов поста."""
    if not raw:
        return ()
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return ()
    if not isinstance(data, list):
        return ()
    items: list[MediaItem] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        items.append(
            MediaItem(
                kind=str(entry.get("kind") or "document"),
                path=entry.get("path") or None,
                size=int(entry.get("size") or 0),
                skipped=bool(entry.get("skipped")),
            )
        )
    return tuple(items)


def _pending_from_row(row: aiosqlite.Row) -> PendingPost:
    return PendingPost(
        id=row["id"],
        channel_id=row["channel_id"],
        message_id=row["message_id"],
        text=row["text"],
        posted_at=row["posted_at"],
        url=row["url"],
        has_media=bool(row["has_media"]),
        channel_title=row["channel_title"],
        channel_username=row["channel_username"],
        channel_tg_id=row["channel_tg_id"],
        source_message_ids=parse_int_ids(row["source_message_ids"])
        or (row["message_id"],),
        mirror_chat_id=row["mirror_chat_id"],
        mirror_message_ids=parse_int_ids(row["mirror_message_ids"]),
        mirror_requested_at=row["mirror_requested_at"],
        media_state=row["media_state"],
        media=_media_from_json(row["media_json"]),
        media_prepared=row["media_json"] is not None,
    )


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("База данных ещё не открыта.")
        return self._conn

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self.path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA busy_timeout=5000")
        await self._conn.executescript(SCHEMA)
        await self._migrate()
        await self._conn.executescript(PENDING_INDEX)
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def _columns(self, table: str) -> set[str]:
        rows = await self._fetchall(f"PRAGMA table_info({table})")
        return {row["name"] for row in rows}

    async def _migrate(self) -> None:
        """Приводит базу прежних версий к актуальной схеме.

        Раньше у пользователей были timezone/digest_time/last_digest_*: пересобираем
        таблицу без них. Внешние ключи на время пересборки выключаются, иначе
        DROP TABLE users каскадно удалил бы подписки.
        """
        user_columns = await self._columns("users")
        if {"timezone", "digest_time"} & user_columns:
            log.info("Миграция: убираю расписание рассылки из таблицы users")
            await self._conn.commit()
            await self._conn.execute("PRAGMA foreign_keys=OFF")
            try:
                await self._conn.executescript(
                    """
                    BEGIN;
                    CREATE TABLE users_new (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        tg_id      INTEGER NOT NULL UNIQUE,
                        username   TEXT,
                        first_name TEXT,
                        enabled    INTEGER NOT NULL DEFAULT 1,
                        created_at TEXT NOT NULL
                    );
                    INSERT INTO users_new (id, tg_id, username, first_name, enabled, created_at)
                        SELECT id, tg_id, username, first_name, enabled, created_at FROM users;
                    DROP TABLE users;
                    ALTER TABLE users_new RENAME TO users;
                    COMMIT;
                    """
                )
            finally:
                await self._conn.execute("PRAGMA foreign_keys=ON")

        uc_columns = await self._columns("user_channels")
        if "min_message_id" not in uc_columns:
            log.info("Миграция: добавляю user_channels.min_message_id")
            await self._conn.execute(
                "ALTER TABLE user_channels "
                "ADD COLUMN min_message_id INTEGER NOT NULL DEFAULT 0"
            )

        if "muted_until" not in uc_columns:
            log.info("Миграция: добавляю user_channels.muted_until")
            await self._conn.execute(
                "ALTER TABLE user_channels ADD COLUMN muted_until TEXT"
            )

        post_columns = await self._columns("posts")
        if "notified_at" not in post_columns:
            log.info("Миграция: добавляю posts.notified_at")
            await self._conn.execute("ALTER TABLE posts ADD COLUMN notified_at TEXT")
            # Посты, собранные прежними версиями, уже попали в дайджесты:
            # повторно рассылать их не нужно.
            await self._conn.execute(
                "UPDATE posts SET notified_at = created_at WHERE notified_at IS NULL"
            )

        # Медиа-копия: пост пересылается в чат бота, а оттуда копируется
        # подписчикам. Колонки добавляются по одной, чтобы миграция была
        # безопасной при частично обновлённой базе.
        media_columns = {
            "source_message_ids": "TEXT NOT NULL DEFAULT ''",
            "mirror_chat_id": "INTEGER",
            "mirror_message_ids": "TEXT",
            "mirror_requested_at": "TEXT",
            "media_state": "TEXT NOT NULL DEFAULT 'pending'",
            "media_json": "TEXT",
        }
        for name, ddl in media_columns.items():
            if name not in post_columns:
                log.info("Миграция: добавляю posts.%s", name)
                await self._conn.execute(f"ALTER TABLE posts ADD COLUMN {name} {ddl}")
        await self._conn.execute(
            """
            UPDATE posts SET source_message_ids = CAST(message_id AS TEXT)
            WHERE source_message_ids = ''
            """
        )

        await self._conn.commit()

    # ------------------------------------------------------------------ users

    async def ensure_user(
        self,
        tg_id: int,
        username: str | None,
        first_name: str | None,
        now: datetime | None = None,
    ) -> User:
        now = now or utcnow()
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO users (tg_id, username, first_name, enabled, created_at)
                VALUES (?, ?, ?, 1, ?)
                ON CONFLICT(tg_id) DO UPDATE SET
                    username = excluded.username,
                    first_name = excluded.first_name
                """,
                (tg_id, username, first_name, iso_utc(now)),
            )
            await self.conn.commit()
            row = await self._fetchone("SELECT * FROM users WHERE tg_id = ?", (tg_id,))
        assert row is not None
        return _user_from_row(row)

    async def get_user(self, tg_id: int) -> User | None:
        row = await self._fetchone("SELECT * FROM users WHERE tg_id = ?", (tg_id,))
        return _user_from_row(row) if row else None

    async def set_user_enabled(self, user_id: int, enabled: bool) -> None:
        await self._execute(
            "UPDATE users SET enabled = ? WHERE id = ?", (1 if enabled else 0, user_id)
        )

    async def list_channel_subscribers(self, channel_id: int) -> list[User]:
        rows = await self._fetchall(
            """
            SELECT u.*
            FROM users u
            JOIN user_channels uc ON uc.user_id = u.id
            WHERE uc.channel_id = ? AND u.enabled = 1
            ORDER BY u.id
            """,
            (channel_id,),
        )
        return [_user_from_row(row) for row in rows]

    async def list_subscribers_for_post(
        self, channel_id: int, message_id: int
    ) -> list[User]:
        """Активные подписчики, которым пост разрешён персональным порогом."""
        rows = await self._fetchall(
            """
            SELECT u.*
            FROM users u
            JOIN user_channels uc ON uc.user_id = u.id
            WHERE uc.channel_id = ?
              AND u.enabled = 1
              AND uc.min_message_id < ?
              AND (
                    uc.muted_until IS NULL
                    OR uc.muted_until < (
                        SELECT posted_at FROM posts
                        WHERE channel_id = ? AND message_id = ?
                    )
              )
            ORDER BY u.id
            """,
            (channel_id, message_id, channel_id, message_id),
        )
        return [_user_from_row(row) for row in rows]

    async def min_active_subscription_cutoff(self, channel_id: int) -> int | None:
        """Минимальный порог среди активных подписчиков канала.

        Посты с message_id <= порога не нужны никому из активных подписчиков.
        None означает, что активных подписчиков нет.
        """
        row = await self._fetchone(
            """
            SELECT MIN(uc.min_message_id) AS min_cutoff, COUNT(*) AS n
            FROM user_channels uc
            JOIN users u ON u.id = uc.user_id
            WHERE uc.channel_id = ? AND u.enabled = 1
              AND (uc.muted_until IS NULL OR uc.muted_until <= ?)
            """,
            (channel_id, iso_utc(utcnow())),
        )
        if row is None or not row["n"]:
            return None
        return int(row["min_cutoff"] or 0)

    async def begin_user_reset(self, user_id: int) -> None:
        """Начинает персональный сброс: сразу блокирует доставку пользователю."""
        now = iso_utc(utcnow())
        reason = "Сброшено командой /resume"
        async with self._lock:
            try:
                await self.conn.execute(
                    "UPDATE users SET enabled = 0 WHERE id = ?", (user_id,)
                )
                await self.conn.execute(
                    """
                    UPDATE post_deliveries
                    SET closed_at = COALESCE(closed_at, ?),
                        last_error = COALESCE(last_error, ?)
                    WHERE user_id = ?
                      AND delivered_at IS NULL
                      AND closed_at IS NULL
                    """,
                    (now, reason, user_id),
                )
                await self.conn.commit()
            except Exception:
                await self.conn.rollback()
                raise

    async def finish_user_reset(
        self, user_id: int, cutoffs: Mapping[int, int]
    ) -> None:
        """Завершает сброс: ставит персональные пороги и включает уведомления."""
        async with self._lock:
            try:
                for channel_id, cutoff in cutoffs.items():
                    await self.conn.execute(
                        """
                        UPDATE user_channels
                        SET min_message_id = MAX(min_message_id, ?)
                        WHERE user_id = ? AND channel_id = ?
                        """,
                        (max(0, int(cutoff)), user_id, channel_id),
                    )
                await self.conn.execute(
                    "UPDATE users SET enabled = 1 WHERE id = ?", (user_id,)
                )
                # Если все активные подписчики уже отсекли старые сообщения,
                # курсор канала можно безопасно перевести вперёд: никому из
                # активных эти посты не нужны. При паузе пользователь при
                # следующем /resume сам получит новый персональный порог.
                for channel_id in cutoffs:
                    row = await self._fetchone(
                        """
                        SELECT MIN(uc.min_message_id) AS min_cutoff, COUNT(*) AS n
                        FROM user_channels uc
                        JOIN users u ON u.id = uc.user_id
                        WHERE uc.channel_id = ? AND u.enabled = 1
                        """,
                        (channel_id,),
                    )
                    if row is None or not row["n"]:
                        continue
                    min_cutoff = int(row["min_cutoff"] or 0)
                    if min_cutoff <= 0:
                        continue
                    await self.conn.execute(
                        """
                        UPDATE channels
                        SET last_message_id = MAX(last_message_id, ?)
                        WHERE id = ?
                        """,
                        (min_cutoff, channel_id),
                    )
                await self.conn.commit()
            except Exception:
                await self.conn.rollback()
                raise

    # --------------------------------------------------------------- channels

    async def seed_env_channels(self, refs: Sequence[str]) -> None:
        now = iso_utc(utcnow())
        async with self._lock:
            try:
                for raw in refs:
                    try:
                        ref = parse_channel_ref(raw)
                    except ValueError as exc:
                        log.warning(
                            "Пропускаю SOURCE_CHANNELS[%r]: %s", raw, exc
                        )
                        continue
                    await self.conn.execute(
                        """
                        INSERT OR IGNORE INTO channels
                            (key, tg_id, username, title, source, created_at)
                        VALUES (?, ?, ?, NULL, 'env', ?)
                        """,
                        (ref.key, ref.peer_id, ref.username, now),
                    )
                    # Канал уже мог быть добавлен пользователем: повышаем его
                    # до env, чтобы новые пользователи получали подписку.
                    await self.conn.execute(
                        """
                        UPDATE channels
                        SET source = 'env'
                        WHERE lower(key) = lower(?)
                           OR (
                                username IS NOT NULL
                                AND ? IS NOT NULL
                                AND lower(TRIM(username)) = lower(?)
                              )
                        """,
                        (ref.key, ref.username, ref.username),
                    )
                await self.conn.commit()
            except Exception:
                await self.conn.rollback()
                raise

    async def subscribe_env_channels(self, user_id: int) -> int:
        async with self._lock:
            cursor = await self.conn.execute(
                """
                INSERT OR IGNORE INTO user_channels (user_id, channel_id, added_at)
                SELECT ?, id, ? FROM channels
                WHERE source = 'env'
                  AND username IS NOT NULL AND TRIM(username) <> ''
                """,
                (user_id, iso_utc(utcnow())),
            )
            await self.conn.commit()
            return max(cursor.rowcount, 0)

    async def _merge_channels_locked(
        self,
        rows: list[Channel],
        *,
        username: str | None,
        tg_id: int | None,
        title: str | None,
        source: str,
        canonical_id: int | None = None,
    ) -> Channel:
        """Сводит дубликаты канала в одну каноническую запись (под self._lock)."""
        assert rows
        clean_username = (username or "").strip() or None

        def _has_username(row: Channel) -> bool:
            return bool((row.username or "").strip())

        canonical: Channel | None = None
        if canonical_id is not None:
            canonical = next((row for row in rows if row.id == canonical_id), None)
        if canonical is None:
            with_username = [row for row in rows if _has_username(row)]
            if with_username:
                matching = [
                    row
                    for row in with_username
                    if clean_username
                    and (row.username or "").strip().lower() == clean_username.lower()
                ]
                canonical = matching[0] if matching else with_username[0]
            else:
                canonical = rows[0]

        usernames = [clean_username] if clean_username else []
        usernames += [
            (row.username or "").strip()
            for row in [canonical, *rows]
            if (row.username or "").strip()
        ]
        merged_username = usernames[0] if usernames else None

        tg_candidates = [tg_id] + [row.tg_id for row in [canonical, *rows]]
        merged_tg_id = next(
            (value for value in tg_candidates if value is not None), None
        )

        titles = [title, canonical.title] + [row.title for row in rows]
        merged_title = next(
            (value for value in titles if value and value.strip()), canonical.title
        )
        merged_source = (
            "env"
            if source == "env" or any(row.source == "env" for row in rows)
            else "user"
        )
        merged_rows = list({row.id: row for row in [canonical, *rows]}.values())
        merged_last_message_id = max(
            row.last_message_id for row in merged_rows
        )
        created_candidates = [
            row.created_at for row in merged_rows if row.created_at
        ]
        merged_created_at = (
            min(created_candidates) if created_candidates else canonical.created_at
        )
        checked_candidates = [
            row.last_checked_at for row in merged_rows if row.last_checked_at
        ]
        merged_last_checked_at = (
            max(checked_candidates) if checked_candidates else None
        )
        # last_error берём у самой свежей проверки; если проверок не было,
        # сохраняем общую ошибку только когда она одинакова у всех строк.
        if merged_last_checked_at is not None:
            latest_errors = {
                row.last_error
                for row in merged_rows
                if row.last_checked_at == merged_last_checked_at
            }
            if len(latest_errors) == 1:
                merged_last_error = next(iter(latest_errors))
            elif None in latest_errors:
                merged_last_error = None
            else:
                merged_last_error = min(
                    error for error in latest_errors if error is not None
                )
        else:
            all_errors = {row.last_error for row in merged_rows}
            merged_last_error = (
                next(iter(all_errors)) if len(all_errors) == 1 else None
            )
        merged_key = (
            f"@{merged_username.lower()}" if merged_username else canonical.key
        )

        def _media_score(raw: str | None) -> int:
            items = _media_from_json(raw)
            usable = sum(1 for item in items if item.path and not item.skipped)
            return usable or len(items)

        # Сначала переносим подписки и посты, затем удаляем дубликаты:
        # каскад FK не должен унести дочерние строки удаляемого канала.
        for dup in (row for row in rows if row.id != canonical.id):
            dup_subscriptions = await self._fetchall(
                """
                SELECT user_id, added_at, min_message_id, muted_until
                FROM user_channels
                WHERE channel_id = ?
                """,
                (dup.id,),
            )
            for subscription in dup_subscriptions:
                await self.conn.execute(
                    """
                    INSERT INTO user_channels
                        (user_id, channel_id, added_at, min_message_id, muted_until)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(user_id, channel_id) DO UPDATE SET
                        added_at = MIN(user_channels.added_at, excluded.added_at),
                        min_message_id = MAX(
                            user_channels.min_message_id,
                            excluded.min_message_id
                        ),
                        muted_until = NULLIF(MAX(
                            COALESCE(user_channels.muted_until, ''),
                            COALESCE(excluded.muted_until, '')
                        ), '')
                    """,
                    (
                        subscription["user_id"],
                        canonical.id,
                        subscription["added_at"],
                        subscription["min_message_id"],
                        subscription["muted_until"],
                    ),
                )
            await self.conn.execute(
                "DELETE FROM user_channels WHERE channel_id = ?", (dup.id,)
            )
            dup_posts = await self._fetchall(
                "SELECT * FROM posts WHERE channel_id = ?", (dup.id,)
            )
            for dup_post in dup_posts:
                existing = await self._fetchone(
                    """
                    SELECT * FROM posts
                    WHERE channel_id = ? AND message_id = ?
                    """,
                    (canonical.id, dup_post["message_id"]),
                )
                if existing is None:
                    # id поста сохраняем: на него ссылаются post_deliveries.
                    await self.conn.execute(
                        "UPDATE posts SET channel_id = ? WHERE id = ?",
                        (canonical.id, dup_post["id"]),
                    )
                    continue

                # Конфликт по (channel_id, message_id): сводим два поста в один.
                existing_media = existing["media_json"]
                dup_media = dup_post["media_json"]
                if _media_score(dup_media) > _media_score(existing_media):
                    media_json = dup_media
                else:
                    media_json = existing_media or dup_media
                source_ids = sorted(
                    set(parse_int_ids(existing["source_message_ids"] or ""))
                    | set(parse_int_ids(dup_post["source_message_ids"] or ""))
                )
                notified_at = None
                if (
                    existing["notified_at"] is not None
                    and dup_post["notified_at"] is not None
                ):
                    notified_at = existing["notified_at"]
                media_state = existing["media_state"]
                if media_state in (None, "", "pending") and dup_post["media_state"]:
                    media_state = dup_post["media_state"]
                await self.conn.execute(
                    """
                    UPDATE posts
                    SET notified_at = ?, text = ?, url = ?, has_media = ?,
                        source_message_ids = ?, media_json = ?, media_state = ?,
                        mirror_chat_id = ?, mirror_message_ids = ?,
                        mirror_requested_at = ?
                    WHERE id = ?
                    """,
                    (
                        notified_at,
                        existing["text"] or dup_post["text"] or "",
                        existing["url"] or dup_post["url"],
                        1
                        if existing["has_media"] or dup_post["has_media"]
                        else 0,
                        join_int_ids(source_ids),
                        media_json,
                        media_state or "pending",
                        existing["mirror_chat_id"]
                        if existing["mirror_chat_id"] is not None
                        else dup_post["mirror_chat_id"],
                        existing["mirror_message_ids"]
                        or dup_post["mirror_message_ids"],
                        existing["mirror_requested_at"]
                        or dup_post["mirror_requested_at"],
                        existing["id"],
                    ),
                )
                # Состояния доставки обеих версий поста сохраняем.
                await self.conn.execute(
                    """
                    INSERT INTO post_deliveries
                        (post_id, user_id, attempts, last_error,
                         delivered_at, closed_at)
                    SELECT ?, user_id, attempts, last_error,
                           delivered_at, closed_at
                    FROM post_deliveries WHERE post_id = ?
                    ON CONFLICT(post_id, user_id) DO UPDATE SET
                        attempts = MAX(
                            post_deliveries.attempts, excluded.attempts
                        ),
                        last_error = COALESCE(
                            post_deliveries.last_error, excluded.last_error
                        ),
                        delivered_at = COALESCE(
                            post_deliveries.delivered_at,
                            excluded.delivered_at
                        ),
                        closed_at = COALESCE(
                            post_deliveries.closed_at,
                            excluded.closed_at,
                            post_deliveries.delivered_at,
                            excluded.delivered_at
                        )
                    """,
                    (existing["id"], dup_post["id"]),
                )
                await self.conn.execute(
                    "DELETE FROM post_deliveries WHERE post_id = ?",
                    (dup_post["id"],),
                )
                await self.conn.execute(
                    "DELETE FROM posts WHERE id = ?", (dup_post["id"],)
                )
            await self.conn.execute("DELETE FROM channels WHERE id = ?", (dup.id,))

        # Уникальные ключи могли занимать удалённые дубликаты — обновляем после них.
        await self.conn.execute(
            """
            UPDATE channels
            SET key = ?, tg_id = ?, username = ?, title = ?, source = ?,
                last_message_id = ?, created_at = ?,
                last_checked_at = ?, last_error = ?
            WHERE id = ?
            """,
            (
                merged_key,
                merged_tg_id,
                merged_username,
                merged_title,
                merged_source,
                merged_last_message_id,
                merged_created_at,
                merged_last_checked_at,
                merged_last_error,
                canonical.id,
            ),
        )
        row = await self._fetchone(
            "SELECT * FROM channels WHERE id = ?", (canonical.id,)
        )
        assert row is not None
        return _channel_from_row(row)

    async def _find_channel_rows_locked(
        self, key: str, tg_id: int | None, username: str | None
    ) -> list[Channel]:
        """Все строки канала, которые могут конфликтовать по уникальным ключам."""
        rows = await self._fetchall(
            """
            SELECT * FROM channels
            WHERE lower(key) = lower(?)
               OR (? IS NOT NULL AND tg_id = ?)
               OR (
                    username IS NOT NULL
                    AND ? IS NOT NULL
                    AND lower(TRIM(username)) = lower(?)
               )
            ORDER BY id
            """,
            (key, tg_id, tg_id, username, username),
        )
        return [_channel_from_row(row) for row in rows]

    async def add_or_update_channel(
        self, info: ChannelInfo, source: str = "user"
    ) -> tuple[Channel, bool]:
        """Возвращает (канал, был_ли_уже_в_базе)."""
        now = iso_utc(utcnow())
        username = (info.username or "").strip() or None
        key = f"@{username.lower()}" if username else info.key
        async with self._lock:
            for attempt in range(2):
                rows = await self._find_channel_rows_locked(
                    key, info.tg_id, username
                )
                if rows:
                    try:
                        channel = await self._merge_channels_locked(
                            rows,
                            username=username,
                            tg_id=info.tg_id,
                            title=info.title,
                            source=source,
                        )
                        await self.conn.commit()
                        return channel, True
                    except sqlite3.IntegrityError:
                        await self.conn.rollback()
                        if attempt:
                            raise
                        continue
                    except Exception:
                        await self.conn.rollback()
                        raise

                try:
                    cursor = await self.conn.execute(
                        """
                        INSERT INTO channels
                            (key, tg_id, username, title, source, created_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (key, info.tg_id, username, info.title, source, now),
                    )
                except sqlite3.IntegrityError:
                    # Параллельная запись заняла ключ: перечитываем и сливаем.
                    await self.conn.rollback()
                    if attempt:
                        raise
                    continue
                except Exception:
                    await self.conn.rollback()
                    raise
                await self.conn.commit()
                row = await self._fetchone(
                    "SELECT * FROM channels WHERE id = ?", (cursor.lastrowid,)
                )
                assert row is not None
                return _channel_from_row(row), False

            raise RuntimeError("Не удалось сохранить канал после повтора.")

    async def subscribe(self, user_id: int, channel_id: int) -> bool:
        async with self._lock:
            cursor = await self.conn.execute(
                "INSERT OR IGNORE INTO user_channels (user_id, channel_id, added_at) VALUES (?, ?, ?)",
                (user_id, channel_id, iso_utc(utcnow())),
            )
            await self.conn.commit()
            return cursor.rowcount > 0

    async def unsubscribe(self, user_id: int, channel_id: int) -> bool:
        async with self._lock:
            cursor = await self.conn.execute(
                "DELETE FROM user_channels WHERE user_id = ? AND channel_id = ?",
                (user_id, channel_id),
            )
            await self.conn.commit()
            return cursor.rowcount > 0

    async def set_channel_mute(
        self, user_id: int, channel_id: int, until: str | None
    ) -> None:
        """Посты, опубликованные не позже until, пользователю не доставляются."""
        await self._execute(
            """
            UPDATE user_channels SET muted_until = ?
            WHERE user_id = ? AND channel_id = ?
            """,
            (until, user_id, channel_id),
        )

    async def count_user_channels(self, user_id: int) -> int:
        row = await self._fetchone(
            "SELECT COUNT(*) AS n FROM user_channels WHERE user_id = ?", (user_id,)
        )
        return int(row["n"]) if row else 0

    async def count_user_channels_without_username(self, user_id: int) -> int:
        """Подписки на каналы без @username (добавлены ранее по числовому ID)."""
        row = await self._fetchone(
            """
            SELECT COUNT(*) AS n
            FROM channels c
            JOIN user_channels uc ON uc.channel_id = c.id
            WHERE uc.user_id = ?
              AND (c.username IS NULL OR TRIM(c.username) = '')
            """,
            (user_id,),
        )
        return int(row["n"]) if row else 0

    async def list_user_channels_with_status(self, user_id: int) -> list[UserChannel]:
        rows = await self._fetchall(
            """
            SELECT c.*, uc.min_message_id AS min_message_id, uc.muted_until,
                   (SELECT MAX(p.posted_at) FROM posts p WHERE p.channel_id = c.id) AS last_post_at
            FROM channels c
            JOIN user_channels uc ON uc.channel_id = c.id
            WHERE uc.user_id = ?
            ORDER BY lower(COALESCE(c.title, c.username, c.key)), c.id
            """,
            (user_id,),
        )
        return [
            UserChannel(
                channel=_channel_from_row(row),
                last_post_at=row["last_post_at"],
                min_message_id=int(row["min_message_id"] or 0),
                muted_until=row["muted_until"],
            )
            for row in rows
        ]

    async def known_channel_message_id(self, channel_id: int) -> int:
        """Максимальный известный ID сообщения канала без обращения к Telegram."""
        row = await self._fetchone(
            """
            SELECT MAX(
                COALESCE((SELECT last_message_id FROM channels WHERE id = ?), 0),
                COALESCE((SELECT MAX(message_id) FROM posts WHERE channel_id = ?), 0)
            ) AS value
            """,
            (channel_id, channel_id),
        )
        return int(row["value"] or 0) if row else 0

    async def find_user_channel_by_ref(self, user_id: int, raw: str) -> Channel | None:
        try:
            ref = parse_channel_ref(raw)
        except ValueError:
            return None
        row = await self._fetchone(
            """
            SELECT c.*
            FROM channels c
            JOIN user_channels uc ON uc.channel_id = c.id
            WHERE uc.user_id = ?
              AND (c.key = ?
                   OR (c.tg_id IS NOT NULL AND c.tg_id = ?)
                   OR (c.username IS NOT NULL AND ? IS NOT NULL AND lower(c.username) = lower(?)))
            ORDER BY c.id
            LIMIT 1
            """,
            (user_id, ref.key, ref.peer_id, ref.username, ref.username),
        )
        return _channel_from_row(row) if row else None

    async def channels_to_collect(self) -> list[Channel]:
        """Публичные каналы, у которых есть хотя бы один подписчик.

        Каналы без @username (добавленные ранее по числовому ID) не собираем:
        Telethon не может открыть их без access_hash.

        Собираем даже при паузе у всех подписчиков: курсор канала продолжает
        двигаться, поэтому после /resume не приходит залп пропущенных постов.
        """
        rows = await self._fetchall(
            """
            SELECT DISTINCT c.*
            FROM channels c
            JOIN user_channels uc ON uc.channel_id = c.id
            WHERE c.username IS NOT NULL AND TRIM(c.username) <> ''
            ORDER BY c.id
            """
        )
        return [_channel_from_row(row) for row in rows]

    async def channels_without_username(self) -> list[Channel]:
        """Каналы без @username: старые записи, добавленные по числовому ID."""
        rows = await self._fetchall(
            """
            SELECT *
            FROM channels
            WHERE username IS NULL OR TRIM(username) = ''
            ORDER BY id
            """
        )
        return [_channel_from_row(row) for row in rows]

    async def last_channel_check_at(self, user_id: int) -> str | None:
        row = await self._fetchone(
            """
            SELECT MAX(c.last_checked_at) AS t
            FROM channels c
            JOIN user_channels uc ON uc.channel_id = c.id
            WHERE uc.user_id = ?
            """,
            (user_id,),
        )
        return row["t"] if row else None

    async def update_channel_meta(
        self, channel_id: int, tg_id: int, username: str | None, title: str | None
    ) -> Channel | None:
        """Обновляет метаданные; при конфликте уникальности сливает дубликаты."""
        clean_username = (username or "").strip() or None
        async with self._lock:
            row = await self._fetchone(
                "SELECT * FROM channels WHERE id = ?", (channel_id,)
            )
            if row is None:
                return None
            channel = _channel_from_row(row)
            ref_key = f"@{clean_username.lower()}" if clean_username else channel.key
            conflicts = await self._fetchall(
                """
                SELECT * FROM channels
                WHERE id <> ?
                  AND (
                        lower(key) = lower(?)
                     OR (tg_id IS NOT NULL AND tg_id = ?)
                     OR (
                            username IS NOT NULL
                            AND ? IS NOT NULL
                            AND lower(TRIM(username)) = lower(?)
                        )
                  )
                ORDER BY id
                """,
                (channel_id, ref_key, tg_id, clean_username, clean_username),
            )
            rows = [channel] + [_channel_from_row(item) for item in conflicts]
            try:
                merged = await self._merge_channels_locked(
                    rows,
                    username=clean_username,
                    tg_id=tg_id,
                    title=title,
                    source=channel.source,
                    canonical_id=channel_id,
                )
                await self.conn.commit()
                return merged
            except Exception:
                await self.conn.rollback()
                raise

    async def update_channel_progress(
        self,
        channel_id: int,
        last_message_id: int,
        checked_at: str,
        error: str | None = None,
    ) -> None:
        await self._execute(
            """
            UPDATE channels
            SET last_message_id = MAX(last_message_id, ?),
                last_checked_at = ?,
                last_error = ?
            WHERE id = ?
            """,
            (last_message_id, checked_at, error, channel_id),
        )

    async def set_channel_error(self, channel_id: int, error: str) -> None:
        await self._execute(
            "UPDATE channels SET last_error = ?, last_checked_at = ? WHERE id = ?",
            (error[:500], iso_utc(utcnow()), channel_id),
        )

    # ------------------------------------------------------------------ posts

    async def insert_posts(
        self,
        channel_id: int,
        posts: Iterable[NewPost],
        *,
        notify: bool = True,
    ) -> int:
        """Сохраняет посты. notify=False — оставить их в очереди на рассылку."""
        now = iso_utc(utcnow())
        rows = [
            (
                channel_id,
                post.message_id,
                post.text,
                post.posted_at,
                post.url,
                1 if post.has_media else 0,
                join_int_ids(post.source_message_ids or (post.message_id,)),
                now,
                now if notify else None,
            )
            for post in posts
        ]
        if not rows:
            return 0
        async with self._lock:
            cursor = await self.conn.executemany(
                """
                INSERT OR IGNORE INTO posts
                    (channel_id, message_id, text, posted_at, url, has_media,
                     source_message_ids, created_at, notified_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            await self.conn.commit()
            return max(cursor.rowcount, 0)

    async def mark_post_pending(self, channel_id: int, message_id: int) -> None:
        """Возвращает пост в очередь рассылки (последний пост при первом сборе)."""
        await self._execute(
            "UPDATE posts SET notified_at = NULL WHERE channel_id = ? AND message_id = ?",
            (channel_id, message_id),
        )

    async def list_pending_posts(
        self, limit: int | None = None
    ) -> list[PendingPost]:
        query = """
            SELECT p.*, c.title AS channel_title, c.username AS channel_username,
                   c.tg_id AS channel_tg_id
            FROM posts p
            JOIN channels c ON c.id = p.channel_id
            WHERE p.notified_at IS NULL
            ORDER BY p.posted_at, p.id
        """
        if limit is None:
            rows = await self._fetchall(query)
        else:
            rows = await self._fetchall(query + " LIMIT ?", (limit,))
        return [_pending_from_row(row) for row in rows]

    async def list_pending_posts_missing_media(
        self, channel_id: int
    ) -> list[PendingPost]:
        """Pending-посты с медиа, для которых медиа ещё не обработано.

        NULL в media_json означает, что скачивание не завершалось (например,
        процесс остановили посреди прохода). Пустой список в media_json — уже
        обработанный пост, который можно отправлять текстом со ссылкой.
        """
        rows = await self._fetchall(
            """
            SELECT p.*, c.title AS channel_title, c.username AS channel_username,
                   c.tg_id AS channel_tg_id
            FROM posts p
            JOIN channels c ON c.id = p.channel_id
            WHERE p.channel_id = ?
              AND p.notified_at IS NULL
              AND p.has_media = 1
              AND p.media_json IS NULL
              AND EXISTS (
                  SELECT 1
                  FROM user_channels uc
                  JOIN users u ON u.id = uc.user_id
                  WHERE uc.channel_id = p.channel_id
                    AND u.enabled = 1
                    AND uc.min_message_id < p.message_id
                    AND (uc.muted_until IS NULL OR uc.muted_until < p.posted_at)
              )
            ORDER BY p.posted_at, p.id
            """,
            (channel_id,),
        )
        return [_pending_from_row(row) for row in rows]

    async def set_post_media(
        self, channel_id: int, message_id: int, media: Sequence[MediaItem]
    ) -> None:
        """Сохраняет список скачанных медиафайлов поста."""
        payload = json.dumps(
            [
                {
                    "kind": item.kind,
                    "path": item.path,
                    "size": item.size,
                    "skipped": item.skipped,
                }
                for item in media
            ],
            ensure_ascii=False,
        )
        await self._execute(
            "UPDATE posts SET media_json = ? WHERE channel_id = ? AND message_id = ?",
            (payload, channel_id, message_id),
        )

    async def get_post_mirror(self, post_id: int) -> PostMirrorState | None:
        row = await self._fetchone(
            """
            SELECT id, media_state, mirror_chat_id, mirror_message_ids,
                   mirror_requested_at
            FROM posts WHERE id = ?
            """,
            (post_id,),
        )
        if row is None:
            return None
        return PostMirrorState(
            post_id=row["id"],
            media_state=row["media_state"],
            mirror_chat_id=row["mirror_chat_id"],
            mirror_message_ids=parse_int_ids(row["mirror_message_ids"]),
            mirror_requested_at=row["mirror_requested_at"],
        )

    async def mark_post_mirror_requested(self, post_id: int, requested_at: str) -> None:
        """Пост переслан боту: ждём id сообщений из его апдейтов."""
        await self._execute(
            """
            UPDATE posts
            SET media_state = 'requested', mirror_requested_at = ?
            WHERE id = ?
            """,
            (requested_at, post_id),
        )

    async def reset_post_mirror(self, post_id: int) -> None:
        """Сбрасывает старые id перед повторной пересылкой поста боту."""
        await self._execute(
            """
            UPDATE posts
            SET mirror_chat_id = NULL, mirror_message_ids = NULL,
                mirror_requested_at = NULL, media_state = 'pending'
            WHERE id = ?
            """,
            (post_id,),
        )

    async def attach_mirror_message(
        self,
        channel_tg_id: int,
        source_message_id: int,
        chat_id: int,
        message_id: int,
    ) -> int | None:
        """Сохраняет id сообщения из чата бота для поста-источника.

        В личных чатах id сообщений у каждого аккаунта свои, поэтому id,
        которые видит бот, нельзя получить из сессии сборщика — только из
        входящих пересылок.
        """
        rows = await self._fetchall(
            """
            SELECT p.id, p.source_message_ids, p.mirror_message_ids
            FROM posts p
            JOIN channels c ON c.id = p.channel_id
            WHERE c.tg_id = ? AND p.notified_at IS NULL
            ORDER BY p.id DESC
            """,
            (channel_tg_id,),
        )
        for row in rows:
            if source_message_id not in parse_int_ids(row["source_message_ids"]):
                continue
            ids = list(parse_int_ids(row["mirror_message_ids"]))
            if message_id in ids:
                return row["id"]
            ids.append(message_id)
            await self._execute(
                """
                UPDATE posts SET mirror_chat_id = ?, mirror_message_ids = ?
                WHERE id = ?
                """,
                (chat_id, join_int_ids(sorted(ids)), row["id"]),
            )
            return row["id"]
        return None

    async def set_post_mirror(
        self, post_id: int, chat_id: int, message_ids: Iterable[int]
    ) -> None:
        """Запоминает, где лежит копия поста в чате бота."""
        await self._execute(
            """
            UPDATE posts
            SET mirror_chat_id = ?, mirror_message_ids = ?, media_state = 'ok'
            WHERE id = ?
            """,
            (chat_id, join_int_ids(sorted(message_ids)), post_id),
        )

    async def mark_post_mirror_failed(self, post_id: int) -> None:
        """Пост нельзя скопировать: дальше шлём текстовую версию со ссылкой."""
        await self._execute(
            "UPDATE posts SET media_state = 'failed' WHERE id = ?", (post_id,)
        )

    async def mark_post_notified(self, post_id: int, notified_at: str) -> None:
        await self._execute(
            "UPDATE posts SET notified_at = ? WHERE id = ?", (notified_at, post_id)
        )

    # -------------------------------------------------------- delivery states

    async def get_delivery_states(self, post_id: int) -> dict[int, DeliveryState]:
        """Состояния доставки поста по пользователям (user_id -> состояние)."""
        async with self._lock:
            rows = await self._fetchall(
                "SELECT * FROM post_deliveries WHERE post_id = ?", (post_id,)
            )
        return {int(row["user_id"]): _delivery_from_row(row) for row in rows}

    @staticmethod
    def is_delivery_closed(state: DeliveryState | None) -> bool:
        """Пара (пост, пользователь) больше не требует попыток доставки."""
        return is_delivery_closed(state)

    async def record_delivery_success(
        self, post_id: int, user_id: int, at: str
    ) -> DeliveryState:
        async with self._lock:
            try:
                await self.conn.execute(
                    """
                    INSERT INTO post_deliveries
                        (post_id, user_id, attempts, delivered_at, closed_at)
                    VALUES (?, ?, 1, ?, ?)
                    ON CONFLICT(post_id, user_id) DO UPDATE SET
                        attempts = attempts + 1,
                        last_error = NULL,
                        delivered_at = excluded.delivered_at,
                        closed_at = excluded.closed_at
                    """,
                    (post_id, user_id, at, at),
                )
                await self.conn.commit()
                row = await self._fetchone(
                    "SELECT * FROM post_deliveries WHERE post_id = ? AND user_id = ?",
                    (post_id, user_id),
                )
            except Exception:
                await self.conn.rollback()
                raise
        assert row is not None
        return _delivery_from_row(row)

    async def close_delivery(
        self,
        post_id: int,
        user_id: int,
        reason: str = "",
        *,
        at: str | None = None,
    ) -> DeliveryState | None:
        """Закрывает пару (пост, пользователь) без новой попытки отправки."""
        at = at or iso_utc(utcnow())
        async with self._lock:
            try:
                row = await self._fetchone(
                    "SELECT * FROM post_deliveries WHERE post_id = ? AND user_id = ?",
                    (post_id, user_id),
                )
                if row is None:
                    return None
                await self.conn.execute(
                    """
                    UPDATE post_deliveries
                    SET closed_at = COALESCE(closed_at, ?),
                        last_error = COALESCE(last_error, ?)
                    WHERE post_id = ? AND user_id = ?
                    """,
                    (at, (reason or "")[:500] or None, post_id, user_id),
                )
                await self.conn.commit()
                updated = await self._fetchone(
                    "SELECT * FROM post_deliveries WHERE post_id = ? AND user_id = ?",
                    (post_id, user_id),
                )
            except Exception:
                await self.conn.rollback()
                raise
        assert updated is not None
        return _delivery_from_row(updated)

    async def record_delivery_failure(
        self,
        post_id: int,
        user_id: int,
        error: str,
        max_attempts: int = MAX_DELIVERY_ATTEMPTS,
        at: str | None = None,
    ) -> DeliveryState:
        """Учитывает неудачную попытку; после max_attempts тихо закрывает пару."""
        at = at or iso_utc(utcnow())
        async with self._lock:
            try:
                await self.conn.execute(
                    """
                    INSERT INTO post_deliveries (post_id, user_id, attempts, last_error)
                    VALUES (?, ?, 1, ?)
                    ON CONFLICT(post_id, user_id) DO UPDATE SET
                        attempts = attempts + 1,
                        last_error = excluded.last_error
                    """,
                    (post_id, user_id, (error or "")[:500]),
                )
                await self.conn.execute(
                    """
                    UPDATE post_deliveries
                    SET closed_at = ?
                    WHERE post_id = ? AND user_id = ?
                      AND closed_at IS NULL AND attempts >= ?
                    """,
                    (at, post_id, user_id, max_attempts),
                )
                await self.conn.commit()
                row = await self._fetchone(
                    "SELECT * FROM post_deliveries WHERE post_id = ? AND user_id = ?",
                    (post_id, user_id),
                )
            except Exception:
                await self.conn.rollback()
                raise
        assert row is not None
        return _delivery_from_row(row)

    # ----------------------------------------------------------------- helpers

    async def _fetchone(self, sql: str, params: tuple = ()) -> aiosqlite.Row | None:
        cursor = await self.conn.execute(sql, params)
        row = await cursor.fetchone()
        await cursor.close()
        return row

    async def _fetchall(self, sql: str, params: tuple = ()) -> list[aiosqlite.Row]:
        cursor = await self.conn.execute(sql, params)
        rows = await cursor.fetchall()
        await cursor.close()
        return list(rows)

    async def _execute(self, sql: str, params: tuple = ()) -> None:
        async with self._lock:
            await self.conn.execute(sql, params)
            await self.conn.commit()
