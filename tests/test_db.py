from __future__ import annotations

import sqlite3
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

from newsbot.db import Database
from newsbot.models import ChannelInfo, MediaItem, NewPost
from newsbot.utils import iso_utc


def make_post(
    message_id: int,
    text: str,
    posted_at: str,
    url: str | None = None,
    *,
    has_media: bool = False,
    source_ids: tuple[int, ...] | None = None,
) -> NewPost:
    return NewPost(
        message_id=message_id,
        source_message_ids=source_ids or (message_id,),
        text=text,
        posted_at=posted_at,
        url=url,
        has_media=has_media,
    )

LEGACY_SCHEMA = """
CREATE TABLE users (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    tg_id            INTEGER NOT NULL UNIQUE,
    username         TEXT,
    first_name       TEXT,
    timezone         TEXT NOT NULL,
    digest_time      TEXT NOT NULL,
    enabled          INTEGER NOT NULL DEFAULT 1,
    last_digest_at   TEXT,
    last_digest_date TEXT,
    created_at       TEXT NOT NULL
);

CREATE TABLE channels (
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

CREATE TABLE user_channels (
    user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    added_at   TEXT NOT NULL,
    PRIMARY KEY (user_id, channel_id)
);

CREATE TABLE posts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    channel_id  INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    message_id  INTEGER NOT NULL,
    text        TEXT NOT NULL DEFAULT '',
    posted_at   TEXT NOT NULL,
    url         TEXT,
    has_media   INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL,
    UNIQUE (channel_id, message_id)
);
"""


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.sqlite3")
        await self.db.connect()

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self._tmp.cleanup()

    async def test_pending_posts_and_subscribers(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        user = await self.db.ensure_user(100, "tester", "Test", now=now)
        self.assertTrue(user.enabled)

        info = ChannelInfo(
            key="@test", tg_id=-1001234567890, username="test", title="Тест"
        )
        channel, known = await self.db.add_or_update_channel(info)
        self.assertFalse(known)
        self.assertTrue(await self.db.subscribe(user.id, channel.id))

        self.assertEqual(await self.db.count_user_channels(user.id), 1)
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()], [channel.id]
        )
        self.assertEqual(
            [item.id for item in await self.db.list_channel_subscribers(channel.id)],
            [user.id],
        )

        posted_at = iso_utc(now - timedelta(hours=1))
        inserted = await self.db.insert_posts(
            channel.id,
            [make_post(1, "Первая новость", posted_at, "https://t.me/test/1")],
            notify=False,
        )
        self.assertEqual(inserted, 1)
        self.assertEqual(
            await self.db.insert_posts(
                channel.id,
                [make_post(1, "Дубль", posted_at)],
            ),
            0,
        )

        pending = await self.db.list_pending_posts()
        self.assertEqual([post.text for post in pending], ["Первая новость"])
        self.assertEqual(pending[0].channel_title, "Тест")
        self.assertEqual(pending[0].channel_username, "test")
        self.assertEqual(pending[0].url, "https://t.me/test/1")

        await self.db.mark_post_notified(pending[0].id, iso_utc(now))
        self.assertEqual(await self.db.list_pending_posts(), [])

        # Уведомление о новом посте из insert_posts(notify=True) не ждёт рассылки.
        await self.db.insert_posts(
            channel.id,
            [make_post(2, "Вторая новость", posted_at)],
        )
        self.assertEqual(await self.db.list_pending_posts(), [])

        # Пауза выключает доставку, но канал продолжает собираться,
        # чтобы курсор не отставал и после /resume не было залпа.
        await self.db.set_user_enabled(user.id, False)
        self.assertEqual(await self.db.list_channel_subscribers(channel.id), [])
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()], [channel.id]
        )

        self.assertTrue(await self.db.unsubscribe(user.id, channel.id))
        self.assertEqual(await self.db.channels_to_collect(), [])

    async def test_channels_without_username_are_not_collected(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        user = await self.db.ensure_user(100, "tester", "Test", now=now)

        normal, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-1001, username="test", title="Тест")
        )
        await self.db.subscribe(user.id, normal.id)

        bad: list[int] = []
        for key, tg_id, username in (
            ("id:-100555", -100555, None),
            ("id:-100556", -100556, ""),
            ("id:-100557", -100557, "  "),
        ):
            cursor = await self.db.conn.execute(
                """
                INSERT INTO channels (key, tg_id, username, title, source, created_at)
                VALUES (?, ?, ?, NULL, 'user', ?)
                """,
                (key, tg_id, username, iso_utc(now)),
            )
            await self.db.conn.commit()
            channel_id = int(cursor.lastrowid or 0)
            bad.append(channel_id)
            await self.db.subscribe(user.id, channel_id)

        # Собираем только канал с публичным @username.
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()], [normal.id]
        )
        # NULL, пустой и пробельный username — все считаются legacy-записями.
        self.assertEqual(
            [item.id for item in await self.db.channels_without_username()], bad
        )
        self.assertEqual(await self.db.count_user_channels_without_username(user.id), 3)

        # Повторное добавление по @username «оживляет» старую запись.
        legacy, known = await self.db.add_or_update_channel(
            ChannelInfo(key="@legacy", tg_id=-100555, username="legacy", title="Legacy")
        )
        self.assertTrue(known)
        self.assertEqual(legacy.id, bad[0])
        self.assertEqual(legacy.key, "@legacy")
        self.assertEqual(legacy.username, "legacy")
        self.assertEqual(legacy.tg_id, -100555)
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()],
            [normal.id, bad[0]],
        )
        self.assertEqual(
            [item.id for item in await self.db.channels_without_username()], bad[1:]
        )
        self.assertEqual(await self.db.count_user_channels_without_username(user.id), 2)

        # Числовой ID больше не находится: тихий None, без исключения.
        self.assertIsNone(await self.db.find_user_channel_by_ref(user.id, "-100123"))

    async def test_seed_env_channels_skips_numeric_ids(self) -> None:
        await self.db.seed_env_channels(["-100123"])
        cursor = await self.db.conn.execute("SELECT COUNT(*) FROM channels")
        row = await cursor.fetchone()
        self.assertEqual(row[0], 0)

    async def test_env_channels_without_username_are_not_subscribed(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        user = await self.db.ensure_user(300, "legacy", "Legacy", now=now)
        await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('id:-100999', -100999, NULL, NULL, 'env', ?)
            """,
            (iso_utc(now),),
        )
        await self.db.conn.commit()

        self.assertEqual(await self.db.subscribe_env_channels(user.id), 0)
        self.assertEqual(await self.db.count_user_channels(user.id), 0)

    async def test_add_or_update_merges_duplicate_channel_rows(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        created = iso_utc(now)
        old_check = iso_utc(now - timedelta(hours=2))
        new_check = iso_utc(now - timedelta(minutes=5))
        user = await self.db.ensure_user(100, "tester", "Test", now=now)
        bob = await self.db.ensure_user(101, "bob", "Bob", now=now)

        # Дубликат из прода: строка с @username и строка по числовому ID.
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels
                (key, tg_id, username, title, source, created_at,
                 last_checked_at, last_error)
            VALUES ('@codecamp', NULL, 'codecamp', 'Camp', 'user', ?, ?, ?)
            """,
            (created, old_check, "старая ошибка"),
        )
        username_id = int(cursor.lastrowid or 0)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels
                (key, tg_id, username, title, source, created_at,
                 last_checked_at, last_error)
            VALUES ('id:-100777', -100777, NULL, 'ID row', 'env', ?, ?, NULL)
            """,
            (created, new_check),
        )
        id_row_id = int(cursor.lastrowid or 0)
        await self.db.conn.commit()

        await self.db.subscribe(user.id, id_row_id)
        await self.db.subscribe(bob.id, username_id)
        await self.db.insert_posts(
            username_id,
            [
                make_post(1, "Из username-строки", created),
                make_post(2, "Только username", created),
            ],
            notify=False,
        )
        await self.db.insert_posts(
            id_row_id,
            [
                make_post(1, "Из ID-строки", created),
                make_post(3, "Только ID", created),
            ],
            notify=False,
        )

        merged, known = await self.db.add_or_update_channel(
            ChannelInfo(
                key="@codecamp", tg_id=-100777, username="codecamp", title="Camp News"
            )
        )

        self.assertTrue(known)
        self.assertEqual(merged.id, username_id)
        self.assertEqual(merged.key, "@codecamp")
        self.assertEqual(merged.username, "codecamp")
        self.assertEqual(merged.tg_id, -100777)
        self.assertEqual(merged.source, "env")
        # Более свежая проверка без ошибки очищает старую ошибку.
        self.assertEqual(merged.last_checked_at, new_check)
        self.assertIsNone(merged.last_error)
        rows = await self.db._fetchall("SELECT id FROM channels")
        self.assertEqual([row["id"] for row in rows], [username_id])

        # Подписки обеих строк сохранены.
        self.assertEqual(
            [u.id for u in await self.db.list_channel_subscribers(username_id)],
            [user.id, bob.id],
        )
        # Конфликтный message_id=1 остался от канонической строки,
        # уникальные посты перенесены без конфликтов.
        post_rows = await self.db._fetchall(
            "SELECT message_id, text, channel_id FROM posts ORDER BY message_id"
        )
        self.assertEqual(
            [(row["message_id"], row["text"], row["channel_id"]) for row in post_rows],
            [
                (1, "Из username-строки", username_id),
                (2, "Только username", username_id),
                (3, "Только ID", username_id),
            ],
        )
        self.assertEqual(await self.db.channels_without_username(), [])
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()], [username_id]
        )

    async def test_update_channel_meta_conflict_merges_rows(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        created = iso_utc(now)
        user = await self.db.ensure_user(200, "tester", "Test", now=now)

        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('id:-100888', -100888, NULL, 'ID row', 'user', ?)
            """,
            (created,),
        )
        legacy_id = int(cursor.lastrowid or 0)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('@camp', NULL, 'camp', 'Camp', 'user', ?)
            """,
            (created,),
        )
        username_id = int(cursor.lastrowid or 0)
        await self.db.conn.commit()

        await self.db.subscribe(user.id, legacy_id)
        await self.db.insert_posts(
            legacy_id, [make_post(5, "Старый пост", created)], notify=False
        )

        # Резолвер нашёл @camp и tg_id, который уже занят legacy-строкой.
        merged = await self.db.update_channel_meta(
            username_id, -100888, "camp", "Camp News"
        )

        assert merged is not None
        self.assertEqual(merged.id, username_id)
        self.assertEqual(merged.key, "@camp")
        self.assertEqual(merged.username, "camp")
        self.assertEqual(merged.tg_id, -100888)
        rows = await self.db._fetchall("SELECT id FROM channels")
        self.assertEqual([row["id"] for row in rows], [username_id])
        self.assertEqual(
            [u.id for u in await self.db.list_channel_subscribers(username_id)],
            [user.id],
        )
        self.assertEqual(
            [post.text for post in await self.db.list_pending_posts()],
            ["Старый пост"],
        )

    async def test_add_or_update_merges_id_row_into_username_row(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        created_id = iso_utc(now - timedelta(hours=1))
        created_user = iso_utc(now)
        user_both = await self.db.ensure_user(301, "both", "Both", now=now)
        user_loser = await self.db.ensure_user(302, "loser", "Loser", now=now)

        # ID-строка идёт первой, username-строка — второй.
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels
                (key, tg_id, username, title, source, last_message_id,
                 created_at, last_checked_at, last_error)
            VALUES ('id:-100777', -100777, NULL, 'ID title', 'env', 5,
                    ?, ?, 'старая ошибка')
            """,
            (created_id, iso_utc(now - timedelta(hours=2))),
        )
        id_row = int(cursor.lastrowid or 0)
        latest_check = iso_utc(now - timedelta(minutes=5))
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels
                (key, tg_id, username, title, source, last_message_id,
                 created_at, last_checked_at, last_error)
            VALUES ('@legacy', NULL, 'legacy', 'Name', 'user', 3,
                    ?, ?, 'свежая ошибка')
            """,
            (created_user, latest_check),
        )
        username_row = int(cursor.lastrowid or 0)
        await self.db.conn.commit()

        await self.db.subscribe(user_both.id, id_row)
        await self.db.subscribe(user_both.id, username_row)
        await self.db.subscribe(user_loser.id, id_row)

        # У username-строки пост уже помечен notified, у ID-строки тот же
        # message_id ещё pending и с медиа: pending и медиа должны победить.
        await self.db.insert_posts(
            username_row,
            [
                make_post(
                    7,
                    "Старый текст",
                    created_user,
                    None,
                    source_ids=(7,),
                )
            ],
            notify=True,
        )
        await self.db.insert_posts(
            id_row,
            [
                make_post(
                    7,
                    "",
                    created_id,
                    "https://t.me/legacy/7",
                    has_media=True,
                    source_ids=(7, 8),
                ),
                make_post(9, "Только у ID", created_id),
            ],
            notify=False,
        )
        media_path = str(
            Path(self._tmp.name) / "media" / str(id_row) / "7" / "photo.jpg"
        )
        await self.db.set_post_media(
            id_row,
            7,
            (MediaItem(kind="photo", path=media_path, size=5),),
        )

        merged, known = await self.db.add_or_update_channel(
            ChannelInfo(
                key="@legacy",
                tg_id=-100777,
                username="legacy",
                title="Legacy",
            )
        )

        self.assertTrue(known)
        self.assertEqual(merged.id, username_row)
        self.assertEqual(merged.key, "@legacy")
        self.assertEqual(merged.username, "legacy")
        self.assertEqual(merged.tg_id, -100777)
        self.assertEqual(merged.source, "env")
        self.assertEqual(merged.created_at, created_id)
        self.assertEqual(merged.last_message_id, 5)
        # last_checked_at — максимум, last_error — от самой свежей проверки.
        self.assertEqual(merged.last_checked_at, latest_check)
        self.assertEqual(merged.last_error, "свежая ошибка")
        rows = await self.db._fetchall("SELECT id FROM channels")
        self.assertEqual([row["id"] for row in rows], [username_row])

        self.assertEqual(await self.db.count_user_channels(user_both.id), 1)
        self.assertEqual(await self.db.count_user_channels(user_loser.id), 1)
        self.assertEqual(
            sorted(
                u.id
                for u in await self.db.list_channel_subscribers(username_row)
            ),
            sorted([user_both.id, user_loser.id]),
        )

        pending = await self.db.list_pending_posts()
        self.assertEqual(
            sorted(post.message_id for post in pending), [7, 9]
        )
        post7 = next(post for post in pending if post.message_id == 7)
        self.assertEqual(post7.channel_id, username_row)
        self.assertEqual(post7.text, "Старый текст")
        self.assertEqual(post7.url, "https://t.me/legacy/7")
        self.assertTrue(post7.has_media)
        self.assertEqual(post7.source_message_ids, (7, 8))
        self.assertEqual([item.path for item in post7.media], [media_path])

        self.assertEqual(await self.db.channels_without_username(), [])
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()],
            [username_row],
        )
        self.assertEqual(await self.db._fetchall("PRAGMA foreign_key_check"), [])

    async def test_channel_merge_preserves_delivery_attempts(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        created = iso_utc(now)
        user_open = await self.db.ensure_user(401, "open", "Open", now=now)
        user_done = await self.db.ensure_user(402, "done", "Done", now=now)

        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('id:-100999', -100999, NULL, 'ID', 'user', ?)
            """,
            (created,),
        )
        id_row = int(cursor.lastrowid or 0)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('@merge', NULL, 'merge', 'Merge', 'user', ?)
            """,
            (created,),
        )
        username_row = int(cursor.lastrowid or 0)
        await self.db.conn.commit()

        await self.db.insert_posts(
            username_row, [make_post(5, "Новость", created)], notify=False
        )
        await self.db.insert_posts(
            id_row, [make_post(5, "Новость", created)], notify=False
        )
        canonical_post = (
            await self.db._fetchone(
                "SELECT id FROM posts WHERE channel_id = ? AND message_id = 5",
                (username_row,),
            )
        )["id"]
        loser_post = (
            await self.db._fetchone(
                "SELECT id FROM posts WHERE channel_id = ? AND message_id = 5",
                (id_row,),
            )
        )["id"]

        # Пара user_open: 2 попытки у канонического поста и 3 у дубликата.
        for _ in range(2):
            await self.db.record_delivery_failure(
                canonical_post, user_open.id, "canonical"
            )
        for _ in range(3):
            await self.db.record_delivery_failure(
                loser_post, user_open.id, "loser"
            )
        # Пара user_done: доставка на каноническом, ошибка на дубликате.
        await self.db.record_delivery_success(
            canonical_post, user_done.id, created
        )
        await self.db.record_delivery_failure(loser_post, user_done.id, "loser")

        merged, _ = await self.db.add_or_update_channel(
            ChannelInfo(
                key="@merge", tg_id=-100999, username="merge", title="Merge"
            )
        )
        self.assertEqual(merged.id, username_row)

        pending = await self.db.list_pending_posts()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].id, canonical_post)
        states = await self.db.get_delivery_states(canonical_post)
        self.assertEqual(states[user_open.id].attempts, 3)
        self.assertIsNone(states[user_open.id].closed_at)
        self.assertIsNone(states[user_open.id].delivered_at)
        self.assertEqual(states[user_done.id].attempts, 1)
        self.assertEqual(states[user_done.id].delivered_at, created)
        self.assertIsNotNone(states[user_done.id].closed_at)
        leftover = await self.db._fetchall(
            "SELECT * FROM post_deliveries WHERE post_id = ?", (loser_post,)
        )
        self.assertEqual(leftover, [])

    async def test_subscriptions_are_isolated(self) -> None:
        now = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)
        alice = await self.db.ensure_user(1, "alice", "Alice", now=now)
        bob = await self.db.ensure_user(2, "bob", "Bob", now=now)

        alice_channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@alice", tg_id=-1001, username="alice", title="Alice News")
        )
        bob_channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@bob", tg_id=-1002, username="bob", title="Bob News")
        )
        shared_channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@shared", tg_id=-1003, username="shared", title="Shared")
        )
        await self.db.subscribe(alice.id, alice_channel.id)
        await self.db.subscribe(alice.id, shared_channel.id)
        await self.db.subscribe(bob.id, bob_channel.id)
        await self.db.subscribe(bob.id, shared_channel.id)

        await self.db.insert_posts(
            alice_channel.id,
            [make_post(1, "Новость Алисы", iso_utc(now - timedelta(minutes=90)))],
            notify=False,
        )
        await self.db.insert_posts(
            bob_channel.id,
            [make_post(1, "Новость Боба", iso_utc(now - timedelta(minutes=50)))],
            notify=False,
        )
        await self.db.insert_posts(
            shared_channel.id,
            [make_post(1, "Общая новость", iso_utc(now - timedelta(minutes=10)))],
            notify=False,
        )

        self.assertEqual(
            {post.text for post in await self.db.list_pending_posts()},
            {"Новость Алисы", "Новость Боба", "Общая новость"},
        )
        self.assertEqual(
            [user.id for user in await self.db.list_channel_subscribers(alice_channel.id)],
            [alice.id],
        )
        self.assertEqual(
            [user.id for user in await self.db.list_channel_subscribers(shared_channel.id)],
            [alice.id, bob.id],
        )

        alice_channels = await self.db.list_user_channels_with_status(alice.id)
        bob_channels = await self.db.list_user_channels_with_status(bob.id)
        self.assertEqual(
            {item.channel.key for item in alice_channels}, {"@alice", "@shared"}
        )
        self.assertEqual(
            {item.channel.key for item in bob_channels}, {"@bob", "@shared"}
        )

        self.assertIsNone(await self.db.last_channel_check_at(alice.id))
        self.assertIsNone(await self.db.last_channel_check_at(bob.id))
        await self.db.update_channel_progress(
            alice_channel.id, 10, iso_utc(now)
        )
        self.assertEqual(await self.db.last_channel_check_at(alice.id), iso_utc(now))
        self.assertIsNone(await self.db.last_channel_check_at(bob.id))

    async def test_env_seed_and_subscription(self) -> None:
        await self.db.seed_env_channels(["@one", "https://t.me/two", "bad ref !!"])
        user = await self.db.ensure_user(200, None, None)
        self.assertEqual(await self.db.subscribe_env_channels(user.id), 2)
        self.assertEqual(await self.db.count_user_channels(user.id), 2)

    async def test_env_seed_promotes_existing_username_row(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('@promo', NULL, 'promo', 'Promo', 'user', ?)
            """,
            (iso_utc(now),),
        )
        row_id = int(cursor.lastrowid or 0)
        await self.db.conn.commit()

        await self.db.seed_env_channels(["https://t.me/promo"])

        rows = await self.db._fetchall("SELECT id, source FROM channels")
        self.assertEqual([(row["id"], row["source"]) for row in rows], [(row_id, "env")])
        user = await self.db.ensure_user(201, None, None)
        self.assertEqual(await self.db.subscribe_env_channels(user.id), 1)
        self.assertEqual(await self.db.count_user_channels(user.id), 1)

    async def test_merge_rolls_back_all_changes_on_error(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        created = iso_utc(now)
        user = await self.db.ensure_user(210, "rollback", "Rollback", now=now)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('@roll', NULL, 'roll', 'Roll', 'user', ?)
            """,
            (created,),
        )
        username_id = int(cursor.lastrowid or 0)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('id:-100321', -100321, NULL, 'ID Roll', 'user', ?)
            """,
            (created,),
        )
        id_row = int(cursor.lastrowid or 0)
        await self.db.conn.commit()
        await self.db.subscribe(user.id, username_id)
        await self.db.subscribe(user.id, id_row)
        await self.db.insert_posts(
            username_id, [make_post(1, "Пост 1", created)], notify=False
        )
        await self.db.insert_posts(
            id_row, [make_post(2, "Пост 2", created)], notify=False
        )
        await self.db.conn.execute(
            """
            CREATE TRIGGER fail_channel_delete
            BEFORE DELETE ON channels
            BEGIN
                SELECT RAISE(ABORT, 'delete blocked');
            END
            """
        )
        await self.db.conn.commit()

        with self.assertRaises(sqlite3.IntegrityError):
            await self.db.add_or_update_channel(
                ChannelInfo(
                    key="@roll", tg_id=-100321, username="roll", title="Roll"
                )
            )

        # Транзакция откатилась целиком: обе строки и все дети на месте.
        channel_rows = await self.db._fetchall("SELECT id FROM channels ORDER BY id")
        self.assertEqual(
            [row["id"] for row in channel_rows], [username_id, id_row]
        )
        profile_rows = await self.db._fetchall(
            "SELECT channel_id FROM user_channels ORDER BY channel_id"
        )
        self.assertEqual(
            [row["channel_id"] for row in profile_rows], [username_id, id_row]
        )
        post_rows = await self.db._fetchall(
            "SELECT channel_id, message_id FROM posts ORDER BY message_id"
        )
        self.assertEqual(
            [(row["channel_id"], row["message_id"]) for row in post_rows],
            [(username_id, 1), (id_row, 2)],
        )
        self.assertEqual(await self.db._fetchall("PRAGMA foreign_key_check"), [])

        await self.db.conn.execute("DROP TRIGGER fail_channel_delete")
        await self.db.conn.commit()
        merged, known = await self.db.add_or_update_channel(
            ChannelInfo(key="@roll", tg_id=-100321, username="roll", title="Roll")
        )
        self.assertTrue(known)
        self.assertEqual(merged.id, username_id)
        self.assertEqual(await self.db.count_user_channels(user.id), 1)
        self.assertEqual(len(await self.db.list_pending_posts()), 2)

    async def test_legacy_database_is_migrated(self) -> None:
        await self.db.close()
        path = self.db.path
        path.unlink(missing_ok=True)
        created_at = "2026-11-07T06:00:00+00:00"
        con = sqlite3.connect(path)
        try:
            con.executescript(LEGACY_SCHEMA)
            con.execute(
                """
                INSERT INTO users (tg_id, username, first_name, timezone, digest_time,
                                   enabled, last_digest_at, last_digest_date, created_at)
                VALUES (100, 'legacy', 'Legacy', 'Europe/Moscow', '09:00', 1,
                        ?, '2026-11-07', ?)
                """,
                (created_at, created_at),
            )
            con.execute(
                """
                INSERT INTO channels (key, tg_id, username, title, source,
                                      last_message_id, created_at)
                VALUES ('@test', -100123, 'test', 'Тест', 'user', 5, ?)
                """,
                (created_at,),
            )
            con.execute(
                "INSERT INTO user_channels (user_id, channel_id, added_at) VALUES (1, 1, ?)",
                (created_at,),
            )
            con.execute(
                """
                INSERT INTO posts (channel_id, message_id, text, posted_at, url,
                                   has_media, created_at)
                VALUES (1, 5, 'Старый пост', ?, NULL, 0, ?)
                """,
                (created_at, created_at),
            )
            con.commit()
        finally:
            con.close()

        await self.db.connect()

        user = await self.db.get_user(100)
        assert user is not None
        self.assertEqual(user.username, "legacy")
        self.assertTrue(user.enabled)
        self.assertEqual(await self.db.count_user_channels(user.id), 1)
        cursor = await self.db.conn.execute("PRAGMA table_info(user_channels)")
        uc_columns = {row["name"] for row in await cursor.fetchall()}
        await cursor.close()
        self.assertIn("min_message_id", uc_columns)
        self.assertEqual(
            (await self.db.list_user_channels_with_status(user.id))[0].min_message_id,
            0,
        )

        cursor = await self.db.conn.execute("PRAGMA table_info(users)")
        columns = {row["name"] for row in await cursor.fetchall()}
        await cursor.close()
        self.assertFalse({"timezone", "digest_time"} & columns)

        # Посты прежних версий уже разошлись в дайджестах — повторно не шлём.
        self.assertEqual(await self.db.list_pending_posts(), [])

        cursor = await self.db.conn.execute(
            "SELECT source_message_ids, media_state FROM posts WHERE message_id = 5"
        )
        row = await cursor.fetchone()
        await cursor.close()
        assert row is not None
        self.assertEqual(row["source_message_ids"], "5")
        self.assertEqual(row["media_state"], "pending")

        channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-100123, username="test", title="Тест")
        )
        await self.db.insert_posts(
            channel.id,
            [make_post(6, "Новый пост", created_at, "https://t.me/test/6")],
            notify=False,
        )
        self.assertEqual(
            [post.text for post in await self.db.list_pending_posts()], ["Новый пост"]
        )

    async def test_legacy_database_migration_creates_post_deliveries(self) -> None:
        await self.db.close()
        path = self.db.path
        path.unlink(missing_ok=True)
        con = sqlite3.connect(path)
        try:
            con.executescript(LEGACY_SCHEMA)
            con.commit()
        finally:
            con.close()

        await self.db.connect()

        rows = await self.db._fetchall("PRAGMA table_info(post_deliveries)")
        columns = {row["name"] for row in rows}
        self.assertEqual(
            columns,
            {
                "post_id",
                "user_id",
                "attempts",
                "last_error",
                "delivered_at",
                "closed_at",
            },
        )
        fk_rows = await self.db._fetchall(
            "PRAGMA foreign_key_list(post_deliveries)"
        )
        self.assertEqual(
            {
                (row["from"], row["table"], row["on_delete"])
                for row in fk_rows
            },
            {
                ("post_id", "posts", "CASCADE"),
                ("user_id", "users", "CASCADE"),
            },
        )
        self.assertEqual(await self.db._fetchall("PRAGMA foreign_key_check"), [])

    async def test_media_columns_are_migrated_from_previous_version(self) -> None:
        await self.db.close()
        path = self.db.path
        path.unlink(missing_ok=True)
        created_at = "2026-11-07T06:00:00+00:00"
        con = sqlite3.connect(path)
        try:
            con.executescript(LEGACY_SCHEMA)
            con.execute("ALTER TABLE posts ADD COLUMN notified_at TEXT")
            con.execute(
                """
                INSERT INTO channels (key, tg_id, username, title, source,
                                      last_message_id, created_at)
                VALUES ('@test', -100123, 'test', 'Тест', 'user', 5, ?)
                """,
                (created_at,),
            )
            con.execute(
                """
                INSERT INTO posts (channel_id, message_id, text, posted_at, url,
                                   has_media, created_at, notified_at)
                VALUES (1, 5, 'Старый пост', ?, NULL, 1, ?, NULL)
                """,
                (created_at, created_at),
            )
            con.commit()
        finally:
            con.close()

        await self.db.connect()

        cursor = await self.db.conn.execute("PRAGMA table_info(posts)")
        columns = {row["name"] for row in await cursor.fetchall()}
        await cursor.close()
        self.assertTrue(
            {
                "source_message_ids",
                "mirror_chat_id",
                "mirror_message_ids",
                "mirror_requested_at",
                "media_state",
            }
            <= columns
        )

        pending = await self.db.list_pending_posts()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].source_message_ids, (5,))
        self.assertEqual(pending[0].mirror_message_ids, ())
        self.assertEqual(pending[0].media_state, "pending")
        self.assertTrue(pending[0].has_media)

    async def test_user_reset_cutoffs_are_personal_and_safe_for_cursor(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        alice = await self.db.ensure_user(100, "alice", "Alice", now=now)
        bob = await self.db.ensure_user(200, "bob", "Bob", now=now)
        channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-1001, username="test", title="Тест")
        )
        await self.db.subscribe(alice.id, channel.id)
        await self.db.subscribe(bob.id, channel.id)

        await self.db.begin_user_reset(alice.id)
        self.assertFalse((await self.db.get_user(100)).enabled)
        self.assertTrue((await self.db.get_user(200)).enabled)
        await self.db.finish_user_reset(alice.id, {channel.id: 10})

        self.assertTrue((await self.db.get_user(100)).enabled)
        alice_items = await self.db.list_user_channels_with_status(alice.id)
        bob_items = await self.db.list_user_channels_with_status(bob.id)
        self.assertEqual(alice_items[0].min_message_id, 10)
        self.assertEqual(bob_items[0].min_message_id, 0)
        # Боб ещё не сбрасывался: его старые посты нельзя пропускать.
        row = await self.db._fetchone(
            "SELECT last_message_id FROM channels WHERE id = ?", (channel.id,)
        )
        assert row is not None
        self.assertEqual(row["last_message_id"], 0)

        await self.db.begin_user_reset(bob.id)
        await self.db.finish_user_reset(bob.id, {channel.id: 20})
        row = await self.db._fetchone(
            "SELECT last_message_id FROM channels WHERE id = ?", (channel.id,)
        )
        assert row is not None
        # Алисе ещё нужны 11..20, поэтому курсор можно поднять только до 10.
        self.assertEqual(row["last_message_id"], 10)

        self.assertEqual(
            await self.db.list_subscribers_for_post(channel.id, 10),
            [],
        )
        self.assertEqual(
            [user.id for user in await self.db.list_subscribers_for_post(channel.id, 11)],
            [alice.id],
        )
        self.assertEqual(
            {user.id for user in await self.db.list_subscribers_for_post(channel.id, 21)},
            {alice.id, bob.id},
        )

        await self.db.set_user_enabled(alice.id, False)
        await self.db.finish_user_reset(bob.id, {channel.id: 20})
        row = await self.db._fetchone(
            "SELECT last_message_id FROM channels WHERE id = ?", (channel.id,)
        )
        assert row is not None
        self.assertEqual(row["last_message_id"], 20)
        self.assertEqual(
            [user.id for user in await self.db.list_subscribers_for_post(channel.id, 21)],
            [bob.id],
        )

    async def test_merge_preserves_subscription_cutoff(self) -> None:
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        user = await self.db.ensure_user(100, "tester", "Test", now=now)
        old_channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="id:-100777", tg_id=-100777, username=None, title="Old")
        )
        await self.db.conn.execute(
            """
            INSERT INTO channels (key, tg_id, username, title, source, created_at)
            VALUES ('@new', NULL, 'new', 'New', 'user', ?)
            """,
            (iso_utc(now),),
        )
        await self.db.conn.commit()
        row = await self.db._fetchone("SELECT id FROM channels WHERE key = '@new'")
        assert row is not None
        new_id = int(row["id"])
        await self.db.subscribe(user.id, old_channel.id)
        await self.db.subscribe(user.id, new_id)
        await self.db.conn.execute(
            "UPDATE user_channels SET min_message_id = 7 WHERE user_id = ? AND channel_id = ?",
            (user.id, old_channel.id),
        )
        await self.db.conn.execute(
            "UPDATE user_channels SET min_message_id = 9 WHERE user_id = ? AND channel_id = ?",
            (user.id, new_id),
        )
        await self.db.conn.commit()

        merged, known = await self.db.add_or_update_channel(
            ChannelInfo(key="@new", tg_id=-100777, username="new", title="New")
        )
        self.assertTrue(known)
        assert merged.id == new_id
        items = await self.db.list_user_channels_with_status(user.id)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].min_message_id, 9)
        self.assertEqual(merged.last_message_id, 0)

    async def test_post_mirror_state(self) -> None:
        now = datetime(2026, 11, 7, 8, 0, tzinfo=UTC)
        channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@album", tg_id=-100999, username="album", title="Альбом")
        )
        await self.db.insert_posts(
            channel.id,
            [
                make_post(
                    10,
                    "Подпись",
                    iso_utc(now),
                    "https://t.me/album/10",
                    has_media=True,
                    source_ids=(10, 11, 12),
                )
            ],
            notify=False,
        )

        post = (await self.db.list_pending_posts())[0]
        self.assertEqual(post.source_message_ids, (10, 11, 12))
        self.assertEqual(post.mirror_message_ids, ())
        self.assertEqual(post.channel_tg_id, -100999)

        await self.db.set_post_mirror(post.id, 777, (502, 501, 500))
        post = (await self.db.list_pending_posts())[0]
        self.assertEqual(post.mirror_chat_id, 777)
        self.assertEqual(post.mirror_message_ids, (500, 501, 502))
        self.assertEqual(post.copy_message_ids, (500, 501, 502))
        self.assertEqual(post.media_state, "ok")

        await self.db.mark_post_mirror_failed(post.id)
        self.assertEqual((await self.db.list_pending_posts())[0].media_state, "failed")

    async def test_attach_mirror_message_from_bot(self) -> None:
        now = datetime(2026, 11, 7, 9, 0, tzinfo=UTC)
        channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@attach", tg_id=-100998, username="attach", title="A")
        )
        await self.db.insert_posts(
            channel.id,
            [
                make_post(
                    10,
                    "Альбом",
                    iso_utc(now),
                    has_media=True,
                    source_ids=(10, 11),
                )
            ],
            notify=False,
        )
        post = (await self.db.list_pending_posts())[0]

        self.assertEqual(post.mirror_requested_at, None)
        await self.db.mark_post_mirror_requested(post.id, iso_utc(now))
        state = await self.db.get_post_mirror(post.id)
        assert state is not None
        self.assertEqual(state.media_state, "requested")
        self.assertEqual(state.mirror_requested_at, iso_utc(now))

        # Бот присылает свои id; дубликат не добавляется.
        self.assertEqual(
            await self.db.attach_mirror_message(-100998, 11, 9001, 501), post.id
        )
        await self.db.attach_mirror_message(-100998, 11, 9001, 501)
        await self.db.attach_mirror_message(-100998, 10, 9001, 500)
        state = await self.db.get_post_mirror(post.id)
        assert state is not None
        self.assertEqual(state.mirror_chat_id, 9001)
        self.assertEqual(state.mirror_message_ids, (500, 501))
        # media_state остаётся requested, пока доставка не подтвердит копию.
        self.assertEqual(state.media_state, "requested")

        # Чужой источник и чужой канал игнорируются.
        self.assertIsNone(await self.db.attach_mirror_message(-100998, 99, 9001, 999))
        self.assertIsNone(await self.db.attach_mirror_message(-100111, 10, 9001, 500))

        await self.db.reset_post_mirror(post.id)
        state = await self.db.get_post_mirror(post.id)
        assert state is not None
        self.assertEqual(state.media_state, "pending")
        self.assertEqual(state.mirror_message_ids, ())
        self.assertIsNone(state.mirror_requested_at)

        # Уже разосланный пост бот не трогает.
        await self.db.mark_post_notified(post.id, iso_utc(now))
        self.assertIsNone(await self.db.attach_mirror_message(-100998, 10, 9001, 700))


if __name__ == "__main__":
    unittest.main()
