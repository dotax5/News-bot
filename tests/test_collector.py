from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from telethon.errors import AuthKeyUnregisteredError, FloodWaitError
from telethon.tl.types import Channel as TgChannel
from telethon.tl.types import MessageMediaDocument, MessageMediaPhoto, Username
from telethon.utils import get_peer_id

import newsbot.collector as collector_module
from newsbot.collector import CollectorError, NewsCollector
from newsbot.db import Database
from newsbot.delivery import PostDelivery
from newsbot.models import ChannelInfo, NewPost
from newsbot.utils import ChannelRef


class FakeMessage:
    def __init__(
        self,
        message_id: int,
        text: str,
        date: datetime,
        *,
        media: object | None = None,
        grouped_id: int | None = None,
    ) -> None:
        self.id = message_id
        self.message = text
        self.date = date
        self.media = media
        self.action = None
        self.grouped_id = grouped_id


class FakeTelethonClient:
    def __init__(self, messages: list[FakeMessage]) -> None:
        self.messages = messages
        self.entity = TgChannel(id=123, title="Тест", photo=None, date=None, username="test")
        self.download_calls: list[int] = []
        self.connect_calls = 0
        self.connected = True

    def is_connected(self) -> bool:
        return self.connected

    async def connect(self) -> None:
        self.connect_calls += 1
        self.connected = True

    async def download_media(self, message, file: str) -> str:
        self.download_calls.append(message.id)
        return str(Path(file) / f"{message.id}.bin")

    async def get_entity(self, ref):
        return self.entity

    async def get_dialogs(self, limit=2000):
        return []

    async def get_messages(self, entity, limit=20, *, ids=None):
        if ids is not None:
            wanted = set(ids) if isinstance(ids, (list, tuple, set)) else {ids}
            return [m for m in self.messages if m.id in wanted]
        return list(reversed(self.messages[-limit:]))

    async def iter_messages(self, entity, min_id=0, limit=100, reverse=False):
        selected = [m for m in self.messages if m.id > min_id][:limit]
        if reverse:
            for message in selected:
                yield message
        else:
            for message in reversed(selected):
                yield message

    def push(self, message: FakeMessage) -> None:
        self.messages.append(message)


class CountingTelethonClient(FakeTelethonClient):
    """Считает обращения к Telegram, чтобы проверять пропуск каналов."""

    def __init__(self, messages: list[FakeMessage]) -> None:
        super().__init__(messages)
        self.entity_calls = 0
        self.message_calls = 0
        self.connected_calls = 0
        self.dialog_calls = 0

    def is_connected(self) -> bool:
        self.connected_calls += 1
        return super().is_connected()

    async def get_entity(self, ref):
        self.entity_calls += 1
        return await super().get_entity(ref)

    async def get_dialogs(self, limit=2000):
        self.dialog_calls += 1
        return await super().get_dialogs(limit)

    async def get_messages(self, entity, limit=20, *, ids=None):
        self.message_calls += 1
        return await super().get_messages(entity, limit, ids=ids)

    async def iter_messages(self, entity, min_id=0, limit=100, reverse=False):
        self.message_calls += 1
        async for message in super().iter_messages(
            entity, min_id=min_id, limit=limit, reverse=reverse
        ):
            yield message


class FlakyTelethonClient(FakeTelethonClient):
    """Связь рвётся на первом чтении, но connect() её восстанавливает."""

    def __init__(self, messages: list[FakeMessage]) -> None:
        super().__init__(messages)
        self.read_calls = 0
        self._fail_next_read = True

    async def get_messages(self, entity, limit=20, *, ids=None):
        self.read_calls += 1
        if self._fail_next_read:
            self._fail_next_read = False
            self.connected = False
            raise ConnectionError("Cannot send requests while disconnected")
        return await super().get_messages(entity, limit, ids=ids)


class DeadTelethonClient(FakeTelethonClient):
    """Клиент не поднимается: connect() не помогает."""

    def __init__(self) -> None:
        super().__init__([])
        self.connected = False
        self.read_calls = 0

    async def connect(self) -> None:
        self.connect_calls += 1

    async def get_messages(self, entity, limit=20, *, ids=None):
        self.read_calls += 1
        raise ConnectionError("Cannot send requests while disconnected")

    async def iter_messages(self, entity, min_id=0, limit=100, reverse=False):
        self.read_calls += 1
        raise ConnectionError("Cannot send requests while disconnected")
        yield  # pragma: no cover


class RevokedSessionClient(FakeTelethonClient):
    """Telegram отвечает, что сессия отозвана."""

    def __init__(self) -> None:
        super().__init__([])
        self.read_calls = 0

    async def get_messages(self, entity, limit=20, *, ids=None):
        self.read_calls += 1
        raise AuthKeyUnregisteredError(request=None)


class FakeBot:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str]] = []
        self.captions: list[str] = []

    async def send_message(self, chat_id: int, text: str, **kwargs) -> None:
        self.sent.append((chat_id, text))

    async def send_photo(self, chat_id: int, photo, caption=None, **kwargs) -> None:
        self.captions.append(caption or "")

    async def send_video(self, chat_id: int, video, caption=None, **kwargs) -> None:
        self.captions.append(caption or "")

    async def send_media_group(self, chat_id: int, media, **kwargs) -> None:
        self.captions.extend(item.caption or "" for item in media)


class CollectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.sqlite3")
        await self.db.connect()
        self.now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        self.settings = SimpleNamespace(
            initial_fetch_limit=20,
            collect_interval=60,
            display_timezone="Europe/Moscow",
            data_dir=Path(self._tmp.name),
        )
        self.bot = FakeBot()
        self.delivery = PostDelivery(
            self.bot,  # type: ignore[arg-type]
            self.db,
            self.settings,  # type: ignore[arg-type]
            send_delay=0,
        )
        self.user = await self.db.ensure_user(100, "tester", "Test", now=self.now)
        self.channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-100123, username="test", title="Тест")
        )
        await self.db.subscribe(self.user.id, self.channel.id)

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self._tmp.cleanup()

    def _collector(
        self, client: FakeTelethonClient, *, with_delivery: bool = True
    ) -> NewsCollector:
        collector = NewsCollector(
            self.settings,  # type: ignore[arg-type]
            self.db,
            self.delivery if with_delivery else None,
        )
        collector._client = client
        return collector

    async def _make_legacy(self, *, tg_id: int = -100123) -> None:
        """Превращает канал в старую запись без @username (как в проде)."""
        await self.db.conn.execute(
            "UPDATE channels SET username = NULL, key = ?, tg_id = ? WHERE id = ?",
            (f"id:{tg_id}", tg_id, self.channel.id),
        )
        await self.db.conn.commit()

    async def test_first_pass_sends_only_latest_post(self) -> None:
        messages = [
            FakeMessage(1, "Старая", self.now - timedelta(hours=2)),
            FakeMessage(2, "Средняя", self.now - timedelta(hours=1)),
            FakeMessage(3, "Новая", self.now - timedelta(minutes=5)),
        ]
        collector = self._collector(FakeTelethonClient(messages))

        self.assertEqual(await collector.collect_once(), 3)

        self.assertEqual(len(self.bot.sent), 1)
        chat_id, text = self.bot.sent[0]
        self.assertEqual(chat_id, 100)
        self.assertIn("Новая", text)
        self.assertNotIn("Старая", text)
        self.assertIn("https://t.me/test/3", text)

        channel = await self.db.find_user_channel_by_ref(self.user.id, "@test")
        assert channel is not None
        self.assertEqual(channel.last_message_id, 3)
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_new_post_is_sent_on_next_pass(self) -> None:
        client = FakeTelethonClient(
            [FakeMessage(3, "Новая", self.now - timedelta(minutes=5))]
        )
        collector = self._collector(client)
        await collector.collect_once()

        client.push(FakeMessage(4, "Свежая", self.now))
        self.assertEqual(await collector.collect_once(), 1)

        self.assertEqual(len(self.bot.sent), 2)
        self.assertIn("Свежая", self.bot.sent[1][1])
        self.assertIn("https://t.me/test/4", self.bot.sent[1][1])

        # Повторный проход без новых постов ничего не отправляет и не дублирует.
        self.assertEqual(await collector.collect_once(), 0)
        self.assertEqual(len(self.bot.sent), 2)

    async def test_paused_user_gets_no_backlog_after_resume(self) -> None:
        await self.db.set_user_enabled(self.user.id, False)
        client = FakeTelethonClient(
            [FakeMessage(3, "Новая", self.now - timedelta(minutes=5))]
        )
        collector = self._collector(client)

        await collector.collect_once()
        self.assertEqual(self.bot.sent, [])

        client.push(FakeMessage(4, "Пока на паузе", self.now))
        await collector.collect_once()
        self.assertEqual(self.bot.sent, [])

        await self.db.set_user_enabled(self.user.id, True)
        await collector.collect_once()
        self.assertEqual(self.bot.sent, [])

    async def test_without_delivery_latest_post_stays_pending(self) -> None:
        messages = [
            FakeMessage(1, "Старая", self.now - timedelta(hours=2)),
            FakeMessage(2, "Новая", self.now - timedelta(minutes=5)),
        ]
        collector = self._collector(
            FakeTelethonClient(messages), with_delivery=False
        )

        await collector.collect_once()

        self.assertEqual(
            [post.text for post in await self.db.list_pending_posts()], ["Новая"]
        )

    async def test_album_is_stored_as_one_post(self) -> None:
        await self.db.update_channel_progress(
            self.channel.id, 9, self.now.isoformat()
        )
        messages = [
            FakeMessage(
                10,
                "Подпись к альбому",
                self.now,
                media=MessageMediaPhoto(photo=None),
                grouped_id=77,
            ),
            FakeMessage(
                11, "", self.now, media=MessageMediaPhoto(photo=None), grouped_id=77
            ),
            FakeMessage(
                12, "", self.now, media=MessageMediaPhoto(photo=None), grouped_id=77
            ),
        ]
        collector = self._collector(FakeTelethonClient(messages), with_delivery=False)

        self.assertEqual(await collector.collect_once(), 1)

        pending = await self.db.list_pending_posts()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].source_message_ids, (10, 11, 12))
        self.assertEqual(pending[0].text, "Подпись к альбому")
        self.assertTrue(pending[0].has_media)
        self.assertEqual(pending[0].url, "https://t.me/test/10")

    async def test_first_pass_album_sends_only_latest_post(self) -> None:
        messages = [
            FakeMessage(10, "Старый альбом", self.now - timedelta(hours=1), grouped_id=1),
            FakeMessage(11, "", self.now - timedelta(hours=1), grouped_id=1),
            FakeMessage(
                12,
                "Новый альбом",
                self.now,
                media=MessageMediaPhoto(photo=None),
                grouped_id=2,
            ),
            FakeMessage(
                13, "", self.now, media=MessageMediaPhoto(photo=None), grouped_id=2
            ),
        ]
        collector = self._collector(FakeTelethonClient(messages))

        await collector.collect_once()

        # Пост с медиа уходит подписчику подписью к альбому.
        self.assertEqual(self.bot.sent, [])
        self.assertTrue(self.bot.captions)
        self.assertIn("Новый альбом", self.bot.captions[0])
        self.assertNotIn("Старый альбом", self.bot.captions[0])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_oversized_media_is_skipped_without_download(self) -> None:
        await self.db.update_channel_progress(
            self.channel.id, 9, self.now.isoformat()
        )
        huge = 250 * 1024 * 1024
        document = SimpleNamespace(size=huge, attributes=[])
        client = FakeTelethonClient(
            [
                FakeMessage(
                    10,
                    "Слишком большой файл",
                    self.now,
                    media=MessageMediaDocument(document=document),
                )
            ]
        )
        collector = self._collector(client, with_delivery=False)

        await collector.collect_once()

        pending = await self.db.list_pending_posts()
        self.assertEqual(len(pending), 1)
        self.assertEqual(client.download_calls, [])
        self.assertEqual(len(pending[0].media), 1)
        self.assertTrue(pending[0].media[0].skipped)
        self.assertIsNone(pending[0].media[0].path)

    async def test_pending_media_post_is_recovered_after_interrupted_download(
        self,
    ) -> None:
        await self.db.update_channel_progress(
            self.channel.id, 9, self.now.isoformat()
        )
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=10,
                    source_message_ids=(10,),
                    text="Файл",
                    posted_at=self.now.isoformat(),
                    url="https://t.me/test/10",
                    has_media=True,
                )
            ],
            notify=False,
        )
        message = FakeMessage(
            10, "Файл", self.now, media=MessageMediaPhoto(photo=None)
        )
        client = FakeTelethonClient([message])
        collector = self._collector(client)

        await collector.collect_once()

        self.assertEqual(client.download_calls, [10])
        self.assertTrue(self.bot.captions)
        self.assertIn("Файл", self.bot.captions[0])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_pending_media_with_missing_message_falls_back_to_text(
        self,
    ) -> None:
        await self.db.update_channel_progress(
            self.channel.id, 9, self.now.isoformat()
        )
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=10,
                    source_message_ids=(10,),
                    text="Удалённое медиа",
                    posted_at=self.now.isoformat(),
                    url="https://t.me/test/10",
                    has_media=True,
                )
            ],
            notify=False,
        )
        collector = self._collector(FakeTelethonClient([]))

        await collector.collect_once()

        row = await self.db._fetchone(
            "SELECT media_json FROM posts WHERE channel_id = ? AND message_id = 10",
            (self.channel.id,),
        )
        assert row is not None
        self.assertEqual(row["media_json"], "[]")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertIn("Удалённое медиа", self.bot.sent[0][1])
        self.assertIn("https://t.me/test/10", self.bot.sent[0][1])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_downloadable_media_is_saved_before_delivery(self) -> None:
        await self.db.update_channel_progress(
            self.channel.id, 9, self.now.isoformat()
        )
        document = SimpleNamespace(size=1024, attributes=[])
        client = FakeTelethonClient(
            [
                FakeMessage(
                    10,
                    "Файл",
                    self.now,
                    media=MessageMediaDocument(document=document),
                )
            ]
        )
        collector = self._collector(client, with_delivery=False)

        await collector.collect_once()

        pending = await self.db.list_pending_posts()
        self.assertEqual(client.download_calls, [10])
        self.assertEqual(len(pending[0].media), 1)
        self.assertFalse(pending[0].media[0].skipped)
        self.assertTrue(pending[0].media[0].path)

    async def test_legacy_id_channel_is_skipped_without_telegram_reads(self) -> None:
        # Канал из старой базы: числовой ID без @username.
        await self._make_legacy()
        client = CountingTelethonClient(
            [FakeMessage(3, "Новая", self.now - timedelta(minutes=5))]
        )
        collector = self._collector(client)

        self.assertEqual(await collector.collect_once(), 0)

        self.assertEqual(client.entity_calls, 0)
        self.assertEqual(client.message_calls, 0)
        self.assertEqual(client.connected_calls, 0)
        self.assertEqual(client.connect_calls, 0)
        self.assertEqual(client.dialog_calls, 0)
        self.assertEqual(self.bot.sent, [])
        legacy = (await self.db.channels_without_username())[0]
        self.assertIsNone(legacy.last_error)
        self.assertIsNone(legacy.last_checked_at)

    async def test_legacy_id_channel_without_dialogs_gives_clear_error(self) -> None:
        await self._make_legacy()
        legacy = (await self.db.channels_without_username())[0]
        client = CountingTelethonClient([])
        collector = self._collector(client)

        with self.assertRaises(CollectorError) as ctx:
            await collector._entity_for_channel(legacy)

        self.assertIn("@username", str(ctx.exception))
        self.assertEqual(client.entity_calls, 0)
        # Диалоги смотрели один раз, но канала там нет — ничего не выдумываем.
        self.assertEqual(client.dialog_calls, 1)
        self.assertEqual(await self.db.channels_without_username(), [legacy])

    async def test_legacy_channel_is_healed_from_dialogs(self) -> None:
        entity = TgChannel(
            id=123, title="Тест", photo=None, date=None, username="test"
        )
        peer_id = get_peer_id(entity)
        await self._make_legacy(tg_id=peer_id)
        legacy = (await self.db.channels_without_username())[0]
        client = CountingTelethonClient([])

        async def fake_get_dialogs(limit=2000):
            client.dialog_calls += 1
            return [SimpleNamespace(entity=entity)]

        client.get_dialogs = fake_get_dialogs  # type: ignore[method-assign]
        collector = self._collector(client)

        _, username, resolved_peer, channel = await collector._entity_for_channel(
            legacy
        )

        self.assertEqual(username, "test")
        self.assertEqual(resolved_peer, peer_id)
        self.assertEqual(channel.id, self.channel.id)
        self.assertEqual(channel.key, "@test")
        self.assertEqual(channel.username, "test")
        self.assertEqual(client.dialog_calls, 1)
        self.assertEqual(await self.db.channels_without_username(), [])
        self.assertEqual(
            [item.id for item in await self.db.channels_to_collect()],
            [self.channel.id],
        )

    async def test_refresh_dialogs_flag_is_set_only_on_success(self) -> None:
        entity = TgChannel(
            id=123, title="Тест", photo=None, date=None, username="test"
        )
        client = CountingTelethonClient([])
        collector = self._collector(client)

        client.get_dialogs = mock.AsyncMock(side_effect=RuntimeError("boom"))  # type: ignore[method-assign]
        await collector._refresh_dialogs()
        self.assertFalse(collector._dialogs_refreshed)
        self.assertIsNone(collector._dialog_map)

        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            return_value=[SimpleNamespace(entity=entity)]
        )
        await collector._refresh_dialogs()
        self.assertTrue(collector._dialogs_refreshed)
        assert collector._dialog_map is not None
        self.assertEqual(
            collector._dialog_map[int(get_peer_id(entity))], ("test", "Тест")
        )

        collector._dialogs_refreshed = False
        collector._dialog_map = None
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            side_effect=FloodWaitError(request=None)
        )
        with self.assertRaises(FloodWaitError):
            await collector._refresh_dialogs()
        self.assertFalse(collector._dialogs_refreshed)
        self.assertIsNone(collector._dialog_map)

    async def test_startup_repair_heals_legacy_channel_from_dialogs(self) -> None:
        entity = TgChannel(
            id=123, title="Тест", photo=None, date=None, username="test"
        )
        peer_id = get_peer_id(entity)
        await self._make_legacy(tg_id=peer_id)
        client = CountingTelethonClient([])
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            return_value=[SimpleNamespace(entity=entity)]
        )
        collector = self._collector(client)

        await collector._repair_legacy_channels()

        self.assertEqual(await self.db.channels_without_username(), [])
        channels = await self.db.channels_to_collect()
        self.assertEqual(len(channels), 1)
        self.assertEqual(channels[0].id, self.channel.id)
        self.assertEqual(channels[0].key, "@test")
        self.assertEqual(channels[0].username, "test")
        self.assertEqual(channels[0].tg_id, peer_id)
        client.get_dialogs.assert_awaited_once()

    async def test_startup_repair_merges_existing_username_row(self) -> None:
        entity = TgChannel(
            id=123, title="Тест", photo=None, date=None, username="test"
        )
        peer_id = get_peer_id(entity)
        await self._make_legacy(tg_id=peer_id)
        cursor = await self.db.conn.execute(
            """
            INSERT INTO channels
                (key, tg_id, username, title, source, created_at)
            VALUES ('@test', NULL, 'test', 'Старая', 'user', ?)
            """,
            (self.now.isoformat(),),
        )
        username_row = int(cursor.lastrowid or 0)
        await self.db.conn.commit()
        await self.db.subscribe(self.user.id, username_row)

        client = FakeTelethonClient([])
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            return_value=[SimpleNamespace(entity=entity)]
        )
        collector = self._collector(client)

        await collector._repair_legacy_channels()

        rows = await self.db._fetchall("SELECT id FROM channels")
        self.assertEqual([row["id"] for row in rows], [self.channel.id])
        channel = (await self.db.channels_to_collect())[0]
        self.assertEqual(channel.id, self.channel.id)
        self.assertEqual(channel.key, "@test")
        self.assertEqual(channel.username, "test")
        self.assertEqual(channel.tg_id, peer_id)
        self.assertEqual(await self.db.count_user_channels(self.user.id), 1)
        self.assertEqual(
            await self.db._fetchall("PRAGMA foreign_key_check"), []
        )

    async def test_startup_repair_matches_peer_id_not_positive_id(self) -> None:
        entity = TgChannel(
            id=123, title="Тест", photo=None, date=None, username="test"
        )
        # Старая ошибка могла сохранить положительный entity.id вместо peer_id.
        await self._make_legacy(tg_id=entity.id)
        client = FakeTelethonClient([])
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            return_value=[SimpleNamespace(entity=entity)]
        )
        collector = self._collector(client)

        await collector._repair_legacy_channels()

        remaining = await self.db.channels_without_username()
        self.assertEqual([item.id for item in remaining], [self.channel.id])

    async def test_startup_repair_failure_does_not_raise(self) -> None:
        await self._make_legacy()
        client = FakeTelethonClient([])
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("boom")
        )
        collector = self._collector(client)

        await collector._repair_legacy_channels()

        remaining = await self.db.channels_without_username()
        self.assertEqual([item.id for item in remaining], [self.channel.id])
        client.get_dialogs.assert_awaited_once()

    async def test_missing_input_entity_gives_friendly_error(self) -> None:
        collector = self._collector(FakeTelethonClient([]))

        error = collector._friendly_error(
            ChannelRef(username="ghost", peer_id=None),
            ValueError(
                "Could not find the input entity for PeerChannel "
                "(PeerChannel(channel_id=123))"
            ),
        )

        self.assertIn("Telegram не знает этот канал", str(error))
        self.assertIn("@username", str(error))

    async def test_resolve_channel_requires_public_username(self) -> None:
        client = FakeTelethonClient([])
        client.entity = TgChannel(
            id=123, title="Закрытый", photo=None, date=None, username=None
        )
        collector = self._collector(client)

        with self.assertRaises(CollectorError) as ctx:
            await collector.resolve_channel("@private")

        self.assertIn("@username", str(ctx.exception))

    async def test_resolve_channel_accepts_multiple_usernames(self) -> None:
        client = FakeTelethonClient([])
        client.entity = TgChannel(
            id=123,
            title="CodeCamp",
            photo=None,
            date=None,
            username=None,
            usernames=[
                Username(username="campcode", active=True),
                Username(username="codecamp", active=True),
            ],
        )
        collector = self._collector(client)

        info = await collector.resolve_channel("@codecamp")

        self.assertEqual(info.username, "codecamp")
        self.assertEqual(info.key, "@codecamp")
        self.assertEqual(info.title, "CodeCamp")

    async def test_resolve_channel_ignores_inactive_usernames(self) -> None:
        client = FakeTelethonClient([])
        client.entity = TgChannel(
            id=123,
            title="Закрытый",
            photo=None,
            date=None,
            username=None,
            usernames=[Username(username="oldname", active=False)],
        )
        collector = self._collector(client)

        with self.assertRaises(CollectorError) as ctx:
            await collector.resolve_channel("@oldname")

        self.assertIn("@username", str(ctx.exception))

    async def test_refresh_dialogs_uses_active_usernames_list(self) -> None:
        entity = TgChannel(
            id=123,
            title="CodeCamp",
            photo=None,
            date=None,
            username=None,
            usernames=[
                Username(username="oldname", active=False),
                Username(username="campcode", active=True),
                Username(username="codecamp", active=True),
            ],
        )
        client = FakeTelethonClient([])
        client.get_dialogs = mock.AsyncMock(  # type: ignore[method-assign]
            return_value=[SimpleNamespace(entity=entity)]
        )
        collector = self._collector(client)

        await collector._refresh_dialogs()

        self.assertTrue(collector._dialogs_refreshed)
        assert collector._dialog_map is not None
        self.assertEqual(
            collector._dialog_map[int(get_peer_id(entity))], ("campcode", "CodeCamp")
        )

    async def test_disconnected_client_reconnects_and_collects(self) -> None:
        client = FlakyTelethonClient(
            [FakeMessage(3, "Новая", self.now - timedelta(minutes=5))]
        )
        collector = self._collector(client)  # type: ignore[arg-type]

        with mock.patch.object(
            collector_module, "RECONNECT_BACKOFF", (0.0, 0.0)
        ):
            self.assertEqual(await collector.collect_once(), 1)

        self.assertEqual(client.connect_calls, 1)
        self.assertEqual(client.read_calls, 2)
        self.assertEqual(len(self.bot.sent), 1)
        self.assertIn("Новая", self.bot.sent[0][1])
        channel = await self.db.find_user_channel_by_ref(self.user.id, "@test")
        assert channel is not None
        self.assertEqual(channel.last_message_id, 3)

    async def test_dead_client_aborts_pass_without_channel_errors(self) -> None:
        second, _ = await self.db.add_or_update_channel(
            ChannelInfo(
                key="@second", tg_id=-100124, username="second", title="Второй"
            )
        )
        await self.db.subscribe(self.user.id, second.id)
        client = DeadTelethonClient()
        collector = self._collector(client)  # type: ignore[arg-type]

        with mock.patch.object(
            collector_module, "RECONNECT_BACKOFF", (0.0, 0.0)
        ):
            self.assertEqual(await collector.collect_once(), 0)

        # Одна попытка и два ограниченных ретрая, дальше проход прерван.
        self.assertEqual(client.connect_calls, 3)
        # Второй канал вообще не трогали: ни одного чтения из Telegram.
        self.assertEqual(client.read_calls, 0)
        self.assertEqual(self.bot.sent, [])
        for raw in ("@test", "@second"):
            channel = await self.db.find_user_channel_by_ref(self.user.id, raw)
            assert channel is not None
            self.assertIsNone(channel.last_error)

    async def test_revoked_session_stops_collector_without_retries(self) -> None:
        client = RevokedSessionClient()
        collector = self._collector(client)  # type: ignore[arg-type]

        self.assertEqual(await collector.collect_once(), 0)
        self.assertTrue(collector._fatal_error)
        self.assertEqual(client.read_calls, 1)
        self.assertEqual(client.connect_calls, 0)

        stop_event = asyncio.Event()
        await asyncio.wait_for(collector.run(stop_event), timeout=2)
        self.assertTrue(stop_event.is_set())
        # Повторных обращений к Telegram не было.
        self.assertEqual(client.read_calls, 2)


    async def test_reset_user_skips_old_posts_for_reset_user_only(self) -> None:
        other = await self.db.ensure_user(200, "other", "Other", now=self.now)
        await self.db.subscribe(other.id, self.channel.id)
        client = FakeTelethonClient(
            [FakeMessage(1, "Первая", self.now - timedelta(hours=2))]
        )
        collector = self._collector(client)

        await collector.collect_once()
        self.assertEqual({chat_id for chat_id, _ in self.bot.sent}, {100, 200})
        self.bot.sent.clear()

        # Пока сборщик отставал, в канале вышли два поста.
        client.push(FakeMessage(5, "Старый долг", self.now - timedelta(hours=1)))
        client.push(FakeMessage(6, "Ещё старый", self.now - timedelta(minutes=30)))
        await collector.reset_user(self.user.id)
        await collector.collect_once()

        # Второй подписчик получает бэклог, сброшенный — нет.
        self.assertEqual(
            [chat_id for chat_id, _ in self.bot.sent], [200, 200]
        )
        self.assertTrue(
            all("Старый" in text or "старый" in text for _, text in self.bot.sent)
        )
        self.bot.sent.clear()

        client.push(FakeMessage(7, "После сброса", self.now))
        await collector.collect_once()

        self.assertEqual(
            {chat_id for chat_id, _ in self.bot.sent}, {100, 200}
        )
        self.assertTrue(
            all("После сброса" in text for _, text in self.bot.sent)
        )

    async def test_reset_user_fast_forwards_cursor_when_alone(self) -> None:
        client = FakeTelethonClient(
            [FakeMessage(1, "Первая", self.now - timedelta(hours=2))]
        )
        collector = self._collector(client)
        await collector.collect_once()
        self.bot.sent.clear()

        client.push(FakeMessage(5, "Пропуск", self.now - timedelta(hours=1)))
        client.push(FakeMessage(6, "Пропуск 2", self.now - timedelta(minutes=30)))
        await collector.reset_user(self.user.id)

        channel = await self.db.find_user_channel_by_ref(self.user.id, "@test")
        assert channel is not None
        self.assertEqual(channel.last_message_id, 6)
        self.assertEqual(await collector.collect_once(), 0)
        self.assertEqual(self.bot.sent, [])
        row = await self.db._fetchone(
            """
            SELECT COUNT(*) AS n FROM posts
            WHERE channel_id = ? AND message_id IN (5, 6)
            """,
            (self.channel.id,),
        )
        assert row is not None
        self.assertEqual(row["n"], 0)

        client.push(FakeMessage(7, "После сброса", self.now))
        await collector.collect_once()
        self.assertEqual(len(self.bot.sent), 1)
        self.assertIn("После сброса", self.bot.sent[0][1])

    async def test_reset_user_snapshot_failure_leaves_user_paused(self) -> None:
        client = FakeTelethonClient(
            [FakeMessage(1, "Первая", self.now - timedelta(hours=2))]
        )
        original_get_messages = client.get_messages
        fail_snapshot = True

        async def flaky_get_messages(entity, limit=20, *, ids=None):
            nonlocal fail_snapshot
            if ids is None and limit == 1 and fail_snapshot:
                fail_snapshot = False
                raise ConnectionError("offline")
            return await original_get_messages(entity, limit, ids=ids)

        client.get_messages = flaky_get_messages  # type: ignore[method-assign]
        collector = self._collector(client)
        await collector.collect_once()
        self.bot.sent.clear()
        client.push(FakeMessage(5, "Пропущенный", self.now - timedelta(minutes=10)))

        with self.assertRaises(ConnectionError):
            await collector.reset_user(self.user.id)

        self.assertFalse((await self.db.get_user(100)).enabled)
        await collector.collect_once()
        self.assertEqual(self.bot.sent, [])
        self.assertEqual(await self.db.list_pending_posts(), [])

        # Повтор команды доводит сброс до конца и не шлёт старый пост.
        await collector.reset_user(self.user.id)
        self.assertTrue((await self.db.get_user(100)).enabled)
        self.assertEqual(self.bot.sent, [])

        client.push(FakeMessage(6, "После повтора", self.now))
        await collector.collect_once()
        self.assertEqual(len(self.bot.sent), 1)
        self.assertIn("После повтора", self.bot.sent[0][1])

    async def test_reset_user_skips_media_for_future_unneeded_post(self) -> None:
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=5,
                    source_message_ids=(5,),
                    text="Старое медиа",
                    posted_at=(self.now - timedelta(minutes=10)).isoformat(),
                    url="https://t.me/test/5",
                    has_media=True,
                )
            ],
            notify=False,
        )
        post_dir = (
            Path(self._tmp.name) / "media" / str(self.channel.id) / "5"
        )
        post_dir.mkdir(parents=True)
        partial = post_dir / "partial.bin"
        partial.write_bytes(b"part")
        await self.db.begin_user_reset(self.user.id)
        await self.db.finish_user_reset(self.user.id, {self.channel.id: 5})

        client = FakeTelethonClient(
            [
                FakeMessage(
                    5,
                    "Старое медиа",
                    self.now - timedelta(minutes=10),
                    media=MessageMediaPhoto(photo=None),
                )
            ]
        )
        collector = self._collector(client)
        await collector.collect_once()

        self.assertEqual(client.download_calls, [])
        self.assertFalse(partial.exists())
        self.assertFalse(post_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        self.assertEqual(self.bot.sent, [])


if __name__ == "__main__":
    unittest.main()
