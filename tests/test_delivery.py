from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)

from newsbot.db import Database, is_delivery_closed
from newsbot.delivery import PostDelivery
from newsbot.models import ChannelInfo, MediaItem, NewPost
from newsbot.utils import iso_utc


class FakeBot:
    def __init__(
        self,
        errors: dict[int, list[Exception]] | None = None,
        *,
        always_errors: dict[int, Exception] | None = None,
    ) -> None:
        self.sent: list[tuple[int, str]] = []
        self.photos: list[tuple[int, str | None]] = []
        self.videos: list[tuple[int, str | None]] = []
        self.documents: list[tuple[int, str | None]] = []
        self.albums: list[tuple[int, int]] = []
        self.send_calls: list[int] = []
        self._errors = {key: list(value) for key, value in (errors or {}).items()}
        self._always_errors = dict(always_errors or {})

    async def _maybe_fail(self, chat_id: int) -> None:
        self.send_calls.append(chat_id)
        if chat_id in self._always_errors:
            raise self._always_errors[chat_id]
        errors = self._errors.get(chat_id)
        if errors:
            raise errors.pop(0)

    async def send_message(self, chat_id: int, text: str, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.sent.append((chat_id, text))

    async def send_photo(self, chat_id: int, photo, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.photos.append((chat_id, caption))

    async def send_video(self, chat_id: int, video, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.videos.append((chat_id, caption))

    async def send_animation(self, chat_id: int, animation, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.photos.append((chat_id, caption))

    async def send_audio(self, chat_id: int, audio, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.documents.append((chat_id, caption))

    async def send_voice(self, chat_id: int, voice, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.documents.append((chat_id, caption))

    async def send_document(self, chat_id: int, document, caption=None, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.documents.append((chat_id, caption))

    async def send_media_group(self, chat_id: int, media, **kwargs) -> None:
        await self._maybe_fail(chat_id)
        self.albums.append((chat_id, len(media)))


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.sqlite3")
        await self.db.connect()
        self.now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        self.channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-100123, username="test", title="Тест")
        )

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self._tmp.cleanup()

    async def _subscribe(self, tg_id: int, *, enabled: bool = True):
        user = await self.db.ensure_user(tg_id, f"user{tg_id}", "Test", now=self.now)
        await self.db.subscribe(user.id, self.channel.id)
        if not enabled:
            await self.db.set_user_enabled(user.id, False)
        return user

    async def _insert_post(
        self,
        message_id: int = 1,
        text: str = "Новая новость",
        *,
        source_ids: tuple[int, ...] | None = None,
        has_media: bool = False,
    ) -> None:
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=message_id,
                    source_message_ids=source_ids or (message_id,),
                    text=text,
                    posted_at=iso_utc(self.now - timedelta(minutes=5)),
                    url=f"https://t.me/test/{message_id}",
                    has_media=has_media,
                )
            ],
            notify=False,
        )

    def _file(self, name: str) -> str:
        path = Path(self._tmp.name) / name
        path.write_bytes(b"media")
        return str(path)

    def _delivery(self, bot: FakeBot, *, data_dir: Path | None = None) -> PostDelivery:
        return PostDelivery(
            bot,  # type: ignore[arg-type]
            self.db,
            SimpleNamespace(  # type: ignore[arg-type]
                display_timezone="Europe/Moscow",
                data_dir=data_dir or Path(self._tmp.name),
            ),
            send_delay=0,
        )

    async def test_sends_post_to_every_subscriber(self) -> None:
        await self._subscribe(111)
        await self._subscribe(222)
        await self._insert_post()
        bot = FakeBot()

        delivered = await self._delivery(bot).deliver_pending()

        self.assertEqual(delivered, 1)
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111, 222])
        self.assertIn("📢 <b>Тест</b> · @test", bot.sent[0][1])
        self.assertIn("Новая новость", bot.sent[0][1])
        self.assertIn("https://t.me/test/1", bot.sent[0][1])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_single_photo_is_sent_with_caption(self) -> None:
        await self._subscribe(111)
        await self._insert_post(has_media=True)
        path = self._file("photo.jpg")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=path, size=5),)
        )
        bot = FakeBot()

        await self._delivery(bot).deliver_pending()

        self.assertEqual(len(bot.photos), 1)
        chat_id, caption = bot.photos[0]
        self.assertEqual(chat_id, 111)
        assert caption is not None
        self.assertIn("📢 <b>Тест</b> · @test", caption)
        self.assertEqual(bot.sent, [])
        # Временный файл удаляется после рассылки.
        self.assertFalse(Path(path).exists())
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_album_is_sent_as_media_group(self) -> None:
        await self._subscribe(111)
        await self._insert_post(source_ids=(10, 11), has_media=True)
        first = self._file("one.jpg")
        second = self._file("two.jpg")
        await self.db.set_post_media(
            self.channel.id,
            1,
            (
                MediaItem(kind="photo", path=first, size=5),
                MediaItem(kind="video", path=second, size=5),
            ),
        )
        bot = FakeBot()

        await self._delivery(bot).deliver_pending()

        self.assertEqual(bot.albums, [(111, 2)])
        self.assertFalse(Path(first).exists())
        self.assertFalse(Path(second).exists())

    async def test_unprepared_media_post_is_not_sent_as_text(self) -> None:
        await self._subscribe(111)
        await self._insert_post(has_media=True)
        bot = FakeBot()
        delivery = self._delivery(bot)

        # media_json ещё NULL: медиа не скачано, отправлять текстом нельзя.
        self.assertEqual(await delivery.deliver_pending(), 0)
        self.assertEqual(bot.sent, [])
        self.assertEqual(bot.photos, [])
        self.assertEqual(len(await self.db.list_pending_posts()), 1)
        post = (await self.db.list_pending_posts())[0]
        self.assertFalse(post.media_ready)

        # После фиксации результата (даже пустого) допустим текстовый fallback.
        await self.db.set_post_media(self.channel.id, 1, ())
        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual(len(bot.sent), 1)
        self.assertIn("https://t.me/test/1", bot.sent[0][1])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_skipped_media_falls_back_to_text(self) -> None:
        await self._subscribe(111)
        await self._insert_post(text="", has_media=True)
        await self.db.set_post_media(
            self.channel.id,
            1,
            (MediaItem(kind="video", path=None, size=500, skipped=True),),
        )
        bot = FakeBot()

        await self._delivery(bot).deliver_pending()

        self.assertEqual(len(bot.sent), 1)
        self.assertIn("Медиа без текста", bot.sent[0][1])
        self.assertEqual(bot.photos, [])

    async def test_media_failure_falls_back_to_text(self) -> None:
        await self._subscribe(111)
        await self._insert_post(has_media=True)
        path = self._file("photo.jpg")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=path, size=5),)
        )
        bot = FakeBot(
            errors={
                111: [TelegramBadRequest(method=None, message="file is too big")]
            }
        )

        await self._delivery(bot).deliver_pending()

        # Первая попытка отправки медиа падает, затем уходит текст.
        self.assertEqual(len(bot.sent), 1)
        self.assertIn("📢 <b>Тест</b> · @test", bot.sent[0][1])

    async def test_blocked_user_is_disabled(self) -> None:
        blocked = await self._subscribe(222)
        healthy = await self._subscribe(111)
        await self._insert_post()
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(
            errors={222: [TelegramForbiddenError(method=None, message="forbidden")]}
        )

        self.assertEqual(await self._delivery(bot).deliver_pending(), 1)

        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111])
        user = await self.db.get_user(222)
        assert user is not None
        self.assertFalse(user.enabled)
        self.assertEqual(await self.db.count_user_channels(blocked.id), 1)
        states = await self.db.get_delivery_states(post_id)
        # Блокировка закрывает пару сразу, без 10 повторов и без заглушки.
        self.assertIsNotNone(states[blocked.id].closed_at)
        self.assertIsNone(states[blocked.id].delivered_at)
        self.assertEqual(states[blocked.id].attempts, 1)
        self.assertIsNotNone(states[healthy.id].delivered_at)
        self.assertIsNotNone(states[healthy.id].closed_at)
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_all_blocked_post_is_notified_and_media_cleaned(self) -> None:
        blocked = await self._subscribe(111)
        await self._insert_post(has_media=True)
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(
            always_errors={
                111: TelegramForbiddenError(method=None, message="forbidden")
            }
        )

        self.assertEqual(await self._delivery(bot).deliver_pending(), 1)

        self.assertEqual(bot.sent, [])
        self.assertEqual(bot.photos, [])
        self.assertEqual(bot.send_calls, [111])
        self.assertFalse(path.exists())
        self.assertFalse(media_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        user = await self.db.get_user(111)
        assert user is not None
        self.assertFalse(user.enabled)
        state = (await self.db.get_delivery_states(post_id))[blocked.id]
        self.assertIsNotNone(state.closed_at)
        self.assertIsNone(state.delivered_at)
        self.assertEqual(state.attempts, 1)

    async def test_failure_for_one_user_does_not_stop_others(self) -> None:
        failing = await self._subscribe(222)
        healthy = await self._subscribe(111)
        await self._insert_post()
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(errors={222: [OSError("network is down")]})
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 0)
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111])
        # Пост остаётся в очереди: 222 попробуем доставить на следующем проходе.
        self.assertEqual(len(await self.db.list_pending_posts()), 1)
        states = await self.db.get_delivery_states(post_id)
        self.assertEqual(states[failing.id].attempts, 1)
        self.assertFalse(is_delivery_closed(states[failing.id]))
        self.assertTrue(is_delivery_closed(states[healthy.id]))

        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111, 222])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_ten_failures_close_pair_without_placeholder(self) -> None:
        user = await self._subscribe(111)
        await self._insert_post(has_media=True)
        post_id = (await self.db.list_pending_posts())[0].id
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        # Медиа-попытка падает и переходит в текстовый fallback — тоже ошибка.
        bot = FakeBot(always_errors={111: OSError("down")})
        delivery = self._delivery(bot)

        for attempt in range(1, 11):
            delivered = await delivery.deliver_pending()
            state = (await self.db.get_delivery_states(post_id))[user.id]
            self.assertEqual(state.attempts, attempt)
            if attempt < 10:
                self.assertEqual(delivered, 0)
                self.assertIsNone(state.closed_at)
                self.assertTrue(path.exists())
                self.assertEqual(len(await self.db.list_pending_posts()), 1)
            else:
                self.assertEqual(delivered, 1)
                self.assertIsNotNone(state.closed_at)

        self.assertEqual(await self.db.list_pending_posts(), [])
        # Никакого placeholder-сообщения: после 10 неудач пара тихо закрыта.
        self.assertEqual(bot.sent, [])
        self.assertEqual(bot.photos, [])
        self.assertFalse(path.exists())
        self.assertFalse(media_dir.exists())
        states = await self.db.get_delivery_states(post_id)
        self.assertEqual(states[user.id].attempts, 10)
        self.assertIsNotNone(states[user.id].closed_at)
        self.assertIsNone(states[user.id].delivered_at)
        self.assertTrue(is_delivery_closed(states[user.id]))

    async def test_ten_failures_are_one_attempt_per_pass(self) -> None:
        user = await self._subscribe(111)
        await self._insert_post()
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(always_errors={111: OSError("down")})
        delivery = self._delivery(bot)

        for _ in range(10):
            await delivery.deliver_pending()

        self.assertEqual(bot.send_calls, [111] * 10)
        state = (await self.db.get_delivery_states(post_id))[user.id]
        self.assertEqual(state.attempts, 10)
        self.assertIsNotNone(state.closed_at)
        self.assertIsNone(state.delivered_at)
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_two_failures_then_success_delivers_once(self) -> None:
        user = await self._subscribe(111)
        await self._insert_post()
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(errors={111: [OSError("1"), OSError("2")]})
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 0)
        self.assertEqual(await delivery.deliver_pending(), 0)
        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual(await delivery.deliver_pending(), 0)

        self.assertEqual(len(bot.sent), 1)
        self.assertEqual(bot.sent[0][0], 111)
        states = await self.db.get_delivery_states(post_id)
        self.assertEqual(states[user.id].attempts, 3)
        self.assertIsNotNone(states[user.id].delivered_at)
        self.assertIsNotNone(states[user.id].closed_at)
        self.assertTrue(is_delivery_closed(states[user.id]))
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_retry_targets_only_failed_subscriber(self) -> None:
        failing = await self._subscribe(111)
        healthy = await self._subscribe(222)
        await self._insert_post(has_media=True)
        post_id = (await self.db.list_pending_posts())[0].id
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        # 111: медиа-попытка и текстовый fallback падают; 222 получает фото.
        bot = FakeBot(errors={111: [OSError("a"), OSError("b")]})
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 0)
        self.assertEqual([chat_id for chat_id, _ in bot.photos], [222])
        self.assertTrue(path.exists())
        self.assertEqual(len(await self.db.list_pending_posts()), 1)
        states = await self.db.get_delivery_states(post_id)
        self.assertEqual(states[failing.id].attempts, 1)
        self.assertFalse(is_delivery_closed(states[failing.id]))
        self.assertTrue(is_delivery_closed(states[healthy.id]))

        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual([chat_id for chat_id, _ in bot.photos], [222, 111])
        self.assertFalse(path.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        states = await self.db.get_delivery_states(post_id)
        self.assertEqual(states[failing.id].attempts, 2)
        self.assertEqual(states[healthy.id].attempts, 1)

    async def test_cleanup_runs_when_sending_raises(self) -> None:
        await self._subscribe(111)
        await self._insert_post(has_media=True)
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        delivery = self._delivery(FakeBot())

        with patch.object(delivery, "_send_post", side_effect=RuntimeError("boom")):
            for _ in range(9):
                self.assertEqual(await delivery.deliver_pending(), 0)
            self.assertTrue(path.exists())
            self.assertEqual(len(await self.db.list_pending_posts()), 1)
            delivered = await delivery.deliver_pending()

        self.assertEqual(delivered, 1)
        self.assertFalse(path.exists())
        self.assertFalse(media_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_paused_user_mid_retry_closes_pair_without_sending(self) -> None:
        user = await self._subscribe(111)
        await self._insert_post(has_media=True)
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(always_errors={111: OSError("down")})
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 0)
        state = (await self.db.get_delivery_states(post_id))[user.id]
        self.assertEqual(state.attempts, 1)
        self.assertIsNone(state.closed_at)
        self.assertTrue(path.exists())

        await self.db.set_user_enabled(user.id, False)
        calls_before = len(bot.send_calls)
        self.assertEqual(await delivery.deliver_pending(), 1)

        self.assertEqual(len(bot.send_calls), calls_before)
        self.assertFalse(path.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        state = (await self.db.get_delivery_states(post_id))[user.id]
        self.assertEqual(state.attempts, 1)
        self.assertIsNotNone(state.closed_at)
        self.assertIsNone(state.delivered_at)

    async def test_concurrent_deliver_pending_is_serialized(self) -> None:
        await self._subscribe(111)
        await self._insert_post()
        started = asyncio.Event()
        release = asyncio.Event()
        bot = FakeBot()
        original_send = bot.send_message

        async def slow_send(chat_id: int, text: str, **kwargs) -> None:
            started.set()
            await release.wait()
            await original_send(chat_id, text, **kwargs)

        bot.send_message = slow_send  # type: ignore[method-assign]
        delivery = self._delivery(bot)

        first = asyncio.create_task(delivery.deliver_pending())
        await started.wait()
        # Пока первый проход держит lock, второй сразу возвращает 0.
        self.assertEqual(await delivery.deliver_pending(), 0)
        release.set()
        self.assertEqual(await first, 1)
        self.assertEqual(len(bot.sent), 1)
        self.assertEqual(bot.sent[0][0], 111)
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_unsubscribe_mid_retry_closes_open_pair(self) -> None:
        user = await self._subscribe(111)
        await self._insert_post(has_media=True)
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        post_id = (await self.db.list_pending_posts())[0].id
        bot = FakeBot(errors={111: [OSError("a"), OSError("b")]})
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 0)
        state = (await self.db.get_delivery_states(post_id))[user.id]
        self.assertEqual(state.attempts, 1)
        self.assertIsNone(state.closed_at)
        self.assertTrue(path.exists())

        await self.db.unsubscribe(user.id, self.channel.id)
        calls_before = len(bot.send_calls)
        self.assertEqual(await delivery.deliver_pending(), 1)

        # Повторной отправки не было, пара закрыта без новой попытки.
        self.assertEqual(len(bot.send_calls), calls_before)
        self.assertEqual(bot.sent, [])
        self.assertEqual(bot.photos, [])
        self.assertFalse(path.exists())
        self.assertFalse(media_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        state = (await self.db.get_delivery_states(post_id))[user.id]
        self.assertEqual(state.attempts, 1)
        self.assertIsNotNone(state.closed_at)
        self.assertIsNone(state.delivered_at)

    async def test_mark_notified_failure_keeps_pair_and_cleans_media(self) -> None:
        await self._subscribe(111)
        await self._insert_post(has_media=True)
        media_dir = Path(self._tmp.name) / "media" / str(self.channel.id) / "1"
        media_dir.mkdir(parents=True)
        path = media_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(path), size=5),)
        )
        bot = FakeBot()
        delivery = self._delivery(bot)

        with patch.object(
            self.db,
            "mark_post_notified",
            new=AsyncMock(side_effect=RuntimeError("db is down")),
        ):
            self.assertEqual(await delivery.deliver_pending(), 0)
            # Файлы удалены в finally, даже если отметка не записалась.
            self.assertFalse(path.exists())
            self.assertFalse(media_dir.exists())
            self.assertEqual(len(await self.db.list_pending_posts()), 1)

        # Пара уже доставлена: повторно не шлём, только закрываем пост.
        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual(len(bot.photos), 1)
        self.assertEqual(bot.sent, [])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_purge_orphaned_media_keeps_pending_files(self) -> None:
        media_root = Path(self._tmp.name) / "media"
        post_dir = media_root / str(self.channel.id) / "1"
        post_dir.mkdir(parents=True)
        keep = post_dir / "keep.jpg"
        keep.write_bytes(b"media")
        orphan_dir = media_root / "99999" / "1"
        orphan_dir.mkdir(parents=True)
        orphan = orphan_dir / "orphan.jpg"
        orphan.write_bytes(b"media")
        empty_dir = media_root / "88888" / "2"
        empty_dir.mkdir(parents=True)
        await self._insert_post(has_media=True)
        await self.db.set_post_media(
            self.channel.id, 1, (MediaItem(kind="photo", path=str(keep), size=5),)
        )
        delivery = self._delivery(FakeBot())

        deleted = await delivery.purge_orphaned_media()

        self.assertEqual(deleted, 1)
        self.assertTrue(keep.exists())
        self.assertFalse(orphan.exists())
        self.assertFalse(orphan_dir.exists())
        self.assertFalse(empty_dir.exists())
        self.assertFalse(empty_dir.parent.exists())
        self.assertTrue(post_dir.exists())

    async def test_purge_keeps_media_of_pending_post_after_first_hundred(
        self,
    ) -> None:
        await self._subscribe(111)
        now = iso_utc(self.now)
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=message_id,
                    source_message_ids=(message_id,),
                    text=f"Пост {message_id}",
                    posted_at=now,
                    url=None,
                    has_media=message_id == 101,
                )
                for message_id in range(1, 102)
            ],
            notify=False,
        )
        media_root = Path(self._tmp.name) / "media"
        post_dir = media_root / str(self.channel.id) / "101"
        post_dir.mkdir(parents=True)
        keep = post_dir / "keep.jpg"
        keep.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 101, (MediaItem(kind="photo", path=str(keep), size=5),)
        )
        orphan_dir = media_root / "99999" / "1"
        orphan_dir.mkdir(parents=True)
        orphan = orphan_dir / "orphan.jpg"
        orphan.write_bytes(b"media")
        delivery = self._delivery(FakeBot())

        # По умолчанию список pending не обрезается до первых 100.
        self.assertEqual(len(await self.db.list_pending_posts()), 101)
        deleted = await delivery.purge_orphaned_media()

        self.assertEqual(deleted, 1)
        self.assertTrue(keep.exists())
        self.assertFalse(orphan.exists())

    async def test_purge_orphaned_media_without_media_dir(self) -> None:
        delivery = self._delivery(
            FakeBot(), data_dir=Path(self._tmp.name) / "missing"
        )

        self.assertEqual(await delivery.purge_orphaned_media(), 0)

    async def test_post_without_subscribers_is_marked_delivered(self) -> None:
        user = await self._subscribe(111)
        await self.db.unsubscribe(user.id, self.channel.id)
        await self._insert_post()
        bot = FakeBot()

        self.assertEqual(await self._delivery(bot).deliver_pending(), 1)
        self.assertEqual(bot.sent, [])
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_resume_cutoff_skips_old_post_only_for_reset_user(self) -> None:
        resettled = await self._subscribe(111)
        other = await self._subscribe(222)
        await self._insert_post(5, "Старая новость")

        await self.db.begin_user_reset(resettled.id)
        await self.db.finish_user_reset(resettled.id, {self.channel.id: 5})
        bot = FakeBot()
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [222])
        self.assertEqual(await self.db.list_pending_posts(), [])

        await self._insert_post(6, "Новая после сброса")
        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual(
            [chat_id for chat_id, _ in bot.sent], [222, 111, 222]
        )
        self.assertTrue(all("Новая после сброса" in text for _, text in bot.sent[1:]))
        items_reset = await self.db.list_user_channels_with_status(resettled.id)
        items_other = await self.db.list_user_channels_with_status(other.id)
        self.assertEqual(items_reset[0].min_message_id, 5)
        self.assertEqual(items_other[0].min_message_id, 0)

    async def test_resume_keeps_media_needed_by_other_user(self) -> None:
        resettled = await self._subscribe(111)
        other = await self._subscribe(222)
        await self._insert_post(5, "С медиа", has_media=True)
        post_dir = (
            Path(self._tmp.name)
            / "media"
            / str(self.channel.id)
            / "5"
        )
        post_dir.mkdir(parents=True)
        path = post_dir / "photo.jpg"
        path.write_bytes(b"media")
        await self.db.set_post_media(
            self.channel.id, 5, (MediaItem(kind="photo", path=str(path), size=5),)
        )

        await self.db.begin_user_reset(resettled.id)
        await self.db.finish_user_reset(resettled.id, {self.channel.id: 5})
        bot = FakeBot()
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.finalize_drained_pending(), 0)
        self.assertTrue(path.exists())
        self.assertEqual(len(await self.db.list_pending_posts()), 1)

        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual([chat_id for chat_id, _ in bot.photos], [222])
        self.assertEqual(bot.sent, [])
        self.assertFalse(path.exists())
        self.assertFalse(post_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])
        items_other = await self.db.list_user_channels_with_status(other.id)
        self.assertEqual(items_other[0].min_message_id, 0)

    async def test_reset_users_without_recipients_cleanup_unprepared_media(self) -> None:
        first = await self._subscribe(111)
        second = await self._subscribe(222)
        await self._insert_post(5, "Недокачанное", has_media=True)
        post_dir = (
            Path(self._tmp.name)
            / "media"
            / str(self.channel.id)
            / "5"
        )
        post_dir.mkdir(parents=True)
        partial = post_dir / "partial.bin"
        partial.write_bytes(b"part")

        for user in (first, second):
            await self.db.begin_user_reset(user.id)
            await self.db.finish_user_reset(user.id, {self.channel.id: 5})

        bot = FakeBot()
        delivery = self._delivery(bot)

        self.assertEqual(await delivery.finalize_drained_pending(), 1)
        self.assertEqual(bot.sent, [])
        self.assertEqual(bot.send_calls, [])
        self.assertFalse(partial.exists())
        self.assertFalse(post_dir.exists())
        self.assertEqual(await self.db.list_pending_posts(), [])

    async def test_reset_during_pass_stops_sending_to_that_user(self) -> None:
        first = await self._subscribe(111)
        second = await self._subscribe(222)
        await self._insert_post(1, "Новость")
        bot = FakeBot()
        original_send = bot.send_message

        async def send_and_reset(chat_id: int, text: str, **kwargs) -> None:
            await original_send(chat_id, text, **kwargs)
            if chat_id == 111:
                await self.db.begin_user_reset(second.id)

        bot.send_message = send_and_reset  # type: ignore[method-assign]
        delivery = self._delivery(bot)

        await delivery.deliver_pending()
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111])

        # Второй пользователь уже отключён и закрыт: на следующем проходе
        # пост снимается без повторной отправки.
        self.assertEqual(await delivery.deliver_pending(), 1)
        self.assertEqual([chat_id for chat_id, _ in bot.sent], [111])
        self.assertEqual(await self.db.list_pending_posts(), [])
        self.assertTrue(first.enabled)
        self.assertFalse((await self.db.get_user(222)).enabled)

    async def test_flood_wait_is_retried_once(self) -> None:
        await self._subscribe(111)
        await self._insert_post()
        bot = FakeBot(
            errors={
                111: [TelegramRetryAfter(method=None, message="flood", retry_after=0)]
            }
        )

        with patch("newsbot.delivery.asyncio.sleep", new=AsyncMock()):
            await self._delivery(bot).deliver_pending()

        self.assertEqual(len(bot.sent), 1)
        self.assertEqual(bot.sent[0][0], 111)


if __name__ == "__main__":
    unittest.main()
