from __future__ import annotations

import re
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from newsbot.bot import (
    _legacy_channels_warning,
    _settings_text,
    _welcome_text,
    build_router,
)
from newsbot.collector import CollectorError
from newsbot.config import Settings
from newsbot.db import Database
from newsbot.models import ChannelInfo, NewPost, User


def make_settings() -> Settings:
    return Settings(
        bot_token="test",
        api_id=None,
        api_hash=None,
        session_string=None,
        session_path=Path("data/newsbot.session"),
        database_path=Path("data/newsbot.sqlite3"),
        display_timezone="Europe/Moscow",
        collect_interval=60,
        initial_fetch_limit=5,
        source_channels=(),
        auto_subscribe_env_channels=True,
        log_level="INFO",
    )


def make_user() -> User:
    return User(
        id=1,
        tg_id=100,
        username="tester",
        first_name="Test",
        enabled=True,
    )


# Поддерживаемые Telegram HTML-теги в наших текстах.
ALLOWED_TAG = re.compile(r"^</?(?:b|i|code|a|blockquote)(?:\s[^>]*)?>$")


def assert_telegram_html_ok(test: unittest.TestCase, text: str) -> None:
    test.assertNotIn("<номер>", text)
    for match in re.finditer(r"<[^>]*>", text):
        test.assertRegex(
            match.group(0),
            ALLOWED_TAG,
            f"Неожиданный HTML-тег {match.group(0)!r} в тексте: {text!r}",
        )


class BotTextTests(unittest.TestCase):
    def test_legacy_warning_escapes_angle_brackets(self) -> None:
        text = _legacy_channels_warning(1)
        self.assertIn("&lt;номер&gt;", text)
        assert_telegram_html_ok(self, text)

    def test_welcome_text_with_legacy_channels_is_valid_html(self) -> None:
        text = _welcome_text(2, make_settings(), legacy_channels=1)
        assert_telegram_html_ok(self, text)
        self.assertIn("&lt;номер&gt;", text)

    def test_settings_text_with_legacy_channels_is_valid_html(self) -> None:
        text = _settings_text(make_user(), 2, make_settings(), None, legacy_channels=3)
        assert_telegram_html_ok(self, text)
        self.assertIn("&lt;номер&gt;", text)


class FakeStatusMessage:
    def __init__(self, text: str) -> None:
        self.initial_text = text
        self.edited_texts: list[str] = []

    async def edit_text(self, text: str, **kwargs) -> None:
        self.edited_texts.append(text)


class FakeIncomingMessage:
    def __init__(self, tg_id: int) -> None:
        self.from_user = SimpleNamespace(id=tg_id)
        self.statuses: list[FakeStatusMessage] = []

    async def answer(self, text: str, **kwargs) -> FakeStatusMessage:
        status = FakeStatusMessage(text)
        self.statuses.append(status)
        return status


class FakeResumeDelivery:
    def __init__(self) -> None:
        self.finalize_calls = 0

    async def finalize_drained_pending(self) -> int:
        self.finalize_calls += 1
        return 0


class BotResumeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self._tmp.name) / "test.sqlite3")
        await self.db.connect()
        now = datetime(2026, 11, 7, 6, 0, tzinfo=UTC)
        self.user = await self.db.ensure_user(100, "tester", "Test", now=now)
        self.channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@test", tg_id=-1001, username="test", title="Тест")
        )
        await self.db.subscribe(self.user.id, self.channel.id)
        await self.db.insert_posts(
            self.channel.id,
            [
                NewPost(
                    message_id=5,
                    source_message_ids=(5,),
                    text="Старый пост",
                    posted_at=(now - timedelta(minutes=10)).isoformat(),
                    url="https://t.me/test/5",
                    has_media=False,
                )
            ],
            notify=False,
        )

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self._tmp.cleanup()

    @staticmethod
    def _resume_handler(router):
        for handler in router.message.handlers:
            if getattr(handler.callback, "__name__", "") == "cmd_resume":
                return handler.callback
        raise AssertionError("cmd_resume handler не найден")

    async def test_resume_without_collector_uses_known_ids_and_cleans_queue(
        self,
    ) -> None:
        delivery = FakeResumeDelivery()
        router = build_router(self.db, make_settings(), None, delivery)  # type: ignore[arg-type]
        handler = self._resume_handler(router)
        message = FakeIncomingMessage(100)

        await handler(message)

        self.assertEqual(len(message.statuses), 1)
        status = message.statuses[0]
        self.assertIn("Сбрасываю старые посты", status.initial_text)
        self.assertTrue(status.edited_texts)
        self.assertIn("Уведомления включены", status.edited_texts[-1])
        self.assertEqual(delivery.finalize_calls, 1)
        self.assertTrue((await self.db.get_user(100)).enabled)
        items = await self.db.list_user_channels_with_status(self.user.id)
        self.assertEqual(len(items), 1)
        self.assertGreaterEqual(items[0].min_message_id, 5)

    async def test_resume_reports_collector_error_and_keeps_suggesting_retry(
        self,
    ) -> None:
        class FailingCollector:
            async def reset_user(self, user_id: int) -> None:
                raise CollectorError("Telegram недоступен")

        delivery = FakeResumeDelivery()
        router = build_router(
            self.db,
            make_settings(),
            FailingCollector(),  # type: ignore[arg-type]
            delivery,  # type: ignore[arg-type]
        )
        handler = self._resume_handler(router)
        message = FakeIncomingMessage(100)

        await handler(message)

        status = message.statuses[0]
        self.assertTrue(status.edited_texts)
        self.assertIn("Не удалось завершить сброс", status.edited_texts[-1])
        self.assertIn("Повторите /resume", status.edited_texts[-1])
        self.assertEqual(delivery.finalize_calls, 0)


if __name__ == "__main__":
    unittest.main()
