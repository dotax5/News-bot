from __future__ import annotations

import re
import unittest
from pathlib import Path

from newsbot.bot import _legacy_channels_warning, _settings_text, _welcome_text
from newsbot.config import Settings
from newsbot.models import User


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


if __name__ == "__main__":
    unittest.main()
