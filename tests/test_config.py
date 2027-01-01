from __future__ import annotations

import os
import unittest
from datetime import time
from pathlib import Path
from unittest.mock import patch

from newsbot.config import (
    BASE_DIR,
    DEFAULT_BACKUP_DIR,
    ConfigError,
    load_backup_settings,
)


class BackupConfigTests(unittest.TestCase):
    def _load(self, env: dict[str, str]):
        with (
            patch("newsbot.config.load_dotenv"),
            patch.dict(os.environ, env, clear=True),
        ):
            return load_backup_settings()

    def test_defaults(self) -> None:
        settings = self._load({})
        self.assertTrue(settings.enabled)
        self.assertEqual(settings.daily_at, time(4, 30))
        self.assertEqual(settings.directory, DEFAULT_BACKUP_DIR)
        self.assertEqual(settings.keep, 14)

    def test_custom_values(self) -> None:
        settings = self._load(
            {
                "BACKUP_ENABLED": "false",
                "BACKUP_TIME": "23:05",
                "BACKUP_DIR": "my-backups",
                "BACKUP_KEEP": "30",
            }
        )
        self.assertFalse(settings.enabled)
        self.assertEqual(settings.daily_at, time(23, 5))
        self.assertEqual(settings.directory, (BASE_DIR / "my-backups").resolve())
        self.assertEqual(settings.keep, 30)

    def test_invalid_values(self) -> None:
        for env in (
            {"BACKUP_TIME": "4:30"},
            {"BACKUP_TIME": "24:00"},
            {"BACKUP_TIME": "04:60"},
            {"BACKUP_TIME": "abc"},
            {"BACKUP_KEEP": "0"},
            {"BACKUP_KEEP": "abc"},
        ):
            with self.subTest(env=env), self.assertRaises(ConfigError):
                self._load(env)

    def test_absolute_backup_dir_is_preserved(self) -> None:
        target = Path("/tmp/newsbot-custom-backups")
        settings = self._load({"BACKUP_DIR": str(target)})
        self.assertEqual(settings.directory, target)


if __name__ == "__main__":
    unittest.main()
