from __future__ import annotations

import asyncio
import gzip
import io
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from newsbot.backup import (
    BackupError,
    BackupResult,
    backup_database,
    main,
    needs_catch_up_backup,
    next_backup_at,
    run_backup_scheduler,
)


class BackupTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "newsbot.sqlite3"
        self.backup_dir = self.root / "backups"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_db(self, *, wal: bool = False) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        if wal:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA wal_autocheckpoint=0")
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO items (value) VALUES ('до бэкапа')")
        conn.commit()
        return conn

    def test_backup_includes_uncheckpointed_wal_and_passes_integrity(self) -> None:
        source = self._make_db(wal=True)
        self.addCleanup(source.close)
        result = backup_database(self.db_path, self.backup_dir)
        source.execute("INSERT INTO items (value) VALUES ('после бэкапа')")
        source.commit()

        self.assertEqual(
            [p.name for p in self.backup_dir.glob("*.gz")], [result.path.name]
        )
        self.assertGreater(result.size, 0)
        self.assertEqual(result.path.stat().st_mode & 0o777, 0o600)

        restored = self.root / "restored.sqlite3"
        with gzip.open(result.path, "rb") as src, open(restored, "wb") as dst:
            dst.write(src.read())
        check = sqlite3.connect(restored)
        try:
            self.assertEqual(
                check.execute("PRAGMA integrity_check").fetchall(), [("ok",)]
            )
            self.assertEqual(check.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            rows = check.execute("SELECT value FROM items ORDER BY id").fetchall()
        finally:
            check.close()
        self.assertEqual(rows, [("до бэкапа",)])

    def test_retention_keeps_last_copies_and_ignores_other_files(self) -> None:
        source = self._make_db()
        self.addCleanup(source.close)
        self.backup_dir.mkdir()
        unrelated = self.backup_dir / "other.sqlite3.gz"
        unrelated.write_bytes(b"keep me")

        start = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        paths = []
        for index in range(4):
            result = backup_database(
                self.db_path,
                self.backup_dir,
                keep=2,
                now=start + timedelta(minutes=index),
            )
            paths.append(result.path)

        remaining = sorted(p.name for p in self.backup_dir.glob("newsbot-*.sqlite3.gz"))
        self.assertEqual(remaining, [paths[2].name, paths[3].name])
        self.assertTrue(unrelated.exists())
        self.assertEqual(list(self.backup_dir.glob(".newsbot-*")), [])

    def test_same_timestamp_does_not_overwrite_backup(self) -> None:
        source = self._make_db()
        self.addCleanup(source.close)
        now = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        first = backup_database(self.db_path, self.backup_dir, now=now)
        second = backup_database(self.db_path, self.backup_dir, now=now)
        self.assertNotEqual(first.path, second.path)
        self.assertTrue(first.path.exists())
        self.assertTrue(second.path.exists())

    def test_missing_database_fails_without_creating_directory(self) -> None:
        with self.assertRaises(BackupError):
            backup_database(self.db_path, self.backup_dir)
        self.assertFalse(self.backup_dir.exists())

    def test_broken_database_leaves_no_partial_files(self) -> None:
        self.db_path.write_bytes(b"this is not a sqlite database")
        with self.assertRaises(BackupError):
            backup_database(self.db_path, self.backup_dir)
        self.assertEqual(list(self.backup_dir.iterdir()), [])

    def test_keep_must_be_positive(self) -> None:
        with self.assertRaises(BackupError):
            backup_database(self.db_path, self.backup_dir, keep=0)

    def test_cli_success_and_error(self) -> None:
        source = self._make_db()
        self.addCleanup(source.close)
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = main(
                [
                    "--db",
                    str(self.db_path),
                    "--backup-dir",
                    str(self.backup_dir),
                    "--keep",
                    "3",
                ]
            )
        self.assertEqual(code, 0)
        self.assertIn("Резервная копия создана", stdout.getvalue())
        self.assertEqual(len(list(self.backup_dir.glob("*.gz"))), 1)

        stderr = io.StringIO()
        with redirect_stderr(stderr):
            code = main(
                [
                    "--db",
                    str(self.root / "missing.sqlite3"),
                    "--backup-dir",
                    str(self.backup_dir),
                ]
            )
        self.assertEqual(code, 1)
        self.assertIn("не найдена", stderr.getvalue())


class BackupScheduleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tz = ZoneInfo("Europe/Moscow")
        self.daily_at = time(4, 30)
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "newsbot.sqlite3"
        self.backup_dir = self.root / "backups"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_next_backup_at_same_day_and_next_day(self) -> None:
        before = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)  # 03:00 МСК
        self.assertEqual(
            next_backup_at(before, self.daily_at, self.tz),
            datetime(2027, 1, 1, 1, 30, tzinfo=UTC),
        )
        after = datetime(2027, 1, 1, 2, 0, tzinfo=UTC)  # 05:00 МСК
        self.assertEqual(
            next_backup_at(after, self.daily_at, self.tz),
            datetime(2027, 1, 2, 1, 30, tzinfo=UTC),
        )

    def test_catch_up_checks_latest_backup_against_last_due_time(self) -> None:
        now = datetime(2027, 1, 1, 2, 0, tzinfo=UTC)  # 05:00 МСК
        due = datetime(2027, 1, 1, 1, 30, tzinfo=UTC).timestamp()
        self.assertTrue(
            needs_catch_up_backup(now, self.daily_at, self.tz, self.backup_dir)
        )

        self.backup_dir.mkdir()
        backup = self.backup_dir / "newsbot-20270101-013000.sqlite3.gz"
        backup.write_bytes(b"x")
        os.utime(backup, (due - 60, due - 60))
        self.assertTrue(
            needs_catch_up_backup(now, self.daily_at, self.tz, self.backup_dir)
        )

        os.utime(backup, (due + 60, due + 60))
        self.assertFalse(
            needs_catch_up_backup(now, self.daily_at, self.tz, self.backup_dir)
        )

    def test_catch_up_before_daily_time_uses_previous_day(self) -> None:
        now = datetime(2027, 1, 2, 0, 0, tzinfo=UTC)  # 03:00 МСК
        yesterday_due = datetime(2027, 1, 1, 1, 30, tzinfo=UTC).timestamp()
        self.backup_dir.mkdir()
        backup = self.backup_dir / "newsbot-20270101-013000.sqlite3.gz"
        backup.write_bytes(b"x")
        os.utime(backup, (yesterday_due + 60, yesterday_due + 60))
        self.assertFalse(
            needs_catch_up_backup(now, self.daily_at, self.tz, self.backup_dir)
        )

    async def test_scheduler_runs_catch_up_once_and_stops(self) -> None:
        stop = asyncio.Event()
        calls: list[tuple[Path, Path, int]] = []

        def fake_backup(db: Path, dest: Path, keep: int) -> BackupResult:
            calls.append((db, dest, keep))
            stop.set()
            return BackupResult(path=dest / "x.sqlite3.gz", size=1, removed=())

        await run_backup_scheduler(
            self.db_path,
            self.backup_dir,
            5,
            self.daily_at,
            self.tz,
            stop,
            backup_fn=fake_backup,
            now_fn=lambda: datetime(2027, 1, 1, 2, 0, tzinfo=UTC),
        )
        self.assertEqual(calls, [(self.db_path, self.backup_dir, 5)])

    async def test_scheduler_logs_failure_and_does_not_raise(self) -> None:
        stop = asyncio.Event()

        def failing_backup(db: Path, dest: Path, keep: int) -> BackupResult:
            stop.set()
            raise RuntimeError("boom")

        with self.assertLogs("newsbot.backup", level="ERROR") as logs:
            await run_backup_scheduler(
                self.db_path,
                self.backup_dir,
                5,
                self.daily_at,
                self.tz,
                stop,
                backup_fn=failing_backup,
                now_fn=lambda: datetime(2027, 1, 1, 2, 0, tzinfo=UTC),
            )
        self.assertIn("Не удалось создать ежедневную резервную копию", logs.output[0])


if __name__ == "__main__":
    unittest.main()
