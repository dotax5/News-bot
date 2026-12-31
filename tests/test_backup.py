from __future__ import annotations

import gzip
import io
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path

from newsbot.backup import BackupError, backup_database, main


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


if __name__ == "__main__":
    unittest.main()
