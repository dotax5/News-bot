"""Резервное копирование базы SQLite без остановки бота."""

from __future__ import annotations

import argparse
import gzip
import os
import shutil
import sqlite3
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv

from .config import BASE_DIR, DEFAULT_DB_PATH

DEFAULT_BACKUP_DIR = BASE_DIR / "data" / "backups"
DEFAULT_BACKUP_KEEP = 14
BACKUP_GLOB = "newsbot-*.sqlite3.gz"
BUSY_TIMEOUT_SECONDS = 30


class BackupError(RuntimeError):
    """Ошибка резервного копирования, которую нужно показать пользователю."""


@dataclass(frozen=True, slots=True)
class BackupResult:
    path: Path
    size: int
    removed: tuple[Path, ...]


def _unique_path(backup_dir: Path, now: datetime) -> Path:
    stamp = now.astimezone(UTC) if now.tzinfo else now.replace(tzinfo=UTC)
    while True:
        candidate = backup_dir / f"newsbot-{stamp:%Y%m%d-%H%M%S}.sqlite3.gz"
        if not candidate.exists():
            return candidate
        stamp += timedelta(seconds=1)


def _snapshot(db_path: Path, dest_path: Path) -> None:
    """Снимает консистентную копию через SQLite backup API и проверяет её."""
    source = sqlite3.connect(str(db_path), timeout=BUSY_TIMEOUT_SECONDS)
    try:
        source.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_SECONDS * 1000}")
        dest = sqlite3.connect(str(dest_path))
        try:
            source.backup(dest)
            # Копия должна быть самодостаточным файлом, без -wal/-shm рядом.
            dest.execute("PRAGMA journal_mode = DELETE").fetchone()
            rows = dest.execute("PRAGMA integrity_check").fetchall()
        finally:
            dest.close()
    finally:
        source.close()
    if rows != [("ok",)]:
        details = "; ".join(str(row[0]) for row in rows[:5])
        raise BackupError(f"Проверка целостности копии не пройдена: {details}")


def _prune(backup_dir: Path, keep: int) -> tuple[Path, ...]:
    backups = sorted(
        path for path in backup_dir.glob(BACKUP_GLOB) if path.is_file()
    )
    if len(backups) <= keep:
        return ()
    removed: list[Path] = []
    for path in backups[:-keep]:
        path.unlink(missing_ok=True)
        removed.append(path)
    return tuple(removed)


def backup_database(
    db_path: Path,
    backup_dir: Path,
    keep: int = DEFAULT_BACKUP_KEEP,
    *,
    now: datetime | None = None,
) -> BackupResult:
    """Создаёт сжатую резервную копию базы и удаляет старые копии."""
    if keep < 1:
        raise BackupError("Число хранимых копий должно быть не меньше 1.")
    db_path = Path(db_path).expanduser()
    backup_dir = Path(backup_dir).expanduser()
    if not db_path.is_file():
        raise BackupError(f"База данных не найдена: {db_path}")

    try:
        backup_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise BackupError(
            f"Не удалось создать каталог для копий {backup_dir}: {exc}"
        ) from exc

    final_path = _unique_path(backup_dir, now or datetime.now(UTC))
    raw_fd, raw_name = tempfile.mkstemp(
        prefix=".newsbot-", suffix=".sqlite3.tmp", dir=backup_dir
    )
    os.close(raw_fd)
    gz_fd, gz_name = tempfile.mkstemp(
        prefix=".newsbot-", suffix=".sqlite3.gz.tmp", dir=backup_dir
    )
    os.close(gz_fd)
    raw_path = Path(raw_name)
    gz_path = Path(gz_name)

    try:
        try:
            _snapshot(db_path, raw_path)
            with (
                open(raw_path, "rb") as src,
                gzip.open(gz_path, "wb", compresslevel=6) as dst,
            ):
                shutil.copyfileobj(src, dst, length=1024 * 1024)
            os.chmod(gz_path, 0o600)
            with open(gz_path, "rb") as stream:
                os.fsync(stream.fileno())
            os.replace(gz_path, final_path)
        except BackupError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise BackupError(f"Не удалось создать резервную копию: {exc}") from exc
    finally:
        for temp_path in (raw_path, gz_path):
            temp_path.unlink(missing_ok=True)

    try:
        removed = _prune(backup_dir, keep)
    except OSError as exc:
        raise BackupError(
            f"Копия создана ({final_path}), но не удалось удалить старые: {exc}"
        ) from exc

    return BackupResult(
        path=final_path,
        size=final_path.stat().st_size,
        removed=removed,
    )


def _resolve_path(raw: str | None, default: Path) -> Path:
    if not raw or not raw.strip():
        return default
    path = Path(raw.strip()).expanduser()
    return path if path.is_absolute() else (BASE_DIR / path).resolve()


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise BackupError(f"{name} должно быть целым числом, получено: {raw!r}") from exc
    if value < 1:
        raise BackupError(f"{name} должно быть >= 1, получено: {value}")
    return value


def _positive_int(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("нужно целое число") from exc
    if value < 1:
        raise argparse.ArgumentTypeError("должно быть >= 1")
    return value


def _human_size(size: int) -> str:
    value = float(size)
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if value < 1024 or unit == "ГБ":
            return f"{value:.1f} {unit}" if unit != "Б" else f"{int(value)} Б"
        value /= 1024
    return f"{size} Б"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Создать резервную копию базы News Bot (SQLite)."
    )
    parser.add_argument(
        "--db",
        help="Путь к базе (по умолчанию DATABASE_PATH или data/newsbot.sqlite3)",
    )
    parser.add_argument(
        "--backup-dir",
        help="Каталог для копий (по умолчанию BACKUP_DIR или data/backups)",
    )
    parser.add_argument(
        "--keep",
        type=_positive_int,
        help="Сколько последних копий хранить (по умолчанию BACKUP_KEEP или 14)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    load_dotenv(BASE_DIR / ".env")
    args = build_parser().parse_args(argv)
    try:
        db_path = _resolve_path(args.db or os.getenv("DATABASE_PATH"), DEFAULT_DB_PATH)
        backup_dir = _resolve_path(
            args.backup_dir or os.getenv("BACKUP_DIR"), DEFAULT_BACKUP_DIR
        )
        keep = (
            args.keep
            if args.keep is not None
            else _env_int("BACKUP_KEEP", DEFAULT_BACKUP_KEEP)
        )
        result = backup_database(db_path, backup_dir, keep)
    except BackupError as exc:
        print(f"Ошибка резервного копирования: {exc}", file=sys.stderr)
        return 1

    print(f"Резервная копия создана: {result.path} ({_human_size(result.size)})")
    if result.removed:
        print(f"Удалено старых копий: {len(result.removed)}")
    return 0
