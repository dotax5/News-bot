"""Резервное копирование базы SQLite без остановки бота."""

from __future__ import annotations

import argparse
import asyncio
import gzip
import logging
import os
import shutil
import sqlite3
import sys
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .config import (
    BASE_DIR,
    DEFAULT_BACKUP_KEEP,
    DEFAULT_DB_PATH,
    ConfigError,
    load_backup_settings,
)

BACKUP_GLOB = "newsbot-*.sqlite3.gz"
BUSY_TIMEOUT_SECONDS = 30

log = logging.getLogger(__name__)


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


def next_backup_at(now: datetime, daily_at: time, tz: ZoneInfo) -> datetime:
    """Ближайший будущий запуск в заданном времени и часовом поясе."""
    local_now = now.astimezone(tz)
    candidate = datetime.combine(local_now.date(), daily_at, tzinfo=tz)
    if candidate <= local_now:
        candidate = datetime.combine(
            local_now.date() + timedelta(days=1), daily_at, tzinfo=tz
        )
    return candidate.astimezone(UTC)


def _last_due_at(now: datetime, daily_at: time, tz: ZoneInfo) -> datetime:
    local_now = now.astimezone(tz)
    candidate = datetime.combine(local_now.date(), daily_at, tzinfo=tz)
    if candidate > local_now:
        candidate = datetime.combine(
            local_now.date() - timedelta(days=1), daily_at, tzinfo=tz
        )
    return candidate.astimezone(UTC)


def needs_catch_up_backup(
    now: datetime, daily_at: time, tz: ZoneInfo, backup_dir: Path
) -> bool:
    """True, если после последнего планового времени копии ещё не было."""
    latest: float | None = None
    if backup_dir.is_dir():
        for path in backup_dir.glob(BACKUP_GLOB):
            if not path.is_file():
                continue
            try:
                mtime = path.stat().st_mtime
            except OSError:
                continue
            if latest is None or mtime > latest:
                latest = mtime
    if latest is None:
        return True
    due = _last_due_at(now, daily_at, tz).timestamp()
    return latest < due


async def _run_scheduled_backup(
    db_path: Path,
    backup_dir: Path,
    keep: int,
    backup_fn: Callable[[Path, Path, int], BackupResult],
) -> None:
    try:
        result = await asyncio.to_thread(backup_fn, db_path, backup_dir, keep)
    except Exception:
        log.exception("Не удалось создать ежедневную резервную копию базы")
        return
    log.info(
        "Резервная копия создана: %s (%s), удалено старых: %d",
        result.path,
        _human_size(result.size),
        len(result.removed),
    )


async def run_backup_scheduler(
    db_path: Path,
    backup_dir: Path,
    keep: int,
    daily_at: time,
    tz: ZoneInfo,
    stop_event: asyncio.Event,
    *,
    backup_fn: Callable[[Path, Path, int], BackupResult] = backup_database,
    now_fn: Callable[[], datetime] | None = None,
) -> None:
    """Ежедневный бэкап по расписанию, пока работает бот."""
    clock = now_fn or (lambda: datetime.now(UTC))
    if needs_catch_up_backup(clock(), daily_at, tz, backup_dir):
        log.info("Свежего планового бэкапа нет — создаю сразу при запуске")
        await _run_scheduled_backup(db_path, backup_dir, keep, backup_fn)
    while not stop_event.is_set():
        now = clock()
        next_run = next_backup_at(now, daily_at, tz)
        delay = max((next_run - now).total_seconds(), 0.0)
        log.info(
            "Следующий бэкап базы: %s",
            next_run.astimezone(tz).strftime("%d.%m.%Y %H:%M"),
        )
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
        except TimeoutError:
            pass
        else:
            return
        await _run_scheduled_backup(db_path, backup_dir, keep, backup_fn)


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
    args = build_parser().parse_args(argv)
    try:
        backup_settings = load_backup_settings()
        db_path = _resolve_path(args.db or os.getenv("DATABASE_PATH"), DEFAULT_DB_PATH)
        backup_dir = _resolve_path(args.backup_dir, backup_settings.directory)
        keep = args.keep if args.keep is not None else backup_settings.keep
        result = backup_database(db_path, backup_dir, keep)
    except (BackupError, ConfigError) as exc:
        print(f"Ошибка резервного копирования: {exc}", file=sys.stderr)
        return 1

    print(f"Резервная копия создана: {result.path} ({_human_size(result.size)})")
    if result.removed:
        print(f"Удалено старых копий: {len(result.removed)}")
    return 0
