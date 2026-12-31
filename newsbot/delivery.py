"""Моментальная рассылка постов подписчикам каналов.

Медиа скачивается сборщиком заранее (см. newsbot/collector.py), поэтому здесь
мы только собираем сообщение из готовых файлов и отправляем его ботом.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from aiogram import Bot
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.types import (
    FSInputFile,
    InputMediaAnimation,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    LinkPreviewOptions,
)

from .config import Settings
from .db import Database, is_delivery_closed
from .models import MAX_DELIVERY_ATTEMPTS, MediaItem, PendingPost, User
from .rendering import build_post_caption, build_post_message
from .utils import iso_utc, utcnow

log = logging.getLogger(__name__)

NO_PREVIEW = LinkPreviewOptions(is_disabled=True)
SEND_DELAY = 0.05
MAX_RETRY_AFTER = 60
# Telegram Bot API: не больше 10 элементов в одном альбоме.
ALBUM_LIMIT = 10


class PostDelivery:
    """Рассылает ещё не отправленные посты подписчикам их каналов."""

    def __init__(
        self,
        bot: Bot,
        db: Database,
        settings: Settings,
        *,
        send_delay: float = SEND_DELAY,
    ) -> None:
        self._bot = bot
        self._db = db
        self._settings = settings
        self._send_delay = send_delay
        self._lock = asyncio.Lock()

    async def deliver_pending(self) -> int:
        """Отправляет очередь неразосланных постов. Возвращает их число."""
        if self._lock.locked():
            return 0
        async with self._lock:
            return await self._deliver_pending()

    async def _deliver_pending(self) -> int:
        posts = await self._db.list_pending_posts(limit=None)
        completed = 0
        for post in posts:
            try:
                eligible, recipients = await self._reconcile_post(post)
            except Exception:
                log.exception(
                    "Не удалось подготовить пост %s/%s",
                    post.channel_username or post.channel_id,
                    post.message_id,
                )
                continue
            if not recipients:
                if await self._finalize_post(post, delivered=False):
                    completed += 1
                continue
            if not post.media_ready:
                # Медиа ещё не скачано (например, прошлый запуск прервался):
                # не отправляем такой пост текстом в обход медиа.
                log.debug(
                    "Пост %s/%s ждёт подготовки медиа",
                    post.channel_username or post.channel_id,
                    post.message_id,
                )
                continue
            try:
                all_closed = await self._deliver_post(post, eligible, recipients)
            except Exception:
                log.exception(
                    "Не удалось разослать пост %s/%s",
                    post.channel_username or post.channel_id,
                    post.message_id,
                )
                continue
            if not all_closed:
                continue
            if await self._finalize_post(post, delivered=True):
                completed += 1
        return completed

    async def finalize_drained_pending(self) -> int:
        """Снимает с очереди посты, которым больше некому их доставлять.

        Нужен после персонального /resume, чтобы сразу удалить старые медиа,
        не дожидаясь следующего прохода доставки. Ничего не отправляет.
        """
        if self._lock.locked():
            return 0
        async with self._lock:
            posts = await self._db.list_pending_posts(limit=None)
            completed = 0
            for post in posts:
                try:
                    _, recipients = await self._reconcile_post(post)
                except Exception:
                    log.exception(
                        "Не удалось подготовить пост %s/%s",
                        post.channel_username or post.channel_id,
                        post.message_id,
                    )
                    continue
                if recipients:
                    continue
                if await self._finalize_post(post, delivered=False):
                    completed += 1
            return completed

    async def _finalize_post(self, post: PendingPost, *, delivered: bool) -> bool:
        """Снимает пост с очереди и удаляет его медиа.

        Файлы удаляем в finally даже при ошибке записи notified_at: если
        отметка не сохранилась, на следующем проходе повторим без отправки.
        """
        try:
            try:
                await self._db.mark_post_notified(post.id, iso_utc(utcnow()))
                if delivered:
                    log.info(
                        "Пост %s/%s разослан подписчикам (%s)",
                        post.channel_username or post.channel_id,
                        post.message_id,
                        "медиа" if any(item.path for item in post.media) else "текст",
                    )
                else:
                    log.info(
                        "Пост %s/%s снят с очереди: получателей нет",
                        post.channel_username or post.channel_id,
                        post.message_id,
                    )
            finally:
                self._cleanup_media(post)
        except Exception:
            log.exception(
                "Не удалось снять с очереди пост %s/%s",
                post.channel_username or post.channel_id,
                post.message_id,
            )
            return False
        return True

    async def _reconcile_post(
        self, post: PendingPost
    ) -> tuple[list[User], list[User]]:
        """Закрывает недоступные пары и возвращает (подходящие, открытые).

        Подходящие — активные подписчики с min_message_id < message_id поста.
        Открытые — те из них, кому пост ещё не доставлен и пара не закрыта.
        """
        active_subscribers = await self._db.list_channel_subscribers(post.channel_id)
        active_ids = {user.id for user in active_subscribers}
        eligible = await self._db.list_subscribers_for_post(
            post.channel_id, post.message_id
        )
        eligible_ids = {user.id for user in eligible}
        states = await self._db.get_delivery_states(post.id)

        # Подписчик мог отписаться, уйти на паузу, быть отключён или
        # сбросить старые посты командой /resume между попытками.
        for user_id, state in states.items():
            if is_delivery_closed(state):
                continue
            if user_id not in active_ids:
                await self._db.close_delivery(post.id, user_id, "Подписчик неактивен")
                log.info(
                    "Подписчик %s больше не активен — закрываю пару для поста %s/%s",
                    user_id,
                    post.channel_username or post.channel_id,
                    post.message_id,
                )
            elif user_id not in eligible_ids:
                await self._db.close_delivery(
                    post.id, user_id, "Канал заглушён или пост старше /resume"
                )
                log.info(
                    "Подписчику %s пост не нужен (mute или /resume): %s/%s",
                    user_id,
                    post.channel_username or post.channel_id,
                    post.message_id,
                )

        states = await self._db.get_delivery_states(post.id)
        recipients = [
            user
            for user in eligible
            if not is_delivery_closed(states.get(user.id))
        ]
        return eligible, recipients

    async def _deliver_post(
        self, post: PendingPost, eligible: list[User], recipients: list[User]
    ) -> bool:
        """Доставляет пост открытым подходящим подписчикам.

        Возвращает True, если все пары подходящих подписчиков доставлены или
        закрыты и пост можно снять с очереди.
        """
        media_count = sum(1 for item in post.media if item.path and not item.skipped)
        for index, user in enumerate(recipients):
            step = self._send_delay
            # Повторно проверяем прямо перед отправкой: пользователь мог
            # нажать /resume или /pause, пока проход рассылал другие посты.
            try:
                fresh_eligible = await self._db.list_subscribers_for_post(
                    post.channel_id, post.message_id
                )
                fresh_states = await self._db.get_delivery_states(post.id)
            except Exception:
                log.exception(
                    "Не удалось перепроверить получателя %s для %s/%s",
                    user.id,
                    post.channel_username or post.channel_id,
                    post.message_id,
                )
                fresh_eligible = eligible
                fresh_states = {}
            if user.id not in {item.id for item in fresh_eligible} or (
                fresh_states and is_delivery_closed(fresh_states.get(user.id))
            ):
                continue
            try:
                delivered = await self._send_post(user, post)
            except Exception as exc:  # noqa: BLE001 - любая ошибка = попытка
                state = await self._db.record_delivery_failure(
                    post.id,
                    user.id,
                    f"{type(exc).__name__}: {exc}",
                    max_attempts=MAX_DELIVERY_ATTEMPTS,
                )
                if is_delivery_closed(state):
                    log.warning(
                        "Не удалось доставить пост %s/%s пользователю %s "
                        "за %s попыток — закрываю без повтора",
                        post.channel_username or post.channel_id,
                        post.message_id,
                        user.tg_id,
                        state.attempts,
                    )
                else:
                    log.warning(
                        "Не удалось отправить пост %s/%s пользователю %s "
                        "(попытка %s/%s): %s",
                        post.channel_username or post.channel_id,
                        post.message_id,
                        user.tg_id,
                        state.attempts,
                        MAX_DELIVERY_ATTEMPTS,
                        exc,
                    )
            else:
                if delivered:
                    await self._db.record_delivery_success(
                        post.id, user.id, iso_utc(utcnow())
                    )
                    step = self._send_delay * max(1, media_count)
                else:
                    # Пользователь заблокировал бота: закрываем пару сразу.
                    await self._db.record_delivery_failure(
                        post.id,
                        user.id,
                        "Пользователь заблокировал бота",
                        max_attempts=1,
                    )
            if index + 1 < len(recipients):
                await asyncio.sleep(step)

        states = await self._db.get_delivery_states(post.id)
        return all(
            is_delivery_closed(states.get(user.id)) for user in eligible
        )

    # ---------------------------------------------------------------- sending

    async def _send_post(self, user: User, post: PendingPost) -> bool:
        """Отправляет пост одному подписчику.

        True — доставлено, False — получатель закрыт (заблокировал бота).
        Исключение означает временную ошибку: попытка будет повторена.
        """
        text = build_post_message(post, self._settings.display_timezone)
        media = [item for item in post.media if item.path and not item.skipped]
        caption = (
            build_post_caption(post, self._settings.display_timezone)
            if media
            else text
        )
        if media:
            return await self._send_with_media(user, media, caption, text)
        return await self._send_text(user, text)

    async def _disable_blocked(self, user: User) -> None:
        await self._db.set_user_enabled(user.id, False)
        log.info(
            "Пользователь %s заблокировал бота — уведомления выключены",
            user.tg_id,
        )

    async def _send_with_media(
        self,
        user: User,
        media: list[MediaItem],
        caption: str,
        fallback_text: str,
    ) -> bool:
        """Отправляет медиа, а при ошибке — текстовую версию со ссылкой."""
        for attempt in range(2):
            try:
                await self._send_media(user.tg_id, media, caption)
                return True
            except TelegramRetryAfter as exc:
                if attempt:
                    log.warning(
                        "Flood wait: медиа для %s так и не отправлено", user.tg_id
                    )
                    return await self._send_text(user, fallback_text)
                wait = min(exc.retry_after + 1, MAX_RETRY_AFTER)
                log.warning("Flood wait %s с: повторяю медиа для %s", wait, user.tg_id)
                await asyncio.sleep(wait)
            except TelegramForbiddenError:
                await self._disable_blocked(user)
                return False
            except (TelegramBadRequest, TelegramAPIError, OSError) as exc:
                # Файл больше лимита Bot API, неподдерживаемый формат и т.п.
                log.warning(
                    "Не удалось отправить медиа пользователю %s: %s", user.tg_id, exc
                )
                return await self._send_text(user, fallback_text)
        return False

    async def _send_media(
        self, chat_id: int, media: list[MediaItem], caption: str | None
    ) -> None:
        if len(media) == 1:
            await self._send_single(chat_id, media[0], caption)
            return
        for offset in range(0, len(media), ALBUM_LIMIT):
            chunk = media[offset : offset + ALBUM_LIMIT]
            if len(chunk) == 1:
                await self._send_single(
                    chat_id, chunk[0], caption if offset == 0 else None
                )
                continue
            group = []
            for index, item in enumerate(chunk):
                item_caption = caption if offset == 0 and index == 0 else None
                group.append(self._input_media(item, item_caption))
            await self._bot.send_media_group(chat_id=chat_id, media=group)  # type: ignore[arg-type]

    async def _send_single(
        self, chat_id: int, item: MediaItem, caption: str | None
    ) -> None:
        common: dict[str, object] = {"chat_id": chat_id, "caption": caption}
        if caption:
            common["parse_mode"] = "HTML"
        file = FSInputFile(item.path)
        kind = item.kind
        if kind == "photo":
            await self._bot.send_photo(photo=file, **common)  # type: ignore[arg-type]
        elif kind == "video":
            await self._bot.send_video(
                video=file, supports_streaming=True, **common  # type: ignore[arg-type]
            )
        elif kind == "animation":
            await self._bot.send_animation(animation=file, **common)  # type: ignore[arg-type]
        elif kind == "audio":
            await self._bot.send_audio(audio=file, **common)  # type: ignore[arg-type]
        elif kind == "voice":
            await self._bot.send_voice(voice=file, **common)  # type: ignore[arg-type]
        else:
            await self._bot.send_document(document=file, **common)  # type: ignore[arg-type]

    def _input_media(self, item: MediaItem, caption: str | None):
        kwargs = {"media": FSInputFile(item.path), "caption": caption}
        if caption:
            kwargs["parse_mode"] = "HTML"
        if item.kind == "photo":
            return InputMediaPhoto(**kwargs)  # type: ignore[arg-type]
        if item.kind == "video":
            return InputMediaVideo(**kwargs)  # type: ignore[arg-type]
        if item.kind == "animation":
            return InputMediaAnimation(**kwargs)  # type: ignore[arg-type]
        if item.kind == "audio":
            return InputMediaAudio(**kwargs)  # type: ignore[arg-type]
        return InputMediaDocument(**kwargs)  # type: ignore[arg-type]

    async def _send_text(self, user: User, text: str) -> bool:
        """Отправляет текст. True — доставлено, False — пользователь закрыт."""
        for attempt in range(2):
            try:
                await self._bot.send_message(
                    user.tg_id, text, link_preview_options=NO_PREVIEW
                )
                return True
            except TelegramRetryAfter as exc:
                if attempt:
                    log.warning(
                        "Flood wait: пост для %s так и не отправлен", user.tg_id
                    )
                    raise
                wait = min(exc.retry_after + 1, MAX_RETRY_AFTER)
                log.warning("Flood wait %s с: повторяю отправку для %s", wait, user.tg_id)
                await asyncio.sleep(wait)
            except TelegramForbiddenError:
                await self._disable_blocked(user)
                return False
            except TelegramAPIError as exc:
                log.warning(
                    "Не удалось отправить пост пользователю %s: %s", user.tg_id, exc
                )
                raise
        return False

    # ---------------------------------------------------------------- cleanup

    def _cleanup_media(self, post: PendingPost) -> None:
        directories: set[Path] = set()
        for item in post.media:
            if not item.path:
                continue
            path = Path(item.path)
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                log.warning("Не удалось удалить медиа %s: %s", item.path, exc)
            directories.add(path.parent)

        # Каталог поста мог остаться и без media_json (прерванная загрузка,
        # недокачанные файлы): удаляем его и пустой каталог канала.
        post_dir = (
            self._settings.data_dir
            / "media"
            / str(post.channel_id)
            / str(post.message_id)
        )
        directories.add(post_dir)
        # В каталоге поста могли остаться недокачанные файлы, не попавшие в
        # media_json: после снятия поста с очереди они уже никому не нужны.
        if post_dir.is_dir():
            leftovers = sorted(
                post_dir.rglob("*"),
                key=lambda path: len(path.parts),
                reverse=True,
            )
            for leftover in leftovers:
                try:
                    if leftover.is_dir() and not leftover.is_symlink():
                        leftover.rmdir()
                    else:
                        leftover.unlink(missing_ok=True)
                except OSError as exc:
                    log.debug("Не удалось удалить остаток медиа %s: %s", leftover, exc)

        for directory in directories:
            for candidate in (directory, directory.parent):
                try:
                    candidate.rmdir()
                except OSError:
                    break

    async def purge_orphaned_media(self) -> int:
        """Удаляет файлы из data/media, на которые не ссылаются ожидающие посты."""
        media_root = self._settings.data_dir / "media"
        if not media_root.is_dir():
            return 0

        referenced: set[Path] = set()
        for post in await self._db.list_pending_posts(limit=None):
            for item in post.media:
                if not item.path:
                    continue
                path = Path(item.path)
                try:
                    referenced.add(path.resolve())
                except OSError:
                    referenced.add(path.absolute())

        deleted = 0
        removed_dirs = 0
        # Обходим снизу вверх: сначала файлы, затем опустевшие каталоги.
        entries = sorted(
            media_root.rglob("*"), key=lambda path: len(path.parts), reverse=True
        )
        for path in entries:
            try:
                if path.is_dir():
                    path.rmdir()
                    removed_dirs += 1
                    continue
                if not path.is_file() and not path.is_symlink():
                    continue
                try:
                    resolved = path.resolve()
                except OSError:
                    resolved = path.absolute()
                if resolved in referenced:
                    continue
                path.unlink(missing_ok=True)
                deleted += 1
            except FileNotFoundError:
                pass
            except OSError as exc:
                log.debug("Не удалось очистить %s: %s", path, exc)

        log.info(
            "Очистка data/media: удалено %s файлов и %s пустых каталогов",
            deleted,
            removed_dirs,
        )
        return deleted

