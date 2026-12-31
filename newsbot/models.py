"""Модели данных, общие для БД, сборщика и рендера сообщений."""

from __future__ import annotations

from dataclasses import dataclass

# Сколько раз пытаемся доставить пост одному подписчику, прежде чем тихо
# закрыть пару (пост, пользователь).
MAX_DELIVERY_ATTEMPTS = 10


@dataclass(slots=True, frozen=True)
class User:
    id: int
    tg_id: int
    username: str | None
    first_name: str | None
    enabled: bool


@dataclass(slots=True, frozen=True)
class Channel:
    id: int
    key: str
    tg_id: int | None
    username: str | None
    title: str | None
    source: str
    last_message_id: int
    last_checked_at: str | None
    last_error: str | None
    created_at: str


@dataclass(slots=True, frozen=True)
class ChannelInfo:
    """Результат разрешения ссылки на канал через Telethon."""

    key: str
    tg_id: int
    username: str | None
    title: str


@dataclass(slots=True, frozen=True)
class UserChannel:
    channel: Channel
    last_post_at: str | None
    min_message_id: int = 0
    muted_until: str | None = None


@dataclass(slots=True, frozen=True)
class NewPost:
    """Новый пост канала: альбом считается одним постом."""

    message_id: int
    source_message_ids: tuple[int, ...]
    text: str
    posted_at: str
    url: str | None
    has_media: bool


@dataclass(slots=True, frozen=True)
class MediaItem:
    """Один медиафайл поста, уже скачанный на диск.

    kind: photo | video | animation | document | audio | voice.
    path — локальный путь к скачанному файлу (None, если файл пропущен).
    skipped — файл не скачан (слишком большой или ошибка загрузки).
    """

    kind: str
    path: str | None = None
    size: int = 0
    skipped: bool = False


@dataclass(slots=True, frozen=True)
class PostMirrorState:
    """Состояние копии поста в чате бота."""

    post_id: int
    media_state: str
    mirror_chat_id: int | None
    mirror_message_ids: tuple[int, ...]
    mirror_requested_at: str | None


@dataclass(slots=True, frozen=True)
class DeliveryState:
    """Состояние доставки поста конкретному подписчику."""

    post_id: int
    user_id: int
    attempts: int = 0
    last_error: str | None = None
    delivered_at: str | None = None
    closed_at: str | None = None

    @property
    def is_closed(self) -> bool:
        return (
            self.delivered_at is not None
            or self.closed_at is not None
            or self.attempts >= MAX_DELIVERY_ATTEMPTS
        )


@dataclass(slots=True, frozen=True)
class PendingPost:
    """Пост, который ещё не разослан подписчикам канала."""

    id: int
    channel_id: int
    message_id: int
    text: str
    posted_at: str
    url: str | None
    has_media: bool
    channel_title: str | None
    channel_username: str | None
    channel_tg_id: int | None
    source_message_ids: tuple[int, ...]
    mirror_chat_id: int | None
    mirror_message_ids: tuple[int, ...]
    mirror_requested_at: str | None
    media_state: str
    media: tuple[MediaItem, ...] = ()
    media_prepared: bool = True

    @property
    def media_ready(self) -> bool:
        """Медиа поста уже обработано (или его нет) и пост можно рассылать."""
        return not self.has_media or self.media_prepared

    @property
    def copy_message_ids(self) -> tuple[int, ...]:
        """id сообщений в чате-хранилище, готовые для copyMessages."""
        return tuple(sorted(self.mirror_message_ids))
