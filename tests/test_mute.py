from __future__ import annotations

import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

from newsbot.bot import MUTE_FOREVER, _mute_label, _parse_duration
from newsbot.db import Database
from newsbot.models import ChannelInfo, NewPost
from newsbot.utils import iso_utc, utcnow


class MuteTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Database(Path(self.tmp.name) / "db.sqlite3")
        await self.db.connect()
        self.user = await self.db.ensure_user(1, "u", "U")
        self.channel, _ = await self.db.add_or_update_channel(
            ChannelInfo(key="@news", tg_id=10, username="news", title="News")
        )
        await self.db.subscribe(self.user.id, self.channel.id)

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self.tmp.cleanup()

    async def _post(self, message_id: int, offset: timedelta) -> None:
        await self.db.insert_posts(
            self.channel.id,
            [NewPost(message_id, (message_id,), "t", iso_utc(utcnow() + offset), None, False)],
            notify=False,
        )

    async def _recipients(self, message_id: int) -> int:
        return len(await self.db.list_subscribers_for_post(self.channel.id, message_id))

    async def test_muted_period_is_skipped_even_after_expiry(self) -> None:
        await self._post(1, timedelta(hours=-2))
        await self._post(2, timedelta(minutes=1))
        # мут истёк час назад
        await self.db.set_channel_mute(
            self.user.id, self.channel.id, iso_utc(utcnow() - timedelta(hours=1))
        )
        self.assertEqual(await self._recipients(1), 0)
        self.assertEqual(await self._recipients(2), 1)

    async def test_forever(self) -> None:
        await self._post(1, timedelta())
        await self.db.set_channel_mute(self.user.id, self.channel.id, MUTE_FOREVER)
        self.assertEqual(await self._recipients(1), 0)
        self.assertIsNone(
            await self.db.min_active_subscription_cutoff(self.channel.id)
        )

    def test_parsing(self) -> None:
        self.assertEqual(_parse_duration("8h"), timedelta(hours=8))
        self.assertEqual(_parse_duration("2д"), timedelta(days=2))
        for bad in ("0h", "8", "h", "99999d", "-1h"):
            self.assertIsNone(_parse_duration(bad))
        self.assertIsNone(_mute_label(None, "Europe/Moscow"))
        self.assertEqual(_mute_label(MUTE_FOREVER, "Europe/Moscow"), "заглушён")
