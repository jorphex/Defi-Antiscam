"""A failed Discord notification must not disable scheduled external sync."""

import asyncio
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, Mock, patch

from cogs import background_tasks as bg


class ExternalSyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_notification_failures_do_not_stop_scheduled_recovery(self):
        async def lines():
            yield b'{"user_id":"111"}'

        def response(status=200, **kwargs):
            result = AsyncMock()
            result.__aenter__.return_value = NS(status=status, **kwargs)
            return result

        listing = [{"name": "master_part_a.jsonl", "path": "master_part_a.jsonl"}]
        client = AsyncMock()
        client.__aenter__.return_value = NS(get=Mock(side_effect=[
            response(404),
            response(json=AsyncMock(return_value=listing)),
            response(content=lines()),
        ]))
        report = NS(send=AsyncMock(side_effect=RuntimeError("report unavailable")))
        notice = NS(send=AsyncMock(side_effect=RuntimeError("notice unavailable")))
        bot = NS(config={"log_channel_id": 1}, get_channel=lambda cid: report if cid == 1 else notice,
                 wait_until_ready=AsyncMock())
        loop = bg.BackgroundTasks(bot).sync_external_bans
        loop.change_interval(seconds=0.01)
        imported = asyncio.Event()

        async def import_records(_rows):
            loop.stop()
            imported.set()
            return 1

        with (
            patch.object(bg, "GITHUB_TOKEN", "test"),
            patch.object(bg.aiohttp, "ClientSession", return_value=client),
            patch.object(bg.data_manager, "db_get_ban_count", AsyncMock(return_value=10)),
            patch.object(bg.data_manager, "db_bulk_import_bans", AsyncMock(side_effect=import_records)) as importer,
        ):
            task = loop.start()
            try:
                await asyncio.wait_for(imported.wait(), 2)
                await asyncio.wait_for(task, 2)
                self.assertEqual(report.send.await_count, 2)
                self.assertEqual(notice.send.await_count, 2)
                self.assertEqual([row[0] for row in importer.await_args.args[0]], ["111"])
            finally:
                loop.cancel()
                await asyncio.gather(task, return_exceptions=True)
