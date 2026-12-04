import errno
import os
import socket
from contextlib import AsyncExitStack
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from aiohttp import web
from discord.ext import commands

import data_manager

if TYPE_CHECKING:
    from antiscam import AntiScamBot


class PublicStats(commands.Cog):
    def __init__(self, bot: "AntiScamBot", socket_path: Path, excluded_guild_ids: frozenset[str]):
        self.bot = bot
        self.socket_path = socket_path
        self.excluded_guild_ids = excluded_guild_ids
        app = web.Application()
        app.router.add_get("/stats", self.stats)
        self.runner = web.AppRunner(app, access_log=None)

    async def cog_load(self):
        from fcntl import LOCK_EX, LOCK_NB, flock

        async with AsyncExitStack() as cleanup:
            # Keep the lock file in place so overlapping starts lock the same inode.
            lock_path = self.socket_path.with_name(self.socket_path.name + ".lock")
            lock = cleanup.enter_context(lock_path.open("ab"))
            flock(lock, LOCK_EX | LOCK_NB)

            if self.socket_path.is_socket():
                stale = self.socket_path.lstat()
                with socket.socket(socket.AF_UNIX) as probe:
                    probe.setblocking(False)
                    status = probe.connect_ex(str(self.socket_path))
                if status not in (errno.ENOENT, errno.ECONNREFUSED):
                    raise OSError(status or errno.EADDRINUSE, "Stats socket unavailable", self.socket_path)
                self._unlink_owned_socket(stale)

            listener = cleanup.enter_context(socket.socket(socket.AF_UNIX))
            listener.bind(str(self.socket_path))
            cleanup.callback(self._unlink_owned_socket, self.socket_path.lstat())
            await self.runner.setup()
            cleanup.push_async_callback(self.runner.cleanup)
            await web.SockSite(self.runner, listener).start()
            self.cleanup = cleanup.pop_all()

    async def cog_unload(self):
        await self.cleanup.aclose()

    def _unlink_owned_socket(self, owned: os.stat_result):
        try:
            current = self.socket_path.lstat()
        except FileNotFoundError:
            return
        if os.path.samestat(owned, current):
            self.socket_path.unlink(missing_ok=True)

    async def stats(self, request: web.Request) -> web.Response:
        guild_ids = self.bot.config.get("federated_guild_ids")
        if not self.bot.is_ready() or guild_ids is None:
            raise web.HTTPServiceUnavailable()

        communities = sum(
            self.bot.get_guild(guild_id) is not None and str(guild_id) not in self.excluded_guild_ids
            for guild_id in guild_ids
        )
        active_bans = await data_manager.db_get_ban_count()
        stats = await data_manager.load_fed_stats(strict=True)
        federated_bans = 0
        for guild_id, counters in stats.items():
            if guild_id == "global" or guild_id in self.excluded_guild_ids:
                continue
            count = counters.get("bans_initiated_lifetime", 0)
            if type(count) is not int or count < 0:
                raise ValueError("Invalid lifetime federation ban count")
            federated_bans += count

        return web.json_response(
            {
                "participating_communities": communities,
                "active_bans": active_bans,
                "federated_bans_initiated": federated_bans,
                "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            },
            headers={"Cache-Control": "no-store"},
        )


async def setup(bot: "AntiScamBot"):
    if socket_path := os.getenv("PUBLIC_STATS_SOCKET"):
        excluded_guild_ids = set()
        for value in os.getenv("PUBLIC_STATS_EXCLUDE_GUILD_IDS", "").split():
            if (guild_id := data_manager.parse_user_id(value)) is None:
                raise ValueError("PUBLIC_STATS_EXCLUDE_GUILD_IDS must contain space-separated Discord guild IDs")
            excluded_guild_ids.add(str(guild_id))
        await bot.add_cog(PublicStats(bot, Path(socket_path), frozenset(excluded_guild_ids)))
