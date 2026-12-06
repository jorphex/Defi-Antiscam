# /antiscam/utils/helpers.py

import asyncio
from typing import TYPE_CHECKING

import aiohttp
import discord

if TYPE_CHECKING:
    from antiscam import AntiScamBot


AUDIT_REASON_LIMIT = 512
DISCORD_REQUEST_ERRORS = (discord.HTTPException, aiohttp.ClientError, OSError, asyncio.TimeoutError)


async def is_banned(guild: discord.Guild, user: discord.abc.Snowflake) -> bool:
    try:
        await guild.fetch_ban(user)
    except discord.NotFound as error:
        if error.code == 10026:
            return False
        raise
    return True

def get_timeout_minutes_for_guild(bot: 'AntiScamBot', guild: discord.Guild) -> int:
    """Gets the configured timeout duration in minutes for a specific guild."""
    config = bot.config
    return config.get("timeout_duration_minutes_per_guild", {}).get(
        str(guild.id), config.get("timeout_duration_minutes_default", 10)
    )

def get_delete_seconds_for_guild(bot: 'AntiScamBot', guild: discord.Guild) -> int:
    """Gets the configured message deletion window in seconds for a specific guild."""
    config = bot.config
    days = config.get("delete_messages_on_ban_days_per_guild", {}).get(
        str(guild.id), config.get("delete_messages_on_ban_days_default", 1)
    )
    return days * 86400


def truncate_audit_reason(reason_text: str, limit: int = AUDIT_REASON_LIMIT) -> str:
    if len(reason_text) <= limit:
        return reason_text
    return reason_text[: limit - 16] + "...(truncated)"
