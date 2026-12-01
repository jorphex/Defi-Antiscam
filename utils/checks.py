# /antiscam/utils/checks.py

import discord
import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

import data_manager
from config import logger
from utils.helpers import DISCORD_REQUEST_ERRORS

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- PERMISSION CHECKS ---
async def check_bot_owner(interaction: discord.Interaction, *, followup: bool = False) -> bool:
    bot: 'AntiScamBot' = interaction.client
    owner_id = bot.config.get("bot_owner_id") or getattr(bot, "owner_id", None)
    if owner_id and interaction.user.id == owner_id:
        return True
    reply = interaction.followup.send if followup else interaction.response.send_message
    await reply("❌ This command can only be used by the bot owner.", ephemeral=True)
    return False

def is_bot_owner():
    return discord.app_commands.check(check_bot_owner)

async def current_moderator_member(interaction: discord.Interaction) -> discord.Member | None:
    guild = interaction.guild
    if guild is None:
        return None
    user_id = interaction.user.id
    if (member := guild.get_member(user_id)) is not None:
        return member
    try:
        member = await guild.fetch_member(user_id)
    except DISCORD_REQUEST_ERRORS:
        return None
    return guild.get_member(user_id) or member


def moderator_denial(interaction: discord.Interaction, config: dict, member) -> str | None:
    owner_id = config.get("bot_owner_id") or getattr(interaction.client, "owner_id", None)
    if owner_id and interaction.user.id == owner_id:
        return None
    guild = interaction.guild
    if guild is None or guild.id not in config.get("federated_guild_ids", []):
        return "This command can only be used in a federated server."

    moderator_roles = config.get("moderator_roles_per_guild", {}).get(str(guild.id), [])
    if not moderator_roles:
        return "Moderator roles are not configured for this server."
    if member is None:
        return "Could not verify your current moderator roles."
    if any(role.id in moderator_roles for role in member.roles):
        return None
    return "You do not have the required role to use this command."

async def check_moderator(interaction: discord.Interaction, *, followup: bool = False) -> bool:
    config = interaction.client.config
    reason = moderator_denial(interaction, config, interaction.user)
    if reason is None and (guild := interaction.guild) is not None:
        if (cached := guild.get_member(interaction.user.id)) is not None:
            reason = moderator_denial(interaction, config, cached)
    if reason is None:
        return True
    if interaction.guild is not None:
        reply = interaction.followup.send if followup else interaction.response.send_message
        await reply(f"❌ {reason}", ephemeral=True)
    return False

def has_mod_role():
    return discord.app_commands.check(check_moderator)

@dataclass(frozen=True)
class FederatedBanPolicy:
    guild_ids: tuple[int, ...]
    moderator_roles: frozenset[int]
    owner: bool
    whitelisted: bool
    observed_moderator: bool


def federated_ban_policy(bot: 'AntiScamBot', user_id: int) -> FederatedBanPolicy:
    config = bot.config
    guild_ids = tuple(dict.fromkeys(config.get("federated_guild_ids", [])))
    moderator_roles = frozenset(role for roles in config.get("moderator_roles_per_guild", {}).values() for role in roles)
    owner = user_id == (config.get("bot_owner_id") or getattr(bot, "owner_id", None))
    whitelisted = data_manager.is_user_whitelisted(user_id, config)
    observed_moderator = bool(moderator_roles) and not (owner or whitelisted) and any(
        any(role.id in moderator_roles for role in member.roles)
        for guild_id in guild_ids
        if (guild := bot.get_guild(guild_id)) is not None
        and (member := guild.get_member(user_id)) is not None
    )
    return FederatedBanPolicy(guild_ids, moderator_roles, owner, whitelisted, observed_moderator)


async def _is_federated_moderator(bot: 'AntiScamBot', user_id_to_check: int, policy: FederatedBanPolicy) -> bool:
    if not policy.moderator_roles:
        return False

    async def check_guild(guild_id: int):
        guild = bot.get_guild(guild_id)
        if not guild:
            # A departed server is not an active member of the federation.
            return False
        
        try:
            member = await asyncio.wait_for(guild.fetch_member(user_id_to_check), timeout=10)
            return any(role.id in policy.moderator_roles for role in member.roles)
        except discord.NotFound:
            return False
        except Exception as e:
            logger.warning(f"Could not fetch member {user_id_to_check} in guild {guild.name} for is_federated_moderator check: {e}")
            raise

    tasks = [
        asyncio.create_task(check_guild(guild_id))
        for guild_id in policy.guild_ids
    ]

    try:
        for future in asyncio.as_completed(tasks):
            if await future:
                logger.info(f"is_federated_moderator check PASSED for {user_id_to_check}.")
                return True
        return False
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def federated_ban_block_reason(bot: 'AntiScamBot', user, moderator) -> str | None:
    """Apply the same protected-target policy at command entry and action execution."""
    if user.id == moderator.id:
        return "You cannot ban yourself."
    if user.id == getattr(getattr(bot, "user", None), "id", None) or getattr(user, "bot", False):
        return "Bot accounts cannot be targeted."
    while True:
        policy = federated_ban_policy(bot, user.id)
        if policy.owner:
            return "The bot owner cannot be targeted."
        if policy.whitelisted:
            return "User is on the global whitelist."
        if policy.observed_moderator:
            return "Federated moderators cannot be targeted."
        try:
            protected = await _is_federated_moderator(bot, user.id, policy)
            reason = "Federated moderators cannot be targeted." if protected else None
        except Exception:
            reason = "Could not verify protected moderator status. Try again when all servers are accessible."
        if federated_ban_policy(bot, user.id) == policy:
            return reason
