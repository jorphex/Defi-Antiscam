import asyncio
from typing import TYPE_CHECKING

import discord
from discord.ext import commands

import data_manager
import llm_handler
import screening_handler
from config import logger
from ui.views import FederatedAlertView, FederatedUnbanAlertView, ScreeningView
from utils.federation_handler import process_federated_ban, process_federated_unban
from utils.helpers import DISCORD_REQUEST_ERRORS, is_banned

if TYPE_CHECKING:
    from antiscam import AntiScamBot


class EventListeners(commands.Cog):
    def __init__(self, bot: 'AntiScamBot'):
        self.bot = bot

    async def cog_load(self):
        for view in (ScreeningView, FederatedAlertView, FederatedUnbanAlertView):
            self.bot.add_view(view())

    @commands.Cog.listener()
    async def on_ready(self):
        logger.info("%s connected to Discord in %s guilds", self.bot.user.name, len(self.bot.guilds))
        llm_handler.initialize_gemini(self.bot)
        config, _, _ = await data_manager.reload_config()
        if config is not None:
            self.bot.config = config

    async def _enforce(self, member, result, *, message=None):
        guild = member.guild
        channel_id = self.bot.config.get("action_alert_channels", {}).get(str(guild.id))
        channel = guild.get_channel_or_thread(channel_id) if channel_id else None
        try:
            await screening_handler.enforce_screening(self.bot, member, result, channel, message=message)
        except DISCORD_REQUEST_ERRORS:
            logger.exception("Could not send screening alert for %s in %s", member.id, guild.id)

    @commands.Cog.listener()
    async def on_member_join(self, member: discord.Member):
        if screened := await screening_handler.screen_current_member(self.bot, member, verify_membership=True):
            await self._enforce(*screened)

    async def _screen_name_change(self, member: discord.Member, profile, source: str):
        if not screening_handler.should_screen_member(self.bot, member):
            return
        keywords = await data_manager.load_keywords()
        if keywords and (result := screening_handler.screen_member_name_change(member, keywords, profile)):
            result.embed.add_field(name="Detection Source", value=source, inline=True)
            await self._enforce(member, result)

    @commands.Cog.listener()
    async def on_member_update(self, before: discord.Member, after: discord.Member):
        if before.nick != after.nick:
            await self._screen_name_change(after, after, "Server Nickname Change")

    @commands.Cog.listener()
    async def on_user_update(self, before: discord.User, after: discord.User):
        if (before.name, before.global_name) == (after.name, after.global_name):
            return
        await asyncio.gather(*(
            self._screen_name_change(member, after, "Account Name Change")
            for guild in self.bot.guilds if (member := guild.get_member(after.id))
        ))

    async def _screen_message(self, message: discord.Message, *, edited: bool):
        author = message.author
        if not isinstance(author, discord.Member) or not screening_handler.should_screen_member(self.bot, author):
            return

        result = screening_handler.screen_message_activity(self.bot, message, edited=edited)
        if result is None:
            keywords = await data_manager.load_keywords()
            if not keywords:
                return
            result = screening_handler.screen_message(message, keywords)
            if result is None:
                result = await screening_handler.screen_bio(self.bot, message, keywords)
        if result is None:
            return

        await self._enforce(author, result, message=message)

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        await self._screen_message(message, edited=False)

    @commands.Cog.listener()
    async def on_message_edit(self, before: discord.Message, after: discord.Message):
        if before.content != after.content:
            await self._screen_message(after, edited=True)

    @commands.Cog.listener()
    async def on_member_unban(self, guild: discord.Guild, user: discord.User):
        if guild.id not in self.bot.config.get("federated_guild_ids", []):
            return
        async with data_manager.ban_action_lock(user.id):
            await data_manager.record_onboarding_unban(guild.id, user.id)
            if guild.id not in await data_manager.db_pending_unban_guild_ids(user.id):
                return
            # A gateway notification can arrive after a newer ban.
            try:
                banned = await asyncio.wait_for(is_banned(guild, user), timeout=10)
            except DISCORD_REQUEST_ERRORS:
                logger.warning("Could not verify the unban of %s in %s", user.id, guild.id, exc_info=True)
                return
            if not banned:
                await data_manager.db_resolve_pending_unban(user.id, guild.id)

    @commands.Cog.listener()
    async def on_audit_log_entry_create(self, entry: discord.AuditLogEntry):
        guild = entry.guild
        config = self.bot.config
        if guild.id not in config.get("federated_guild_ids", []):
            return
        if entry.action not in (discord.AuditLogAction.ban, discord.AuditLogAction.unban):
            return

        target = entry.target
        if target is None:
            return
        is_ban = entry.action == discord.AuditLogAction.ban
        event_ms = round(entry.created_at.timestamp() * 1000)
        if is_ban:
            async with data_manager.ban_action_lock(target.id):
                await data_manager.db_resolve_pending_unban(target.id, guild.id, newer_ban_ms=event_ms)
        reason = entry.reason or ""
        if not is_ban and "[Local Action]" in reason:
            return
        authored_by_bot = entry.user_id == self.bot.user.id
        # The screening button explicitly requests federation through its audit reason.
        if authored_by_bot and (is_ban or not reason.startswith("[Federated Action]")):
            return
        if not is_ban:
            unban_target = await data_manager.db_unban_target(target.id)
            if unban_target is None or event_ms <= unban_target.activated_at_ms:
                return
        observed_member = None
        if authored_by_bot:
            moderator = self.bot.user
        else:
            observed_member = moderator = guild.get_member(entry.user_id)
            if moderator is None and entry.user_id is not None:
                try:
                    moderator = await guild.fetch_member(entry.user_id)
                except discord.NotFound:
                    return
                except DISCORD_REQUEST_ERRORS:
                    logger.exception("Could not verify audit actor %s in %s", entry.user_id, guild.id)
                    return
                observed_member = guild.get_member(entry.user_id)

        def permission_error():
            config = self.bot.config
            if guild.id not in config.get("federated_guild_ids", []):
                return "The originating server is no longer federated."
            if authored_by_bot:
                return None
            member = guild.get_member(entry.user_id)
            if member is None and observed_member is None:
                member = moderator
            roles = config.get("moderator_roles_per_guild", {}).get(str(guild.id), [])
            if member is None or member.bot or not any(role.id in roles for role in member.roles):
                return "The audit actor does not have a current moderator role."
            return None

        if permission_error() is not None:
            return
        if not is_ban:
            try:
                await process_federated_unban(
                    self.bot, guild, target, moderator, reason or "No reason provided.",
                    audit_ms=event_ms, permission_error=permission_error,
                )
            except data_manager.UnbanDenied:
                pass
            return
        async with data_manager.ban_action_lock(target.id):
            if permission_error() is not None or await data_manager.db_acknowledge_native_ban(
                target.id, event_ms, can_commit=lambda: permission_error() is None,
            ):
                return
        if isinstance(target, discord.Object):
            try:
                target = await self.bot.fetch_user(target.id)
            except discord.NotFound:
                return
            except DISCORD_REQUEST_ERRORS:
                logger.exception("Could not resolve audit target %s in %s", target.id, guild.id)
                return
        if permission_error() is not None:
            return
        reason = reason or self.bot.config.get("manual_ban_default_reason", "Scam link")
        detail = {"name": "Ban Reason", "value": f"```{reason[:1000]}```"}
        await process_federated_ban(self.bot, guild, target, moderator, reason, detail)


async def setup(bot):
    await bot.add_cog(EventListeners(bot))
