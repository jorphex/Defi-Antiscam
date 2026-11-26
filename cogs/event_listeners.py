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
from utils.helpers import DISCORD_REQUEST_ERRORS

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
        keywords = await data_manager.load_keywords()
        if keywords:
            self.bot.suspicious_identity_tags = keywords.get("global_keywords", {}).get("suspicious_identity_tags", [])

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
        if not screening_handler.should_screen_member(self.bot, member):
            return
        keywords = await data_manager.load_keywords()
        if not keywords or (result := await screening_handler.screen_member(self.bot, member, keywords)) is None:
            return
        try:
            member = await member.guild.fetch_member(member.id)
        except discord.NotFound:
            return
        except DISCORD_REQUEST_ERRORS:
            logger.exception("Could not verify membership for flagged join %s in %s", member.id, member.guild.id)
            return
        if screening_handler.should_screen_member(self.bot, member):
            await self._enforce(member, result)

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
        if guild.id in self.bot.config.get("federated_guild_ids", []):
            await data_manager.record_onboarding_unban(guild.id, user.id)

    @commands.Cog.listener()
    async def on_audit_log_entry_create(self, entry: discord.AuditLogEntry):
        guild = entry.guild
        config = self.bot.config
        if guild.id not in config.get("federated_guild_ids", []):
            return
        if entry.action not in (discord.AuditLogAction.ban, discord.AuditLogAction.unban):
            return

        is_ban = entry.action == discord.AuditLogAction.ban
        reason = entry.reason or ""
        if not is_ban and "[Local Action]" in reason:
            return
        if entry.user_id == self.bot.user.id:
            # The screening button explicitly requests federation through its audit reason.
            if is_ban or not reason.startswith("[Federated Action]"):
                return
            moderator = self.bot.user
        else:
            moderator = guild.get_member(entry.user_id)
            if moderator is None and entry.user_id is not None:
                try:
                    moderator = await guild.fetch_member(entry.user_id)
                except discord.NotFound:
                    return
                except DISCORD_REQUEST_ERRORS:
                    logger.exception("Could not verify audit actor %s in %s", entry.user_id, guild.id)
                    return
            roles = config.get("moderator_roles_per_guild", {}).get(str(guild.id), [])
            if moderator is None or moderator.bot or not any(role.id in roles for role in moderator.roles):
                return

        target = entry.target
        if target is None:
            return
        if not is_ban:
            await process_federated_unban(self.bot, guild, target, moderator, reason or "No reason provided.")
            return
        if await data_manager.db_get_ban(target.id):
            return
        if isinstance(target, discord.Object):
            try:
                target = await self.bot.fetch_user(target.id)
            except discord.NotFound:
                return
            except DISCORD_REQUEST_ERRORS:
                logger.exception("Could not resolve audit target %s in %s", target.id, guild.id)
                return
        reason = reason or config.get("manual_ban_default_reason", "Scam link")
        detail = {"name": "Ban Reason", "value": f"```{reason[:1000]}```"}
        await process_federated_ban(self.bot, guild, target, moderator, reason, detail)


async def setup(bot):
    await bot.add_cog(EventListeners(bot))
