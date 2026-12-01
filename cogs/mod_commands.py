# /antiscam/cogs/mod_commands.py

import asyncio

import discord
from discord import app_commands
from discord.ext import commands
from datetime import datetime, timezone
import re
from typing import TYPE_CHECKING

import data_manager
import screening_handler
from ui.views import ConfirmRunView, RegexTestModal, OnboardView, ConfirmGlobalBanView, AlreadyBannedView, ConfirmGlobalUnbanView, LookupPaginatorView, KeywordPaginatorView, TestCurrentRegexModal, ConfirmMassBanView, ConfirmMassKickView, ConfirmRegexEditView
from utils.checks import current_moderator_member, federated_ban_block_reason, has_mod_role, moderator_denial
from utils.command_helpers import (
    MISSING_KEYWORDS, add_regex_to_list, change_keyword, format_keyword_list, remove_regex_from_list_by_id,
)
from utils.helpers import DISCORD_REQUEST_ERRORS
from config import logger

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- MODERATOR SLASH COMMANDS ---
class ModCommands(commands.Cog):
    def __init__(self, bot: 'AntiScamBot'):
        self.bot = bot

    async def _unban_whitelisted_user_everywhere(self, user_id, moderator, guild_ids: list[int]) -> list[str]:
        unbanned = []
        pending = await data_manager.db_pending_unban_guild_ids(user_id)
        user = discord.Object(id=user_id)
        reason = f"[Whitelist] Unbanned by {moderator.name} after whitelist add."
        for guild_id in guild_ids:
            guild = self.bot.get_guild(guild_id)
            if guild is None:
                continue
            try:
                await guild.unban(user, reason=reason)
            except discord.NotFound as error:
                if error.code != 10026:
                    continue
            except DISCORD_REQUEST_ERRORS:
                logger.exception("Could not unban whitelisted user %s in %s", user_id, guild_id)
                continue
            else:
                unbanned.append(guild.name)
            if guild_id in pending:
                await data_manager.db_resolve_pending_unban(user_id, guild_id)
        return unbanned

    async def _confirm_mass_action(self, interaction, ids, reason, view_type, title, description, color):
        excluded = {interaction.user.id, self.bot.user.id}
        target_ids = {}
        invalid = []
        for token in ids.replace(",", " ").split():
            user_id = data_manager.parse_user_id(token)
            if user_id is None:
                invalid.append(token)
            elif user_id not in excluded:
                target_ids[user_id] = None
        if not target_ids:
            await interaction.response.send_message("❌ No valid User IDs found in input.", ephemeral=True)
            return
        targets = list(target_ids)
        embed = discord.Embed(title=title, description=description.format(count=len(targets)), color=color)
        embed.add_field(name="Reason", value=f"```{reason[:1000]}```", inline=False)
        preview = "\n".join(map(str, targets[:10]))
        if len(targets) > 10:
            preview += f"\n…and {len(targets) - 10} more."
        embed.add_field(name="Targets Preview", value=f"```\n{preview}\n```", inline=False)
        if invalid:
            embed.add_field(name="⚠️ Ignored (Invalid)", value=f"`{', '.join(invalid[:5])[:1000]}`", inline=False)
        view = view_type(self.bot, interaction.user, targets, reason)
        await interaction.response.send_message(embed=embed, view=view, ephemeral=True)

    @app_commands.command(name="stats", description="Displays local and federated ban statistics.")
    @has_mod_role()
    async def stats(self, interaction: discord.Interaction):
        await interaction.response.defer()
        stats = await data_manager.load_fed_stats()
        guild_id_str = str(interaction.guild.id)
        current_month_key = datetime.now(timezone.utc).strftime("%Y-%m")
        guild_stats = stats.get(guild_id_str, {})
        bans_initiated_monthly = guild_stats.get("monthly_initiated", {}).get(current_month_key, 0)
        bans_initiated_lifetime = guild_stats.get("bans_initiated_lifetime", 0)
        bans_received_monthly = guild_stats.get("monthly_received", {}).get(current_month_key, 0)
        bans_received_lifetime = guild_stats.get("bans_received_lifetime", 0)
        total_federated_actions_lifetime = stats.get("global", {}).get("total_federated_actions_lifetime", 0)
        embed = discord.Embed(
            title="🛡️ Ban Statistics",
            color=discord.Color.blue(),
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_author(name=interaction.guild.name, icon_url=interaction.guild.icon.url if interaction.guild.icon else None)
        embed.add_field(name="Bans Initiated from This Server", value=f"**`{bans_initiated_monthly}`** (This Month)\n**`{bans_initiated_lifetime}`** (All Time)", inline=False)
        embed.add_field(name="Bans Received in This Server", value=f"**`{bans_received_monthly}`** (This Month)\n**`{bans_received_lifetime}`** (All Time)", inline=False)
        embed.add_field(name="Total Federated Bans (All Time)", value=f"**`{total_federated_actions_lifetime}`**\n*Total federated bans across all servers.*", inline=False)
        await interaction.followup.send(embed=embed)
        
    @app_commands.command(name="list-keywords", description="Lists all active screening keywords for this server.")
    @has_mod_role()
    async def list_keywords(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)

        keywords_data = await data_manager.load_keywords()
        if keywords_data is None:
            await interaction.followup.send(MISSING_KEYWORDS, ephemeral=True)
            return
        guild_id_str = str(interaction.guild.id)

        local_rules = keywords_data.get("per_server_keywords", {}).get(guild_id_str, {})
        local_output = format_keyword_list(local_rules, "🔑 Local Keywords for this Server")

        global_rules = keywords_data.get("global_keywords", {})
        global_output = format_keyword_list(global_rules, "🌍 Global Keywords (Applied to all Servers)")

        view = KeywordPaginatorView(interaction.user, f"Screening Keywords for {interaction.guild.name}", local_output + global_output)
        await interaction.followup.send(embed=await view.create_embed(), view=view,
                                        allowed_mentions=discord.AllowedMentions.none())

    @app_commands.command(name="add-name-keyword-substring", description="Aggressive name keyword (catches variations: 'admin' in 'daoadmin' 'admin123').")
    @has_mod_role()
    @discord.app_commands.describe(keyword="Example: 'admin' will match 'listadaoadmin' or 'admin123'.")
    async def add_username_keyword_substring(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "username_keywords", "substring", add=True)

    @app_commands.command(name="add-name-keyword-smart", description="Precise name keyword (avoids false positives: 'mod' in 'mod123' not 'modern').")
    @has_mod_role()
    @discord.app_commands.describe(keyword="Example: 'mod' will match 'mod123' but IGNORE 'modern'.")
    async def add_username_keyword_smart(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "username_keywords", "smart", add=True)

    @app_commands.command(name="add-bio-msg-keyword", description="Keyword for screening user bios and messages.")
    @has_mod_role()
    @discord.app_commands.describe(keyword="The keyword or phrase to add (e.g., 'dm me for help').")
    async def add_bio_keyword(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "bio_and_message_keywords", "simple_keywords", add=True)

    @app_commands.command(name="test-new-regex", description="Tests a new regex pattern against sample text using a pop-up form.")
    @has_mod_role()
    @app_commands.describe(pattern="The regex pattern to test. Remember to escape special characters (e.g., '\\.').")
    async def test_new_regex(self, interaction: discord.Interaction, pattern: str):
        try:
            compiled_regex = re.compile(pattern)
        except re.error as e:
            await interaction.response.send_message(f"❌ **Invalid Regex:** That pattern is not valid.\n`{e}`", ephemeral=True)
            return

        modal = RegexTestModal(compiled_regex)
        await interaction.response.send_modal(modal)

    @app_commands.command(name="test-current-regex", description="Tests sample text against all current regex patterns using a pop-up box.")
    @has_mod_role()
    async def test_current_regex(self, interaction: discord.Interaction):
        modal = TestCurrentRegexModal()
        await interaction.response.send_modal(modal)

    @app_commands.command(name="add-regex", description="Adds a regex pattern to this server's local list. Try /test-regex first!")
    @has_mod_role()
    @discord.app_commands.describe(pattern="The exact regex pattern. Use standard regex escaping (e.g., '\\.' for a dot, '\\s' for whitespace).")
    async def add_local_regex(self, interaction: discord.Interaction, pattern: str):
        await interaction.response.defer(ephemeral=True)
        await add_regex_to_list(interaction, pattern, is_global=False)

    @app_commands.command(name="rm-name-keyword-substring", description="Removes a SUBSTRING keyword from this server's local list.")
    @has_mod_role()
    @discord.app_commands.describe(keyword="The exact keyword to remove.")
    async def remove_username_keyword_substring(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "username_keywords", "substring", add=False)

    @app_commands.command(name="rm-name-keyword-smart", description="Removes a SMART keyword from this server's local list.")
    @has_mod_role()
    @discord.app_commands.describe(keyword="The exact keyword to remove.")
    async def remove_username_keyword_smart(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "username_keywords", "smart", add=False)

    @app_commands.command(name="rm-bio-msg-keyword", description="Removes a keyword from this server's local bio/message list.")
    @has_mod_role()
    @discord.app_commands.describe(keyword="The exact keyword or phrase to remove.")
    async def remove_bio_keyword(self, interaction: discord.Interaction, keyword: str):
        await interaction.response.defer(ephemeral=True)
        await change_keyword(interaction, keyword, "bio_and_message_keywords", "simple_keywords", add=False)

    @app_commands.command(name="rm-regex-by-id", description="Removes a regex from the local list by its ID from /list-keywords.")
    @has_mod_role()
    @discord.app_commands.describe(index="The numerical ID of the regex pattern to remove.")
    async def remove_local_regex_by_id(self, interaction: discord.Interaction, index: int):
        await interaction.response.defer(ephemeral=True)
        await remove_regex_from_list_by_id(interaction, index, is_global=False)

    @app_commands.command(name="edit-regex-by-id", description="Edits a regex in the local list by its ID from /list-keywords.")
    @has_mod_role()
    @discord.app_commands.describe(index="The numerical ID of the regex pattern to edit.", pattern="The new regex pattern.")
    async def edit_local_regex_by_id(self, interaction: discord.Interaction, index: int, pattern: str):
        await ConfirmRegexEditView.prompt(interaction, interaction.guild.id, index, pattern)

    @app_commands.command(name="scanallmembers", description="Retroactively scans all server members against the screening list.")
    @has_mod_role()
    async def scanallmembers(self, interaction: discord.Interaction):
        if interaction.guild.id in self.bot.active_scans:
            await interaction.response.send_message("❌ A scan is already in progress for this server.", ephemeral=True)
            return
        member_count = interaction.guild.member_count
        view = ConfirmRunView(interaction.user, "Scan", "✅ Starting scan. Progress will appear below.")
        await interaction.response.send_message(
            f"Scan all **{member_count}** members?", view=view, ephemeral=True,
        )
        timed_out = await view.wait()
        if view.confirmed:
            guild_id = interaction.guild.id
            if guild_id in self.bot.active_scans:
                await interaction.edit_original_response(content="A scan is already in progress for this server.", view=None)
                return
            task = asyncio.create_task(screening_handler.run_full_scan(self.bot, interaction))
            self.bot.active_scans[guild_id] = task
            task.add_done_callback(lambda _: self.bot.active_scans.pop(guild_id))
        elif timed_out:
            try:
                await interaction.edit_original_response(content="Scan timed out.", view=None)
            except discord.NotFound:
                pass

    @app_commands.command(name="stopscan", description="Stops an ongoing member scan for this server.")
    @has_mod_role()
    async def stopscan(self, interaction: discord.Interaction):
        guild_id = interaction.guild.id
        if guild_id in self.bot.active_scans:
            self.bot.active_scans[guild_id].cancel()
            logger.info(f"Moderator {interaction.user.name} stopped the scan for guild {guild_id}.")
            await interaction.response.send_message("✅ Scan cancellation requested.", ephemeral=True)
        else:
            await interaction.response.send_message("ℹ️ No scan is currently in progress.", ephemeral=True)

    @app_commands.command(name="contact-maintainer", description="Send a message to the bot maintainer for requests, feedback, or issues.")
    @has_mod_role()
    @discord.app_commands.describe(message="Your message, feedback, or request for the bot maintainer.")
    async def contact_maintainer(self, interaction: discord.Interaction, message: str):
        await interaction.response.defer(ephemeral=True)
        config = self.bot.config

        log_channel_id = config.get("log_channel_id")
        if not log_channel_id:
            await interaction.followup.send("❌ The bot's log channel is not configured. Please contact the owner directly.", ephemeral=True)
            return

        log_channel = self.bot.get_channel(log_channel_id)
        if not log_channel:
            try:
                log_channel = await self.bot.fetch_channel(log_channel_id)
            except (discord.NotFound, discord.Forbidden):
                await interaction.followup.send("❌ Could not find or access the bot's log channel. Please contact the owner directly.", ephemeral=True)
                logger.error(f"Could not fetch log channel {log_channel_id} for contact-admin command.")
                return

        bot_owner_id = config.get("bot_owner_id")
        if not bot_owner_id:
            await interaction.followup.send("❌ The bot owner's ID is not configured. Cannot send notification.", ephemeral=True)
            return

        embed = discord.Embed(
            title="📬 Contact Request",
            description="A new message has been sent by a moderator.",
            color=discord.Color.gold(),
            timestamp=datetime.now(timezone.utc)
        )
        embed.add_field(name="📝 Message", value=f"```{message[:1000]}```", inline=False)
        embed.add_field(name="👤 Sender", value=f"{interaction.user.name} (`{interaction.user.id}`)", inline=True)
        embed.add_field(name="🌐 Server", value=interaction.guild.name, inline=True)
        embed.set_footer(text="This is a direct request from a federated moderator.")

        try:
            await log_channel.send(content=f"<@{bot_owner_id}>", embed=embed)
            await interaction.followup.send("✅ Your message has been successfully sent to the bot maintainer.", ephemeral=True)
            logger.info(f"Moderator {interaction.user.name} from {interaction.guild.name} sent an admin contact request.")
        except Exception as e:
            await interaction.followup.send("❌ An error occurred while trying to send your message. Please try again later.", ephemeral=True)
            logger.error(f"Failed to send contact message to log channel: {e}", exc_info=True)

    @app_commands.command(name="onboard-server", description="Onboards a new server by syncing the federated ban list.")
    @has_mod_role()
    async def onboard_server(self, interaction: discord.Interaction):
        await interaction.response.defer()

        sync_status = await data_manager.load_sync_status()
        if interaction.guild.id in sync_status["synced_guild_ids"]:
            await interaction.followup.send(
                "❌ **Action Prohibited:** This server has already been onboarded. "
                "Running this command again could incorrectly re-ban users who were locally unbanned. "
                "If a full re-sync is required, please contact the bot maintainer.",
                ephemeral=True
            )
            return

        if interaction.guild.id in self.bot.active_onboarding:
            await interaction.followup.send("Onboarding is already running for this server.", ephemeral=True)
            return
        counts = await data_manager.get_onboarding_counts(interaction.guild.id)
        ban_count = sum(counts.values()) if counts else await data_manager.db_get_ban_count()
        if ban_count == 0:
            await interaction.followup.send("The federated ban list is empty; there is nothing to sync.", ephemeral=True)
            return

        welcome_embed = discord.Embed(
            title="Onboard Server",
            description=(
                f"Apply the federation’s **{ban_count}** historical ban records. "
                "Onboarding skips existing bans and recorded local unbans. You can resume from saved progress."
            ),
            color=discord.Color.blue(),
        )
        if counts:
            welcome_embed.add_field(name="Saved Progress", value="\n".join(f"{key}: {value}" for key, value in counts.items()), inline=False)

        view = OnboardView(self.bot, interaction.user)
        await interaction.followup.send(embed=welcome_embed, view=view)

    @app_commands.command(name="mass-kick", description="Kicks multiple users from THIS SERVER by ID.")
    @app_commands.describe(
        user_ids="List of User IDs separated by spaces (e.g. 12345 67890).",
        reason="The reason for the kick."
    )
    @has_mod_role()
    async def mass_kick(self, interaction: discord.Interaction, user_ids: str, reason: str):
        await self._confirm_mass_action(
            interaction, user_ids, reason, ConfirmMassKickView, "⚠️ Confirm Mass Kick",
            "Kick **{count}** users from this server?", discord.Color.dark_gold(),
        )

    @app_commands.command(name="mass-ban", description="Bans multiple users by ID. Separate IDs with spaces.")
    @app_commands.describe(
        user_ids="List of User IDs separated by spaces (e.g. 12345 67890 112233).",
        reason="The reason for the ban."
    )
    @has_mod_role()
    async def mass_ban(self, interaction: discord.Interaction, user_ids: str, reason: str):
        await self._confirm_mass_action(
            interaction, user_ids, reason, ConfirmMassBanView, "⚠️ Confirm Mass Ban",
            "Ban **{count}** users across the federation?", discord.Color.dark_orange(),
        )

    @app_commands.command(name="global-ban", description="Proactively bans a user by ID across all federated servers.")
    @has_mod_role()
    @discord.app_commands.describe(user_id="The Discord User ID of the person to ban.", reason="The reason for the ban. This will be shown in all federated alerts.")
    async def global_ban(self, interaction: discord.Interaction, user_id: str, reason: str):
        await interaction.response.defer(ephemeral=True)
        if (target_user_id := data_manager.parse_user_id(user_id)) is None:
            await interaction.followup.send("❌ **Invalid ID:** Please provide a valid Discord User ID (numbers only).", ephemeral=True)
            return
    

        if target_user_id == interaction.user.id:
            await interaction.followup.send("❌ You cannot ban yourself.", ephemeral=True)
            return

        if target_user_id == self.bot.user.id:
            await interaction.followup.send("❌ I cannot ban myself.", ephemeral=True)
            return

        try:
            user_to_ban = await self.bot.fetch_user(target_user_id)
        except discord.NotFound:
            await interaction.followup.send(f"❌ **User Not Found:** No user exists with the ID `{target_user_id}`.", ephemeral=True)
            return
        except Exception as e:
            await interaction.followup.send(f"❌ An error occurred while fetching the user: `{e}`", ephemeral=True)
            logger.error(f"Failed to fetch user for global-ban command: {e}", exc_info=True)
            return

        blocked = await federated_ban_block_reason(self.bot, user_to_ban, interaction.user)
        if blocked:
            await interaction.followup.send(f"❌ **Action Prohibited:** {blocked}", ephemeral=True)
            return

        existing_ban = await data_manager.db_get_ban(target_user_id)
        if existing_ban:
            # existing_ban is a dictionary, so we can access keys like before
            response_text = (
                "ℹ️ **User Already on Master List**\n"
                "This user is already on the federated ban list.\n\n"
                f"**Original Ban Details:**\n"
                f"- **Origin:** {existing_ban.get('origin_guild_name', 'N/A')}\n"
                f"- **Reason:** {existing_ban.get('reason', 'N/A')}\n\n"
                "Do you want to apply the ban in this server anyway?"
            )
            view = AlreadyBannedView(self.bot, interaction.user, user_to_ban, reason)
            await interaction.followup.send(response_text, view=view, ephemeral=True)
            return
    
        confirm_embed = discord.Embed(
            title="⚠️ Confirm Global Ban",
            description="You are about to issue a federated ban for the following user. This action cannot be easily undone and will affect **all** federated servers.",
            color=discord.Color.orange()
        )
        confirm_embed.set_author(name=f"{user_to_ban.name} (`{user_to_ban.id}`)", icon_url=user_to_ban.display_avatar.url)
        confirm_embed.add_field(name="Reason", value=f"```{reason}```", inline=False)

        view = ConfirmGlobalBanView(self.bot, interaction.user, user_to_ban, reason)
        await interaction.followup.send(embed=confirm_embed, view=view, ephemeral=True)

    @app_commands.command(name="global-unban", description="Proactively unbans a user by ID across all federated servers.")
    @app_commands.describe(user_id="The Discord User ID of the person to unban.", reason="The reason for the unban.")
    @has_mod_role()
    async def global_unban(self, interaction: discord.Interaction, user_id: str, reason: str):
        await interaction.response.defer(ephemeral=True)

        if (target_user_id := data_manager.parse_user_id(user_id)) is None:
            await interaction.followup.send("❌ **Invalid ID:** Please provide a valid Discord User ID.", ephemeral=True)
            return
        

        target = await data_manager.db_unban_target(target_user_id)
        if target is None:
            await interaction.followup.send(
                f"ℹ️ No master ban or pending global unban exists for `{user_id}`.",
                ephemeral=True
            )
            return

        try:
            user_to_unban = await self.bot.fetch_user(target_user_id)
        except DISCORD_REQUEST_ERRORS:
            user_to_unban = discord.Object(id=target_user_id)
            user_to_unban.name = target.username
            user_to_unban.display_avatar = None
        except Exception as e:
            await interaction.followup.send(f"❌ An error occurred while fetching the user: `{e}`", ephemeral=True)
            logger.error(f"Failed to fetch user for global-unban command: {e}", exc_info=True)
            return

        # Another safety check
        bot_owner_id = self.bot.config.get("bot_owner_id")
        if bot_owner_id and user_to_unban.id == bot_owner_id:
            await interaction.followup.send("❌ **Action Prohibited:** The bot owner must be unbanned manually by themself in each server.", ephemeral=True)
            return

        confirm_embed = discord.Embed(
            title="⚠️ Confirm Global Unban",
            description="This clears the master ban and requests any remaining unbans in federated servers.",
            color=discord.Color.orange()
        )
        if hasattr(user_to_unban, 'display_avatar') and user_to_unban.display_avatar:
             confirm_embed.set_author(name=f"{user_to_unban.name} (`{user_to_unban.id}`)", icon_url=user_to_unban.display_avatar.url)
        else:
             confirm_embed.set_author(name=f"{user_to_unban.name} (`{user_to_unban.id}`)")
        confirm_embed.add_field(name="Reason", value=f"```{reason}```", inline=False)

        view = ConfirmGlobalUnbanView(self.bot, interaction.user, user_to_unban, reason, target.revision)
        await interaction.followup.send(embed=confirm_embed, view=view, ephemeral=True)

    async def _update_whitelist(self, interaction: discord.Interaction, user_id: int, *, enabled: bool) -> bool | None:
        member = await current_moderator_member(interaction)
        try:
            changed = await data_manager.set_whitelisted_user(
                user_id, enabled=enabled, permission_error=lambda config: (
                    moderator_denial(interaction, self.bot.config, member) or moderator_denial(interaction, config, member)
                ),
            )
        except data_manager.InvalidConfig as error:
            await interaction.followup.send(f"❌ {error}", ephemeral=True)
            return None
        self.bot.config = data_manager.load_federation_config()
        return changed

    @app_commands.command(name="whitelist-add", description="Adds a user ID to the global whitelist and removes existing federated bans.")
    @app_commands.describe(user_id="The Discord User ID to whitelist.")
    @has_mod_role()
    async def whitelist_add(self, interaction: discord.Interaction, user_id: str):
        if (target_user_id := data_manager.parse_user_id(user_id)) is None:
            await interaction.response.send_message("❌ **Invalid ID:** Please provide a valid Discord User ID.", ephemeral=True)
            return

        if target_user_id == self.bot.user.id:
            await interaction.response.send_message("❌ **Action Prohibited:** I cannot whitelist myself.", ephemeral=True)
            return

        await interaction.response.defer(ephemeral=True)
        async with data_manager.ban_action_lock(target_user_id):
            if (added := await self._update_whitelist(interaction, target_user_id, enabled=True)) is None:
                return
            guild_ids = self.bot.config.get("federated_guild_ids", [])
            removed_from_master_list = await data_manager.db_remove_ban(target_user_id)
            unbanned_guilds = await self._unban_whitelisted_user_everywhere(target_user_id, interaction.user, guild_ids)
        unban_count = len(unbanned_guilds)

        logger.info(
            f"Moderator {interaction.user.name} added {target_user_id} to the global whitelist. "
            f"Removed from master list={removed_from_master_list}, unbanned_in={unban_count} guild(s)."
        )

        whitelist_state = "added to" if added else "already on"
        details = [
            f"✅ `{target_user_id}` is now {whitelist_state} the global whitelist.",
            f"Removed from master ban list: **{removed_from_master_list}**",
            f"Federated unbans applied: **{unban_count}**",
        ]
        if unbanned_guilds:
            details.append(f"Guilds unbanned: {', '.join(unbanned_guilds)}")

        await interaction.followup.send("\n".join(details), ephemeral=True)

    @app_commands.command(name="whitelist-remove", description="Removes a user ID from the global whitelist.")
    @app_commands.describe(user_id="The Discord User ID to remove from the whitelist.")
    @has_mod_role()
    async def whitelist_remove(self, interaction: discord.Interaction, user_id: str):
        if (target_user_id := data_manager.parse_user_id(user_id)) is None:
            await interaction.response.send_message("❌ **Invalid ID:** Please provide a valid Discord User ID.", ephemeral=True)
            return

        await interaction.response.defer(ephemeral=True)
        async with data_manager.ban_action_lock(target_user_id):
            if (removed := await self._update_whitelist(interaction, target_user_id, enabled=False)) is None:
                return

        if removed:
            logger.info(f"Moderator {interaction.user.name} removed {target_user_id} from the global whitelist.")
            await interaction.followup.send(
                f"✅ `{target_user_id}` has been removed from the global whitelist. Future syncs and federated bans can affect this user again.",
                ephemeral=True,
            )
            return

        await interaction.followup.send(
            f"ℹ️ `{target_user_id}` was not on the global whitelist.",
            ephemeral=True,
        )

    @app_commands.command(name="lookup", description="Looks up a user ID or username in the federated ban list.")
    @discord.app_commands.describe(query="The User ID or username to search for.")
    @has_mod_role()
    async def lookup(self, interaction: discord.Interaction, query: str):
        await interaction.response.defer()

        query = query.strip()
        view = LookupPaginatorView(author=interaction.user, query=query)
        initial_embed = await view.create_embed()
        if not view.results:
            message = (f"No records found matching your query: `{query[:200]}`" if await data_manager.db_get_ban_count()
                       else "The federated ban list is currently empty.")
            await interaction.followup.send(message, ephemeral=True)
            return
        await interaction.followup.send(embed=initial_embed, view=view, allowed_mentions=discord.AllowedMentions.none())

async def setup(bot: 'AntiScamBot'):
    """The setup function for the cog."""
    await bot.add_cog(ModCommands(bot))
