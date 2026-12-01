# /antiscam/ui/views.py

import discord
import re
import asyncio
from typing import TYPE_CHECKING
from datetime import datetime, timezone
from config import logger
import data_manager
from utils.federation_handler import process_federated_ban, process_federated_unban
from utils.command_helpers import MISSING_KEYWORDS, edit_regex_by_id, keyword_rules, prepare_regex_edit, regex_patterns
from utils.checks import check_moderator, federated_ban_block_reason, moderator_denial
from utils.helpers import DISCORD_REQUEST_ERRORS, get_delete_days_for_guild, truncate_audit_reason
from utils.text_filters import test_text_against_regex

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- MODALS ---
class RegexModal(discord.ui.Modal):
    async def on_error(self, interaction: discord.Interaction, error: Exception):
        logger.error("Regex test failed", exc_info=error)
        send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
        await send("An unexpected error occurred. Please check the logs.", ephemeral=True)


class RegexTestModal(RegexModal, title="Regex Test"):
    def __init__(self, compiled_regex: re.Pattern):
        super().__init__()
        self.regex = compiled_regex

    sample_text = discord.ui.TextInput(
        label="Sample Text", style=discord.TextStyle.paragraph,
        placeholder="Paste the raw, multi-line sample text here...",
        required=True, max_length=1000,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        sample = self.sample_text.value
        match = self.regex.search(sample)
        embed = discord.Embed(
            title="✅ Regex Test: Match Found" if match else "❌ Regex Test: No Match",
            color=discord.Color.green() if match else discord.Color.orange(),
        )
        if match:
            embed.add_field(name="Matched Text", value=f"`{match[0]}`", inline=False)
        embed.add_field(name="Pattern", value=f"`{self.regex.pattern[:1022]}`", inline=False)
        embed.add_field(name="Original Sample Text", value=f"```{sample}```", inline=False)
        await interaction.followup.send(embed=embed, ephemeral=True)


class TestCurrentRegexModal(RegexModal, title="Test Against Current Regex"):
    sample_text = discord.ui.TextInput(
        label="Sample Text to Test", style=discord.TextStyle.paragraph,
        placeholder="Paste the raw, multi-line sample text here...",
        required=True, max_length=2000,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        keywords = await data_manager.load_keywords()
        if keywords is None:
            await interaction.followup.send(MISSING_KEYWORDS, ephemeral=True)
            return
        patterns = list(dict.fromkeys(
            pattern for guild_id in (interaction.guild.id, None)
            for pattern in regex_patterns(keyword_rules(keywords, guild_id))
        ))
        if not patterns:
            await interaction.followup.send("There are no regex patterns configured for this server or globally.", ephemeral=True)
            return
        sample = self.sample_text.value
        hits = test_text_against_regex(sample, patterns)
        embed = discord.Embed(
            title="✅ Regex Test: Match Found" if hits else "❌ Regex Test: No Match",
            description=f"**Original Sample Text**\n```{sample}```",
            color=discord.Color.green() if hits else discord.Color.orange(),
        )
        if hits:
            embed.add_field(name="Matched Patterns",
                            value=truncate_audit_reason("\n".join(f"- `{pattern}`" for pattern in hits), 1024),
                            inline=False)
        await interaction.followup.send(embed=embed, ephemeral=True)


class ModerationAlertView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await check_moderator(interaction)

    @staticmethod
    async def target_id(interaction: discord.Interaction) -> int | None:
        embeds = interaction.message.embeds
        if embeds and (footer := embeds[0].footer.text) and footer.startswith("User ID: "):
            if user_id := data_manager.parse_user_id(footer.removeprefix("User ID: ")):
                return user_id
        await interaction.followup.send("❌ Could not find a valid user ID in this alert.", ephemeral=True)
        return None


def set_alert_status(embed, status):
    for index, field in enumerate(embed.fields):
        if field.name == "Status":
            embed.set_field_at(index, name="Status", value=status, inline=True)
            break


class ScreeningView(ModerationAlertView):
    def __init__(self, state: str = "initial"):
        super().__init__()
        self.ban_button.disabled = self.kick_button.disabled = self.ignore_button.disabled = state != "initial"
        self.unban_button.disabled = state != "banned"

    def cancel_pending_ai_action(self, interaction: discord.Interaction):
        if task := interaction.client.pending_ai_actions.pop(interaction.message.id, None):
            task.cancel()

    @classmethod
    def with_status(cls, embed, status, color, state="initial"):
        embed.color = color
        set_alert_status(embed, status)
        return cls(state)

    async def update_embed(self, interaction: discord.Interaction, status: str, color: discord.Color, state: str = "initial"):
        embed = interaction.message.embeds[0]
        view = self.with_status(embed, status, color, state)
        await interaction.followup.edit_message(message_id=interaction.message.id, embed=embed, view=view)

    @discord.ui.button(label="Ban", style=discord.ButtonStyle.red, custom_id="screening_ban")
    async def ban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        bot = interaction.client
        try:
            user = bot.get_user(target_id) or await bot.fetch_user(target_id)
        except discord.NotFound:
            await interaction.followup.send("❌ User ID is invalid or the user account was deleted.", ephemeral=True)
            return
        except discord.HTTPException:
            logger.exception("Could not resolve screening target %s", target_id)
            await interaction.followup.send("❌ Could not fetch the user from Discord.", ephemeral=True)
            return

        fields = {field.name: field.value for field in interaction.message.embeds[0].fields}
        reason = fields.get("Original Ban Reason")
        if reason:
            reason = reason.strip('`')
        else:
            partner = next((name.removeprefix("Banned In: ") for name in fields if name.startswith("Banned In: ")), None)
            trigger = fields.get("🚩 Trigger") or fields.get("Trigger")
            if partner:
                reason = f"User already banned in {partner}."
            elif trigger:
                reason = f"Flagged by screening. Trigger: {trigger.strip('`')}."
            else:
                reason = "Flagged by screening."
        audit = truncate_audit_reason(f"[Federated Action] {reason} | AlertID:{interaction.message.id}")
        try:
            result = await process_federated_ban(
                bot, interaction.guild, user, interaction.user, audit,
                {"name": "Ban Reason", "value": reason}, is_proactive_command=True,
            )
            await self.update_embed(
                interaction, result.summary(), discord.Color.red() if result.complete else discord.Color.orange(),
                "banned" if result.banned_in(interaction.guild.id) else "initial",
            )
        except Exception as error:
            logger.exception("Failed to ban screening target %s", target_id)
            await interaction.followup.send(f"❌ Error banning: {error}", ephemeral=True)

    @discord.ui.button(label="Kick", style=discord.ButtonStyle.primary, custom_id="screening_kick")
    async def kick_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        member = interaction.guild.get_member(target_id)
        if member is None:
            await self.update_embed(interaction, "❌ Kick Failed (User left)", discord.Color.greyple())
            await interaction.followup.send("❌ Cannot kick a user who is not in the server.", ephemeral=True)
            return
        try:
            await member.kick(reason="Kicked by Moderator via screening alert.")
            await self.update_embed(interaction, "👢 Kicked", discord.Color.blue(), "kicked")
        except DISCORD_REQUEST_ERRORS as error:
            logger.exception("Failed to kick screening target %s", target_id)
            await interaction.followup.send(f"❌ An error occurred while kicking: {error}", ephemeral=True)

    @discord.ui.button(label="Unban", style=discord.ButtonStyle.grey, custom_id="screening_unban", disabled=True)
    async def unban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        try:
            await interaction.guild.unban(
                discord.Object(id=target_id), reason="[Federated Action] Unbanned by Moderator via screening alert."
            )
            await self.update_embed(interaction, "🟡 Unbanned", discord.Color.gold())
        except DISCORD_REQUEST_ERRORS as error:
            logger.exception("Failed to unban screening target %s", target_id)
            await interaction.followup.send(f"❌ Error unbanning: {error}", ephemeral=True)

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.grey, custom_id="screening_ignore")
    async def ignore_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        if member := interaction.guild.get_member(target_id):
            try:
                await member.timeout(None, reason="Flag marked as safe by Moderator.")
            except DISCORD_REQUEST_ERRORS:
                logger.exception("Could not clear timeout for %s", target_id)
        try:
            await interaction.message.delete()
        except DISCORD_REQUEST_ERRORS:
            logger.exception("Could not delete screening alert %s", interaction.message.id)
            await interaction.followup.send("❌ An error occurred during cleanup.", ephemeral=True)
        else:
            await interaction.followup.send("✅ Alert dismissed.", ephemeral=True)


class FederatedAlertView(ModerationAlertView):
    @discord.ui.button(label="Unban Locally", style=discord.ButtonStyle.secondary, custom_id="fed_alert_unban")
    async def unban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        guild = interaction.guild
        embed = interaction.message.embeds[0]
        already_clear = False
        try:
            async with data_manager.ban_action_lock(target_id):
                if not await check_moderator(interaction, followup=True):
                    return
                await data_manager.record_onboarding_unban(guild.id, target_id)
                try:
                    await guild.unban(
                        discord.Object(id=target_id), reason="[Local Action] Federated ban reversed by local Moderator."
                    )
                except discord.NotFound as error:
                    if error.code != 10026:
                        raise
                    already_clear = True
                await data_manager.db_resolve_pending_unban(target_id, guild.id)
        except DISCORD_REQUEST_ERRORS as error:
            logger.exception("Failed to reverse federated ban for %s in %s", target_id, guild.id)
            await interaction.followup.send(f"❌ An unexpected error occurred while unbanning: {error}", ephemeral=True)
            return
        if already_clear:
            await interaction.followup.send("This user is not currently banned in this server.", ephemeral=True)
            if "UPDATE:" not in (embed.description or ""):
                embed.description = (
                    f"{embed.description or ''}\n\n**UPDATE:** Action attempted by {interaction.user.mention}, "
                    "but user was already unbanned."
                )
        else:
            embed.color = discord.Color.green()
            embed.description += f"\n\n**UPDATE:** User was unbanned from this server by {interaction.user.mention}."
        view = FederatedAlertView()
        view.unban_button.disabled = True
        await interaction.edit_original_response(embed=embed, view=view)


class FederatedUnbanAlertView(ModerationAlertView):
    @discord.ui.button(label="Re-Ban Locally", style=discord.ButtonStyle.danger, custom_id="fed_alert_reban")
    async def reban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        guild = interaction.guild
        delete_seconds = get_delete_days_for_guild(interaction.client, guild) * 86400
        try:
            async with data_manager.ban_action_lock(target_id):
                if not await check_moderator(interaction, followup=True):
                    return
                await guild.ban(
                    discord.Object(id=target_id), reason="[Local Action] Federated unban reversed by local Moderator.",
                    delete_message_seconds=delete_seconds,
                )
                await data_manager.db_resolve_pending_unban(target_id, guild.id)
            embed = interaction.message.embeds[0]
            embed.color = discord.Color.orange()
            embed.description += f"\n\n**UPDATE:** User was re-banned in this server by {interaction.user.mention}."
            view = FederatedUnbanAlertView()
            view.reban_button.disabled = True
            await interaction.message.edit(embed=embed, view=view)
        except DISCORD_REQUEST_ERRORS as error:
            logger.exception("Failed to reverse federated unban for %s in %s", target_id, guild.id)
            await interaction.followup.send(f"❌ Error re-banning: {error}", ephemeral=True)


class ConfirmationView(discord.ui.View):
    denied_message = "You cannot interact with this confirmation."
    cancel_message = "Operation cancelled."
    cancel_clears_embed = False

    def __init__(self, author: discord.User, timeout: float = 60):
        super().__init__(timeout=timeout)
        self.author = author
        cancel = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.secondary)
        cancel.callback = self.cancel
        self.add_item(cancel)

    async def cancel(self, interaction: discord.Interaction):
        self.disable_buttons()
        options = {"embed": None} if self.cancel_clears_embed else {}
        await interaction.response.edit_message(content=self.cancel_message, view=self, **options)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message(self.denied_message, ephemeral=True)
            return False
        # Another click can already be queued when the view stops.
        if self.is_finished():
            await interaction.response.send_message("This confirmation is already closed.", ephemeral=True)
            return False
        return True

    def disable_buttons(self):
        self.stop()
        for item in self.children:
            item.disabled = True


class ConfirmGlobalBanView(ConfirmationView):
    cancel_message = "Global ban cancelled."
    cancel_clears_embed = True

    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_ban: discord.User, reason: str):
        super().__init__(author)
        self.bot = bot
        self.user_to_ban = user_to_ban
        self.reason = reason

    @discord.ui.button(label="Confirm Global Ban", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_moderator(interaction):
            return
        self.disable_buttons()
        await interaction.response.edit_message(content="✅ **Confirmation received. Propagating global ban...**", embed=None, view=self)

        try:
            detailed_reason_field = {"name": "Ban Reason", "value": f"```{self.reason}```"}

            result = await process_federated_ban(
                self.bot,
                origin_guild=interaction.guild,
                user_to_ban=self.user_to_ban,
                moderator=interaction.user,
                reason=self.reason,
                detailed_reason_field=detailed_reason_field,
                is_proactive_command=True
            )
            
            await interaction.followup.send(f"**Global ban for {self.user_to_ban.name}:**\n{result.summary()}", ephemeral=True)
            logger.info(f"Moderator {interaction.user.name} initiated a proactive global ban for {self.user_to_ban.name} from {interaction.guild.name}.")

        except Exception as e:
            await interaction.followup.send("❌ **Error:** An unexpected error occurred during propagation. Please check the logs.", ephemeral=True)
            logger.error(f"Error during proactive global ban propagation: {e}", exc_info=True)

async def _ban_locally(bot, guild, user, reason) -> bool:
    try:
        await guild.fetch_ban(user)
    except discord.NotFound:
        delete_seconds = get_delete_days_for_guild(bot, guild) * 86400
        await guild.ban(user, reason=truncate_audit_reason(reason), delete_message_seconds=delete_seconds)
        return True
    return False


class AlreadyBannedView(ConfirmationView):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_ban: discord.User, reason: str):
        super().__init__(author)
        self.bot = bot
        self.user_to_ban = user_to_ban
        self.reason = reason

    @discord.ui.button(label="Ban Locally Anyway", style=discord.ButtonStyle.danger)
    async def ban_locally(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_moderator(interaction):
            return
        self.disable_buttons()
        await interaction.response.edit_message(content="Applying local ban...", view=self)

        if blocked := await federated_ban_block_reason(self.bot, self.user_to_ban, interaction.user):
            await interaction.followup.send(f"❌ {blocked}", ephemeral=True)
            return
        reason = f"[Local Action] Banned by {interaction.user.name} via global-ban command. Original reason: {self.reason}"
        try:
            applied = await _ban_locally(self.bot, interaction.guild, self.user_to_ban, reason)
        except DISCORD_REQUEST_ERRORS:
            logger.exception("Local ban failed for %s in %s", self.user_to_ban.id, interaction.guild.id)
            await interaction.followup.send("❌ Could not apply the local ban. Check the logs.", ephemeral=True)
            return
        message = (f"✅ {self.user_to_ban.name} has been banned from this server." if applied
                   else "ℹ️ This user is already banned in this server.")
        await interaction.followup.send(message, ephemeral=True)


class ConfirmGlobalUnbanView(ConfirmationView):
    cancel_message = "Global unban cancelled."
    cancel_clears_embed = True

    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_unban: discord.User, reason: str, revision: str):
        super().__init__(author)
        self.bot = bot
        self.user_to_unban = user_to_unban
        self.reason = reason
        self.revision = revision

    @discord.ui.button(label="Confirm Global Unban", style=discord.ButtonStyle.success)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_moderator(interaction):
            return
        guild = interaction.guild
        actor_id = interaction.user.id
        was_cached = guild.get_member(actor_id) is not None

        def permission_error():
            member = guild.get_member(actor_id)
            if member is None and not was_cached:
                member = interaction.user
            return moderator_denial(interaction, self.bot.config, member)

        self.disable_buttons()
        await interaction.response.edit_message(content="✅ **Confirmation received. Propagating global unban...**", embed=None, view=self)

        try:
            result = await process_federated_unban(
                self.bot, guild, self.user_to_unban, interaction.user, self.reason, is_proactive_command=True,
                expected_revision=self.revision, permission_error=permission_error,
            )
        except data_manager.UnbanDenied as error:
            await interaction.followup.send(f"❌ {error}", ephemeral=True)
            return
        except Exception:
            logger.exception("Could not start global unban for %s", self.user_to_unban.id)
            await interaction.followup.send("❌ An unexpected error occurred during propagation. Check the logs.", ephemeral=True)
            return

        if result is None:
            await interaction.followup.send("The ban or pending unban changed. Run `/global-unban` again.", ephemeral=True)
            return
        if result.failed:
            await interaction.followup.send(result.summary(), ephemeral=True)
            return
        await interaction.followup.send(f"✅ Global unban for **{self.user_to_unban.name}** processed.", ephemeral=True)
        channel_id = self.bot.config.get("federation_notice_channels", {}).get(str(guild.id))
        if channel_id and (channel := self.bot.get_channel(channel_id)):
            embed = discord.Embed(
                title="✅ Proactive Global Unban Initiated", color=discord.Color.green(),
                timestamp=datetime.now(timezone.utc),
            )
            user = self.user_to_unban
            embed.set_author(name=f"{user.name} (`{user.id}`)", icon_url=user.display_avatar.url if user.display_avatar else None)
            embed.add_field(name="Reason", value=f"```{self.reason[:1000]}```", inline=False)
            try:
                await channel.send(embed=embed)
            except discord.HTTPException:
                logger.exception("Could not send global unban notice to %s", guild.id)


class ConfirmRunView(ConfirmationView):
    def __init__(self, author: discord.User, label: str, start_message: str):
        super().__init__(author)
        self.confirm.label = f"Confirm {label}"
        self.cancel_message = f"{label} cancelled."
        self.start_message = start_message
        self.confirmed = False

    @discord.ui.button(label="Confirm", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.confirmed = True
        self.disable_buttons()
        await interaction.response.edit_message(content=self.start_message, view=self)


class ConfirmRegexEditView(ConfirmationView):
    cancel_message = "Regex edit cancelled."

    def __init__(self, author, guild_id, index, original, pattern):
        super().__init__(author)
        self.guild_id = guild_id
        self.index = index
        self.original = original
        self.pattern = pattern

    @classmethod
    async def prompt(cls, interaction, guild_id, index, pattern):
        await interaction.response.defer(ephemeral=True)
        original = await prepare_regex_edit(interaction, guild_id, index, pattern)
        if original is None:
            return
        title = "Confirm Global Regex Edit" if guild_id is None else "Confirm Regex Edit"
        embed = discord.Embed(title=title, color=discord.Color.orange())
        embed.add_field(name="ID", value=f"`{index}`", inline=True)
        embed.add_field(name="Old Pattern", value=f"`{original[:1022]}`", inline=False)
        embed.add_field(name="New Pattern", value=f"`{pattern[:1022]}`", inline=False)
        view = cls(interaction.user, guild_id, index, original, pattern)
        await interaction.followup.send(embed=embed, view=view, ephemeral=True)

    @discord.ui.button(label="Confirm Edit", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.disable_buttons()
        await interaction.response.edit_message(content="✅ Updating regex...", view=self)
        await edit_regex_by_id(interaction, self.guild_id, self.index, self.original, self.pattern)


class OnboardView(ConfirmationView):
    cancel_message = "Onboarding cancelled."
    cancel_clears_embed = True
    denied_message = "You did not initiate this onboarding."

    def __init__(self, bot: 'AntiScamBot', author: discord.User):
        super().__init__(author, timeout=300)
        self.bot = bot

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await check_moderator(interaction)

    @discord.ui.button(label="Begin / Resume Onboarding", style=discord.ButtonStyle.danger)
    async def begin_onboarding(self, interaction: discord.Interaction, button: discord.ui.Button):
        from utils.onboarding import run_onboarding, UNRESOLVED

        await interaction.response.defer()
        guild = interaction.guild
        if guild.id in self.bot.active_onboarding:
            await interaction.followup.send("Onboarding is already running for this server.", ephemeral=True)
            return
        self.bot.active_onboarding.add(guild.id)
        progress = None
        try:
            status = await data_manager.load_sync_status()
            if self.is_finished():
                return
            if guild.id in status["synced_guild_ids"]:
                await interaction.followup.send("This server has already completed onboarding.", ephemeral=True)
                return
            self.disable_buttons()
            await interaction.message.edit(view=self)
            # A regular message can be updated after the interaction token expires.
            progress = await interaction.channel.send("⏳ Preparing historical ban sync...")

            async def report(counts, final=False):
                unresolved = sum(counts.get(key, 0) for key in UNRESOLVED)
                title = "Onboarding Complete" if final and not unresolved else "Onboarding Progress"
                lines = [f"**{key.replace('_', ' ').title()}:** {value}" for key, value in sorted(counts.items())]
                if final and unresolved:
                    title = "Onboarding Incomplete"
                    lines.append("Run `/onboard-server` again to resume pending work and retry failures.")
                    if counts.get("review"):
                        ids = await data_manager.get_onboarding_review_ids(guild.id)
                        lines.append("Interrupted actions need review; these users were left unchanged: " + ", ".join(ids))
                        lines.append("Resolve using the existing ban/unban tools, then resume onboarding.")
                embed = discord.Embed(title=title, description="\n".join(lines) or "No historical bans to apply.",
                    color=discord.Color.green() if final and not unresolved else discord.Color.orange())
                try:
                    await progress.edit(content=None, embed=embed)
                except discord.HTTPException:
                    logger.exception("Could not update onboarding progress for %s", guild.id)

            counts = await run_onboarding(self.bot, guild, report)
            await report(counts, final=True)
        except Exception:
            logger.exception("Onboarding paused for %s", guild.id)
            message = "❌ Onboarding paused. Progress is saved. Check permissions (including View Audit Log), then run `/onboard-server` to resume."
            if progress:
                try:
                    await progress.edit(content=message, embed=None)
                except discord.HTTPException:
                    logger.exception("Could not post onboarding failure for %s", guild.id)
            else:
                await interaction.followup.send(message, ephemeral=True)
        finally:
            self.bot.active_onboarding.discard(guild.id)


class PaginatorView(discord.ui.View):
    def __init__(self, author: discord.User, total_pages: int = 1):
        super().__init__(timeout=300.0)
        self.author = author
        self.current_page = 0
        self.total_pages = max(1, total_pages)
        self._page_lock = asyncio.Lock()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You are not the one who initiated this command.", ephemeral=True)
            return False
        return True

    def finish_embed(self, embed):
        embed.set_footer(text=f"Page {self.current_page + 1} of {self.total_pages}")
        self.prev_button.disabled = self.current_page == 0
        self.next_button.disabled = self.current_page >= self.total_pages - 1
        return embed

    async def show_page(self, interaction, step):
        await interaction.response.defer()
        async with self._page_lock:
            self.current_page = min(max(0, self.current_page + step), self.total_pages - 1)
            embed = await self.create_embed()
            await interaction.edit_original_response(embed=embed, view=self, allowed_mentions=discord.AllowedMentions.none())

    @discord.ui.button(label="◄ Previous", style=discord.ButtonStyle.secondary)
    async def prev_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.show_page(interaction, -1)

    @discord.ui.button(label="Next ►", style=discord.ButtonStyle.secondary)
    async def next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.show_page(interaction, 1)


def _embed_text_pages(text):
    pages = []
    start = 0
    while start < len(text):
        end = min(len(text), start + 3800)
        if end < len(text) and (newline := text.rfind("\n", start, end)) != -1:
            end = newline + 1
        pages.append(text[start:end])
        start = end
    return pages


def _lookup_record(user_id, data, *, snippet=False):
    fields = [
        ("Username", data.get("username") or "N/A", 80),
        ("User ID", f"`{user_id}`", 64),
        ("Origin", data.get("origin_guild_name") or "N/A", 80),
        ("Reason", data.get("reason") or "N/A", 450),
    ]
    lines = []
    for label, value, limit in fields:
        text = str(value)
        if snippet and len(text) > limit:
            text = text[:limit - 1] + "…"
        lines.append(f"**{label}:** {text}")
    return "\n".join(lines)


class KeywordPaginatorView(PaginatorView):
    def __init__(self, author, title, text):
        self.title = title[:256]
        self.pages = _embed_text_pages(text) or ["No keywords configured."]
        super().__init__(author, len(self.pages))

    async def create_embed(self):
        return self.finish_embed(discord.Embed(title=self.title, description=self.pages[self.current_page], color=discord.Color.blue()))


class LookupPaginatorView(PaginatorView):
    def __init__(self, author: discord.User, query: str):
        super().__init__(author)
        self.query = query
        self.results = []
        self.items_per_page = 5

    async def create_embed(self):
        exact_id = data_manager.parse_user_id(self.query) is not None
        self.results, total = await data_manager.db_search_bans(
            self.query, limit=self.items_per_page, offset=0 if exact_id else self.current_page * self.items_per_page)
        if exact_id and self.results:
            user_id, data = self.results[0]
            pages = _embed_text_pages(_lookup_record(user_id, data))
            self.total_pages = len(pages)
            self.current_page = min(self.current_page, self.total_pages - 1)
            description = pages[self.current_page]
        else:
            self.total_pages = max(1, (total + self.items_per_page - 1) // self.items_per_page)
            self.current_page = min(self.current_page, self.total_pages - 1)
            entries = [_lookup_record(user_id, data, snippet=True) for user_id, data in self.results]
            description = (f"Found **{total}** matching record(s). "
                           "Use `/lookup <User ID>` for the full record.\n\n" + "\n--------------------\n".join(entries))
        embed = discord.Embed(title=f'Ban List Search Results for "{self.query}"'[:256],
                              description=description, color=discord.Color.blue())
        return self.finish_embed(embed)


class AnnouncementModal(discord.ui.Modal, title="New System Announcement"):
    def __init__(self, bot: 'AntiScamBot'):
        super().__init__(timeout=None)
        self.bot = bot

    announcement_text = discord.ui.TextInput(
        label="Announcement Message",
        style=discord.TextStyle.paragraph,
        placeholder="Type your announcement here. This will be sent to all federated servers.",
        required=True,
        max_length=1500
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)

        announcement_embed = discord.Embed(
            title="📢 System Announcement",
            description=self.announcement_text.value,
            color=discord.Color.blue(),
            timestamp=datetime.now(timezone.utc)
        )
        announcement_embed.set_footer(text=f"A message from the {self.bot.user.name} maintainer.")

        success_guilds = []
        failed_guilds = []
        config = self.bot.config
        for guild_id in dict.fromkeys(config.get("federated_guild_ids", [])):
            guild = self.bot.get_guild(guild_id)
            if not guild:
                failed_guilds.append(f"`{guild_id}` (Not Found)")
                continue

            channel_ids = {
                channel_id for key in ("action_alert_channels", "federation_notice_channels")
                if (channel_id := config.get(key, {}).get(str(guild_id)))
            }

            if not channel_ids:
                failed_guilds.append(f"{guild.name} (No channels configured)")
                continue

            sent = 0
            for channel_id in channel_ids:
                channel = guild.get_channel(channel_id)
                if not channel:
                    logger.warning(f"Announcement: Could not find channel {channel_id} in {guild.name}.")
                    continue
                
                try:
                    await channel.send(embed=announcement_embed)
                    sent += 1
                except Exception:
                    logger.exception("Announcement could not be sent to channel %s in %s", channel_id, guild.id)
            
            if sent == len(channel_ids):
                success_guilds.append(guild.name)
            else:
                failed_guilds.append(f"{guild.name} ({sent}/{len(channel_ids)} sent)")

        report_embed = discord.Embed(
            title="Announcement Broadcast Report",
            color=discord.Color.green() if not failed_guilds else discord.Color.orange()
        )
        if success_guilds:
            report_embed.add_field(name="✅ Successfully Sent To",
                                   value=truncate_audit_reason("\n".join(success_guilds), 1024), inline=False)
        if failed_guilds:
            report_embed.add_field(name="❌ Failed or Partially Failed For",
                                   value=truncate_audit_reason("\n".join(failed_guilds), 1024), inline=False)
        
        await interaction.followup.send(embed=report_embed, ephemeral=True)

class ConfirmMassBanView(ConfirmationView):
    cancel_message = "Mass ban cancelled."
    cancel_clears_embed = True

    def __init__(self, bot: 'AntiScamBot', author: discord.User, target_ids: list[int], reason: str):
        super().__init__(author, timeout=120)
        self.bot = bot
        self.target_ids = target_ids
        self.reason = reason

    @discord.ui.button(label="Confirm Mass Ban", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.disable_buttons()
        await interaction.response.edit_message(content=f"⏳ **Processing {len(self.target_ids)} bans...**", view=self, embed=None)

        guild = interaction.guild
        completed = caught_up = already_banned = 0
        failed = []
        detail = {"name": "Mass Ban Reason", "value": f"```{self.reason[:1000]}```"}
        for user_id in self.target_ids:
            try:
                try:
                    target = await self.bot.fetch_user(user_id)
                except discord.NotFound:
                    target = discord.Object(id=user_id)
                    target.name = f"ID: {user_id}"
                record = await data_manager.db_get_ban(user_id)
                if record:
                    if blocked := await federated_ban_block_reason(self.bot, target, self.author):
                        failed.append(f"{user_id}: {blocked}")
                        continue
                    reason = f"[Local Action] Mass Ban Catch-up. Federated reason: {record.get('reason') or 'N/A'}"
                    if await _ban_locally(self.bot, guild, target, reason):
                        caught_up += 1
                    else:
                        already_banned += 1
                    continue
                result = await process_federated_ban(
                    self.bot, guild, target, self.author, self.reason, detail, is_proactive_command=True,
                )
            except discord.HTTPException as error:
                logger.exception("Mass ban failed for %s", user_id)
                failed.append(f"{user_id} (Discord error {error.code})")
                continue
            except Exception:
                logger.exception("Mass ban failed for %s", user_id)
                failed.append(str(user_id))
                continue
            if result.complete:
                completed += 1
            else:
                failed.append(f"{user_id}: {result.summary()}")

        embed = discord.Embed(title="🛡️ Mass Ban Complete", color=discord.Color.dark_red(), timestamp=datetime.now(timezone.utc))
        embed.add_field(name="Global Bans Completed", value=f"**{completed}**", inline=True)
        if caught_up:
            embed.add_field(name="Local Catch-up Bans", value=f"**{caught_up}**", inline=True)
        embed.add_field(name="Already Banned", value=f"**{already_banned}**", inline=True)
        embed.add_field(name="Failed", value=f"**{len(failed)}**", inline=True)
        embed.add_field(name="Reason", value=f"```{self.reason[:1000]}```", inline=False)
        if failed:
            details = truncate_audit_reason(", ".join(failed), 1000)
            embed.add_field(name="Failed IDs", value=f"```\n{details}\n```", inline=False)

        await interaction.followup.send(embed=embed, ephemeral=True)
        channel_id = self.bot.config.get("federation_notice_channels", {}).get(str(guild.id))
        if channel_id and (channel := self.bot.get_channel(channel_id)):
            await channel.send(embed=embed)


class ConfirmMassKickView(ConfirmationView):
    cancel_message = "Mass kick cancelled."
    cancel_clears_embed = True

    def __init__(self, bot: 'AntiScamBot', author: discord.User, target_ids: list[int], reason: str):
        super().__init__(author, timeout=120)
        self.bot = bot
        self.target_ids = target_ids
        self.reason = reason

    @discord.ui.button(label="Confirm Mass Kick", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.disable_buttons()
        await interaction.response.edit_message(content=f"⏳ **Processing {len(self.target_ids)} kicks...**", view=self, embed=None)

        guild = interaction.guild
        kicked = absent = 0
        failed = []
        reason = truncate_audit_reason(f"[Mass Kick] By {self.author.name}: {self.reason}")
        for user_id in self.target_ids:
            try:
                await guild.kick(discord.Object(id=user_id), reason=reason)
            except discord.NotFound:
                absent += 1
            except discord.Forbidden:
                failed.append(f"{user_id} (Missing Permissions)")
            except DISCORD_REQUEST_ERRORS:
                logger.exception("Could not kick %s in %s", user_id, guild.id)
                failed.append(str(user_id))
            else:
                kicked += 1

        embed = discord.Embed(title="👢 Mass Kick Complete", color=discord.Color.orange(), timestamp=datetime.now(timezone.utc))
        embed.add_field(name="Successfully Kicked", value=f"**{kicked}**", inline=True)
        embed.add_field(name="Not In Server", value=f"**{absent}**", inline=True)
        embed.add_field(name="Failed", value=f"**{len(failed)}**", inline=True)
        embed.add_field(name="Reason", value=f"```{self.reason[:1000]}```", inline=False)
        if failed:
            details = truncate_audit_reason("\n".join(failed), 1000)
            embed.add_field(name="Failed Details", value=f"```\n{details}\n```", inline=False)

        await interaction.followup.send(embed=embed, ephemeral=True)
        channel_id = self.bot.config.get("action_alert_channels", {}).get(str(guild.id))
        if channel_id and (channel := guild.get_channel(channel_id)):
            await channel.send(embed=embed)
