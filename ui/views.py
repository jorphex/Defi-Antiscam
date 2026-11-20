# /antiscam/ui/views.py

import discord
import re
import asyncio
from typing import Optional, TYPE_CHECKING
from datetime import datetime, timezone
from config import logger
import data_manager
from utils.federation_handler import process_federated_ban, process_federated_unban
from utils.command_helpers import edit_regex_by_id
from utils.checks import check_moderator
from utils.helpers import get_delete_days_for_guild, truncate_audit_reason
from screening_handler import test_text_against_regex

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- MODALS ---
class RegexTestModal(discord.ui.Modal, title="Regex Test"):
    def __init__(self, pattern: str, compiled_regex: re.Pattern):
        super().__init__()
        self.pattern = pattern
        self.compiled_regex = compiled_regex

    sample_text = discord.ui.TextInput(
        label="Sample Text", style=discord.TextStyle.paragraph,
        placeholder="Paste the raw, multi-line sample text here...",
        required=True, max_length=1000,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        text_to_test = self.sample_text.value

        # Match against the original text, which mirrors production regex screening.
        match = self.compiled_regex.search(text_to_test)
        
        if match:
            embed = discord.Embed(title="✅ Regex Test: Match Found", color=discord.Color.green())
            embed.add_field(name="Matched Text", value=f"`{match.group(0)}`", inline=False)
        else:
            embed = discord.Embed(title="❌ Regex Test: No Match", color=discord.Color.orange())
        
        embed.add_field(name="Pattern", value=f"`{self.pattern}`", inline=False)
        # Show the original text so the user sees what they pasted
        embed.add_field(name="Original Sample Text", value=f"```{text_to_test}```", inline=False)
        # Regex screening does not normalize text; the original text is the source of truth.

        await interaction.followup.send(embed=embed, ephemeral=True)

    async def on_error(self, interaction: discord.Interaction, error: Exception) -> None:
        logger.error(f"Error in RegexTestModal: {error}", exc_info=True)
        if not interaction.response.is_done():
            await interaction.response.send_message("An unexpected error occurred. Please check the logs.", ephemeral=True)
        else:
            await interaction.followup.send("An unexpected error occurred. Please check the logs.", ephemeral=True)

class TestCurrentRegexModal(discord.ui.Modal, title="Test Against Current Regex"):
    def __init__(self):
        super().__init__()

    sample_text = discord.ui.TextInput(
        label="Sample Text to Test",
        style=discord.TextStyle.paragraph, # This creates the multi-line text box
        placeholder="Paste the raw, multi-line sample text here...",
        required=True,
        max_length=2000,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        
        text_to_test = self.sample_text.value
        
        keywords_data = await data_manager.load_keywords()
        guild_id_str = str(interaction.guild.id)

        # Gather all applicable regex patterns (local and global)
        local_patterns = keywords_data.get("per_server_keywords", {}).get(guild_id_str, {}).get("bio_and_message_keywords", {}).get("regex_patterns", [])
        global_patterns = keywords_data.get("global_keywords", {}).get("bio_and_message_keywords", {}).get("regex_patterns", [])
        all_patterns = list(set(local_patterns + global_patterns))

        if not all_patterns:
            await interaction.followup.send("There are no regex patterns configured for this server or globally.", ephemeral=True)
            return

        # Use the helper function, but pass the NORMALIZED text
        matched_patterns = test_text_against_regex(text_to_test, all_patterns)

        if matched_patterns:
            embed = discord.Embed(title="✅ Regex Test: Match Found", color=discord.Color.green())
            matched_list = "\n".join([f"- `{p}`" for p in matched_patterns])
            embed.add_field(name="Matched Patterns", value=matched_list, inline=False)
        else:
            embed = discord.Embed(title="❌ Regex Test: No Match", color=discord.Color.orange())
            embed.add_field(name="Result", value="The provided text did not match any of the current local or global regex patterns.", inline=False)

        # Show the original text
        embed.add_field(name="Original Sample Text", value=f"```{text_to_test}```", inline=False)
        # Regex screening does not normalize text; the original text is the source of truth.
            
        await interaction.followup.send(embed=embed, ephemeral=True)

    async def on_error(self, interaction: discord.Interaction, error: Exception) -> None:
        logger.error(f"Error in TestCurrentRegexModal: {error}", exc_info=True)
        # Check if response has been sent, as on_submit might have failed after deferring
        if not interaction.response.is_done():
            await interaction.response.send_message("An unexpected error occurred. Please check the logs.", ephemeral=True)
        else:
            await interaction.followup.send("An unexpected error occurred. Please check the logs.", ephemeral=True)

# --- VIEWS ---
class ModerationAlertView(discord.ui.View):
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await check_moderator(interaction)

    @staticmethod
    async def target_id(interaction: discord.Interaction) -> Optional[int]:
        # Never cache a target on the shared view registered after reconnect/restart.
        try:
            footer = interaction.message.embeds[0].footer.text
            match = re.fullmatch(r"User ID: (\d+)", footer or "")
            if match:
                return int(match.group(1))
        except (IndexError, AttributeError, TypeError, ValueError):
            pass
        await interaction.followup.send("❌ Could not find a valid user ID in this alert.", ephemeral=True)
        return None


class ScreeningView(ModerationAlertView):
    def __init__(self, flagged_member_id: Optional[int] = None):
        super().__init__(timeout=None)
        self.flagged_member_id = flagged_member_id

    async def cancel_pending_ai_action(self, interaction: discord.Interaction):
        bot: 'AntiScamBot' = interaction.client
        if interaction.message.id in bot.pending_ai_actions:
            try:
                bot.pending_ai_actions[interaction.message.id].cancel()
                del bot.pending_ai_actions[interaction.message.id]
                logger.info(f"Moderator {interaction.user.name} cancelled pending AI task for alert {interaction.message.id}.")
            except Exception as e:
                logger.error(f"Error cancelling pending AI task: {e}")

    def update_buttons_for_state(self, state: str):
        """Updates button disabled status based on the user's state.
        States: 'initial', 'banned', 'kicked'
        """
        if state == 'initial':
            # User is in the server (likely timed out), awaiting action
            self.ban_button.disabled = False
            self.kick_button.disabled = False
            self.ignore_button.disabled = False
            self.unban_button.disabled = True
        elif state == 'banned':
            # User has been banned from the server
            self.ban_button.disabled = True
            self.kick_button.disabled = True # Can't kick a banned user
            self.ignore_button.disabled = True
            self.unban_button.disabled = False
        elif state == 'kicked':
            # User has been kicked, a final action for this alert
            self.ban_button.disabled = True
            self.kick_button.disabled = True
            self.ignore_button.disabled = True
            self.unban_button.disabled = True

    async def get_user_and_member(self, interaction: discord.Interaction) -> tuple[Optional[discord.User], Optional[discord.Member]]:
        """
        Fetches the User object and, if possible, the Member object.
        The User object is almost always available, while the Member is only if they are in the server.
        """
        bot: 'AntiScamBot' = interaction.client
        target_id = await self.target_id(interaction)
        if target_id is None:
            return None, None

        user = bot.get_user(target_id)
        if not user:
            try:
                user = await bot.fetch_user(target_id)
            except discord.NotFound:
                await interaction.followup.send("❌ User ID is invalid or the user account was deleted.", ephemeral=True)
                return None, None
        
        member = interaction.guild.get_member(target_id)
        
        return user, member
                
    async def update_embed(self, interaction: discord.Interaction, status: str, color: discord.Color, state: str = "initial"):
        view = ScreeningView()
        view.update_buttons_for_state(state)
        embed = interaction.message.embeds[0]
        embed.color = color
        for i, field in enumerate(embed.fields):
            if field.name == "Status":
                embed.set_field_at(i, name="Status", value=status, inline=True)
                break
        await interaction.followup.edit_message(message_id=interaction.message.id, embed=embed, view=view)

    @discord.ui.button(label="Ban", style=discord.ButtonStyle.red, custom_id="screening_ban")
    async def ban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        bot: 'AntiScamBot' = interaction.client
        await self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        result = await self.get_user_and_member(interaction)
        if result == (None, None):
            return
        user, member = result

        try:
            original_embed = interaction.message.embeds[0]
            descriptive_reason = "Reason not parsed from alert." # Fallback

            original_reason = next((field.value.strip('`') for field in original_embed.fields
                                    if field.name == "Original Ban Reason"), None)
            if original_reason:
                descriptive_reason = original_reason
            elif "User Banned Elsewhere" in original_embed.title:
                for field in original_embed.fields:
                    if "Banned In" in field.name:
                        descriptive_reason = f"User already banned in {field.name.split(': ')[1]}."
                        break
            elif "Flagged User" in original_embed.title:
                for field in original_embed.fields:
                    if "Trigger" in field.name:
                        descriptive_reason = f"Flagged by keyword screening. Trigger: {field.value.strip('`')}."
                        break
            elif "Flagged Message" in original_embed.title:
                for field in original_embed.fields:
                    if "Trigger" in field.name:
                        descriptive_reason = f"Flagged for a message. Trigger: {field.value.strip('`')}."
                        break
            
            reason_text = truncate_audit_reason(
                f"[Federated Action] {descriptive_reason} | AlertID:{interaction.message.id}"
            )
            
            result = await process_federated_ban(
                bot, interaction.guild, user, interaction.user, reason_text,
                {"name": "Ban Reason", "value": descriptive_reason}, is_proactive_command=True,
            )
            state = "banned" if result.banned_in(interaction.guild.id) else "initial"
            await self.update_embed(interaction, result.summary(),
                discord.Color.red() if result.complete else discord.Color.orange(), state)
        except Exception as e:
            logger.error(f"Failed to ban user {self.flagged_member_id}: {e}", exc_info=True)
            await interaction.followup.send(f"❌ Error banning: {e}", ephemeral=True)

    @discord.ui.button(label="Kick", style=discord.ButtonStyle.primary, custom_id="screening_kick")
    async def kick_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        result = await self.get_user_and_member(interaction)
        if result == (None, None):
            return
        _, member = result
        
        if not member:
            await self.update_embed(interaction, "❌ Kick Failed (User left)", discord.Color.greyple())
            await interaction.followup.send("❌ Cannot kick a user who is not in the server.", ephemeral=True)
            return

        try:
            reason_text = "Kicked by Moderator via screening alert."
            await member.kick(reason=reason_text)
            await self.update_embed(interaction, "👢 Kicked", discord.Color.blue(), 'kicked')
        except Exception as e:
            logger.error(f"Failed to kick member {self.flagged_member_id}: {e}", exc_info=True)
            await interaction.followup.send(f"❌ An error occurred while kicking: {e}", ephemeral=True)

    @discord.ui.button(label="Unban", style=discord.ButtonStyle.grey, custom_id="screening_unban", disabled=True)
    async def unban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()

        # <<< THE FIX: Call the helper function to get/recover the user ID first. >>>
        result = await self.get_user_and_member(interaction)
        if result == (None, None):
            # get_user_and_member already sends an error message if it fails.
            return
        
        # Now we can safely use the user object from the result.
        user_to_unban, _ = result 

        try:
            reason_text = "[Federated Action] Unbanned by Moderator via screening alert."
            await interaction.guild.unban(user_to_unban, reason=reason_text)
            
            # We need to pass the interaction to update_embed
            await self.update_embed(interaction, "🟡 Unbanned", discord.Color.gold())

        except Exception as e:
            # Use the recovered ID for logging if the initial one was None
            user_id_for_log = self.flagged_member_id or (user_to_unban.id if user_to_unban else "Unknown")
            logger.error(f"Failed to unban member {user_id_for_log}: {e}", exc_info=True)
            await interaction.followup.send(f"❌ Error unbanning: {e}", ephemeral=True)

    @discord.ui.button(label="Ignore", style=discord.ButtonStyle.grey, custom_id="screening_ignore")
    async def ignore_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cancel_pending_ai_action(interaction)
        await interaction.response.defer()
        result = await self.get_user_and_member(interaction)
        if result == (None, None):
            return
        _, member = result
        
        if member:
            try:
                await member.timeout(None, reason="Flag marked as safe by Moderator.")
                logger.info(f"Removed timeout for {member.name} after ignore.")
            except Exception as e:
                logger.warning(f"Could not remove timeout for {member.name} on ignore: {e}")
        
        try:
            await interaction.message.delete()
            await interaction.followup.send("✅ Alert dismissed.", ephemeral=True)
        except Exception as e:
            logger.error(f"Failed to delete screening message: {e}", exc_info=True)
            if not interaction.response.is_done():
                 await interaction.followup.send("❌ An error occurred during cleanup.", ephemeral=True)

class FederatedAlertView(ModerationAlertView):
    def __init__(self, banned_user_id: Optional[int] = None):
        super().__init__(timeout=None)
        self.banned_user_id = banned_user_id

    @discord.ui.button(label="Unban Locally", style=discord.ButtonStyle.secondary, custom_id="fed_alert_unban")
    async def unban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        user_to_unban = discord.Object(id=target_id)
        await data_manager.record_onboarding_unban(interaction.guild.id, target_id)
        try:
            await interaction.guild.fetch_ban(user_to_unban)
        except discord.NotFound:
            view = FederatedAlertView(target_id)
            view.unban_button.disabled = True
            await interaction.followup.send("This user is not currently banned in this server.", ephemeral=True)
            try:
                embed = interaction.message.embeds[0]
                if "UPDATE:" not in embed.description:
                    embed.description += f"\n\n**UPDATE:** Action attempted by {interaction.user.mention}, but user was already unbanned."
                await interaction.edit_original_response(embed=embed, view=view)
            except Exception:
                pass
            return
            
        try:
            reason_text = "[Local Action] Federated ban reversed by local Moderator."
            await interaction.guild.unban(user_to_unban, reason=reason_text)
            
            embed = interaction.message.embeds[0]
            embed.color = discord.Color.green()
            embed.description += f"\n\n**UPDATE:** User was unbanned from this server by {interaction.user.mention}."
            view = FederatedAlertView(target_id)
            view.unban_button.disabled = True
            
            await interaction.edit_original_response(embed=embed, view=view)
            
            logger.info(f"Federated ban for {target_id} was reversed in {interaction.guild.name} by {interaction.user.name}.")
        except Exception as e:
            logger.error(f"Failed to reverse federated ban for {target_id}: {e}", exc_info=True)
            await interaction.followup.send(f"❌ An unexpected error occurred while unbanning: {e}", ephemeral=True)

class FederatedUnbanAlertView(ModerationAlertView):
    def __init__(self, unbanned_user_id: Optional[int] = None):
        super().__init__(timeout=None)
        self.unbanned_user_id = unbanned_user_id

    @discord.ui.button(label="Re-Ban Locally", style=discord.ButtonStyle.danger, custom_id="fed_alert_reban")
    async def reban_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        bot: 'AntiScamBot' = interaction.client

        target_id = await self.target_id(interaction)
        if target_id is None:
            return
        user_to_reban = discord.Object(id=target_id)
        try:
            reason_text = "[Local Action] Federated unban reversed by local Moderator."
            delete_days = get_delete_days_for_guild(bot, interaction.guild)
            await interaction.guild.ban(user_to_reban, reason=reason_text, delete_message_seconds=delete_days * 86400)
            
            embed = interaction.message.embeds[0]
            embed.color = discord.Color.orange()
            embed.description += f"\n\n**UPDATE:** User was re-banned in this server by {interaction.user.mention}."
            view = FederatedUnbanAlertView(target_id)
            view.reban_button.disabled = True
            await interaction.message.edit(embed=embed, view=view)
            logger.info(f"Federated unban for {target_id} was reversed in {interaction.guild.name} by {interaction.user.name}.")
        except Exception as e:
            logger.error(f"Failed to reverse federated unban for {target_id}: {e}", exc_info=True)
            await interaction.followup.send(f"❌ Error re-banning: {e}", ephemeral=True)

class ConfirmGlobalBanView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_ban: discord.User, reason: str):
        super().__init__(timeout=60.0)
        self.bot = bot
        self.author = author
        self.user_to_ban = user_to_ban
        self.reason = reason

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Confirm Global Ban", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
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

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Global ban cancelled.", embed=None, view=self)

class AlreadyBannedView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_ban: discord.User, reason: str):
        super().__init__(timeout=60.0)
        self.bot = bot
        self.author = author
        self.user_to_ban = user_to_ban
        self.reason = reason

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Ban Locally Anyway", style=discord.ButtonStyle.danger)
    async def ban_locally(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Applying local ban...", view=self)

        try:
            # Check if the user is already banned in this specific server
            await interaction.guild.fetch_ban(self.user_to_ban)
            await interaction.followup.send("ℹ️ **Action Not Needed:** This user is already banned in this server.", ephemeral=True)
        except discord.NotFound:
            # User is not banned locally, so proceed with the ban
            try:
                local_reason = f"[Local Action] Banned by {interaction.user.name} via global-ban command. Original reason: {self.reason}"
                delete_seconds = get_delete_days_for_guild(self.bot, interaction.guild) * 86400
                await interaction.guild.ban(self.user_to_ban, reason=local_reason[:512], delete_message_seconds=delete_seconds)
                await interaction.followup.send(f"✅ **Success!** {self.user_to_ban.name} has been banned from this server.", ephemeral=True)
                logger.info(f"Moderator {interaction.user.name} applied a local-only ban to {self.user_to_ban.name} in {interaction.guild.name}.")
            except Exception as e:
                await interaction.followup.send("❌ **Error:** An unexpected error occurred while applying the local ban. Please check the logs.", ephemeral=True)
                logger.error(f"Error during local-only ban for already-federated user: {e}", exc_info=True)
        except Exception as e:
            await interaction.followup.send("❌ **Error:** An unexpected error occurred while checking the local ban status. Please check the logs.", ephemeral=True)
            logger.error(f"Error checking local ban status for already-federated user: {e}", exc_info=True)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Operation cancelled.", view=self)

class ConfirmGlobalUnbanView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, user_to_unban: discord.User, reason: str):
        super().__init__(timeout=60.0)
        self.bot = bot
        self.author = author
        self.user_to_unban = user_to_unban
        self.reason = reason

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Confirm Global Unban", style=discord.ButtonStyle.success)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="✅ **Confirmation received. Propagating global unban...**", embed=None, view=self)

        try:
            config = self.bot.config
            origin_mod_channel_id = config.get("federation_notice_channels", {}).get(str(interaction.guild.id))
            if origin_mod_channel_id and (origin_mod_channel := self.bot.get_channel(origin_mod_channel_id)):
                confirm_embed = discord.Embed(
                    title="✅ Proactive Global Unban Initiated",
                    description="Unban was initiated from this server and has been broadcast to all federated servers.",
                    color=discord.Color.green(),
                    timestamp=datetime.now(timezone.utc)
                )
                if hasattr(self.user_to_unban, 'display_avatar') and self.user_to_unban.display_avatar:
                    confirm_embed.set_author(name=f"{self.user_to_unban.name} (`{self.user_to_unban.id}`)", icon_url=self.user_to_unban.display_avatar.url)
                else:
                    confirm_embed.set_author(name=f"{self.user_to_unban.name} (`{self.user_to_unban.id}`)")
                confirm_embed.add_field(name="Reason", value=f"```{self.reason}```", inline=False)
                await origin_mod_channel.send(embed=confirm_embed)

            await process_federated_unban(
                self.bot,
                origin_guild=interaction.guild,
                user_to_unban=self.user_to_unban,
                moderator=interaction.user,
                reason=self.reason,
                is_proactive_command=True
            )
            await interaction.followup.send(f"✅ **Success!** The global unban for **{self.user_to_unban.name}** has been initiated.", ephemeral=True)
            logger.info(f"Moderator {interaction.user.name} initiated a global unban for {self.user_to_unban.name} from {interaction.guild.name}.")
        except Exception as e:
            await interaction.followup.send("❌ **Error:** An unexpected error occurred during propagation. Please check the logs.", ephemeral=True)
            logger.error(f"Error during global unban propagation: {e}", exc_info=True)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Global unban cancelled.", embed=None, view=self)
        
class ConfirmScanView(discord.ui.View):
    def __init__(self, author: discord.User):
        super().__init__(timeout=60.0)
        self.author = author
        self.value = None

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True
    @discord.ui.button(label="Confirm Scan", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.value = True
        self.stop()
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="✅ **Confirmation received. Starting scan...** See below for progress updates.", view=self)
    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.value = False
        self.stop()
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Scan cancelled.", view=self)

class ConfirmRegexEditView(discord.ui.View):
    def __init__(self, author: discord.User, index: int, new_pattern: str, is_global: bool):
        super().__init__(timeout=60.0)
        self.author = author
        self.index = index
        self.new_pattern = new_pattern
        self.is_global = is_global

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Confirm Edit", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="✅ **Confirmation received. Updating regex...**", view=self)
        await edit_regex_by_id(interaction, self.index, self.new_pattern, is_global=self.is_global)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Regex edit cancelled.", view=self)

class OnboardView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User):
        super().__init__(timeout=300.0)
        self.bot = bot
        self.author = author

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You did not initiate this onboarding.", ephemeral=True)
            return False
        return await check_moderator(interaction)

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
            if guild.id in status["synced_guild_ids"]:
                await interaction.followup.send("This server has already completed onboarding.", ephemeral=True)
                return
            for item in self.children:
                item.disabled = True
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

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Onboarding cancelled.", view=self, embed=None)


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
    while text:
        end = min(len(text), 3800)
        if end < len(text):
            end = text.rfind("\n", 0, end) + 1 or end
        pages.append(text[:end])
        text = text[end:]
    return pages


def _lookup_record(user_id, data, *, snippet=False):
    fields = [("Username", data.get("username") or "N/A", 80),
              ("User ID", str(user_id), 64),
              ("Origin", data.get("origin_guild_name") or "N/A", 80),
              ("Reason", data.get("reason") or "N/A", 450)]
    lines = []
    for label, value, limit in fields:
        value = str(value)
        if snippet and len(value) > limit:
            value = value[:limit - 1] + "…"
        if label == "User ID":
            value = f"`{value}`"
        lines.append(f"**{label}:** {value}")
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
        exact_id = self.query.isdigit()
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

        # 1. Prepare the embed that will be sent to everyone
        announcement_embed = discord.Embed(
            title="📢 System Announcement",
            description=self.announcement_text.value,
            color=discord.Color.blue(),
            timestamp=datetime.now(timezone.utc)
        )
        announcement_embed.set_footer(text=f"A message from the {self.bot.user.name} maintainer.")

        # 2. Iterate and send
        success_guilds = []
        failed_guilds = []
        
        federated_guild_ids = self.bot.config.get("federated_guild_ids", [])
        for guild_id in federated_guild_ids:
            guild = self.bot.get_guild(guild_id)
            if not guild:
                failed_guilds.append(f"`{guild_id}` (Not Found)")
                continue

            # Get a unique set of channel IDs to avoid double-sending
            channel_ids = set()
            alert_channel_id = self.bot.config.get("action_alert_channels", {}).get(str(guild.id))
            notice_channel_id = self.bot.config.get("federation_notice_channels", {}).get(str(guild.id))
            if alert_channel_id:
                channel_ids.add(alert_channel_id)
            if notice_channel_id:
                channel_ids.add(notice_channel_id)

            if not channel_ids:
                failed_guilds.append(f"{guild.name} (No channels configured)")
                continue

            sent_successfully = False
            for channel_id in channel_ids:
                channel = guild.get_channel(channel_id)
                if not channel:
                    logger.warning(f"Announcement: Could not find channel {channel_id} in {guild.name}.")
                    continue
                
                try:
                    await channel.send(embed=announcement_embed)
                    sent_successfully = True
                except discord.Forbidden:
                    logger.error(f"Announcement: Missing permissions to send to #{channel.name} in {guild.name}.")
                except Exception as e:
                    logger.error(f"Announcement: Failed to send to #{channel.name} in {guild.name}: {e}")
            
            if sent_successfully:
                success_guilds.append(guild.name)
            else:
                failed_guilds.append(f"{guild.name} (All sends failed)")

        # 3. Send the final report back to the owner
        report_embed = discord.Embed(
            title="Announcement Broadcast Report",
            color=discord.Color.green() if not failed_guilds else discord.Color.orange()
        )
        if success_guilds:
            report_embed.add_field(name="✅ Successfully Sent To", value="\n".join(success_guilds), inline=False)
        if failed_guilds:
            report_embed.add_field(name="❌ Failed or Partially Failed For", value="\n".join(failed_guilds), inline=False)
        
        await interaction.followup.send(embed=report_embed, ephemeral=True)

class ConfirmMassBanView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, target_ids: list[int], reason: str):
        super().__init__(timeout=120.0)
        self.bot = bot
        self.author = author
        self.target_ids = target_ids
        self.reason = reason

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Confirm Mass Ban", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Local imports
        from utils.federation_handler import process_federated_ban
        
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content=f"⏳ **Processing {len(self.target_ids)} bans...**", view=self, embed=None)

        success_count = 0
        local_catchup_count = 0 
        already_banned_count = 0
        fail_count = 0
        failed_ids = []

        detailed_reason_field = {"name": "Mass Ban Reason", "value": f"```{self.reason}```"}

        for uid in self.target_ids:
            try:
                # Create user object wrapper
                user_to_ban = discord.Object(id=uid)
                try:
                    real_user = await self.bot.fetch_user(uid)
                    user_to_ban = real_user
                except discord.NotFound:
                    user_to_ban.name = f"ID: {uid}"

                # Check 1: Is user on the Master List?
                existing_ban = await data_manager.db_get_ban(uid)

                if existing_ban:
                    # Check 2: Are they banned LOCALLY?
                    try:
                        await interaction.guild.fetch_ban(user_to_ban)
                        # Result: On List AND Banned Locally. Truly skip.
                        already_banned_count += 1
                        continue
                    except discord.NotFound:
                        # Result: On List, but NOT Banned Locally.
                        # Action: Apply Local Ban (Catch-up) with Rate Limit Retry.
                                                
                        # --- START RETRY LOOP ---
                        for attempt in range(3):
                            try:
                                local_reason = f"[Local Action] Mass Ban Catch-up. Federated reason: {existing_ban.get('reason', 'N/A')}"
                                delete_seconds = get_delete_days_for_guild(self.bot, interaction.guild) * 86400
                                await interaction.guild.ban(user_to_ban, reason=local_reason[:512], delete_message_seconds=delete_seconds)
                                
                                local_catchup_count += 1
                                break # Success! Exit retry loop.
                                
                            except discord.HTTPException as e:
                                # Error Code 30035: Max number of bans for non-guild members exceeded
                                if e.code == 30035:
                                    if attempt < 2:
                                        logger.warning(f"Hit Non-Member Ban Limit for {uid}. Cooling down for 30s...")
                                        await asyncio.sleep(30)
                                        continue
                                    else:
                                        logger.error(f"Mass Ban Local Catch-up failed for {uid} after retries: {e}")
                                        fail_count += 1
                                        failed_ids.append(f"{uid} (Rate Limited)")
                                        break
                                else:
                                    logger.error(f"Mass Ban Local Catch-up failed for {uid}: {e}")
                                    fail_count += 1
                                    failed_ids.append(f"{uid} (Error {e.code})")
                                    break
                            except Exception as e:
                                logger.error(f"Mass Ban Local Catch-up failed for {uid}: {e}")
                                fail_count += 1
                                failed_ids.append(f"{uid} (Error)")
                                break
                        # --- END RETRY LOOP ---
                        
                        # Whether success or fail, we are done with this user (since they are already federated)
                        continue

                # If we get here, the user is NOT on the master list. Proceed with full Global Ban.
                result = await process_federated_ban(
                    bot=self.bot,
                    origin_guild=interaction.guild,
                    user_to_ban=user_to_ban,
                    moderator=self.author,
                    reason=self.reason,
                    detailed_reason_field=detailed_reason_field,
                    is_proactive_command=True 
                )
                if result.complete:
                    success_count += 1
                else:
                    fail_count += 1
                    failed_ids.append(f"{uid}: {result.summary()}")
                
                if (success_count + local_catchup_count) % 10 == 0:
                    await asyncio.sleep(1)

            except Exception as e:
                logger.error(f"Mass Ban failed for ID {uid}: {e}")
                fail_count += 1
                failed_ids.append(str(uid))

        # 4. Generate Final Report
        report_embed = discord.Embed(
            title="🛡️ Mass Ban Complete",
            color=discord.Color.dark_red(),
            timestamp=datetime.now(timezone.utc)
        )
        report_embed.add_field(name="Global Bans Completed", value=f"**{success_count}**", inline=True)
        
        if local_catchup_count > 0:
            report_embed.add_field(name="Local Catch-up Bans", value=f"**{local_catchup_count}**", inline=True)
        
        report_embed.add_field(name="Already Banned", value=f"**{already_banned_count}**", inline=True)
        report_embed.add_field(name="Failed", value=f"**{fail_count}**", inline=True)
        report_embed.add_field(name="Reason", value=f"```{self.reason}```", inline=False)

        if failed_ids:
            failed_str = ", ".join(failed_ids)
            if len(failed_str) > 1000:
                failed_str = failed_str[:1000] + "... (truncated)"
            report_embed.add_field(name="Failed IDs", value=f"```\n{failed_str}\n```", inline=False)

        await interaction.followup.send(embed=report_embed, ephemeral=True)
        
        log_channel_id = self.bot.config.get("federation_notice_channels", {}).get(str(interaction.guild.id))
        if log_channel_id and (log_channel := self.bot.get_channel(log_channel_id)):
            await log_channel.send(embed=report_embed)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Mass ban cancelled.", embed=None, view=self)

class ConfirmMassKickView(discord.ui.View):
    def __init__(self, bot: 'AntiScamBot', author: discord.User, target_ids: list[int], reason: str):
        super().__init__(timeout=120.0)
        self.bot = bot
        self.author = author
        self.target_ids = target_ids
        self.reason = reason

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author.id:
            await interaction.response.send_message("You cannot interact with this confirmation.", ephemeral=True)
            return False
        return True

    @discord.ui.button(label="Confirm Mass Kick", style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content=f"⏳ **Processing {len(self.target_ids)} kicks...**", view=self, embed=None)

        guild = interaction.guild
        success_count = 0
        fail_count = 0
        not_found_count = 0
        failed_ids = []

        kick_reason = f"[Mass Kick] By {self.author.name}: {self.reason}"

        for i, uid in enumerate(self.target_ids):
            # Attempt to fetch member from the guild
            member = guild.get_member(uid)
            if not member:
                try:
                    member = await guild.fetch_member(uid)
                except discord.NotFound:
                    not_found_count += 1
                    continue
                except discord.HTTPException:
                    fail_count += 1
                    failed_ids.append(f"{uid} (Fetch Error)")
                    continue

            try:
                await member.kick(reason=kick_reason)
                success_count += 1
            except discord.Forbidden:
                fail_count += 1
                failed_ids.append(f"{uid} (Missing Permissions)")
            except Exception as e:
                fail_count += 1
                failed_ids.append(str(uid))
                logger.error(f"Failed to kick {uid} in {guild.name}: {e}")

            # Rate limit protection
            if i % 10 == 0:
                await asyncio.sleep(1)

        # Report Generation
        report_embed = discord.Embed(
            title="👢 Mass Kick Complete",
            color=discord.Color.orange(),
            timestamp=datetime.now(timezone.utc)
        )
        report_embed.add_field(name="Successfully Kicked", value=f"**{success_count}**", inline=True)
        report_embed.add_field(name="Not In Server", value=f"**{not_found_count}**", inline=True)
        report_embed.add_field(name="Failed", value=f"**{fail_count}**", inline=True)
        report_embed.add_field(name="Reason", value=f"```{self.reason}```", inline=False)

        if failed_ids:
            failed_str = "\n".join(failed_ids)
            if len(failed_str) > 1000:
                failed_str = failed_str[:1000] + "... (truncated)"
            report_embed.add_field(name="Failed Details", value=f"```\n{failed_str}\n```", inline=False)

        await interaction.followup.send(embed=report_embed, ephemeral=True)

        # Send summary to local log channel
        log_channel_id = self.bot.config.get("action_alert_channels", {}).get(str(guild.id))
        if log_channel_id and (log_channel := guild.get_channel(log_channel_id)):
            await log_channel.send(embed=report_embed)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        for item in self.children:
            item.disabled = True
        await interaction.response.edit_message(content="Mass kick cancelled.", embed=None, view=self)
