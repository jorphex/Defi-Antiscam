# /antiscam/screening_handler.py

import asyncio
import discord
import re
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import TYPE_CHECKING

from utils.helpers import (
    DISCORD_REQUEST_ERRORS, get_timeout_minutes_for_guild, get_delete_days_for_guild, truncate_audit_reason,
)
from utils.text_filters import check_text_for_keywords
import data_manager
from config import logger
import llm_handler

if TYPE_CHECKING:
    from antiscam import AntiScamBot


# --- SCREENING ---
MAX_TRIGGER_FIELD_LENGTH = 1000
BIO_CHECK_INTERVAL = timedelta(minutes=5)


def should_screen_member(bot: 'AntiScamBot', member: discord.Member) -> bool:
    config = bot.config
    guild_id = member.guild.id
    if member.bot or member.id == config.get("bot_owner_id"):
        return False
    if guild_id not in config.get("federated_guild_ids", []):
        return False
    exempt_roles = config.get("whitelisted_roles_per_guild", {}).get(str(guild_id), [])
    return not any(role.id in exempt_roles for role in member.roles)


@dataclass
class ScreeningResult:
    embed: discord.Embed
    reason: str
    content_type: str
    content: str
    partner_ban_reason: str | None = None


def _member_names(
    member: discord.Member,
    profile: discord.abc.User | None = None,
) -> tuple[str, str | None, str | None]:
    user = profile or member
    return user.name, user.global_name, member.nick


def get_member_name_triggers(
    member: discord.Member,
    keywords_data: dict,
    profile: discord.abc.User | None = None,
) -> list[str]:
    """Check every Discord name field against local and global username rules."""
    local_rules = keywords_data.get("per_server_keywords", {}).get(str(member.guild.id), {})
    global_rules = keywords_data.get("global_keywords", {})

    triggered_keywords = []
    for name in filter(None, dict.fromkeys(_member_names(member, profile))):
        triggered_keywords.extend(check_text_for_keywords(name, local_rules.get("username_keywords", {})))
        triggered_keywords.extend(check_text_for_keywords(name, global_rules.get("username_keywords", {})))
    return list(dict.fromkeys(triggered_keywords))


def _content_triggers(text: str, guild_id: int, keywords: dict) -> list[str]:
    local = keywords.get("per_server_keywords", {}).get(str(guild_id), {})
    global_rules = keywords.get("global_keywords", {})
    return [
        hit
        for label, rules in (("Local", local), ("Global", global_rules))
        for hit in check_text_for_keywords(text, rules.get("bio_and_message_keywords", {}), label)
    ]


def _member_result(member, embed, reason, profile=None, bio=""):
    name, global_name, nickname = _member_names(member, profile)
    content = (
        f"Username: {name}\nGlobal display name: {global_name}\nServer nickname: {nickname}\nBio: {bio}"
    )
    return ScreeningResult(embed, reason, "Bio/Identity", content)


def _build_keyword_screening_result(
    member: discord.Member,
    triggered_keywords: list[str],
    profile: discord.abc.User | None = None,
    bio: str = "",
) -> ScreeningResult:
    name, global_name, nickname = _member_names(member, profile)
    embed = discord.Embed(
        title="🚨 Flagged User",
        description=f"{member.mention} (`{member.id}`)",
        color=discord.Color.orange(),
        timestamp=datetime.now(timezone.utc),
    )
    embed.set_author(name=nickname or global_name or name, icon_url=member.display_avatar.url)
    bio_excerpt = bio[:1024]
    if bio_excerpt:
        embed.add_field(name="📝 Bio", value=bio_excerpt, inline=False)
    embed.add_field(name="🚩 Trigger", value=f"`{_format_trigger_value(triggered_keywords)}`", inline=True)
    embed.add_field(name="Account Age", value=f"<t:{int(member.created_at.timestamp())}:R>", inline=True)
    return _member_result(member, embed, "Flagged by keyword screening.", profile, bio_excerpt)


def screen_member_name_change(
    member: discord.Member,
    keywords_data: dict,
    profile: discord.abc.User | None = None,
) -> ScreeningResult | None:
    """Screen only mutable Discord name fields after a profile or nickname update."""
    triggered_keywords = get_member_name_triggers(member, keywords_data, profile)
    if triggered_keywords:
        return _build_keyword_screening_result(member, triggered_keywords, profile)


def _add_screening_latency(embed: discord.Embed, started_at: datetime) -> None:
    elapsed_ms = max(int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000), 0)
    embed.add_field(name="⏱️ Screening Latency", value=f"`{elapsed_ms} ms`", inline=True)


def _format_trigger_value(triggered_keywords: list[str]) -> str:
    return truncate_audit_reason(", ".join(dict.fromkeys(triggered_keywords)), MAX_TRIGGER_FIELD_LENGTH)


def _flood_settings(config: dict, guild_id: int) -> dict:
    return config.get("flood_detection_per_guild", {}).get(str(guild_id), config.get("flood_detection", {}))


def check_for_flood(bot: 'AntiScamBot', message: discord.Message) -> bool:
    """
    Checks if a user's message constitutes a flood based on configured thresholds.
    Returns True if a flood is detected, False otherwise.
    """
    guild_id = message.guild.id
    flood_config = _flood_settings(bot.config, guild_id)
    if not flood_config.get("enabled", False):
        return False

    now = datetime.now(timezone.utc)
    user_id = message.author.id
    
    # Get or create the history for the user in the specific guild
    guild_history = bot.message_history.setdefault(guild_id, {})
    user_history = guild_history.setdefault(user_id, deque())

    # 1. Clean up old message entries from the user's history
    window_seconds = flood_config.get("time_window_seconds", data_manager.DEFAULT_FLOOD_WINDOW_SECONDS)
    time_window = timedelta(seconds=window_seconds)
    while user_history and now - user_history[0][0] > time_window:
        user_history.popleft()
            
    # 2. Add the new message to the history
    user_history.append((now, message.channel.id))

    # 3. Check if the thresholds have been met
    message_threshold = flood_config.get("message_threshold", 5)
    channel_threshold = flood_config.get("channel_threshold", 2)

    if len(user_history) < message_threshold:
        return False
    unique_channels = len({channel_id for _, channel_id in user_history})
    if unique_channels < channel_threshold:
        return False
    logger.info("Flood detected for user %s. Messages: %s, channels: %s.",
                user_id, len(user_history), unique_channels)
    user_history.clear()
    return True

def prune_screening_caches(bot: 'AntiScamBot') -> None:
    now = datetime.now(timezone.utc)
    for key, checked_at in list(bot.bio_check_cache.items()):
        if now - checked_at >= BIO_CHECK_INTERVAL:
            del bot.bio_check_cache[key]
    for guild_id, users in list(bot.message_history.items()):
        settings = _flood_settings(bot.config, guild_id)
        window = timedelta(seconds=settings.get("time_window_seconds", data_manager.DEFAULT_FLOOD_WINDOW_SECONDS))
        for user_id, history in list(users.items()):
            while history and now - history[0][0] > window:
                history.popleft()
            if not history:
                del users[user_id]
        if not users:
            del bot.message_history[guild_id]


async def screen_member(
    bot: 'AntiScamBot',
    member: discord.Member,
    keywords_data: dict,
) -> ScreeningResult | None:
    config = bot.config
    screening_started_at = datetime.now(timezone.utc)
    is_whitelisted_user = data_manager.is_user_whitelisted(member.id, config)
    ban_data = None if is_whitelisted_user else await data_manager.db_get_ban(member.id)
    if ban_data:
        logger.info(f"SCREEN_MEMBER: Flagged {member.name} (Master List).")
        original_reason = ban_data.get("reason") or "No reason recorded."
        timeout_reason = "Flagged: User is on the master federated ban list."
        imported_bio = ban_data.get("bio_at_import")

        embed = discord.Embed(
            title="🚨 Flagged User (Master Ban List)",
            description=f"**User:** {member.mention} (`{member.id}`)\nThis user is on the master federated ban list.",
            color=discord.Color.red(),
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_author(name=f"{member.name}", icon_url=member.display_avatar.url)
        embed.add_field(name="Original Ban Reason", value=f"```{original_reason[:1000]}```", inline=False)
        
        bio_excerpt = imported_bio[:1000] if imported_bio and imported_bio != "N/A" else ""
        if bio_excerpt:
            embed.add_field(name="📝 Bio at Time of Import", value=f"```{bio_excerpt}```", inline=False)

        _add_screening_latency(embed, screening_started_at)
        
        return _member_result(member, embed, timeout_reason, bio=bio_excerpt)

    found_bans = []
    if not is_whitelisted_user:
        federated_guild_ids = config.get("federated_guild_ids", [])
        async def check_partner(other_guild_id):
            if other_guild_id == member.guild.id:
                return None
            other_guild = bot.get_guild(other_guild_id)
            if not other_guild:
                return None
            async with bot.screening_semaphore:
                try:
                    entry = await asyncio.wait_for(other_guild.fetch_ban(member), timeout=10)
                    return {"guild_name": other_guild.name, "reason": entry.reason or "No reason provided."}
                except discord.NotFound:
                    return None
                except Exception as exc:
                    logger.warning("Error checking ban status for %s in %s: %s", member.id, other_guild.name, exc)
                    return None

        found_bans = [entry for entry in await asyncio.gather(*(
            check_partner(guild_id) for guild_id in dict.fromkeys(federated_guild_ids)
        )) if entry]

    if found_bans:
        banned_in_servers = ", ".join(ban["guild_name"] for ban in found_bans)
        timeout_reason = truncate_audit_reason(
            f"Flagged on join: User is banned in partner server(s): {banned_in_servers}."
        )
        
        embed = discord.Embed(title="🚨 User Banned Elsewhere", description=f"**User:** {member.mention} (`{member.id}`)\nThis user is already banned in **{len(found_bans)}** other federated server(s).", color=discord.Color.red(), timestamp=datetime.now(timezone.utc))
        embed.set_author(name=f"{member.name}", icon_url=member.display_avatar.url)
        for ban in found_bans:
            embed.add_field(name=f"Banned In: {ban['guild_name']}", value=f"```{ban['reason'][:1000]}```", inline=False)
        _add_screening_latency(embed, screening_started_at)
        result = _member_result(member, embed, timeout_reason)
        result.partner_ban_reason = f"Banned based on federated status in: {banned_in_servers}"
        return result

    try:
        profile = await bot.fetch_user(member.id)
    except DISCORD_REQUEST_ERRORS:
        logger.warning("Could not fetch profile for %s. Screening member data.", member.id, exc_info=True)
        profile = None
    # discord.py exposes an inactive default when the primary guild payload is absent.
    identity_source = profile if profile is not None and profile._primary_guild is not None else member

    if timeout_reason := _server_identity_reason(bot, identity_source):
        embed = discord.Embed(
            title="🚨 Flagged User (Malicious Server Badge)",
            description=f"{member.mention} (`{member.id}`)",
            color=discord.Color.red(),
            timestamp=datetime.now(timezone.utc)
        )
        embed.set_author(name=f"{member.name}", icon_url=member.display_avatar.url)
        embed.add_field(name="🚩 Trigger", value=f"`{timeout_reason}`", inline=False)
        embed.add_field(name="Account Age", value=f"<t:{int(member.created_at.timestamp())}:R>", inline=True)
        _add_screening_latency(embed, screening_started_at)
        return _member_result(member, embed, timeout_reason, profile)
    bio = getattr(profile or member, "bio", "") or ""
    triggered_keywords = get_member_name_triggers(member, keywords_data, profile)
    triggered_keywords.extend(_content_triggers(bio, member.guild.id, keywords_data))
    if triggered_keywords:
        result = _build_keyword_screening_result(member, triggered_keywords, profile, bio)
        _add_screening_latency(result.embed, screening_started_at)
        return result


def screen_message(message: discord.Message, keywords_data: dict) -> ScreeningResult | None:
    started_at = datetime.now(timezone.utc)
    hits = _content_triggers(message.content, message.guild.id, keywords_data)
    if not hits:
        return None
    trigger = _format_trigger_value(hits)
    embed = _message_alert(
        message, "🚨 Flagged Message", f"**Channel:** {message.channel.mention}",
        "📝 Flagged Message", trigger, discord.Color.dark_red(),
    )
    embed.add_field(name="Account Age", value=f"<t:{int(message.author.created_at.timestamp())}:R>", inline=True)
    _add_screening_latency(embed, started_at)
    reason = truncate_audit_reason(f"Flagged message. Triggered by: {trigger}")
    return ScreeningResult(embed, reason, "Message", message.content)


DISCORD_ATTACHMENT_URL = re.compile(
    r"(?i)https?://(?:media|cdn)\.discordapp\.(?:net|com)/attachments/\d+/\d+/[^\s<>]+"
)


def screen_message_activity(bot: 'AntiScamBot', message: discord.Message, *, edited: bool) -> ScreeningResult | None:
    remaining_text, attachment_links = DISCORD_ATTACHMENT_URL.subn("", message.content)
    if attachment_links >= 2 and len(remaining_text.strip()) < 15:
        embed = _message_alert(
            message, "🖼️ Image-Based Scam Detected",
            "Posted a wall of images, which is a common scam vector.",
            "📝 Message Content", "Image Wall Detection", discord.Color.dark_orange(),
        )
        return ScreeningResult(embed, "Image-based scam detected (multiple CDN links).", "Message", message.content)

    if not edited and check_for_flood(bot, message):
        embed = _message_alert(
            message, "🚨 Flood Detected", "Sent multiple messages across several channels in a short period.",
            "📝 Sample Message", "Flood Detection", discord.Color.dark_red(),
        )
        return ScreeningResult(embed, "Flood detection triggered.", "Message (Flood)", message.content)


def _message_alert(message, title, description, field, trigger, color):
    author = message.author
    embed = discord.Embed(
        title=title, description=f"**User:** {author.mention} (`{author.id}`)\n{description}",
        color=color, timestamp=datetime.now(timezone.utc),
    )
    embed.set_author(name=author.name, icon_url=author.display_avatar.url)
    embed.add_field(name=field, value=f"```{message.content[:1000]}```", inline=False)
    embed.add_field(name="🚩 Trigger", value=f"`{trigger}`", inline=True)
    return embed


async def screen_bio(bot: 'AntiScamBot', message: discord.Message, keywords_data: dict) -> ScreeningResult | None:
    started_at = datetime.now(timezone.utc)
    member = message.author
    key = (member.guild.id, member.id)
    if key in bot.bio_check_cache and started_at - bot.bio_check_cache[key] < BIO_CHECK_INTERVAL:
        return None
    # Set before awaiting so concurrent messages share this lookup.
    bot.bio_check_cache[key] = started_at
    bio = getattr(getattr(member, "_user", None), "bio", None)
    if not bio:
        try:
            bio = getattr(await bot.fetch_user(member.id), "bio", None)
        except DISCORD_REQUEST_ERRORS:
            logger.warning("Could not fetch the bio of %s", member.id, exc_info=True)
            return None
    if not bio:
        return None

    hits = _content_triggers(bio, member.guild.id, keywords_data)
    if not hits:
        return None
    bio_excerpt = bio[:1000]
    trigger = _format_trigger_value(hits)
    embed = discord.Embed(
        title="🚨 Flagged User Bio",
        description=(f"**User:** {member.mention} (`{member.id}`)\n"
                     f"Their bio was flagged after a message in {message.channel.mention}."),
        color=discord.Color.orange(), timestamp=started_at,
    )
    embed.set_author(name=member.name, icon_url=member.display_avatar.url)
    embed.add_field(name="📝 Flagged Bio", value=f"```{bio_excerpt}```", inline=False)
    embed.add_field(name="🚩 Trigger", value=f"`{trigger}`", inline=True)
    embed.add_field(name="Account Age", value=f"<t:{int(member.created_at.timestamp())}:R>", inline=True)
    _add_screening_latency(embed, started_at)
    reason = truncate_audit_reason(f"Flagged user bio. Triggered by: {trigger}")
    return ScreeningResult(embed, reason, "Bio", bio_excerpt)


def _server_identity_reason(bot: 'AntiScamBot', profile: discord.Member | discord.User) -> str | None:
    identity = profile.primary_guild
    if identity.identity_enabled is False:
        return None
    if identity.id in bot.scam_server_ids:
        return f"User has a server badge from a known scam server (ID: {identity.id})."
    tag = (identity.tag or "").strip()
    if tag and any(suspicious.lower() in tag.lower() for suspicious in bot.suspicious_identity_tags):
        return f"User has a suspicious server badge tag: '{tag}'."


async def enforce_screening(bot, member, result, channel, *, message=None):
    from ui.views import ScreeningView

    status = []
    if message is not None:
        try:
            await message.delete()
            status.append("Message deleted.")
        except Exception:
            status.append("Message deletion failed.")
            logger.exception("Could not delete flagged message %s", message.id)
    try:
        minutes = get_timeout_minutes_for_guild(bot, member.guild)
        await member.timeout(timedelta(minutes=minutes), reason=result.reason)
        status.append("User timed out.")
    except Exception:
        status.append("User timeout failed.")
        logger.exception("Could not time out %s in %s", member.id, member.guild.id)

    if channel is None:
        logger.warning("No alert channel for flagged member %s in %s", member.id, member.guild.id)
        return

    embed = result.embed
    embed.add_field(name="Status", value=" ".join([*status, "Awaiting review..."]), inline=True)
    embed.set_footer(text=f"User ID: {member.id}")
    view = ScreeningView()
    settings = llm_handler.get_llm_settings(bot, member.guild.id)
    mode = settings.get("automation_mode", "off")
    if result.partner_ban_reason and mode == "full":
        alert = await channel.send(embed=embed, view=view)
        task = asyncio.create_task(_ban_partner_member(
            bot, alert, member, result.partner_ban_reason, settings.get("automation_delay_seconds", 180)
        ))
        bot.pending_ai_actions[alert.id] = task
    elif mode != "off" and bot.llm_client is not None:
        llm_handler.schedule_analysis(
            bot=bot, alert_channel=channel, embed=embed, view=view, flagged_member=member,
            content_type=result.content_type, content=result.content, trigger=result.reason,
        )
    else:
        await channel.send(embed=embed, view=view, allowed_mentions=discord.AllowedMentions(users=[member]))


async def _ban_partner_member(bot, alert, member, detail, delay):
    from ui.views import ScreeningView

    try:
        await asyncio.sleep(delay)
        alert = await alert.channel.fetch_message(alert.id)
        guild = member.guild
        if guild.get_member(member.id) is None:
            return
        reason = truncate_audit_reason(f"[Automated Action] {detail} | AlertID:{alert.id}")
        delete_seconds = get_delete_days_for_guild(bot, guild) * 86400
        await guild.ban(member, reason=reason, delete_message_seconds=delete_seconds)
        embed = alert.embeds[0]
        view = ScreeningView.with_status(embed, "🔴 Banned (Automated)", discord.Color.red(), "banned")
        await alert.edit(embed=embed, view=view)
    except discord.NotFound:
        logger.info("Partner ban or alert no longer available for %s", member.id)
    except Exception:
        logger.exception("Failed to apply or report the partner ban for %s", member.id)
    finally:
        if bot.pending_ai_actions.get(alert.id) is asyncio.current_task():
            del bot.pending_ai_actions[alert.id]


async def run_full_scan(bot: 'AntiScamBot', interaction: discord.Interaction):
    guild = interaction.guild
    progress = None
    checked = flagged = 0
    try:
        channel_id = bot.config.get("action_alert_channels", {}).get(str(guild.id))
        channel = guild.get_channel(channel_id)
        if not channel:
            await interaction.followup.send(f"❌ **Scan Aborted:** Scan results channel not configured for {guild.name}.",
                                            ephemeral=True)
            return
        keywords = await data_manager.load_keywords()
        if not keywords:
            await interaction.followup.send("❌ **Scan Aborted:** Could not load keywords file. Please check logs.",
                                            ephemeral=True)
            return
        if not guild.chunked:
            await guild.chunk()
        members = guild.members
        progress = await interaction.channel.send(f"🔍 Scan initiated for {len(members)} members in **{guild.name}**.")
        for checked, member in enumerate(members, 1):
            if should_screen_member(bot, member):
                result = await screen_member(bot, member, keywords)
                if result is not None:
                    flagged += 1
                    result.content_type = "Bio/Identity (Scan)"
                    try:
                        await enforce_screening(bot, member, result, channel)
                    except DISCORD_REQUEST_ERRORS:
                        logger.exception("Could not alert for %s in %s", member.id, guild.id)
            if checked % 50 == 0:
                await progress.edit(content=f"🔍 Scan in progress… {checked}/{len(members)} checked, **{flagged}** flagged.")
        await progress.edit(content=f"✅ **Scan Complete for {guild.name}!** Checked **{checked}** members, **{flagged}** flagged.")
    except asyncio.CancelledError:
        if progress:
            await progress.edit(content=f"🟡 **Scan Cancelled!** Scanned **{checked}** members in **{guild.name}**.")
        raise
    except Exception:
        logger.exception("Full scan failed for %s", guild.id)
        content = "❌ **Scan Failed!** Check the logs."
        if progress:
            await progress.edit(content=content)
        else:
            await interaction.followup.send(content, ephemeral=True)
