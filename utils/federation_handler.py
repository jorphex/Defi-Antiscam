# Shared federation actions and outcomes.
import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

import discord
import data_manager
from config import logger
from utils.helpers import DISCORD_REQUEST_ERRORS, get_delete_seconds_for_guild, is_banned, truncate_audit_reason
from utils.checks import federated_ban_block_reason, federated_ban_policy

if TYPE_CHECKING:
    from antiscam import AntiScamBot


@dataclass
class BanResult:
    applied: set[int] = field(default_factory=set)
    already_banned: set[int] = field(default_factory=set)
    failed: dict[int, str] = field(default_factory=dict)
    skipped: str | None = None
    warning: str | None = None

    def banned_in(self, guild_id: int) -> bool:
        return guild_id in self.applied or guild_id in self.already_banned

    @property
    def complete(self) -> bool:
        return not self.skipped and not self.failed and bool(self.applied or self.already_banned)

    def summary(self) -> str:
        if self.skipped:
            return f"Skipped: {self.skipped}"
        text = (f"Bans applied: {len(self.applied)}; already banned: {len(self.already_banned)}; "
                f"failed: {len(self.failed)}.")
        if self.failed:
            details = "; ".join(f"{guild_id}: {reason}" for guild_id, reason in sorted(self.failed.items()))
            text += f"\nFailed servers: {details}"
        if self.warning:
            text += f"\n{self.warning}"
        return text[:1000]


@dataclass
class UnbanResult:
    applied: list[int] = field(default_factory=list)
    failed: dict[int, str] = field(default_factory=dict)

    def summary(self) -> str:
        if not self.failed:
            return "Global unban complete."
        details = ", ".join(f"{guild_id} ({reason})" for guild_id, reason in self.failed.items())
        return (f"Unbanned in {len(self.applied)} server(s) on this attempt. "
                f"Unban pending in {len(self.failed)} server(s). Run `/global-unban` to retry.\n{details}")[:1000]


async def _ban_single_guild(bot, guild_id, user, origin, reason, proactive, moderator, authorize, result):
    async with bot.federation_semaphore:
        guild = bot.get_guild(guild_id)
        if guild is None:
            result.failed[guild_id] = "Bot is not in this server"
            return
        try:
            await guild.fetch_ban(user)
            result.already_banned.add(guild_id)
            return
        except discord.NotFound:
            pass
        except Exception as exc:
            logger.warning("Could not check ban in %s: %s", guild_id, exc)
            result.failed[guild_id] = "Could not check ban status"
            return

        if blocked := await authorize(guild_id):
            result.failed[guild_id] = blocked
            return
        prefix = (f"Proactive ban initiated by {moderator.name}" if proactive and guild.id == origin.id
                  else f"Federated ban from {origin.name}")
        try:
            await guild.ban(user, reason=truncate_audit_reason(f"{prefix}. Reason: {reason}"),
                            delete_message_seconds=get_delete_seconds_for_guild(bot, guild))
        except discord.HTTPException as exc:
            logger.warning("Ban failed in %s: %s", guild_id, exc)
            result.failed[guild_id] = f"Discord error {exc.code} (HTTP {exc.status})"
            return
        except Exception as exc:
            logger.exception("Ban failed in %s", guild_id)
            result.failed[guild_id] = type(exc).__name__
            return

        result.applied.add(guild_id)


async def _send_ban_notice(bot, guild_id, user, origin, detail):
    channel_id = bot.config.get("federation_notice_channels", {}).get(str(guild_id))
    channel = bot.get_channel(channel_id) if channel_id else None
    if channel:
        try:
            from ui.views import FederatedAlertView
            embed = discord.Embed(title="🛡️ Federated Ban Received",
                description=f"**User:** {user.name} (`{user.id}`)\n**Origin:** {origin.name}\n**Action:** Banned.",
                color=discord.Color.dark_red(), timestamp=datetime.now(timezone.utc))
            embed.add_field(name=detail["name"], value=detail["value"][:1024], inline=False)
            embed.set_footer(text=f"User ID: {user.id}")
            await channel.send(embed=embed, view=FederatedAlertView(),
                               allowed_mentions=discord.AllowedMentions.none())
        except Exception:
            logger.exception("Ban succeeded in %s but notification failed", guild_id)


async def process_federated_ban(bot: 'AntiScamBot', origin_guild: discord.Guild,
        user_to_ban: discord.User, moderator: discord.User, reason: str,
        detailed_reason_field: dict, is_proactive_command: bool = False) -> BanResult:
    result = BanResult()
    async with data_manager.ban_action_lock(user_to_ban.id):
        result.skipped = await federated_ban_block_reason(bot, user_to_ban, moderator)
        if result.skipped:
            return result

        user_id = user_to_ban.id
        policy = federated_ban_policy(bot, user_id)
        destinations = policy.guild_ids
        authorization_lock = asyncio.Lock()
        denial = None
        stored = False
        storage_error = None

        async def authorize(guild_id: int | None = None) -> str | None:
            nonlocal denial, policy, storage_error, stored
            async with authorization_lock:
                while True:
                    if storage_error is not None:
                        return "Master ban could not be saved"
                    if federated_ban_policy(bot, user_id) != policy:
                        denial = await federated_ban_block_reason(bot, user_to_ban, moderator)
                        policy = federated_ban_policy(bot, user_id)
                    if denial:
                        return denial
                    if guild_id is not None and guild_id not in policy.guild_ids:
                        return "Server is no longer federated"
                    if guild_id is None and destinations and not set(destinations).intersection(policy.guild_ids):
                        return "None of the original servers are still federated."
                    if stored:
                        return None

                    try:
                        stored = await data_manager.db_add_ban(
                            user_id, user_to_ban.name, reason, origin_guild.id, origin_guild.name,
                            moderator.id, datetime.now(timezone.utc).isoformat(),
                            can_commit=lambda: federated_ban_policy(bot, user_id) == policy,
                        )
                    except Exception as error:
                        storage_error = error
                        return "Master ban could not be saved"
                    if stored:
                        return None

        await asyncio.gather(*(
            _ban_single_guild(bot, guild_id, user_to_ban, origin_guild, reason,
                              is_proactive_command, moderator, authorize, result)
            for guild_id in destinations
        ))
        if not stored and storage_error is None:
            # An authorized ban remains actionable when Discord is unavailable.
            result.skipped = await authorize()
        if storage_error is not None:
            raise storage_error
        if result.skipped:
            return result
        try:
            await data_manager.update_fed_stats(origin_guild.id, result.applied)
        except Exception:
            # Enforcement has already happened. Preserve its result even if metrics cannot be saved.
            result.warning = "Ban outcomes are shown above; statistics could not be saved."
            logger.exception("Could not save federation statistics")

    await asyncio.gather(*(
        _send_ban_notice(bot, guild_id, user_to_ban, origin_guild, detailed_reason_field)
        for guild_id in result.applied
    ))

    if not is_proactive_command:
        channel_id = bot.config.get("federation_notice_channels", {}).get(str(origin_guild.id))
        channel = bot.get_channel(channel_id) if channel_id else None
        if channel:
            try:
                embed = discord.Embed(title="Federated Ban Result",
                    description=f"**User:** {user_to_ban.name} (`{user_to_ban.id}`)\n{result.summary()}",
                    color=discord.Color.green() if result.complete else discord.Color.orange())
                await channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
            except Exception:
                logger.exception("Failed to send federation result to %s", origin_guild.id)
    return result


async def _can_retry_unban(guild, user, requested_at_ms: int | None) -> bool:
    async with asyncio.timeout(10):
        if not await is_banned(guild, user):
            return False

        if requested_at_ms is None:
            raise ValueError("The original unban predates retry tracking")
        requested_at = datetime.fromtimestamp(requested_at_ms / 1000, tz=timezone.utc)
        # Discord retains audit entries for 45 days.
        if datetime.now(timezone.utc) - requested_at >= timedelta(days=45):
            raise ValueError("The original unban is outside Discord's audit history")
        async for entry in guild.audit_logs(
            action=discord.AuditLogAction.ban,
            after=discord.Object(id=discord.utils.time_snowflake(requested_at) - 1), limit=None,
        ):
            if entry.target is None:
                raise ValueError("Discord omitted the target of a newer ban")
            if entry.target.id == user.id:
                return False
        return True


async def process_federated_unban(bot: 'AntiScamBot', origin_guild: discord.Guild, user_to_unban: discord.abc.Snowflake,
        moderator: discord.abc.User, reason: str, is_proactive_command: bool = False,
        *, expected_revision: str | None = None, audit_ms: int | None = None,
        permission_error: Callable[[], str | None] | None = None) -> UnbanResult | None:
    """
    The single source of truth for processing, counting, and propagating a federated unban.
    """
    user_name = getattr(user_to_unban, "name", None) or f"ID: {user_to_unban.id}"
    user_id = user_to_unban.id
    result = UnbanResult()

    async with data_manager.ban_action_lock(user_id):
        if permission_error is not None and (blocked := permission_error()) is not None:
            raise data_manager.UnbanDenied(blocked)
        if audit_ms is not None:
            # The audit event confirms an unban at the origin. A current ban supersedes it.
            try:
                if await asyncio.wait_for(is_banned(origin_guild, user_to_unban), timeout=10):
                    return None
            except DISCORD_REQUEST_ERRORS:
                logger.warning("Could not verify the audit unban of %s in %s", user_id, origin_guild.id, exc_info=True)
                return None
        state = await data_manager.db_begin_federated_unban(
            user_id, list(dict.fromkeys(bot.config.get("federated_guild_ids", []))),
            expected_revision=expected_revision, audit_ms=audit_ms, permission_error=permission_error,
        )
        if state is None:
            return None
        if state.started:
            logger.info("Removed %s from the master ban list for the unban by %s.", user_name, moderator.name)

        fed_reason = truncate_audit_reason(f"Federated unban from {origin_guild.name}. Reason: {reason}")
        try:
            for guild_id in state.guild_ids:
                if (guild_id not in bot.config.get("federated_guild_ids", [])
                        or (audit_ms is not None and guild_id == origin_guild.id)):
                    await data_manager.db_resolve_pending_unban(user_id, guild_id)
                    continue
                target_guild = bot.get_guild(guild_id)
                if target_guild is None:
                    result.failed[guild_id] = "Bot is not in this server"
                    continue
                if not state.started:
                    try:
                        should_unban = await _can_retry_unban(target_guild, user_to_unban, state.requested_at_ms)
                    except ValueError as error:
                        result.failed[guild_id] = str(error)
                        continue
                    except DISCORD_REQUEST_ERRORS:
                        logger.warning("Could not verify the original ban for %s in %s", user_id, guild_id, exc_info=True)
                        result.failed[guild_id] = "Could not verify the ban in Discord"
                        continue
                    if not should_unban or guild_id not in bot.config.get("federated_guild_ids", []):
                        await data_manager.db_resolve_pending_unban(user_id, guild_id)
                        continue
                    if permission_error is not None and (blocked := permission_error()) is not None:
                        result.failed[guild_id] = blocked
                        continue
                try:
                    await target_guild.unban(user_to_unban, reason=fed_reason)
                except discord.HTTPException as error:
                    if error.status != 404 or error.code != 10026:
                        result.failed[guild_id] = f"Discord error {error.code} (HTTP {error.status})"
                        logger.warning("Could not unban %s in %s: %s", user_id, guild_id, error)
                        continue
                except Exception as error:
                    result.failed[guild_id] = type(error).__name__
                    logger.exception("Could not unban %s in %s", user_id, guild_id)
                    continue
                else:
                    logger.info("SUCCESS: Unbanned %s from %s.", user_name, target_guild.name)
                    result.applied.append(guild_id)
                await data_manager.db_resolve_pending_unban(user_id, guild_id)
        finally:
            if state.started or result.applied:
                try:
                    await data_manager.update_fed_stats(origin_guild.id, result.applied, unban=True, count_action=state.started)
                except Exception:
                    logger.exception("Could not save global unban statistics")

    if not is_proactive_command:
        origin_mod_channel_id = bot.config.get("federation_notice_channels", {}).get(str(origin_guild.id))
        if origin_mod_channel_id and (origin_mod_channel := bot.get_channel(origin_mod_channel_id)):
            embed_desc = (
                f"Manual unban by {moderator.mention} for **{user_name}** (`{user_id}`).\n{result.summary()}\n\n"
                f"**Reason:**\n```{reason[:1000]}```"
            )
            origin_alert_embed = discord.Embed(
                title="⚠️ Global Unban Pending" if result.failed else "✅ Manual Unban Propagated",
                description=embed_desc,
                color=discord.Color.orange() if result.failed else discord.Color.light_grey(),
                timestamp=datetime.now(timezone.utc)
            )
            try:
                await origin_mod_channel.send(embed=origin_alert_embed)
            except Exception as e:
                logger.error(f"Failed to send manual unban confirmation to {origin_guild.name}: {e}")

    for guild_id in result.applied:
        mod_channel_id = bot.config.get("federation_notice_channels", {}).get(str(guild_id))
        if mod_channel_id and (mod_channel := bot.get_channel(mod_channel_id)):
            try:
                alert_embed = discord.Embed(
                    title="ℹ️ Federated Unban Received",
                    description=f"**User:** {user_name} (`{user_to_unban.id}`)\n"
                                f"**Action:** Automatically unbanned from this server.\n"
                                f"**Origin:** **{origin_guild.name}**",
                    color=discord.Color.green(),
                    timestamp=datetime.now(timezone.utc)
                )
                alert_embed.add_field(name="Reason", value=f"```{reason[:1000]}```", inline=False)
                alert_embed.set_footer(text=f"User ID: {user_to_unban.id}")
                await mod_channel.send(embed=alert_embed)

            except Exception:
                logger.exception("Unban succeeded in %s but notification failed", guild_id)

    return result
