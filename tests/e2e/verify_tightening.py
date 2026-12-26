"""Repeatable integration checks with real SQLite/YAML/HTTP and simulated Discord I/O.

Run: python -B tests/e2e/verify_tightening.py --artifact /tmp/antiscam-tightening.json
No production paths, credentials, Discord requests, or GitHub requests are used.
"""
import argparse
import asyncio
from contextlib import ExitStack
import copy
from datetime import datetime, timedelta, timezone
import json
import hashlib
import os
from pathlib import Path
import socket
import sys
import tempfile
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import aiohttp
from aiohttp import web
import discord
from discord.ext import commands
from ruamel.yaml import YAML
import data_manager as dm
from cogs import background_tasks as bg
from cogs.event_listeners import EventListeners
from cogs.mod_commands import ModCommands
from cogs.owner_commands import OwnerCommands
from screening_handler import run_full_scan
from ui.views import LookupPaginatorView, OnboardView, ScreeningView
from utils.federation_handler import process_federated_ban, process_federated_unban


def missing():
    return discord.NotFound(NS(status=404, reason='not found'), {'message': 'not found', 'code': 10026})


def interaction(client=None, *, guild=None):
    user = NS(id=77, name='moderator', mention='<@77>', roles=[NS(id=9)])
    guild = guild or NS(id=1, name='Test', get_member=lambda uid: user if uid == user.id else None)
    return NS(client=client if client is not None else NS(),
              user=user, guild=guild,
              response=NS(defer=AsyncMock(), send_message=AsyncMock(), edit_message=AsyncMock()),
              followup=NS(send=AsyncMock()), edit_original_response=AsyncMock())


def valid_embed(embed):
    assert len(embed.title or '') <= 256
    assert len(embed.description or '') <= 4096
    assert len(embed) <= 6000


def discord_user(member, **fields):
    return discord.User(state=None, data={
        "id": str(member.id), "username": member.name, "avatar": None, "discriminator": "0", **fields,
    })


def write_alongside_edit(edit):
    original_write = dm._atomic_write

    def write(path, writer, **kwargs):
        def stage(stream):
            writer(stream)
            edit()
        return original_write(path, stage, **kwargs)

    return patch.object(dm, "_atomic_write", side_effect=write)


async def verify_moderation_events(evidence):
    moderator = NS(id=77, name="mod", mention="<@77>", roles=[NS(id=9)], bot=False)
    target = NS(id=987, name="target", bot=False)

    async def fetch_member(user_id):
        if user_id == moderator.id:
            return moderator
        raise missing()

    cache = {}
    guild = NS(id=1, name="Test", get_member=cache.get, fetch_member=fetch_member,
               fetch_ban=AsyncMock(side_effect=missing()), ban=AsyncMock(), unban=AsyncMock(side_effect=missing()))
    partner = NS(id=2, name="Partner", get_member=lambda _uid: None, fetch_member=fetch_member,
                 fetch_ban=AsyncMock(side_effect=missing()), ban=AsyncMock(), unban=AsyncMock())
    partner_ban_history = []

    async def partner_audit_logs(*, action, after, limit):
        assert action == discord.AuditLogAction.ban and limit is None
        for entry in partner_ban_history:
            if entry.id > after.id:
                yield entry

    partner.audit_logs = partner_audit_logs
    dispatched = Mock()
    state = NS(_get_guild=lambda _guild_id: guild, _users={}, dispatch=dispatched)
    guild._state = state
    bot = NS(config={"federated_guild_ids": [1, 2], "moderator_roles_per_guild": {"1": [9]}},
             get_guild={1: guild, 2: partner}.get, get_channel=lambda _channel_id: None,
             user=NS(id=55, name="bot"), fetch_user=AsyncMock(return_value=target),
             federation_semaphore=asyncio.Semaphore(1))
    cog = EventListeners(bot)

    async def audit(action, user, reason, *, at=None):
        discord.state.ConnectionState.parse_guild_audit_log_entry_create(state, {
            "guild_id": "1", "id": str(discord.utils.time_snowflake(at or datetime.now(timezone.utc))),
            "target_id": str(target.id), "action_type": action.value,
            "user_id": str(user.id), "reason": reason,
        })
        name, entry = dispatched.call_args.args
        assert name == "audit_log_entry_create"
        await cog.on_audit_log_entry_create(entry)

    await audit(discord.AuditLogAction.ban, bot.user, "Bot-authored ban")
    guild.ban.assert_not_awaited()
    await audit(discord.AuditLogAction.ban, moderator, "Federated ban appeared in the report")
    assert (await dm.db_get_ban(target.id))["moderator_id"] == moderator.id
    for actor in (bot.user, moderator):
        await audit(discord.AuditLogAction.unban, actor, "Local appeal [Local Action]")
        assert await dm.db_get_ban(target.id), "A local-only unban removed the master ban"
    partner.unban.assert_not_awaited()

    bot.fetch_user.reset_mock()
    bot.fetch_user.side_effect = discord.HTTPException(NS(status=503, reason="Unavailable"), "Profile outage")
    approval_ms = (await dm.db_unban_target(target.id)).activated_at_ms + 2
    approved_at = datetime.fromtimestamp(approval_ms / 1000, tz=timezone.utc)
    await asyncio.gather(*(audit(discord.AuditLogAction.unban, moderator, "Approved appeal", at=approved_at)
                           for _ in range(2)))
    bot.fetch_user.assert_not_awaited()
    partner.unban.assert_awaited_once()
    assert partner.unban.await_args.args[0].id == target.id
    assert await dm.db_get_ban(target.id) is None
    evidence["audit_events"] = "Local unbans preserved the master ban, uncached global unban propagated once by ID"

    bot.fetch_user.side_effect = None
    bot.fetch_user.return_value = discord_user(target)
    for command, already_banned in ((ModCommands.global_ban, False), (ModCommands.global_unban, True)):
        if already_banned:
            await dm.db_add_ban(target.id, target.name, "Fixture ban", 1, guild.name, moderator.id, "2026-01-01")
        original = await dm.db_get_ban(target.id)
        event = interaction(bot, guild=guild)
        assert await command.checks[0](event)
        await command.callback(ModCommands(bot), event, str(target.id), "Fixture moderation")
        view = event.followup.send.await_args.kwargs["view"]
        click = interaction(bot, guild=guild)
        cache[moderator.id] = NS(roles=[])
        if await view.interaction_check(click):
            await view.confirm.callback(click)
        cache.clear()
        click.response.send_message.assert_awaited_once()
        assert "required role" in click.response.send_message.await_args.args[0]
        assert await dm.db_get_ban(target.id) == original
    evidence["moderator_confirmations"] = "Observed revocation blocked both confirmations carrying earlier roles"

    cache[moderator.id] = moderator
    queued_click = interaction(bot, guild=guild)
    lock = dm.ban_action_lock(target.id)
    queued = asyncio.Event()

    def observe_lock(user_id):
        assert user_id == target.id
        queued.set()
        return lock

    async with lock:
        with patch.object(dm, "ban_action_lock", side_effect=observe_lock):
            confirmation = asyncio.create_task(view.confirm.callback(queued_click))
            await asyncio.wait_for(queued.wait(), 2)
            cache[moderator.id] = NS(roles=[])
    await confirmation
    assert "required role" in queued_click.followup.send.await_args.args[0]
    assert await dm.db_get_ban(target.id) == original
    cache.clear()
    evidence["queued_unban_authority"] = "Role revocation while queued prevented the unban from starting"

    guild.unban.reset_mock()
    partner.unban.reset_mock()
    partner.fetch_ban.side_effect = None
    partner.unban.side_effect = [aiohttp.ClientConnectionError("Unban unavailable"), None]
    attempt = await process_federated_unban(bot, guild, target, moderator, "Fixture appeal", True)
    assert set(attempt.failed) == {partner.id} and await dm.db_get_ban(target.id) is None
    retry_views = []
    for _ in range(2):
        retry = interaction(bot, guild=guild)
        await ModCommands.global_unban.callback(ModCommands(bot), retry, str(target.id), "Retry fixture appeal")
        retry_views.append(retry.followup.send.await_args.kwargs["view"])
    view, superseded_view = retry_views
    click = interaction(bot, guild=guild)
    assert await view.interaction_check(click)
    await view.confirm.callback(click)
    assert "processed" in click.followup.send.await_args.args[0]
    assert guild.unban.await_count == 1 and partner.unban.await_count == 2
    assert await dm.db_unban_target(target.id) is None
    evidence["unban_retry"] = "Global unban retried the failed guild by ID after clearing the master ban"

    await dm.db_add_ban(target.id, target.name, "New fixture ban", 1, guild.name, moderator.id, "2026-01-02")
    latest = await dm.db_unban_target(target.id)
    native = datetime.fromtimestamp((latest.activated_at_ms + 4) / 1000, tz=timezone.utc)
    earlier = native - timedelta(milliseconds=2)
    await audit(discord.AuditLogAction.ban, moderator, "New native ban", at=native)
    await audit(discord.AuditLogAction.unban, moderator, "Earlier appeal", at=earlier)
    assert guild.unban.await_count == 1 and partner.unban.await_count == 2
    assert (await dm.db_unban_target(target.id)).revision != latest.revision
    assert (await dm.db_get_ban(target.id))["reason"] == "New fixture ban"
    evidence["native_reban_revision"] = "The earlier audit unban preserved the newer native ban and the original evidence"

    click = interaction(bot, guild=guild)
    assert await superseded_view.interaction_check(click)
    await superseded_view.confirm.callback(click)
    assert "changed" in click.followup.send.await_args.args[0]
    assert guild.unban.await_count == 1 and partner.unban.await_count == 2
    assert (await dm.db_get_ban(target.id))["reason"] == "New fixture ban"
    evidence["unban_confirmation_revision"] = "A superseded unban confirmation preserved a newer master ban"

    partner.unban.side_effect = aiohttp.ClientConnectionError("Unban unavailable")
    attempt = await process_federated_unban(bot, guild, target, moderator, "Fixture appeal", True)
    assert set(attempt.failed) == {partner.id}
    partner.fetch_ban.side_effect = missing()
    await cog.on_member_unban(partner, target)
    assert await dm.db_unban_target(target.id) is None
    evidence["observed_unban_checkpoint"] = "A confirmed local unban resolved the pending destination"

    await dm.db_add_ban(target.id, target.name, "Fixture ban", 1, guild.name, moderator.id, "2026-01-03")
    partner.fetch_ban.side_effect = None
    attempt = await process_federated_unban(bot, guild, target, moderator, "Fixture appeal", True)
    assert set(attempt.failed) == {partner.id}
    partner_ban_history.append(NS(id=discord.utils.time_snowflake(datetime.now(timezone.utc)), target=target))
    partner.unban.reset_mock()
    retry = await process_federated_unban(bot, guild, target, moderator, "Fixture retry", True)
    assert retry is not None and not retry.failed and await dm.db_unban_target(target.id) is None
    partner.unban.assert_not_awaited()
    partner.fetch_ban.side_effect = missing()
    evidence["retry_preserves_newer_local_ban"] = "Discord audit history retired the retry before sending an unban"

    async def protected_during_ban_lookup(_user):
        cache[target.id] = NS(roles=[NS(id=9)])
        raise missing()

    guild.fetch_ban.side_effect = protected_during_ban_lookup
    guild.ban.reset_mock()
    partner.ban.reset_mock()
    bot.pending_ai_actions = {}
    bot.get_user = {target.id: discord_user(target)}.get
    click = interaction(bot, guild=guild)
    embed = discord.Embed(description="Screening alert").set_footer(text=f"User ID: {target.id}")
    embed.add_field(name="Status", value="Awaiting review")
    click.message = NS(id=1, embeds=[embed])
    click.followup.edit_message = AsyncMock()
    view = ScreeningView()
    assert await view.interaction_check(click)
    for whitelist, denial in (([target.id], "global whitelist"), ([], "moderators")):
        bot.config["whitelisted_user_ids"] = whitelist
        await view.ban_button.callback(click)
        update = click.followup.edit_message.await_args.kwargs
        assert denial in next(field.value for field in update["embed"].fields if field.name == "Status")
        assert not update["view"].ban_button.disabled and await dm.db_get_ban(target.id) is None
    guild.ban.assert_not_awaited()
    partner.ban.assert_not_awaited()
    evidence["denied_master_ban"] = "A moderator role observed during destination checks blocked Discord bans and the master entry"


async def verify_screening_events(evidence):
    guild = NS(id=1, name="Test")
    alert_channel = NS(send=AsyncMock())
    foreign_channel = NS(guild=NS(id=2), send=AsyncMock())
    guild.get_channel_or_thread = {9: alert_channel}.get
    author = Mock(
        spec=discord.Member, id=123, guild=guild, bot=False, roles=[], nick=None, mention="<@123>",
        created_at=datetime.now(timezone.utc), display_avatar=NS(url="https://example.test/avatar"),
        timeout=AsyncMock(), _user=NS(bio=None),
    )
    author.name = "author"
    author.global_name = None
    author.primary_guild = discord.PrimaryGuild(state=None, data={"identity_enabled": False})
    guild.fetch_member = AsyncMock(return_value=author)
    guild.get_member = {author.id: author}.get
    bot = NS(
        config={
            "federated_guild_ids": [1], "action_alert_channels": {"1": 9},
            "flood_detection": {"enabled": True, "message_threshold": 2, "channel_threshold": 2},
        },
        get_channel={9: alert_channel, 10: foreign_channel}.get, fetch_user=AsyncMock(return_value=NS(bio=None)),
        llm_client=None, message_history={}, bio_check_cache={}, scam_server_ids=[5],
        screening_semaphore=asyncio.Semaphore(1),
    )
    cog = EventListeners(bot)

    def message(content, channel_id):
        return NS(id=111 + channel_id, content=content, author=author, guild=guild,
                  channel=NS(id=channel_id, mention=f"<#{channel_id}>"), delete=AsyncMock())

    links = "https://cdn.discordapp.com/attachments/1/2/first.jpg https://media.discordapp.net/attachments/1/2/second.jpg"
    flagged = message(f"This is spam with a longer caption. {links}", 1)
    flagged.delete.side_effect = missing()
    await cog.on_message(flagged)
    alert = alert_channel.send.await_args.kwargs["embed"]
    assert alert.title == "🚨 Flagged Message"
    assert next(field.value for field in alert.fields if field.name == "Status").startswith("Message deletion failed.")
    await cog.on_message_edit(message("previous text", 2), message("ordinary reply", 2))
    alert_channel.send.assert_awaited_once()
    await cog.on_message(message("another message", 2))
    assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flood Detected"
    await cog.on_message(message(links, 2))
    assert alert_channel.send.await_args.kwargs["embed"].title == "🖼️ Image-Based Scam Detected"
    badge = {"identity_guild_id": "5", "identity_enabled": True}
    bot.fetch_user.return_value = discord_user(author, primary_guild=badge)
    await cog.on_member_join(author)
    assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flagged User (Malicious Server Badge)"

    bot.config["action_alert_channels"]["1"] = 10
    author.nick = "global-spam"
    await cog.on_member_update(NS(nick=None), author)
    assert foreign_channel.send.await_count == 0, "An alert was sent outside the originating guild"
    bot.config["action_alert_channels"]["1"] = 9
    author.nick = None

    author.timeout.reset_mock()
    alert_channel.send.reset_mock()
    bot.config["whitelisted_roles_per_guild"] = {"1": [99]}
    exempt = NS(id=author.id, guild=guild, bot=False, roles=[NS(id=99)], timeout=AsyncMock())
    guild.fetch_member.return_value = exempt
    await cog.on_member_join(author)
    author.timeout.assert_not_awaited()
    exempt.timeout.assert_not_awaited()
    guild.fetch_member.side_effect = missing()
    await cog.on_member_join(author)
    author.timeout.assert_not_awaited()
    alert_channel.send.assert_not_awaited()
    evidence["screening_events"] = "Screening precedence, guild-scoped alert delivery, and join exemptions verified"

    guild.fetch_member.side_effect = None
    author.nick = "global-spam"
    verified = copy.copy(author)
    verified.nick, verified.timeout = None, AsyncMock()
    guild.fetch_member.return_value = verified
    bot.fetch_user.return_value = discord_user(author, primary_guild={"identity_enabled": False})
    await cog.on_member_join(author)
    verified.timeout.assert_not_awaited()
    alert_channel.send.assert_not_awaited()
    evidence["verified_join_nickname"] = "A nickname removed before membership verification no longer triggered a timeout"

    author.nick = None
    guild.fetch_member.return_value = author
    author.primary_guild = discord.PrimaryGuild(state=None, data=badge)
    bot.fetch_user.return_value = discord_user(author)
    await cog.on_member_join(author)
    alert_channel.send.assert_awaited_once()
    assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flagged User (Malicious Server Badge)"
    verified.primary_guild = discord.PrimaryGuild(state=None, data={"identity_enabled": False})
    guild.fetch_member.return_value = verified
    await cog.on_member_join(author)
    alert_channel.send.assert_awaited_once()
    evidence["verified_join_badge"] = "A badge disabled before membership verification no longer triggered a timeout"
    guild.fetch_member.return_value = author
    bot.fetch_user.return_value = discord_user(author, primary_guild={"identity_enabled": False})
    await cog.on_member_join(author)
    alert_channel.send.assert_awaited_once()

    author.primary_guild = discord.PrimaryGuild(state=None, data={"identity_enabled": False})
    author.nick = "global-spam"
    second = NS(id=124, name="global-spam", nick=None, global_name=None, bot=False, roles=[], guild=guild,
                mention="<@124>", created_at=author.created_at, display_avatar=author.display_avatar,
                primary_guild=author.primary_guild, timeout=AsyncMock())
    guild.members = [author, second]
    guild.chunked = True
    guild.get_channel = guild.get_channel_or_thread
    bot.fetch_user.reset_mock()
    bot.fetch_user.side_effect = [aiohttp.ClientConnectionError("Profile unavailable"), discord_user(second)]
    alert_channel.send.reset_mock()
    alert_channel.send.side_effect = [aiohttp.ClientConnectionError("Alert unavailable"), None]
    progress = NS(edit=AsyncMock())
    scan = interaction(guild=guild)
    scan.channel = NS(send=AsyncMock(return_value=progress))
    await run_full_scan(bot, scan)
    assert [args[0] for args, _ in bot.fetch_user.await_args_list] == [author.id, second.id]
    assert [kwargs["embed"].title for _, kwargs in alert_channel.send.await_args_list] == ["🚨 Flagged User"] * 2
    assert "**2** flagged" in progress.edit.await_args.kwargs["content"]
    evidence["profile_fallbacks"] = "Omitted badge field uses member evidence, explicit disable is respected, scan completes after request failures"

    bot.config["llm_settings"] = {"defaults": {"automation_mode": "suggest"}}
    bot.config["flood_detection"]["enabled"] = False
    bot.llm_client = object()
    bot.fetch_user.side_effect = None
    author.nick = None
    bio = "spam " + "x" * 1200
    with patch("llm_handler.schedule_analysis") as schedule:
        def inspect_bio(expected, field_name, *, identity=True):
            analysis = schedule.call_args.kwargs
            content = analysis["content"]
            sent_bio = content.partition("\nBio: ")[2] if identity else content
            fields = {field.name: field.value.strip("`") for field in analysis["embed"].fields}
            assert sent_bio == expected, f"Analysis evidence exceeded the review context for {field_name}"
            assert fields.get(field_name, "") == expected

        for stored, expected in ((bio, bio[:1000]), ("N/A", "")):
            await dm.db_add_ban(author.id, author.name, "Original reason", 2, "Partner", 77, "2026-01-01", bio=stored)
            await cog.on_member_join(author)
            inspect_bio(expected, "📝 Bio at Time of Import")
            await dm.db_remove_ban(author.id)

        profile = NS(name=author.name, global_name=None, bio=bio, _primary_guild=badge,
                     primary_guild=discord.PrimaryGuild(state=None, data=badge))
        bot.fetch_user.return_value = profile
        await cog.on_member_join(author)
        assert schedule.call_args.kwargs["embed"].title == "🚨 Flagged User (Malicious Server Badge)"
        inspect_bio("", "📝 Bio")
        profile._primary_guild = {"identity_enabled": False}
        profile.primary_guild = author.primary_guild
        await cog.on_member_join(author)
        inspect_bio(bio[:1024], "📝 Bio")

        bot.bio_check_cache.clear()
        author._user.bio = bio
        await cog.on_message(message("Ordinary reply", 4))
        inspect_bio(bio[:1000], "📝 Flagged Bio", identity=False)
    evidence["analysis_evidence"] = "Analysis bio text matches alert excerpts, omitted for badge-only flags and missing import bios"

    bot.user = NS(id=55, name="bot")
    bot.guilds = [guild]
    bot.get_guild = lambda _id: None
    with patch("llm_handler.initialize_gemini"):
        await cog.on_ready()
    bot.fetch_user.return_value = discord_user(author, primary_guild={
        "identity_guild_id": "6", "identity_enabled": True, "tag": "HELP",
    })
    author.timeout.reset_mock()
    await cog.on_member_join(author)
    author.timeout.assert_awaited_once()
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    yaml = YAML()
    document = yaml.load(global_path)
    document["global_keywords"]["suspicious_identity_tags"] = []
    yaml.dump(document, global_path)
    edit = interaction(bot)
    await ModCommands.add_bio_keyword.callback(ModCommands(bot), edit, "tag reload")
    assert edit.followup.send.await_args.args[0].startswith("✅")
    await cog.on_member_join(author)
    author.timeout.assert_awaited_once()
    evidence["badge_tag_reload"] = "A keyword command picked up tag removal before the next join"

    bot.fetch_user.return_value = discord_user(author, primary_guild=badge)
    guild.get_channel = guild.get_channel_or_thread = {123: alert_channel}.get
    guild.members = [author]
    alert_channel.send.reset_mock()
    alert_channel.send.side_effect = None
    scan = interaction(bot, guild=guild)
    progress = NS(edit=AsyncMock())
    scan.channel = NS(send=AsyncMock(return_value=progress))
    with patch.object(dm, "load_keywords", new_callable=AsyncMock, return_value={}) as load_rules:
        await cog.on_member_join(author)
        alert_channel.send.assert_awaited_once()
        assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flagged User (Malicious Server Badge)"
        await dm.db_add_ban(author.id, author.name, "Fixture ban", 2, "Partner", 77, "2026-01-01")
        await run_full_scan(bot, scan)
        assert "**1** flagged" in progress.edit.await_args.kwargs["content"]
        assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flagged User (Master Ban List)"
        await dm.db_remove_ban(author.id)
        bot.scam_server_ids = []
        bot.fetch_user.reset_mock()
        await cog.on_member_join(author)
        await run_full_scan(bot, scan)
        author._user.bio = None
        bot.bio_check_cache.clear()
        load_rules.return_value = {"global_keywords": {
            "bio_and_message_keywords": {"whitelisted_domains_regex": [r"trusted\.example"]},
        }}
        await cog.on_message(message("ordinary chat", 1))
        bot.fetch_user.assert_not_awaited()
    evidence["screening_without_keywords"] = "Badge and master-ban checks still ran, and a message without bio rules skipped the profile lookup"

    server_path = Path(dm.SERVERS_CONFIG_DIR) / "1.yaml"
    saved_server, saved_global = server_path.read_bytes(), global_path.read_bytes()

    async def scan_policy(role, keyword):
        server_path.write_text(f"guild_id: 1\nchannels: {{action_alert: 123}}\nroles: {{moderator: [{role}]}}\n"
                               f"keywords: {{username_keywords: {{substring: [{keyword}]}}, "
                               f"bio_and_message_keywords: {{simple_keywords: [{keyword}]}}}}\n", encoding="utf-8")
        bot.config, _, _ = await dm.reload_config()

    async def reload_during_scan(_content):
        await scan_policy(8, "current-name")
        return progress

    author.roles, author.nick = [NS(id=9)], "old-name"
    await scan_policy(9, "old-name")
    scan.channel.send.side_effect = reload_during_scan
    author.timeout.reset_mock()
    await run_full_scan(bot, scan)
    assert "**0** flagged" in progress.edit.await_args.kwargs["content"]
    author.timeout.assert_not_awaited()

    server_path.write_bytes(saved_server)
    bot.config, _, _ = await dm.reload_config()
    author.roles, author.nick = [], None
    await dm.db_add_ban(author.id, author.name, "Fixture ban", 2, "Partner", 77, "2026-01-01")

    async def whitelist_during_join(_uid):
        await ModCommands.whitelist_add.callback(ModCommands(bot), interaction(bot), str(author.id))
        return author

    guild.fetch_member.side_effect = whitelist_during_join
    await cog.on_member_join(author)
    assert dm.is_user_whitelisted(author.id, bot.config) and await dm.db_get_ban(author.id) is None
    author.timeout.assert_not_awaited()
    global_path.write_bytes(saved_global)
    bot.config, _, _ = await dm.reload_config()
    await dm.db_add_ban(author.id, author.name, "Fixture ban", 2, "Partner", 77, "2026-01-01")

    async def unban_during_join(_uid):
        assert await process_federated_unban(bot, guild, author, interaction().user, "Fixture appeal", True)
        return author

    guild.fetch_member.side_effect = unban_during_join
    with patch.object(dm, "FED_STATS_FILE", str(global_path.with_name("screening_stats.json"))):
        await cog.on_member_join(author)
    assert await dm.db_get_ban(author.id) is None
    author.timeout.assert_not_awaited()

    author.roles, author._user.bio = [NS(id=9)], None
    bot.bio_check_cache.clear()
    bot.fetch_user.reset_mock()
    await scan_policy(8, "old-name")

    async def reload_during_bio(_uid):
        await scan_policy(9, "current-name")
        return NS(bio="old-name")

    bot.fetch_user.side_effect = reload_during_bio
    reply = message("ordinary reply", 2)
    await cog.on_message(reply)
    bot.fetch_user.assert_awaited_once_with(author.id)
    reply.delete.assert_not_awaited()
    author.timeout.assert_not_awaited()
    server_path.write_bytes(saved_server)
    base_config, _, _ = await dm.reload_config()
    bot.config = base_config
    whitelisted_config = {**base_config, "whitelisted_user_ids": [author.id]}
    load_keywords = dm.load_keywords

    async def whitelist_during_keyword_load():
        bot.config = whitelisted_config
        return await load_keywords()

    bot.llm_client = None
    author.roles, author.nick = [], "global-spam"
    bot.fetch_user.side_effect = None
    bot.fetch_user.reset_mock()
    author.timeout.reset_mock()
    alert_channel.send.reset_mock()
    scan.channel.send.side_effect = None
    scan.channel.send.return_value = progress
    with patch.object(dm, "load_keywords", side_effect=whitelist_during_keyword_load):
        await run_full_scan(bot, scan)
    assert "**0** flagged" in progress.edit.await_args.kwargs["content"]
    bot.fetch_user.assert_not_awaited()
    author.timeout.assert_not_awaited()
    alert_channel.send.assert_not_awaited()
    await cog.on_message(message("spam", 2))
    alert_channel.send.assert_awaited_once()
    wl_fields = {f.name: f.value for f in alert_channel.send.await_args.kwargs["embed"].fields}
    assert "⚪ Global Whitelist" in wl_fields
    author.nick = None
    bot.config = base_config
    evidence["screening_policy_changes"] = "Scan and bio reloads, a completed unban, and a whitelist update during keyword loading verified"


async def verify_bulk_transport_recovery(evidence):
    moderator = interaction().user
    origin = NS(
        id=1, name="Origin", get_channel=lambda _channel_id: None, get_member={moderator.id: moderator}.get,
        kick=AsyncMock(side_effect=[aiohttp.ClientConnectionError("Kick response unavailable"), None]),
        unban=AsyncMock(side_effect=aiohttp.ClientConnectionError("Unban response unavailable")),
    )
    partner = NS(id=2, name="Partner", unban=AsyncMock())
    bot = NS(config=dm.load_federation_config(), user=NS(id=55), get_guild={1: origin, 2: partner}.get)
    cog = ModCommands(bot)

    event = interaction(guild=origin)
    await ModCommands.mass_kick.callback(cog, event, "111, 222", "Review fixture")
    await event.response.send_message.await_args.kwargs["view"].confirm.callback(event)
    assert [call.args[0].id for call in origin.kick.await_args_list] == [111, 222]
    summary = event.followup.send.await_args.kwargs["embed"]
    fields = {field.name: field.value for field in summary.fields}
    assert fields["Successfully Kicked"] == fields["Failed"] == "**1**"

    await dm.db_add_ban(333, "target", "Original reason", 1, origin.name, 77, "2026-01-01")
    event = interaction(bot, guild=origin)
    await ModCommands.whitelist_add.callback(cog, event, "333")
    origin.unban.assert_awaited_once()
    partner.unban.assert_awaited_once()
    assert partner.unban.await_args.args[0].id == 333
    assert await dm.db_get_ban(333) is None and dm.is_user_whitelisted(333, bot.config)
    assert "Federated unbans applied: **1**" in event.followup.send.await_args.args[0]
    evidence["bulk_transport_recovery"] = "Mass kick and whitelist unban continued after transport errors without replay"

    await dm.db_add_ban(334, "other target", "Original reason", 1, origin.name, 77, "2026-01-01")
    missing_yaml = Path(dm.DATA_DIR) / "missing.yaml"
    legacy = missing_yaml.with_suffix(".json")
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    saved_yaml = global_path.read_bytes()
    server_path = Path(dm.SERVERS_CONFIG_DIR) / "1.yaml"
    saved_server = server_path.read_bytes()

    async def revoke_moderator(**_kwargs):
        server_path.write_bytes(saved_server.replace(b"moderator: [9]", b"moderator: [8]"))
        bot.config, _, _ = await dm.reload_config()

    for command, user_id in ((ModCommands.whitelist_add, "334"), (ModCommands.whitelist_remove, "333")):
        event = interaction(bot, guild=origin)
        assert await command.checks[0](event)
        event.response.defer.side_effect = revoke_moderator
        await command.callback(cog, event, user_id)
        assert "required role" in event.followup.send.await_args.args[0]
        assert global_path.read_bytes() == saved_yaml
        server_path.write_bytes(saved_server)
        bot.config, _, _ = await dm.reload_config()

    cache = {}
    event = interaction(bot, guild=origin)
    origin.get_member = cache.get

    async def fetch_during_revocation(uid):
        cache[uid] = NS(roles=[])
        return moderator

    origin.fetch_member = AsyncMock(side_effect=fetch_during_revocation)
    await ModCommands.whitelist_add.callback(cog, event, "334")
    assert "required role" in event.followup.send.await_args.args[0]
    assert global_path.read_bytes() == saved_yaml
    origin.get_member = {moderator.id: moderator}.get

    concurrent_yaml = saved_yaml + b"bot_owner_id: 88\n"
    event = interaction(bot, guild=origin)
    with write_alongside_edit(lambda: global_path.write_bytes(concurrent_yaml)):
        await ModCommands.whitelist_add.callback(cog, event, "334")
    assert "whitelist config changed" in event.followup.send.await_args.args[0]
    assert global_path.read_bytes() == concurrent_yaml and await dm.db_get_ban(334) is not None
    origin.unban.assert_awaited_once()
    partner.unban.assert_awaited_once()
    global_path.write_bytes(saved_yaml)
    evidence["whitelist_commit_guard"] = "Both commands refused revoked moderators and a concurrent edit kept its config and bans"

    active_config = bot.config
    with patch.object(dm, "GLOBAL_CONFIG_FILE", str(missing_yaml)), patch.object(dm, "LEGACY_CONFIG_FILE", str(legacy)):
        invalid_sources = (
            (legacy, "legacy", ("[]", '{"federated_guild_ids": null}', '{"whitelisted_user_ids": "333"}'),
             ModCommands.whitelist_add, "334"),
            (missing_yaml, "global", ("null", "last_review: 2026-02-31", "federated_guild_ids: [1, {}]"),
             ModCommands.whitelist_remove, "333"),
        )
        for path, source, invalid_documents, command, user_id in invalid_sources:
            for malformed in invalid_documents:
                path.write_text(malformed, encoding="utf-8")
                event = interaction(bot, guild=origin)
                await command.callback(cog, event, user_id)
                assert path.read_text(encoding="utf-8") == malformed
                assert path == missing_yaml or not missing_yaml.exists()
                assert bot.config is active_config and dm.get_whitelisted_user_ids(bot.config) == {333}
                assert f"{source} config is invalid" in event.followup.send.await_args.args[0]
            path.unlink()

        broken_server = Path(dm.SERVERS_CONFIG_DIR) / "broken.yaml"
        for document, error in (
            (None, "The active global config is missing."),
            ("guild_id: 2\nflood_detection: [\n", "Malformed YAML in broken.yaml."),
            ("guild_id: 1\nroles: {whitelisted: null}\n", "The server config in broken.yaml is invalid."),
        ):
            if document is not None:
                missing_yaml.write_bytes(saved_yaml)
                broken_server.write_text(document, encoding="utf-8")
            event = interaction(bot, guild=origin)
            await ModCommands.whitelist_add.callback(cog, event, "334")
            assert bot.config is active_config
            assert error in event.followup.send.await_args.args[0]
            if document is None:
                assert not missing_yaml.exists()
            else:
                assert missing_yaml.read_bytes() == saved_yaml
                broken_server.unlink()
                missing_yaml.unlink()
        assert await dm.db_get_ban(334) is not None
        origin.unban.assert_awaited_once()
        partner.unban.assert_awaited_once()

        legacy.write_text(json.dumps({
            "federated_guild_ids": [1, "1", 2], "whitelisted_user_ids": ["333"], "moderator_roles_per_guild": {"1": [9]},
        }), encoding="utf-8")
        Path(dm.LEGACY_KEYWORDS_FILE).write_text('{"global_keywords": null}', encoding="utf-8")
        event = interaction(bot, guild=origin)
        await ModCommands.whitelist_add.callback(cog, event, "334")
        assert origin.unban.await_count == partner.unban.await_count == 2
        assert dm.get_whitelisted_user_ids(bot.config) == {333, 334} and await dm.db_get_ban(334) is None
        assert await dm.load_keywords() == {}, "Malformed legacy rules must stay out of the active cache"
    evidence["whitelist_config_fallback"] = "Invalid configs blocked both commands, and valid legacy guilds were unbanned once each"

    bot.config, _, _ = await dm.reload_config()
    started, release, removing = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def hold_unban(_target, **_kwargs):
        started.set()
        await release.wait()

    origin.unban.side_effect = hold_unban
    add, remove = interaction(bot), interaction(bot)
    add.guild = remove.guild = origin
    remove.response.defer.side_effect = lambda **_kwargs: removing.set()
    adding = asyncio.create_task(ModCommands.whitelist_add.callback(cog, add, "333"))
    await asyncio.wait_for(started.wait(), 2)
    pending = asyncio.create_task(ModCommands.whitelist_remove.callback(cog, remove, "333"))
    await asyncio.wait_for(removing.wait(), 2)
    try:
        assert not pending.done() and dm.is_user_whitelisted(333, bot.config)
    finally:
        release.set()
    await asyncio.wait_for(asyncio.gather(adding, pending), 4)
    assert not dm.is_user_whitelisted(333, bot.config)
    evidence["whitelist_action_order"] = "Removal waited for the pending whitelist add to finish its Discord unbans"


async def verify_flood_overrides(evidence):
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    servers = Path(dm.SERVERS_CONFIG_DIR)
    defaults = (
        "federated_guild_ids: [1, 2, 3]\nbot_owner_id: 77\ndefaults:\n  flood_detection:\n    enabled: true\n"
        "    time_window_seconds: 5\n    message_threshold: 3\n    channel_threshold: 2\n"
    )
    global_path.write_text(defaults.removeprefix("federated_guild_ids: [1, 2, 3]\n"), encoding="utf-8")

    def write_server(guild_id, flood=""):
        config = f"guild_id: {guild_id}\nchannels:\n  action_alert: {guild_id}\n"
        (servers / f"{guild_id}.yaml").write_text(config + flood, encoding="utf-8")

    write_server(1)
    write_server(3, "flood_detection: {message_threshold: 2}\n")
    duplicate = servers / "2-copy.yaml"
    duplicate.write_text("guild_id: 2\n", encoding="utf-8")
    (servers / "2.yaml").write_text("null\n", encoding="utf-8")
    with patch.multiple(
        dm, _config_cache=None, _config_cache_mtime=None, _config_cache_source=None,
        _keywords_cache=None, _keywords_cache_mtime=None, _keywords_cache_source=None,
    ):
        assert dm.load_federation_config()["federated_guild_ids"] == [1, 3]
        write_server(2, "flood_detection: {enabled: false}\n")
        config, _, _ = await dm.reload_config()
        assert config["federated_guild_ids"] == [1, 2, 3]
        duplicate.unlink()
        (servers / "2.yaml").unlink()
        config, _, _ = await dm.reload_config()
        assert config["federated_guild_ids"] == [1, 3]
    write_server(2, "flood_detection: {enabled: false}\n")
    evidence["cold_config_scope"] = "Cold startup excluded the rejected guild, and repair and deletion changed membership"

    now = datetime.now(timezone.utc)
    config, _, _ = await dm.reload_config()
    bot = NS(config=config, message_history={}, bio_check_cache={},
             fetch_user=AsyncMock(return_value=NS(bio=None)), llm_client=None, user=NS(id=55), get_guild=lambda _id: None)
    cog = EventListeners(bot)
    alerts = {}
    members = {}
    for guild_id in (1, 2, 3):
        alerts[guild_id] = NS(send=AsyncMock())
        guild = NS(id=guild_id, get_channel_or_thread={guild_id: alerts[guild_id]}.get)
        members[guild_id] = Mock(spec=discord.Member, id=123, guild=guild, bot=False, roles=[],
                                 mention="<@123>", created_at=now, timeout=AsyncMock(), _user=NS(bio=None))

    async def send(guild_id, *channels, content="ordinary chat"):
        member = members[guild_id]
        for channel_id in channels:
            await cog.on_message(NS(id=channel_id, content=content, author=member, guild=member.guild,
                                    channel=NS(id=channel_id, mention=f"<#{channel_id}>"), delete=AsyncMock()))

    with patch("screening_handler.datetime", wraps=datetime) as clock, patch.object(dm, "load_scam_servers", return_value=[]):
        clock.now.side_effect = lambda tz: now
        refresh = bg.BackgroundTasks(bot).refresh_config_cache
        server_path = servers / "1.yaml"
        original_server = server_path.read_bytes()
        write_server(
            1, "roles: {moderator: [8]}\n"
            "keywords: {bio_and_message_keywords: {simple_keywords: [old-rule]}}\n",
        )
        await refresh()
        stat = server_path.stat()
        server_path.write_bytes(server_path.read_bytes().replace(b"[8]", b"[9]").replace(b"old-rule", b"new-rule"))
        os.utime(server_path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        await refresh()
        assert bot.config["whitelisted_roles_per_guild"]["1"] == [9]
        assert (await dm.load_keywords())["per_server_keywords"]["1"]["bio_and_message_keywords"]["simple_keywords"] == ["new-rule"]
        members[1].roles = [NS(id=9)]
        await send(1, 10, content="new-rule")
        members[1].timeout.assert_not_awaited()
        evidence["coherent_yaml_reload"] = "One metadata-preserving edit activated both the role exemption and the new rule"

        server_path.write_bytes(server_path.read_bytes().replace(b"[9]", b"[8]").replace(b"new-rule", b"next-rule"))
        whitelist = interaction(bot)
        await ModCommands.whitelist_add.callback(ModCommands(bot), whitelist, "125")
        assert dm.is_user_whitelisted(125, bot.config)
        assert bot.config["whitelisted_roles_per_guild"]["1"] == [8]
        await send(1, 10, content="new-rule")
        members[1].timeout.assert_not_awaited()
        evidence["whitelist_yaml_reload"] = "Whitelist add activated changed moderator exemptions and rules together"

        bot.message_history.pop(1, None)
        members[1].roles = []
        server_path.write_bytes(original_server)
        await refresh()

        await send(2, 10, 20, 20)
        assert alerts[2].send.await_count == 0, "A local disable must override global enablement"
        assert 2 not in bot.message_history

        await send(1, 10)
        await send(3, 10)
        now += timedelta(seconds=1)
        await send(3, 10)
        alerts[3].send.assert_not_awaited()
        write_server(3, "flood_detection: {message_threshold: 2, time_window_seconds: 12}\n")
        now += timedelta(seconds=12)
        await refresh()
        assert set(bot.message_history) == {3}, "Use each guild's new window when pruning after reload"
        assert len(bot.message_history[3][members[3].id]) == 1
        await send(3, 20)
        assert alerts[3].send.await_args.kwargs["embed"].title == "🚨 Flood Detected"
        members[3].timeout.assert_awaited_once()

        await send(1, 10, 20)
        alerts[1].send.assert_not_awaited()
        await send(1, 20)
        assert alerts[1].send.await_args.kwargs["embed"].title == "🚨 Flood Detected"
        members[1].timeout.assert_awaited_once()

        global_path.write_text(defaults.replace("enabled: true", "enabled: false"), encoding="utf-8")
        write_server(2, "flood_detection: {enabled: true, channel_threshold: 1}\n")
        await refresh()
        await send(1, 10, 20, 20)
        alerts[1].send.assert_awaited_once()
        await send(2, 10, 10)
        alerts[2].send.assert_not_awaited()
        await send(2, 10)
        assert alerts[2].send.await_args.kwargs["embed"].title == "🚨 Flood Detected"
        members[2].timeout.assert_awaited_once()

        await send(2, 10, 10)
        now += timedelta(seconds=6)
        global_path.write_text(
            defaults.replace("enabled: true", "enabled: false").replace("time_window_seconds: 5", "time_window_seconds: 7")
            + "global_keywords:\n  bio_and_message_keywords:\n    simple_keywords: [review-keyword]\n",
            encoding="utf-8",
        )
        write_server(2, "flood_detection: {enabled: true, channel_threshold: 1, time_window_seconds: 90000000000000}\n")
        await refresh()
        await send(2, 10)
        assert alerts[2].send.await_count == 2, "An invalid local window must inherit the configured global window"
        await send(2, 10, content="review-keyword")
        assert alerts[2].send.await_args.kwargs["embed"].title == "🚨 Flagged Message"
        assert members[2].timeout.await_count == 3

        for invalid in (
            "time_window_seconds: -1, message_threshold: 0, channel_threshold: 0",
            "time_window_seconds: true, message_threshold: &toggle true, channel_threshold: *toggle",
        ):
            write_server(2, f"flood_detection: {{enabled: true, {invalid}}}\n")
            await refresh()
            bot.message_history.pop(2, None)
            alerts[2].send.reset_mock()
            await send(2, 10, 20)
            assert alerts[2].send.await_count == 0, "Invalid local thresholds must inherit the global limits"
            now += timedelta(seconds=6)
            await send(2, 20)
            alerts[2].send.assert_awaited_once()
            assert alerts[2].send.await_args.kwargs["embed"].title == "🚨 Flood Detected"
            await send(2, 10, 10, 10)
            alerts[2].send.assert_awaited_once()

        write_server(
            2, "roles: {moderator: [9]}\n"
            "keywords: {bio_and_message_keywords: {simple_keywords: [local-keyword]}}\n"
            "flood_detection: {enabled: true, time_window_seconds: null, channel_threshold: 1}\n",
        )
        await refresh()
        bot.message_history.pop(2, None)
        alerts[2].send.reset_mock()
        member = members[2]
        member.roles = [NS(id=9)]
        member.timeout.reset_mock()
        await send(2, 10, content="review-keyword")
        assert member.timeout.await_count == 0, "Invalid flood values must leave moderator exemptions intact"
        member.roles = []
        await send(2, 10, content="local-keyword")
        now += timedelta(seconds=6)
        await send(2, 10, 10)
        assert [call.kwargs["embed"].title for call in alerts[2].send.await_args_list] == [
            "🚨 Flagged Message", "🚨 Flood Detected",
        ]
        await send(2, 10)

        legacy_config = global_path.with_suffix(".json")
        legacy_keywords = global_path.with_name("keywords.json")
        missing_yaml = global_path.with_name("missing.yaml")
        with patch.object(dm, "GLOBAL_CONFIG_FILE", str(missing_yaml)), patch.object(
            dm, "LEGACY_CONFIG_FILE", str(legacy_config)
        ), patch.object(dm, "LEGACY_KEYWORDS_FILE", str(legacy_keywords)):
            matching_keywords = json.dumps({
                "global_keywords": {"bio_and_message_keywords": {"simple_keywords": ["legacy-keyword"]}},
            })
            legacy_guild = {"federated_guild_ids": [1], "action_alert_channels": {"1": 1}, "bot_owner_id": 77}
            old_policy, old_rules = bot.config, await dm.load_keywords()
            missing_yaml.mkdir()
            legacy_config.write_text(json.dumps({**legacy_guild, "bot_owner_id": 88}), encoding="utf-8")
            legacy_keywords.write_text(matching_keywords, encoding="utf-8")
            await refresh()
            assert bot.config is old_policy and await dm.load_keywords() is old_rules
            missing_yaml.rmdir()
            missing_yaml.write_text("last_review: 2026-02-31\n", encoding="utf-8")
            unused_server_path = servers / "archive.yaml"
            unused_server_path.mkdir()
            legacy_config.write_text(json.dumps({**legacy_guild, "whitelisted_user_ids": None}), encoding="utf-8")
            legacy_keywords.write_text(matching_keywords, encoding="utf-8")
            active_config = bot.config
            alerts[1].send.reset_mock()
            await refresh()
            assert bot.config is active_config
            server_path = servers / "1.yaml"
            original_server = server_path.read_bytes()
            event = interaction(bot)
            await ModCommands.add_bio_keyword.callback(ModCommands(bot), event, "legacy-added")
            assert event.followup.send.await_args.args[0].startswith("✅")
            assert server_path.read_bytes() == original_server
            assert "legacy-added" in legacy_keywords.read_text(encoding="utf-8")
            await send(1, 10, content="legacy-added")
            alerts[1].send.assert_awaited_once()
            assert alerts[1].send.await_args.kwargs["embed"].title == "🚨 Flagged Message"

            edited = copy.deepcopy((await dm.load_keywords())["per_server_keywords"]["1"])
            terms = edited["bio_and_message_keywords"]["simple_keywords"]
            terms.append("saved-local")
            await dm.save_keywords(edited, guild_id=1)
            terms.append("unsaved-local")
            active = (await dm.load_keywords())["per_server_keywords"]["1"]["bio_and_message_keywords"]["simple_keywords"]
            assert active == ["legacy-added", "saved-local"]

            reload_config = dm.reload_config

            def replace_legacy_rule(old, new):
                stat = legacy_keywords.stat()
                replacement = legacy_keywords.with_suffix(".next")
                replacement.write_bytes(legacy_keywords.read_bytes().replace(old, new))
                os.utime(replacement, ns=(stat.st_atime_ns, stat.st_mtime_ns))
                replacement.replace(legacy_keywords)

            async def replace_after_read():
                loaded = await reload_config()
                replace_legacy_rule(b"legacy-added", b"manual-added")
                return loaded

            event = interaction(bot)
            with patch.object(dm, "reload_config", side_effect=replace_after_read):
                await ModCommands.add_bio_keyword.callback(ModCommands(bot), event, "stale-edit")
            assert "keywords config changed" in event.followup.send.await_args.args[0]
            assert "manual-added" in legacy_keywords.read_text(encoding="utf-8")
            evidence["legacy_keyword_snapshot"] = "A timestamp-preserving replacement rejected a stale edit and the saved cache owned its rules"

            event = interaction(bot)
            with write_alongside_edit(lambda: replace_legacy_rule(b"manual-added", b"staged-added")):
                await ModCommands.add_bio_keyword.callback(ModCommands(bot), event, "staged-edit")
            assert "keywords config changed" in event.followup.send.await_args.args[0]
            assert "staged-added" in legacy_keywords.read_text(encoding="utf-8")
            assert not list(legacy_keywords.parent.glob(".antiscam-*"))
            evidence["keyword_commit_guard"] = "A change during serialization rejected the save and removed its temporary file"
            unused_server_path.rmdir()
            missing_yaml.unlink()

            disabled = {"enabled": "false", "message_threshold": 1, "channel_threshold": 1}
            boolean_counts = {"enabled": True, "message_threshold": True, "channel_threshold": True}
            for payload, keyword in (
                ({**legacy_guild, "federated_guild_ids": None}, "legacy-guild-list-keyword"),
                ({**legacy_guild, "flood_detection": None}, "legacy-flood-keyword"),
                ({**legacy_guild, "flood_detection": disabled}, "legacy-disabled-keyword"),
                ({**legacy_guild, "flood_detection": boolean_counts}, "legacy-boolean-keyword"),
            ):
                legacy_config.write_text(json.dumps(payload), encoding="utf-8")
                legacy_keywords.write_text(matching_keywords.replace("legacy-keyword", keyword), encoding="utf-8")
                alerts[1].send.reset_mock()
                await refresh()
                await send(1, 10, content=keyword)
                assert alerts[1].send.await_count == 1, keyword
                assert alerts[1].send.await_args.kwargs["embed"].title == "🚨 Flagged Message", keyword

            legacy_config.write_text(json.dumps({
                **legacy_guild,
                "flood_detection": {"enabled": True, "time_window_seconds": 5, "message_threshold": 2},
                "flood_detection_per_guild": {"1": {"enabled": True, "time_window_seconds": 90000000000000}},
            }), encoding="utf-8")
            legacy_keywords.write_text("{}", encoding="utf-8")
            bot.message_history.clear()
            alerts[1].send.reset_mock()
            await refresh()
            await send(1, 10)
            legacy_keywords.write_text(matching_keywords, encoding="utf-8")
            await refresh()
            await send(1, 20)
            await send(1, 20, content="legacy-keyword")
            assert [call.kwargs["embed"].title for call in alerts[1].send.await_args_list] == [
                "🚨 Flood Detected", "🚨 Flagged Message",
            ]

            add_global = OwnerCommands.add_global_bio_keyword
            original_keywords = legacy_keywords.read_bytes()
            pending = interaction(bot)
            with write_alongside_edit(lambda: legacy_config.write_text("{}", encoding="utf-8")):
                await add_global.callback(OwnerCommands(bot), pending, "staged legacy keyword")
            assert "keywords config changed" in pending.followup.send.await_args.args[0]
            assert legacy_keywords.read_bytes() == original_keywords
            assert not list(legacy_keywords.parent.glob(".antiscam-*"))
            evidence["legacy_keyword_authority_guard"] = "A federation change during staging blocked the keyword save"

            revoked_owner = interaction(bot)
            assert await add_global.checks[0](revoked_owner)
            await add_global.callback(OwnerCommands(bot), revoked_owner, "revoked legacy keyword")
            assert bot.config == {} and legacy_keywords.read_bytes() == original_keywords
            assert "only be used by the bot owner" in revoked_owner.followup.send.await_args.args[0]
            evidence["legacy_keyword_edit_permission"] = "A valid empty legacy config cleared the previous owner permission"

    evidence["flood_overrides"] = "Invalid flood values inherit defaults and preserve server roles, alerts, and keywords"
    evidence["legacy_flood_fallback"] = "Legacy flood value types, keyword refresh, and malformed config fallback verified"


async def verify_run_confirmations(evidence):
    await dm.init_db()
    await dm.db_add_ban(123, "Current", "Fixture ban", 1, "Test", 77, "2026-01-01")
    for command in (ModCommands.scanallmembers, OwnerCommands.zsync_origin_bans):
        for first in ("Confirm", "Cancel"):
            origin_sync = command is OwnerCommands.zsync_origin_bans
            if origin_sync:
                await dm.db_add_ban(456, "Withdrawn", "Fixture appeal", 1, "Test", 77, "2026-01-01")
            event = interaction()
            guild = event.guild
            guild.member_count = 1
            guild.fetch_ban = AsyncMock(side_effect=missing())
            guild.ban = AsyncMock()
            bot = NS(active_scans={}, config={}, get_guild={guild.id: guild}.get)
            event.channel = NS(send=AsyncMock(return_value=NS(edit=AsyncMock())))
            dispatched = []
            clicks = []

            async def prompt(*args, view, **kwargs):
                if origin_sync:
                    assert await dm.db_remove_ban(456)
                buttons = sorted(view.children, key=lambda button: not button.label.startswith(first))
                for button in buttons:
                    click = interaction()
                    click.data = {"custom_id": button.custom_id, "component_type": 2}
                    clicks.append(click)
                    dispatched.append(view._dispatch_item(button, click))
                assert all(dispatched)

            event.response.send_message.side_effect = prompt
            event.followup.send.side_effect = prompt
            with patch("screening_handler.run_full_scan", new_callable=AsyncMock) as scan:
                if command is ModCommands.scanallmembers:
                    await command.callback(ModCommands(bot), event)
                else:
                    await command.callback(OwnerCommands(bot), event)
                await asyncio.gather(*dispatched, *bot.active_scans.values())

            assert scan.await_count + guild.ban.await_count == (first == "Confirm")
            if origin_sync and first == "Confirm":
                assert guild.ban.await_args.args[0].id == 123
                assert guild.ban.await_args.kwargs["reason"].endswith("Fixture ban")
            clicks[0].response.edit_message.assert_awaited_once()
            clicks[1].response.edit_message.assert_not_awaited()
            clicks[1].response.send_message.assert_awaited_once_with("This confirmation is already closed.", ephemeral=True)

    evidence["run_confirmations"] = "Queued Confirm and Cancel clicks preserved the first action for scans and origin syncs"
    evidence["origin_sync_revision"] = "Origin sync skipped the ban withdrawn while confirmation was open"


async def verify_onboarding_cancellation(evidence):
    begin, cancel = interaction(), interaction()
    begin.channel = NS(send=AsyncMock(return_value=NS(edit=AsyncMock())))
    begin.message = NS(edit=AsyncMock())
    bot = NS(active_onboarding=set())
    view = OnboardView(bot, begin.user)
    begin_button, cancel_button = view.children
    for event, button in ((begin, begin_button), (cancel, cancel_button)):
        event.data = {"custom_id": button.custom_id, "component_type": 2}

    reading_status, release_status = asyncio.Event(), asyncio.Event()

    async def load_status():
        reading_status.set()
        await release_status.wait()
        return {"synced_guild_ids": []}

    with patch("ui.views.check_moderator", new_callable=AsyncMock, return_value=True), patch.object(
        dm, "load_sync_status", side_effect=load_status
    ), patch("utils.onboarding.run_onboarding", new_callable=AsyncMock, return_value={}) as run:
        task = view._dispatch_item(begin_button, begin)
        await asyncio.wait_for(reading_status.wait(), timeout=1)
        await view._dispatch_item(cancel_button, cancel)
        release_status.set()
        await task
        run.assert_not_awaited()

    cancel.response.edit_message.assert_awaited_once_with(content="Onboarding cancelled.", view=view, embed=None)
    assert not bot.active_onboarding
    evidence["onboarding_cancel"] = "Cancellation during the status read prevented onboarding and released the reservation"


async def verify_public_stats(root, evidence):
    socket_path = root / 'public-stats.sock'
    stats_path = root / 'public-stats-fixture.json'
    with patch.object(dm, 'DB_FILE', str(root / 'public #stats.db')), patch.object(dm, 'FED_STATS_FILE', str(stats_path)):
        await dm.init_db()
        await dm.db_add_ban(11, 'private name', 'private reason', 1, 'community', 99, '2026-01-01')
        await dm.update_fed_stats(1, [2])
        await dm.update_fed_stats(1, [], unban=True)
        await dm.update_fed_stats(2, [])  # Test guild, excluded even if federated.
        await dm.update_fed_stats(3, [])  # Former community, retained in the lifetime total.
        with patch.dict(os.environ, PUBLIC_STATS_SOCKET='', PUBLIC_STATS_EXCLUDE_GUILD_IDS='002'):
            async with commands.Bot(command_prefix='!', intents=discord.Intents.default()) as bot:
                await bot.load_extension('cogs.public_stats')
                assert not socket_path.exists()
                await bot.unload_extension('cogs.public_stats')
                bot.config = {'federated_guild_ids': [1, 2, 3]}
                bot.get_guild = {1: NS(), 2: NS(), 4: NS()}.get
                bot.is_ready = Mock(return_value=False)
                with socket.socket(socket.AF_UNIX) as stale:
                    stale.bind(str(socket_path))
                os.environ['PUBLIC_STATS_SOCKET'] = str(socket_path)
                await bot.load_extension('cogs.public_stats')
                async with commands.Bot(command_prefix='!', intents=discord.Intents.default()) as contender:
                    try:
                        await contender.load_extension('cogs.public_stats')
                    except commands.ExtensionFailed as error:
                        assert isinstance(error.original, BlockingIOError)
                    else:
                        raise AssertionError('The second stats instance acquired the live socket')
                async with aiohttp.ClientSession(connector=aiohttp.UnixConnector(path=str(socket_path))) as session:
                    async with session.get('http://localhost/stats') as response:
                        assert response.status == 503
                    bot.is_ready.return_value = True
                    async with session.get('http://localhost/stats') as response:
                        assert response.status == 200 and response.headers['Cache-Control'] == 'no-store'
                        first = await response.json()
                    assert datetime.fromisoformat(first.pop('updated_at')).utcoffset() == timedelta(0)
                    assert first == {'participating_communities': 1, 'active_bans': 1, 'federated_bans_initiated': 2}

                    bot.config['federated_guild_ids'].append(4)
                    await dm.db_bulk_import_bans([('22', 'import', 'reason', 0, 'external', 0, '2026-01-01', None)])
                    await dm.update_fed_stats(4, [])
                    async with session.get('http://localhost/stats') as response:
                        updated = await response.json()
                    updated.pop('updated_at')
                    assert updated == {'participating_communities': 2, 'active_bans': 2, 'federated_bans_initiated': 3}
                    async with session.post('http://localhost/stats') as response:
                        assert response.status == 405
                    async with session.get('http://localhost/data/stats.json') as response:
                        assert response.status == 404
                    missing_db = root / 'missing.db'
                    with patch.object(dm, 'DB_FILE', str(missing_db)):
                        async with session.get('http://localhost/stats') as response:
                            assert response.status == 500
                    assert not missing_db.exists()
                    stats_path.write_text('{', encoding='utf-8')
                    async with session.get('http://localhost/stats') as response:
                        assert response.status == 500
        assert not socket_path.exists()
    evidence['public_stats'] = {'initial': first, 'updated': updated, 'private_read_only_socket': 'passed'}


async def verify(root, evidence):
    await dm.init_db()
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    global_path.write_text('federated_guild_ids: [1, 2]\nglobal_keywords: {suspicious_identity_tags: [HELP]}\n')
    server1 = Path(dm.SERVERS_CONFIG_DIR)/'1.yaml'
    server2 = Path(dm.SERVERS_CONFIG_DIR)/'2.yaml'
    server1.write_text('guild_id: 1\nname: Test\nchannels:\n  action_alert: 123\nroles:\n  moderator: [9]\nkeywords: {}\n')
    server2.write_text('guild_id: 2\nname: Other\nkeywords: {}\n')
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in (global_path, server2)}
    event = interaction()
    await ModCommands.add_bio_keyword.callback(ModCommands(NS()), event, 'spam')
    for p, original in before.items():
        assert (p.read_bytes(), p.stat().st_mtime_ns) == original
    assert YAML().load(server1)['channels']['action_alert'] == 123
    proposed = copy.deepcopy((await dm.load_keywords())['per_server_keywords']['1'])
    proposed['bio_and_message_keywords']['simple_keywords'].append('not saved')
    old = server1.read_bytes()
    with patch.object(dm.os, 'replace', side_effect=OSError('simulated disk failure')):
        try:
            await dm.save_keywords(proposed, guild_id=1)
        except OSError:
            pass
        else:
            raise AssertionError('failed write did not fail')
    assert server1.read_bytes() == old
    assert 'not saved' not in (await dm.load_keywords())['per_server_keywords']['1']['bio_and_message_keywords']['simple_keywords']
    assert sorted(p.name for p in server1.parent.iterdir()) == ['1.yaml', '2.yaml']
    global_edit = copy.deepcopy((await dm.load_keywords())['global_keywords'])
    global_edit['username_keywords']['substring'].append('global-spam')
    await dm.save_keywords(global_edit)
    assert server1.read_bytes() == old
    evidence['scoped_saves'] = 'local/global edits touch only their own file; failed replace retains file/cache; no temp leftovers'
    await verify_screening_events(evidence)

    edit = interaction()
    mod_commands = ModCommands(NS())
    for pattern in ("before", "target", "after"):
        await ModCommands.add_local_regex.callback(mod_commands, interaction(), pattern)
    await ModCommands.edit_local_regex_by_id.callback(mod_commands, edit, 2, "replacement")
    edit_view = edit.followup.send.await_args.kwargs["view"]
    await ModCommands.remove_local_regex_by_id.callback(mod_commands, interaction(), 1)
    await edit_view.confirm.callback(edit)
    rules = (await dm.load_keywords())["per_server_keywords"]["1"]["bio_and_message_keywords"]
    assert rules["regex_patterns"] == ["target", "after"]
    assert "changed after the preview" in edit.followup.send.await_args.args[0]
    fresh = interaction()
    await ModCommands.edit_local_regex_by_id.callback(mod_commands, fresh, 2, "replacement")
    await fresh.followup.send.await_args.kwargs["view"].confirm.callback(fresh)
    rules = (await dm.load_keywords())["per_server_keywords"]["1"]["bio_and_message_keywords"]
    assert rules["regex_patterns"] == ["target", "replacement"]

    revoked = interaction()
    await ModCommands.edit_local_regex_by_id.callback(mod_commands, revoked, 2, "revoked replacement")
    revoked_view = revoked.followup.send.await_args.kwargs["view"]
    server_before = server1.read_bytes()
    revoked_server = server_before.replace(b"moderator: [9]", b"moderator: [8]")
    server1.write_bytes(revoked_server)
    await revoked_view.confirm.callback(revoked)
    assert "required role" in revoked.followup.send.await_args.args[0]
    assert server1.read_bytes() == revoked_server
    server1.write_bytes(server_before)
    await dm.reload_config()
    evidence["regex_confirmation"] = "Changed entry refused, authorized edit applied, revoked moderator denied"

    keywords = copy.deepcopy(await dm.load_keywords())
    keywords['per_server_keywords']['1']['bio_and_message_keywords']['regex_patterns'] = ['example'+str(i)+'x'*120 for i in range(80)]
    await dm.save_keywords(keywords['per_server_keywords']['1'], guild_id=1)
    listing = interaction()
    await ModCommands.list_keywords.callback(ModCommands(NS()), listing)
    view = listing.followup.send.await_args.kwargs['view']
    output = []
    for page in range(view.total_pages):
        view.current_page = page
        embed = await view.create_embed()
        valid_embed(embed)
        output.append(embed.description)
    from utils.command_helpers import format_keyword_list
    expected_listing = (format_keyword_list(keywords['per_server_keywords']['1'], '🔑 Local Keywords for this Server')
                        + format_keyword_list(keywords['global_keywords'], '🌍 Global Keywords (Applied to all Servers)'))
    assert ''.join(output) == expected_listing
    assert not await view.interaction_check(NS(user=NS(id=78), response=NS(send_message=AsyncMock())))

    await dm.db_bulk_import_bans([(str(i), 'matching', 'reason '*1000, 1, 'origin', 77, '2026-01-01', None) for i in range(1000, 1017)])
    lookup = interaction()
    await ModCommands.lookup.callback(ModCommands(NS()), lookup, 'matching')
    pager = lookup.followup.send.await_args.kwargs['view']
    seen = []
    for page in range(pager.total_pages):
        pager.current_page = page
        embed = await pager.create_embed()
        valid_embed(embed)
        seen.extend(uid for uid, _ in pager.results)
        assert len(pager.results) <= 5
    assert len(seen) == len(set(seen)) == 17
    next_event = interaction()
    pager.current_page = 0
    await pager.next_button.callback(next_event)
    next_event.response.defer.assert_awaited_once()
    assert pager.current_page == 1
    for uid in range(1006, 1017):
        await dm.db_remove_ban(uid)
    pager.current_page = 3
    original_search = dm.db_search_bans
    search_calls = []
    async def shrinking_search(*args, **kwargs):
        result = await original_search(*args, **kwargs)
        search_calls.append(kwargs['offset'])
        if len(search_calls) == 1:
            await dm.db_remove_ban(1005)
        return result
    with patch.object(dm, 'db_search_bans', side_effect=shrinking_search):
        stale_page = await pager.create_embed()
    valid_embed(stale_page)
    assert len(search_calls) == 1
    assert pager.current_page == 1 and pager.total_pages == 2
    assert [uid for uid, _ in pager.results] == ['1005']
    assert 'Found **6**' in stale_page.description
    refreshed_page = await pager.create_embed()
    valid_embed(refreshed_page)
    assert pager.current_page == 0 and pager.total_pages == 1
    assert len(pager.results) == 5 and 'Found **5**' in refreshed_page.description
    evidence['lookup_shrink'] = 'single-snapshot last-page clamp; subsequent deletion correctly reflected on refresh'
    pager.current_page = 3
    async with dm.aiosqlite.connect(dm.DB_FILE) as db:
        await db.execute("DELETE FROM bans WHERE username = 'matching'")
        await db.commit()
    valid_embed(await pager.create_embed())
    assert not pager.results and pager.current_page == 0
    exact = LookupPaginatorView(author=lookup.user, query='missing')
    valid_embed(await exact.create_embed())
    evidence['ui_pagination'] = {'keyword_pages': view.total_pages, 'lookup_records': len(seen), 'page_size': 5, 'limits_and_empty_navigation': 'passed'}

    detail_reason = 'Ordinary prefix. ' + 'x'*450 + ' CRITICAL_EVIDENCE_AT_END'
    await dm.db_add_ban(444, 'detail target', detail_reason, 1, 'origin', 77, '2026-01-01')
    detail = LookupPaginatorView(author=lookup.user, query='444')
    detail_embed = await detail.create_embed()
    valid_embed(detail_embed)
    assert detail_reason in detail_embed.description
    very_long_reason = 'complete evidence '*700 + ' END_OF_FULL_RECORD'
    await dm.db_add_ban(445, 'detail target', very_long_reason, 1, 'origin', 77, '2026-01-01')
    long_detail = LookupPaginatorView(author=lookup.user, query='445')
    await long_detail.create_embed()
    complete = []
    for page in range(long_detail.total_pages):
        long_detail.current_page = page
        embed = await long_detail.create_embed()
        valid_embed(embed)
        complete.append(embed.description)
    assert very_long_reason in ''.join(complete)
    search = LookupPaginatorView(author=lookup.user, query='detail target')
    snippet = await search.create_embed()
    valid_embed(snippet)
    assert '…' in snippet.description and '/lookup' in snippet.description
    evidence['lookup_evidence'] = {'full_short_record': True, 'full_long_record_pages': long_detail.total_pages, 'marked_snippets': True}

    # A committed concurrent writer must not split the count and row snapshots.
    async with dm.aiosqlite.connect(dm.DB_FILE) as db:
        await db.execute('PRAGMA journal_mode=WAL')
    original_execute = dm.aiosqlite.Connection.execute
    class ConcurrentInsert:
        def __init__(self, result):
            self.result = result
        async def __aenter__(self):
            return await self.result.__aenter__()
        async def __aexit__(self, *args):
            await self.result.__aexit__(*args)
            await dm.db_add_ban(446, 'snapshot-race', 'concurrent insert', 1, 'origin', 77, '2026-01-01')
    def execute(connection, sql, parameters=None):
        result = original_execute(connection, sql, parameters)
        return ConcurrentInsert(result) if sql.startswith('SELECT COUNT(*) FROM bans WHERE') else result
    with patch.object(dm.aiosqlite.Connection, 'execute', execute):
        page_rows, match_count = await dm.db_search_bans('snapshot-race')
    assert match_count == 0 and page_rows == []
    page_rows, match_count = await dm.db_search_bans('snapshot-race')
    assert match_count == len(page_rows) == 1
    evidence['lookup_snapshot'] = 'concurrent insert invisible to both count and page; visible to the next request'


    await dm.db_add_ban(11, 'remove', 'original', 1, 'test', 77, '2026-01-01')
    blocked, release = asyncio.Event(), asyncio.Event()
    async def unban(*args, **kwargs):
        blocked.set()
        await release.wait()
    async def fetch_ban(user):
        if user.id in (22, 33, 44):
            raise missing()
        return NS(reason='existing')
    guild = NS(id=1, name='Test', fetch_ban=fetch_ban, ban=AsyncMock(), unban=unban)
    bot = NS(config={'federated_guild_ids': [1]}, get_guild=lambda gid: guild,
             get_channel=lambda cid: None, federation_semaphore=asyncio.Semaphore(2))
    mod = lookup.user
    task = asyncio.create_task(process_federated_unban(bot, guild, NS(id=11, name='remove'), mod, 'test', True))
    await asyncio.wait_for(blocked.wait(), 2)
    await process_federated_ban(bot, guild, NS(id=22, name='add'), mod, 'test', {}, True)
    release.set()
    await asyncio.wait_for(task, 2)
    stats = await dm.load_fed_stats()
    assert stats['global']['total_federated_actions_lifetime'] == 2
    assert stats['1']['bans_initiated_lifetime'] == stats['1']['unbans_initiated_lifetime'] == 1
    assert stats['1']['bans_received_lifetime'] == 0
    evidence['stats_race'] = stats
    previous_stats = Path(dm.FED_STATS_FILE).read_bytes()
    with patch.object(dm.os, 'replace', side_effect=OSError('simulated stats disk failure')):
        result = await process_federated_ban(bot, guild, NS(id=33, name='still enforced'), mod, 'test', {}, True)
    assert result.applied == {1} and 'statistics' in result.warning
    assert await dm.db_get_ban(33)
    assert Path(dm.FED_STATS_FILE).read_bytes() == previous_stats
    assert not list(root.glob('.antiscam-*'))
    evidence['stats_write_failure'] = 'enforcement retained; previous stats retained; no temporary files'

    notice_started, release_notice = asyncio.Event(), asyncio.Event()

    async def delayed_ban_notice(*, embed, **_kwargs):
        if embed.title == "🛡️ Federated Ban Received":
            notice_started.set()
            await release_notice.wait()

    bot.config["federation_notice_channels"] = {"1": 123}
    bot.get_channel = {123: NS(send=delayed_ban_notice)}.get
    reversed_user = NS(id=44, name="reversed")
    banning = asyncio.create_task(process_federated_ban(
        bot, guild, reversed_user, mod, "test", {"name": "Reason", "value": "test"}, True,
    ))
    try:
        await asyncio.wait_for(notice_started.wait(), 2)
        assert await asyncio.wait_for(process_federated_unban(bot, guild, reversed_user, mod, "test", True), 2)
    finally:
        release_notice.set()
        await asyncio.wait_for(banning, 2)
    assert (await dm.load_fed_stats())["1"]["bans_received_lifetime"] == 0
    evidence["stalled_notice"] = "Unban and statistics completed in action order while ban notice delivery was stalled"

    await verify_moderation_events(evidence)

    # Real local HTTP response streaming, duplicate IDs and existing evidence in real SQLite.
    imported = {'requests': 0, 'mode': 'normal'}
    async def listing(_request):
        if imported['mode'] == 'unavailable':
            return web.Response(status=404)
        if imported['mode'] == 'empty':
            return web.json_response([])
        return web.json_response([{'name': 'master_part_a.jsonl', 'path': 'master_part_a.jsonl'},
                                  {'name': 'master_part_b.jsonl', 'path': 'master_part_b.jsonl'}])
    async def raw(request):
        imported['requests'] += 1
        if request.match_info['file'] == 'master_part_b.jsonl':
            return web.Response(status=404)
        if imported['mode'] == 'oversized':
            return web.Response(body=b'x'*300000)
        if imported['mode'] == 'disconnect':
            response = web.StreamResponse(headers={'Content-Length': '100000'})
            await response.prepare(request)
            for uid in range(3000, 3004):
                await response.write((json.dumps({'user_id': uid})+'\n').encode())
                await asyncio.sleep(0.01)
            request.transport.close()
            return response
        response = web.StreamResponse()
        await response.prepare(request)
        payload = [{'user_id': 22, 'username': 'do not overwrite'}, {'user_id': 555}, {'user_id': 666, 'bot': True}]
        payload += [{'user_id': i, 'username': 'external'} for i in range(2000, 2007)]*2
        content = ('\n'.join(json.dumps(p) for p in payload)+'\ninvalid json\n{"user_id":"bad"}\n').encode()
        for start in range(0, len(content), 7):
            await response.write(content[start:start+7])
        await response.write_eof()
        return response
    app = web.Application()
    app.router.add_get('/listing', listing)
    app.router.add_get('/raw/{file}', raw)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    real_session = aiohttp.ClientSession
    class LocalSession:
        def __init__(self, **kwargs):
            self.inner = real_session(**kwargs)
        async def __aenter__(self):
            return self
        async def __aexit__(self, *args):
            await self.inner.close()
        def get(self, url):
            parts = urlsplit(url)
            route = '/listing' if parts.netloc == 'api.github.com' else '/raw/'+parts.path.rsplit('/', 1)[-1]
            return self.inner.get(f'http://127.0.0.1:{port}'+route)
    report = NS(send=AsyncMock())
    notice = NS(send=AsyncMock())
    sync_bot = NS(config={'log_channel_id': 1, 'whitelisted_user_ids': [555]},
                  get_channel={1: report, bg.CHANNEL_ID_TO_SEND: notice}.get)
    sync = bg.BackgroundTasks(sync_bot).sync_external_bans
    try:
        with patch.object(bg, 'GITHUB_TOKEN', 'local-test'), patch.object(bg.aiohttp, 'ClientSession', LocalSession), patch.object(bg, 'IMPORT_BATCH_SIZE', 3):
            count_before = await dm.db_get_ban_count()
            original = await dm.db_get_ban(22)
            await sync()
            assert await dm.db_get_ban_count() == count_before+7
            assert await dm.db_get_ban(22) == original
            assert not await dm.db_get_ban(555) and not await dm.db_get_ban(666)
            assert 'Partial' in report.send.await_args.kwargs['embed'].title
            notice.send.assert_awaited_once()
            assert notice.send.await_args.args[0].startswith(f'<@{bg.USER_ID_TO_PING}> ')
            await sync()
            assert await dm.db_get_ban_count() == count_before+7
            assert '**New Users Added:** `0`' in report.send.await_args.kwargs['embed'].description
            notice.send.assert_awaited_once()
            imported['mode'] = 'disconnect'
            count_before_disconnect = await dm.db_get_ban_count()
            await sync()
            added_prefix = await dm.db_get_ban_count() - count_before_disconnect
            assert 3 <= added_prefix <= 4
            disconnected_report = report.send.await_args.kwargs['embed']
            assert 'Partial' in disconnected_report.title
            assert f'**New Users Added:** `{added_prefix}`' in disconnected_report.description
            for mode in ('oversized', 'unavailable', 'empty'):
                imported['mode'] = mode
                before_failed = await dm.db_get_ban_count()
                await sync()
                assert await dm.db_get_ban_count() == before_failed
                assert 'Failed' in report.send.await_args.kwargs['embed'].title
            imported['mode'] = 'normal'
            await sync()
            assert await dm.db_get_ban_count() == count_before_disconnect+added_prefix
            assert notice.send.await_count == 2
            # A later SQLite failure must report already-committed rows accurately.
            async with dm.aiosqlite.connect(dm.DB_FILE) as db:
                await db.execute("DELETE FROM bans WHERE user_id >= '2000' AND user_id <= '2006'")
                await db.commit()
            real_import = dm.db_bulk_import_bans
            flushes = []
            async def fail_second_batch(rows):
                flushes.append(len(rows))
                if len(flushes) == 2:
                    raise OSError('simulated second-batch disk failure')
                return await real_import(rows)
            before_failure = await dm.db_get_ban_count()
            with patch.object(dm, 'db_bulk_import_bans', fail_second_batch):
                await sync()
            committed = await dm.db_get_ban_count() - before_failure
            assert committed > 0 and max(flushes) <= 3
            failed_report = report.send.await_args.kwargs['embed']
            assert 'Failed' in failed_report.title
            assert f'New users already added: {committed}' in failed_report.description
            assert all(field.name != 'New Total Bans' for field in failed_report.fields)
            assert notice.send.await_count == 3
    finally:
        await runner.cleanup()
    evidence['streaming_import'] = {'new_unique_records': 7, 'batch_size': 3, 'http_requests': imported['requests'], 'retry_evidence_and_exemptions': 'passed', 'disconnect_durable_prefix': added_prefix, 'oversized_line_missing_and_empty_source': 'passed', 'batch_failure_committed_additions': committed, 'observed_batch_sizes': flushes}


    await verify_bulk_transport_recovery(evidence)
    await verify_flood_overrides(evidence)
    with patch.object(dm, "DB_FILE", str(root / "origin-sync.db")):
        await verify_run_confirmations(evidence)
    await verify_onboarding_cancellation(evidence)
    await verify_public_stats(root, evidence)


async def main(artifact):
    sources = (
        "data_manager.py", "ui/views.py", "cogs/background_tasks.py", "cogs/event_listeners.py", "screening_handler.py",
        "utils/federation_handler.py", "utils/command_helpers.py", "utils/helpers.py", "cogs/mod_commands.py", "cogs/public_stats.py",
        "cogs/owner_commands.py", "utils/checks.py", "antiscam.py", "config.py",
        "tests/e2e/verify_tightening.py",
    )
    evidence = {
        "source_sha256": {path: hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in sources},
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "transport": "local HTTP, simulated Discord, temporary real SQLite/YAML",
    }
    try:
        with tempfile.TemporaryDirectory(prefix='antiscam-e2e-') as directory, ExitStack() as stack:
            root = Path(directory)
            for name, value in {'DATA_DIR': str(root), 'DB_FILE': str(root/'bans.db'), 'GLOBAL_CONFIG_FILE': str(root/'global.yaml'),
                                'SERVERS_CONFIG_DIR': str(root/'servers'), 'FED_STATS_FILE': str(root/'stats.json'),
                                'LEGACY_CONFIG_FILE': str(root/'config.json'), 'LEGACY_KEYWORDS_FILE': str(root/'keywords.json'),
                                '_config_cache': None, '_keywords_cache': None, '_config_cache_mtime': None, '_keywords_cache_mtime': None}.items():
                stack.enter_context(patch.object(dm, name, value))
            await verify(root, evidence)
        evidence['passed'] = True
    except Exception as exc:
        evidence['passed'] = False
        evidence['failure'] = f'{type(exc).__name__}: {exc}'
        raise
    finally:
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_text(json.dumps(evidence, indent=2)+'\n')
        print('Verification artifact:', artifact)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    asyncio.run(main(parser.parse_args().artifact))
