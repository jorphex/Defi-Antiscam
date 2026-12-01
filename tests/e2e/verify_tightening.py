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
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import aiohttp
from aiohttp import web
import discord
import data_manager as dm
from cogs import background_tasks as bg
from cogs.event_listeners import EventListeners
from cogs.mod_commands import ModCommands
from cogs.owner_commands import OwnerCommands
from screening_handler import run_full_scan
from ui.views import LookupPaginatorView, OnboardView
from utils.federation_handler import process_federated_ban, process_federated_unban


def missing():
    return discord.NotFound(NS(status=404, reason='not found'), {'message': 'not found', 'code': 10026})


def interaction():
    return NS(user=NS(id=77, name='moderator', mention='<@77>'), guild=NS(id=1, name='Test'),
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


async def verify_moderation_events(evidence):
    moderator = NS(id=77, name="mod", mention="<@77>", roles=[NS(id=9)], bot=False)
    target = NS(id=987, name="target", bot=False)

    async def fetch_member(user_id):
        if user_id == moderator.id:
            return moderator
        raise missing()

    guild = NS(id=1, name="Test", get_member=lambda _uid: None, fetch_member=fetch_member,
               fetch_ban=AsyncMock(side_effect=missing()), ban=AsyncMock(), unban=AsyncMock(side_effect=missing()))
    partner = NS(id=2, name="Partner", fetch_member=fetch_member,
                 fetch_ban=AsyncMock(side_effect=missing()), ban=AsyncMock(), unban=AsyncMock())
    dispatched = Mock()
    state = NS(_get_guild=lambda _guild_id: guild, _users={}, dispatch=dispatched)
    guild._state = state
    bot = NS(config={"federated_guild_ids": [1, 2], "moderator_roles_per_guild": {"1": [9]}},
             get_guild={1: guild, 2: partner}.get, get_channel=lambda _channel_id: None,
             user=NS(id=55, name="bot"), fetch_user=AsyncMock(return_value=target),
             federation_semaphore=asyncio.Semaphore(1))
    cog = EventListeners(bot)

    async def audit(action, user, reason):
        discord.state.ConnectionState.parse_guild_audit_log_entry_create(state, {
            "guild_id": "1", "id": "123", "target_id": str(target.id), "action_type": action.value,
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
    await asyncio.gather(*(audit(discord.AuditLogAction.unban, moderator, "Approved appeal") for _ in range(2)))
    bot.fetch_user.assert_not_awaited()
    partner.unban.assert_awaited_once()
    assert partner.unban.await_args.args[0].id == target.id
    assert await dm.db_get_ban(target.id) is None
    evidence["audit_events"] = "Local unbans preserved the master ban, uncached global unban propagated once by ID"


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
    bot = NS(
        config={
            "federated_guild_ids": [1], "action_alert_channels": {"1": 9},
            "flood_detection": {"enabled": True, "message_threshold": 2, "channel_threshold": 2},
        },
        get_channel={9: alert_channel, 10: foreign_channel}.get, fetch_user=AsyncMock(return_value=NS(bio=None)),
        llm_client=None, message_history={}, bio_check_cache={}, scam_server_ids=[5], suspicious_identity_tags=[],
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
    guild.fetch_member.return_value = author
    author.primary_guild = discord.PrimaryGuild(state=None, data=badge)
    bot.fetch_user.return_value = discord_user(author)
    await cog.on_member_join(author)
    alert_channel.send.assert_awaited_once()
    assert alert_channel.send.await_args.kwargs["embed"].title == "🚨 Flagged User (Malicious Server Badge)"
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
    scan = interaction()
    scan.guild = guild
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


async def verify_bulk_transport_recovery(evidence):
    origin = NS(
        id=1, name="Origin", get_channel=lambda _channel_id: None,
        kick=AsyncMock(side_effect=[aiohttp.ClientConnectionError("Kick response unavailable"), None]),
        unban=AsyncMock(side_effect=aiohttp.ClientConnectionError("Unban response unavailable")),
    )
    partner = NS(id=2, name="Partner", unban=AsyncMock())
    bot = NS(config=dm.load_federation_config(), user=NS(id=55), get_guild={1: origin, 2: partner}.get)
    cog = ModCommands(bot)

    event = interaction()
    event.guild = origin
    await ModCommands.mass_kick.callback(cog, event, "111, 222", "Review fixture")
    await event.response.send_message.await_args.kwargs["view"].confirm.callback(event)
    assert [call.args[0].id for call in origin.kick.await_args_list] == [111, 222]
    summary = event.followup.send.await_args.kwargs["embed"]
    fields = {field.name: field.value for field in summary.fields}
    assert fields["Successfully Kicked"] == fields["Failed"] == "**1**"

    await dm.db_add_ban(333, "target", "Original reason", 1, origin.name, 77, "2026-01-01")
    event = interaction()
    event.guild = origin
    await ModCommands.whitelist_add.callback(cog, event, "333")
    origin.unban.assert_awaited_once()
    partner.unban.assert_awaited_once()
    assert partner.unban.await_args.args[0].id == 333
    assert await dm.db_get_ban(333) is None and dm.is_user_whitelisted(333, bot.config)
    assert "Federated unbans applied: **1**" in event.followup.send.await_args.args[0]
    evidence["bulk_transport_recovery"] = "Mass kick and whitelist unban continued after transport errors without replay"


async def verify_flood_overrides(evidence):
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    servers = Path(dm.SERVERS_CONFIG_DIR)
    defaults = (
        "defaults:\n  flood_detection:\n    enabled: true\n"
        "    time_window_seconds: 5\n    message_threshold: 3\n    channel_threshold: 2\n"
    )
    global_path.write_text(defaults, encoding="utf-8")

    def write_server(guild_id, flood=""):
        config = f"guild_id: {guild_id}\nchannels:\n  action_alert: {guild_id}\n"
        (servers / f"{guild_id}.yaml").write_text(config + flood, encoding="utf-8")

    write_server(1)
    write_server(2, "flood_detection: {enabled: false}\n")
    write_server(3, "flood_detection: {message_threshold: 2}\n")
    now = datetime.now(timezone.utc)
    bot = NS(config=dm.load_federation_config(refresh=True), message_history={}, bio_check_cache={},
             fetch_user=AsyncMock(return_value=NS(bio=None)), llm_client=None)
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

        legacy_config = global_path.with_suffix(".json")
        legacy_keywords = global_path.with_name("keywords.json")
        with patch.object(dm, "GLOBAL_CONFIG_FILE", str(global_path.with_name("missing.yaml"))), patch.object(
            dm, "LEGACY_CONFIG_FILE", str(legacy_config)
        ), patch.object(dm, "LEGACY_KEYWORDS_FILE", str(legacy_keywords)):
            for override_map in (None, {"1": {"enabled": True, "time_window_seconds": 90000000000000}}):
                legacy_config.write_text(json.dumps({
                    "federated_guild_ids": [1], "action_alert_channels": {"1": 1},
                    "flood_detection": {"enabled": True, "time_window_seconds": 5, "message_threshold": 2},
                    "flood_detection_per_guild": override_map,
                }), encoding="utf-8")
                legacy_keywords.write_text("{}", encoding="utf-8")
                bot.message_history.clear()
                alerts[1].send.reset_mock()
                await refresh()
                await send(1, 10)
                legacy_keywords.write_text(json.dumps({
                    "global_keywords": {"bio_and_message_keywords": {"simple_keywords": ["legacy-keyword"]}},
                }), encoding="utf-8")
                await refresh()
                await send(1, 20)
                await send(1, 20, content="legacy-keyword")
                assert [call.kwargs["embed"].title for call in alerts[1].send.await_args_list] == [
                    "🚨 Flood Detected", "🚨 Flagged Message",
                ]

    evidence["flood_overrides"] = "Guild enablement, inherited thresholds, pruning, and invalid window fallback verified"
    evidence["legacy_flood_fallback"] = "Global flood detection and keyword refresh worked with null and oversized legacy maps"


async def verify_run_confirmations(evidence):
    for command in (ModCommands.scanallmembers, OwnerCommands.zsync_origin_bans):
        for first in ("Confirm", "Cancel"):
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
                buttons = sorted(view.children, key=lambda button: not button.label.startswith(first))
                for button in buttons:
                    click = interaction()
                    click.data = {"custom_id": button.custom_id, "component_type": 2}
                    clicks.append(click)
                    dispatched.append(view._dispatch_item(button, click))
                assert all(dispatched)

            event.response.send_message.side_effect = prompt
            event.followup.send.side_effect = prompt
            with patch("screening_handler.run_full_scan", new_callable=AsyncMock) as scan, patch.object(
                dm, "db_get_all_bans", new_callable=AsyncMock, return_value={"123": {"origin_guild_id": guild.id}}
            ):
                if command is ModCommands.scanallmembers:
                    await command.callback(ModCommands(bot), event)
                else:
                    await command.callback(OwnerCommands(bot), event)
                await asyncio.gather(*dispatched, *bot.active_scans.values())

            assert scan.await_count + guild.ban.await_count == (first == "Confirm")
            clicks[0].response.edit_message.assert_awaited_once()
            clicks[1].response.edit_message.assert_not_awaited()
            clicks[1].response.send_message.assert_awaited_once_with("This confirmation is already closed.", ephemeral=True)

    evidence["run_confirmations"] = "Queued Confirm and Cancel clicks preserved the first action for scans and origin syncs"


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


async def verify(root, evidence):
    await dm.init_db()
    global_path = Path(dm.GLOBAL_CONFIG_FILE)
    global_path.write_text('federated_guild_ids: [1, 2]\nglobal_keywords: {}\n')
    server1 = Path(dm.SERVERS_CONFIG_DIR)/'1.yaml'
    server2 = Path(dm.SERVERS_CONFIG_DIR)/'2.yaml'
    server1.write_text('guild_id: 1\nname: Test\nchannels:\n  action_alert: 123\nkeywords: {}\n')
    server2.write_text('guild_id: 2\nname: Other\nkeywords: {}\n')
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in (global_path, server2)}
    event = interaction()
    await ModCommands.add_bio_keyword.callback(ModCommands(NS()), event, 'spam')
    for p, original in before.items():
        assert (p.read_bytes(), p.stat().st_mtime_ns) == original
    assert dm._read_yaml(str(server1))['channels']['action_alert'] == 123
    cached = await dm.load_keywords()
    proposed = copy.deepcopy(cached)
    proposed['per_server_keywords']['1']['bio_and_message_keywords']['simple_keywords'].append('not saved')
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
    global_edit = copy.deepcopy(await dm.load_keywords())
    global_edit['global_keywords']['username_keywords']['substring'].append('global-spam')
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
    evidence["regex_confirmation"] = "Changed entry refused, current entry updated after confirmation"

    keywords = copy.deepcopy(await dm.load_keywords())
    keywords['per_server_keywords']['1']['bio_and_message_keywords']['regex_patterns'] = ['example'+str(i)+'x'*120 for i in range(80)]
    await dm.save_keywords(keywords, guild_id=1)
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
        if user.id in (22, 33):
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
    sync_bot = NS(config={'log_channel_id': 1, 'whitelisted_user_ids': [555]}, get_channel=lambda cid: report)
    sync = bg.BackgroundTasks(sync_bot).sync_external_bans
    try:
        with patch.object(bg, 'GITHUB_TOKEN', 'local-test'), patch.object(bg.aiohttp, 'ClientSession', LocalSession), patch.object(bg, 'IMPORT_BATCH_SIZE', 3):
            count_before = await dm.db_get_ban_count()
            original = await dm.db_get_ban(22)
            await sync()
            assert await dm.db_get_ban_count() == count_before+7
            assert await dm.db_get_ban(22) == original
            assert not await dm.db_get_ban(555) and not await dm.db_get_ban(666)
            assert 'Partial' in report.send.await_args_list[0].kwargs['embed'].title
            await sync()
            assert await dm.db_get_ban_count() == count_before+7
            assert '**New Users Added:** `0`' in report.send.await_args_list[-2].kwargs['embed'].description
            imported['mode'] = 'disconnect'
            count_before_disconnect = await dm.db_get_ban_count()
            await sync()
            added_prefix = await dm.db_get_ban_count() - count_before_disconnect
            assert 3 <= added_prefix <= 4
            disconnected_report = report.send.await_args_list[-2].kwargs['embed']
            assert 'Partial' in disconnected_report.title
            assert f'**New Users Added:** `{added_prefix}`' in disconnected_report.description
            for mode in ('oversized', 'unavailable', 'empty'):
                imported['mode'] = mode
                before_failed = await dm.db_get_ban_count()
                await sync()
                assert await dm.db_get_ban_count() == before_failed
                assert 'Failed' in report.send.await_args_list[-2].kwargs['embed'].title
            imported['mode'] = 'normal'
            await sync()
            assert await dm.db_get_ban_count() == count_before_disconnect+added_prefix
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
            failed_report = report.send.await_args_list[-2].kwargs['embed']
            assert 'Failed' in failed_report.title
            assert f'New users already added: {committed}' in failed_report.description
            assert all(field.name != 'New Total Bans' for field in failed_report.fields)
    finally:
        await runner.cleanup()
    evidence['streaming_import'] = {'new_unique_records': 7, 'batch_size': 3, 'http_requests': imported['requests'], 'retry_evidence_and_exemptions': 'passed', 'disconnect_durable_prefix': added_prefix, 'oversized_line_missing_and_empty_source': 'passed', 'batch_failure_committed_additions': committed, 'observed_batch_sizes': flushes}


    await verify_bulk_transport_recovery(evidence)
    await verify_flood_overrides(evidence)
    await verify_run_confirmations(evidence)
    await verify_onboarding_cancellation(evidence)


async def main(artifact):
    sources = (
        "data_manager.py", "ui/views.py", "cogs/background_tasks.py", "cogs/event_listeners.py", "screening_handler.py",
        "utils/federation_handler.py", "utils/command_helpers.py", "utils/helpers.py", "cogs/mod_commands.py",
        "cogs/owner_commands.py",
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
