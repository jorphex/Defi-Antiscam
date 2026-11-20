"""Repeatable integration checks with real SQLite/YAML/HTTP and simulated Discord I/O.

Run: python -B tests/e2e/verify_tightening.py --artifact /tmp/antiscam-tightening.json
No production paths, credentials, Discord requests, or GitHub requests are used.
"""
import argparse
import asyncio
from contextlib import ExitStack
import copy
from datetime import datetime, timezone
import json
import hashlib
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import aiohttp
from aiohttp import web
import discord
import data_manager as dm
from cogs import background_tasks as bg
from cogs.mod_commands import ModCommands
from ui.views import LookupPaginatorView
from utils.federation_handler import process_federated_ban, process_federated_unban


def missing():
    return discord.NotFound(NS(status=404, reason='not found'), {'message': 'not found', 'code': 10026})


def interaction():
    return NS(user=NS(id=77, name='moderator', mention='<@77>'), guild=NS(id=1, name='Test'),
              response=NS(defer=AsyncMock(), send_message=AsyncMock()),
              followup=NS(send=AsyncMock()), edit_original_response=AsyncMock())


def valid_embed(embed):
    assert len(embed.title or '') <= 256
    assert len(embed.description or '') <= 4096
    assert len(embed) <= 6000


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


    # Real local HTTP response streaming, duplicate IDs and existing evidence in real SQLite.
    imported = {'requests': 0, 'mode': 'normal'}
    async def listing(request):
        if imported['mode'] == 'unavailable':
            return web.Response(status=404)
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
    try:
        with patch.object(bg, 'GITHUB_TOKEN', 'local-test'), patch.object(bg.aiohttp, 'ClientSession', LocalSession), patch.object(bg, 'IMPORT_BATCH_SIZE', 3):
            count_before = await dm.db_get_ban_count()
            original = await dm.db_get_ban(22)
            await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
            assert await dm.db_get_ban_count() == count_before+7
            assert await dm.db_get_ban(22) == original
            assert not await dm.db_get_ban(555) and not await dm.db_get_ban(666)
            assert 'Partial' in report.send.await_args_list[0].kwargs['embed'].title
            await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
            assert await dm.db_get_ban_count() == count_before+7
            assert '**New Users Added:** `0`' in report.send.await_args_list[-2].kwargs['embed'].description
            imported['mode'] = 'disconnect'
            count_before_disconnect = await dm.db_get_ban_count()
            await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
            added_prefix = await dm.db_get_ban_count() - count_before_disconnect
            assert 3 <= added_prefix <= 4
            disconnected_report = report.send.await_args_list[-2].kwargs['embed']
            assert 'Partial' in disconnected_report.title
            assert f'**New Users Added:** `{added_prefix}`' in disconnected_report.description
            for mode in ('oversized', 'unavailable'):
                imported['mode'] = mode
                before_failed = await dm.db_get_ban_count()
                await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
                assert await dm.db_get_ban_count() == before_failed
                assert 'Failed' in report.send.await_args_list[-2].kwargs['embed'].title
            imported['mode'] = 'normal'
            await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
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
                await bg.BackgroundTasks(sync_bot).sync_external_bans.coro(bg.BackgroundTasks(sync_bot))
            committed = await dm.db_get_ban_count() - before_failure
            assert committed > 0 and max(flushes) <= 3
            failed_report = report.send.await_args_list[-2].kwargs['embed']
            assert 'Failed' in failed_report.title
            assert f'New users already added: {committed}' in failed_report.description
            assert all(field.name != 'New Total Bans' for field in failed_report.fields)
    finally:
        await runner.cleanup()
    evidence['streaming_import'] = {'new_unique_records': 7, 'batch_size': 3, 'http_requests': imported['requests'], 'retry_evidence_and_exemptions': 'passed', 'disconnect_durable_prefix': added_prefix, 'oversized_line_and_source_404': 'passed', 'batch_failure_committed_additions': committed, 'observed_batch_sizes': flushes}


async def main(artifact):
    evidence = {'source_sha256': {path: hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in ('data_manager.py', 'ui/views.py', 'cogs/background_tasks.py', 'utils/federation_handler.py', 'utils/command_helpers.py', 'cogs/mod_commands.py', 'cogs/owner_commands.py', 'tests/e2e/verify_tightening.py')}, 'timestamp_utc': datetime.now(timezone.utc).isoformat(), 'transport': 'local HTTP; simulated Discord; temporary real SQLite/YAML'}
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
