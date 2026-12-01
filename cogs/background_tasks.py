# /antiscam/cogs/background_tasks.py

import discord
from discord.ext import commands, tasks
import os
import aiohttp
from aiohttp.http_exceptions import LineTooLong
import json
import fnmatch
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from config import logger
import data_manager
import screening_handler

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- Configuration for the GitHub Repo ---
GITHUB_TOKEN = os.getenv("GITHUB_PAT")
REPO_OWNER = "imimim-alchemix"  # The owner of the repository
REPO_NAME = "skmrs"            # The name of the repository
USER_ID_TO_PING = 369605002613751818
CHANNEL_ID_TO_SEND = 1416358313708486748
GITHUB_REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=30)
IMPORT_BATCH_SIZE = 1000
RETRY_NOTICE = "Existing bans retained; next attempt in 24 hours."


def _ban_row(profile, owner_id):
    user_id = data_manager.parse_user_id(str(profile.get("user_id", "")))
    username = profile.get("username") or profile.get("global_name") or "N/A"
    if user_id is None or not isinstance(username, str):
        return None
    return (
        str(user_id), username, "Added via automated external list sync.", 0, "External Import (imimim)",
        owner_id, datetime.now(timezone.utc).isoformat(), "N/A",
    )


class BackgroundTasks(commands.Cog):
    def __init__(self, bot: 'AntiScamBot'):
        self.bot = bot

    @commands.Cog.listener()
    async def on_ready(self):
        for loop in (self.sync_external_bans, self.refresh_config_cache):
            if not loop.is_running():
                loop.start()

    def cog_unload(self):
        self.sync_external_bans.cancel()
        self.refresh_config_cache.cancel()

    @tasks.loop(hours=24)
    async def sync_external_bans(self):
        logger.info("BACKGROUND TASK: Starting external ban list sync...")
        if not GITHUB_TOKEN:
            logger.error("BACKGROUND TASK: GITHUB_PAT not found. Sync cancelled.")
            return

        summary_title = "External Ban List Sync Failed"
        summary_description = f"Sync did not complete. {RETRY_NOTICE}"
        summary_color = discord.Color.red()
        new_users_added_count = 0
        total_profiles_scanned = 0
        bot_profiles_skipped = 0
        current_db_count = None

        headers = {
            "Authorization": f"token {GITHUB_TOKEN}",
            "Accept": "application/vnd.github.v3+json"
        }

        try:
            async with aiohttp.ClientSession(headers=headers, timeout=GITHUB_REQUEST_TIMEOUT, read_bufsize=64 * 1024) as session:
                # Step 1: Get the list of files
                api_url = f"https://api.github.com/repos/{REPO_OWNER}/{REPO_NAME}/contents/"
                async with session.get(api_url) as response:
                    if response.status != 200:
                        logger.error(f"BACKGROUND TASK: Failed to list repo contents. Status: {response.status}")
                        summary_description = f"GitHub source unavailable (HTTP {response.status}). {RETRY_NOTICE}"
                        return
                    files_data = await response.json()
                
                jsonl_files = [
                    file["path"]
                    for file in files_data
                    if fnmatch.fnmatch(file["name"], "master_part_*.jsonl")
                ]
                if not jsonl_files:
                    logger.warning("BACKGROUND TASK: No matching master_part_*.jsonl files found in the repository.")
                    summary_description = f"No matching ban-list files found. {RETRY_NOTICE}"
                    return
                
                logger.info(f"BACKGROUND TASK: Found {len(jsonl_files)} files to process: {jsonl_files}")

                bot_owner_id = self.bot.config.get("bot_owner_id", 0)
                existing_ban_count = await data_manager.db_get_ban_count()
                batch = {}

                async def flush_batch():
                    nonlocal new_users_added_count
                    exempt = data_manager.get_whitelisted_user_ids(self.bot.config)
                    rows = [row for row in batch.values() if int(row[0]) not in exempt]
                    new_users_added_count += await data_manager.db_bulk_import_bans(rows)
                    batch.clear()

                downloaded_files = 0
                invalid_rows = 0
                for file_path in jsonl_files:
                    raw_url = f"https://raw.githubusercontent.com/{REPO_OWNER}/{REPO_NAME}/main/{file_path}"
                    try:
                        async with session.get(raw_url) as response:
                            if response.status != 200:
                                logger.error("BACKGROUND TASK: Failed to download %s (HTTP %s)", file_path, response.status)
                                continue
                            # aiohttp bounds its line buffer; oversized lines fail this file safely.
                            async for raw_line in response.content:
                                if not raw_line.strip():
                                    continue
                                try:
                                    profile = json.loads(raw_line)
                                except ValueError:
                                    profile = None
                                if not isinstance(profile, dict):
                                    invalid_rows += 1
                                    continue
                                total_profiles_scanned += 1
                                if profile.get("bot", False):
                                    bot_profiles_skipped += 1
                                    continue
                                row = _ban_row(profile, bot_owner_id)
                                if row is None:
                                    invalid_rows += 1
                                    continue
                                batch.setdefault(row[0], row)
                                if len(batch) >= IMPORT_BATCH_SIZE:
                                    await flush_batch()
                        downloaded_files += 1
                    except (aiohttp.ClientError, TimeoutError, ValueError, LineTooLong) as exc:
                        logger.warning("BACKGROUND TASK: Failed to download %s: %s", file_path, type(exc).__name__)
                if batch:
                    await flush_batch()
                failed_files = len(jsonl_files) - downloaded_files
                if not downloaded_files and not total_profiles_scanned:
                    summary_description = f"All {failed_files} ban-list downloads failed. {RETRY_NOTICE}"
                    return
                summary_description = (
                    f"**Profiles Scanned:** `{total_profiles_scanned}`\n"
                    f"**Bots Skipped:** `{bot_profiles_skipped}`\n"
                    f"**Invalid Rows Skipped:** `{invalid_rows}`\n"
                    f"**Pre-Sync Count:** `{existing_ban_count}`\n"
                    f"**New Users Added:** `{new_users_added_count}`"
                )

                summary_title = "External Ban List Sync Report"
                summary_color = discord.Color.green()
                if failed_files or invalid_rows:
                    summary_title = "External Ban List Sync Partial"
                    summary_color = discord.Color.orange()
                    summary_description += (
                        f"\n**Files Downloaded:** `{downloaded_files}/{len(jsonl_files)}`"
                        f"\n**Failed Downloads:** `{failed_files}`"
                        "\nExisting bans retained; source files will be checked again in 24 hours."
                    )

                if new_users_added_count > 0:
                    current_db_count = await data_manager.db_get_ban_count()
                    logger.info(f"✅ Merge complete! Database updated with {new_users_added_count} new entries.")
                else:
                    logger.info("No new users to add from external list.")

        except Exception as e:
            logger.error(f"BACKGROUND TASK: An unexpected error occurred during sync: {e}", exc_info=True)
            summary_title = "Sync Failed: Unexpected Error"
            summary_description = (
                f"Sync interrupted ({type(e).__name__}). "
                f"New users already added: {new_users_added_count}. {RETRY_NOTICE}"
            )
            summary_color = discord.Color.red()
        
        finally:
            logger.info("BACKGROUND TASK: %s: %s", summary_title, summary_description.replace("\n", "; "))
            try:
                log_channel_id = self.bot.config.get("log_channel_id")
                if log_channel_id and (log_channel := self.bot.get_channel(log_channel_id)):
                    embed = discord.Embed(
                        title=f"🔄 {summary_title}",
                        description=summary_description,
                        color=summary_color,
                        timestamp=datetime.now(timezone.utc)
                    )
                    if new_users_added_count > 0 and current_db_count is not None:
                        embed.add_field(name="New Total Bans", value=f"`{current_db_count}`")
                    await log_channel.send(embed=embed)
            except Exception:
                logger.exception("BACKGROUND TASK: Failed to send sync report; scheduled sync remains enabled.")

            try:
                channel = self.bot.get_channel(CHANNEL_ID_TO_SEND) or await self.bot.fetch_channel(CHANNEL_ID_TO_SEND)
                if channel:
                    timestamp = f"<t:{int(datetime.now(timezone.utc).timestamp())}:R>"
                    mention = f"<@{USER_ID_TO_PING}> " if new_users_added_count > 0 else ""
                    await channel.send(f"{mention}**{summary_title}** {timestamp}\n{summary_description}")
            except Exception:
                logger.exception("BACKGROUND TASK: Failed to send sync notification; scheduled sync remains enabled.")

    @tasks.loop(seconds=60)
    async def refresh_config_cache(self):
        """Periodically refresh config/keywords to pick up file edits without hot-path I/O."""
        try:
            config_before, keywords_before = data_manager.get_cache_revisions()
            try:
                new_config = data_manager.load_federation_config(refresh=True)
                if new_config:
                    self.bot.config = new_config
            finally:
                screening_handler.prune_screening_caches(self.bot)
            keywords_data = await data_manager.load_keywords(refresh=True)
            if keywords_data:
                self.bot.suspicious_identity_tags = keywords_data.get("global_keywords", {}).get("suspicious_identity_tags", [])
            self.bot.scam_server_ids = data_manager.load_scam_servers()
            config_after, keywords_after = data_manager.get_cache_revisions()
            if config_before != config_after:
                self.bot.last_config_reload_at = datetime.now(timezone.utc)
            if keywords_before != keywords_after:
                self.bot.last_keywords_reload_at = datetime.now(timezone.utc)
        except Exception as e:
            logger.error(f"CONFIG REFRESH: Failed to reload config/keywords: {e}", exc_info=True)

    @sync_external_bans.before_loop
    @refresh_config_cache.before_loop
    async def wait_until_ready(self):
        await self.bot.wait_until_ready()

async def setup(bot: 'AntiScamBot'):
    await bot.add_cog(BackgroundTasks(bot))
