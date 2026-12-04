# /antiscam/antiscam.py

import discord
from discord.ext import commands
import asyncio
import config
import data_manager

EXTENSIONS = (
    "cogs.event_listeners",
    "cogs.background_tasks",
    "cogs.mod_commands",
    "cogs.owner_commands",
    "cogs.public_stats",
)


class AntiScamBot(commands.Bot):
    def __init__(self, *, intents: discord.Intents):
        super().__init__(command_prefix="~`!", intents=intents)

        self.config = data_manager.load_federation_config()
        self.system_prompt = data_manager.load_system_prompt()
        self.scam_server_ids = data_manager.load_scam_servers()
        
        self.federation_semaphore = asyncio.Semaphore(10)
        self.screening_semaphore = asyncio.Semaphore(4)
        self.llm_semaphore = asyncio.Semaphore(3)
        self.llm_client = None
        self.llm_tasks = set()
        self.active_onboarding = set()
        self.pending_ai_actions = {}
        self.active_scans = {}
        self.bio_check_cache = {}
        self.message_history = {}
        self.last_config_reload_at = None
        self.last_keywords_reload_at = None

    async def close(self):
        tasks = self.llm_tasks | set(self.pending_ai_actions.values()) | set(self.active_scans.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        try:
            if self.llm_client is not None:
                await self.llm_client.aio.aclose()
                self.llm_client = None
        finally:
            await super().close()

    async def setup_hook(self):
        """This is called once when the bot is setting up, before it logs in."""
        
        await data_manager.init_db()
        config.logger.info("Database initialized successfully.")

        for extension in EXTENSIONS:
            try:
                await self.load_extension(extension)
                config.logger.info("Loaded extension %s", extension)
            except commands.ExtensionError:
                config.logger.exception("Failed to load extension %s", extension)
        
        try:
            synced = await self.tree.sync()
            config.logger.info(f"Synced {len(synced)} application command(s).")
        except Exception as e:
            config.logger.error(f"Failed to sync application commands: {e}")


# --- MAIN SCRIPT EXECUTION ---
if __name__ == "__main__":
    intents = discord.Intents.default()
    intents.guilds = True
    intents.members = True
    intents.moderation = True
    intents.message_content = True

    bot = AntiScamBot(intents=intents)

    if not config.BOT_TOKEN:
        config.logger.critical("FATAL ERROR: ANTISCAM_BOT_TOKEN environment variable not set.")
    else:
        try:
            config.logger.info("Environment variables found. Starting AntiScam Bot...")
            bot.run(config.BOT_TOKEN, log_handler=None)
        except discord.LoginFailure:
            config.logger.critical("FATAL ERROR: Invalid Discord bot token.")
        except Exception as e:
            config.logger.critical(f"An unexpected error occurred at the top level: {e}", exc_info=True)
