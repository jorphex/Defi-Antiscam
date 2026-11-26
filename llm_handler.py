# /antiscam/llm_handler.py

import google.genai as genai
from google.genai import types
import os
import enum
from pydantic import BaseModel
import discord
import asyncio
from typing import Optional, TYPE_CHECKING

from config import logger

if TYPE_CHECKING:
    from antiscam import AntiScamBot

# --- Pydantic Models for Structured Output ---
class Verdict(str, enum.Enum):
    MALICIOUS = "MALICIOUS"
    SUSPICIOUS = "SUSPICIOUS"
    SAFE = "SAFE"

class AnalysisResult(BaseModel):
    verdict: Verdict
    reason: str

# --- Gemini Client ---
LLM_TIMEOUT_SECONDS = 30

def initialize_gemini(bot) -> None:
    if bot.llm_client is not None:
        return
    api_key = os.getenv("GEMINI_API_KEY")
    if not api_key:
        logger.warning("GEMINI_API_KEY not found in environment variables. LLM features will be disabled.")
        return
    try:
        bot.llm_client = genai.Client(api_key=api_key, http_options=types.HttpOptions(timeout=25000))
    except Exception:
        logger.exception("Could not initialize Gemini; manual review remains available")


def get_llm_settings(bot, guild_id: int) -> dict:
    settings = bot.config.get("llm_settings", {})
    return settings.get("per_guild_settings", {}).get(str(guild_id), settings.get("defaults", {}))

async def get_llm_verdict(bot: 'AntiScamBot', member: discord.Member, content_type: str, content: str, trigger: str) -> Optional[AnalysisResult]:
    """
    Analyzes content using the Gemini API and returns a structured verdict.
    """
    try:
        if bot.llm_client is None:
            return None
        
        user_prompt = (
            "--- START DATA PACKET ---\n"
            f"Server Name: \"{member.guild.name}\"\n"
            "SERVER CONTEXT: Official support is handled via a ticket system only. Staff will never DM first or direct users to their bio for help.\n"
            f"Username: \"{member.name}\"\n"
            f"Account Age: Created <t:{int(member.created_at.timestamp())}:R>\n"
            f"Analysis Trigger: Flagged for '{trigger}'\n"
            f"Content Type: {content_type}\n"
            "Content to Analyze:\n"
            f"```\n{content}\n```\n"
            "--- END DATA PACKET ---"
        )

        async def request():
            async with bot.llm_semaphore:
                return await bot.llm_client.aio.models.generate_content(
                    model="gemini-3.5-flash-lite",
                    contents=user_prompt,
                    config=types.GenerateContentConfig(
                        system_instruction=bot.system_prompt,
                        response_mime_type="application/json",
                        response_schema=AnalysisResult,
                        temperature=0.0
                    )
                )

        # Includes queue time: overloaded requests fall back to the already-visible manual alert.
        response = await asyncio.wait_for(request(), timeout=LLM_TIMEOUT_SECONDS)

        verdict = response.parsed
        if verdict is None:
            logger.warning("Gemini returned no parsed verdict for %s", member.id)
        return verdict

    except Exception as e:
        logger.error(f"An error occurred during Gemini API call for {member.name}: {e}", exc_info=True)
        return None

async def perform_automated_action(bot, alert, member_id, verdict, settings):
    from ui.views import ScreeningView, set_alert_status
    from utils.federation_handler import process_federated_ban

    alert = await alert.channel.fetch_message(alert.id)
    guild = alert.guild
    member = guild.get_member(member_id)
    embed = alert.embeds[0]
    if member is None:
        set_alert_status(embed, "⚪ User Left Server")
        await alert.edit(embed=embed, view=None)
        return
    if not member.is_timed_out():
        return

    if verdict.verdict == Verdict.MALICIOUS:
        reason = f"Banned based on AI analysis. Reason: {verdict.reason}"
        result = await process_federated_ban(
            bot, guild, member, bot.user,
            f"[Automated Action] {reason} | AlertID:{alert.id}",
            {"name": "AI Analysis Result", "value": f"```{reason}```"},
        )
        view = ScreeningView.with_status(
            embed, result.summary(), discord.Color.dark_red(),
            "banned" if result.banned_in(guild.id) else "initial",
        )
        await alert.edit(embed=embed, view=view)
    elif verdict.verdict == Verdict.SAFE:
        await member.timeout(None, reason="[Automated Action] Flag resolved as safe by AI analysis.")
        if settings.get("assign_role_on_safe") and (role_id := settings.get("safe_role_id")):
            if role := guild.get_role(role_id):
                await member.add_roles(role, reason="[Automated Action] User verified as safe.")
            else:
                logger.warning("Could not find safe role %s in %s", role_id, guild.id)
        await alert.delete()


def schedule_analysis(**kwargs):
    """Track tasks even while their first alert is being posted, for clean shutdown."""
    bot = kwargs["bot"]
    task = asyncio.create_task(start_llm_analysis_task(**kwargs))
    bot.llm_tasks.add(task)
    task.add_done_callback(bot.llm_tasks.discard)
    return task


async def start_llm_analysis_task(bot: 'AntiScamBot', alert_channel: discord.TextChannel,
        embed: discord.Embed, view: discord.ui.View, flagged_member: discord.Member,
        content_type: str, content: str, trigger: str):
    """Post first; analyze/update the same alert while allowing moderator cancellation."""
    alert_message = None
    try:
        alert_message = await alert_channel.send(embed=embed, view=view,
            allowed_mentions=discord.AllowedMentions(users=[flagged_member]))
        bot.pending_ai_actions[alert_message.id] = asyncio.current_task()
        verdict = await get_llm_verdict(bot, flagged_member, content_type, content, trigger)
        if verdict is None:
            return

        colors = {Verdict.MALICIOUS: "🔴", Verdict.SUSPICIOUS: "🟡", Verdict.SAFE: "🟢"}
        embed.add_field(name=f"🤖 {colors[verdict.verdict]} **{verdict.verdict.value}**",
                        value=verdict.reason[:1024], inline=False)
        alert_message = await alert_message.edit(embed=embed, view=view)
        settings = get_llm_settings(bot, alert_channel.guild.id)
        if settings.get("automation_mode") == "full" and verdict.verdict in (Verdict.MALICIOUS, Verdict.SAFE):
            await asyncio.sleep(settings.get("automation_delay_seconds", 180))
            await perform_automated_action(bot, alert_message, flagged_member.id, verdict, settings)
    except asyncio.CancelledError:
        logger.info("AI analysis/action cancelled for user %s", flagged_member.id)
        raise
    except discord.NotFound:
        logger.info("AI alert was removed for user %s", flagged_member.id)
    except Exception:
        logger.exception("AI alert processing failed for user %s", flagged_member.id)
    finally:
        if alert_message and bot.pending_ai_actions.get(alert_message.id) is asyncio.current_task():
            del bot.pending_ai_actions[alert_message.id]
