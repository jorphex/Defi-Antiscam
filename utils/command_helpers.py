import copy
import re

import discord

import data_manager
from config import logger
from utils.checks import check_bot_owner, current_moderator_member, moderator_denial

MISSING_KEYWORDS = "❌ Could not load the keywords file. Please check the bot's logs."


def keyword_rules(keywords, guild_id):
    if guild_id is None:
        return keywords.get("global_keywords", {})
    return keywords.get("per_server_keywords", {}).get(str(guild_id), {})


async def _reload_keywords(interaction, guild_id):
    member = await current_moderator_member(interaction) if guild_id is not None else None
    config, keywords, revision = await data_manager.reload_config()
    if config is not None:
        interaction.client.config = config
    if keywords is None:
        await interaction.followup.send(MISSING_KEYWORDS)
        return None
    if guild_id is not None:
        if reason := moderator_denial(interaction, interaction.client.config, member):
            await interaction.followup.send(f"❌ {reason}", ephemeral=True)
            return None
    elif not await check_bot_owner(interaction, followup=True):
        return None
    return keywords, revision


async def _load_keyword_edit(interaction, guild_id):
    loaded = await _reload_keywords(interaction, guild_id)
    if loaded is None:
        return None
    keywords, revision = loaded
    return copy.deepcopy(keyword_rules(keywords, guild_id)), revision


async def _save_keywords(interaction, rules, guild_id, revision):
    try:
        await data_manager.save_keywords(rules, guild_id=guild_id, expected_revision=revision)
    except data_manager.InvalidConfig as error:
        await interaction.followup.send(f"❌ {error}", ephemeral=True)
        return False
    return True


async def change_keyword(interaction, keyword, section, key, *, add: bool, is_global: bool = False):
    keyword = keyword.lower().strip()
    if not keyword:
        await interaction.followup.send("❌ Keyword cannot be empty.")
        return

    guild_id = None if is_global else interaction.guild.id
    edit = await _load_keyword_edit(interaction, guild_id)
    if edit is None:
        return
    rules, revision = edit

    scope = "the GLOBAL list" if is_global else "this server's local list"
    target = rules.setdefault(section, {}).setdefault(key, [])
    if add:
        if keyword in target:
            await interaction.followup.send(f"⚠️ The keyword '{keyword}' is already in {scope}.")
            return
        target.append(keyword)
        change = "added to"
    else:
        if keyword not in target:
            await interaction.followup.send(f"❌ Keyword '{keyword}' was not found in {scope}.")
            return
        target.remove(keyword)
        change = "removed from"

    if not await _save_keywords(interaction, rules, guild_id, revision):
        return
    logger.info("%s %s: keyword %r %s %s", interaction.user.name, guild_id, keyword, change, scope)
    await interaction.followup.send(f"✅ Keyword '{keyword}' has been {change} {scope}.")


def format_keyword_list(ruleset: dict, list_title: str) -> str:
    names = ruleset.get("username_keywords", {})
    content = ruleset.get("bio_and_message_keywords", {})
    lines = [f"**{list_title}**"]
    for label, words in (
        ("Username (Substring Match)", names.get("substring")),
        ("Username (Smart Match)", names.get("smart")),
        ("Bio & Message (Substring Match)", content.get("simple_keywords")),
    ):
        if words:
            lines.extend((f"__{label}:__", f"`{', '.join(words)}`"))
    if patterns := content.get("regex_patterns"):
        lines.append("__Bio & Message (Regex):__")
        lines.extend(f"**`{index}`**. `{pattern}`" for index, pattern in enumerate(patterns, 1))
    if len(lines) == 1:
        lines.append("*No keywords configured in this category.*")
    return "\n".join(lines) + "\n\n"


def regex_patterns(rules):
    return rules.get("bio_and_message_keywords", {}).get("regex_patterns", [])


def _pattern_error(pattern):
    try:
        re.compile(pattern)
    except re.error as error:
        return f"❌ **Invalid Regex:** That pattern is not valid.\n`{error}`\nTry `/test-new-regex` first."


def _index_error(patterns, index, scope):
    if index <= 0:
        return "❌ Index must be a positive number. Use `/list-keywords` to find the correct ID."
    if index > len(patterns):
        return f"❌ No regex pattern with ID **`{index}`** in the {scope} list. Use `/list-keywords` to see IDs."


def _replacement_error(patterns, index, pattern, scope):
    if error := _index_error(patterns, index, scope):
        return error
    if pattern == patterns[index - 1]:
        return "ℹ️ The new regex is identical to the current entry. No changes were made."
    if pattern in patterns:
        return f"⚠️ That regex pattern already exists in the {scope} list under a different ID."


async def add_regex_to_list(interaction, pattern, is_global):
    if error := _pattern_error(pattern):
        await interaction.followup.send(error)
        return
    guild_id = None if is_global else interaction.guild.id
    edit = await _load_keyword_edit(interaction, guild_id)
    if edit is None:
        return
    rules, revision = edit
    scope = "GLOBAL" if is_global else "local"
    target = rules.setdefault("bio_and_message_keywords", {}).setdefault("regex_patterns", [])
    if pattern in target:
        await interaction.followup.send(f"⚠️ That regex pattern is already in the {scope} list.")
        return
    target.append(pattern)
    if not await _save_keywords(interaction, rules, guild_id, revision):
        return
    logger.info("%s added %s regex %r", interaction.user.name, scope, pattern)
    await interaction.followup.send(f"✅ Regex pattern has been successfully added to the **{scope}** list.")


async def remove_regex_from_list_by_id(interaction, index, is_global):
    guild_id = None if is_global else interaction.guild.id
    edit = await _load_keyword_edit(interaction, guild_id)
    if edit is None:
        return
    rules, revision = edit
    scope = "GLOBAL" if is_global else "local"
    target = regex_patterns(rules)
    if error := _index_error(target, index, scope):
        await interaction.followup.send(error)
        return
    old = target.pop(index - 1)
    if not await _save_keywords(interaction, rules, guild_id, revision):
        return
    logger.info("%s removed %s regex #%s: %r", interaction.user.name, scope, index, old)
    await interaction.followup.send(f"✅ Regex pattern **`{index}`** has been removed from the **{scope}** list.\n> `{old[:1700]}`")


async def prepare_regex_edit(interaction: discord.Interaction, guild_id: int | None, index: int, pattern: str):
    if error := _pattern_error(pattern):
        await interaction.followup.send(error)
        return None
    loaded = await _reload_keywords(interaction, guild_id)
    if loaded is None:
        return None
    keywords, _ = loaded
    patterns = regex_patterns(keyword_rules(keywords, guild_id))
    scope = "GLOBAL" if guild_id is None else "local"
    if error := _replacement_error(patterns, index, pattern, scope):
        await interaction.followup.send(error)
        return None
    return patterns[index - 1]


async def edit_regex_by_id(interaction, guild_id, index, original, pattern):
    edit = await _load_keyword_edit(interaction, guild_id)
    if edit is None:
        return
    rules, revision = edit
    target = regex_patterns(rules)
    if index > len(target) or target[index - 1] != original:
        await interaction.followup.send("❌ This regex entry changed after the preview. Run the edit command again.")
        return

    scope = "GLOBAL" if guild_id is None else "local"
    if error := _replacement_error(target, index, pattern, scope):
        await interaction.followup.send(error)
        return
    target[index - 1] = pattern
    if not await _save_keywords(interaction, rules, guild_id, revision):
        return
    logger.info("%s edited %s regex #%s: %r -> %r", interaction.user.name, scope, index, original, pattern)
    await interaction.followup.send(
        f"✅ Regex pattern **`{index}`** has been updated in the **{scope}** list.\n"
        f"> **Old:** `{original[:800]}`\n> **New:** `{pattern[:800]}`"
    )
