"""Screenable content from Telegram messages and profiles."""

from dataclasses import dataclass
import re

import emoji
from telegram import MessageEntity

from utils.text_filters import URL_CANDIDATE

TELEGRAM_URL = re.compile(URL_CANDIDATE.pattern + r"""|(?<![\w@.\-])tg:(?://)?[^\s<>()\[\]{}"'`]+""")
URL_TRAILING = ".,!?;:)]}"


def text_urls(text):
    return list(dict.fromkeys(match[0].rstrip(URL_TRAILING) for match in TELEGRAM_URL.finditer(text or "")))


def message_entities(message):
    return (*message.entities, *message.caption_entities)


def split_urls(text):
    """Separate URLs from prose by replacing each token with a space."""
    urls = []

    def replace(match):
        token = match.group()
        url = token.rstrip(URL_TRAILING)
        urls.append(url)
        return " " + token[len(url):]

    return TELEGRAM_URL.sub(replace, text), list(dict.fromkeys(urls))


def inline_button_urls(message):
    """Collect destinations from a standard inline keyboard."""
    if message is None or message.reply_markup is None:
        return []
    urls = {}
    for row in message.reply_markup.inline_keyboard:
        for button in row:
            for target in (button.url, getattr(button.login_url, "url", None),
                           getattr(button.web_app, "url", None)):
                if target:
                    urls[target] = None
    return list(urls)


def without_emoji_joiners(text):
    """Ignore joiners inside recognized emoji while preserving stray joiners."""
    if "\u200d" not in text:
        return text
    return "".join(token.chars.replace("\u200d", "") if not isinstance(token.value, str) else token.chars
                   for token in emoji.analyze(text, non_emoji=True, join_emoji=False))


@dataclass(frozen=True)
class RichContent:
    text: str = ""
    urls: tuple[str, ...] = ()
    custom_emoji_count: int = 0
    layouts: tuple[str, ...] = ()


def rich_content(message):
    """Extract only display text, destinations and emoji from Bot API rich blocks."""
    raw = message.api_kwargs.get("rich_message") if message else None
    if not isinstance(raw, dict):
        return RichContent()

    nodes_left = 4096
    chars_left = 65536
    url_chars_left = 32768
    urls = {}
    layouts = {}
    emoji_count = 0

    def walk(value, *, inline=False, depth=0):
        nonlocal nodes_left, chars_left, url_chars_left, emoji_count
        if nodes_left <= 0:
            return ""
        nodes_left -= 1
        if depth > 48:
            return ""
        if isinstance(value, str):
            result = value[:chars_left]
            chars_left -= len(result)
            return result
        if isinstance(value, list):
            parts = []
            for item in value:
                if nodes_left <= 0:
                    break
                part = walk(item, inline=inline, depth=depth + 1)
                if part:
                    parts.append(part)
            return ("" if inline else "\n").join(parts)
        if not isinstance(value, dict):
            return ""

        kind = value.get("type")
        if kind in ("collage", "slideshow"):
            layouts[kind] = None
        if kind == "custom_emoji":
            emoji_count += 1
            return walk(value.get("alternative_text"), inline=True, depth=depth + 1)

        for link in (value, value.get("login_url"), value.get("web_app")):
            if isinstance(link, dict) and isinstance(target := link.get("url"), str) and target:
                if target not in urls and len(target) <= url_chars_left:
                    urls[target] = None
                    url_chars_left -= len(target)

        parts = []
        for key in ("summary", "text", "expression", "blocks", "items", "cells",
                    "buttons", "button", "caption", "credit"):
            if key in value:
                part = walk(value[key], inline=key in ("summary", "text", "credit"), depth=depth + 1)
                if part:
                    parts.append(part)
        return ("" if inline else "\n").join(parts)

    text = walk(raw.get("blocks"))
    return RichContent(text, tuple(urls), emoji_count, tuple(layouts))


def custom_emoji_count(message, rich):
    """Count the richer representation when both forms are delivered."""
    if message is None:
        return 0
    ordinary = sum(entity.type == MessageEntity.CUSTOM_EMOJI for entity in message_entities(message))
    return max(ordinary, rich.custom_emoji_count)
