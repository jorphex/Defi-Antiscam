"""Config-driven Telegram observation worker. No commands or moderation actions."""

import argparse
import asyncio
import json
import logging
import os
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from dotenv import load_dotenv
from telegram import Chat, LinkPreviewOptions, MessageEntity
from telegram.constants import ChatMemberStatus
from telegram.error import TelegramError
from telegram.ext import Application, ChatJoinRequestHandler, ChatMemberHandler, MessageHandler, filters

from telegram_config import DATA, ConfigStore
from telegram_content import (
    custom_emoji_count, inline_button_urls, message_entities, rich_content, split_urls, text_urls, without_emoji_joiners,
)
from telegram_recording import JsonlRecorder, event_record
from utils.text_filters import check_text_for_keywords

logger = logging.getLogger("antiscam.telegram")
_MISSING = object()


class TokenFormatter(logging.Formatter):
    def __init__(self, token):
        super().__init__("%(asctime)s %(levelname)s %(message)s")
        self.token = token

    def format(self, record):
        return super().format(record).replace(self.token, "[REDACTED]")


def clip(text, limit):
    """Telegram limits text by UTF-16 units; preserve whole characters."""
    text = str(text)
    encoded = text.encode("utf-16-le")
    return (encoded[:(limit - 1) * 2].decode("utf-16-le", errors="ignore") + "…"
            if len(encoded) > limit * 2 else text)


def alert_excerpt(text, excerpts):
    """Keep the start of the post plus evidence for matches beyond it."""
    preview = clip(text, 700)
    if preview == text:
        return preview
    late = list(dict.fromkeys(part for part in excerpts if part and part not in preview))[:3]
    if not late:
        return preview
    limit = 290 if len(late) == 1 else 165
    details = "\n".join(clip(part, limit) for part in late)
    remaining = max(100, 699 - len(details.encode("utf-16-le")) // 2)
    return details + "\n" + clip(text, remaining)


def message_context(message, rich):
    """Describe delivered metadata; these labels do not determine a verdict."""
    if message is None:
        return {"message_types": [], "message_link": None}
    types = set()
    for field, label in (
        ("photo", "photo"), ("video", "video"), ("video_note", "videonote"),
        ("audio", "audio"), ("voice", "voice"), ("animation", "gif"),
        ("poll", "poll"), ("contact", "contact"), ("location", "location"),
        ("venue", "venue"), ("dice", "emojigame"), ("game", "game"),
        ("story", "forwardstory"), ("checklist", "checklist"), ("live_photo", "livephoto"),
        ("paid_media", "paidmedia"), ("media_group_id", "album"), ("reply_markup", "button"),
        ("external_reply", "externalreply"), ("via_bot", "inline"), ("effect_id", "effect"),
    ):
        if getattr(message, field, None):
            types.add(label)
    if message.text or message.caption or rich.text:
        types.add("text")
    # Telegram supplies document alongside animation for backwards compatibility.
    if message.document and not message.animation:
        types.add("document")
    if message.sticker:
        types.add("sticker")
        for field, label in (("is_animated", "stickeranimated"), ("is_video", "stickervideo"),
                             ("premium_animation", "stickerpremium")):
            if getattr(message.sticker, field, None):
                types.add(label)
    origin = message.forward_origin
    if origin:
        types.add("forward")
        kind = "bot" if origin.type == "user" and origin.sender_user.is_bot else origin.type
        types.add("forward" + kind.replace("_", ""))
    if message.sender_chat and message.sender_chat.id != message.chat.id:
        types.add("anonchannel")
    if message.guest_bot_caller_user or message.guest_bot_caller_chat or message.guest_query_id:
        types.add("guestbot")
    labels = {MessageEntity.CUSTOM_EMOJI: "emojicustom", MessageEntity.SPOILER: "spoiler",
              MessageEntity.URL: "url", MessageEntity.TEXT_LINK: "url", MessageEntity.EMAIL: "email",
              MessageEntity.PHONE_NUMBER: "phone", MessageEntity.CASHTAG: "cashtag"}
    for entity in message_entities(message):
        if entity.type == MessageEntity.BOT_COMMAND and entity.offset == 0:
            types.add("command")
        if entity.type in labels:
            types.add(labels[entity.type])
    if message.has_media_spoiler:
        types.add("spoiler")
    if isinstance(message.api_kwargs.get("rich_message"), dict):
        types.update(("richmessage", *rich.layouts))
        if rich.urls:
            types.add("url")
        if rich.custom_emoji_count:
            types.add("emojicustom")
    link = message.link if message.message_id > 0 else None
    # PTB adds ?thread=None to non-topic replies; retain the clean permalink.
    if link:
        link = link.removesuffix("?thread=None")
    return {"message_types": sorted(types) or ["other"], "message_link": link}


def _rule_matches(text, rulesets):
    normalized = without_emoji_joiners(text)
    split = None
    hits = []
    excerpts = {}
    for label, rules in rulesets:
        url_patterns = rules.get("url_regex_patterns")
        if url_patterns is None:
            hits.extend(check_text_for_keywords(normalized, rules, label, evidence=excerpts))
        else:
            if split is None:
                split = split_urls(normalized)
            prose, urls = split
            hits.extend(check_text_for_keywords(prose, rules, label, evidence=excerpts))
            url_rules = {"regex_patterns": url_patterns, "whitelisted_domains_regex": rules["whitelisted_domains_regex"]}
            for url in urls:
                hits.extend(check_text_for_keywords(url, url_rules, label + " bio URL", evidence=excerpts))
    return list(dict.fromkeys(hits)), excerpts.values()


def _alert_text(report):
    evidence = "\n\n".join(f"{field}: {clip(', '.join(hits), 200)}\n{report['evidence'][field]}"
                           for field, hits in report["matches"].items())
    types = clip(", ".join(report["message_types"]), 240) or "not applicable"
    link = report["message_link"] or "unavailable for this event/chat"
    return (
        f"Observation only — no action taken\nGroup: {report['group']} ({report['chat_id']})\n"
        f"{report['actor_type'].title()}: {report['name']} ({report['user_id']})\n"
        f"Source: {report['event']}; message ID: {report['message_id']}\n"
        f"Types: {types}\nLink: {link}\n"
        f"Admin: {report['admin_status']}; bio: {report['bio_status']}\n\n{evidence}"
    )


class TelegramScreening:
    def __init__(self, configs, recorder):
        self.configs = configs
        self.recorder = recorder
        self.cache = OrderedDict()

    def cached(self, key):
        entry = self.cache.get(key)
        if entry is None:
            return _MISSING
        expires, value = entry
        if monotonic() >= expires:
            del self.cache[key]
            return _MISSING
        self.cache.move_to_end(key)
        return value

    def remember(self, key, value, seconds):
        self.cache[key] = (monotonic() + seconds, value)
        self.cache.move_to_end(key)
        if len(self.cache) > 2048:
            self.cache.popitem(last=False)

    async def admin_status(self, bot, chat_id, user_id):
        key = ("admins", chat_id)
        admins = self.cached(key)
        if admins is _MISSING:
            try:
                members = await bot.get_chat_administrators(chat_id, read_timeout=3, connect_timeout=3)
                admins = {member.user.id for member in members}
            except TelegramError as error:
                admins = None
                logger.warning("Telegram admin lookup unavailable for %s (%s); screening continues",
                               chat_id, type(error).__name__)
            self.remember(key, admins, 60)
        if admins is None:
            return "unknown"
        return "admin" if user_id in admins else "member"

    async def bio(self, bot, user_id, seconds):
        key = ("bio", user_id, seconds)
        result = self.cached(key)
        if result is _MISSING:
            try:
                profile = await bot.get_chat(user_id, read_timeout=3, connect_timeout=3)
                result = ("available", profile.bio) if profile.bio else ("empty_or_hidden", "")
            except TelegramError as error:
                result = ("unavailable", "")
                logger.info("Telegram bio unavailable for %s (%s)", user_id, type(error).__name__)
            if seconds:
                self.remember(key, result, seconds)
        return result

    async def screen(self, bot, chat, actor, group, event, *, message=None, supplied_bio=None,
                     update_id=None, observed_at=None, event_date=None, skip_reason=None):
        started = monotonic()
        decision = {"verdict": "no_match", "matches": {}, "screened_fields": [], "admin_status": "not_checked",
                    "bio": supplied_bio, "bio_status": "available" if supplied_bio is not None else "not_checked",
                    "alert_delivery": "not_attempted"}
        observed_at = observed_at or datetime.now(timezone.utc).isoformat()
        rich = None
        try:
            if skip_reason:
                decision.update(verdict="skipped", skip_reason=skip_reason)
            else:
                rich = rich_content(message)
                # Join service-message content belongs to the inviter, not the new member.
                await self._screen(bot, chat, actor, group, event, decision, rich,
                                   message=None if event == "join" else message)
        except (Exception, asyncio.CancelledError) as error:
            decision.update(verdict="error", error=type(error).__name__)
            raise
        finally:
            if group.record_events:
                try:
                    if rich is None:
                        rich = rich_content(message)
                    record = event_record(chat, actor, group, event, rich, message=message,
                                          update_id=update_id, observed_at=observed_at)
                    record.update(decision)
                    record.update(message_context(message, rich))
                    record["urls"]["bio"] = text_urls(decision["bio"])
                    record["event_date"] = event_date or record["edit_date"] or record["message_date"]
                    record["recorded_at"] = datetime.now(timezone.utc).isoformat()
                    record["processing_ms"] = round((monotonic() - started) * 1000, 3)
                    await asyncio.to_thread(self.recorder.write, record)
                except Exception as error:
                    logger.error("Telegram recording failed (%s); screening continues", type(error).__name__)

    async def _screen(self, bot, chat, actor, group, event, decision, rich, *, message):
        channel = isinstance(actor, Chat)
        settings = group.screening
        if not channel and (actor.is_bot or actor.id in group.whitelisted_user_ids):
            decision.update(verdict="skipped", skip_reason="bot" if actor.is_bot else "trusted_user")
            return
        if channel and actor.id == chat.id and settings.skip_admins:
            decision.update(verdict="skipped", skip_reason="anonymous_admin")
            return
        rulesets = [("Local", group.keywords.model_dump())]
        if group.use_global_keywords:
            rulesets.append(("Global", self.configs.global_keywords.model_dump()))
        field_rules = {
            "name": [(label, rules["username_keywords"]) for label, rules in rulesets],
            "message": [(label, rules["bio_and_message_keywords"]) for label, rules in rulesets],
            "bio": [(label, rules["bio_keywords"] or rules["bio_and_message_keywords"]) for label, rules in rulesets],
        }
        check_name = settings.names and any(rules["substring"] or rules["smart"] for _, rules in field_rules["name"])

        def has_content_rules(field):
            return any(rules["simple_keywords"] or rules["regex_patterns"] or rules.get("url_regex_patterns")
                       for _, rules in field_rules[field])

        check_content = has_content_rules("message")
        check_bio = settings.bios and not channel and has_content_rules("bio")
        emoji_count = custom_emoji_count(message, rich)
        threshold = settings.custom_emoji_threshold
        emoji_trigger = threshold > 0 and emoji_count >= threshold
        if not (check_name or (message is not None and check_content) or check_bio or emoji_trigger):
            decision.update(verdict="skipped", skip_reason="no_applicable_rules")
            return
        if not channel and settings.skip_admins:
            decision["admin_status"] = await self.admin_status(bot, chat.id, actor.id)
            if decision["admin_status"] == "admin":
                decision.update(verdict="skipped", skip_reason="admin")
                return
        name = (actor.title or "") if channel else " ".join(filter(None, [actor.username, actor.full_name]))
        fields = {}
        if check_name and name.strip():
            fields["name"] = name
        if message is not None and (check_content or emoji_trigger):
            # Hidden clickable text must not conceal the URL target from screening.
            links = [entity.url for entity in message_entities(message)
                     if entity.type == MessageEntity.TEXT_LINK and entity.url]
            body = "\n".join(filter(None, [message.text, message.caption, *links,
                                          *inline_button_urls(message), rich.text, *rich.urls]))
            if body.strip() or emoji_trigger:
                fields["message"] = body
        bio_status = "not_needed" if settings.bios else "disabled"
        if check_bio:
            if decision["bio"] is not None:
                bio_status, bio = "available", decision["bio"]
            else:
                bio_status, bio = await self.bio(bot, actor.id, settings.bio_cache_seconds)
            if bio.strip():
                fields["bio"] = bio
            decision["bio"] = bio if bio_status == "available" else None
        decision["bio_status"] = bio_status
        decision["screened_fields"] = list(fields)
        if not fields:
            decision.update(verdict="skipped", skip_reason="no_screenable_content")
            return
        excerpts = {}
        for field, content in fields.items():
            hits, excerpts[field] = _rule_matches(content, field_rules[field])
            if hits:
                decision["matches"][field] = hits
        if emoji_trigger:
            reason = f"Custom-emoji saturation: {emoji_count} (threshold {threshold})"
            decision["matches"]["message"] = [reason, *decision["matches"].get("message", [])]
        alerts = group.alerts
        cooldown = settings.bio_alert_cooldown_seconds
        bio_alert_key = None
        previous_bio_alert = _MISSING
        if cooldown and check_bio and bio_status == "available" and alerts.chat_id is not None:
            bio_alert_key = ("bio_alert", chat.id, actor.id, alerts.chat_id, alerts.message_thread_id, cooldown)
            previous_bio_alert = self.cached(bio_alert_key)
            if previous_bio_alert is not _MISSING and previous_bio_alert[0] != decision["bio"]:
                self.cache.pop(bio_alert_key, None)
                previous_bio_alert = _MISSING

        if not decision["matches"]:
            return
        matches = {field: [clip(hit, 200) for hit in hits[:20]] for field, hits in decision["matches"].items()}
        decision["verdict"] = "flagged"
        decision["alert_delivery"] = "not_configured"
        report = {
            "platform": "telegram", "mode": "observe", "chat_id": chat.id, "group": clip(group.name, 100),
            "user_id": actor.id, "actor_type": "channel" if channel else "user", "name": clip(name, 200),
            "event": event, "message_id": message.message_id if message else None,
            "admin_status": decision["admin_status"], "bio_status": bio_status, "matches": matches,
            "custom_emoji_count": emoji_count,
            "evidence": {field: alert_excerpt(fields[field], excerpts[field]) for field in matches},
            **message_context(message, rich),
        }
        payload = json.dumps(report, ensure_ascii=False)
        logger.info("Telegram detection %s", payload, extra={"detection": report})
        if alerts.chat_id is None:
            return
        signature = None
        if bio_alert_key is not None and matches.keys() == {"bio"}:
            signature = (decision["bio"], tuple(decision["matches"]["bio"]))
            if previous_bio_alert == signature:
                decision["alert_delivery"] = "suppressed_duplicate_bio"
                return
        try:
            await bot.send_message(
                alerts.chat_id, clip(_alert_text(report), 3900),
                message_thread_id=alerts.message_thread_id,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
                read_timeout=5, connect_timeout=3,
            )
        except TelegramError as error:
            decision.update(alert_delivery="failed", alert_error=type(error).__name__)
            logger.warning("Telegram alert delivery failed for %s (%s); observation retained in logs",
                           chat.id, type(error).__name__)
        else:
            decision["alert_delivery"] = "sent"
            if signature is not None:
                self.remember(bio_alert_key, signature, cooldown)

    async def join(self, bot, chat, actor, group, date, **event_info):
        key = ("join", chat.id, actor.id, int(date.timestamp()))
        reason = None
        if not group.screening.joins:
            reason = "joins_disabled"
        elif self.cached(key) is not _MISSING:
            reason = "duplicate_join"
        else:
            self.remember(key, True, 60)
        await self.screen(bot, chat, actor, group, "join", event_date=date.isoformat(),
                          skip_reason=reason, **event_info)

    def enabled_group(self, chat):
        if chat.type not in ("group", "supergroup"):
            return None
        self.configs.reload()
        group = self.configs.groups.get(chat.id)
        return group if group is not None and group.enabled else None

    async def handle_membership(self, update, context):
        change = update.chat_member or update.my_chat_member
        chat = change.chat
        group = self.enabled_group(chat)
        if group is None:
            return
        self.cache.pop(("admins", chat.id), None)
        if update.my_chat_member:
            logger.info("Telegram membership: %s (%s), bot status %s", group.name, chat.id,
                        change.new_chat_member.status)
        elif not _is_member(change.old_chat_member) and _is_member(change.new_chat_member):
            await self.join(context.bot, chat, change.new_chat_member.user, group, change.date,
                            update_id=update.update_id)

    async def handle_join_request(self, update, context):
        request = update.chat_join_request
        chat = request.chat
        if group := self.enabled_group(chat):
            await self.screen(context.bot, chat, request.from_user, group, "join_request",
                              supplied_bio=request.bio, event_date=request.date.isoformat(),
                              skip_reason=None if group.screening.joins else "joins_disabled",
                              update_id=update.update_id)

    async def handle_message(self, update, context):
        observed_at = datetime.now(timezone.utc).isoformat()
        message = update.effective_message
        chat = message.chat
        if chat.type == "private" and update.message:
            logger.info("Telegram private chat available: %s", chat.id, extra={"private_chat_id": chat.id})
            return
        group = self.enabled_group(chat)
        if group is None:
            return
        if message.new_chat_members:
            for member in message.new_chat_members:
                await self.join(context.bot, chat, member, group, message.date, message=message,
                                update_id=update.update_id, observed_at=observed_at)
            return
        event, enabled = ("edit", group.screening.edits) if update.edited_message else ("message", group.screening.messages)
        actor = message.sender_chat or message.from_user
        reason = None if enabled else f"{event}s_disabled"
        if actor is None:
            reason = "missing_actor"
        await self.screen(context.bot, chat, actor, group, event, message=message,
                          skip_reason=reason, update_id=update.update_id, observed_at=observed_at)


def _is_member(member):
    return (member.status in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
            or (member.status == ChatMemberStatus.RESTRICTED and member.is_member))

async def handle_error(update, context):
    # Exception strings and HTTP request logging can contain the credential-bearing API URL.
    logger.error("Telegram update failed (%s); continuing", type(context.error).__name__)


async def close_recording(app):
    app.bot_data["screening"].recorder.close()


def build_application(token, *, config_dir=DATA / "telegram" / "groups", global_config=DATA / "global.yaml",
                      base_url=None, record_dir=DATA / "telegram" / "records"):
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    configs = ConfigStore(config_dir, global_config)
    configs.reload()
    engine = TelegramScreening(configs, JsonlRecorder(record_dir, token=token))
    builder = Application.builder().token(token).post_shutdown(close_recording)
    if base_url:
        builder = builder.base_url(base_url)
    app = builder.build()
    app.bot_data["screening"] = engine
    app.add_handlers([
        MessageHandler(filters.UpdateType.MESSAGES, engine.handle_message),
        ChatMemberHandler(engine.handle_membership, ChatMemberHandler.ANY_CHAT_MEMBER),
        ChatJoinRequestHandler(engine.handle_join_request),
    ])
    app.add_error_handler(handle_error)
    return app


async def check_access(app):
    """Inspect configuration and access without starting polling or sending messages."""
    configs = app.bot_data["screening"].configs
    enabled = [group for group in configs.groups.values() if group.enabled]
    failed = bool(configs.errors) or not enabled
    if not enabled:
        logger.error("No enabled Telegram groups configured")
    async with app:
        bot = app.bot
        logger.info("Telegram bot @%s; observation mode", bot.username)
        for group in enabled:
            try:
                chat = await bot.get_chat(group.chat_id)
                member = await bot.get_chat_member(group.chat_id, bot.id)
                print(json.dumps({"name": group.name, "chat_id": chat.id, "title": chat.title,
                                  "bot_status": member.status,
                                  "ordinary_messages_visible": member.status in ("administrator", "creator")
                                  or bool(bot.can_read_all_group_messages)}, ensure_ascii=False))
            except TelegramError as error:
                failed = True
                logger.error("Telegram access check failed for %s (%s)", group.chat_id, type(error).__name__)
    if failed:
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Check API access without polling or sending messages")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(Path(__file__).resolve().parent / ".env")
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise SystemExit("TELEGRAM_BOT_TOKEN is not set")
    for handler in logging.getLogger().handlers:
        handler.setFormatter(TokenFormatter(token))
    try:
        app = build_application(token)
        if args.check:
            asyncio.run(check_access(app))
        else:
            logger.info("Starting Telegram observation worker; no moderation or command handlers")
            app.run_polling(allowed_updates=["message", "edited_message", "chat_member", "my_chat_member",
                                             "chat_join_request"], drop_pending_updates=False)
    except TelegramError as error:
        # PTB's InvalidToken exception includes the token itself in its message.
        raise SystemExit(f"Telegram startup failed ({type(error).__name__})") from None


if __name__ == "__main__":
    main()
