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
from telegram import LinkPreviewOptions, MessageEntity, Update
from telegram.constants import ChatMemberStatus
from telegram.error import TelegramError
from telegram.ext import Application, TypeHandler

from telegram_config import DATA, ConfigStore
from telegram_content import custom_emoji_count, inline_button_urls, rich_content, split_urls, without_emoji_joiners
from telegram_recording import JsonlRecorder, event_record, text_urls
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
    encoded = str(text).encode("utf-16-le")
    return (encoded[:(limit - 1) * 2].decode("utf-16-le", errors="ignore") + "…"
            if len(encoded) > limit * 2 else str(text))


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
    types = []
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
            types.append(label)
    if message.text or message.caption or rich.text:
        types.append("text")
    # Telegram supplies document alongside animation for backwards compatibility.
    if message.document and not message.animation:
        types.append("document")
    if message.sticker:
        types.append("sticker")
        for field, label in (("is_animated", "stickeranimated"), ("is_video", "stickervideo"),
                             ("premium_animation", "stickerpremium")):
            if getattr(message.sticker, field, None):
                types.append(label)
    origin = message.forward_origin
    if origin:
        types.append("forward")
        kind = "bot" if origin.type == "user" and origin.sender_user.is_bot else origin.type
        types.append("forward" + kind.replace("_", ""))
    if message.sender_chat and message.sender_chat.id != message.chat.id:
        types.append("anonchannel")
    if message.guest_bot_caller_user or message.guest_bot_caller_chat or message.guest_query_id:
        types.append("guestbot")
    labels = {MessageEntity.CUSTOM_EMOJI: "emojicustom", MessageEntity.SPOILER: "spoiler",
              MessageEntity.URL: "url", MessageEntity.TEXT_LINK: "url", MessageEntity.EMAIL: "email",
              MessageEntity.PHONE_NUMBER: "phone", MessageEntity.CASHTAG: "cashtag"}
    for entity in (*(message.entities or ()), *(message.caption_entities or ())):
        if entity.type == MessageEntity.BOT_COMMAND and entity.offset == 0:
            types.append("command")
        if entity.type in labels:
            types.append(labels[entity.type])
    if message.has_media_spoiler:
        types.append("spoiler")
    if isinstance(message.api_kwargs.get("rich_message"), dict):
        types.extend(("richmessage", *rich.layouts))
        if rich.urls:
            types.append("url")
        if rich.custom_emoji_count:
            types.append("emojicustom")
    link = message.link if message.message_id > 0 else None
    # PTB adds ?thread=None to non-topic replies; retain the clean permalink.
    if link:
        link = link.removesuffix("?thread=None")
    return {"message_types": sorted(set(types)) or ["other"], "message_link": link}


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
        while len(self.cache) > 2048:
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
        return "unknown" if admins is None else "admin" if user_id in admins else "member"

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

    async def screen(self, bot, chat, actor, group, event, *, message=None, supplied_bio=None, channel=False,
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
                                   message=None if event == "join" else message,
                                   supplied_bio=supplied_bio, channel=channel)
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
        return decision

    async def _screen(self, bot, chat, actor, group, event, decision, rich, *, message=None, supplied_bio=None, channel=False):
        if not channel and (actor.is_bot or actor.id in group.whitelisted_user_ids):
            decision.update(verdict="skipped", skip_reason="bot" if actor.is_bot else "trusted_user")
            return
        if channel and actor.id == chat.id and group.screening.skip_admins:
            decision.update(verdict="skipped", skip_reason="anonymous_admin")
            return
        rulesets = [group.keywords.model_dump()]
        if group.use_global_keywords:
            rulesets.append(self.configs.global_keywords.model_dump())
        field_rules = {
            "name": [rules["username_keywords"] for rules in rulesets],
            "message": [rules["bio_and_message_keywords"] for rules in rulesets],
            "bio": [rules["bio_and_message_keywords"] if rules["bio_keywords"] is None
                    else rules["bio_keywords"] for rules in rulesets],
        }
        check_name = group.screening.names and any(rules["substring"] or rules["smart"]
                                                   for rules in field_rules["name"])

        def has_content_rules(field):
            return any(rules["simple_keywords"] or rules["regex_patterns"] or rules.get("url_regex_patterns")
                       for rules in field_rules[field])

        check_content = has_content_rules("message")
        check_bio = group.screening.bios and not channel and has_content_rules("bio")
        emoji_count = custom_emoji_count(message, rich)
        threshold = group.screening.custom_emoji_threshold
        emoji_trigger = threshold > 0 and emoji_count >= threshold
        if not (check_name or (message is not None and check_content) or check_bio or emoji_trigger):
            decision.update(verdict="skipped", skip_reason="no_applicable_rules")
            return
        admin_status = "not_checked"
        if not channel and group.screening.skip_admins:
            admin_status = await self.admin_status(bot, chat.id, actor.id)
            decision["admin_status"] = admin_status
            if admin_status == "admin":
                decision.update(verdict="skipped", skip_reason="admin")
                return
        name = (actor.title or "") if channel else " ".join(filter(None, [actor.username, actor.full_name]))
        fields = {}
        if check_name and name.strip():
            fields["name"] = name
        if message is not None and (check_content or emoji_trigger):
            # Hidden clickable text must not conceal the URL target from screening.
            links = [entity.url for entity in (*(message.entities or ()), *(message.caption_entities or ()))
                     if entity.type == MessageEntity.TEXT_LINK and entity.url]
            body = "\n".join(filter(None, [message.text, message.caption, *links,
                                          *inline_button_urls(message), rich.text, *rich.urls]))
            if body.strip() or emoji_trigger:
                fields["message"] = body
        bio_status = "not_needed" if group.screening.bios else "disabled"
        if check_bio:
            if supplied_bio is not None:
                bio_status, bio = "available", supplied_bio
            else:
                bio_status, bio = await self.bio(bot, actor.id, group.screening.bio_cache_seconds)
            if bio.strip():
                fields["bio"] = bio
            decision["bio"] = bio if bio_status == "available" else None
        decision["bio_status"] = bio_status
        decision["screened_fields"] = list(fields)
        if not fields:
            decision.update(verdict="skipped", skip_reason="no_screenable_content")
            return
        matches = {}
        evidence = {}
        for field, text in fields.items():
            hits = []
            excerpts = {}
            normalized = without_emoji_joiners(text)
            for index, rules in enumerate(field_rules[field]):
                label = "Local" if index == 0 else "Global"
                url_patterns = rules.get("url_regex_patterns") if field == "bio" else None
                if url_patterns is None:
                    hits.extend(check_text_for_keywords(normalized, rules, label, evidence=excerpts))
                    continue
                prose, urls = split_urls(normalized)
                hits.extend(check_text_for_keywords(prose, rules, label, evidence=excerpts))
                url_rules = {"regex_patterns": url_patterns,
                             "whitelisted_domains_regex": rules["whitelisted_domains_regex"]}
                for url in urls:
                    hits.extend(check_text_for_keywords(url, url_rules, label + " bio URL", evidence=excerpts))
            evidence[field] = excerpts
            if hits:
                decision["matches"][field] = list(dict.fromkeys(hits))
                matches[field] = [clip(hit, 200) for hit in decision["matches"][field]][:20]
        if emoji_trigger:
            reason = f"Custom-emoji saturation: {emoji_count} (threshold {threshold})"
            matches["message"] = [reason, *matches.get("message", [])][:20]
            decision["matches"]["message"] = [reason, *decision["matches"].get("message", [])]
        cooldown = group.screening.bio_alert_cooldown_seconds
        bio_alert_key = None
        previous_bio_alert = _MISSING
        if cooldown and check_bio and bio_status == "available" and group.alerts.chat_id is not None:
            bio_alert_key = ("bio_alert", chat.id, actor.id, group.alerts.chat_id,
                             group.alerts.message_thread_id, cooldown)
            previous_bio_alert = self.cached(bio_alert_key)
            if previous_bio_alert is not _MISSING and previous_bio_alert[0] != decision["bio"]:
                self.cache.pop(bio_alert_key, None)
                previous_bio_alert = _MISSING

        if not matches:
            return
        decision["verdict"] = "flagged"
        decision["alert_delivery"] = "not_configured"
        report = {
            "platform": "telegram", "mode": "observe", "chat_id": chat.id, "group": clip(group.name, 100),
            "user_id": actor.id, "actor_type": "channel" if channel else "user", "name": clip(name, 200),
            "event": event, "message_id": message.message_id if message else None,
            "admin_status": admin_status, "bio_status": bio_status, "matches": matches,
            "custom_emoji_count": emoji_count,
            "evidence": {field: alert_excerpt(fields[field], evidence[field].values()) for field in matches},
            **message_context(message, rich),
        }
        payload = json.dumps(report, ensure_ascii=False)
        logger.info("Telegram detection %s", payload, extra={"detection": report})
        if group.alerts.chat_id is not None:
            bio_only = bio_alert_key is not None and matches.keys() == {"bio"}
            if bio_only:
                signature = (decision["bio"], tuple(decision["matches"]["bio"]))
                if previous_bio_alert == signature:
                    decision["alert_delivery"] = "suppressed_duplicate_bio"
                    return
            evidence = "\n\n".join(f"{field}: {clip(', '.join(hits), 200)}\n{clip(report['evidence'][field], 700)}"
                                   for field, hits in matches.items())
            alert = (f"Observation only — no action taken\nGroup: {report['group']} ({chat.id})\n"
                     f"{report['actor_type'].title()}: {report['name']} ({actor.id})\n"
                     f"Source: {event}; message ID: {report['message_id']}\n"
                     f"Types: {clip(', '.join(report['message_types']), 240) or 'not applicable'}\n"
                     f"Link: {report['message_link'] or 'unavailable for this event/chat'}\n"
                     f"Admin: {admin_status}; bio: {bio_status}\n\n{evidence}")
            try:
                await bot.send_message(
                    group.alerts.chat_id, clip(alert, 3900),
                    message_thread_id=group.alerts.message_thread_id,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                    read_timeout=5, connect_timeout=3,
                )
                decision["alert_delivery"] = "sent"
                if bio_only:
                    self.remember(bio_alert_key, signature, cooldown)
            except TelegramError as error:
                decision.update(alert_delivery="failed", alert_error=type(error).__name__)
                logger.warning("Telegram alert delivery failed for %s (%s); observation retained in logs",
                               chat.id, type(error).__name__)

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

    async def handle(self, update, context):
        event_info = {"update_id": update.update_id, "observed_at": datetime.now(timezone.utc).isoformat()}
        self.configs.reload()
        chat = update.effective_chat
        if chat is not None and chat.type == "private" and update.message:
            logger.info("Telegram private chat available: %s", chat.id, extra={"private_chat_id": chat.id})
            return
        if chat is None or chat.type not in ("group", "supergroup"):
            return
        group = self.configs.groups.get(chat.id)
        if group is None or not group.enabled:
            return
        bot = context.bot
        member_update = update.chat_member or update.my_chat_member
        if member_update:
            self.cache.pop(("admins", chat.id), None)
            if update.my_chat_member:
                logger.info("Telegram membership: %s (%s), bot status %s", group.name, chat.id,
                            member_update.new_chat_member.status)
                return

            def is_member(member):
                return (member.status in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR,
                                          ChatMemberStatus.OWNER)
                        or (member.status == ChatMemberStatus.RESTRICTED and member.is_member))

            if not is_member(member_update.old_chat_member) and is_member(member_update.new_chat_member):
                await self.join(bot, chat, member_update.new_chat_member.user, group, member_update.date, **event_info)
            return
        if update.chat_join_request:
            request = update.chat_join_request
            await self.screen(bot, chat, request.from_user, group, "join_request", supplied_bio=request.bio,
                              event_date=request.date.isoformat(),
                              skip_reason=None if group.screening.joins else "joins_disabled", **event_info)
            return
        message = update.message or update.edited_message
        if message is None:
            return
        if message.new_chat_members:
            for member in message.new_chat_members:
                await self.join(bot, chat, member, group, message.date, message=message, **event_info)
            return
        event = "edit" if update.edited_message else "message"
        enabled = group.screening.edits if update.edited_message else group.screening.messages
        actor = message.sender_chat or message.from_user
        reason = None if enabled else "edits_disabled" if update.edited_message else "messages_disabled"
        if actor is None:
            reason = "missing_actor"
        await self.screen(bot, chat, actor, group, event, message=message, channel=bool(message.sender_chat),
                          skip_reason=reason, **event_info)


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
    app.add_handler(TypeHandler(Update, engine.handle))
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
