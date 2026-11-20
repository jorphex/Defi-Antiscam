"""Bounded local JSONL evidence for Telegram screening."""

import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path

from telegram import MessageEntity

from utils.text_filters import URL_CANDIDATE

logger = logging.getLogger("antiscam.telegram")


class _PrivateRotatingHandler(RotatingFileHandler):
    def _open(self):
        fd = os.open(self.baseFilename, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)
            return os.fdopen(fd, "a", encoding="utf-8")
        except Exception:
            os.close(fd)
            raise

    def handleError(self, record):
        # Let the recorder log only the error class, never the rejected payload.
        raise


class JsonlRecorder:
    def __init__(self, directory, *, token, max_bytes=10 * 1024 * 1024, backup_count=4):
        self.directory = Path(directory)
        self.token = token
        self.max_bytes = max_bytes
        self.backup_count = backup_count
        self.handler = None

    def write(self, event):
        try:
            payload = json.dumps(event, ensure_ascii=False, allow_nan=False).replace(self.token, "[REDACTED]")
            if self.handler is None:
                self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
                self.directory.chmod(0o700)
                self.handler = _PrivateRotatingHandler(
                    self.directory / "events.jsonl", maxBytes=self.max_bytes,
                    backupCount=self.backup_count, encoding="utf-8", delay=True,
                )
                self.handler.setFormatter(logging.Formatter("%(message)s"))
            self.handler.handle(logging.LogRecord(logger.name, logging.INFO, "", 0, payload, (), None))
            return True
        except Exception as error:
            logger.error("Telegram recording failed (%s); screening continues", type(error).__name__)
            return False

    def close(self):
        if self.handler is not None:
            self.handler.close()
            self.handler = None


def text_urls(text):
    return list(dict.fromkeys(match.group(0).rstrip(".,!?;:)]}")
                             for match in URL_CANDIDATE.finditer(text or "")))


def event_record(chat, actor, group, event, *, message=None, update_id=None, observed_at=None):
    def date(value):
        return value.isoformat() if value else None

    def urls(caption=False):
        if message is None:
            return []
        parsed = message.parse_caption_entities() if caption else message.parse_entities()
        found = [entity.url if entity.type == MessageEntity.TEXT_LINK else text
                 for entity, text in parsed.items()
                 if entity.type in (MessageEntity.URL, MessageEntity.TEXT_LINK)]
        found.extend(text_urls(message.caption if caption else message.text))
        return list(dict.fromkeys(found))

    name = getattr(actor, "full_name", None) or getattr(actor, "title", None)
    keyboard = getattr(getattr(message, "reply_markup", None), "inline_keyboard", ())
    return {
        "schema_version": 1, "platform": "telegram", "mode": "observe",
        "observed_at": observed_at, "update_id": update_id,
        "chat_id": chat.id, "group": group.name, "event": event,
        "user_id": actor.id if actor else None,
        "actor_type": "channel" if getattr(actor, "type", None) else "user" if actor else "unknown",
        "name": name, "first_name": getattr(actor, "first_name", None),
        "last_name": getattr(actor, "last_name", None), "username": getattr(actor, "username", None),
        "message_id": message.message_id if message else None,
        "message_date": date(message.date) if message else None,
        "edit_date": date(message.edit_date) if message else None,
        "message": message.text if message else None, "caption": message.caption if message else None,
        "entities": [entity.to_dict() for entity in (message.entities or ())] if message else [],
        "caption_entities": [entity.to_dict() for entity in (message.caption_entities or ())] if message else [],
        "rich_message": message.api_kwargs.get("rich_message") if message else None,
        "custom_emoji_count": sum(entity.type == MessageEntity.CUSTOM_EMOJI
                                  for entity in (*(message.entities or ()), *(message.caption_entities or ()))) if message else 0,
        "urls": {"message": urls(), "caption": urls(True), "bio": [],
                 "buttons": list(dict.fromkeys(button.url for row in keyboard for button in row if button.url))},
        "verdict_source": "rules", "action": "none",
    }
