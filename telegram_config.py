"""Validated per-group configuration for the Telegram observation worker."""

import logging
import re
from functools import cached_property
from pathlib import Path
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator
from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError

logger = logging.getLogger("antiscam.telegram")
DATA = Path(__file__).resolve().parent / "data"


def _valid_regex(pattern: str) -> str:
    try:
        re.compile(pattern)
    except re.error as error:
        raise ValueError("Invalid regular expression") from error
    return pattern


Regex = Annotated[str, AfterValidator(_valid_regex)]


class ConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class NameRules(ConfigModel):
    substring: list[str] = Field(default_factory=list)
    smart: list[str] = Field(default_factory=list)


class ContentRules(ConfigModel):
    simple_keywords: list[str] = Field(default_factory=list)
    regex_patterns: list[Regex] = Field(default_factory=list)
    whitelisted_domains_regex: list[Regex] = Field(default_factory=list)


class BioRules(ContentRules):
    # An explicit list separates URL rules from bio prose rules.
    url_regex_patterns: list[Regex] | None = None


class Keywords(ConfigModel):
    username_keywords: NameRules = Field(default_factory=NameRules)
    bio_and_message_keywords: ContentRules = Field(default_factory=ContentRules)
    bio_keywords: BioRules | None = None

    @cached_property
    def rules_by_field(self) -> dict[str, dict]:
        """Serialize rules once per validated configuration."""
        message = self.bio_and_message_keywords.model_dump()
        return {
            "name": self.username_keywords.model_dump(),
            "message": message,
            "bio": message if self.bio_keywords is None else self.bio_keywords.model_dump(),
        }


class Screening(ConfigModel):
    messages: bool = True
    edits: bool = True
    joins: bool = True
    names: bool = True
    bios: bool = True
    skip_admins: bool = True
    bio_cache_seconds: Annotated[int, Field(ge=0, le=3600)] = 300
    bio_alert_cooldown_seconds: Annotated[int, Field(ge=0, le=86400)] = 0
    custom_emoji_threshold: Annotated[int, Field(ge=0)] = 0


class Alerts(ConfigModel):
    chat_id: int | None = None
    message_thread_id: Annotated[int, Field(gt=0)] | None = None

    @model_validator(mode="after")
    def valid_destination(self):
        if self.chat_id == 0 or (self.message_thread_id is not None and self.chat_id is None):
            raise ValueError("A nonzero alert chat_id is required for an alert topic")
        return self


class GroupConfig(ConfigModel):
    chat_id: Annotated[int, Field(lt=0)] | None = None
    name: str
    enabled: bool = False
    record_events: bool = False
    use_global_keywords: bool = True
    whitelisted_user_ids: list[Annotated[int, Field(gt=0)]] = Field(default_factory=list)
    screening: Screening = Field(default_factory=Screening)
    alerts: Alerts = Field(default_factory=Alerts)
    keywords: Keywords = Field(default_factory=Keywords)

    @model_validator(mode="after")
    def enabled_id(self):
        if self.enabled and self.chat_id is None:
            raise ValueError("Enabled groups require a negative Telegram chat_id")
        return self


class ConfigStore:
    def __init__(self, directory: Path, global_path: Path):
        self.directory = Path(directory)
        self.global_path = Path(global_path)
        self.groups: dict[int, GroupConfig] = {}
        self.global_keywords = Keywords()
        self._groups_by_path = {}
        self.errors = []
        self._signature = None

    def reload(self):
        """Apply valid edits; retain working rules when an edit cannot be loaded."""
        paths = sorted(self.directory.glob("*.yaml"))
        signature = []
        for path in [*paths, self.global_path]:
            try:
                stat = path.stat()
                signature.append((str(path), stat.st_ino, stat.st_mtime_ns, stat.st_size))
            except OSError:
                signature.append((str(path), None, None, None))
        if signature == self._signature:
            return
        yaml = YAML(typ="safe")
        groups = {}
        loaded = {}
        duplicates = set()
        self.errors = []
        for path in paths:
            try:
                group = GroupConfig.model_validate(yaml.load(path.read_text(encoding="utf-8")))
            except (OSError, ValueError, TypeError, YAMLError) as error:
                self.errors.append(path.name)
                group = self._groups_by_path.get(path)
                logger.error("Invalid Telegram config %s (%s); %s", path.name, type(error).__name__,
                             "retaining last valid version" if group else "skipping")
            if group is not None:
                loaded[path] = group
                if group.chat_id is not None:
                    if group.chat_id in groups:
                        duplicates.add(group.chat_id)
                    groups[group.chat_id] = group
        for chat_id in duplicates:
            del groups[chat_id]
            self.errors.append(f"duplicate {chat_id}")
            logger.error("Skipping duplicate Telegram chat_id %s", chat_id)
        global_keywords = self.global_keywords
        if any(group.enabled and group.use_global_keywords for group in groups.values()):
            try:
                raw = yaml.load(self.global_path.read_text(encoding="utf-8"))
                rules = raw.get("global_keywords", {})
                global_keywords = Keywords.model_validate({key: value for key, value in rules.items()
                                                           if key in Keywords.model_fields})
            except (OSError, ValueError, TypeError, AttributeError, YAMLError) as error:
                self.errors.append(self.global_path.name)
                logger.error("Shared Telegram keywords unavailable (%s); retaining last valid rules",
                             type(error).__name__)
        self.groups = groups
        self._groups_by_path = loaded
        self.global_keywords = global_keywords
        self._signature = signature
