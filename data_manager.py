# /antiscam/data_manager.py

import os
import json
import logging
import hashlib
import asyncio
import tempfile
from collections.abc import Callable
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import cached_property
from time import time_ns
from uuid import uuid4
from weakref import WeakValueDictionary
import aiosqlite
from typing import Optional

from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedMap
from ruamel.yaml.error import YAMLError
from ruamel.yaml.scalarbool import ScalarBoolean
from pydantic import BaseModel, TypeAdapter, ValidationError, field_validator, model_validator

from config import (
    DATA_DIR,
    GLOBAL_CONFIG_FILE,
    SERVERS_CONFIG_DIR,
    LEGACY_CONFIG_FILE,
    LEGACY_KEYWORDS_FILE,
    FED_STATS_FILE,
    SYNC_STATUS_FILE,
    SCAM_SERVERS_FILE,
    SYSTEM_PROMPT_FILE,
    stats_lock,
    config_lock,
    sync_status_lock,
)

logger = logging.getLogger()
DB_FILE = os.path.join(DATA_DIR, "antiscam.db")
DEFAULT_FLOOD_WINDOW_SECONDS = 5
BAN_COLUMNS = "user_id, username, reason, origin_guild_id, origin_guild_name, moderator_id, timestamp, bio_at_import"
SQLITE_NOW_MS = "(strftime('%s', 'now') * 1000 + substr(strftime('%f', 'now'), 4))"
INSERT_BAN = f"""
    INSERT OR IGNORE INTO bans ({BAN_COLUMNS}, revision, activated_at_ms)
    SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, hex(randomblob(16)), {SQLITE_NOW_MS}
    WHERE NOT EXISTS (SELECT 1 FROM pending_unbans WHERE user_id = ?1)
"""
APPROVE_BAN = INSERT_BAN + """
    ON CONFLICT(user_id) DO UPDATE SET revision = excluded.revision, activated_at_ms = excluded.activated_at_ms
"""

# Only active/waiting users retain a lock. No unbounded per-user cache.
_ban_action_locks = WeakValueDictionary()


def ban_action_lock(user_id: int | str) -> asyncio.Lock:
    key = str(user_id)
    lock = _ban_action_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _ban_action_locks[key] = lock
    return lock


_yaml = YAML()
_yaml.preserve_quotes = True
_yaml.indent(mapping=2, sequence=4, offset=2)
_yaml.width = 120

# --- IN-MEMORY CACHES ---
_config_cache: Optional[dict] = None
_keywords_cache: Optional[dict] = None
_config_cache_mtime: Optional[str] = None
_keywords_cache_mtime: Optional[str] = None
_config_cache_source: Optional[str] = None
_keywords_cache_source: Optional[str] = None

# --- YAML + VALIDATION MODELS ---
FLOOD_NUMBER_FIELDS = ("time_window_seconds", "message_threshold", "channel_threshold")


def _valid_flood_number(key: str, value: int | float) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < float("inf"):
        return False
    try:
        return key != "time_window_seconds" or timedelta(seconds=value) > timedelta()
    except OverflowError:
        return False


class LlmSettingsModel(BaseModel):
    automation_mode: str = "off"
    automation_delay_seconds: int = 180
    assign_role_on_safe: bool = False
    safe_role_id: Optional[int] = None

class FloodDetectionModel(BaseModel):
    enabled: bool = False
    time_window_seconds: int = DEFAULT_FLOOD_WINDOW_SECONDS
    message_threshold: int = 5
    channel_threshold: int = 2

    @field_validator(*FLOOD_NUMBER_FIELDS, mode="wrap")
    @classmethod
    def _validate_number(cls, value, handler, info):
        if isinstance(value, (bool, ScalarBoolean)):
            raise ValueError("Flood windows and thresholds require numbers")
        number = handler(value)
        if not _valid_flood_number(info.field_name, number):
            raise ValueError("Flood windows and thresholds must be positive and representable")
        return number

    @model_validator(mode="wrap")
    @classmethod
    def _recover_invalid_settings(cls, data, handler, info):
        """Leave rejected fields unset so server overrides inherit global values."""
        try:
            return handler(data)
        except ValidationError as error:
            source = (info.context or {}).get("source", "YAML")
            if not isinstance(data, dict):
                logger.warning("Ignoring invalid flood detection section in %s", source)
                return handler({})
            invalid = {issue["loc"][0] for issue in error.errors()}
            for key in sorted(invalid):
                logger.warning("Ignoring invalid flood detection %s in %s", key, source)
            return handler({key: value for key, value in data.items() if key not in invalid})

class UsernameKeywordsModel(BaseModel):
    substring: list[str] = []
    smart: list[str] = []

class BioMessageKeywordsModel(BaseModel):
    simple_keywords: list[str] = []
    regex_patterns: list[str] = []
    whitelisted_domains_regex: list[str] = []

class KeywordRulesetModel(BaseModel):
    username_keywords: UsernameKeywordsModel = UsernameKeywordsModel()
    bio_and_message_keywords: BioMessageKeywordsModel = BioMessageKeywordsModel()

class GlobalKeywordsModel(KeywordRulesetModel):
    suspicious_identity_tags: list[str] = []

class LegacyKeywordsModel(BaseModel, hide_input_in_errors=True):
    global_keywords: GlobalKeywordsModel = GlobalKeywordsModel()
    per_server_keywords: dict[str, KeywordRulesetModel] = {}

class DefaultsModel(BaseModel):
    timeout_duration_minutes: int = 10
    delete_messages_on_ban_days: int = 0
    llm_settings: LlmSettingsModel = LlmSettingsModel()
    flood_detection: FloodDetectionModel = FloodDetectionModel()

class FederationIdsModel(BaseModel, hide_input_in_errors=True):
    federated_guild_ids: list[int] = []
    whitelisted_user_ids: list[int] = []

    @field_validator("federated_guild_ids")
    @classmethod
    def _deduplicate_guild_ids(cls, guild_ids: list[int]) -> list[int]:
        return list(dict.fromkeys(guild_ids))

class LegacyFederationModel(FederationIdsModel):
    bot_owner_id: int | None = None
    moderator_roles_per_guild: dict[str, list[int]] = {}

class GlobalConfigModel(FederationIdsModel):
    server_name_to_id: dict[str, str] = {}
    bot_owner_id: Optional[int] = None
    log_channel_id: Optional[int] = None
    manual_ban_default_reason: str = "Scam link"
    defaults: DefaultsModel = DefaultsModel()
    global_keywords: GlobalKeywordsModel = GlobalKeywordsModel()

class ChannelsModel(BaseModel):
    action_alert: Optional[int] = None
    federation_notice: Optional[int] = None

class RolesModel(BaseModel):
    moderator: list[int] = []
    whitelisted: list[int] = []

class TimeoutsModel(BaseModel):
    minutes: Optional[int] = None
    delete_messages_days: Optional[int] = None

class ServerConfigModel(BaseModel, hide_input_in_errors=True):
    guild_id: int
    name: Optional[str] = None
    channels: ChannelsModel = ChannelsModel()
    roles: RolesModel = RolesModel()
    timeouts: TimeoutsModel = TimeoutsModel()
    llm_settings: Optional[LlmSettingsModel] = None
    flood_detection: Optional[FloodDetectionModel] = None
    keywords: KeywordRulesetModel = KeywordRulesetModel()


ServerConfigFiles = dict[str, tuple[CommentedMap, ServerConfigModel]]
_guild_id_adapter = TypeAdapter(int)

# --- YAML HELPERS ---

class InvalidConfig(ValueError):
    """A config load or edit cannot proceed."""


def _read_config_bytes(path: str) -> bytes | None:
    try:
        with open(path, "rb") as stream:
            return stream.read()
    except FileNotFoundError:
        return None


def _read_global_contents() -> bytes | None:
    try:
        return _read_config_bytes(GLOBAL_CONFIG_FILE)
    except OSError as error:
        raise InvalidConfig("Could not read the global config.") from error


def _parse_yaml(path: str, contents: bytes) -> CommentedMap:
    filename = os.path.basename(path)
    try:
        data = _yaml.load(contents.decode("utf-8"))
    except (ValueError, YAMLError) as error:
        raise InvalidConfig(f"Malformed YAML in {filename}.") from error
    if not isinstance(data, CommentedMap):
        raise InvalidConfig(f"Expected a YAML mapping in {filename}.")
    return data


def _atomic_write(path, writer, *, before_replace=None) -> None:
    """Replace a complete file only after serialization succeeds."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".antiscam-", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            if os.path.exists(path):
                os.fchmod(stream.fileno(), os.stat(path).st_mode & 0o777)
            writer(stream)
        if before_replace is not None:
            before_replace()
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _write_yaml(path: str, data: CommentedMap, *, before_replace=None) -> None:
    _atomic_write(path, lambda stream: _yaml.dump(data, stream), before_replace=before_replace)


def ensure_runtime_dirs() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(SERVERS_CONFIG_DIR, exist_ok=True)


def _read_server_contents() -> dict[str, bytes | None]:
    contents: dict[str, bytes | None] = {}
    if not os.path.isdir(SERVERS_CONFIG_DIR):
        return contents
    for filename in sorted(os.listdir(SERVERS_CONFIG_DIR)):
        if not filename.endswith(".yaml"):
            continue
        path = os.path.join(SERVERS_CONFIG_DIR, filename)
        try:
            contents[path] = _read_config_bytes(path)
        except OSError:
            contents[path] = None
    return contents


def _legacy_mtime(path: str) -> Optional[float]:
    try:
        return os.path.getmtime(path) if os.path.exists(path) else None
    except OSError:
        return None


def _file_sha256(path: str) -> str | None:
    try:
        with open(path, "rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    except OSError:
        return None


def _config_changed(
    global_contents: bytes | None, *, server_contents: dict[str, bytes | None] | None = None,
    legacy_revisions: tuple[tuple[str, str | None], ...] = (),
) -> bool:
    try:
        return (
            _read_config_bytes(GLOBAL_CONFIG_FILE) != global_contents
            or (server_contents is not None and _read_server_contents() != server_contents)
            or any(_file_sha256(path) != revision for path, revision in legacy_revisions)
        )
    except OSError:
        return True


def _load_global_yaml(contents: bytes | None, *, strict: bool = False) -> tuple[CommentedMap, GlobalConfigModel] | None:
    if contents is None:
        return None
    try:
        document = _parse_yaml(GLOBAL_CONFIG_FILE, contents)
        return document, GlobalConfigModel.model_validate(document, context={"source": GLOBAL_CONFIG_FILE})
    except (InvalidConfig, ValidationError) as error:
        logger.error("Invalid configuration in %s: %s", GLOBAL_CONFIG_FILE, error)
        if strict:
            raise InvalidConfig("The global config is invalid.") from error
    return None


def _rejected_server_id(filename: str, document: CommentedMap | None) -> int | None:
    if document is not None:
        try:
            return _guild_id_adapter.validate_python(document.get("guild_id"))
        except ValidationError:
            pass
    return parse_user_id(filename.removesuffix(".yaml"))


def _load_server_configs(
    *, contents: dict[str, bytes | None], strict: bool = True,
) -> tuple[ServerConfigFiles, set[int | None]]:
    configs: ServerConfigFiles = {}
    rejected_ids: set[int | None] = set()
    for path, raw in contents.items():
        filename = os.path.basename(path)
        document = None
        try:
            if raw is None:
                raise InvalidConfig(f"The server config {filename} could not be read.")
            document = _parse_yaml(path, raw)
            configs[path] = document, ServerConfigModel.model_validate(document, context={"source": path})
        except InvalidConfig as error:
            if strict:
                raise
            logger.error("%s", error)
        except ValidationError as error:
            logger.error("Invalid configuration in %s: %s", path, error)
            if strict:
                raise InvalidConfig(f"The server config in {filename} is invalid.") from error
        else:
            continue
        rejected_ids.add(_rejected_server_id(filename, document))
    return configs, rejected_ids


@dataclass
class _YamlSnapshot:
    document: CommentedMap
    model: GlobalConfigModel
    server_contents: dict[str, bytes | None]
    revision: str

    @cached_property
    def reloadable_servers(self) -> tuple[ServerConfigFiles, set[int | None]] | None:
        servers, rejected = _load_server_configs(contents=self.server_contents, strict=False)
        # A partial reload can initialize a cache, but cannot replace a different revision.
        if rejected and (
            (_config_cache is not None and _config_cache_mtime != self.revision)
            or (_keywords_cache is not None and _keywords_cache_mtime != self.revision)
        ):
            return None
        return servers, rejected


def _load_yaml_snapshot(global_contents: bytes | None) -> _YamlSnapshot | None:
    if global_contents is None:
        return None
    global_yaml = _load_global_yaml(global_contents)
    if global_yaml is None:
        return None
    document, model = global_yaml
    contents = _read_server_contents()
    signatures = [
        (path, hashlib.sha256(raw).hexdigest() if raw is not None else None)
        for path, raw in contents.items()
    ]
    signatures.insert(0, (GLOBAL_CONFIG_FILE, hashlib.sha256(global_contents).hexdigest()))
    revision = hashlib.sha256(repr(signatures).encode()).hexdigest()
    return _YamlSnapshot(document, model, contents, revision)


def _read_yaml_snapshot() -> tuple[_YamlSnapshot | None, bool]:
    try:
        contents = _read_config_bytes(GLOBAL_CONFIG_FILE)
    except OSError as error:
        logger.error("Could not read the global config: %s", error)
        # A read failure must preserve an already validated YAML policy.
        return None, "yaml" not in (_config_cache_source, _keywords_cache_source)
    return _load_yaml_snapshot(contents), True


def _normalize_legacy_federation(document: dict) -> None:
    document.update(LegacyFederationModel.model_validate(document).model_dump(exclude_unset=True))


def _load_legacy_json(
    path: str, *, validate: Callable[[dict], object], strict: bool = False,
) -> tuple[dict | None, str | None]:
    contents = None
    try:
        contents = _read_config_bytes(path)
        if contents is None:
            return None, None
        data = json.loads(contents.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Expected a JSON object")
        validate(data)
    except (OSError, ValueError, RecursionError) as error:
        logger.error("Invalid legacy JSON at %s (%s).", path, error)
        if strict:
            raise InvalidConfig("The legacy config is invalid.") from error
        data = None
    return data, hashlib.sha256(contents).hexdigest() if contents is not None else None


# --- DATABASE INITIALIZATION ---
async def init_db():
    """Initializes the SQLite database and creates the table if missing."""
    ensure_runtime_dirs()
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS bans (
                user_id TEXT PRIMARY KEY,
                username TEXT,
                reason TEXT,
                origin_guild_id INTEGER,
                origin_guild_name TEXT,
                moderator_id INTEGER,
                timestamp TEXT,
                bio_at_import TEXT,
                revision TEXT NOT NULL,
                activated_at_ms INTEGER NOT NULL
            )
        """)
        await db.executescript("""
            CREATE TABLE IF NOT EXISTS pending_unbans (
                user_id TEXT NOT NULL,
                guild_id TEXT NOT NULL,
                username TEXT,
                revision TEXT NOT NULL,
                activated_at_ms INTEGER NOT NULL,
                requested_at_ms INTEGER,
                PRIMARY KEY (user_id, guild_id)
            );
            CREATE TABLE IF NOT EXISTS onboarding_runs (
                guild_id TEXT PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS onboarding_items (
                guild_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                PRIMARY KEY (guild_id, user_id)
            );
            CREATE INDEX IF NOT EXISTS onboarding_pending
                ON onboarding_items (guild_id, status, user_id);
            CREATE TABLE IF NOT EXISTS onboarding_exclusions (
                guild_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                PRIMARY KEY (guild_id, user_id)
            );
        """)
        await db.execute("BEGIN IMMEDIATE")
        async with db.execute("PRAGMA table_info(bans)") as cursor:
            ban_columns = {row[1] for row in await cursor.fetchall()}
        if "revision" not in ban_columns:
            await db.execute("ALTER TABLE bans ADD COLUMN revision TEXT")
            await db.execute("UPDATE bans SET revision = hex(randomblob(16))")
        async with db.execute("PRAGMA table_info(pending_unbans)") as cursor:
            pending_columns = {row[1] for row in await cursor.fetchall()}
        if "revision" not in pending_columns:
            await db.execute("ALTER TABLE pending_unbans ADD COLUMN revision TEXT")
            async with db.execute("SELECT DISTINCT user_id FROM pending_unbans") as cursor:
                pending_users = await cursor.fetchall()
            await db.executemany("UPDATE pending_unbans SET revision = ? WHERE user_id = ?",
                                 [(uuid4().hex, row[0]) for row in pending_users])
        for table, columns in (("bans", ban_columns), ("pending_unbans", pending_columns)):
            if "activated_at_ms" not in columns:
                # The original evidence timestamp does not date this local revision.
                await db.execute(f"ALTER TABLE {table} ADD COLUMN activated_at_ms INTEGER")
                await db.execute(f"UPDATE {table} SET activated_at_ms = {SQLITE_NOW_MS}")
        if "requested_at_ms" not in pending_columns:
            await db.execute("ALTER TABLE pending_unbans ADD COLUMN requested_at_ms INTEGER")
        await db.commit()

# --- NEW SQLITE FUNCTIONS (Replacing Load/Save Bans) ---

async def db_get_ban(user_id: int | str):
    """
    Fetches a specific ban record from the database.
    Returns a dict or None.
    """
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(f"SELECT {BAN_COLUMNS} FROM bans WHERE user_id = ?", (str(user_id),)) as cursor:
            row = await cursor.fetchone()
            return dict(row) if row else None

async def db_add_ban(
    user_id, username, reason, origin_id, origin_name, mod_id, timestamp, bio=None,
    *, can_commit: Callable[[], bool] | None = None,
) -> bool:
    """
    Approves a new ban revision without replacing existing evidence or provenance.
    """
    async with aiosqlite.connect(DB_FILE) as db:
        if can_commit is not None:
            # Resolve SQLite lock contention before locking the config for commit.
            await db.execute("BEGIN EXCLUSIVE")
        # A new authorized ban supersedes any older unban still being propagated.
        await db.execute("DELETE FROM pending_unbans WHERE user_id = ?", (str(user_id),))
        async with config_lock if can_commit is not None else nullcontext():
            await db.execute(APPROVE_BAN, (str(user_id), username, reason, origin_id, origin_name, mod_id, timestamp, bio))
            if can_commit is not None and not can_commit():
                return False
            await db.commit()
        return True

async def db_remove_ban(user_id: int | str) -> bool:
    """Delete the master record inside the caller's moderation action."""
    async with aiosqlite.connect(DB_FILE) as db:
        cursor = await db.execute("DELETE FROM bans WHERE user_id = ?", (str(user_id),))
        await db.commit()
        return cursor.rowcount > 0


@dataclass(frozen=True)
class UnbanTarget:
    username: str
    revision: str
    activated_at_ms: int


async def db_unban_target(user_id: int) -> UnbanTarget | None:
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("""
            SELECT username, revision, activated_at_ms FROM bans WHERE user_id = ?1
            UNION ALL SELECT username, revision, activated_at_ms FROM pending_unbans WHERE user_id = ?1
            LIMIT 1
        """, (str(user_id),)) as cursor:
            row = await cursor.fetchone()
        return None if row is None else UnbanTarget(row[0] or f"ID: {user_id}", row[1], row[2])


async def db_acknowledge_native_ban(user_id: int, event_ms: int, *, can_commit: Callable[[], bool]) -> bool:
    """Handle a ban audit when the user has an active ban or a later pending unban."""
    key = str(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("BEGIN IMMEDIATE")
        async with db.execute("SELECT activated_at_ms FROM bans WHERE user_id = ?", (key,)) as cursor:
            active = await cursor.fetchone()
        if active is None:
            async with db.execute("SELECT requested_at_ms FROM pending_unbans WHERE user_id = ? LIMIT 1",
                                  (key,)) as cursor:
                pending = await cursor.fetchone()
            return pending is not None and (pending[0] is None or event_ms <= pending[0])
        if active[0] < event_ms:
            await db.execute("UPDATE bans SET revision = hex(randomblob(16)), activated_at_ms = ? WHERE user_id = ?",
                             (event_ms, key))
            if can_commit():
                await db.commit()
        return True


class UnbanDenied(PermissionError):
    pass


@dataclass(frozen=True)
class UnbanAttempt:
    guild_ids: list[int]
    started: bool
    requested_at_ms: int | None


async def db_begin_federated_unban(
    user_id: int, guild_ids: list[int], *, expected_revision: str | None = None,
    audit_ms: int | None = None, permission_error: Callable[[], str | None] | None = None,
) -> UnbanAttempt | None:
    """Move an active ban to its pending destinations, or resume a previous unban."""
    key = str(user_id)
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("BEGIN IMMEDIATE")
        async with db.execute("""
            SELECT guild_id, revision, activated_at_ms, requested_at_ms
            FROM pending_unbans WHERE user_id = ? ORDER BY rowid
        """, (key,)) as cursor:
            pending = await cursor.fetchall()
        if pending:
            if expected_revision is not None and pending[0][1] != expected_revision:
                return None
            _, _, activated_at, requested_at = pending[0]
            if audit_ms is not None and (audit_ms <= activated_at or requested_at is None or audit_ms < requested_at):
                return None
            if permission_error is not None and (reason := permission_error()) is not None:
                raise UnbanDenied(reason)
            return UnbanAttempt([int(row[0]) for row in pending], False, requested_at)
        async with db.execute("SELECT username, revision, activated_at_ms FROM bans WHERE user_id = ?", (key,)) as cursor:
            record = await cursor.fetchone()
        if record is None or (expected_revision is not None and record[1] != expected_revision):
            return None
        if audit_ms is not None and audit_ms <= record[2]:
            return None
        requested_at = audit_ms if audit_ms is not None else time_ns() // 1_000_000
        await db.execute("DELETE FROM bans WHERE user_id = ?", (key,))
        await db.executemany(
            """INSERT INTO pending_unbans (user_id, guild_id, username, revision, activated_at_ms, requested_at_ms)
               VALUES (?, ?, ?, ?, ?, ?)""",
            [(key, str(guild_id), *record, requested_at) for guild_id in guild_ids],
        )
        if permission_error is not None and (reason := permission_error()) is not None:
            raise UnbanDenied(reason)
        await db.commit()
        return UnbanAttempt(guild_ids, True, requested_at)


async def db_pending_unban_guild_ids(user_id: int) -> set[int]:
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT guild_id FROM pending_unbans WHERE user_id = ?", (str(user_id),)) as cursor:
            return {int(row[0]) for row in await cursor.fetchall()}


async def db_resolve_pending_unban(user_id: int, guild_id: int, *, newer_ban_ms: int | None = None) -> None:
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
            DELETE FROM pending_unbans WHERE user_id = ? AND guild_id = ?
            AND (?3 IS NULL OR requested_at_ms < ?3)
        """, (str(user_id), str(guild_id), newer_ban_ms))
        await db.commit()


async def db_get_ban_count():
    """Returns the total number of banned users."""
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT COUNT(*) FROM bans") as cursor:
            return (await cursor.fetchone())[0]


def parse_user_id(value: str) -> int | None:
    if len(value) > 20 or not value.isascii() or not value.isdecimal():
        return None
    user_id = int(value)
    return user_id if 0 < user_id < 2**64 else None

async def db_bulk_import_bans(ban_list: list[tuple]):
    """
    Optimized for GitHub Sync.
    Accepts a list of tuples: (user_id, username, reason, origin_id, origin_name, mod_id, timestamp, bio)
    Uses INSERT OR IGNORE to skip existing bans efficiently.
    Returns the number of rows actually inserted.
    """
    if not ban_list:
        return 0

    async with aiosqlite.connect(DB_FILE) as db:
        cursor = await db.executemany(INSERT_BAN, ban_list)
        await db.commit()
        return cursor.rowcount


def get_whitelisted_user_ids(config: Optional[dict] = None) -> set[int]:
    if config is None:
        config = load_federation_config()
    return set(config.get("whitelisted_user_ids", ()))


def is_user_whitelisted(user_id: int | str, config: Optional[dict] = None) -> bool:
    try:
        normalized_id = int(user_id)
    except (TypeError, ValueError):
        return False
    return normalized_id in get_whitelisted_user_ids(config)

# --- CONFIG & KEYWORDS ---

def _cache_federation_config(config: dict, revision: str | None, source: str) -> dict:
    global _config_cache, _config_cache_mtime, _config_cache_source
    _config_cache = config
    _config_cache_mtime = revision
    _config_cache_source = source
    return config


def _legacy_federation_config(document: dict) -> dict:
    config = document.copy()
    # The per-server map is built from validated server YAML.
    config.pop("flood_detection_per_guild", None)
    if isinstance(flood := config.get("flood_detection"), dict):
        flood = flood.copy()
        if "enabled" in flood:
            flood["enabled"] = FloodDetectionModel.model_validate(
                {"enabled": flood["enabled"]}, context={"source": LEGACY_CONFIG_FILE},
            ).enabled
        for key in FLOOD_NUMBER_FIELDS:
            if key in flood and not _valid_flood_number(key, flood[key]):
                del flood[key]
                logger.warning("Ignoring invalid flood detection %s in %s", key, LEGACY_CONFIG_FILE)
        config["flood_detection"] = flood
    elif "flood_detection" in config:
        del config["flood_detection"]
        logger.warning("Ignoring invalid flood detection section in %s", LEGACY_CONFIG_FILE)
    return config


def _yaml_federation_config(
    global_model: GlobalConfigModel, server_files: ServerConfigFiles, rejected_ids: set[int | None],
) -> dict:
    server_models = [model for _, model in server_files.values()]
    validated_ids = dict.fromkeys(server.guild_id for server in server_models)
    configured_ids = global_model.federated_guild_ids or validated_ids
    if None in rejected_ids:
        # A rejected file with no guild ID could belong to any configured guild.
        configured_ids = []
    defaults = global_model.defaults
    flood_defaults = defaults.flood_detection.model_dump()
    config = {
        **global_model.model_dump(exclude={"defaults", "global_keywords"}),
        "federated_guild_ids": [
            guild_id for guild_id in configured_ids
            if not rejected_ids or (guild_id in validated_ids and guild_id not in rejected_ids)
        ],
        "timeout_duration_minutes_default": defaults.timeout_duration_minutes,
        "delete_messages_on_ban_days_default": defaults.delete_messages_on_ban_days,
        "flood_detection": flood_defaults,
        "flood_detection_per_guild": {},
        "llm_settings": {"defaults": defaults.llm_settings.model_dump(), "per_guild_settings": {}},
        "timeout_duration_minutes_per_guild": {},
        "delete_messages_on_ban_days_per_guild": {},
        "moderator_roles_per_guild": {},
        "whitelisted_roles_per_guild": {},
        "action_alert_channels": {},
        "federation_notice_channels": {},
    }

    for server in server_models:
        guild_id_str = str(server.guild_id)
        if server.flood_detection is not None:
            overrides = server.flood_detection.model_dump(exclude_unset=True)
            if overrides:
                config["flood_detection_per_guild"][guild_id_str] = {**flood_defaults, **overrides}
        if server.timeouts.minutes is not None:
            config["timeout_duration_minutes_per_guild"][guild_id_str] = server.timeouts.minutes
        if server.timeouts.delete_messages_days is not None:
            config["delete_messages_on_ban_days_per_guild"][guild_id_str] = server.timeouts.delete_messages_days

        moderator_roles = list(server.roles.moderator)
        if moderator_roles:
            config["moderator_roles_per_guild"][guild_id_str] = moderator_roles

        screening_exempt_roles = list(dict.fromkeys([*moderator_roles, *server.roles.whitelisted]))
        if screening_exempt_roles:
            config["whitelisted_roles_per_guild"][guild_id_str] = screening_exempt_roles

        if server.channels.action_alert is not None:
            config["action_alert_channels"][guild_id_str] = server.channels.action_alert
        if server.channels.federation_notice is not None:
            config["federation_notice_channels"][guild_id_str] = server.channels.federation_notice

        if server.llm_settings:
            config["llm_settings"]["per_guild_settings"][guild_id_str] = server.llm_settings.model_dump()

    return config


def _load_federation_snapshot(snapshot: _YamlSnapshot | None) -> tuple[dict | None, str | None]:
    if snapshot is not None:
        if _config_cache_mtime == snapshot.revision:
            return _config_cache, None
        if (servers := snapshot.reloadable_servers) is None:
            return None, None
        config = _yaml_federation_config(snapshot.model, *servers)
        return _cache_federation_config(config, snapshot.revision, "yaml"), None

    legacy, revision = _load_legacy_json(LEGACY_CONFIG_FILE, validate=_normalize_legacy_federation)
    if legacy is not None:
        if _config_cache_source == "legacy" and _config_cache_mtime == revision:
            return _config_cache, revision
        logger.warning("Loaded legacy config JSON. Migrate to YAML for full functionality.")
        config = _legacy_federation_config(legacy)
        return _cache_federation_config(config, revision, "legacy"), revision
    logger.error("Global config YAML not found or invalid, and no legacy JSON available.")
    return None, revision


def load_federation_config(*, refresh: bool = False) -> dict:
    if _config_cache is not None and not refresh:
        return _config_cache
    ensure_runtime_dirs()
    snapshot, can_refresh = _read_yaml_snapshot()
    if not can_refresh:
        return {} if _config_cache is None else _config_cache
    config, _ = _load_federation_snapshot(snapshot)
    return {} if config is None else config


async def set_whitelisted_user(
    user_id: int | str, *, enabled: bool, permission_error: Callable[[dict], str | None] | None = None,
) -> bool:
    normalized_id = int(user_id)
    async with config_lock:
        ensure_runtime_dirs()
        global_contents = _read_global_contents()
        global_yaml = _load_global_yaml(global_contents, strict=True)
        legacy = None
        legacy_revisions = ()
        if global_yaml is None:
            legacy, revision = _load_legacy_json(LEGACY_CONFIG_FILE, validate=_normalize_legacy_federation, strict=True)
            legacy_revisions = ((LEGACY_CONFIG_FILE, revision),)
        server_contents = None
        if legacy is not None:
            document = legacy
            config = _legacy_federation_config(document)
        else:
            if global_yaml is None:
                if _config_cache is not None:
                    raise InvalidConfig("The active global config is missing.")
                if not enabled:
                    return False
                global_yaml = CommentedMap(), GlobalConfigModel()
            document, model = global_yaml
            server_contents = _read_server_contents()
            server_files, rejected_ids = _load_server_configs(contents=server_contents)
            config = _yaml_federation_config(model, server_files, rejected_ids)

        if permission_error is not None and (reason := permission_error(config)) is not None:
            raise InvalidConfig(reason)

        def check_revision():
            if _config_changed(global_contents, server_contents=server_contents, legacy_revisions=legacy_revisions):
                raise InvalidConfig("The whitelist config changed. Run the command again.")

        whitelist = get_whitelisted_user_ids(config)
        changed = (normalized_id in whitelist) != enabled
        if changed:
            if enabled:
                whitelist.add(normalized_id)
            else:
                whitelist.remove(normalized_id)
            document["whitelisted_user_ids"] = config["whitelisted_user_ids"] = sorted(whitelist)
        else:
            check_revision()

        if legacy is None:
            keywords = _yaml_keywords(model, server_files)
            if changed:
                _write_yaml(GLOBAL_CONFIG_FILE, document, before_replace=check_revision)
            # Recompute the revision after a scoped write on the next refresh.
            _cache_federation_config(config, None, "yaml")
            _cache_keywords(keywords, None, "yaml")
        else:
            if changed:
                _atomic_write(LEGACY_CONFIG_FILE, lambda stream: json.dump(document, stream, indent=4),
                              before_replace=check_revision)
            _cache_federation_config(config, None if changed else revision, "legacy")
            _load_keyword_snapshot(None)
        return changed


def load_scam_servers() -> list[int]:
    if not os.path.exists(SCAM_SERVERS_FILE):
        logger.warning(f"{SCAM_SERVERS_FILE} not found.")
        return []
    with open(SCAM_SERVERS_FILE, 'r') as f:
        try:
            return json.load(f)
        except json.JSONDecodeError:
            return []

def _read_sync_status():
    try:
        with open(SYNC_STATUS_FILE, encoding="utf-8") as stream:
            return json.load(stream)
    except FileNotFoundError:
        return {"synced_guild_ids": []}


async def load_sync_status():
    async with sync_status_lock:
        return _read_sync_status()

def _read_fed_stats():
    if os.path.exists(FED_STATS_FILE):
        with open(FED_STATS_FILE, encoding="utf-8") as stream:
            try:
                return json.load(stream)
            except json.JSONDecodeError:
                pass
    return {}


async def load_fed_stats():
    async with stats_lock:
        return _read_fed_stats()


async def update_fed_stats(origin_id: int, received_ids, *, unban: bool = False, count_action: bool = True):
    """Commit one action against the latest counters, after network propagation."""
    async with stats_lock:
        stats = _read_fed_stats()
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        if count_action:
            origin = stats.setdefault(str(origin_id), {})
            key = "unbans_initiated_lifetime" if unban else "bans_initiated_lifetime"
            origin[key] = origin.get(key, 0) + 1
            monthly = origin.setdefault("monthly_unbanned" if unban else "monthly_initiated", {})
            monthly[month] = monthly.get(month, 0) + 1
            global_stats = stats.setdefault("global", {})
            global_stats["total_federated_actions_lifetime"] = global_stats.get("total_federated_actions_lifetime", 0) + 1
        for guild_id in received_ids:
            received = stats.setdefault(str(guild_id), {})
            received["bans_received_lifetime"] = max(0, received.get("bans_received_lifetime", 0) + (-1 if unban else 1))
            if not unban:
                monthly = received.setdefault("monthly_received", {})
                monthly[month] = monthly.get(month, 0) + 1
        _atomic_write(FED_STATS_FILE, lambda stream: json.dump(stats, stream, indent=4))


def _cache_keywords(keywords: dict, revision: str | None, source: str) -> dict:
    global _keywords_cache, _keywords_cache_mtime, _keywords_cache_source
    _keywords_cache = keywords
    _keywords_cache_mtime = revision
    _keywords_cache_source = source
    return keywords


def _yaml_keywords(global_model: GlobalConfigModel, server_files: ServerConfigFiles) -> dict:
    return {
        "server_name_to_id": global_model.server_name_to_id,
        "global_keywords": global_model.global_keywords.model_dump(),
        "per_server_keywords": {str(server.guild_id): server.keywords.model_dump() for _, server in server_files.values()},
    }


def _load_keyword_snapshot(snapshot: _YamlSnapshot | None) -> dict | None:
    if snapshot is not None:
        if _keywords_cache_mtime == snapshot.revision:
            return _keywords_cache
        if (servers := snapshot.reloadable_servers) is None:
            return None
        server_files, _ = servers
        return _cache_keywords(_yaml_keywords(snapshot.model, server_files), snapshot.revision, "yaml")

    legacy, revision = _load_legacy_json(LEGACY_KEYWORDS_FILE, validate=LegacyKeywordsModel.model_validate)
    if legacy is not None:
        logger.warning("Loaded legacy keywords JSON. Migrate to YAML for full functionality.")
        return _cache_keywords(legacy, revision, "legacy")
    if _config_cache_source == "legacy" and _keywords_cache_source != "legacy":
        _cache_keywords({}, None, "legacy")
    logger.error("Global keywords YAML not found or invalid, and no legacy JSON available.")
    return None


async def load_keywords(*, refresh: bool = False) -> dict | None:
    async with config_lock:
        if _keywords_cache is not None and not refresh:
            return _keywords_cache
        ensure_runtime_dirs()
        snapshot, can_refresh = _read_yaml_snapshot()
        return _load_keyword_snapshot(snapshot) if can_refresh else _keywords_cache


@dataclass(frozen=True)
class KeywordRevision:
    rules: tuple[str | None, str | None]
    legacy_config: str | None


async def reload_config() -> tuple[dict | None, dict | None, KeywordRevision]:
    """Refresh federation and keyword views from one YAML capture."""
    async with config_lock:
        ensure_runtime_dirs()
        snapshot, can_refresh = _read_yaml_snapshot()
        if not can_refresh:
            return None, None, KeywordRevision((_keywords_cache_mtime, _keywords_cache_source), None)
        config, legacy_revision = _load_federation_snapshot(snapshot)
        keywords = _load_keyword_snapshot(snapshot)
        return config, keywords, KeywordRevision((_keywords_cache_mtime, _keywords_cache_source), legacy_revision)


async def save_keywords(
    ruleset: dict, *, guild_id: int | str | None = None,
    expected_revision: KeywordRevision | None = None,
):
    """Save one local ruleset, or global rules only; leave other configuration intact."""
    guild_key = str(int(guild_id)) if guild_id is not None else None
    async with config_lock:
        ensure_runtime_dirs()
        global_contents = _read_global_contents()
        snapshot = _load_yaml_snapshot(global_contents)
        legacy = None
        legacy_revisions = ()
        if snapshot is None:
            legacy, revision = _load_legacy_json(LEGACY_KEYWORDS_FILE, validate=LegacyKeywordsModel.model_validate, strict=True)
            if legacy is None:
                raise InvalidConfig("No usable keywords config is available.")
            rules_revision = (revision, "legacy")
            legacy_revisions = ((LEGACY_KEYWORDS_FILE, revision),)
            if expected_revision is not None:
                legacy_revisions += ((LEGACY_CONFIG_FILE, expected_revision.legacy_config),)
        else:
            rules_revision = (snapshot.revision, "yaml")
        if expected_revision is not None and rules_revision != expected_revision.rules:
            raise InvalidConfig("The keywords config changed. Run the command again.")

        def check_revision():
            if _config_changed(
                global_contents, server_contents=snapshot.server_contents if snapshot is not None else None,
                legacy_revisions=legacy_revisions,
            ):
                raise InvalidConfig("The keywords config changed. Run the command again.")

        if legacy is not None:
            if guild_key is None:
                legacy["global_keywords"] = deepcopy(ruleset)
            else:
                legacy.setdefault("per_server_keywords", {})[guild_key] = deepcopy(ruleset)
            contents = json.dumps(legacy, indent=4)
            _atomic_write(LEGACY_KEYWORDS_FILE, lambda stream: stream.write(contents), before_replace=check_revision)
            _cache_keywords(legacy, hashlib.sha256(contents.encode("utf-8")).hexdigest(), "legacy")
            return

        document = snapshot.document
        server_files, _ = _load_server_configs(contents=snapshot.server_contents)
        keywords = _yaml_keywords(snapshot.model, server_files)
        if guild_key is None:
            document["global_keywords"] = ruleset
            keywords["global_keywords"] = GlobalKeywordsModel.model_validate(ruleset).model_dump()
            _write_yaml(GLOBAL_CONFIG_FILE, document, before_replace=check_revision)
        else:
            # The last file for a guild supplies its active keywords.
            for path, (document, server) in reversed(server_files.items()):
                if server.guild_id == int(guild_key):
                    break
            else:
                path = os.path.join(SERVERS_CONFIG_DIR, f"{guild_key}.yaml")
                if path in server_files:
                    raise InvalidConfig(f"The server config {guild_key}.yaml belongs to a different guild.")
                document = CommentedMap(guild_id=int(guild_key))
            document["keywords"] = ruleset
            keywords["per_server_keywords"][guild_key] = KeywordRulesetModel.model_validate(ruleset).model_dump()
            _write_yaml(path, document, before_replace=check_revision)
        _cache_keywords(keywords, None, "yaml")


def get_cache_state() -> dict:
    snapshot, _ = _read_yaml_snapshot()
    yaml_revision = snapshot.revision if snapshot is not None else None
    return {
        "config": {
            "mtime": _config_cache_mtime,
            "source": _config_cache_source,
            "yaml_mtime": yaml_revision,
            "legacy_mtime": _legacy_mtime(LEGACY_CONFIG_FILE),
        },
        "keywords": {
            "mtime": _keywords_cache_mtime,
            "source": _keywords_cache_source,
            "yaml_mtime": yaml_revision,
            "legacy_mtime": _legacy_mtime(LEGACY_KEYWORDS_FILE),
        }
    }


def get_cache_revisions():
    return (_config_cache_mtime, _config_cache_source), (_keywords_cache_mtime, _keywords_cache_source)


def load_system_prompt() -> str:
    if not os.path.exists(SYSTEM_PROMPT_FILE):
        logger.error(f"CRITICAL: {SYSTEM_PROMPT_FILE} not found.")
        return "Classify the user's message as MALICIOUS, SUSPICIOUS, or SAFE."
    with open(SYSTEM_PROMPT_FILE, 'r', encoding='utf-8') as f:
        return f.read()

async def db_search_bans(query: str, *, limit: int = 5, offset: int = 0):
    """Fetch a bounded, deterministic page and its current total match count."""
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        await db.execute("BEGIN")  # Keep count and page in one short read snapshot.
        user_id = parse_user_id(query)
        condition, value = ("user_id = ?", str(user_id)) if user_id else ("username LIKE ?", f"%{query}%")
        async with db.execute(f"SELECT COUNT(*) FROM bans WHERE {condition}", (value,)) as cursor:
            total = (await cursor.fetchone())[0]
        offset = min(offset, max(0, (total - 1) // limit) * limit)
        async with db.execute(
            f"SELECT user_id, username, origin_guild_name, reason FROM bans WHERE {condition} "
            "ORDER BY user_id LIMIT ? OFFSET ?", (value, limit, offset)
        ) as cursor:
            rows = await cursor.fetchall()
        return [(row["user_id"], dict(row)) for row in rows], total

async def db_get_all_bans():
    """Fetches ALL bans. Use carefully for Onboarding. Returns dict {id: data}."""
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(f"SELECT {BAN_COLUMNS} FROM bans") as cursor:
            rows = await cursor.fetchall()
            return {row['user_id']: dict(row) for row in rows}


async def record_onboarding_unban(guild_id: int, user_id: int) -> None:
    """Exclude the user from historical onboarding inside the caller's moderation action."""
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("INSERT OR IGNORE INTO onboarding_exclusions VALUES (?, ?)",
                         (str(guild_id), str(user_id)))
        await db.commit()


async def get_onboarding_counts(guild_id: int) -> dict[str, int]:
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT status, COUNT(*) FROM onboarding_items WHERE guild_id = ? GROUP BY status",
                              (str(guild_id),)) as cursor:
            return dict(await cursor.fetchall())


async def mark_onboarding_complete(guild_id: int) -> None:
    async with sync_status_lock:
        status = _read_sync_status()
        if guild_id not in status["synced_guild_ids"]:
            status["synced_guild_ids"].append(guild_id)
            _atomic_write(SYNC_STATUS_FILE, lambda stream: json.dump(status, stream, indent=4))


async def get_onboarding_review_ids(guild_id: int) -> list[str]:
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT user_id FROM onboarding_items WHERE guild_id = ? AND status = 'review' LIMIT 10",
                              (str(guild_id),)) as cursor:
            return [row[0] for row in await cursor.fetchall()]
