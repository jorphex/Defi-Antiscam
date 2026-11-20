# /antiscam/data_manager.py

import os
import json
import logging
import hashlib
import asyncio
import tempfile
from datetime import datetime, timezone
from weakref import WeakValueDictionary
import aiosqlite
from typing import Optional

from ruamel.yaml import YAML
from ruamel.yaml.comments import CommentedMap
from pydantic import BaseModel, ValidationError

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
    keywords_lock,
    config_lock,
    sync_status_lock,
)

logger = logging.getLogger()
DB_FILE = os.path.join(DATA_DIR, "antiscam.db")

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
_config_cache_mtime: Optional[str | float] = None
_keywords_cache_mtime: Optional[str | float] = None
_config_cache_source: Optional[str] = None
_keywords_cache_source: Optional[str] = None

# --- YAML + VALIDATION MODELS ---
class LlmSettingsModel(BaseModel):
    automation_mode: str = "off"
    automation_delay_seconds: int = 180
    assign_role_on_safe: bool = False
    safe_role_id: Optional[int] = None

class FloodDetectionModel(BaseModel):
    enabled: bool = False
    time_window_seconds: int = 5
    message_threshold: int = 5
    channel_threshold: int = 2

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

class GlobalKeywordsModel(BaseModel):
    username_keywords: UsernameKeywordsModel = UsernameKeywordsModel()
    bio_and_message_keywords: BioMessageKeywordsModel = BioMessageKeywordsModel()
    suspicious_identity_tags: list[str] = []

class DefaultsModel(BaseModel):
    timeout_duration_minutes: int = 10
    delete_messages_on_ban_days: int = 0
    llm_settings: LlmSettingsModel = LlmSettingsModel()
    flood_detection: FloodDetectionModel = FloodDetectionModel()

class GlobalConfigModel(BaseModel):
    server_name_to_id: dict[str, str] = {}
    federated_guild_ids: list[int] = []
    bot_owner_id: Optional[int] = None
    log_channel_id: Optional[int] = None
    manual_ban_default_reason: str = "Scam link"
    whitelisted_user_ids: list[int] = []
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

class ServerConfigModel(BaseModel):
    guild_id: int
    name: Optional[str] = None
    channels: ChannelsModel = ChannelsModel()
    roles: RolesModel = RolesModel()
    timeouts: TimeoutsModel = TimeoutsModel()
    llm_settings: Optional[LlmSettingsModel] = None
    flood_detection: Optional[FloodDetectionModel] = None
    keywords: KeywordRulesetModel = KeywordRulesetModel()

# --- YAML HELPERS ---

def _read_yaml(path: str) -> Optional[CommentedMap]:
    if not os.path.exists(path):
        return None
    with open(path, 'r', encoding='utf-8') as f:
        data = _yaml.load(f)
    if data is None:
        return CommentedMap()
    return data


def _atomic_write(path, writer) -> None:
    """Replace a complete file only after serialization succeeds."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".antiscam-", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            if os.path.exists(path):
                os.fchmod(stream.fileno(), os.stat(path).st_mode & 0o777)
            writer(stream)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _write_yaml(path: str, data: CommentedMap) -> None:
    _atomic_write(path, lambda stream: _yaml.dump(data, stream))


def ensure_runtime_dirs() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(SERVERS_CONFIG_DIR, exist_ok=True)


def _compute_yaml_mtime() -> Optional[str]:
    paths = []
    if os.path.exists(GLOBAL_CONFIG_FILE):
        paths.append(GLOBAL_CONFIG_FILE)
    if os.path.isdir(SERVERS_CONFIG_DIR):
        for filename in os.listdir(SERVERS_CONFIG_DIR):
            if filename.endswith(".yaml"):
                paths.append(os.path.join(SERVERS_CONFIG_DIR, filename))
    if not paths:
        return None
    try:
        # Include every file and its name, so edits/deletions cannot hide behind a newer file.
        signatures = [(path, os.stat(path).st_mtime_ns, os.stat(path).st_size) for path in sorted(paths)]
        return hashlib.sha256(repr(signatures).encode()).hexdigest()[:16]
    except OSError:
        return None


def _legacy_mtime(path: str) -> Optional[float]:
    try:
        return os.path.getmtime(path) if os.path.exists(path) else None
    except OSError:
        return None


def _model_validate(model_cls, data):
    try:
        if hasattr(model_cls, "model_validate"):
            return model_cls.model_validate(data)
        return model_cls.parse_obj(data)
    except ValidationError as e:
        logger.error(f"Validation error in {model_cls.__name__}: {e}")
        return None


def _load_global_yaml() -> Optional[GlobalConfigModel]:
    raw = _read_yaml(GLOBAL_CONFIG_FILE)
    if raw is None:
        return None
    return _model_validate(GlobalConfigModel, raw)


def _load_server_yaml(path: str) -> Optional[ServerConfigModel]:
    raw = _read_yaml(path)
    if raw is None:
        return None
    return _model_validate(ServerConfigModel, raw)


def _load_server_configs() -> list[ServerConfigModel]:
    if not os.path.isdir(SERVERS_CONFIG_DIR):
        return []
    server_models: list[ServerConfigModel] = []
    for filename in os.listdir(SERVERS_CONFIG_DIR):
        if not filename.endswith('.yaml'):
            continue
        path = os.path.join(SERVERS_CONFIG_DIR, filename)
        model = _load_server_yaml(path)
        if model:
            server_models.append(model)
    return server_models


def _load_legacy_json(path: str) -> Optional[dict]:
    if not os.path.exists(path):
        return None
    with open(path, 'r', encoding='utf-8') as f:
        try:
            return json.load(f)
        except json.JSONDecodeError:
            logger.error(f"Could not decode legacy JSON at {path}.")
            return None


def _keyword_ruleset_to_dict(ruleset: KeywordRulesetModel) -> dict:
    data = _model_dump(ruleset)
    # Ensure optional keys exist
    data.setdefault("username_keywords", {"substring": [], "smart": []})
    data.setdefault("bio_and_message_keywords", {"simple_keywords": [], "regex_patterns": [], "whitelisted_domains_regex": []})
    data["username_keywords"].setdefault("substring", [])
    data["username_keywords"].setdefault("smart", [])
    data["bio_and_message_keywords"].setdefault("simple_keywords", [])
    data["bio_and_message_keywords"].setdefault("regex_patterns", [])
    data["bio_and_message_keywords"].setdefault("whitelisted_domains_regex", [])
    return data


def _global_keywords_to_dict(global_keywords: GlobalKeywordsModel) -> dict:
    data = _model_dump(global_keywords)
    data.setdefault("username_keywords", {"substring": [], "smart": []})
    data.setdefault("bio_and_message_keywords", {"simple_keywords": [], "regex_patterns": [], "whitelisted_domains_regex": []})
    data["username_keywords"].setdefault("substring", [])
    data["username_keywords"].setdefault("smart", [])
    data["bio_and_message_keywords"].setdefault("simple_keywords", [])
    data["bio_and_message_keywords"].setdefault("regex_patterns", [])
    data["bio_and_message_keywords"].setdefault("whitelisted_domains_regex", [])
    data.setdefault("suspicious_identity_tags", [])
    return data


def _model_dump(model) -> dict:
    if hasattr(model, "model_dump"):
        return model.model_dump()
    return model.dict()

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
                bio_at_import TEXT
            )
        """)
        await db.executescript("""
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
        await db.commit()

# --- NEW SQLITE FUNCTIONS (Replacing Load/Save Bans) ---

async def db_get_ban(user_id: int | str):
    """
    Fetches a specific ban record from the database.
    Returns a dict or None.
    """
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM bans WHERE user_id = ?", (str(user_id),)) as cursor:
            row = await cursor.fetchone()
            if row:
                return dict(row)
            return None

async def db_add_ban(user_id, username, reason, origin_id, origin_name, mod_id, timestamp, bio=None):
    """
    Adds a ban record without replacing existing evidence or provenance.
    """
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
            INSERT OR IGNORE INTO bans
            (user_id, username, reason, origin_guild_id, origin_guild_name, moderator_id, timestamp, bio_at_import)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (str(user_id), username, reason, origin_id, origin_name, mod_id, timestamp, bio))
        await db.commit()

async def db_remove_ban(user_id: int | str):
    """Removes a ban record from the database."""
    async with ban_action_lock(user_id):
        async with aiosqlite.connect(DB_FILE) as db:
            await db.execute("DELETE FROM bans WHERE user_id = ?", (str(user_id),))
            await db.commit()

async def db_get_ban_count():
    """Returns the total number of banned users."""
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT COUNT(*) FROM bans") as cursor:
            result = await cursor.fetchone()
            return result[0] if result else 0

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
        cursor = await db.executemany("""
            INSERT OR IGNORE INTO bans
            (user_id, username, reason, origin_guild_id, origin_guild_name, moderator_id, timestamp, bio_at_import)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, ban_list)
        await db.commit()
        return cursor.rowcount


def get_whitelisted_user_ids(config: Optional[dict] = None) -> set[int]:
    if config is None:
        config = load_federation_config()
    raw_ids = config.get("whitelisted_user_ids", []) if config else []
    return {int(user_id) for user_id in raw_ids}


def is_user_whitelisted(user_id: int | str, config: Optional[dict] = None) -> bool:
    try:
        normalized_id = int(user_id)
    except (TypeError, ValueError):
        return False
    return normalized_id in get_whitelisted_user_ids(config)

# --- CONFIG & KEYWORDS ---

def load_federation_config(*, refresh: bool = False):
    global _config_cache, _config_cache_mtime
    if _config_cache is not None and not refresh:
        return _config_cache
    ensure_runtime_dirs()
    yaml_mtime = _compute_yaml_mtime()
    if _config_cache is not None and yaml_mtime is not None and _config_cache_mtime == yaml_mtime:
        return _config_cache

    global_model = _load_global_yaml()
    server_models = _load_server_configs()

    if global_model is None:
        legacy = _load_legacy_json(LEGACY_CONFIG_FILE)
        if legacy is not None:
            logger.warning("Loaded legacy config JSON. Migrate to YAML for full functionality.")
            _config_cache = legacy
            _config_cache_mtime = _legacy_mtime(LEGACY_CONFIG_FILE)
            global _config_cache_source
            _config_cache_source = "legacy"
            return legacy
        logger.error("Global config YAML not found or invalid, and no legacy JSON available.")
        return {}

    config = {}
    config["server_name_to_id"] = global_model.server_name_to_id or {}

    federated_ids = list(global_model.federated_guild_ids or [])
    if not federated_ids and server_models:
        federated_ids = [server.guild_id for server in server_models]
    config["federated_guild_ids"] = federated_ids

    defaults = global_model.defaults

    config["bot_owner_id"] = global_model.bot_owner_id
    config["log_channel_id"] = global_model.log_channel_id
    config["manual_ban_default_reason"] = global_model.manual_ban_default_reason
    config["whitelisted_user_ids"] = list(global_model.whitelisted_user_ids or [])

    config["timeout_duration_minutes_default"] = defaults.timeout_duration_minutes
    config["delete_messages_on_ban_days_default"] = defaults.delete_messages_on_ban_days

    config["flood_detection"] = _model_dump(defaults.flood_detection)

    llm_defaults = _model_dump(defaults.llm_settings)
    config["llm_settings"] = {
        "defaults": llm_defaults,
        "per_guild_settings": {}
    }

    config["timeout_duration_minutes_per_guild"] = {}
    config["delete_messages_on_ban_days_per_guild"] = {}
    config["moderator_roles_per_guild"] = {}
    config["whitelisted_roles_per_guild"] = {}
    config["action_alert_channels"] = {}
    config["federation_notice_channels"] = {}

    for server in server_models:
        guild_id_str = str(server.guild_id)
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
            config["llm_settings"]["per_guild_settings"][guild_id_str] = _model_dump(server.llm_settings)

    _config_cache = config
    _config_cache_mtime = yaml_mtime
    _config_cache_source = "yaml"
    return config


async def add_whitelisted_user_id(user_id: int | str) -> bool:
    normalized_id = int(user_id)
    async with config_lock:
        ensure_runtime_dirs()
        global _config_cache, _config_cache_mtime, _config_cache_source
        global_yaml = _read_yaml(GLOBAL_CONFIG_FILE) or CommentedMap()
        whitelist = list(global_yaml.get("whitelisted_user_ids", []))
        if normalized_id in whitelist:
            return False
        whitelist.append(normalized_id)
        whitelist.sort()
        global_yaml["whitelisted_user_ids"] = whitelist
        _write_yaml(GLOBAL_CONFIG_FILE, global_yaml)
        _config_cache = None
        _config_cache_mtime = None
        _config_cache_source = None

    load_federation_config()
    return True


async def remove_whitelisted_user_id(user_id: int | str) -> bool:
    normalized_id = int(user_id)
    async with config_lock:
        ensure_runtime_dirs()
        global _config_cache, _config_cache_mtime, _config_cache_source
        global_yaml = _read_yaml(GLOBAL_CONFIG_FILE) or CommentedMap()
        whitelist = list(global_yaml.get("whitelisted_user_ids", []))
        if normalized_id not in whitelist:
            return False
        whitelist.remove(normalized_id)
        global_yaml["whitelisted_user_ids"] = whitelist
        _write_yaml(GLOBAL_CONFIG_FILE, global_yaml)
        _config_cache = None
        _config_cache_mtime = None
        _config_cache_source = None

    load_federation_config()
    return True


def load_scam_servers() -> list[int]:
    if not os.path.exists(SCAM_SERVERS_FILE):
        logger.warning(f"{SCAM_SERVERS_FILE} not found.")
        return []
    with open(SCAM_SERVERS_FILE, 'r') as f:
        try:
            return json.load(f)
        except json.JSONDecodeError:
            return []

async def load_sync_status():
    async with sync_status_lock:
        if not os.path.exists(SYNC_STATUS_FILE):
            return {"synced_guild_ids": []}
        with open(SYNC_STATUS_FILE, 'r', encoding='utf-8') as f:
            try:
                return json.load(f)
            except json.JSONDecodeError:
                return {"synced_guild_ids": []}

async def save_sync_status(data: dict):
    async with sync_status_lock:
        ensure_runtime_dirs()
        with open(SYNC_STATUS_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=4)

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


async def update_fed_stats(origin_id: int, received_ids, *, unban: bool = False):
    """Commit one action against the latest counters, after network propagation."""
    async with stats_lock:
        stats = _read_fed_stats()
        month = datetime.now(timezone.utc).strftime("%Y-%m")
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


async def load_keywords(*, refresh: bool = False):
    async with keywords_lock:
        global _keywords_cache, _keywords_cache_mtime
        if _keywords_cache is not None and not refresh:
            return _keywords_cache
        ensure_runtime_dirs()
        yaml_mtime = _compute_yaml_mtime()
        if _keywords_cache is not None and yaml_mtime is not None and _keywords_cache_mtime == yaml_mtime:
            return _keywords_cache

        global_model = _load_global_yaml()
        server_models = _load_server_configs()

        if global_model is None:
            legacy = _load_legacy_json(LEGACY_KEYWORDS_FILE)
            if legacy is not None:
                logger.warning("Loaded legacy keywords JSON. Migrate to YAML for full functionality.")
                _keywords_cache = legacy
                _keywords_cache_mtime = _legacy_mtime(LEGACY_KEYWORDS_FILE)
                global _keywords_cache_source
                _keywords_cache_source = "legacy"
                return legacy
            logger.error("Global keywords YAML not found or invalid, and no legacy JSON available.")
            return None

        keywords_data = {
            "server_name_to_id": global_model.server_name_to_id or {},
            "global_keywords": _global_keywords_to_dict(global_model.global_keywords),
            "per_server_keywords": {},
        }

        for server in server_models:
            guild_id_str = str(server.guild_id)
            keywords_data["per_server_keywords"][guild_id_str] = _keyword_ruleset_to_dict(server.keywords)

        _keywords_cache = keywords_data
        _keywords_cache_mtime = yaml_mtime
        _keywords_cache_source = "yaml"
        return keywords_data

async def save_keywords(keywords_data: dict, *, guild_id: int | str | None = None):
    """Save one local ruleset, or global rules only; leave other configuration intact."""
    async with keywords_lock:
        ensure_runtime_dirs()
        global _keywords_cache, _keywords_cache_mtime, _keywords_cache_source
        if not os.path.exists(GLOBAL_CONFIG_FILE) and os.path.exists(LEGACY_KEYWORDS_FILE):
            _atomic_write(LEGACY_KEYWORDS_FILE, lambda stream: json.dump(keywords_data, stream, indent=4))
        elif guild_id is None:
            data = _read_yaml(GLOBAL_CONFIG_FILE) or CommentedMap()
            data["global_keywords"] = keywords_data.get("global_keywords", {})
            GlobalConfigModel.model_validate(data)
            _write_yaml(GLOBAL_CONFIG_FILE, data)
        else:
            guild_id = str(int(guild_id))
            path = os.path.join(SERVERS_CONFIG_DIR, f"{guild_id}.yaml")
            data = _read_yaml(path) or CommentedMap()
            data["guild_id"] = int(guild_id)
            data["keywords"] = keywords_data["per_server_keywords"][guild_id]
            ServerConfigModel.model_validate(data)
            _write_yaml(path, data)
        _keywords_cache = None
        _keywords_cache_mtime = None
        _keywords_cache_source = None
    await load_keywords(refresh=True)


def get_cache_state() -> dict:
    return {
        "config": {
            "mtime": _config_cache_mtime,
            "source": _config_cache_source,
            "yaml_mtime": _compute_yaml_mtime(),
            "legacy_mtime": _legacy_mtime(LEGACY_CONFIG_FILE),
        },
        "keywords": {
            "mtime": _keywords_cache_mtime,
            "source": _keywords_cache_source,
            "yaml_mtime": _compute_yaml_mtime(),
            "legacy_mtime": _legacy_mtime(LEGACY_KEYWORDS_FILE),
        }
    }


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
        condition = "user_id = ?" if query.isdigit() else "username LIKE ?"
        params = (query,) if query.isdigit() else (f"%{query}%",)
        async with db.execute(f"SELECT COUNT(*) FROM bans WHERE {condition}", params) as cursor:
            total = (await cursor.fetchone())[0]
        offset = min(offset, max(0, (total - 1) // limit) * limit)
        async with db.execute(
            f"SELECT user_id, username, origin_guild_name, reason FROM bans WHERE {condition} "
            "ORDER BY user_id LIMIT ? OFFSET ?", (*params, limit, offset)
        ) as cursor:
            rows = await cursor.fetchall()
        return [(row["user_id"], dict(row)) for row in rows], total

async def db_get_all_bans():
    """Fetches ALL bans. Use carefully for Onboarding. Returns dict {id: data}."""
    async with aiosqlite.connect(DB_FILE) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM bans") as cursor:
            rows = await cursor.fetchall()
            return {row['user_id']: dict(row) for row in rows}


async def record_onboarding_unban(guild_id: int, user_id: int) -> None:
    """Protect local unbans from historical onboarding only, not future federation."""
    async with ban_action_lock(user_id):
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
        if os.path.exists(SYNC_STATUS_FILE):
            with open(SYNC_STATUS_FILE, encoding="utf-8") as file:
                status = json.load(file)
        else:
            status = {"synced_guild_ids": []}
        if guild_id not in status["synced_guild_ids"]:
            status["synced_guild_ids"].append(guild_id)
        temporary = SYNC_STATUS_FILE + ".tmp"
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump(status, file, indent=4)
        os.replace(temporary, SYNC_STATUS_FILE)


async def get_onboarding_review_ids(guild_id: int) -> list[str]:
    async with aiosqlite.connect(DB_FILE) as db:
        async with db.execute("SELECT user_id FROM onboarding_items WHERE guild_id = ? AND status = 'review' LIMIT 10",
                              (str(guild_id),)) as cursor:
            return [row[0] for row in await cursor.fetchall()]
