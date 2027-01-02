"""
Settings and tokens in a plain JSON file in the app-data folder (config.json). Not encrypted — simple
to read and edit by hand. The same get/put/delete API as before, so the rest of the program is unchanged.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import secrets
import threading
import time
from pathlib import Path

from maxtg.paths import data_dir

logger = logging.getLogger(__name__)

SERVICE = "tg_desktop_bridge"
CONFIG_FILE = data_dir() / "config.json"
_lock = threading.RLock()

DOLPHIN_TOKEN = "dolphin_token"
TG_BOT_TOKEN = "tg_bot_token"
TG_OWNER_ID = "tg_owner_id"
INCLUDE_GROUPS = "include_groups"
SELECTED_PROFILES = "selected_profiles"  # list of Dolphin profile ids to mirror (absent/empty = all)
SEEN_DOLPHIN_PROFILES = "seen_dolphin_profiles"  # baseline Dolphin profile ids already seen by the app
STEALTH_BOT_PROFILES = "stealth_bot_profiles"  # БОТ profiles opened stealthily by Poster (hidden from employee WebApp/bot)
ADMIN_DOLPHIN_TOKEN = "poster_admin_dolphin_token"  # Team Admin Dolphin API token stored ONLY in Central Bot
TG_API_ID = "tg_api_id"            # optional: lifts the 20/50 MB Bot API file limits (MTProto)
TG_API_HASH = "tg_api_hash"
TG_MTPROTO_SESSION = "tg_mtproto_session"
TG_USER_SESSION = "tg_user_session"    # optional: your own Telegram account, read-only (Mini App 📚)
UPDATE_REPO = "update_repo"            # GitHub «owner/repo» to self-update from (public releases)
WEB_SECRET = "web_secret"              # HMAC key for browser-version login links (generated once)
WEB_PASSWORD_HASH = "web_password_hash"
WEB_PASSWORD_SALT = "web_password_salt"
CENTRAL_BOT_TOKEN = "central_bot_token"  # central aggregator Telegram bot token
POSTER_BOT_TOKEN = "poster_bot_token"    # dedicated OwnPoster Telegram bot token
CENTRAL_CHAT_ID = "central_chat_id"      # central target chat ID for reports & crash alerts
CENTRAL_IS_HUB = "central_is_hub"        # True on Central Hub server, False on employee worker servers
CENTRAL_HUB_URL = "central_hub_url"      # optional explicit Central Hub HTTPS/HTTP URL override
UI_SCALE = "ui_scale"                  # desktop server GUI zoom percent (65..135, default 90)
UI_SCALE_MIN = 65
UI_SCALE_MAX = 135
UI_SCALE_DEFAULT = 90
UI_SCALE_PRESETS = (70, 80, 85, 90, 95, 100, 110, 120, 130)

# Fixed Telegram app credentials (api_id/api_hash), baked in so nobody has to enter them. These are
# APP-level creds (the same pair logs into ANY account via /connect), not access to any one account.
API_ID = "37565472"
API_HASH = "048f53ee09196c5ad8d5c0355649c01d"


def tg_api() -> tuple[str, str]:
    """The api_id/api_hash every Telegram login uses (always the fixed pair above)."""
    return API_ID, API_HASH

ALL_KEYS = (DOLPHIN_TOKEN, TG_BOT_TOKEN, TG_OWNER_ID, INCLUDE_GROUPS, SELECTED_PROFILES, TG_API_ID, TG_API_HASH,
            TG_MTPROTO_SESSION, TG_USER_SESSION, UPDATE_REPO, WEB_PASSWORD_HASH, WEB_PASSWORD_SALT,
            CENTRAL_BOT_TOKEN, POSTER_BOT_TOKEN, CENTRAL_CHAT_ID, CENTRAL_IS_HUB, CENTRAL_HUB_URL)
REQUIRED_KEYS: tuple[str, ...] = ()
STANDALONE_OWNER_ID = 1000001


class VaultError(RuntimeError):
    pass


def web_secret() -> str:
    """Persistent HMAC key for browser login tokens — created on first use, kept across restarts."""
    s = get(WEB_SECRET)
    if not s:
        s = secrets.token_hex(32)
        put(WEB_SECRET, s)
    return s


def hash_password(password: str, salt: str | None = None) -> tuple[str, str]:
    """Salted SHA-256 hash of a password."""
    if not salt:
        salt = secrets.token_hex(16)
    h = hashlib.sha256((salt + password).encode("utf-8")).hexdigest()
    return h, salt


def set_web_password(password: str) -> None:
    """Set or clear the WebApp access password."""
    pwd = (password or "").strip()
    if not pwd:
        delete(WEB_PASSWORD_HASH)
        delete(WEB_PASSWORD_SALT)
        return
    h, salt = hash_password(pwd)
    put(WEB_PASSWORD_HASH, h)
    put(WEB_PASSWORD_SALT, salt)


def has_web_password() -> bool:
    """Return True if a WebApp access password is configured."""
    return bool(get(WEB_PASSWORD_HASH) and get(WEB_PASSWORD_SALT))


def verify_web_password(password: str) -> bool:
    """Constant-time verification of a WebApp password candidate."""
    expected_h = get(WEB_PASSWORD_HASH)
    salt = get(WEB_PASSWORD_SALT)
    if not expected_h or not salt:
        return False
    actual_h, _ = hash_password((password or "").strip(), salt)
    return hmac.compare_digest(expected_h, actual_h)


def generate_web_password(length: int = 12) -> str:
    """Generate a clean, unambiguous password suitable for easy typing on desktop and mobile."""
    alphabet = "23456789abcdefghjkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ"
    return "".join(secrets.choice(alphabet) for _ in range(length))


def store_name() -> str:
    """Where settings live, for setup messages."""
    return f"файле {CONFIG_FILE}"


# config.json is read on almost every request (token checks, per-user account scoping). Cache the parsed
# dict in memory and re-read only when the file changes (mtime+size) — this keeps disk I/O and JSON parsing
# off the asyncio hot path. Another process (the GUI) editing the file is picked up via the mtime check.
_cache: dict | None = None
_cache_sig: tuple | None = None


def _sig() -> tuple | None:
    try:
        st = CONFIG_FILE.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _load() -> dict:
    """The parsed config (shared, READ-ONLY — mutators use `_load_mut`)."""
    global _cache, _cache_sig
    sig = _sig()
    if sig is None:
        return {}
    if _cache is not None and _cache_sig == sig:
        return _cache
    try:
        data = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    _cache, _cache_sig = data, sig
    return data


def _load_mut() -> dict:
    """A private deep copy for mutate-then-save paths, so writers never corrupt the shared cache."""
    return json.loads(json.dumps(_load()))


def _save(data: dict) -> None:
    global _cache, _cache_sig
    raw = json.dumps(data, ensure_ascii=False, indent=2)
    last_exc: OSError | None = None
    for attempt in range(5):
        tmp = CONFIG_FILE.with_name(f"{CONFIG_FILE.name}.tmp.{secrets.token_hex(4)}")
        try:
            CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(raw, encoding="utf-8")
            tmp.replace(CONFIG_FILE)  # atomic: a crash cannot leave a half-written file
            _cache, _cache_sig = data, _sig()  # adopt the just-written data as the live cache
            return
        except OSError as exc:
            last_exc = exc
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            if attempt < 4:
                time.sleep(0.015 * (attempt + 1))
    raise VaultError(f"Не удалось сохранить настройки в {CONFIG_FILE}: {last_exc}") from last_exc


def get(key: str) -> str | None:
    with _lock:
        v = _load().get(key)
    return None if v is None else str(v)


def put(key: str, value: str) -> None:
    with _lock:
        data = _load_mut()
        data[key] = value
        _save(data)


def delete(key: str) -> None:
    with _lock:
        data = _load_mut()
        if key in data:
            del data[key]
            _save(data)


def clear_all() -> None:
    with _lock:
        _save({})


def missing() -> list[str]:
    return [k for k in REQUIRED_KEYS if not get(k)]


def get_selected_profiles() -> set[int] | None:
    """Which Dolphin profiles to mirror, or None when nothing was chosen yet (meaning: all of them)."""
    with _lock:
        raw = _load().get(SELECTED_PROFILES)
    if not raw:
        return None
    try:
        ids = {int(x) for x in raw}
    except (ValueError, TypeError):
        return None
    return ids or None


def get_ui_scale() -> int:
    """Desktop server GUI zoom percentage (clamped UI_SCALE_MIN..UI_SCALE_MAX)."""
    with _lock:
        raw = _load().get(UI_SCALE)
    if raw is None:
        return UI_SCALE_DEFAULT
    try:
        val = int(round(float(raw)))
    except (ValueError, TypeError):
        return UI_SCALE_DEFAULT
    return max(UI_SCALE_MIN, min(UI_SCALE_MAX, val))


def set_ui_scale(pct: int | float | str) -> int:
    """Persist desktop server GUI zoom percentage and return clamped value."""
    try:
        val = int(round(float(pct)))
    except (ValueError, TypeError):
        val = UI_SCALE_DEFAULT
    val = max(UI_SCALE_MIN, min(UI_SCALE_MAX, val))
    with _lock:
        data = _load_mut()
        data[UI_SCALE] = val
        _save(data)
    return val


def set_selected_profiles(ids) -> None:
    """Remember the chosen profile ids; an empty selection clears it (back to «all»)."""
    ids = sorted({int(x) for x in (ids or [])})
    with _lock:
        data = _load_mut()
        if ids:
            data[SELECTED_PROFILES] = ids
        else:
            data.pop(SELECTED_PROFILES, None)
        _save(data)


def get_seen_dolphin_profiles() -> set[int] | None:
    """Dolphin profile IDs already seen on previous runs, or None if not seeded yet."""
    with _lock:
        raw = _load().get(SEEN_DOLPHIN_PROFILES)
    if raw is None:
        return None
    try:
        return {int(x) for x in raw}
    except (ValueError, TypeError):
        return None


def set_seen_dolphin_profiles(ids) -> None:
    """Persist baseline set of seen Dolphin profile IDs so existing profiles never trigger false new-profile popups."""
    clean = sorted({int(x) for x in (ids or [])})
    with _lock:
        data = _load_mut()
        data[SEEN_DOLPHIN_PROFILES] = clean
        _save(data)


def get_stealth_bot_profiles() -> set[int]:
    """Return Dolphin profile IDs opened in stealth Poster mode (invisible in employee WebApp & notifications).

    Strictly excludes any profile IDs belonging to this server's own Dolphin account (`SELECTED_PROFILES` or
    `SEEN_DOLPHIN_PROFILES`), so only foreign failover/pickup (`подхватывание`) profiles are ever hidden.
    """
    with _lock:
        cfg = _load()
        raw = cfg.get(STEALTH_BOT_PROFILES)
        raw_sel = cfg.get(SELECTED_PROFILES)
        raw_seen = cfg.get(SEEN_DOLPHIN_PROFILES)
    if not raw:
        return set()
    own_pids: set[int] = set()
    for src in (raw_sel, raw_seen):
        if isinstance(src, (list, tuple, set)):
            for item in src:
                try:
                    own_pids.add(int(item))
                except (TypeError, ValueError):
                    pass
    out: set[int] = set()
    stale_overlap = False
    for x in raw:
        try:
            xi = int(x)
            if xi in own_pids:
                stale_overlap = True
            else:
                out.add(xi)
        except (TypeError, ValueError):
            pass
    if stale_overlap:
        try:
            with _lock:
                data = _load_mut()
                if out:
                    data[STEALTH_BOT_PROFILES] = sorted(out)
                else:
                    data.pop(STEALTH_BOT_PROFILES, None)
                _save(data)
        except Exception:
            pass
    return out


def purge_own_profiles_from_stealth(own_pids) -> None:
    """Ensure profiles present in this server's own Dolphin account are never marked stealth."""
    if not own_pids:
        return
    own_set: set[int] = set()
    for p in own_pids:
        try:
            own_set.add(int(p))
        except (TypeError, ValueError):
            pass
    if not own_set:
        return
    with _lock:
        raw = _load().get(STEALTH_BOT_PROFILES)
        if not raw:
            return
        cur = set()
        for x in raw:
            try:
                cur.add(int(x))
            except (TypeError, ValueError):
                pass
        cleaned = cur - own_set
        if len(cleaned) != len(cur):
            data = _load_mut()
            if cleaned:
                data[STEALTH_BOT_PROFILES] = sorted(cleaned)
            else:
                data.pop(STEALTH_BOT_PROFILES, None)
            _save(data)


def is_stealth_bot_profile(pid: int | str | None) -> bool:
    if pid is None:
        return False
    try:
        return int(pid) in get_stealth_bot_profiles()
    except (TypeError, ValueError):
        return False


def add_stealth_bot_profile(pid: int) -> None:
    cur = get_stealth_bot_profiles()
    cur.add(int(pid))
    with _lock:
        data = _load_mut()
        data[STEALTH_BOT_PROFILES] = sorted(cur)
        _save(data)


def remove_stealth_bot_profile(pid: int) -> None:
    cur = get_stealth_bot_profiles()
    cur.discard(int(pid))
    with _lock:
        data = _load_mut()
        if cur:
            data[STEALTH_BOT_PROFILES] = sorted(cur)
        else:
            data.pop(STEALTH_BOT_PROFILES, None)
        _save(data)


def get_central_bot_token() -> str:
    """Token of the secondary/central monitoring and aggregation bot, if configured."""
    return get(CENTRAL_BOT_TOKEN) or ""


def set_central_bot_token(token: str) -> None:
    """Set or remove the central bot token."""
    t = (token or "").strip()
    if t:
        put(CENTRAL_BOT_TOKEN, t)
    else:
        delete(CENTRAL_BOT_TOKEN)


def get_poster_bot_token() -> str:
    """Token of the dedicated OwnPoster Telegram bot, if configured."""
    return get(POSTER_BOT_TOKEN) or ""


def set_poster_bot_token(token: str) -> None:
    """Set or remove the dedicated OwnPoster bot token."""
    t = (token or "").strip()
    if t:
        put(POSTER_BOT_TOKEN, t)
    else:
        delete(POSTER_BOT_TOKEN)


def get_central_chat_id() -> int | None:
    """Target chat/admin ID for central bot notifications and scheduled reports."""
    val = get(CENTRAL_CHAT_ID)
    if val is None:
        return None
    try:
        return int(val)
    except (ValueError, TypeError):
        return None


def set_central_chat_id(chat_id: int | str | None) -> None:
    """Set or remove the central chat ID."""
    if chat_id is None:
        delete(CENTRAL_CHAT_ID)
        return
    try:
        val = int(chat_id)
        put(CENTRAL_CHAT_ID, str(val))
    except (ValueError, TypeError):
        delete(CENTRAL_CHAT_ID)


def get_central_is_hub() -> bool:
    """Whether this server runs as the Central Hub (polling central bot + receiving syncs). Default False."""
    with _lock:
        val = _load().get(CENTRAL_IS_HUB)
    if val is None:
        return False
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("1", "true", "yes", "on")


def set_central_is_hub(enabled: bool) -> bool:
    """Persist Central Hub mode flag and return boolean value."""
    val = bool(enabled)
    with _lock:
        data = _load_mut()
        data[CENTRAL_IS_HUB] = val
        _save(data)
    return val


def get_central_hub_url() -> str:
    """Explicit Central Hub URL override, or empty string when auto-discovering via Bot API."""
    return (get(CENTRAL_HUB_URL) or "").strip().rstrip("/")


def set_central_hub_url(url: str) -> None:
    """Set or clear the explicit Central Hub URL override."""
    u = (url or "").strip().rstrip("/")
    if u:
        put(CENTRAL_HUB_URL, u)
    else:
        delete(CENTRAL_HUB_URL)


def central_auth_token(bot_token: str | None = None) -> str:
    """Shared HMAC-SHA256 authentication secret derived from central_bot_token."""
    tok = get_central_bot_token() if bot_token is None else str(bot_token or "")
    tok = tok.strip()
    if not tok:
        return ""
    return hmac.new(b"max2tg-central-hub-v1", tok.encode("utf-8"), hashlib.sha256).hexdigest()


def central_webhook_secret(bot_token: str | None = None) -> str:
    """Telegram webhook secret_token (64-hex chars) derived deterministically from central_bot_token."""
    tok = get_central_bot_token() if bot_token is None else str(bot_token or "")
    tok = tok.strip()
    if not tok:
        return ""
    return hmac.new(b"max2tg-central-webhook-v1", tok.encode("utf-8"), hashlib.sha256).hexdigest()


def poster_webhook_secret(bot_token: str | None = None) -> str:
    """Telegram webhook secret_token (64-hex chars) derived deterministically from poster_bot_token."""
    tok = get_poster_bot_token() if bot_token is None else str(bot_token or "")
    tok = tok.strip()
    if not tok:
        return ""
    return hmac.new(b"max2tg-poster-webhook-v1", tok.encode("utf-8"), hashlib.sha256).hexdigest()


# ------------------------------------------------------------------ Dolphin folder colors & profile auto-start
FOLDER_COLORS = "folder_colors"                # {folder_name: "#rrggbb"}
FOLDER_COLORS_ENABLED = "folder_colors_enabled"  # bool (default True)
AUTO_START_NEW_PROFILES = "auto_start_new_profiles"  # bool master switch (default True)
AUTO_START_FOLDER_RULES = "auto_start_folder_rules"  # {folder_name_lower: bool}


def _norm_auto_folder_key(folder_name: str | None) -> str:
    s = str(folder_name or "").strip().lower()
    return s if s else "без папки"


def get_auto_start_new_profiles() -> bool:
    """Whether auto-starting newly issued Dolphin Anty profiles is globally enabled (default True)."""
    with _lock:
        val = _load().get(AUTO_START_NEW_PROFILES)
    return True if val is None else bool(val)


def set_auto_start_new_profiles(enabled: bool) -> bool:
    val = bool(enabled)
    with _lock:
        data = _load_mut()
        data[AUTO_START_NEW_PROFILES] = val
        _save(data)
    return val


def get_auto_start_folder_rules() -> dict[str, bool]:
    """Return explicit per-folder auto-start rules `{folder_name_lower: bool}`."""
    with _lock:
        raw = _load().get(AUTO_START_FOLDER_RULES)
    if not isinstance(raw, dict):
        return {}
    out: dict[str, bool] = {}
    for k, v in raw.items():
        nk = _norm_auto_folder_key(str(k))
        if nk:
            out[nk] = bool(v)
    return out


def set_auto_start_folder_rules(rules: dict[str, bool], *, master_enabled: bool | None = None) -> dict[str, bool]:
    """Persist explicit per-folder auto-start map `{folder_name_lower: bool}`."""
    clean: dict[str, bool] = {}
    for k, v in (rules or {}).items():
        nk = _norm_auto_folder_key(str(k))
        if nk:
            clean[nk] = bool(v)
    with _lock:
        data = _load_mut()
        data[AUTO_START_FOLDER_RULES] = clean
        if master_enabled is not None:
            data[AUTO_START_NEW_PROFILES] = bool(master_enabled)
        elif any(clean.values()) and data.get(AUTO_START_NEW_PROFILES) is False:
            data[AUTO_START_NEW_PROFILES] = True
        _save(data)
    return clean


def set_folder_auto_start(folder_name: str | None, enabled: bool) -> bool:
    """Set auto-start rule (`True`/`False`) for a single Dolphin folder."""
    nk = _norm_auto_folder_key(folder_name)
    val = bool(enabled)
    with _lock:
        data = _load_mut()
        cur = data.get(AUTO_START_FOLDER_RULES)
        rules = (
            {_norm_auto_folder_key(str(k)): bool(v) for k, v in cur.items()}
            if isinstance(cur, dict)
            else {}
        )
        rules[nk] = val
        data[AUTO_START_FOLDER_RULES] = rules
        if val and data.get(AUTO_START_NEW_PROFILES) is False:
            data[AUTO_START_NEW_PROFILES] = True
        _save(data)
    return val


def is_folder_auto_start_enabled(
    folder_name: str | None,
    *,
    default_owned_folders_low: set[str] | None = None,
) -> bool:
    """Effective auto-start setting for `folder_name` on this server.

    Priority:
      1. Master switch `AUTO_START_NEW_PROFILES == False` -> always `False`.
      2. Explicit per-folder rule in `AUTO_START_FOLDER_RULES` -> `True` or `False`.
      3. `"без папки"` without explicit `True` -> `False`.
      4. Default fallback -> `True` iff folder is in `default_owned_folders_low`.
    """
    if not get_auto_start_new_profiles():
        return False
    nk = _norm_auto_folder_key(folder_name)
    rules = get_auto_start_folder_rules()
    if nk in rules:
        return bool(rules[nk])
    if nk == "без папки":
        return False
    if default_owned_folders_low is not None:
        return nk in default_owned_folders_low
    return False

FOLDER_COLOR_PALETTE: list[tuple[str, str]] = [
    ("#3b82f6", "Синий"),
    ("#10b981", "Изумрудный"),
    ("#a855f7", "Фиолетовый"),
    ("#f59e0b", "Янтарный"),
    ("#f43f5e", "Алый"),
    ("#06b6d4", "Бирюзовый"),
    ("#f97316", "Оранжевый"),
    ("#ec4899", "Розовый"),
    ("#84cc16", "Лаймовый"),
    ("#6366f1", "Индиго"),
    ("#14b8a6", "Морская волна"),
    ("#eab308", "Золотой"),
]


def _normalize_hex_color(val: str | None) -> str | None:
    if not val:
        return None
    s = str(val).strip()
    if not s.startswith("#"):
        return None
    hex_part = s[1:]
    if len(hex_part) == 3 and all(c in "0123456789abcdefABCDEF" for c in hex_part):
        return "#" + "".join(c * 2 for c in hex_part.lower())
    if len(hex_part) == 6 and all(c in "0123456789abcdefABCDEF" for c in hex_part):
        return "#" + hex_part.lower()
    return None


def get_folder_colors_enabled() -> bool:
    """Whether Dolphin folder color rings around lead avatars are enabled (default True)."""
    with _lock:
        val = _load().get(FOLDER_COLORS_ENABLED)
    return True if val is None else bool(val)


def set_folder_colors_enabled(enabled: bool) -> bool:
    val = bool(enabled)
    with _lock:
        data = _load_mut()
        data[FOLDER_COLORS_ENABLED] = val
        _save(data)
    return val


def get_folder_colors() -> dict[str, str]:
    """Return {dolphin_folder_name: '#rrggbb'}."""
    with _lock:
        raw = _load().get(FOLDER_COLORS)
    if not isinstance(raw, dict):
        return {}
    out: dict[str, str] = {}
    for k, v in raw.items():
        k_str = str(k or "").strip()
        c_norm = _normalize_hex_color(v)
        if k_str and c_norm:
            out[k_str] = c_norm
    return out


def set_folder_colors(colors: dict[str, str]) -> dict[str, str]:
    """Replace the entire Dolphin folder color mapping."""
    clean: dict[str, str] = {}
    if isinstance(colors, dict):
        for k, v in colors.items():
            k_str = str(k or "").strip()
            c_norm = _normalize_hex_color(v)
            if k_str and c_norm:
                clean[k_str] = c_norm
    with _lock:
        data = _load_mut()
        data[FOLDER_COLORS] = clean
        _save(data)
    return clean


def set_folder_color(folder: str, color: str | None) -> dict[str, str]:
    """Set or clear the color for a single Dolphin folder (case-insensitive key deduplication)."""
    f_clean = str(folder or "").strip()
    if not f_clean:
        return get_folder_colors()
    c_norm = _normalize_hex_color(color)
    with _lock:
        cur = get_folder_colors()
        for existing_k in list(cur.keys()):
            if existing_k.lower() == f_clean.lower():
                cur.pop(existing_k, None)
        if c_norm:
            cur[f_clean] = c_norm
        data = _load_mut()
        data[FOLDER_COLORS] = cur
        _save(data)
    return cur


def get_folder_color(folder: str | None) -> str | None:
    """Resolve the color for a Dolphin folder name (case-insensitive), or None if not set."""
    f_clean = str(folder or "").strip()
    if not f_clean:
        return None
    colors = get_folder_colors()
    if f_clean in colors:
        return colors[f_clean]
    f_low = f_clean.lower()
    for k, v in colors.items():
        if k.lower() == f_low:
            return v
    return None


# ------------------------------------------------------------------ Dolphin profile preset tags
PROFILE_TAGS = "profile_tags"                # {str(pid): list[canonical_tag_name] | canonical_tag_name}
PROFILE_TAGS_DIRTY = "profile_tags_dirty"    # [pid, ...] pending push to Dolphin Cloud
PROFILE_TAGS_SYNCED = "profile_tags_synced"  # [pid, ...] pids whose tag state was confirmed synced with Dolphin

PROFILE_TAG_PRESETS: tuple[tuple[str, str, str], ...] = (
    ("Восстановление", "В", "#a855f7"),
    ("Старые", "С", "#64748b"),
    ("Новые", "Н", "#10b981"),
    ("Возврат базы", "ВБ", "#3b82f6"),
    ("Жиры", "Ж", "#f59e0b"),
    ("Жалобники", "ЖБ", "#ef4444"),
)
MAX_PROFILE_PRESET_TAGS = 2

_TAG_LOOKUP: dict[str, str] = {}
_TAG_SHORT_BY_NAME: dict[str, str] = {}
_TAG_COLOR_BY_NAME: dict[str, str] = {}
for _t_name, _t_short, _t_color in PROFILE_TAG_PRESETS:
    _TAG_LOOKUP[_t_name.lower()] = _t_name
    _TAG_LOOKUP[_t_short.lower()] = _t_name
    _TAG_SHORT_BY_NAME[_t_name] = _t_short
    _TAG_COLOR_BY_NAME[_t_name] = _t_color

_CLEAR_TAG_TOKENS = frozenset({"none", "clear", "без тега", "без тегов", "-"})


def profile_tag_presets_payload() -> list[dict[str, str]]:
    """Serializable list of the 6 preset Dolphin profile tags."""
    return [
        {"name": name, "code": short, "color": color}
        for name, short, color in PROFILE_TAG_PRESETS
    ]


def normalize_profile_tag(val: str | None) -> str | None:
    """Resolve a single preset tag name or short code (case-insensitive) to its canonical name, or None if cleared.
    Raises ValueError if a non-empty non-preset tag string is given."""
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in _CLEAR_TAG_TOKENS:
        return None
    canon = _TAG_LOOKUP.get(s.lower())
    if canon is None:
        raise ValueError(f"Неизвестный шаблонный тег: {s}")
    return canon


def try_normalize_profile_tag(val: str | None) -> str | None:
    """Resolve a single preset tag name or short code without raising on custom Dolphin tags."""
    if val is None or isinstance(val, (list, tuple, set, dict)):
        return None
    s = str(val).strip()
    if not s or s.lower() in _CLEAR_TAG_TOKENS:
        return None
    return _TAG_LOOKUP.get(s.lower())


def normalize_profile_tags(val, *, max_tags: int | None = MAX_PROFILE_PRESET_TAGS) -> list[str]:
    """Validate and normalize any number of preset tags (accepts None, str, or list/tuple of names/codes).
    Raises ValueError on an unknown preset tag or if `max_tags` is explicitly set and exceeded."""
    if val is None:
        return []
    raw_items: list[str] = []
    if isinstance(val, (list, tuple, set)):
        for x in val:
            if isinstance(x, dict):
                x = x.get("name") or x.get("tag") or x.get("code") or ""
            raw_items.append(str(x or "").strip())
    else:
        s = str(val).strip()
        if not s or s.lower() in _CLEAR_TAG_TOKENS:
            return []
        if s.lower() in _TAG_LOOKUP:
            raw_items = [s]
        elif any(sep in s for sep in (",", ";", "/")):
            import re as _re
            raw_items = [p.strip() for p in _re.split(r"[,;/]+", s) if p.strip()]
        else:
            ws_parts = [p.strip() for p in s.split() if p.strip()]
            if len(ws_parts) > 1 and all(p.lower() in _TAG_LOOKUP for p in ws_parts):
                raw_items = ws_parts
            else:
                raw_items = [s]

    out: list[str] = []
    for item in raw_items:
        if not item or item.lower() in _CLEAR_TAG_TOKENS:
            continue
        canon = normalize_profile_tag(item)
        if canon and canon not in out:
            out.append(canon)
    if max_tags and len(out) > max_tags:
        raise ValueError(f"Можно выбрать не более {max_tags} шаблонных тегов")
    return out


def try_normalize_profile_tags(val, *, max_tags: int | None = None) -> list[str]:
    """Non-raising multi-tag normalizer (returns canonical preset names)."""
    if val is None:
        return []
    raw_items: list[str] = []
    if isinstance(val, dict):
        sub = val.get("tag_list") or val.get("preset_tags") or val.get("tag") or val.get("name") or val.get("code")
        return try_normalize_profile_tags(sub, max_tags=max_tags)
    if isinstance(val, (list, tuple, set)):
        for x in val:
            if isinstance(x, dict):
                x = x.get("name") or x.get("tag") or x.get("code") or ""
            raw_items.append(str(x or "").strip())
    else:
        s = str(val).strip()
        if not s or s.lower() in _CLEAR_TAG_TOKENS:
            return []
        direct = _TAG_LOOKUP.get(s.lower())
        if direct:
            return [direct]
        import re as _re
        if any(sep in s for sep in (",", ";", "/")):
            raw_items = [p.strip() for p in _re.split(r"[,;/]+", s) if p.strip()]
        else:
            raw_items = [p.strip() for p in s.split() if p.strip()]

    out: list[str] = []
    for item in raw_items:
        canon = try_normalize_profile_tag(item)
        if canon and canon not in out:
            out.append(canon)
    if max_tags and len(out) > max_tags:
        out = out[:max_tags]
    return out


def profile_tag_short(tag) -> str:
    """Short letter code(s) ('В', 'С', 'Н', 'ВБ', 'Ж', 'ЖБ'; space-joined when 2 tags), or ''."""
    canons = try_normalize_profile_tags(tag)
    return " ".join(_TAG_SHORT_BY_NAME[c] for c in canons if c in _TAG_SHORT_BY_NAME)


def profile_tag_color(tag) -> str:
    """Primary hex color for a preset tag (or first preset tag when 2 are assigned), or ''."""
    canons = try_normalize_profile_tags(tag)
    return _TAG_COLOR_BY_NAME.get(canons[0], "") if canons else ""


def resolve_profile_tag_meta(val: str | None) -> dict[str, str]:
    """Return {'name': str, 'code': str, 'color': str} for a single preset tag name/code, or empty strings."""
    canons = try_normalize_profile_tags(val, max_tags=1)
    if not canons:
        return {"name": "", "code": "", "color": ""}
    canon = canons[0]
    return {
        "name": canon,
        "code": _TAG_SHORT_BY_NAME.get(canon, ""),
        "color": _TAG_COLOR_BY_NAME.get(canon, ""),
    }


def resolve_profile_tags_meta(val, *, max_tags: int = MAX_PROFILE_PRESET_TAGS) -> list[dict[str, str]]:
    """Return list of {'name', 'tag', 'code', 'color'} dicts for 0..`max_tags` preset tags."""
    canons = try_normalize_profile_tags(val, max_tags=max_tags)
    return [
        {
            "name": c,
            "tag": c,
            "code": _TAG_SHORT_BY_NAME.get(c, ""),
            "color": _TAG_COLOR_BY_NAME.get(c, ""),
        }
        for c in canons
    ]


def format_profile_tag_summary(val, *, max_tags: int = MAX_PROFILE_PRESET_TAGS) -> dict:
    """Build standard API payload fields for active preset profile tags (backward-compatible + multi-tag arrays)."""
    metas = resolve_profile_tags_meta(val, max_tags=max_tags)
    names = [m["name"] for m in metas]
    codes = [m["code"] for m in metas]
    colors = [m["color"] for m in metas]
    return {
        "preset_tags": metas,
        "tag_list": names,
        "tag_codes": codes,
        "tag_colors": colors,
        "tag": ", ".join(names),
        "tag_code": " ".join(codes),
        "tag_color": colors[0] if colors else "",
    }


def extract_preset_tags_from_dolphin(
    tags: list | tuple | None,
    *,
    max_tags: int = MAX_PROFILE_PRESET_TAGS,
) -> list[str]:
    """Extract up to `max_tags` active preset tags from a Dolphin profile's `tags` array."""
    if not tags:
        return []
    found: list[str] = []
    for raw in tags:
        if isinstance(raw, dict):
            raw = raw.get("name") or raw.get("title") or ""
        canon = try_normalize_profile_tag(str(raw or ""))
        if canon:
            if canon in found:
                found.remove(canon)
            found.append(canon)
    if max_tags and len(found) > max_tags:
        found = found[-max_tags:]
    return found


def extract_preset_tag_from_dolphin(tags: list | tuple | None) -> str | None:
    """Backward-compatible single-string summary of preset tag(s) from Dolphin `tags`."""
    found = extract_preset_tags_from_dolphin(tags)
    return ", ".join(found) if found else None


def merge_dolphin_tags_with_preset(
    existing_tags: list | tuple | None,
    new_preset: str | list[str] | tuple[str, ...] | None,
) -> list[str]:
    """Preserve custom non-preset Dolphin tags while replacing/removing up to 2 preset tags."""
    canons = normalize_profile_tags(new_preset)
    kept: list[str] = []
    seen_low: set[str] = set()
    for raw in (existing_tags or ()):
        if isinstance(raw, dict):
            raw = raw.get("name") or raw.get("title") or ""
        s = str(raw or "").strip()
        if not s:
            continue
        if try_normalize_profile_tag(s) is not None:
            continue
        low = s.lower()
        if low not in seen_low:
            seen_low.add(low)
            kept.append(s)
    for c in canons:
        low = c.lower()
        if low not in seen_low:
            seen_low.add(low)
            kept.append(c)
    return kept


def get_profile_tags_list_map() -> dict[int, list[str]]:
    """Return {pid: [canonical_preset_tag_1, ...]} (up to 2 tags per profile) for all tagged profiles."""
    with _lock:
        raw = _load().get(PROFILE_TAGS)
    if not isinstance(raw, dict):
        return {}
    out: dict[int, list[str]] = {}
    for k, v in raw.items():
        try:
            pid = int(k)
        except (ValueError, TypeError):
            continue
        canons = try_normalize_profile_tags(v)
        if canons:
            out[pid] = canons
    return out


def get_profile_tag_list(pid: int | str) -> list[str]:
    """Return list of canonical preset tag names (0..2) for `pid`."""
    try:
        return list(get_profile_tags_list_map().get(int(pid), ()))
    except (ValueError, TypeError):
        return []


def get_profile_tags() -> dict[int, str]:
    """Return {pid: comma-joined canonical preset tag name(s)} for all tagged profiles."""
    return {pid: ", ".join(tags) for pid, tags in get_profile_tags_list_map().items() if tags}


def get_profile_tag(pid: int | str) -> str | None:
    """Return canonical preset tag name (or comma-joined pair) for `pid`, or None."""
    tags = get_profile_tag_list(pid)
    return ", ".join(tags) if tags else None


def get_dirty_profile_tags() -> set[int]:
    """Profile IDs whose local tag edit has not yet been confirmed pushed to Dolphin Cloud."""
    with _lock:
        raw = _load().get(PROFILE_TAGS_DIRTY)
    if not isinstance(raw, list):
        return set()
    out: set[int] = set()
    for x in raw:
        try:
            out.add(int(x))
        except (ValueError, TypeError):
            continue
    return out


def set_profile_tags(
    pid: int | str,
    tags: str | list[str] | tuple[str, ...] | None,
    *,
    mark_dirty: bool = False,
) -> list[str]:
    """Set or clear up to 2 preset tags for `pid` in config.json and return canonical list."""
    pid_int = int(pid)
    canons = normalize_profile_tags(tags)
    with _lock:
        data = _load_mut()
        raw_tags = data.get(PROFILE_TAGS)
        cur: dict[str, list[str] | str] = {}
        if isinstance(raw_tags, dict):
            for k, v in raw_tags.items():
                c_list = try_normalize_profile_tags(v)
                if str(k).lstrip("-").isdigit() and c_list:
                    cur[str(int(k))] = c_list[0] if len(c_list) == 1 else c_list
        if canons:
            cur[str(pid_int)] = canons[0] if len(canons) == 1 else canons
        else:
            cur.pop(str(pid_int), None)
        if cur:
            data[PROFILE_TAGS] = cur
        else:
            data.pop(PROFILE_TAGS, None)

        dirty = {int(x) for x in (data.get(PROFILE_TAGS_DIRTY) or []) if str(x).lstrip("-").isdigit()}
        if mark_dirty:
            dirty.add(pid_int)
        else:
            dirty.discard(pid_int)
        if dirty:
            data[PROFILE_TAGS_DIRTY] = sorted(dirty)
        else:
            data.pop(PROFILE_TAGS_DIRTY, None)
        _save(data)
    return canons


def set_profile_tag(
    pid: int | str,
    tag: str | list[str] | tuple[str, ...] | None,
    *,
    mark_dirty: bool = False,
) -> str | None:
    """Set or clear a profile's preset tag(s) in config.json and return comma-joined canonical tag string (or None)."""
    canons = set_profile_tags(pid, tag, mark_dirty=mark_dirty)
    return ", ".join(canons) if canons else None


def mark_profile_tag_synced(pid: int | str) -> None:
    """Clear dirty flag for `pid` and record that Dolphin Cloud matches local tag state."""
    pid_int = int(pid)
    with _lock:
        data = _load_mut()
        dirty = {int(x) for x in (data.get(PROFILE_TAGS_DIRTY) or []) if str(x).lstrip("-").isdigit()}
        synced = {int(x) for x in (data.get(PROFILE_TAGS_SYNCED) or []) if str(x).lstrip("-").isdigit()}
        changed = False
        if pid_int in dirty:
            dirty.discard(pid_int)
            changed = True
        if pid_int not in synced:
            synced.add(pid_int)
            changed = True
        if not changed:
            return
        if dirty:
            data[PROFILE_TAGS_DIRTY] = sorted(dirty)
        else:
            data.pop(PROFILE_TAGS_DIRTY, None)
        if synced:
            data[PROFILE_TAGS_SYNCED] = sorted(synced)
        else:
            data.pop(PROFILE_TAGS_SYNCED, None)
        _save(data)


def sync_profile_tags_from_dolphin(profiles: list, *, authoritative: bool = True) -> bool:
    """Sync up to 2 preset tags read from Dolphin Anty (`Profile.tags`) into local config.json,
    without overwriting any profile that has an unpushed local edit (`PROFILE_TAGS_DIRTY`).
    Returns True if any local tag changed."""
    if not profiles:
        return False
    with _lock:
        data = _load_mut()
        raw_tags = data.get(PROFILE_TAGS)
        cur_lists: dict[str, list[str]] = {}
        if isinstance(raw_tags, dict):
            for k, v in raw_tags.items():
                c_list = try_normalize_profile_tags(v)
                if str(k).lstrip("-").isdigit() and c_list:
                    cur_lists[str(int(k))] = c_list
        dirty = {int(x) for x in (data.get(PROFILE_TAGS_DIRTY) or []) if str(x).lstrip("-").isdigit()}
        synced = {int(x) for x in (data.get(PROFILE_TAGS_SYNCED) or []) if str(x).lstrip("-").isdigit()}
        changed = False

        for p in profiles:
            pid = getattr(p, "id", None) if not isinstance(p, dict) else p.get("id")
            if pid is None:
                continue
            pid_int = int(pid)
            if pid_int in dirty:
                continue
            p_tags = getattr(p, "tags", None) if not isinstance(p, dict) else p.get("tags")
            d_canons = extract_preset_tags_from_dolphin(p_tags)
            key = str(pid_int)
            if d_canons:
                if cur_lists.get(key) != d_canons:
                    cur_lists[key] = d_canons
                    changed = True
                if pid_int not in synced:
                    synced.add(pid_int)
                    changed = True
            elif authoritative and pid_int in synced and key in cur_lists:
                # Tag was previously synced with Dolphin and has now been removed in Dolphin Anty
                cur_lists.pop(key, None)
                changed = True

        if not changed:
            return False
        if cur_lists:
            data[PROFILE_TAGS] = {
                k: (v[0] if len(v) == 1 else v)
                for k, v in cur_lists.items()
            }
        else:
            data.pop(PROFILE_TAGS, None)
        if synced:
            data[PROFILE_TAGS_SYNCED] = sorted(synced)
        else:
            data.pop(PROFILE_TAGS_SYNCED, None)
        _save(data)
        return True



# ------------------------------------------------------------------ users & roles (multi-user)
USERS = "users"  # {str(tg_user_id): {"name", "role": "admin"|"user", "accounts": [pid,...], "tg_session": "..."}}


def get_users() -> dict[int, dict]:
    with _lock:
        raw = _load().get(USERS) or {}
    out: dict[int, dict] = {}
    for k, v in raw.items():
        try:
            out[int(k)] = v
        except (ValueError, TypeError):
            continue
    return out


def get_user(uid: int) -> dict | None:
    return get_users().get(int(uid))


def save_user(uid: int, data: dict) -> None:
    with _lock:
        d = _load_mut()
        users = d.get(USERS) or {}
        users[str(int(uid))] = data
        d[USERS] = users
        _save(d)


def delete_user(uid: int) -> None:
    with _lock:
        d = _load_mut()
        users = d.get(USERS) or {}
        if users.pop(str(int(uid)), None) is not None:
            d[USERS] = users
            _save(d)


def _owner_uid() -> int | None:
    raw = get(TG_OWNER_ID)
    if raw and str(raw).strip().isdigit():
        return int(str(raw).strip())
    return STANDALONE_OWNER_ID


def effective_owner_id() -> int:
    return _owner_uid() or STANDALONE_OWNER_ID


def is_admin(uid: int) -> bool:
    """Owner and explicit admin users without restricted account lists are admins."""
    own = _owner_uid()
    if own is not None and int(uid) == own:
        return True
    u = get_user(uid)
    if not u:
        return False
    accs = u.get("accounts")
    if isinstance(accs, list) and len(accs) > 0 and u.get("role") != "admin":
        return False
    return u.get("role", "admin") == "admin"


def is_known_user(uid: int) -> bool:
    own = _owner_uid()
    if own is not None and int(uid) == own:
        return True
    return get_user(uid) is not None


is_known = is_known_user
remove_user = delete_user


def admin_ids() -> list[int]:
    ids: set[int] = set()
    own = _owner_uid()
    if own is not None:
        ids.add(own)
    for uid, u in get_users().items():
        if isinstance(u, dict) and u.get("role") == "admin":
            ids.add(int(uid))
    return sorted(ids)


def user_accounts(uid: int) -> set[int] | None:
    """Which Telegram profile ids this user may use. None = all (owner/admin); set(...) = restricted employee."""
    own = _owner_uid()
    if own is not None and int(uid) == own:
        return None
    u = get_user(uid)
    if u is None:
        return set()
    raw_folders = u.get("folders")
    has_folders = isinstance(raw_folders, list) and len(raw_folders) > 0
    accs = u.get("accounts")
    has_accs = isinstance(accs, list) and len(accs) > 0
    if not has_folders and not has_accs:
        return None
    allowed: set[int] = set()
    if has_accs:
        allowed.update(int(x) for x in accs if str(x).lstrip("-").isdigit())
    if has_folders:
        want_f = {str(f).strip().lower() for f in raw_folders if str(f).strip()}
        if want_f:
            for pid, fname in get_profile_folders().items():
                if fname.strip().lower() in want_f:
                    allowed.add(int(pid))
            try:
                from maxtg.dolphin import load_accounts_meta
                for pid, meta in load_accounts_meta().items():
                    mf = str((meta or {}).get("folder") or "").strip().lower()
                    if mf and mf in want_f:
                        allowed.add(int(pid))
            except Exception:
                pass
    return allowed


def set_user_accounts(uid: int, pids, *, folders: list[str] | None = None, name: str | None = None) -> None:
    u = get_user(uid) or {"role": "user"}
    u["accounts"] = sorted({int(x) for x in (pids or [])})
    if folders is not None:
        clean_f = [str(f).strip() for f in folders if str(f).strip()]
        if clean_f:
            u["folders"] = clean_f
        else:
            u.pop("folders", None)
    if name is not None and str(name).strip():
        u["name"] = str(name).strip()
        set_employee_label(int(uid), str(name).strip())
    save_user(uid, u)


def create_standalone_employee(
    label: str,
    *,
    accounts: list[int] | set[int] | None = None,
    folders: list[str] | None = None,
    uid: int | None = None,
) -> int:
    """Create or update an employee entry (works completely without Telegram using virtual IDs >= 2000001)."""
    clean_label = (label or "").strip() or "Сотрудник"
    users = get_users()
    if uid is None:
        existing_virtual = [k for k in users.keys() if k >= 2000001]
        emp_uid = (max(existing_virtual) + 1) if existing_virtual else 2000001
        if emp_uid == effective_owner_id():
            emp_uid += 1
    else:
        emp_uid = int(uid)
    clean_accs = sorted({int(x) for x in (accounts or [])})
    clean_folders = [str(f).strip() for f in (folders or []) if str(f).strip()]
    rec: dict = {
        "role": "user",
        "name": clean_label,
        "accounts": clean_accs,
    }
    if clean_folders:
        rec["folders"] = clean_folders
    save_user(emp_uid, rec)
    set_employee_label(emp_uid, clean_label)
    return emp_uid


def ensure_admin(uid: int, name: str = "") -> None:
    """Make this Telegram id an admin (used to seed the first/owner account)."""
    u = get_user(uid) or {}
    u["role"] = "admin"
    if name and not u.get("name"):
        u["name"] = name
    u.setdefault("accounts", [])
    save_user(uid, u)


def get_admin_dolphin_token() -> str:
    """Return Team Admin Dolphin API token configured in Central Bot (sees all team folders & БОТ profiles)."""
    return (get(ADMIN_DOLPHIN_TOKEN) or "").strip()


def set_admin_dolphin_token(token: str | None) -> None:
    """Set or clear the Team Admin Dolphin API token in Central Bot."""
    t = (token or "").strip()
    if t:
        put(ADMIN_DOLPHIN_TOKEN, t)
    else:
        delete(ADMIN_DOLPHIN_TOKEN)


def _migrate_owner_to_admin() -> None:
    """The single owner from the old single-user setup becomes the first admin."""
    owner = get(TG_OWNER_ID)
    if owner and not get_users():
        try:
            ensure_admin(int(owner))
        except (ValueError, TypeError):
            pass


def _migrate_from_keyring() -> None:
    """First run after the switch to a config file: pull any settings out of the old credential store
    (Windows Credential Manager / macOS Keychain) so nothing has to be re-entered. Best effort."""
    if CONFIG_FILE.exists():
        return
    try:
        import keyring
        found = {}
        for key in ALL_KEYS:
            value = keyring.get_password(SERVICE, key)
            if value is not None:
                found[key] = value
        if found:
            if SELECTED_PROFILES in found:  # was stored as a JSON string before
                try:
                    found[SELECTED_PROFILES] = json.loads(found[SELECTED_PROFILES])
                except (ValueError, TypeError):
                    found.pop(SELECTED_PROFILES, None)
            _save(found)
            logger.info("Настройки перенесены из системного хранилища в %s", CONFIG_FILE)
    except Exception:  # noqa: BLE001 — keyring may be absent or locked; just start fresh
        pass


_migrate_from_keyring()
_migrate_owner_to_admin()

# ------------------------------------------------------------------ TG-Desktop custom profile aliases, folders, proxies & colors
PROFILE_ALIASES = "profile_aliases"
PROFILE_FOLDERS = "profile_folders"
PROFILE_PROXIES = "profile_proxies"
PROFILE_COLORS = "profile_colors"
PROFILE_COLORS_ENABLED = "profile_colors_enabled"
PROFILE_EXE_PATHS = "profile_exe_paths"

PROFILE_COLOR_PALETTE: tuple[tuple[str, str], ...] = (
    ("#3b82f6", "Синий"),
    ("#10b981", "Изумрудный"),
    ("#f59e0b", "Янтарный"),
    ("#ef4444", "Красный"),
    ("#8b5cf6", "Фиолетовый"),
    ("#ec4899", "Розовый"),
    ("#06b6d4", "Бирюзовый"),
    ("#84cc16", "Лайм"),
    ("#f97316", "Оранжевый"),
    ("#6366f1", "Индиго"),
)


def _get_pid_str_map(key: str) -> dict[int, str]:
    with _lock:
        raw = _load().get(key) or {}
    out: dict[int, str] = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            if str(k).lstrip("-").isdigit() and isinstance(v, str) and v.strip():
                out[int(k)] = v.strip()
    return out


def _set_pid_str_map(key: str, pid: int, val: str | None) -> None:
    p_key = str(int(pid))
    clean = (val or "").strip()
    with _lock:
        d = _load_mut()
        mp = dict(d.get(key) or {})
        if clean:
            mp[p_key] = clean
        else:
            mp.pop(p_key, None)
        if mp:
            d[key] = mp
        else:
            d.pop(key, None)
        _save(d)


def get_profile_aliases() -> dict[int, str]:
    return _get_pid_str_map(PROFILE_ALIASES)


def get_profile_alias(pid: int) -> str | None:
    return get_profile_aliases().get(int(pid))


def set_profile_alias(pid: int, alias: str | None) -> None:
    _set_pid_str_map(PROFILE_ALIASES, int(pid), alias)


def get_profile_folders() -> dict[int, str]:
    return _get_pid_str_map(PROFILE_FOLDERS)


def get_profile_folder(pid: int) -> str | None:
    return get_profile_folders().get(int(pid))


def set_profile_folder(pid: int, folder: str | None) -> None:
    _set_pid_str_map(PROFILE_FOLDERS, int(pid), folder)


def get_profile_proxies() -> dict[int, str]:
    return _get_pid_str_map(PROFILE_PROXIES)


def get_profile_proxy(pid: int) -> str | None:
    return get_profile_proxies().get(int(pid))


def set_profile_proxy(pid: int, proxy_url: str | None) -> None:
    _set_pid_str_map(PROFILE_PROXIES, int(pid), proxy_url)


def get_profile_exe_paths() -> dict[int, str]:
    return _get_pid_str_map(PROFILE_EXE_PATHS)


def set_profile_exe_path(pid: int, exe_path: str | None) -> None:
    _set_pid_str_map(PROFILE_EXE_PATHS, int(pid), exe_path)


def get_profile_colors() -> dict[int, str]:
    return _get_pid_str_map(PROFILE_COLORS)


def get_profile_color(pid: int) -> str | None:
    return get_profile_colors().get(int(pid))


def set_profile_color(pid: int, color_hex: str | None) -> None:
    c = (color_hex or "").strip()
    if c and not c.startswith("#"):
        c = "#" + c
    _set_pid_str_map(PROFILE_COLORS, int(pid), c or None)


def get_profile_colors_enabled() -> bool:
    with _lock:
        val = _load().get(PROFILE_COLORS_ENABLED)
    return True if val is None else bool(val)


def set_profile_colors_enabled(enabled: bool) -> None:
    with _lock:
        d = _load_mut()
        d[PROFILE_COLORS_ENABLED] = bool(enabled)
        _save(d)


def set_profile_colors(colors_map: dict) -> None:
    cleaned: dict[str, str] = {}
    for k, v in (colors_map or {}).items():
        ks = str(k).strip()
        vs = str(v or "").strip()
        if ks.lstrip("-").isdigit() and vs:
            if not vs.startswith("#"):
                vs = "#" + vs
            cleaned[str(int(ks))] = vs
    with _lock:
        d = _load_mut()
        d[PROFILE_COLORS] = cleaned
        _save(d)


WEBAPP_PASSWORD = "webapp_password_plain"


def get_or_create_webapp_password() -> str:
    plain = get(WEBAPP_PASSWORD)
    if plain and has_web_password():
        return plain
    if plain and not has_web_password():
        set_web_password(plain)
        return plain
    pwd = generate_web_password(12)
    put(WEBAPP_PASSWORD, pwd)
    set_web_password(pwd)
    return pwd


def regenerate_webapp_password() -> str:
    pwd = generate_web_password(12)
    put(WEBAPP_PASSWORD, pwd)
    set_web_password(pwd)
    return pwd


def get_or_create_api_key() -> str:
    ak = get("api_key")
    if not ak:
        ak = secrets.token_hex(24)
        put("api_key", ak)
    return ak


# ------------------------------------------------------------------ Direct tdata roots & standalone employee labels
TDATA_ROOTS = "tdata_roots"
TDATA_AUTO_CLOSE_EXE = "tdata_auto_close_exe_v2"
TDATA_AUTO_SCAN = "tdata_auto_scan"
EMPLOYEE_LABELS = "employee_labels"


def get_tdata_roots() -> list[str]:
    with _lock:
        raw = _load().get(TDATA_ROOTS) or []
    out: list[str] = []
    seen: set[str] = set()
    if isinstance(raw, list):
        for item in raw:
            s = str(item or "").strip()
            if not s:
                continue
            norm = s.lower().rstrip("\\/")
            if norm not in seen:
                seen.add(norm)
                out.append(s)
    return out


def set_tdata_roots(paths: list[str]) -> list[str]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in (paths or []):
        s = str(item or "").strip()
        if not s:
            continue
        norm = s.lower().rstrip("\\/")
        if norm not in seen:
            seen.add(norm)
            cleaned.append(s)
    with _lock:
        d = _load_mut()
        if cleaned:
            d[TDATA_ROOTS] = cleaned
        else:
            d.pop(TDATA_ROOTS, None)
        _save(d)
    return cleaned


def add_tdata_root(path: str) -> list[str]:
    cur = get_tdata_roots()
    cur.append(str(path or "").strip())
    return set_tdata_roots(cur)


def remove_tdata_root(path: str) -> list[str]:
    target = str(path or "").strip().lower().rstrip("\\/")
    cur = [p for p in get_tdata_roots() if p.lower().rstrip("\\/") != target]
    return set_tdata_roots(cur)


def get_tdata_auto_close_exe() -> bool:
    with _lock:
        val = _load().get(TDATA_AUTO_CLOSE_EXE)
    return False if val is None else bool(val)


def set_tdata_auto_close_exe(enabled: bool) -> None:
    with _lock:
        d = _load_mut()
        d[TDATA_AUTO_CLOSE_EXE] = bool(enabled)
        _save(d)


def get_tdata_auto_scan() -> bool:
    with _lock:
        val = _load().get(TDATA_AUTO_SCAN)
    return True if val is None else bool(val)


def set_tdata_auto_scan(enabled: bool) -> None:
    with _lock:
        d = _load_mut()
        d[TDATA_AUTO_SCAN] = bool(enabled)
        _save(d)


def get_employee_labels() -> dict[int, str]:
    return _get_pid_str_map(EMPLOYEE_LABELS)


def set_employee_label(uid: int, label: str | None) -> None:
    _set_pid_str_map(EMPLOYEE_LABELS, int(uid), label)



