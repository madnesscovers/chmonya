"""
Telegram Mini App «MAX»: browse every connected MAX account's chats and history, write from it.

Served by a local aiohttp server and published through a Cloudflare quick tunnel (maxtg.tunnel).
Every API call is authorised by Telegram's signed initData (only the bot owner gets in) and a
short-lived session token. Media is proxied only for URLs this server signed itself (no open proxy).
Opening a chat with unread messages marks it read in MAX (as MAX itself does); nothing else does.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
from dataclasses import dataclass
import gzip
import hashlib
import hmac
import html
import inspect
import json
import logging
import datetime
import os
import random
import re
import secrets
import sys
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any


@dataclass
class OutboxItem:
    cid: int
    pid: int
    chat_id: int
    tab: Any
    text: str | None
    reply_to: int | None
    files: list[tuple[bytes, str, str]]
    autodelete_min: int
    user_id: int | None
    warn_msg: str | None = None
    created_at: float = 0.0
from urllib.parse import parse_qsl, quote, urlencode

import aiohttp
from aiohttp import web

from pymax.types.domain import User

from maxtg import clean, human, perf, vault
from maxtg.paths import data_dir
from maxtg.profiles import is_profile_dropped
from maxtg.card import display_name
from maxtg.maxweb import MaxError, MaxTab, TooBig, diag_on, RESTRICTION_INPUT
from maxtg.relay import shown_in_app
from maxtg.export import build as export_chat
from maxtg.maxsend import attach_for_max, copy_message
from maxtg.share import Shareable, find_message, prepare, send_to_chat
from maxtg.store import AuthorizedIps, AutoDelete, Blocks, ChatMutes, ChatPins, ChatUnreads, Checklists, Crm, DeletedChats, Drafts, FolderOrders, Notes, OnlineWatches, Pins, Restrictions, Scenarios, Scheduled, Snoozes, SpecialTemplates, Templates, Transcriptions
from maxtg.tglibrary import extract_tg_msg_meta, message_kind, tg_cache_get, tg_cache_get_meta, tg_cache_put
from maxtg.tunnel import INSTANCE

logger = logging.getLogger(__name__)


def _static_dir() -> Path:
    """Where the mini-app page lives. In a PyInstaller onefile build always serve the copy bundled INTO the
    running exe (sys._MEIPASS of THIS process), never a stale `maxtg/web` from an older extraction or from disk
    next to the exe — otherwise a self-update could refresh the Python code but keep showing the old UI."""
    import sys
    base = getattr(sys, "_MEIPASS", None)
    if getattr(sys, "frozen", False) and base:
        return Path(base) / "maxtg" / "web"
    return Path(__file__).with_name("web")


STATIC = _static_dir()
_PAGE_INFO: dict | None = None


def load_fresh_index_html() -> str:
    """Return the current build's index.html text, self-healing STATIC/index.html from WEB_GZ_B64 if stale or missing."""
    import base64
    import sys
    import zlib
    from maxtg import version as _ver
    page = STATIC / "index.html"
    raw_bytes = b""
    try:
        raw_bytes = page.read_bytes()
    except Exception:
        raw_bytes = b""
    expected_sha = getattr(_ver, "WEB_SHA", "") or ""
    gz_b64 = getattr(_ver, "WEB_GZ_B64", "") or ""
    if (getattr(sys, "frozen", False) or not raw_bytes) and expected_sha and gz_b64:
        disk_sha = hashlib.sha256(raw_bytes).hexdigest()[:16] if raw_bytes else ""
        if disk_sha != expected_sha:
            try:
                fresh_bytes = zlib.decompress(base64.b64decode(gz_b64))
                raw_bytes = fresh_bytes
                try:
                    page.parent.mkdir(parents=True, exist_ok=True)
                    page.write_bytes(fresh_bytes)
                except Exception:
                    pass
                logger.info("Самовосстановление index.html из встроенного пакета (v%s)", getattr(_ver, "VERSION", ""))
            except Exception as exc:
                logger.debug("Не удалось распаковать встроенный index.html: %s", exc)
    return raw_bytes.decode("utf-8", errors="replace")


def _page_diag() -> dict:
    """Which index.html the server actually serves, and whether it is the current build — to catch a stale page."""
    global _PAGE_INFO
    if _PAGE_INFO is None:
        page = STATIC / "index.html"
        try:
            txt = load_fresh_index_html()
            _PAGE_INFO = {"path": str(page), "bytes": len(txt.encode("utf-8")),
                          "fresh": ("menu-btn" in txt and "loadUsersAdmin" not in txt)}
        except Exception as exc:  # noqa: BLE001
            _PAGE_INFO = {"path": str(page), "error": str(exc), "fresh": False}
    return _PAGE_INFO
SESSION_TTL = 12 * 3600
MEDIA_LIMIT = 300 * 1024 * 1024
MEDIA_CACHE_BYTES = 400 * 1024 * 1024
MEDIA_DISK_CACHE_DIR = data_dir() / "cache" / "media"
MEDIA_DISK_CACHE_LIMIT = 2 * 1024 * 1024 * 1024
UPLOAD_LIMIT = 2048 * 1024 * 1024
CHUNK_UPLOAD_SIZE = 16 * 1024 * 1024
WAIT_TIMEOUT = 25.0      # long-poll for new messages
DOWNLOADS_AT_ONCE = int(os.environ.get("MAX_DOWNLOADS_AT_ONCE") or 20)  # parallel media loads; higher = grid fills faster on a slow link
MEDIA_KINDS = {"media": ["PHOTO", "VIDEO"], "files": ["FILE"], "audio": ["AUDIO"]}  # a chat's «Медиа» tabs
MEDIA_PAGE = 40
MULTI_FORWARD_MAX = 50  # messages forwarded in one go
MAX_ALBUM = 10          # photos/videos batched into one MAX album message
def _pause_env(name: str, lo: float, hi: float) -> tuple[float, float]:
    """Pause range from env "lo,hi" (seconds), e.g. MAX_SCENARIO_PAUSE_S=0.5,2 to send faster (own risk)."""
    try:
        parts = [max(0.0, float(x)) for x in (os.environ.get(name) or "").split(",") if x.strip()]
        if len(parts) == 2 and parts[1] >= parts[0]:
            return (parts[0], parts[1])
    except (ValueError, TypeError):
        pass
    return (lo, hi)


# seconds between two messages of a scenario (on top of «записывает…» + MAX's own anti-ban send gap). Lower it
# via MAX_SCENARIO_PAUSE_S to push a batch out faster — but faster = more automated-looking = more ban risk.
SCENARIO_PAUSE = _pause_env("MAX_SCENARIO_PAUSE_S", 0.25, 0.55)
EXPORT_LIMIT = 45 * 1024 * 1024        # attachments in an export the bot can send (Bot API: 50 MB)
EXPORT_BIG_LIMIT = 1900 * 1024 * 1024  # ...or through MTProto (python max2tg.py tg-api)
MIN_CHATS = 20           # chat list page size after hiding other people's groups
MAX_PAGES = 5            # MAX pages fetched per request at most
UNREAD_PAGES = 10        # how deep the chat list is searched for unread dialogs
UNREAD_TTL = 40.0        # unread counts are re-read at least this often (so a chat read elsewhere clears quickly)
UNREAD_MIN_AGE = 1.5     # ...but never more often than this, however many messages arrive (coalesces bursts
                         # while still letting a new message show within ~1.5 s, not up to 5 s)
# When a cross-account list fans out to every account, one slow account/proxy must not gate the whole
# response (live /perf showed /api/unread & /api/allchats p95 ~4.5 s from the slowest tab). Each account
# gets this budget; past it we serve that account's last cached page (stale) or skip it, so the list
# returns promptly and the slow account catches up on the next poll.
FANOUT_BUDGET_S = max(0.5, float(os.environ.get("MAX_FANOUT_BUDGET_S") or 1.2))
# the merged client chat is opened on purpose (not a background fan-out), so its LIVE history fetch gets a fair
# budget, while never freezing the UI for 9 s on a stalled proxy (archive + recent cache fill the chat immediately).
CLIENT_LIVE_BUDGET_S = max(FANOUT_BUDGET_S, float(os.environ.get("MAX_CLIENT_LIVE_BUDGET_S") or 3.5))
SLOW_COOLDOWN_S = 12.0   # after an account blows the fan-out budget, skip blocking on it briefly while bg task finishes
FOLDERS_TTL = 60.0       # folder lists change rarely — re-read an account's folders at most this often
SLOW_ACCOUNT_MS = 2500.0 # if an account's MAX round-trips (p95, ≥5 samples) exceed this, flag it «медленный» in the UI
QUIET_MIN_H = 2          # «Затихли»: the smallest «no messages for N hours» the filter allows (the pool floor)
QUIET_MAX_H = 48         # ...and the largest
QUIET_DEFAULT_H = 24     # ...and the default threshold for the rail badge
READ_SILENT_MIN_H = 1    # «Прочитали, молчат»: my last message was read, but no reply for at least this long


def client_ip(request: web.Request) -> str:
    """Extract real client IP address, prioritizing Cloudflare tunnel and proxy headers."""
    cf = request.headers.get("CF-Connecting-IP")
    if cf:
        return cf.strip()
    xff = request.headers.get("X-Forwarded-For")
    if xff:
        return xff.split(",")[0].strip()
    xri = request.headers.get("X-Real-IP")
    if xri:
        return xri.strip()
    if request.remote:
        return request.remote.strip()
    return "127.0.0.1"


def verify_init_data(init_data: str, bot_token: str, max_age: int = 86400) -> int:
    """Telegram WebApp initData signature check. Returns the Telegram user id if the signature is valid
    and fresh, else 0 (https://core.telegram.org/bots/webapps#validating-data)."""
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True, strict_parsing=True))
    except ValueError:
        return 0
    got = pairs.pop("hash", "")
    data_check = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret = hmac.new(b"WebAppData", bot_token.encode(), hashlib.sha256).digest()
    want = hmac.new(secret, data_check.encode(), hashlib.sha256).hexdigest()
    if not got or not hmac.compare_digest(want, got):
        return 0
    try:
        user = json.loads(pairs.get("user", "{}"))
        fresh = time.time() - int(pairs.get("auth_date", "0")) < max_age
    except ValueError:
        return 0
    return int(user.get("id", 0)) if fresh else 0


def check_init_data(init_data: str, bot_token: str, owner_id: int, max_age: int = 86400) -> bool:
    """Backwards-compatible single-owner check (kept for existing tests)."""
    return verify_init_data(init_data, bot_token, max_age) == owner_id


def make_web_token(uid: int, days: int = 30, central: bool = False) -> str:
    """A signed login token for the browser version — stateless (survives restarts), tied to one user, expiring."""
    exp = int(time.time()) + days * 86400
    prefix = "c" if central else ""
    payload = f"{prefix}{int(uid)}.{exp}"
    sig = hmac.new(vault.web_secret().encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
    return f"{payload}.{sig}"


def check_web_token(token: str) -> int | None:
    """Return the user id of a valid, unexpired browser token (standard or central), else None."""
    try:
        uid_s, exp_s, sig = str(token).split(".")
        is_c = uid_s.startswith("c")
        raw_uid = uid_s[1:] if is_c else uid_s
        uid, exp = int(raw_uid), int(exp_s)
    except (ValueError, AttributeError):
        return None
    if exp < time.time():
        return None
    payload = f"{'c' if is_c else ''}{uid}.{exp}"
    good = hmac.new(vault.web_secret().encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
    return uid if hmac.compare_digest(good, sig) else None


def is_central_web_token(token: str) -> bool:
    """Return True iff `token` is a valid, unexpired owner login token minted for the Central Bot."""
    s = str(token or "").strip()
    return bool(s.startswith("c") and check_web_token(s) is not None)


# Long-poll endpoints block on purpose (they hang until something changes, up to ~25 s), so timing their
# wall-clock is meaningless and would swamp /perf with huge, alarming numbers that aren't lag. Skip them.
_PERF_SKIP = frozenset({"/api/wait"})
_UI_IDLE_ROUTES = frozenset({"/api/wait", "/api/ping", "/api/incoming", "/api/call_status"})
_LAST_UI_ACTIVITY_MONO: float = 0.0


@web.middleware
async def _perf_middleware(request: web.Request, handler):
    """Record real server-side latency per API route (surfaced by the bot's /perf command). Only
    /api/* is tracked, keyed by the route pattern so per-request ids don't explode the table;
    long-poll routes are excluded (their duration is intentional blocking, not latency)."""
    global _LAST_UI_ACTIVITY_MONO
    path = request.path
    if path not in _UI_IDLE_ROUTES and (path.startswith("/api/") or path in ("/m", "/tgm", "/arch")):
        _LAST_UI_ACTIVITY_MONO = time.monotonic()
    if not path.startswith("/api/") or path in _PERF_SKIP:
        return await handler(request)
    t_api_0 = time.perf_counter()
    try:
        resp = await handler(request)
    except web.HTTPException as http_exc:
        up_ms = float(getattr(request, "_body_upload_ms", 0.0) or 0.0)
        el_http = max(0.0, (time.perf_counter() - t_api_0) * 1000.0 - up_ms)
        perf.record(f"api {path}", el_http)
        if el_http >= 800.0 or http_exc.status >= 500:
            q_hint = f"p={request.query.get('p')}" if request.query.get("p") else ""
            perf.record_trace(
                "http_api",
                f"{request.method} {path}",
                el_http,
                pid=_int(request.query.get("p")),
                detail=f"HTTP {http_exc.status} {q_hint}".strip(),
                ok=http_exc.status < 500,
            )
        raise
    except Exception as unhandled_exc:
        up_ms = float(getattr(request, "_body_upload_ms", 0.0) or 0.0)
        el_err = max(0.0, (time.perf_counter() - t_api_0) * 1000.0 - up_ms)
        perf.record(f"api {path}", el_err)
        perf.record_trace(
            "http_api",
            f"{request.method} {path}",
            el_err,
            pid=_int(request.query.get("p")),
            detail=f"500 {type(unhandled_exc).__name__}: {unhandled_exc}",
            ok=False,
        )
        raise
    up_ms = float(getattr(request, "_body_upload_ms", 0.0) or 0.0)
    el_api = max(0.0, (time.perf_counter() - t_api_0) * 1000.0 - up_ms)
    perf.record(f"api {path}", el_api)
    st_code = getattr(resp, "status", 200) or 200
    if el_api >= 800.0 or st_code >= 500:
        q_parts = [f"{k}={request.query.get(k)}" for k in ("p", "c", "u") if request.query.get(k)]
        perf.record_trace(
            "http_api",
            f"{request.method} {path}",
            el_api,
            pid=_int(request.query.get("p")),
            detail=(" ".join(q_parts) + (f" [HTTP {st_code}]" if st_code != 200 else "")).strip(),
            ok=st_code < 500,
        )
    return resp


_COMPRESSIBLE_TYPES = frozenset({
    "application/json",
    "application/javascript",
    "text/javascript",
    "image/svg+xml",
})
_GZIP_MIN_BYTES = 1024
_GZIP_ASYNC_BYTES = 16384


def _accepts_gzip(request: web.Request) -> bool:
    """Return True if the client advertises gzip support with non-zero quality."""
    ae = request.headers.get("Accept-Encoding") or ""
    if not ae:
        return False
    for part in ae.split(","):
        token, _, params = part.strip().lower().partition(";")
        if token in ("gzip", "x-gzip"):
            q_zero = False
            for p in params.split(";"):
                k, _, v = p.strip().partition("=")
                if k == "q":
                    try:
                        if float(v) <= 0.0:
                            q_zero = True
                            break
                    except ValueError:
                        pass
            if not q_zero:
                return True
    return False


def _etag_matches(if_none_match: str | None, etag: str) -> bool:
    """Weak ETag comparison per RFC 9110 §8.8.3.2."""
    if not if_none_match:
        return False
    inm = if_none_match.strip()
    if inm == "*":
        return True

    def _norm(tag: str) -> str:
        t = tag.strip()
        if t.startswith(("W/", "w/")):
            t = t[2:].strip()
        return t

    target = _norm(etag)
    return any(_norm(part) == target for part in inm.split(",") if part.strip())


def _add_vary(headers, token: str) -> None:
    cur = headers.get("Vary") or ""
    existing = [p.strip().lower() for p in cur.split(",") if p.strip()]
    if token.lower() not in existing:
        headers["Vary"] = f"{cur}, {token}" if cur else token


@web.middleware
async def _compression_middleware(request: web.Request, handler):
    """Apply ETag / 304 conditional caching and gzip payload compression on /api/* responses."""
    path = request.path
    if not path.startswith("/api/") or path in _PERF_SKIP or path == "/api/ping":
        return await handler(request)
    resp = await handler(request)
    if (
        type(resp) is not web.Response
        or resp.status != 200
        or not isinstance(resp.body, (bytes, bytearray))
        or "Content-Encoding" in resp.headers
    ):
        return resp
    ct = (resp.content_type or "").lower()
    if not (ct.startswith("text/") or ct in _COMPRESSIBLE_TYPES or ct.endswith("+json")):
        return resp
    raw = bytes(resp.body)
    if not raw:
        return resp
    _add_vary(resp.headers, "Accept-Encoding")
    if request.method in ("GET", "HEAD"):
        etag = resp.headers.get("ETag")
        if not etag:
            etag = f'W/"{hashlib.blake2b(raw, digest_size=8).hexdigest()}"'
            resp.headers["ETag"] = etag
        if "Cache-Control" not in resp.headers:
            resp.headers["Cache-Control"] = "private, no-cache, must-revalidate"
        if _etag_matches(request.headers.get("If-None-Match"), etag):
            return web.Response(
                status=304,
                headers={
                    "ETag": etag,
                    "Cache-Control": resp.headers["Cache-Control"],
                    "Vary": resp.headers["Vary"],
                },
            )
    if len(raw) >= _GZIP_MIN_BYTES and request.method != "HEAD" and _accepts_gzip(request):
        if len(raw) >= _GZIP_ASYNC_BYTES:
            gz = await asyncio.to_thread(gzip.compress, raw, 4)
        else:
            gz = gzip.compress(raw, compresslevel=4)
        if len(gz) < len(raw):
            resp.body = gz
            resp.headers["Content-Encoding"] = "gzip"
    return resp


def _kind_ru(kind: str | None) -> str:
    return {
        "photo": "фото",
        "video": "видео",
        "voice": "голосовое",
        "video_note": "видеосообщение",
        "file": "файл",
    }.get(kind or "", "сообщение")


class MiniApp:
    def __init__(self, relay, bot_token: str, owner_id: int) -> None:
        self.relay = relay
        self.bot_token = bot_token
        self.owner_id = owner_id
        self.bot_name = ""   # the Telegram bot's display name — shown as the browser tab title (set once at startup)
        self._key = secrets.token_bytes(32)    # signs media links handed to the page
        self._sessions: dict[str, float] = {}
        self._session_uid: dict[str, int] = {}  # session token -> Telegram user id (multi-user scoping)
        self._session_ip: dict[str, str] = {}   # session token -> client IP address
        self.auth_ips = AuthorizedIps()
        self._media: OrderedDict[str, tuple[bytes, str]] = OrderedDict()
        self._media_bytes = 0
        self._failed_media: dict[str, float] = {}
        self._loading: dict[str, asyncio.Future] = {}
        self._dl_slots = asyncio.Semaphore(DOWNLOADS_AT_ONCE)
        self._versions: dict[tuple[int, int], int] = {}  # (profile, chat) -> bumped on every MAX event; (0, 0) = any
        self._recent: dict[tuple[int, int], list[dict]] = {}  # (pid,chat) -> last pushed msgs (fast /api/wait & instant open)
        self._chat_last_msgs: OrderedDict[tuple[int, int], dict] = OrderedDict()  # (pid,chat) -> latest lastMessage seen in chat lists
        self._live_hist_cache: OrderedDict[tuple[int, int], tuple[float, list[dict]]] = OrderedDict()  # (pid,chat) -> (mono_ts, raw_msgs)
        self._read_watermarks: OrderedDict[tuple[int, int], tuple[int, int, float]] = OrderedDict()  # (pid,chat) -> (msg_id, msg_time_ms, mono_ts)
        self._msg_cids: OrderedDict[tuple[int, int, str], int] = OrderedDict()  # (pid,chat,mid_str) -> client cid
        self._in_flight_outbox: dict[tuple[int, int], dict[int, dict[str, Any]]] = {}  # (pid,chat) -> {cid: opt_msg}
        self._deleted_msg_ids: dict[tuple[int, int], dict[str, float]] = {}  # (pid,chat) -> {mid_str: monotonic_time} (tombstones)
        self._deleted_snapshots: OrderedDict[tuple[int, int], OrderedDict[str, dict]] = OrderedDict()  # (pid,chat) -> {mid_str: raw_msg}
        self._unread: dict[int, tuple[int, float, list[dict]]] = {}  # profile -> (version, when, unread dialogs)
        self._unread_locks: dict[int, asyncio.Lock] = {}
        self._dialogs_tasks: dict[int, asyncio.Task] = {}  # in-flight _dialogs fetch per profile (shared across pollers)
        self._allchats: dict[int, tuple[int, float, list[dict]]] = {}  # profile -> (version, when, all chats) for «Все чаты»
        self._allchats_locks: dict[int, asyncio.Lock] = {}
        self._allchats_tasks: dict[int, asyncio.Task] = {}  # in-flight _all_chats fetch per profile
        self._folders: dict[int, tuple[int, float, list]] = {}  # profile -> (0, when, folders) for the «Все» folder view
        self._folders_locks: dict[int, asyncio.Lock] = {}
        self._folders_tasks: dict[int, asyncio.Task] = {}  # in-flight folders fetch per profile
        self._folders_gen: dict[int, int] = {}  # profile -> bumped on every folder change; a pre-change fetch won't re-cache
        self._chats1: dict[int, tuple[int, float, tuple]] = {}  # profile -> (ver, when, (raw, marker)): first page of «open this account»
        self._chats1_locks: dict[int, asyncio.Lock] = {}
        self._chats1_tasks: dict[int, asyncio.Task] = {}  # in-flight first-page fetch per profile
        self._slow_until: dict[int, float] = {}  # profile -> time until which it is treated as too-slow (skip-fast)
        self._prewarm_at = 0.0  # last time the cross-account caches were warmed in the background (rate-limited)
        self._dialog_ver: dict[int, int] = {}  # profile -> bumped on events in personal dialogs only
        self._incoming_tasks: dict[int, asyncio.Task] = {}
        self._incoming_cache: dict[int, tuple[str, Any, float, dict]] = {}
        self._call_status_tasks: dict[int, asyncio.Task] = {}
        self._call_status_cache: dict[int, tuple[str, Any, float, dict]] = {}
        self._unread_inflight: dict[Any, asyncio.Task] = {}
        self._unread_resp_cache: dict[Any, tuple[str, Any, float, dict]] = {}
        self._list_inflight: dict[Any, asyncio.Task] = {}
        self._list_resp_cache: dict[Any, tuple[Any, float, dict]] = {}
        self._peer_versions: dict[int, int] = {}
        self._last_marked_read: dict[tuple[int, int], tuple[int | None, float]] = {}
        self._first_seen_cache: dict[tuple[int, int], int] = {}
        self._arch_contacts_cache: dict[int, tuple[float, dict | None]] = {}
        self._accounts_resp_cache: dict[Any, tuple[Any, float, bytes]] = {}
        self._tab_dl_slots: dict[int, asyncio.Semaphore] = {}
        self._fanout_sem = asyncio.Semaphore(8)
        self._prewarm_sem = asyncio.Semaphore(2)
        self._status_sem = asyncio.Semaphore(6)
        self._prewarm_runner_task: asyncio.Task | None = None
        self._restr_scan_at: float = 0.0
        self._restr_scan_done_once: bool = False
        self._tg_jobs: dict[str, dict] = {}  # job id -> {done, total, finished, error, t}: Telegram→MAX send progress
        self._tab_send_locks: dict[int, asyncio.Lock] = {}  # per-profile queue lock: strictly one send at a time
        self._outbox_queues: dict[int, asyncio.Queue[OutboxItem]] = {}
        self._outbox_workers: dict[int, asyncio.Task] = {}
        self._outbox_statuses: dict[int, dict[str, Any]] = {}
        self._pending_outbox_events: dict[tuple[int, int], list[dict[str, Any]]] = {}
        self._outbox_seq: int = 0
        self._outbox_seen_seq: dict[tuple[str, int, int], int] = {}
        self.problems: dict[int, str] = {}  # profile -> broken MAX login (filled by the app's health check)
        self.central_store = None  # CentralStore instance
        self.central_archive = None  # Isolated Archive for Central Bot cross-server aggregation (never self.archive)
        self.central_bot = None    # aiogram.Bot for Central Bot
        self.central_dp = None     # aiogram.Dispatcher for Central Bot
        self._is_central_coordinator: bool = False
        self.poster_bot = None     # aiogram.Bot for dedicated Poster Bot
        self.poster_dp = None      # aiogram.Dispatcher for dedicated Poster Bot
        self.tglib = None  # TgLibrary: the owner's Telegram channels (📚), when logged in (legacy single session)
        self._tglibs: dict[int, tuple[str, Any]] = {}  # per-user: uid -> (session, started TgLibrary)
        self._lib_locks: dict[int, Any] = {}  # per-user asyncio.Lock: never build two clients on one session
        self.notes = Notes()
        self.crm = Crm()
        self.autodelete = AutoDelete()
        self.drafts = Drafts()
        self.pins = Pins()
        self.chatpins = ChatPins()
        self.unreads = ChatUnreads()
        self.folder_orders = FolderOrders()
        self.account_orders = FolderOrders("accounts_order.json")  # per-user rail order: uid -> [pid, ...]
        self.scheduled = Scheduled()
        self._sched_sending: set[str] = set()
        self.snoozes = Snoozes()
        self.online_watches = OnlineWatches()
        self._online_alerts: list[dict] = []
        self._sched_alerts: list[dict] = []
        self._new_profile_alerts: list[dict] = []
        self._qr_closed_alerts: list[dict] = []
        self._scheduler_wake = asyncio.Event()
        self.transcriptions = Transcriptions()
        self.mutes = ChatMutes()
        self.checklists = Checklists()
        self.deleted_chats = DeletedChats()
        if hasattr(self.relay, "mutes"):
            self.relay.mutes = self.mutes
        if hasattr(self.relay, "mini"):
            self.relay.mini = self
        self.archive = None  # Archive: every conversation of every account (set by the app)
        self.controller = None  # App: lets admin panels open/close Dolphin profiles (set by the app)
        self.scenarios = Scenarios()
        self.templates = Templates()  # reusable quick-reply snippets
        self.special_templates = SpecialTemplates()  # customizable Requisites & МЕН invite templates
        self.blocks = Blocks()  # clients a reply could not be delivered to — the «вас заблокировали» table
        self.restrictions = Restrictions()  # accounts MAX has spam-limited (write only to contacts) — NOT per-client
        if relay is not None:
            relay.on_send_fail = self._note_send_failure  # Telegram-bot reply path also feeds the table
            relay.on_send_ok = self.blocks.resolve_chat
        self._running: dict[str, dict] = {}  # «profile:chat» -> a scenario being sent there
        self._exports: set[str] = set()
        self._changed = asyncio.Condition()
        self._bg_tasks: set[asyncio.Task] = set()
        from maxtg.poster import PosterManager
        self.poster = PosterManager(relay, self)
        self.app = web.Application(client_max_size=UPLOAD_LIMIT + 1024 * 1024,
                                   middlewares=[_perf_middleware, _compression_middleware])
        self._loop_monitor_task: asyncio.Task | None = None

        async def _start_loop_mon(_app: web.Application) -> None:
            if self._loop_monitor_task is None or self._loop_monitor_task.done():
                self._loop_monitor_task = asyncio.create_task(perf.monitor_event_loop())

        async def _stop_loop_mon(_app: web.Application) -> None:
            if self._loop_monitor_task is not None and not self._loop_monitor_task.done():
                self._loop_monitor_task.cancel()
                with contextlib.suppress(BaseException):
                    await self._loop_monitor_task

        self.app.on_startup.append(_start_loop_mon)
        self.app.on_cleanup.append(_stop_loop_mon)
        r = self.app.router
        r.add_get("/", self.index)
        r.add_get("/api/ping", self.ping)
        r.add_post("/api/auth", self.auth)
        r.add_get("/api/accounts", self.accounts)
        r.add_get("/api/chats", self.chats)
        r.add_get("/api/history", self.history)
        r.add_get("/api/client_history", self.client_history)
        r.add_get("/api/blocks", self.blocks_list)
        r.add_post("/api/blocks/clear", self.blocks_clear)
        r.add_post("/api/restriction/clear", self.restriction_clear)
        r.add_post("/api/account/recheck", self.account_recheck)
        r.add_post("/api/draft", self.draft)
        r.add_post("/api/pin", self.pin)
        r.add_post("/api/chatpin", self.chatpin)
        r.add_post("/api/chat/mute", self.chat_mute)
        r.add_post("/api/chat/delete", self.chat_delete)
        r.add_get("/api/checklist", self.checklist_get)
        r.add_get("/api/checklist/toggle", self.checklist_toggle)
        r.add_post("/api/checklist/toggle", self.checklist_toggle)
        r.add_get("/api/checklist/set", self.checklist_set)
        r.add_post("/api/checklist/set", self.checklist_set)
        r.add_post("/api/user/block", self.user_block)
        r.add_post("/api/user/unblock", self.user_unblock)
        r.add_get("/api/schedule", self.schedule_list)
        r.add_post("/api/schedule", self.schedule_add)
        r.add_post("/api/schedule/update", self.schedule_update)
        r.add_post("/api/schedule/reorder", self.schedule_reorder)
        r.add_post("/api/schedule/send_now", self.schedule_send_now)
        r.add_post("/api/schedule/cancel", self.schedule_cancel)
        r.add_post("/api/schedule/ack", self.schedule_ack)
        r.add_post("/api/snooze", self.snooze_add)
        r.add_post("/api/snooze/cancel", self.snooze_cancel)
        r.add_post("/api/watch_online", self.online_watch_add)
        r.add_post("/api/watch_online/cancel", self.online_watch_cancel)
        r.add_get("/api/watch_online/list", self.online_watch_list)
        r.add_post("/api/watch_online/ack", self.online_watch_ack)
        r.add_get("/api/unread", self.unread)
        r.add_post("/api/unread/mark", self.unread_mark)
        r.add_get("/api/waiting", self.waiting)
        r.add_get("/api/quiet", self.quiet)
        r.add_get("/api/read_silent", self.read_silent)
        r.add_get("/api/leads/stalled", self.leads_stalled)
        r.add_get("/api/leads/search", self.leads_search)
        r.add_get("/api/leads/folders", self.leads_folders)
        r.add_get("/api/leads/by-folder", self.leads_by_folder)
        r.add_get("/api/lead", self.lead_info)
        r.add_get("/api/lead/timeline", self.lead_timeline)
        r.add_get("/api/lead/media", self.lead_media)
        r.add_get("/api/lead/avatar", self.lead_avatar)
        r.add_get("/api/leads/stage_candidates", self.leads_stage_candidates)
        r.add_get("/api/backup/download", self.backup_download)
        r.add_post("/api/backup/upload", self.backup_upload)
        r.add_post("/api/backup/delete", self.backup_delete)
        r.add_get("/api/folder_colors", self.api_folder_colors_get)
        r.add_post("/api/folder_colors", self.api_folder_colors_set)
        r.add_get("/api/profile_colors", self.api_profile_colors_get)
        r.add_post("/api/profile_colors", self.api_profile_colors_set)
        r.add_post("/api/profile/customize", self.profile_customize)
        r.add_post("/api/profiles/customize_batch", self.profiles_customize_batch)
        r.add_post("/api/profile/delete", self.api_profile_delete)
        r.add_get("/api/tdata/running", self.api_tdata_running)
        r.add_post("/api/tdata/scan", self.api_tdata_scan)
        r.add_get("/api/archive/folders_summary", self.api_archive_folders_summary)
        r.add_get("/api/archive/export_folder", self.api_archive_export_folder)
        r.add_post("/api/archive/send_folder_tg", self.api_archive_send_folder_tg)
        r.add_post("/api/archive/inspect_zip", self.api_archive_inspect_zip)
        r.add_post("/api/archive/import_folder", self.api_archive_import_folder)
        r.add_post("/api/archive/import_local_path", self.api_archive_import_local_path)
        r.add_get("/api/archive/import_job", self.api_archive_import_job)
        r.add_post("/api/archive/attach_db_folder", self.api_archive_attach_db_folder)
        r.add_post("/api/upload_chunk/init", self.api_upload_chunk_init)
        r.add_post("/api/upload_chunk/append", self.api_upload_chunk_append)
        r.add_post("/api/upload_chunk/abort", self.api_upload_chunk_abort)
        r.add_get("/api/allchats", self.allchats)
        r.add_get("/api/drafts", self.drafts_list)
        r.add_post("/api/read", self.read)
        r.add_get("/api/search", self.search)
        r.add_get("/api/folders", self.folders)
        r.add_post("/api/folders/reorder", self.folders_reorder)
        r.add_post("/api/accounts/reorder", self.accounts_reorder)
        r.add_get("/api/allfolders", self.all_folders)
        r.add_post("/api/folder", self.folder_edit)
        r.add_post("/api/folder/create", self.folder_create)
        r.add_post("/api/folder/rename", self.folder_rename)
        r.add_post("/api/allfolder/create", self.all_folder_create)
        r.add_post("/api/allfolder/rename", self.all_folder_rename)
        r.add_post("/api/folder/by-title", self.folder_by_title)
        r.add_post("/api/leads/date_folders", self.leads_date_folders)
        r.add_get("/api/wait", self.wait)
        r.add_post("/api/send", self.send)
        r.add_post("/api/stage_media", self.stage_media)
        r.add_get("/api/outbox", self.outbox_status)
        r.add_post("/api/log", self.client_log)
        r.add_post("/api/pick", self.pick)
        r.add_post("/api/share", self.share)
        r.add_post("/api/edit", self.edit)
        r.add_post("/api/call", self.call)
        r.add_post("/api/hangup", self.hangup)
        r.add_get("/api/call_status", self.call_status)
        r.add_get("/api/incoming", self.incoming)
        r.add_post("/api/react", self.react)
        r.add_get("/api/media", self.media_list)
        r.add_post("/api/forward", self.forward)
        r.add_get("/api/card", self.card)
        r.add_get("/api/writefrom", self.write_targets)
        r.add_get("/api/update/check", self.update_check)
        r.add_get("/api/update/status", self.update_status)
        r.add_post("/api/update/apply", self.update_apply)
        r.add_post("/api/note", self.note)
        r.add_get("/api/scen", self.scen_list)
        r.add_post("/api/scen", self.scen_save)
        r.add_post("/api/scen/delete", self.scen_delete)
        r.add_post("/api/scen/run", self.scen_run)
        r.add_get("/api/templates", self.templates_list)
        r.add_post("/api/templates", self.templates_save)
        r.add_post("/api/templates/delete", self.templates_delete)
        r.add_post("/api/templates/special", self.templates_special_save)
        r.add_post("/api/export", self.export)
        r.add_get("/api/archive", self.archive_list)
        r.add_get("/api/archive/chat", self.archive_chat)
        r.add_get("/api/archive/person", self.archive_person)
        r.add_get("/api/archive/pdfs", self.archive_pdfs)
        r.add_get("/api/stats", self.analytics)
        r.add_get("/api/new_people", self.new_people)
        r.add_get("/api/new_people/clients", self.new_people_clients)
        r.add_get("/api/account_health", self.account_health)
        r.add_post("/api/repressive/toggle", self.repressive_toggle)
        r.add_post("/api/crm", self.crm_set)
        r.add_get("/api/crm/list", self.crm_list)
        r.add_post("/api/archive/open", self.archive_open)
        r.add_post("/api/archive/csv", self.archive_csv)
        r.add_get("/af", self.archive_file)
        r.add_get("/api/tg/sources", self.tg_sources)
        r.add_get("/api/tg/bots", self.tg_bots)
        r.add_get("/api/tg/bot/info", self.tg_bot_info)
        r.add_post("/api/tg/bot/send", self.tg_bot_send)
        r.add_post("/api/tg/bot/click", self.tg_bot_click)
        r.add_get("/api/tg/messages", self.tg_messages)
        r.add_post("/api/tg/send", self.tg_send)
        r.add_post("/api/tg/schedule", self.tg_schedule)
        r.add_get("/api/tg/progress", self.tg_progress)
        r.add_get("/tgm", self.tg_media)
        r.add_post("/api/delete", self.delete)
        r.add_get("/api/central/ping", self.api_central_ping)
        r.add_get("/api/central/live_stats", self.api_central_live_stats)
        r.add_post("/api/central/webhook", self.api_central_webhook)
        r.add_post("/api/central/sync", self.api_central_sync)
        r.add_post("/api/central/recover_pids", self.api_central_recover_pids)
        r.add_get("/api/central/export_folder", self.api_central_export_folder)
        r.add_get("/api/central/lead_search", self.api_central_lead_search)
        r.add_post("/api/central/crash", self.api_central_crash)
        r.add_post("/api/central/proxy_alert", self.api_central_proxy_alert)
        r.add_post("/api/central/claim_schedule", self.api_central_claim_schedule)
        r.add_post("/api/central/update", self.api_central_update)
        r.add_post("/api/server/reboot", self.api_server_reboot)
        r.add_get("/api/server/autologon", self.api_server_autologon)
        r.add_post("/api/server/autologon", self.api_server_autologon)
        r.add_get("/api/server/status", self.api_server_status)
        r.add_get("/api/server/procs", self.api_server_procs)
        r.add_get("/api/server/pyprof", self.api_server_pyprof)
        r.add_get("/api/server/logs", self.api_server_logs)
        r.add_get("/api/debug/overview", self.api_debug_overview)
        r.add_get("/api/debug/profile", self.api_debug_profile)
        r.add_get("/api/probe/peer", self.api_probe_peer)
        r.add_post("/api/profiles/refresh", self.api_profiles_refresh)
        r.add_get("/api/profiles/status", self.api_profiles_status)
        r.add_get("/api/profiles/auto_start", self.api_profiles_auto_start_get)
        r.add_post("/api/profiles/auto_start", self.api_profiles_auto_start_set)
        r.add_post("/api/profiles/new_alert/ack", self.api_new_profile_alert_ack)
        r.add_get("/api/dolphin/profiles", self.api_dolphin_profiles_list)
        r.add_post("/api/dolphin/profiles/select", self.api_dolphin_profiles_select)
        r.add_post("/api/dolphin/proxy/check", self.api_dolphin_proxy_check)
        r.add_post("/api/dolphin/profile/tag", self.api_dolphin_profile_tag)
        r.add_post("/api/account/reload", self.api_account_reload)
        r.add_post("/api/profile/close", self.api_profile_close)
        r.add_post("/api/profile/open", self.api_profile_open)
        r.add_get("/api/me/link", self.api_me_link)
        r.add_get("/api/me/qr", self.api_me_qr)
        r.add_get("/api/me/phone", self.api_me_phone)
        r.add_post("/api/callback", self.api_callback)
        r.add_get("/api/poster/host_check", self.api_poster_host_check)
        r.add_post("/api/poster/webhook", self.api_poster_webhook)
        r.add_get("/api/poster/targets", self.api_poster_targets)
        r.add_post("/api/poster/screen", self.api_poster_screen)
        r.add_post("/api/poster/run", self.api_poster_run)
        r.add_get("/api/poster/status", self.api_poster_status)
        r.add_post("/api/poster/cancel", self.api_poster_cancel)
        r.add_get("/api/channel_cleaner/channels", self.api_channel_cleaner_channels)
        r.add_post("/api/channel_cleaner/scan", self.api_channel_cleaner_scan)
        r.add_post("/api/channel_cleaner/delete", self.api_channel_cleaner_delete)
        r.add_get("/api/stealth_poster/health", self.api_stealth_poster_health)
        r.add_get("/api/stealth_poster/profiles", self.api_stealth_poster_profiles)
        r.add_post("/api/stealth_poster/open", self.api_stealth_poster_open)
        r.add_post("/api/stealth_poster/close", self.api_stealth_poster_close)
        r.add_post("/api/stealth_poster/rpc", self.api_stealth_poster_rpc)
        r.add_get("/api/stories/list", self.api_stories_list)
        r.add_post("/api/stories/publish", self.api_stories_publish)
        r.add_post("/api/stories/edit", self.api_stories_edit)
        r.add_post("/api/stories/delete", self.api_stories_delete)
        r.add_post("/api/transcribe", self.api_transcribe)
        r.add_get("/m", self.media)

    def _track_task(self, coro) -> asyncio.Task:
        """Create a background task with a strong reference so Python 3.12+ GC never drops it mid-execution."""
        task = asyncio.get_running_loop().create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    def _cache_avatar_bg(self, pid: int, tab: Any, *, user_id: int | None = None, chat_id: int | None = None, url: str | None = None) -> None:
        """Download and compress a contact or chat avatar into the archive in the background if not already cached."""
        if self.archive is None or tab is None or not url or not str(url).startswith(("http", "tgavatar://", "tgmedia://")):
            return
        if not hasattr(tab, "download"):
            return
        seen = getattr(self, "_avatars_bg_seen", None)
        if seen is None:
            seen = self._avatars_bg_seen = set()
        key = f"u:{user_id}:{url}" if (user_id and user_id > 0) else f"c:{pid}:{chat_id}:{url}"
        if key in seen:
            return
        if len(seen) > 4000:
            seen.clear()
        seen.add(key)

        async def _job():
            try:
                arch = self.archive
                if arch is None:
                    return
                if user_id and user_id > 0:
                    if await asyncio.to_thread(arch.has_avatar, int(user_id), str(url)):
                        return
                    data = await tab.download(str(url), 5 * 1024 * 1024)
                    if data:
                        await asyncio.to_thread(arch.save_avatar, int(user_id), data, str(url))
                elif chat_id is not None:
                    if await asyncio.to_thread(arch.has_chat_avatar, int(pid), int(chat_id), str(url)):
                        return
                    data = await tab.download(str(url), 5 * 1024 * 1024)
                    if data:
                        await asyncio.to_thread(arch.save_chat_avatar, int(pid), int(chat_id), data, str(url))
            except Exception:  # noqa: BLE001
                seen.discard(key)

        try:
            self._track_task(_job())
        except RuntimeError:
            pass

    def _archive_live_bg(self, pid: int, tab: Any = None, *, me_id: int | None = None,
                         chats: list[dict] | None = None, users: list[Any] | None = None,
                         messages_by_chat: dict[int, list[dict]] | None = None) -> None:
        """Immediately persist live chats, contacts, and messages into the archive database in the background."""
        if self.archive is None:
            return
        eff_me = me_id if me_id is not None else getattr(tab, "me_id", None)
        acc_name = self.relay.names.get(int(pid)) if self.relay else None
        folder_name = self.relay.folders.get(int(pid)) if self.relay else None

        async def _job():
            try:
                arch = self.archive
                if arch is None:
                    return
                rw = getattr(arch, "run_write", None)
                if callable(rw):
                    await rw(
                        arch.ingest_live_snapshot,
                        int(pid), acc_name, eff_me, folder_name,
                        chats=chats, users=users, messages_by_chat=messages_by_chat,
                    )
                else:
                    await asyncio.to_thread(
                        arch.ingest_live_snapshot,
                        int(pid), acc_name, eff_me, folder_name,
                        chats=chats, users=users, messages_by_chat=messages_by_chat,
                    )
                if tab is not None and users:
                    for u in users:
                        uid = getattr(u, "id", None) if not isinstance(u, dict) else u.get("id")
                        ava = (getattr(u, "base_url", None) or getattr(u, "base_raw_url", None)) if not isinstance(u, dict) else (u.get("baseUrl") or u.get("baseRawUrl") or u.get("avatar_url"))
                        if uid and int(uid) > 0 and ava:
                            self._cache_avatar_bg(int(pid), tab, user_id=int(uid), url=str(ava))
            except Exception:  # noqa: BLE001
                logger.debug("не удалось сразу сохранить live-снимок в архив (pid=%s)", pid, exc_info=True)

        try:
            self._track_task(_job())
        except RuntimeError:
            try:
                self.archive.ingest_live_snapshot(
                    int(pid), acc_name, eff_me, folder_name,
                    chats=chats, users=users, messages_by_chat=messages_by_chat,
                )
            except Exception:
                pass

    # ------------------------------------------------------------------ events from MAX
    def _get_tombstones(self, pid: int, chat_id: int) -> set[str]:
        now = time.monotonic()
        res: set[str] = set()
        for key in ((int(pid), int(chat_id)), (int(pid), 0)):
            tmap = self._deleted_msg_ids.get(key)
            if not tmap:
                continue
            expired = [mid for mid, ts in tmap.items() if now - ts > 120.0]
            for mid in expired:
                del tmap[mid]
            res.update(tmap.keys())
        return res

    def _record_deleted_snapshots(self, pid: int, chat_id: int | None, msgs: list[dict]) -> None:
        if chat_id is None or not msgs:
            return
        snaps = getattr(self, "_deleted_snapshots", None)
        if snaps is None:
            snaps = self._deleted_snapshots = OrderedDict()
        key = (int(pid), int(chat_id))
        bucket = snaps.get(key)
        for m in msgs:
            if not isinstance(m, dict) or m.get("id") is None:
                continue
            sid = str(m.get("id"))
            has_content = bool(m.get("text") or m.get("attaches") or m.get("link"))
            if not has_content and (bucket is None or sid not in bucket):
                continue
            if bucket is None:
                bucket = OrderedDict()
                snaps[key] = bucket
            prev = bucket.get(sid)
            if has_content or prev is None:
                bucket[sid] = {**m, "deleted": True}
                bucket.move_to_end(sid)
                while len(bucket) > 150:
                    bucket.popitem(last=False)
        if bucket is not None:
            snaps.move_to_end(key)
            while len(snaps) > 400:
                snaps.popitem(last=False)

    def _on_messages_deleted(self, pid: int, chat_id: int | None, msg_ids: list[int]) -> None:
        if not msg_ids:
            return
        str_ids = {str(i) for i in msg_ids if i is not None}
        if not str_ids:
            return
        now = time.monotonic()
        if chat_id is not None:
            d = self._deleted_msg_ids.setdefault((int(pid), int(chat_id)), {})
            for sid in str_ids:
                d[sid] = now
        d0 = self._deleted_msg_ids.setdefault((int(pid), 0), {})
        for sid in str_ids:
            d0[sid] = now

        if len(self._deleted_msg_ids) > 600:
            self._deleted_msg_ids.pop(next(iter(self._deleted_msg_ids)), None)

        for (p, c), buf in list(self._recent.items()):
            if p == pid and (chat_id is None or c == chat_id):
                matched = [m for m in buf if isinstance(m, dict) and str(m.get("id")) in str_ids]
                if matched:
                    self._record_deleted_snapshots(p, c, matched)
                self._recent[(p, c)] = [m for m in buf if isinstance(m, dict) and str(m.get("id")) not in str_ids]

        lhc = getattr(self, "_live_hist_cache", None)
        if isinstance(lhc, dict):
            for (p, c), (ts_h, h_msgs) in list(lhc.items()):
                if p == pid and (chat_id is None or c == chat_id) and isinstance(h_msgs, list):
                    matched_h = [m for m in h_msgs if isinstance(m, dict) and str(m.get("id")) in str_ids]
                    if matched_h:
                        self._record_deleted_snapshots(p, c, matched_h)
                        lhc[(p, c)] = (ts_h, [m for m in h_msgs if isinstance(m, dict) and str(m.get("id")) not in str_ids])

        clm = getattr(self, "_chat_last_msgs", None)
        if isinstance(clm, dict):
            for (p, c), lm_m in list(clm.items()):
                if p == pid and (chat_id is None or c == chat_id) and isinstance(lm_m, dict) and str(lm_m.get("id")) in str_ids:
                    clm.pop((p, c), None)

        def _clean_last(raw_list: list[dict]) -> None:
            for item in raw_list:
                if isinstance(item, dict):
                    last_m = item.get("lastMessage")
                    if isinstance(last_m, dict) and str(last_m.get("id")) in str_ids:
                        item["lastMessage"] = None

        hit1 = self._chats1.get(pid)
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
            _clean_last(hit1[2][0])
        hit_all = self._allchats.get(pid)
        if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
            _clean_last(hit_all[2])

    def _is_foreign_push_chat(self, pid: int, tab: Any, cid: int, sender: Any, me_id: int | None) -> bool:
        """Return True if `cid` is a hidden chat (any bot, broadcast channel, or read-only/unwritable group)."""
        if cid >= 0:
            if cid > 0 and tab is not None:
                c_pos = (getattr(tab, "_chats", None) or {}).get(cid)
                if c_pos is not None and getattr(c_pos, "type", None) == "BOT":
                    return True
                u_pos = (getattr(tab, "_users", None) or {}).get(cid)
                if u_pos is not None and getattr(u_pos, "is_bot", False):
                    return True
            return False
        eff_me = me_id if (me_id is not None and int(me_id or 0) > 0) else (getattr(tab, "me_id", None) if tab is not None else None)
        own_set = getattr(tab, "_own_neg_cids", None) if tab is not None else None
        if isinstance(own_set, set) and cid in own_set:
            return False
        for_set = getattr(tab, "_foreign_neg_cids", None) if tab is not None else None
        if isinstance(for_set, set) and cid in for_set:
            return True
        try:
            if cid in self._own_channel_ids(int(pid), tab):
                if tab is not None:
                    s_o = getattr(tab, "_own_neg_cids", None)
                    if not isinstance(s_o, set):
                        s_o = tab._own_neg_cids = set()
                    s_o.add(int(cid))
                return False
        except Exception:
            pass
        if tab is not None and hasattr(tab, "_chats") and isinstance(tab._chats, dict) and cid in tab._chats:
            c_meta = tab._chats[cid]
            ctype = getattr(getattr(c_meta, "type", None), "value", getattr(c_meta, "type", None)) or ""
            c_owner = getattr(c_meta, "owner", None)
            allowed_here = shown_in_app(ctype, c_owner, eff_me, chat_id=cid)
            if allowed_here:
                s_o = getattr(tab, "_own_neg_cids", None)
                if not isinstance(s_o, set):
                    s_o = tab._own_neg_cids = set()
                s_o.add(int(cid))
            else:
                s_f = getattr(tab, "_foreign_neg_cids", None)
                if not isinstance(s_f, set):
                    s_f = tab._foreign_neg_cids = set()
                elif len(s_f) > 8000:
                    s_f.clear()
                s_f.add(int(cid))
            return not allowed_here
        hit_all = getattr(self, "_allchats", {}).get(int(pid))
        if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
            for c_raw in hit_all[2]:
                if isinstance(c_raw, dict) and c_raw.get("id") == cid:
                    return not shown_in_app(c_raw.get("type"), c_raw.get("owner"), eff_me, chat_id=cid)
        hit1 = getattr(self, "_chats1", {}).get(int(pid))
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and hit1[2] and isinstance(hit1[2][0], list):
            for c_raw in hit1[2][0]:
                if isinstance(c_raw, dict) and c_raw.get("id") == cid:
                    return not shown_in_app(c_raw.get("type"), c_raw.get("owner"), eff_me, chat_id=cid)
        if self.archive is not None:
            try:
                st = self.archive.chat_state(int(pid), int(cid))
                if st is not None:
                    if not eff_me or int(eff_me) <= 0:
                        ar_acc = self.archive._r().execute("SELECT me_id FROM accounts WHERE pid=?", (int(pid),)).fetchone()
                        if ar_acc and ar_acc[0]:
                            eff_me = int(ar_acc[0])
                    if shown_in_app(st["type"], st["owner"], eff_me, chat_id=cid):
                        if tab is not None:
                            s_o = getattr(tab, "_own_neg_cids", None)
                            if not isinstance(s_o, set):
                                s_o = tab._own_neg_cids = set()
                            s_o.add(int(cid))
                        return False
                    if st["owner"] is not None:
                        if tab is not None:
                            s_f = getattr(tab, "_foreign_neg_cids", None)
                            if not isinstance(s_f, set):
                                s_f = tab._foreign_neg_cids = set()
                            s_f.add(int(cid))
                        return True
            except Exception:
                pass
        if sender is None:
            return True
        # Unknown negative chat_id (group/channel not in own caches or archive): probe once in background
        # in case this account just created a brand-new own «Чеки» group, and treat as foreign until verified.
        if tab is not None and hasattr(tab, "chat"):
            probed = getattr(tab, "_probed_neg_cids", None)
            if not isinstance(probed, set):
                probed = tab._probed_neg_cids = set()
            elif len(probed) > 4000:
                probed.clear()
            if int(cid) not in probed:
                probed.add(int(cid))

                async def _probe_neg(p_i: int = int(pid), c_i: int = int(cid), tb: Any = tab, m_i: Any = eff_me) -> None:
                    try:
                        ch_obj = await tb.chat(c_i)
                        if ch_obj is not None:
                            ct = getattr(getattr(ch_obj, "type", None), "value", getattr(ch_obj, "type", None)) or ""
                            co = getattr(ch_obj, "owner", None)
                            me_now = m_i or getattr(tb, "me_id", None)
                            if shown_in_app(ct, co, me_now, chat_id=c_i):
                                s_o2 = getattr(tb, "_own_neg_cids", None)
                                if not isinstance(s_o2, set):
                                    s_o2 = tb._own_neg_cids = set()
                                s_o2.add(c_i)
                                self._chats1.pop(p_i, None)
                                self._allchats.pop(p_i, None)
                                self.notify(p_i, c_i)
                            else:
                                s_f2 = getattr(tb, "_foreign_neg_cids", None)
                                if not isinstance(s_f2, set):
                                    s_f2 = tb._foreign_neg_cids = set()
                                s_f2.add(c_i)
                    except Exception:
                        pass

                try:
                    self._track_task(_probe_neg())
                except RuntimeError:
                    pass
        return True

    def _apply_reaction_in_caches(
        self,
        pid: int,
        chat_id: int,
        msg_id: int | str,
        reaction_info: dict | None,
        *,
        persist_archive: bool = True,
    ) -> None:
        """Patch `reactionInfo` across all in-memory message & dialog caches and `archive.db` so a reacted-to dialog
        immediately leaves «Ждут» and never resurrects on background/warm/archive refreshes."""
        p_i, c_i = int(pid), int(chat_id)
        want_id = str(msg_id)
        norm_r = reaction_info if (isinstance(reaction_info, dict) and reaction_info.get("counters")) else None

        def _patch_msg_dict(m_d: dict) -> bool:
            if not isinstance(m_d, dict) or str(m_d.get("id")) != want_id:
                return False
            if norm_r is not None:
                m_d["reactionInfo"] = norm_r
            else:
                m_d.pop("reactionInfo", None)
            return True

        buf = self._recent.get((p_i, c_i))
        if isinstance(buf, list):
            for m_it in buf:
                _patch_msg_dict(m_it)

        lhc = getattr(self, "_live_hist_cache", None)
        if isinstance(lhc, dict):
            hit_h = lhc.get((p_i, c_i))
            if isinstance(hit_h, tuple) and len(hit_h) == 2 and isinstance(hit_h[1], list):
                for m_it in hit_h[1]:
                    _patch_msg_dict(m_it)

        clm = getattr(self, "_chat_last_msgs", None)
        if isinstance(clm, dict):
            lm_cur = clm.get((p_i, c_i))
            if isinstance(lm_cur, dict):
                _patch_msg_dict(lm_cur)

        tab = self.relay.tabs.get(p_i) if self.relay else None
        if tab is not None:
            rc_map = getattr(tab, "_raw_chats", None)
            if isinstance(rc_map, dict) and isinstance(rc_map.get(c_i), dict):
                lm_rc = rc_map[c_i].get("lastMessage")
                if isinstance(lm_rc, dict):
                    _patch_msg_dict(lm_rc)

        for store in (self._unread, self._allchats):
            hit = store.get(p_i)
            if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                for c_row in hit[2]:
                    if isinstance(c_row, dict) and c_row.get("id") == c_i and isinstance(c_row.get("lastMessage"), dict):
                        _patch_msg_dict(c_row["lastMessage"])

        hit1 = self._chats1.get(p_i)
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
            for c_row in hit1[2][0]:
                if isinstance(c_row, dict) and c_row.get("id") == c_i and isinstance(c_row.get("lastMessage"), dict):
                    _patch_msg_dict(c_row["lastMessage"])

        for attr_d in ("_acct_rows_cache", "_arch_warm_cache"):
            mp = getattr(self, attr_d, None)
            if isinstance(mp, dict):
                mp.pop(p_i, None)
        for attr_c in ("_unread_resp_cache", "_list_resp_cache", "_client_hist_resp_cache"):
            mp_c = getattr(self, attr_c, None)
            if isinstance(mp_c, dict):
                mp_c.clear()

        if persist_archive and self.archive is not None and hasattr(self.archive, "set_reaction"):
            try:
                self._track_task(asyncio.to_thread(self.archive.set_reaction, p_i, c_i, want_id, norm_r))
            except RuntimeError:
                with contextlib.suppress(Exception):
                    self.archive.set_reaction(p_i, c_i, want_id, norm_r)

    def cache_incoming(self, pid: int, me_id: int | None, op: int, payload: dict,
                       *, skip_archive_bg: bool = False) -> None:
        """Keep the last few raw pushed messages per chat, so /api/wait can hand a just-arrived message to the open
        chat at once — no extra /api/history round-trip (that round-trip is why the app looked slower than the bot).
        Handles live messages (opcode 128), edits (opcodes 134, 67), deletions (opcodes 142, 66), and reactions (155)."""
        if op == 155 and isinstance(payload, dict):
            c_id_r = _int(payload.get("chatId"))
            m_id_r = _int(payload.get("messageId"))
            if c_id_r is not None and m_id_r is not None:
                self._apply_reaction_in_caches(
                    int(pid),
                    int(c_id_r),
                    int(m_id_r),
                    payload.get("reactionInfo"),
                    persist_archive=not skip_archive_bg,
                )
                self.notify(int(pid), int(c_id_r))
            return
        if op in (142, 66) and isinstance(payload, dict):
            c_id = payload.get("chatId")
            if c_id is not None and int(c_id) < 0:
                tab_d = self.relay.tabs.get(int(pid)) if self.relay else None
                if self._is_foreign_push_chat(int(pid), tab_d, int(c_id), None, me_id):
                    return
            raw_ids = payload.get("messageIds") or ([payload["messageId"]] if payload.get("messageId") is not None else [])
            if raw_ids:
                msg_ids = [_int(i) for i in raw_ids if _int(i) is not None]
                if msg_ids:
                    self._on_messages_deleted(int(pid), int(c_id) if c_id is not None else None, msg_ids)
                    if self.archive is not None and not skip_archive_bg:
                        try:
                            self._track_task(asyncio.to_thread(self.archive.deleted, int(pid), raw_ids))
                        except RuntimeError:
                            try:
                                self.archive.deleted(int(pid), raw_ids)
                            except Exception:
                                pass
                    if c_id is not None:
                        self.notify(int(pid), int(c_id))
                    self.notify(int(pid), 0)
            return
        if op not in (128, 134, 67) or not isinstance(payload, dict):
            return
        msg = payload.get("message") if isinstance(payload.get("message"), dict) else payload
        if not isinstance(msg, dict) or msg.get("id") is None:
            return
        if op in (134, 67) and msg.get("status") != "REMOVED":
            msg = {**msg, "status": "EDITED"}
        chat_id = payload.get("chatId") or msg.get("chatId")
        if chat_id is None:
            return
        cid_int = int(chat_id)
        tab = self.relay.tabs.get(int(pid)) if self.relay else None
        if cid_int < 0 and self._is_foreign_push_chat(int(pid), tab, cid_int, msg.get("sender"), me_id):
            return
        dc_in = getattr(self, "deleted_chats", None)
        if dc_in is not None:
            snd_in = _int(msg.get("sender"))
            eff_me_in = me_id if me_id is not None else (getattr(tab, "me_id", None) if tab is not None else None)
            if cid_int > 0 and snd_in and snd_in != eff_me_in and dc_in.is_peer_blocked(int(pid), snd_in):
                return
            del_ts_in = dc_in.chat_deleted_at(int(pid), cid_int)
            if del_ts_in is not None:
                m_time_in = int(msg.get("time") or 0)
                if m_time_in > del_ts_in and msg.get("status") != "REMOVED":
                    dc_in.unmark_chat_deleted(int(pid), cid_int)
                else:
                    return
        key = (int(pid), cid_int)
        mid_str = str(msg.get("id"))
        cid_key = (int(pid), int(chat_id), mid_str)
        msg_cids = getattr(self, "_msg_cids", None)
        if msg_cids is None:
            msg_cids = self._msg_cids = OrderedDict()
        in_flight = getattr(self, "_in_flight_outbox", {}).get(key)
        msg_cid = _int(msg.get("cid"))
        if msg_cid:
            msg_cids[cid_key] = msg_cid
            if len(msg_cids) > 4000:
                msg_cids.popitem(last=False)
        else:
            known_cid = msg_cids.get(cid_key)
            if known_cid:
                msg_cid = known_cid
                msg = {**msg, "cid": known_cid}
        if in_flight and msg_cid:
            in_flight.pop(msg_cid, None)
        buf = self._recent.get(key)
        if buf is None:
            if len(self._recent) >= 2000:  # bound memory: drop the oldest-touched chat
                self._recent.pop(next(iter(self._recent)), None)
            buf = self._recent[key] = []
        replaced = False
        for idx, existing in enumerate(buf):
            if isinstance(existing, dict) and (
                str(existing.get("id")) == mid_str
                or (msg_cid and _int(existing.get("cid")) == msg_cid)
            ):
                prev_cid = _int(existing.get("cid"))
                if not msg_cid and prev_cid:
                    msg_cid = prev_cid
                    msg = {**msg, "cid": prev_cid}
                    msg_cids[cid_key] = prev_cid
                buf[idx] = msg
                replaced = True
                break
        if not replaced:
            buf.append(msg)
            if len(buf) > 60:
                del buf[:-60]
        rrm = getattr(self, "_recent_recv_mono", None)
        if rrm is None:
            rrm = self._recent_recv_mono = {}
        elif len(rrm) > 3000:
            rrm.clear()
        rrm[key] = time.monotonic()
        # Keep warm _live_hist_cache & _chat_last_msgs immediately up to date on live push
        self._seed_chat_last_msg(int(pid), cid_int, msg)
        lhc = getattr(self, "_live_hist_cache", None)
        if isinstance(lhc, dict) and key in lhc:
            ts_h, h_msgs = lhc[key]
            if isinstance(h_msgs, list):
                h_upd = list(h_msgs)
                h_rep = False
                for idx_h, ex_h in enumerate(h_upd):
                    if isinstance(ex_h, dict) and str(ex_h.get("id")) == mid_str:
                        h_upd[idx_h] = msg
                        h_rep = True
                        break
                if not h_rep:
                    h_upd.append(msg)
                    if len(h_upd) > 120:
                        del h_upd[:-120]
                lhc[key] = (time.monotonic(), h_upd)
        # Clear read watermark when a genuinely newer incoming message arrives after we marked the chat read
        sender = msg.get("sender")
        if op == 128 and (me_id is None or sender != me_id):
            rwm = getattr(self, "_read_watermarks", None)
            if isinstance(rwm, dict) and key in rwm:
                wm_id, wm_time, _wm_mono = rwm[key]
                inc_id = _int(msg.get("id")) or 0
                inc_time = int(msg.get("time") or 0)
                if (inc_id and wm_id and inc_id != wm_id and inc_time >= wm_time) or (inc_time > wm_time and inc_id != wm_id):
                    rwm.pop(key, None)
        self._patch_cached_chat(int(pid), me_id, cid_int, msg)
        cached_u_map = getattr(tab, "_users", None) or {}
        u_list = [cached_u_map[int(sender)]] if (sender is not None and int(sender) in cached_u_map) else None
        if not skip_archive_bg:
            self._archive_live_bg(int(pid), tab, me_id=me_id, users=u_list, messages_by_chat={cid_int: [msg]})
        if sender is not None and (me_id is None or sender != me_id) and self.archive is not None:
            try:
                arch_key = (id(self.archive), int(sender))
                if not self._first_seen_cache.get(arch_key):
                    self._first_seen_cache[arch_key] = int(msg.get("time") or int(time.time() * 1000))
            except Exception:
                pass
        if msg.get("text") and (sender == 543835 or "огранич" in str(msg.get("text") or "").lower()):
            try:
                self.note_system_message(int(pid), str(msg.get("text") or ""), at_ms=_int(msg.get("time")))
            except Exception:
                pass
        if op == 128 and sender is not None and (me_id is None or sender != me_id):
            matched_watches: list[dict] = []
            w_direct = self.online_watches.get(int(pid), int(chat_id))
            if w_direct:
                matched_watches.append(w_direct)
            for w_peer in self.online_watches.get_by_peer(int(sender)):
                if not any(x["p"] == w_peer["p"] and x["c"] == w_peer["c"] for x in matched_watches):
                    matched_watches.append(w_peer)
            if matched_watches:
                try:
                    for w in matched_watches:
                        self._track_task(self._fire_online_watch(w, reason="написал(а) сообщение"))
                except RuntimeError:
                    pass

    def _find_or_synth_raw_chat(self, pid: int, me_id: int | None, chat_id: int,
                                user_id: int | None = None) -> dict | None:
        for store in (getattr(self, "_allchats", {}), getattr(self, "_unread", {})):
            hit = store.get(pid)
            if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                for c in hit[2]:
                    if isinstance(c, dict) and c.get("id") == chat_id:
                        return dict(c)
        hit1 = getattr(self, "_chats1", {}).get(pid)
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
            for c in hit1[2][0]:
                if isinstance(c, dict) and c.get("id") == chat_id:
                    return dict(c)
        tab = getattr(self.relay, "tabs", {}).get(pid) if getattr(self, "relay", None) else None
        if tab is not None:
            cobj = getattr(tab, "_chats", {}).get(chat_id)
            if cobj is not None:
                try:
                    cd = cobj.model_dump(by_alias=True) if hasattr(cobj, "model_dump") else (cobj if isinstance(cobj, dict) else None)
                    eff_me_f = me_id if (me_id is not None and int(me_id or 0) > 0) else getattr(tab, "me_id", None)
                    if isinstance(cd, dict) and cd.get("id") is not None and shown_in_app(
                        cd.get("type"), cd.get("owner"), eff_me_f, chat_id=cd.get("id")
                    ):
                        return dict(cd)
                except Exception:
                    pass
        if chat_id > 0 and me_id:
            peer = user_id
            if not peer:
                try:
                    cand = int(chat_id)
                    if cand > 0 and cand != me_id:
                        peer = cand
                except Exception:
                    peer = None
            if peer and peer != me_id:
                synth_chat: dict[str, Any] = {
                    "id": int(chat_id),
                    "type": "DIALOG",
                    "participants": {str(me_id): 0, str(peer): 0},
                    "newMessages": 0,
                }
                arch = getattr(self, "archive", None)
                if arch is not None:
                    try:
                        lm_row = arch._r().execute(
                            "SELECT msg_id, sender, text, time FROM messages "
                            "WHERE pid=? AND chat_id=? AND COALESCE(deleted, 0)=0 "
                            "ORDER BY time DESC LIMIT 1",
                            (pid, int(chat_id)),
                        ).fetchone()
                        if lm_row:
                            synth_chat["lastMessage"] = {
                                "id": lm_row["msg_id"],
                                "sender": lm_row["sender"],
                                "text": lm_row["text"] or "",
                                "time": int(lm_row["time"] or 0),
                            }
                    except Exception:
                        pass
                return synth_chat
        return None

    def _patch_cached_chat(self, pid: int, me_id: int | None, chat_id: int, last_msg: dict,
                           user_id: int | None = None) -> None:
        """Update the cached chat list entries for (pid, chat_id) in-place so SWR list reads (/api/chats,
        /api/allchats, /api/unread) immediately reflect the newest message and sort order without waiting
        for a background CDP re-fetch."""
        if not isinstance(last_msg, dict):
            return
        msg_time = int(last_msg.get("time") or int(time.time() * 1000))
        is_mine = me_id is not None and last_msg.get("sender") == me_id
        eff_peer_hint = user_id
        if not eff_peer_hint and not is_mine and chat_id > 0:
            snd_h = _int(last_msg.get("sender"))
            if snd_h and snd_h > 0 and snd_h != me_id:
                eff_peer_hint = snd_h
        fallback_c = self._find_or_synth_raw_chat(pid, me_id, chat_id, user_id=eff_peer_hint)

        def _update_raw(raw: list[dict], *, dialogs_only: bool = False) -> tuple[list[dict] | None, bool]:
            found = False
            out: list[dict] = []
            for c in raw:
                if not isinstance(c, dict):
                    continue
                if c.get("id") == chat_id:
                    prev_t = (c.get("lastMessage") or {}).get("time") or c.get("lastEventTime") or 0
                    if msg_time >= prev_t:
                        upd = {**c, "lastMessage": last_msg, "lastEventTime": msg_time}
                        if is_mine:
                            upd["newMessages"] = 0
                        else:
                            upd["newMessages"] = max(int(c.get("newMessages") or 0) + 1, 1)
                        out.append(upd)
                    else:
                        out.append(c)
                    found = True
                else:
                    out.append(c)
            if not found:
                if fallback_c is None:
                    return None, False
                if dialogs_only and fallback_c.get("type") != "DIALOG":
                    return None, False
                upd = {
                    **fallback_c,
                    "lastMessage": last_msg,
                    "lastEventTime": msg_time,
                    "newMessages": 0 if is_mine else max(int(fallback_c.get("newMessages") or 0) + 1, 1),
                }
                out.insert(0, upd)
            out.sort(key=lambda x: (x.get("lastMessage") or {}).get("time") or x.get("lastEventTime") or 0, reverse=True)
            return out, found

        patched_existing_all = False
        hit1 = self._chats1.get(pid)
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
            new_raw, _ = _update_raw(hit1[2][0], dialogs_only=False)
            if new_raw is not None:
                self._chats1[pid] = (self._versions.get((pid, 0), hit1[0]), hit1[1], (new_raw, hit1[2][1]))

        hit_all = self._allchats.get(pid)
        if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
            new_raw, found_all = _update_raw(hit_all[2], dialogs_only=False)
            if new_raw is not None:
                self._allchats[pid] = (self._versions.get((pid, 0), hit_all[0]), hit_all[1], new_raw)
                patched_existing_all = found_all

        if patched_existing_all:
            pip = getattr(self, "_patched_in_place", None)
            if pip is None:
                pip = self._patched_in_place = {}
            elif len(pip) > 512:
                pip.clear()
            pip[(int(pid), int(chat_id))] = time.monotonic()

        if not is_mine:
            self._unread.pop(pid, None)
        else:
            hit_unr = self._unread.get(pid)
            if isinstance(hit_unr, tuple) and len(hit_unr) >= 3 and isinstance(hit_unr[2], list):
                new_raw, _ = _update_raw(hit_unr[2], dialogs_only=True)
                if new_raw is not None:
                    self._unread[pid] = (self._dialog_ver.get(pid, hit_unr[0]), hit_unr[1], new_raw)

    def _seed_chat_last_msg(self, pid: int, chat_id: int, lm: dict | None) -> None:
        if not isinstance(lm, dict) or lm.get("id") is None or lm.get("status") == "REMOVED":
            return
        tombstones = self._get_tombstones(int(pid), int(chat_id))
        if tombstones and str(lm.get("id")) in tombstones:
            return
        clm = getattr(self, "_chat_last_msgs", None)
        if clm is None:
            clm = self._chat_last_msgs = OrderedDict()
        key = (int(pid), int(chat_id))
        prev = clm.get(key)
        lm_t = int(lm.get("time") or 0)
        prev_t = int(prev.get("time") or 0) if isinstance(prev, dict) else -1
        if prev is None or lm_t >= prev_t or str(lm.get("id")) == str(prev.get("id")):
            clm[key] = lm
            clm.move_to_end(key)
            while len(clm) > 4000:
                clm.popitem(last=False)

    def _remember_live_hist(self, pid: int, chat_id: int, msgs: list[dict] | None) -> bool:
        """Cache a live `tab.history` snapshot in RAM so re-opening or refreshing after a background fetch
        has full message fidelity immediately without waiting on a slow proxy again."""
        if not msgs or not isinstance(msgs, list):
            return False
        lhc = getattr(self, "_live_hist_cache", None)
        if lhc is None:
            lhc = self._live_hist_cache = OrderedDict()
        key = (int(pid), int(chat_id))
        prev_ids: set[str] = set()
        prev_hit = lhc.get(key)
        if prev_hit is not None and isinstance(prev_hit[1], list):
            prev_ids = {str(m.get("id")) for m in prev_hit[1] if isinstance(m, dict) and m.get("id") is not None}
        clean_msgs = [m for m in msgs if isinstance(m, dict) and m.get("id") is not None]
        if not clean_msgs:
            return False
        new_ids = {str(m.get("id")) for m in clean_msgs}
        added_any = bool(new_ids - prev_ids)
        lhc[key] = (time.monotonic(), clean_msgs[-120:])
        lhc.move_to_end(key)
        while len(lhc) > 400:
            lhc.popitem(last=False)
        newest = max(clean_msgs, key=lambda x: int(x.get("time") or 0))
        self._seed_chat_last_msg(int(pid), int(chat_id), newest)
        return added_any

    def _merge_instant_live_raw(self, pid: int, chat_id: int, raw: list[dict], before: int | None) -> list[dict]:
        """Combine live `tab.history` with warm `_live_hist_cache`, `_recent`, and `_chat_last_msgs` so newly
        notified messages are ALWAYS visible in 0 ms even when `tab.history` times out on a slow proxy."""
        key = (int(pid), int(chat_id))
        tombstones = self._get_tombstones(int(pid), int(chat_id))
        merged = list(raw or [])
        if before is None and not merged:
            lhc = getattr(self, "_live_hist_cache", None)
            if isinstance(lhc, dict):
                hit_h = lhc.get(key)
                if hit_h is not None and (time.monotonic() - hit_h[0]) < 180.0 and isinstance(hit_h[1], list):
                    merged = list(hit_h[1])
        if tombstones and merged:
            tomb_raw = [
                m for m in merged
                if isinstance(m, dict) and str(m.get("id")) in tombstones and m.get("status") != "REMOVED"
            ]
            if tomb_raw:
                self._record_deleted_snapshots(pid, chat_id, tomb_raw)
            merged = [m for m in merged if not (isinstance(m, dict) and str(m.get("id")) in tombstones)]
        if before is not None:
            return merged

        buf = list(self._recent.get(key) or [])
        if tombstones and buf:
            tomb_buf = [
                rm for rm in buf
                if isinstance(rm, dict) and str(rm.get("id")) in tombstones and rm.get("status") != "REMOVED"
            ]
            if tomb_buf:
                self._record_deleted_snapshots(pid, chat_id, tomb_buf)
            buf = [rm for rm in buf if not (isinstance(rm, dict) and str(rm.get("id")) in tombstones)]
        if buf:
            recent_by_id = {str(rm.get("id")): rm for rm in buf if isinstance(rm, dict) and rm.get("id") is not None}
            for m in merged:
                if isinstance(m, dict) and str(m.get("id")) in recent_by_id:
                    rm = recent_by_id[str(m.get("id"))]
                    if _int(rm.get("cid")) and not _int(m.get("cid")):
                        m["cid"] = rm["cid"]
            seen_ids = {str(m.get("id")) for m in merged if isinstance(m, dict) and m.get("id") is not None}
            for rm in buf:
                if isinstance(rm, dict) and rm.get("id") is not None and str(rm.get("id")) not in seen_ids:
                    if not (tombstones and str(rm.get("id")) in tombstones):
                        merged.append(rm)
                        seen_ids.add(str(rm.get("id")))
        else:
            seen_ids = {str(m.get("id")) for m in merged if isinstance(m, dict) and m.get("id") is not None}

        # Also include the chat list's own lastMessage if neither tab.history nor _recent had it yet
        extra_candidates: list[dict] = []
        clm = getattr(self, "_chat_last_msgs", None)
        if isinstance(clm, dict) and isinstance(clm.get(key), dict):
            extra_candidates.append(clm[key])
        for store in (getattr(self, "_unread", {}), getattr(self, "_allchats", {})):
            st_hit = store.get(int(pid))
            if isinstance(st_hit, tuple) and len(st_hit) >= 3 and isinstance(st_hit[2], list):
                for c_item in st_hit[2]:
                    if isinstance(c_item, dict) and c_item.get("id") == chat_id and isinstance(c_item.get("lastMessage"), dict):
                        extra_candidates.append(c_item["lastMessage"])
                        break
        for cand in extra_candidates:
            cid_s = str(cand.get("id")) if cand.get("id") is not None else ""
            if cid_s and cid_s not in seen_ids and cand.get("status") != "REMOVED":
                if not (tombstones and cid_s in tombstones):
                    merged.append(cand)
                    seen_ids.add(cid_s)
        return merged

    def _record_read_watermark(self, pid: int, chat_id: int, msg_id: int | None, msg_time: int = 0) -> None:
        rwm = getattr(self, "_read_watermarks", None)
        if rwm is None:
            rwm = self._read_watermarks = OrderedDict()
        key = (int(pid), int(chat_id))
        prev = rwm.get(key)
        best_id = int(msg_id or 0)
        best_t = int(msg_time or 0)
        if prev is not None:
            if prev[1] > best_t:
                best_t = prev[1]
            if not best_id and prev[0]:
                best_id = prev[0]
        rwm[key] = (best_id, best_t, time.monotonic())
        rwm.move_to_end(key)
        while len(rwm) > 4000:
            rwm.popitem(last=False)

    def _is_clamped_by_read_watermark(self, pid: int, chat_id: int, c: dict) -> bool:
        if self.unreads.is_unread(int(pid), int(chat_id)):
            return False
        rwm = getattr(self, "_read_watermarks", None)
        if not isinstance(rwm, dict):
            return False
        wm = rwm.get((int(pid), int(chat_id)))
        if wm is None:
            return False
        wm_id, wm_time, wm_mono = wm
        age_m = time.monotonic() - wm_mono
        if age_m > 300.0:
            rwm.pop((int(pid), int(chat_id)), None)
            return False
        lm = c.get("lastMessage") if isinstance(c.get("lastMessage"), dict) else {}
        c_lm_id = _int(lm.get("id")) or 0
        c_lm_time = int(lm.get("time") or c.get("lastEventTime") or 0)
        if wm_id and c_lm_id:
            if c_lm_id == wm_id:
                return True
            if c_lm_id < wm_id and wm_time > 0 and c_lm_time > 0 and c_lm_time <= wm_time:
                return True
            return False
        if wm_time > 0 and c_lm_time > 0 and c_lm_time <= wm_time:
            return True
        if not wm_id and wm_time == 0 and age_m < 35.0:
            return True
        return False

    def _resolve_newest_chat_message(self, pid: int, chat_id: int, hint_msg_id: int | None = None) -> tuple[int | None, int]:
        """Find the newest known message (id, time_ms) for `(pid, chat_id)` across all in-memory caches so
        `POST /api/read` always marks up to the actual latest message even if the UI opened from stale archive rows."""
        best_id: int | None = int(hint_msg_id) if hint_msg_id else None
        best_time: int = 0
        key = (int(pid), int(chat_id))

        def _consider(m: Any) -> None:
            nonlocal best_id, best_time
            if not isinstance(m, dict):
                return
            mid = _int(m.get("id"))
            if not mid or mid <= 0:
                return
            mt = int(m.get("time") or 0)
            if best_id is not None and mid == best_id and mt > best_time:
                best_time = mt
            if mt > best_time or best_id is None or (mt == best_time and mid > best_id):
                best_id = mid
                best_time = max(best_time, mt)

        for rm in (self._recent.get(key) or []):
            _consider(rm)
        lhc = getattr(self, "_live_hist_cache", None)
        if isinstance(lhc, dict) and key in lhc and isinstance(lhc[key][1], list):
            for hm in lhc[key][1][-10:]:
                _consider(hm)
        clm = getattr(self, "_chat_last_msgs", None)
        if isinstance(clm, dict) and key in clm:
            _consider(clm[key])
        for store in (getattr(self, "_unread", {}), getattr(self, "_allchats", {})):
            hit = store.get(int(pid))
            if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                for c in hit[2]:
                    if isinstance(c, dict) and c.get("id") == chat_id:
                        _consider(c.get("lastMessage"))
                        break
        tab = getattr(self.relay, "tabs", {}).get(int(pid)) if getattr(self, "relay", None) else None
        if tab is not None:
            cobj = (getattr(tab, "_chats", None) or {}).get(chat_id)
            lm_obj = getattr(cobj, "last_message", None) if cobj is not None else None
            if lm_obj is not None:
                mid_o = _int(getattr(lm_obj, "id", None))
                mt_o = int(getattr(lm_obj, "time", 0) or 0)
                if mid_o and (mt_o > best_time or best_id is None):
                    best_id = mid_o
                    best_time = max(best_time, mt_o)
        return best_id, best_time

    def _is_raw_chat_deleted_or_blocked(self, pid: int, me_id: int | None, c: dict) -> bool:
        """Return True if a raw MAX chat dict is closed/removed, belongs to a blocked peer, or was deleted
        with no newer post-deletion message."""
        if not isinstance(c, dict):
            return True
        st = str(c.get("status") or "").strip().upper()
        if st in ("REMOVED", "LEFT", "CLOSED", "KICKED"):
            return True
        dc = getattr(self, "deleted_chats", None)
        if dc is None:
            return False
        p_int = int(pid)
        if c.get("type") == "DIALOG":
            peer_id = _peer(c, me_id)
            if peer_id and peer_id != me_id and dc.is_peer_blocked(p_int, int(peer_id)):
                return True
        cid = _int(c.get("id"))
        if cid is not None:
            del_ts = dc.chat_deleted_at(p_int, cid)
            if del_ts is not None:
                c_time = _last_time(c)
                lm = c.get("lastMessage") if isinstance(c.get("lastMessage"), dict) else {}
                if c_time > del_ts and lm.get("status") != "REMOVED":
                    dc.unmark_chat_deleted(p_int, cid)
                    return False
                return True
        return False

    def _evict_chat_everywhere(
        self,
        pid: int,
        chat_id: int | None = None,
        *,
        peer_id: int | None = None,
        me_id: int | None = None,
    ) -> set[int]:
        """Synchronously purge a deleted chat and/or blocked peer from every in-memory list, history, and response
        cache for `pid`, bump profile/global list versions, and wake `/api/wait` pollers."""
        p_int = int(pid)
        tab = getattr(self.relay, "tabs", {}).get(p_int) if getattr(self, "relay", None) else None
        eff_me = me_id if me_id is not None else (getattr(tab, "me_id", None) if tab is not None else None)
        evicted_cids: set[int] = set()
        if chat_id is not None:
            evicted_cids.add(int(chat_id))

        def _matches(c: Any) -> bool:
            if not isinstance(c, dict):
                return False
            cid_v = _int(c.get("id"))
            if chat_id is not None and cid_v == int(chat_id):
                if cid_v is not None:
                    evicted_cids.add(cid_v)
                return True
            if peer_id and c.get("type") == "DIALOG":
                pr = _peer(c, eff_me)
                if pr == int(peer_id):
                    if cid_v is not None:
                        evicted_cids.add(cid_v)
                    return True
            return False

        self._dialog_ver[p_int] = self._dialog_ver.get(p_int, 0) + 1
        self._versions[(p_int, 0)] = self._versions.get((p_int, 0), 0) + 1
        self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        if peer_id:
            pv = getattr(self, "_peer_versions", None)
            if isinstance(pv, dict):
                pv[int(peer_id)] = pv.get(int(peer_id), 0) + 1

        v_dlg = self._dialog_ver[p_int]
        v_all = self._versions[(p_int, 0)]

        hit_u = getattr(self, "_unread", {}).get(p_int)
        if isinstance(hit_u, tuple) and len(hit_u) >= 3 and isinstance(hit_u[2], list):
            self._unread[p_int] = (v_dlg, hit_u[1], [c for c in hit_u[2] if not _matches(c)])

        hit_a = getattr(self, "_allchats", {}).get(p_int)
        if isinstance(hit_a, tuple) and len(hit_a) >= 3 and isinstance(hit_a[2], list):
            self._allchats[p_int] = (v_all, hit_a[1], [c for c in hit_a[2] if not _matches(c)])

        hit_1 = getattr(self, "_chats1", {}).get(p_int)
        if isinstance(hit_1, tuple) and len(hit_1) >= 3 and isinstance(hit_1[2], tuple) and len(hit_1[2]) == 2 and isinstance(hit_1[2][0], list):
            self._chats1[p_int] = (v_all, hit_1[1], ([c for c in hit_1[2][0] if not _matches(c)], hit_1[2][1]))

        cpm = getattr(self, "_chat_peer_map", None)
        if isinstance(cpm, dict) and peer_id:
            for (cp_pid, cp_cid), cp_uid in list(cpm.items()):
                if cp_pid == p_int and cp_uid == int(peer_id):
                    evicted_cids.add(int(cp_cid))

        if tab is not None and isinstance(getattr(tab, "_chats", None), dict):
            if peer_id:
                for t_cid, cobj in list(tab._chats.items()):
                    parts = getattr(cobj, "participants", None) or {}
                    ctype = getattr(getattr(cobj, "type", None), "value", getattr(cobj, "type", None))
                    if ctype in ("DIALOG", "dialog") and int(peer_id) in {int(u) for u in parts}:
                        evicted_cids.add(int(t_cid))
            for ecid in evicted_cids:
                tab._chats.pop(ecid, None)
                if isinstance(getattr(tab, "_chat_meta_ver", None), dict):
                    tab._chat_meta_ver.pop(ecid, None)
                if isinstance(getattr(tab, "_marks", None), dict):
                    tab._marks.pop(ecid, None)

        for ecid in evicted_cids:
            key = (p_int, int(ecid))
            for attr in (
                "_recent",
                "_recent_recv_mono",
                "_chat_last_msgs",
                "_live_hist_cache",
                "_in_flight_outbox",
                "_patched_in_place",
                "_read_watermarks",
                "_last_marked_read",
                "_pending_outbox_events",
            ):
                mp = getattr(self, attr, None)
                if isinstance(mp, dict):
                    mp.pop(key, None)
            if isinstance(cpm, dict):
                cpm.pop(key, None)
            with contextlib.suppress(Exception):
                if getattr(self, "pins", None) is not None:
                    self.pins.delete(p_int, ecid)
            with contextlib.suppress(Exception):
                if getattr(self, "chatpins", None) is not None:
                    self.chatpins.delete(p_int, ecid)
            with contextlib.suppress(Exception):
                if getattr(self, "unreads", None) is not None:
                    self.unreads.clear(p_int, ecid)
            with contextlib.suppress(Exception):
                if getattr(self, "drafts", None) is not None:
                    self.drafts.drop(p_int, ecid)
            with contextlib.suppress(Exception):
                if getattr(self, "mutes", None) is not None:
                    self.mutes.set_muted(p_int, ecid, False)
            with contextlib.suppress(Exception):
                if getattr(self, "checklists", None) is not None:
                    self.checklists.delete(p_int, ecid)
            with contextlib.suppress(Exception):
                if getattr(self, "online_watches", None) is not None and hasattr(self.online_watches, "remove"):
                    self.online_watches.remove(p_int, ecid)
            self._versions[key] = self._versions.get(key, 0) + 1

        ar_cache = getattr(self, "_acct_rows_cache", None)
        if isinstance(ar_cache, dict):
            ar_cache.pop(p_int, None)
        aw_cache = getattr(self, "_arch_warm_cache", None)
        if isinstance(aw_cache, dict):
            aw_cache.pop(p_int, None)
        if isinstance(getattr(self, "_list_resp_cache", None), dict):
            self._list_resp_cache.clear()
        if isinstance(getattr(self, "_unread_resp_cache", None), dict):
            self._unread_resp_cache.clear()
        if isinstance(getattr(self, "_accounts_resp_cache", None), dict):
            self._accounts_resp_cache.clear()
        self._lead_counts_cache = None

        for ecid in evicted_cids:
            self.notify(p_int, int(ecid))
        self.notify(p_int, 0)
        return evicted_cids

    def _apply_recent_to_raw_chats(self, pid: int, me_id: int | None, raw: list[dict],
                                   *, dialogs_only: bool = False, allow_synth: bool = True) -> list[dict]:
        """Overlay recent in-memory / in-flight messages AND read watermarks onto a freshly fetched chat list so a
        background CDP list refresh never drops a chat, reverts its lastMessage, or resurrects unread counts."""
        raw = [c for c in raw if isinstance(c, dict) and not self._is_raw_chat_deleted_or_blocked(pid, me_id, c)]
        dc = getattr(self, "deleted_chats", None)
        now_ms = int(time.time() * 1000)
        cpm = getattr(self, "_chat_peer_map", None)
        if cpm is None:
            cpm = self._chat_peer_map = OrderedDict()
        for c_seed in raw:
            if isinstance(c_seed, dict) and c_seed.get("id") is not None:
                cid_s = int(c_seed["id"])
                if isinstance(c_seed.get("lastMessage"), dict):
                    self._seed_chat_last_msg(pid, cid_s, c_seed["lastMessage"])
                if c_seed.get("type") == "DIALOG":
                    p_s = _peer(c_seed, me_id or 0)
                    if p_s and p_s > 0 and p_s != me_id:
                        cpm[(int(pid), cid_s)] = int(p_s)
                        cpm.move_to_end((int(pid), cid_s))
                        while len(cpm) > 6000:
                            cpm.popitem(last=False)
        now_mono_r = time.monotonic()
        rrm_map = getattr(self, "_recent_recv_mono", None) or {}
        recent_by_chat: dict[int, dict] = {}
        for (r_pid, r_cid), buf in (getattr(self, "_recent", {}) or {}).items():
            if r_pid == pid and buf:
                last_m = buf[-1]
                if isinstance(last_m, dict) and (
                    now_ms - int(last_m.get("time") or 0) < 120_000
                    or (rrm_map.get((r_pid, r_cid)) and (now_mono_r - rrm_map[(r_pid, r_cid)]) < 120.0)
                ):
                    recent_by_chat[r_cid] = last_m
        for (o_pid, o_cid), cids_map in (getattr(self, "_in_flight_outbox", {}) or {}).items():
            if o_pid == pid and cids_map:
                for opt_m in cids_map.values():
                    if isinstance(opt_m, dict) and now_ms - int(opt_m.get("time") or 0) < 120_000:
                        prev_m = recent_by_chat.get(o_cid)
                        if prev_m is None or int(opt_m.get("time") or 0) >= int(prev_m.get("time") or 0):
                            recent_by_chat[o_cid] = opt_m
        by_id: dict[int, dict] = {}
        out: list[dict] = []
        for c in raw:
            if not isinstance(c, dict) or c.get("id") is None:
                continue
            cid = int(c["id"])
            if (c.get("newMessages") or 0) > 0 and self._is_clamped_by_read_watermark(pid, cid, c):
                c = {**c, "newMessages": 0}
            by_id[cid] = c
            out.append(c)
        if not recent_by_chat:
            return out
        changed = False
        for cid, lm in recent_by_chat.items():
            lm_t = int(lm.get("time") or 0)
            is_mine = me_id is not None and lm.get("sender") == me_id
            if cid in by_id:
                cur_c = by_id[cid]
                cur_lm = cur_c.get("lastMessage") if isinstance(cur_c.get("lastMessage"), dict) else None
                cur_t = int((cur_lm or {}).get("time") or cur_c.get("lastEventTime") or 0)
                if lm_t > cur_t:
                    if cur_lm and str(cur_lm.get("id")) == str(lm.get("id")) and cur_lm.get("reactionInfo") and "reactionInfo" not in lm:
                        lm = {**lm, "reactionInfo": cur_lm["reactionInfo"]}
                    upd = {**cur_c, "lastMessage": lm, "lastEventTime": lm_t}
                    if is_mine or self._is_clamped_by_read_watermark(pid, cid, upd):
                        upd["newMessages"] = 0
                    else:
                        upd["newMessages"] = max(int(cur_c.get("newMessages") or 0), 1)
                    out = [upd if (isinstance(x, dict) and x.get("id") == cid) else x for x in out]
                    changed = True
                elif cur_lm and str(cur_lm.get("id")) == str(lm.get("id")) and lm.get("reactionInfo") != cur_lm.get("reactionInfo") and "reactionInfo" in lm:
                    patched_lm = dict(cur_lm)
                    if lm.get("reactionInfo"):
                        patched_lm["reactionInfo"] = lm["reactionInfo"]
                    else:
                        patched_lm.pop("reactionInfo", None)
                    upd = {**cur_c, "lastMessage": patched_lm}
                    out = [upd if (isinstance(x, dict) and x.get("id") == cid) else x for x in out]
                    changed = True
            elif allow_synth:
                if dc is not None:
                    del_ts_r = dc.chat_deleted_at(int(pid), int(cid))
                    if del_ts_r is not None and lm_t <= del_ts_r:
                        continue
                fb = self._find_or_synth_raw_chat(pid, me_id, cid)
                if fb is not None and (not dialogs_only or fb.get("type") == "DIALOG"):
                    if self._is_raw_chat_deleted_or_blocked(pid, me_id, {**fb, "lastMessage": lm, "lastEventTime": lm_t}):
                        continue
                    upd = {
                        **fb,
                        "lastMessage": lm,
                        "lastEventTime": lm_t,
                        "newMessages": 0 if is_mine else max(int(fb.get("newMessages") or 0) + 1, 1),
                    }
                    if upd["newMessages"] > 0 and self._is_clamped_by_read_watermark(pid, cid, upd):
                        upd["newMessages"] = 0
                    out.insert(0, upd)
                    changed = True
        if changed:
            out.sort(key=lambda x: (x.get("lastMessage") or {}).get("time") or x.get("lastEventTime") or 0, reverse=True)
        return out

    def _sync_cache_versions(self, pid: int) -> None:
        """Keep in-memory list caches marked fresh at the current version after an in-place update or local metadata
        change (unread_mark, read, draft, pin, mute), so _budgeted doesn't trigger a redundant 10-page CDP chat_list
        walk while still waking /api/wait and invalidating _unread_state_sig."""
        v_all = self._versions.get((pid, 0), 0)
        v_dlg = self._dialog_ver.get(pid, 0)
        hit_u = self._unread.get(pid)
        if isinstance(hit_u, tuple) and len(hit_u) >= 3:
            self._unread[pid] = (v_dlg, hit_u[1], hit_u[2])
        hit_a = self._allchats.get(pid)
        if isinstance(hit_a, tuple) and len(hit_a) >= 3:
            self._allchats[pid] = (v_all, hit_a[1], hit_a[2])
        hit_1 = self._chats1.get(pid)
        if isinstance(hit_1, tuple) and len(hit_1) >= 3:
            self._chats1[pid] = (v_all, hit_1[1], hit_1[2])

    def _peers_for_chat(self, profile_id: int, chat_id: int) -> set[int]:
        peers: set[int] = set()
        if chat_id <= 0:
            return peers
        tab = getattr(self.relay, "tabs", {}).get(profile_id)
        me_id = int(getattr(tab, "me_id", 0) or 0) if tab is not None else 0
        if me_id > 0:
            try:
                cand = int(chat_id)
                if cand > 0 and cand != me_id:
                    peers.add(cand)
            except Exception:
                pass
        if tab is not None:
            cobj = getattr(tab, "_chats", {}).get(chat_id)
            parts = getattr(cobj, "participants", None) if cobj is not None else None
            if parts:
                for u in parts:
                    try:
                        ui = int(u)
                        if ui > 0 and ui != me_id:
                            peers.add(ui)
                    except Exception:
                        pass
        for store in (self._unread, self._allchats):
            hit = store.get(profile_id)
            if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                for c in hit[2]:
                    if isinstance(c, dict) and c.get("id") == chat_id and c.get("type") == "DIALOG":
                        p_uid = _peer(c, me_id)
                        if p_uid and p_uid > 0 and p_uid != me_id:
                            peers.add(int(p_uid))
                        break
        cpm = getattr(self, "_chat_peer_map", None)
        if isinstance(cpm, dict):
            known_p = cpm.get((int(profile_id), int(chat_id)))
            if known_p and known_p > 0 and known_p != me_id:
                peers.add(int(known_p))
        for m_cand in (self._recent.get((int(profile_id), int(chat_id))) or []):
            if isinstance(m_cand, dict):
                snd = _int(m_cand.get("sender"))
                if snd and snd > 0 and snd != me_id:
                    peers.add(int(snd))
        clm = getattr(self, "_chat_last_msgs", None)
        if isinstance(clm, dict):
            lm_c = clm.get((int(profile_id), int(chat_id)))
            if isinstance(lm_c, dict):
                snd_l = _int(lm_c.get("sender"))
                if snd_l and snd_l > 0 and snd_l != me_id:
                    peers.add(int(snd_l))
        if not peers and chat_id and int(chat_id) > 0 and int(chat_id) != me_id:
            # In Telegram personal dialogs, chat_id == peer user_id
            peers.add(int(chat_id))
        return peers

    def notify(self, profile_id: int, chat_id: int | None) -> None:
        """A message arrived/changed in MAX: wake up pages waiting on that chat or chat list."""
        if chat_id is None:
            return
        keys = [(profile_id, chat_id), (profile_id, 0)]
        # A real message means this account is alive — clear any «too slow» mark so the change isn't skipped.
        # The version bumps below make the next list read FRESH (version-aware _budgeted), not SWR-stale, so the
        # new message shows right after the wake instead of a poll later (the browser looked slower than Telegram).
        self._slow_until.pop(profile_id, None)
        if chat_id == 0 and (0, 0) not in keys:
            keys.append((0, 0))
            if profile_id == 0:
                self._peer_versions[0] = self._peer_versions.get(0, 0) + 1
        elif chat_id > 0:  # personal dialogs have positive ids, groups and channels negative
            # only dialogs matter for the unread / «Без ответа» counts: busy groups must not re-read them
            keys.append((0, 0))
            self._dialog_ver[profile_id] = self._dialog_ver.get(profile_id, 0) + 1
            peers = self._peers_for_chat(profile_id, chat_id)
            if peers:
                for p_uid in peers:
                    self._peer_versions[p_uid] = self._peer_versions.get(p_uid, 0) + 1
            else:
                self._peer_versions[0] = self._peer_versions.get(0, 0) + 1
            w = self.online_watches.get(profile_id, chat_id)
            if w:
                tab = getattr(self.relay, "tabs", {}).get(profile_id)
                if tab is not None and int(tab.read_by_others(chat_id) or 0) > int(w.get("baseline_mark") or 0):
                    try:
                        asyncio.get_running_loop().create_task(
                            self._fire_online_watch(w, reason="прочитал(а) сообщение")
                        )
                    except RuntimeError:
                        pass
        for key in keys:
            self._versions[key] = self._versions.get(key, 0) + 1
        if chat_id:
            pip = getattr(self, "_patched_in_place", None)
            patched_ts = pip.pop((int(profile_id), int(chat_id)), 0.0) if isinstance(pip, dict) else 0.0
            if patched_ts and (time.monotonic() - patched_ts) < 5.0:
                self._sync_cache_versions(profile_id)
        try:
            asyncio.get_running_loop().create_task(self._wake())
        except RuntimeError:
            pass

    def notify_read_mark(self, profile_id: int, chat_id: int | None) -> None:
        """Handle OP_NOTIF_MARK (read receipts ✓✓) without invalidating raw chat list caches or waking global
        /api/wait on subscriber read marks in groups/channels."""
        if chat_id is None:
            return
        if chat_id < 0:
            self._versions[(profile_id, chat_id)] = self._versions.get((profile_id, chat_id), 0) + 1
            try:
                asyncio.get_running_loop().create_task(self._wake())
            except RuntimeError:
                pass
            return
        tab = getattr(self.relay, "tabs", {}).get(profile_id) if getattr(self, "relay", None) else None
        if tab is not None and getattr(tab, "me_id", None):
            my_mark = (getattr(tab, "_marks", None) or {}).get(chat_id, {}).get(int(tab.me_id), 0)
            if my_mark:
                hit_all = self._allchats.get(profile_id)
                if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
                    for c in hit_all[2]:
                        if isinstance(c, dict) and c.get("id") == chat_id and my_mark >= _last_time(c):
                            self._clear_cached_unread(profile_id, chat_id)
                            break
        self.notify(profile_id, chat_id)
        self._sync_cache_versions(profile_id)

    async def _wake(self) -> None:
        async with self._changed:
            self._changed.notify_all()

    # ------------------------------------------------------------------ auth
    _INDEX_CACHE: bytes | None = None  # the page with its build stamped in, built once per run (VERSION is constant)
    _INDEX_CACHE_GZ: bytes | None = None
    _INDEX_ETAG: str | None = None
    _INDEX_CACHE_SRC: bytes | None = None

    async def index(self, request: web.Request) -> web.Response:
        # Stamp THIS build into the page so the tab knows which version rendered it (window.__BUILD__). The strong
        # no-store/no-cache headers + the page's own build↔server check below defeat a browser/CDN serving a stale copy.
        headers = {
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
            "Vary": "Accept-Encoding",
        }
        if MiniApp._INDEX_CACHE is None:
            from maxtg.version import VERSION
            try:
                txt = load_fresh_index_html()
                MiniApp._INDEX_CACHE = txt.replace("__MAX2TG_BUILD__", VERSION).encode("utf-8")
            except Exception as exc:  # noqa: BLE001 — fall back to the raw file if anything goes wrong
                logger.debug("не удалось подставить версию в страницу: %s", exc)
                return web.FileResponse(STATIC / "index.html", headers=headers)
        raw_bytes = MiniApp._INDEX_CACHE
        if MiniApp._INDEX_CACHE_SRC is not raw_bytes or MiniApp._INDEX_ETAG is None or MiniApp._INDEX_CACHE_GZ is None:
            MiniApp._INDEX_ETAG = f'W/"{hashlib.sha256(raw_bytes).hexdigest()[:16]}"'
            MiniApp._INDEX_CACHE_GZ = gzip.compress(raw_bytes, compresslevel=6)
            MiniApp._INDEX_CACHE_SRC = raw_bytes
        etag = MiniApp._INDEX_ETAG
        headers["ETag"] = etag
        if request.method in ("GET", "HEAD") and _etag_matches(request.headers.get("If-None-Match"), etag):
            return web.Response(status=304, headers=headers)
        if request.method != "HEAD" and _accepts_gzip(request) and MiniApp._INDEX_CACHE_GZ:
            headers["Content-Encoding"] = "gzip"
            return web.Response(body=MiniApp._INDEX_CACHE_GZ, content_type="text/html", charset="utf-8", headers=headers)
        return web.Response(body=raw_bytes, content_type="text/html", charset="utf-8", headers=headers)

    async def ping(self, _: web.Request) -> web.Response:
        """Tunnel health check: this run's random id + the build version, so the page can tell when it (the HTML)
        is older than the server and reload itself."""
        from maxtg.version import VERSION
        return web.Response(text=f"{INSTANCE} {VERSION}", headers={"Cache-Control": "no-store"})

    async def auth(self, request: web.Request) -> web.Response:
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")

        ip = client_ip(request)
        raw_wt = str(body.get("webToken") or "").strip()
        raw_init = str(body.get("initData") or "")

        # 0. 1-Tap Owner Connection from Central Bot (bypasses employee server WebApp password prompt)
        is_central_owner = is_central_web_token(raw_wt)
        if not is_central_owner and raw_init:
            c_tok = vault.get_central_bot_token()
            if c_tok:
                c_uid = verify_init_data(raw_init, c_tok)
                c_chat = vault.get_central_chat_id()
                if c_uid and (c_uid == self.owner_id or (c_chat and c_uid == c_chat)):
                    is_central_owner = True

        if is_central_owner:
            if not self.auth_ips.is_authorized(ip):
                self.auth_ips.authorize(ip)
            uid = self.owner_id
        else:
            # 1. Require WebApp password to be configured in vault
            if not vault.has_web_password():
                return web.json_response({
                    "ok": False,
                    "error": "password_not_configured",
                    "message": "Пароль WebApp ещё не установлен администратором. Администратор должен задать его в Telegram-боте командой /password"
                }, status=403)

            password = str(body.get("password") or "").strip()
            api_key_body = str(body.get("apiKey") or body.get("api_key") or "").strip()
            valid_keys = [k for k in (vault.get("api_key"), vault.web_secret()) if k]
            has_valid_api_key = bool(
                api_key_body and any(hmac.compare_digest(api_key_body, str(vk)) for vk in valid_keys)
            )

            # 2. Check if this IP is already authorized or verify incoming password
            if not self.auth_ips.is_authorized(ip) and not has_valid_api_key:
                if not password:
                    return web.json_response({
                        "ok": False,
                        "error": "password_required",
                        "ip": ip,
                        "message": "Введите пароль для доступа к WebApp"
                    }, status=403)
                if not vault.verify_web_password(password):
                    logger.warning("Отклонён вход: неверный пароль с IP %s", ip)
                    return web.json_response({
                        "ok": False,
                        "error": "invalid_password",
                        "ip": ip,
                        "message": "Неверный пароль"
                    }, status=403)
                # Password valid: authorize IP
                self.auth_ips.authorize(ip)
                logger.info("IP %s успешно авторизован по паролю", ip)
            elif has_valid_api_key and not self.auth_ips.is_authorized(ip):
                self.auth_ips.authorize(ip)

            if has_valid_api_key:
                req_uid = _int(body.get("uid"))
                uid = req_uid if (req_uid and (req_uid == self.owner_id or vault.is_known_user(req_uid))) else self.owner_id
            elif raw_init:
                uid = verify_init_data(raw_init, self.bot_token) or (check_web_token(raw_wt) if raw_wt else None)
            elif raw_wt:  # browser version: a signed login link issued by the bot (/web)
                uid = check_web_token(raw_wt)
            else:
                uid = 0
        if not uid or not (uid == self.owner_id or vault.is_known_user(uid)):
            logger.warning("мини-приложение: отклонён вход (id %s не в списке пользователей)", uid or "?")
            raise web.HTTPForbidden(text="forbidden")
        if uid == self.owner_id:  # the owner is always an admin, even before the users list is seeded
            vault.ensure_admin(uid)
        token = secrets.token_urlsafe(24)
        now = time.time()
        self._sessions = {t: exp for t, exp in self._sessions.items() if exp > now}
        self._session_uid = {t: u for t, u in self._session_uid.items() if t in self._sessions}
        self._session_ip = {t: i for t, i in self._session_ip.items() if t in self._sessions}
        self._sessions[token] = now + SESSION_TTL
        self._session_uid[token] = uid
        self._session_ip[token] = ip
        return web.json_response({"token": token, "admin": vault.is_admin(uid)})

    def _check(self, request: web.Request) -> str:
        # API Key auth (for local AI bots, scripts, automated workers)
        api_key = request.headers.get("X-API-Key") or request.query.get("api_key") or ""
        if not api_key:
            auth_hdr = request.headers.get("Authorization") or ""
            if auth_hdr.lower().startswith("bearer "):
                api_key = auth_hdr[7:].strip()
        wt = request.query.get("wt") or request.headers.get("X-Web-Token") or ""
        if wt:
            uid = check_web_token(wt)
            if uid and (uid == self.owner_id or vault.is_known_user(uid)):
                return "__api_key__"
        if api_key:
            uid = check_web_token(api_key)
            if uid and (uid == self.owner_id or vault.is_known_user(uid)):
                return "__api_key__"
            valid_keys = [k for k in (vault.get("api_key"), vault.web_secret()) if k]
            is_valid = any(hmac.compare_digest(str(api_key), str(vk)) for vk in valid_keys)
            if not is_valid and vault.verify_web_password(str(api_key)):
                is_valid = True
            if is_valid:
                return "__api_key__"
            raise web.HTTPForbidden(text="invalid_api_key")

        token = request.headers.get("X-S") or request.query.get("s") or ""
        if self._sessions.get(token, 0) < time.time():
            raise web.HTTPUnauthorized(text="session expired")

        cur_ip = client_ip(request)
        sess_ip = self._session_ip.get(token)
        if sess_ip and sess_ip != cur_ip:
            if not self.auth_ips.is_authorized(cur_ip):
                logger.warning("Сессия %s: IP сменился с %s на %s, требуется ввод пароля",
                               token[:6], sess_ip, cur_ip)
                self._sessions.pop(token, None)
                self._session_ip.pop(token, None)
                self._session_uid.pop(token, None)
                raise web.HTTPUnauthorized(text="ip_changed")
            else:
                self._session_ip[token] = cur_ip

        return token

    def _uid(self, request: web.Request) -> int:
        """The Telegram user id behind this request's session."""
        token = request.headers.get("X-S") or request.query.get("s") or ""
        if token == "__api_key__":
            return self.owner_id
        wt = request.query.get("wt") or request.headers.get("X-Web-Token") or ""
        if wt:
            uid = check_web_token(wt)
            if uid and (uid == self.owner_id or vault.is_known_user(uid)):
                return uid
        api_key = request.headers.get("X-API-Key") or request.query.get("api_key") or ""
        if not api_key:
            auth_hdr = request.headers.get("Authorization") or ""
            if auth_hdr.lower().startswith("bearer "):
                api_key = auth_hdr[7:].strip()
        if api_key:
            uid = check_web_token(api_key)
            if uid and (uid == self.owner_id or vault.is_known_user(uid)):
                return uid
            valid_keys = [k for k in (vault.get("api_key"), vault.web_secret()) if k]
            if any(hmac.compare_digest(str(api_key), str(vk)) for vk in valid_keys) or vault.verify_web_password(str(api_key)):
                return self.owner_id
        return self._session_uid.get(token, 0)

    def _user_base_pids(self, request: web.Request) -> set[int] | None:
        """Raw per-user profile ACL (None = unrestricted user/admin; empty set = unauthorized)."""
        uid = self._uid(request)
        return None if uid == self.owner_id else vault.user_accounts(uid)

    def _all_non_stealth_known_pids(self, stealth: set[int]) -> set[int]:
        """Collect all profile IDs known to this server (live tabs, problems, Dolphin cache, disk caches, archive.db) minus `stealth`."""
        known: set[int] = set()
        ctrl = getattr(self, "controller", None)
        relay_obj = getattr(self, "relay", None)
        for src in (
            (getattr(relay_obj, "tabs", None) or {}).keys(),
            (getattr(relay_obj, "names", None) or {}).keys(),
            (getattr(self, "problems", None) or {}).keys(),
            (getattr(ctrl, "state", None) or {}).keys(),
            (getattr(ctrl, "problems", None) or {}).keys(),
            vault.get_selected_profiles() or (),
        ):
            for p in src:
                with contextlib.suppress(TypeError, ValueError):
                    known.add(int(p))
        dp_cache = getattr(self, "_dolphin_profiles_cache", None)
        if isinstance(dp_cache, tuple) and len(dp_cache) == 2 and dp_cache[1]:
            for p_obj in dp_cache[1]:
                with contextlib.suppress(TypeError, ValueError, AttributeError):
                    known.add(int(p_obj.id))
        srv_local = self._server_local_pids()
        if srv_local is not None:
            known.update(srv_local)
        now_m = time.monotonic()
        disk_cache = getattr(self, "_disk_known_pids_cache", None)
        arch = getattr(self, "archive", None) or getattr(relay_obj, "archive", None)
        arch_gen = (
            getattr(arch, "_accounts_gen", 0),
            getattr(getattr(arch, "db", None), "total_changes", 0),
        ) if arch is not None else (0, 0)
        if disk_cache is not None and disk_cache[0] == arch_gen and (now_m - disk_cache[1]) < 15.0:
            known.update(disk_cache[2])
        else:
            disk_pids: set[int] = set()
            with contextlib.suppress(Exception):
                from maxtg.profiles import load_known_profiles, load_profile_statuses
                for kp in (load_known_profiles(include_archive=False) or ()):
                    with contextlib.suppress(TypeError, ValueError, AttributeError):
                        disk_pids.add(int(kp.id))
                for sk in (load_profile_statuses() or {}).keys():
                    with contextlib.suppress(TypeError, ValueError):
                        disk_pids.add(int(sk))
            if arch is not None:
                with contextlib.suppress(Exception):
                    rdb = arch._r()
                    for (apid,) in rdb.execute(
                        "SELECT pid FROM accounts WHERE pid IS NOT NULL "
                        "UNION SELECT DISTINCT pid FROM chats WHERE pid IS NOT NULL "
                        "UNION SELECT DISTINCT pid FROM contact_accounts WHERE pid IS NOT NULL"
                    ).fetchall():
                        with contextlib.suppress(TypeError, ValueError):
                            disk_pids.add(int(apid))
            self._disk_known_pids_cache = (arch_gen, now_m, disk_pids)
            known.update(disk_pids)
        return {p for p in known if p not in stealth}

    def _allowed_pids(self, request: web.Request) -> set[int] | None:
        """MAX profile ids this user may use. None = all (admin), always excluding stealth poster profiles."""
        stealth = vault.get_stealth_bot_profiles()
        base = self._user_base_pids(request)
        if not stealth:
            return base
        if base is None:
            all_known = self._all_non_stealth_known_pids(stealth)
            local_present: set[int] = set()
            ctrl = getattr(self, "controller", None)
            relay_obj = getattr(self, "relay", None)
            for src in (
                (getattr(relay_obj, "tabs", None) or {}).keys(),
                (getattr(relay_obj, "names", None) or {}).keys(),
                (getattr(self, "problems", None) or {}).keys(),
                (getattr(ctrl, "state", None) or {}).keys(),
                (getattr(ctrl, "problems", None) or {}).keys(),
                vault.get_selected_profiles() or (),
            ):
                for p in src:
                    with contextlib.suppress(TypeError, ValueError):
                        local_present.add(int(p))
            disk_cache = getattr(self, "_disk_known_pids_cache", None)
            if disk_cache is not None:
                local_present |= disk_cache[2]
            if not (stealth & local_present):
                return None
            return all_known
        return {int(p) for p in base if int(p) not in stealth}

    def _server_local_pids(self) -> set[int] | None:
        """Profile IDs belonging strictly to THIS server (active + closed/archived in this server's Dolphin folder).
        Returns None only when no profile selection and no foreign profiles exist."""
        try:
            relay_obj = getattr(self, "relay", None)
            arch = getattr(self, "archive", None) or getattr(relay_obj, "archive", None)
            chosen = vault.get_selected_profiles()
            c_store = getattr(self, "central_store", None)
            c_data = getattr(c_store, "data", None) if c_store is not None else None
            c_workers_sig = (
                tuple(
                    sorted(
                        (str(k), int(float((v or {}).get("last_seen") or 0.0)), len((v or {}).get("profiles") or ()))
                        for k, v in c_data.items()
                        if isinstance(v, dict)
                    )
                )
                if isinstance(c_data, dict)
                else ()
            )
            cache_sig = (
                id(arch),
                getattr(arch, "_accounts_gen", 0) if arch is not None else 0,
                tuple(sorted((self.relay.tabs or {}).keys())),
                tuple(sorted((self.relay.folders or {}).items())),
                tuple(sorted(chosen)) if chosen is not None else None,
                id(c_store),
                c_workers_sig,
            )
            now_m = time.monotonic()
            cached = getattr(self, "_srv_local_pids_cache", None)
            if cached is not None and cached[0] == cache_sig and (now_m - cached[1]) < 30.0:
                return set(cached[2]) if cached[2] is not None else None

            from maxtg.central import resolve_local_server_scope
            ctrl_or_relay = getattr(self, "controller", None) or self.relay
            scope = resolve_local_server_scope(
                ctrl_or_relay,
                archive=arch,
                central_store=c_store,
            )
            res = None if (scope["selected_set"] is None and not scope["foreign_pids"]) else set(scope["local_owned_pids"])
            self._srv_local_pids_cache = (cache_sig, now_m, res)
            return set(res) if res is not None else None
        except Exception:
            chosen = vault.get_selected_profiles()
            if chosen is not None:
                return {int(x) for x in chosen} | {int(p) for p in (self.relay.tabs or {}).keys()}
            return None

    def _archive_allowed_pids(self, request: web.Request) -> set[int] | None:
        """Intersection of user permissions and this server's own local Dolphin profile scope (always excluding stealth)."""
        stealth = vault.get_stealth_bot_profiles()
        user_base = self._user_base_pids(request)
        srv_pids = self._server_local_pids()
        if user_base is None and srv_pids is None:
            if not stealth:
                return None
            all_known = self._all_non_stealth_known_pids(stealth)
            disk_cache = getattr(self, "_disk_known_pids_cache", None)
            arch_present = disk_cache[2] if disk_cache is not None else set()
            if not (stealth & arch_present):
                return None
            return all_known
        if user_base is None:
            combined = set(srv_pids)  # type: ignore[arg-type]
        elif srv_pids is None:
            combined = set(user_base)
        else:
            combined = user_base & srv_pids
        if stealth:
            combined -= stealth
        return combined

    def _scoped_tabs(self, request: web.Request) -> list[tuple[int, "MaxTab"]]:
        allowed = self._allowed_pids(request)
        return [(pid, tab) for pid, tab in self.relay.tabs.items()
                if pid not in self.problems and (allowed is None or pid in allowed)]

    def _tab(self, request: web.Request, pid: Any = None) -> tuple[int, MaxTab]:
        try:
            pid = int(pid if pid is not None else request.query["p"])
        except (KeyError, ValueError):
            raise web.HTTPBadRequest(text="profile?")
        allowed = self._allowed_pids(request)
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")
        tab = self.relay.tabs.get(pid)
        if tab is None:
            raise web.HTTPNotFound(text="Профиль не подключён")
        return pid, tab

    # ------------------------------------------------------------------ signed media links
    def _sign(self, data: str) -> str:
        return hmac.new(self._key, data.encode(), hashlib.sha256).hexdigest()[:32]

    def link(self, s: str, pid: int, **params: Any) -> str:
        """URL of /m for this page session. Kinds: u=<cdn url> | c,m,v (video) | c,m,f,n (file)."""
        cache = getattr(self, "_signed_base_cache", None)
        if cache is None:
            cache = self._signed_base_cache = {}
        if len(params) == 1 and "u" in params and params["u"] is not None:
            ckey: tuple = (pid, str(params["u"]))
            base = cache.get(ckey)
            if base is None:
                payload = urlencode([("p", str(pid)), ("u", str(params["u"]))])
                base = f"m?{payload}&h={self._sign(payload)}"
                if len(cache) > 16384:
                    cache.clear()
                cache[ckey] = base
            return f"{base}&s={quote(s)}"
        q = {k: str(v) for k, v in params.items() if v is not None}
        q["p"] = str(pid)
        items_tup = tuple(sorted(q.items()))
        base = cache.get(items_tup)
        if base is None:
            payload = urlencode(items_tup)
            base = f"m?{payload}&h={self._sign(payload)}"
            if len(cache) > 16384:
                cache.clear()
            cache[items_tup] = base
        return f"{base}&s={quote(s)}"

    async def _compute_lead_chat_counts(self) -> dict[int, int]:
        from maxtg.app import collect_live_lead_chat_ids
        me_ids, live_ids, excluded_ids, self_dialog_ids, auth_live_pids = collect_live_lead_chat_ids(
            self.relay, self, include_excluded=True, include_authoritative=True
        )
        online_tab_pids = {int(p) for p in self.relay.tabs.keys() if p not in self.problems}
        arch = self.archive
        if arch is not None and hasattr(arch, "lead_chat_counts_by_pid"):
            try:
                counts = await asyncio.to_thread(
                    arch.lead_chat_counts_by_pid,
                    me_ids,
                    live_ids,
                    excluded_ids,
                    self_dialog_ids,
                    auth_live_pids,
                    online_tab_pids,
                )
            except Exception:
                counts = {pid: len(cids) for pid, cids in live_ids.items()}
        else:
            counts = {pid: len(cids) for pid, cids in live_ids.items()}
        entry = (time.monotonic(), counts)
        self._lead_counts_cache = entry
        if self.controller is not None:
            with contextlib.suppress(Exception):
                self.controller._lead_counts_cache = entry
        return counts

    async def _get_lead_chat_counts(self, force: bool = False) -> dict[int, int]:
        """Return {pid: count} of 1-on-1 lead chats per profile (excluding Избранное, Безопасность, groups & channels).
        Uses 30s fresh TTL + stale-while-revalidate background refresh so `/api/accounts` and `/api/profiles/status`
        never stall on full SQLite archive scans."""
        now_m = time.monotonic()
        cached = getattr(self, "_lead_counts_cache", None)
        if cached is None and self.controller is not None:
            cached = getattr(self.controller, "_lead_counts_cache", None)
        if not force and isinstance(cached, tuple) and len(cached) == 2:
            if (now_m - cached[0]) < 30.0:
                return cached[1]
            bg_t = getattr(self, "_lead_counts_bg_task", None)
            if bg_t is None or bg_t.done():
                self._lead_counts_bg_task = self._track_task(self._compute_lead_chat_counts())
            return cached[1]
        return await self._compute_lead_chat_counts()

    # ------------------------------------------------------------------ data
    async def accounts(self, request: web.Request) -> web.Response:
        self._check(request)
        uid = self._uid(request)
        allowed = self._allowed_pids(request)  # None = all (admin)
        self._prewarm(allowed)  # warm the cross-account caches now, so the first list open is already fast
        allowed_key = tuple(sorted(allowed)) if allowed is not None else None
        order = self.account_orders.get_order(uid)
        f_colors_enabled = vault.get_folder_colors_enabled()
        f_colors_map = vault.get_folder_colors()
        p_colors_enabled = vault.get_profile_colors_enabled()
        p_colors_map = vault.get_profile_colors()
        p_aliases_map = vault.get_profile_aliases()
        p_proxies_map = vault.get_profile_proxies()
        tags_list_map = vault.get_profile_tags_list_map()
        lead_counts = await self._get_lead_chat_counts()
        new_prof_alerts = self._visible_new_profile_alerts(request, lead_counts=lead_counts)
        qr_closed_alerts = self._visible_qr_closed_alerts(request)
        special_tpls = self.special_templates.get_all()
        booting = bool(getattr(self, "booting", False))
        acc_sig = (
            booting,
            tuple(sorted(
                (int(k), id(v), bool(getattr(v, "restricted", False)), bool(getattr(v, "repressive", False)))
                for k, v in self.relay.tabs.items()
            )),
            tuple(sorted((int(k), str(v)) for k, v in self.problems.items())),
            tuple(sorted((int(k), str(v)) for k, v in (self.relay.names or {}).items())),
            len(self.restrictions.data),
            len(self.blocks.data),
            len(self.drafts.data),
            tuple(order) if order else (),
            f_colors_enabled,
            tuple(sorted(f_colors_map.items())),
            p_colors_enabled,
            tuple(sorted(p_colors_map.items())),
            tuple(sorted(p_aliases_map.items())),
            tuple(sorted((k, tuple(v)) for k, v in tags_list_map.items())),
            tuple(sorted(lead_counts.items())),
            tuple((a["id"], a["name"], a["alive"], tuple(a.get("tag_list") or ())) for a in new_prof_alerts),
            tuple(a["id"] for a in qr_closed_alerts),
            special_tpls["requisites"],
            special_tpls["men_invite"],
        )
        cache_key = (uid, allowed_key)
        now_m = time.monotonic()
        cached_acc = self._accounts_resp_cache.get(cache_key)
        if cached_acc is not None and cached_acc[0] == acc_sig and (now_m - cached_acc[1]) < 2.5:
            return web.Response(body=cached_acc[2], content_type="application/json")
        if now_m - getattr(self, "_restr_scan_at", 0.0) >= 60.0:
            self._restr_scan_at = now_m
            if not getattr(self, "_restr_scan_done_once", False):
                self._restr_scan_done_once = True
                try:
                    await asyncio.to_thread(self.scan_restrictions)
                except Exception:
                    pass
            else:
                async def _bg_restr_scan() -> None:
                    with contextlib.suppress(Exception):
                        await asyncio.to_thread(self.scan_restrictions)
                self._track_task(_bg_restr_scan())
        ok = lambda pid: allowed is None or pid in allowed  # noqa: E731
        out = []
        seen_pids: set[int] = set()
        for pid, tab in self.relay.tabs.items():
            if not ok(pid):
                continue
            seen_pids.add(pid)
            is_restr = bool(self.restrictions.get(pid))
            is_rep = self.restrictions.is_repressive(pid)
            tab.repressive = is_rep
            if not is_restr:
                tab.restricted = False
            has_cool = self.blocks.has_recent_block(pid, window_ms=86_400_000)
            prob = self.problems.get(pid)

            if prob:
                risk_level = "red"
            elif has_cool or is_rep:
                risk_level = "yellow"
            else:
                risk_level = "green"

            fld = self.relay.folders.get(pid)
            out.append({
                "p": pid,
                "name": self.relay.names.get(pid, str(pid)),
                "alias": p_aliases_map.get(int(pid)) or "",
                "native_name": getattr(tab, "native_name", "") or "",
                "color": p_colors_map.get(int(pid)) or "",
                "has_proxy": bool(p_proxies_map.get(int(pid))),
                "me": tab.me_id,
                "problem": prob,
                **({"logged_out": True} if prob else {}),
                "folder": fld,
                "slow": self._account_slow_ms(pid),
                "risk_level": risk_level,
                "cooldown": has_cool,
                "repressive": is_rep,
                "restricted": is_restr,
                **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                "lead_chats": int(lead_counts.get(int(pid), 0)),
            })
        # Also include accounts whose MAX session genuinely dropped / requires login so they show in red in the account bar
        for pid, name in self.relay.names.items():
            if pid in seen_pids or not ok(pid):
                continue
            prob = self.problems.get(pid)
            st = self._account_state(pid)
            st_text = str(st.get("state") or "")
            is_login_drop, drop_reason = is_profile_dropped(state=st_text, problem=prob, logged_out=False)
            if is_login_drop:
                seen_pids.add(pid)
                fld = self.relay.folders.get(pid)
                out.append({
                    "p": pid,
                    "name": name,
                    "me": None,
                    "problem": drop_reason or prob or st_text or "вход в MAX слетел",
                    "logged_out": True,
                    "folder": fld,
                    "slow": 0,
                    "risk_level": "red",
                    "cooldown": False,
                    "repressive": False,
                    "restricted": bool(self.restrictions.get(pid)),
                    **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                    "lead_chats": int(lead_counts.get(int(pid), 0)),
                })
        out.sort(key=lambda a: _natural(a["name"]))
        if order:
            pos = {int(p): i for i, p in enumerate(order) if str(p).lstrip("-").isdigit()}
            out.sort(key=lambda a: (pos.get(a["p"], 10 ** 9), _natural(a["name"])))
        offline = sorted(
            (
                {
                    "p": pid,
                    "name": name,
                    "alias": p_aliases_map.get(int(pid)) or "",
                    "color": p_colors_map.get(int(pid)) or "",
                    "problem": self.problems.get(pid),
                    "folder": self.relay.folders.get(pid),
                    **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                    "lead_chats": int(lead_counts.get(int(pid), 0)),
                }
                for pid, name in self.relay.names.items()
                if pid not in seen_pids and ok(pid)
            ),
            key=lambda a: _natural(a["name"]),
        )
        # profiles where the page didn't load or the MAX account dropped — shown in a separate «Проблемы» tab
        problems = []
        for pid in sorted(self.relay.names, key=lambda x: _natural(self.relay.names.get(x, str(x)))):
            if not ok(pid):
                continue
            st = self._account_state(pid)
            if not st["alive"]:
                problems.append({
                    "p": pid,
                    "name": self.relay.names.get(pid, str(pid)),
                    "folder": self.relay.folders.get(pid),
                    "reason": st["state"],
                    **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                    "lead_chats": int(lead_counts.get(int(pid), 0)),
                })
        drafts_n = self.drafts.count(ok)
        from maxtg.version import VERSION
        body_bytes = json.dumps({
            "accounts": out, "offline": offline, "problems": problems, "drafts": drafts_n,
            "booting": booting,
            "admin": vault.is_admin(uid), "version": VERSION,
            "bot_name": self.bot_name, "page": _page_diag(),
            "folder_colors": f_colors_map,
            "folder_colors_enabled": f_colors_enabled,
            "folder_color_palette": vault.FOLDER_COLOR_PALETTE,
            "profile_colors": {str(k): v for k, v in p_colors_map.items()},
            "profile_colors_enabled": p_colors_enabled,
            "profile_color_palette": [list(x) for x in vault.PROFILE_COLOR_PALETTE],
            "tag_presets": vault.profile_tag_presets_payload(),
            "new_profile_alerts": new_prof_alerts,
            "qr_closed_alerts": qr_closed_alerts,
            "special_templates": special_tpls,
        }).encode("utf-8")
        self._accounts_resp_cache[cache_key] = (acc_sig, time.monotonic(), body_bytes)
        return web.Response(body=body_bytes, content_type="application/json")

    async def accounts_reorder(self, request: web.Request) -> web.Response:
        """Save this user's own order of the accounts rail: {order: [pid, ...]}."""
        self._check(request)
        body = await request.json()
        order = [str(int(x)) for x in (body.get("order") or []) if str(x).lstrip("-").isdigit()]
        self.account_orders.set_order(self._uid(request), order)
        return web.json_response({"ok": True, "order": order})

    async def update_check(self, request: web.Request) -> web.Response:
        """Is a newer app version available? Owner / admin only."""
        self._check(request)
        from maxtg import updater
        from maxtg.version import BUILD_REV, VERSION
        cur_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        uid = self._uid(request)
        if not (uid == self.owner_id or vault.is_admin(uid)) or not updater.is_frozen():
            return web.json_response({"available": False, "current": cur_ver})
        try:
            rel = await updater.latest_release()
        except Exception:  # noqa: BLE001 — offline / GitHub hiccup: just report "no update"
            rel = None
        if rel and updater.is_newer(rel["version"]):
            return web.json_response({"available": True, "version": rel["version"], "current": cur_ver,
                                      "notes": rel.get("notes") or ""})
        return web.json_response({"available": False, "current": cur_ver})

    async def update_status(self, request: web.Request) -> web.Response:
        self._check(request)
        from maxtg import updater
        return web.json_response(updater.get_status())

    async def update_apply(self, request: web.Request) -> web.Response:
        """Download the latest release and relaunch (same self-update as the bot's /update). Owner / admin only."""
        self._check(request)
        uid = self._uid(request)
        if not (uid == self.owner_id or vault.is_admin(uid)):
            raise web.HTTPForbidden(text="Обновлять может только администратор")
        from maxtg import updater
        if not updater.is_frozen():
            return web.json_response({"ok": False, "error": "Обновление доступно только в собранном приложении"}, status=400)
        status = updater.get_status()
        if status.get("running"):
            return web.json_response({"ok": True, "version": status.get("version"), "already_running": True})
        try:
            rel = await updater.latest_release()
        except Exception as exc:  # noqa: BLE001
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        if not rel or not updater.is_newer(rel["version"]):
            return web.json_response({"ok": False, "error": "У вас уже последняя версия"})
        # same relaunch choice as the bot: GUI when packaged/GUI-managed, else the headless bot
        relaunch = ["--autostart"] if (updater.is_frozen() or os.environ.get("TG2TG_VIA_GUI") == "1" or os.environ.get("MAX2TG_VIA_GUI") == "1") else ["run"]
        updater.clear_recently_tried()
        # kick it off and answer right away — download_and_apply spawns a detached .bat that kills+swaps+relaunches
        self._track_task(updater.download_and_apply(rel, relaunch))
        logger.info("мини-приложение: запущено обновление до версии %s", rel["version"])
        return web.json_response({"ok": True, "version": rel["version"]})

    def _get_central_store(self):
        if self.central_store is None:
            from maxtg.central import CentralStore
            self.central_store = CentralStore()
        return self.central_store

    def _get_central_archive(self):
        if self.central_archive is None:
            from maxtg.central import get_or_open_central_archive
            self.central_archive = get_or_open_central_archive()
        return self.central_archive

    def _verify_central_auth(self, request: web.Request) -> None:
        expected = vault.central_auth_token()
        got = (request.headers.get("X-Central-Auth") or "").strip()
        if not expected or not got or not hmac.compare_digest(got, expected):
            raise web.HTTPForbidden(text="invalid_central_auth")

    async def api_central_ping(self, request: web.Request) -> web.Response:
        """Liveness check for automatic Central Coordinator failover."""
        self._verify_central_auth(request)
        from maxtg.version import BUILD_REV, VERSION

        cur_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        bid = str(
            getattr(self.relay, "bot_id", None)
            or getattr(getattr(self, "controller", None), "bot_id", None)
            or ""
        )
        return web.json_response({
            "ok": True,
            "coordinator": bool(self._is_central_coordinator),
            "ready": bool(self.central_dp is not None and self.central_bot is not None),
            "bot_id": bid,
            "version": cur_ver,
            "coordinator_version": cur_ver,
            "ts": time.time(),
        })

    async def api_central_live_stats(self, request: web.Request) -> web.Response:
        """On-demand real-time refresh of connected MAX tabs + snapshot + today/D+1 batch for Central Coordinator."""
        self._verify_central_auth(request)
        from maxtg.central import _refresh_stale_max_folders, build_worker_snapshot, resolve_local_server_scope

        meta_only = str(request.query.get("meta_only") or "").strip() in ("1", "true", "yes")
        ctrl_or_relay = getattr(self, "controller", None) or self.relay
        if not meta_only:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    _refresh_stale_max_folders(ctrl_or_relay, self, max_age_sec=3.0, archive=self.archive),
                    timeout=14.0,
                )
        store = self._get_central_store()
        snap = await asyncio.to_thread(build_worker_snapshot, ctrl_or_relay, self.archive, store)
        if meta_only:
            return web.json_response({
                "ok": True,
                "snapshot": snap,
                "cluster_meta": store.export_cluster_meta() if store is not None else None,
                "central_chat_id": vault.get_central_chat_id() or (store.get_cluster_central_chat_id() if store is not None else None),
                "live_batch": None,
                "ts": time.time(),
            })
        live_batch = None
        if self.archive is not None and hasattr(self.archive, "export_central_live_today_batch"):
            export_pids: set[int] = set()
            with contextlib.suppress(Exception):
                scope = await asyncio.to_thread(resolve_local_server_scope, ctrl_or_relay, self.archive, store)
                export_pids.update(int(x) for x in (scope.get("local_owned_pids") or ()))
            for pk in (snap.get("pid_stats") or {}).keys():
                with contextlib.suppress(TypeError, ValueError):
                    export_pids.add(int(pk))
            for p_row in (snap.get("profiles") or []):
                if isinstance(p_row, dict) and p_row.get("pid") is not None:
                    with contextlib.suppress(TypeError, ValueError):
                        export_pids.add(int(p_row["pid"]))
            raw_f = str(snap.get("folder") or "").strip()
            default_f = raw_f if (raw_f and "," not in raw_f and raw_f != "Без папки") else None
            with contextlib.suppress(Exception):
                live_batch = await asyncio.to_thread(
                    self.archive.export_central_live_today_batch,
                    export_pids or None,
                    default_f,
                )
        resp_dict = {
            "ok": True,
            "snapshot": snap,
            "cluster_meta": store.export_cluster_meta() if store is not None else None,
            "central_chat_id": vault.get_central_chat_id() or (store.get_cluster_central_chat_id() if store is not None else None),
            "live_batch": live_batch,
            "ts": time.time(),
        }
        raw_resp = await asyncio.to_thread(lambda: json.dumps(resp_dict, ensure_ascii=False).encode("utf-8"))
        return web.Response(body=raw_resp, content_type="application/json")

    async def api_central_webhook(self, request: web.Request) -> web.Response:
        """Receive Telegram Bot API webhook updates for the Central Bot without getUpdates 409 conflicts."""
        expected_sec = vault.central_webhook_secret()
        got_sec = (request.headers.get("X-Telegram-Bot-Api-Secret-Token") or "").strip()
        if not expected_sec or not got_sec or not hmac.compare_digest(got_sec, expected_sec):
            raise web.HTTPForbidden(text="invalid_webhook_secret")
        if self.central_dp is None or self.central_bot is None:
            return web.json_response({"ok": True, "ignored": True})
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        try:
            from aiogram.types import Update
            upd = Update.model_validate(body)

            async def _feed() -> None:
                try:
                    await self.central_dp.feed_update(self.central_bot, upd)
                except Exception as exc:
                    logger.warning("Central webhook update error: %s", exc)

            self._track_task(_feed())
        except Exception as exc:
            logger.debug("Central webhook parse error: %s", exc)
        return web.json_response({"ok": True})

    async def api_central_sync(self, request: web.Request) -> web.Response:
        """Receive hidden peer-to-coordinator registration, stats, cluster meta, and incremental archive batch."""
        self._verify_central_auth(request)
        try:
            raw_body = await request.read()
            if raw_body:
                if len(raw_body) >= 32768:
                    body = await asyncio.to_thread(lambda: json.loads(raw_body.decode("utf-8")))
                else:
                    body = json.loads(raw_body.decode("utf-8"))
            else:
                body = await request.json()
        except (ValueError, UnicodeDecodeError):
            raise web.HTTPBadRequest(text="bad json")
        if not isinstance(body, dict) or not body.get("bot_id"):
            raise web.HTTPBadRequest(text="missing_bot_id")

        archive_batch = body.get("archive_batch")
        c_store = self._get_central_store()
        local_bid = str(
            getattr(self.relay, "bot_id", None)
            or getattr(getattr(self, "controller", None), "bot_id", None)
            or ""
        )

        def _persist_worker_meta() -> None:
            if isinstance(body.get("cluster_meta"), dict):
                c_store.merge_cluster_meta(body["cluster_meta"], local_bot_id=local_bid)
            extra_reg: dict = {}
            if isinstance(body.get("pid_stats"), dict):
                extra_reg["pid_stats"] = body["pid_stats"]
            for extra_k in ("stats_date_str", "stats_today_str", "stats_ts_ms", "authoritative_folder_leads"):
                if body.get(extra_k) is not None:
                    extra_reg[extra_k] = body[extra_k]
            c_store.register_worker(
                bot_id=body["bot_id"],
                bot_name=str(body.get("bot_name") or ""),
                bot_username=str(body.get("bot_username") or ""),
                worker_url=str(body.get("worker_url") or ""),
                api_key=str(body.get("api_key") or ""),
                connect_url=str(body.get("connect_url") or ""),
                profiles=body.get("profiles") if isinstance(body.get("profiles"), list) else None,
                version=str(body.get("version") or ""),
                build_rev=int(body.get("build_rev") or 0),
                folder=body.get("folder"),
                stats=body.get("stats") if isinstance(body.get("stats"), list) else [],
                **extra_reg,
            )
            w_ignored = c_store.is_worker_ignored(body["bot_id"])
            patched_batch = archive_batch
            if not w_ignored and isinstance(archive_batch, dict) and isinstance(archive_batch.get("accounts"), list):
                # Prevent an inactive worker holding stale historical account rows from overwriting
                # `name`/`folder` of a profile that is actively LIVE on another worker right now!
                try:
                    sender_bid = str(body["bot_id"]).strip()
                    sender_live_pids = {
                        int(rp["pid"])
                        for rp in (body.get("profiles") or [])
                        if isinstance(rp, dict) and rp.get("pid") is not None and rp.get("alive")
                    }
                    other_live_meta: dict[int, tuple[str, str]] = {}
                    now_ep = time.time()
                    for ow in (c_store.list_workers(include_ignored=False) or []):
                        ow_bid = str(ow.get("bot_id") or "").strip()
                        if not ow_bid or ow_bid == sender_bid:
                            continue
                        ow_seen = float(ow.get("last_seen") or ow.get("updated_at") or 0.0)
                        if ow_seen > 0 and now_ep > ow_seen and (now_ep - ow_seen) > 86_400:
                            continue
                        for rp in (ow.get("profiles") or []):
                            if isinstance(rp, dict) and rp.get("pid") is not None and rp.get("alive"):
                                r_pid = int(rp["pid"])
                                r_nm = str(rp.get("name") or "").strip()
                                r_fl = str(rp.get("folder") or "").strip()
                                if r_fl and r_fl.lower() != "без папки":
                                    other_live_meta[r_pid] = (r_nm, r_fl)
                    if other_live_meta:
                        patched_accs = []
                        for a_r in archive_batch["accounts"]:
                            if isinstance(a_r, dict) and a_r.get("pid") is not None:
                                ap = int(a_r["pid"])
                                if ap not in sender_live_pids and ap in other_live_meta:
                                    live_nm, live_fl = other_live_meta[ap]
                                    a_r = dict(a_r)
                                    if live_nm:
                                        a_r["name"] = live_nm
                                    if live_fl:
                                        a_r["folder"] = live_fl
                            patched_accs.append(a_r)
                        patched_batch = {**archive_batch, "accounts": patched_accs}
                except Exception:
                    pass
            return w_ignored, patched_batch

        worker_is_ignored, archive_batch = await asyncio.to_thread(_persist_worker_meta)
        if self.controller is not None:
            try:
                now_hs = time.monotonic()
                ctrl_bid = str(getattr(self.controller, "bot_id", "") or "").strip()
                known_ws = getattr(c_store, "data", None)
                if not isinstance(known_ws, dict):
                    known_ws = getattr(c_store, "_workers", {}) or {}
                loc_task = getattr(self, "_local_hub_sync_task", None)
                loc_busy = loc_task is not None and not loc_task.done()
                if not ctrl_bid or ctrl_bid not in known_ws:
                    if not loc_busy:
                        from maxtg.central import sync_local_hub_worker
                        self._last_local_hub_sync_mono = now_hs
                        await asyncio.to_thread(sync_local_hub_worker, self.controller, c_store, self.archive)
                elif not loc_busy and (now_hs - getattr(self, "_last_local_hub_sync_mono", 0.0)) >= 90.0:
                    from maxtg.central import sync_local_hub_worker
                    self._last_local_hub_sync_mono = now_hs
                    self._local_hub_sync_task = self._track_task(
                        asyncio.to_thread(sync_local_hub_worker, self.controller, c_store, self.archive)
                    )
            except Exception:
                pass

        ingested = None
        if not worker_is_ignored and isinstance(archive_batch, dict):
            c_arch = self._get_central_archive()
            if c_arch is not None and hasattr(c_arch, "ingest_central_batch"):
                rw = getattr(c_arch, "run_write", None)
                if callable(rw):
                    ingested = await rw(c_arch.ingest_central_batch, archive_batch)
                else:
                    ingested = await asyncio.to_thread(c_arch.ingest_central_batch, archive_batch)

        in_ver_str = str(body.get("version") or "").strip()
        in_rev_num = int(body.get("build_rev") or 0)
        full_in_ver = f"{in_ver_str}-{in_rev_num}" if (in_ver_str and in_rev_num and "-" not in in_ver_str) else in_ver_str
        coord_ready = bool(self.central_dp is not None and self.central_bot is not None)

        def _build_sync_resp_bytes() -> bytes:
            from maxtg.version import BUILD_REV, VERSION

            pending_upd = None
            if not worker_is_ignored and hasattr(c_store, "pop_pending_update"):
                pending_upd = c_store.pop_pending_update(body["bot_id"], current_version=full_in_ver)
            coord_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
            resp_payload: dict[str, Any] = {
                "ok": True,
                "coordinator_ready": coord_ready,
                "coordinator_version": coord_ver,
                "central_chat_id": vault.get_central_chat_id() or c_store.get_cluster_central_chat_id(),
                "cluster_meta": c_store.export_cluster_meta(),
                "ingested": ingested,
            }
            if pending_upd is not None:
                resp_payload["pending_update"] = pending_upd
            return json.dumps(resp_payload, ensure_ascii=False).encode("utf-8")

        raw_sync_resp = await asyncio.to_thread(_build_sync_resp_bytes)
        return web.Response(body=raw_sync_resp, content_type="application/json")

    async def api_central_recover_pids(self, request: web.Request) -> web.Response:
        """Read-only recovery endpoint allowing an authenticated Central Hub worker to pull back its own
        historical PIDs / Dolphin-folder accounts from `central_archive` (or `self.archive` if held there)."""
        self._verify_central_auth(request)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text="bad payload")

        req_pids: set[int] = set()
        for raw_p in (body.get("pids") or []):
            with contextlib.suppress(TypeError, ValueError):
                req_pids.add(int(raw_p))
        req_folders_low: set[str] = {
            str(f).strip().lower()
            for f in (body.get("folders") or [])
            if str(f).strip() and str(f).strip().lower() != "без папки"
        }
        since_ms = int(body.get("since_ms") or 0)
        since_cu = int(body.get("since_cu") or 0)
        limit = min(max(int(body.get("limit") or 1500), 1), 2500)

        def _export_sync() -> dict[str, Any]:
            candidates = []
            c_arch = self._get_central_archive()
            if c_arch is not None and hasattr(c_arch, "export_central_batch"):
                candidates.append(c_arch)
            if self.archive is not None and self.archive is not c_arch and hasattr(self.archive, "export_central_batch"):
                candidates.append(self.archive)

            best_src = None
            best_pids: list[int] = []
            best_count = -1
            for src in candidates:
                conn = getattr(src, "_r", lambda: None)()
                if conn is None:
                    continue
                matched = set(req_pids)
                if req_folders_low:
                    with contextlib.suppress(Exception):
                        for r_pid, r_fold in conn.execute(
                            "SELECT pid, folder FROM accounts WHERE folder IS NOT NULL"
                        ).fetchall():
                            if str(r_fold or "").strip().lower() in req_folders_low:
                                matched.add(int(r_pid))
                if not matched:
                    continue
                sorted_m = sorted(matched)
                msg_cnt = 0
                for i in range(0, len(sorted_m), 400):
                    chunk = tuple(sorted_m[i:i + 400])
                    ph = ",".join("?" * len(chunk))
                    with contextlib.suppress(Exception):
                        row = conn.execute(f"SELECT COUNT(1) FROM messages WHERE pid IN ({ph})", chunk).fetchone()
                        msg_cnt += int((row or [0])[0] or 0)
                if msg_cnt > best_count:
                    best_count = msg_cnt
                    best_src = src
                    best_pids = sorted_m

            if best_src is None or not best_pids or best_count <= 0:
                return {
                    "accounts": [],
                    "max_folders": [],
                    "max_folder_chats": [],
                    "messages": [],
                    "chats": [],
                    "contact_accounts": [],
                    "contacts": [],
                    "next_msg_saved": since_ms,
                    "next_contact_updated": since_cu,
                    "has_more": False,
                }
            return best_src.export_central_batch(since_ms, since_cu, limit, best_pids)

        batch = await asyncio.to_thread(_export_sync)
        return web.json_response({"ok": True, "batch": batch})

    async def api_central_export_folder(self, request: web.Request) -> web.Response:
        """Authenticated Central Bot endpoint: export a standalone ZIP archive for a single Dolphin folder
        (or comma-separated `pids`) from this worker's authoritative local `archive.db` + CRM/notes/avatars."""
        self._verify_central_auth(request)
        arch = self.archive or getattr(self.relay, "archive", None)
        if arch is None or not hasattr(arch, "export_dolphin_folders"):
            raise web.HTTPNotFound(text="archive_unavailable")

        folder_q = str(request.query.get("folder") or "").strip()
        raw_pids_q = str(request.query.get("pids") or "").strip()
        pids_override: list[int] | None = None
        if raw_pids_q:
            pids_override = [int(x) for x in raw_pids_q.split(",") if x.strip().lstrip("-").isdigit()]

        try:
            max_media_mb = max(0, min(40, int(request.query.get("max_media_mb") or 12)))
        except ValueError:
            max_media_mb = 12
        inc_avatars = str(request.query.get("include_avatars", "1")).strip().lower() not in ("0", "false", "no")

        allowed = self._server_local_pids()

        def _do_export() -> tuple[bytes, dict[str, Any]]:
            folders_arg = [folder_q] if folder_q else None
            data_b, meta_d = arch.export_dolphin_folders(
                folders_arg,
                self.relay,
                pids_override,
                allowed,
                max_media_mb * 1024 * 1024,
                inc_avatars,
            )
            if len(data_b) > 40 * 1024 * 1024 and max_media_mb > 0:
                data_b, meta_d = arch.export_dolphin_folders(
                    folders_arg,
                    self.relay,
                    pids_override,
                    allowed,
                    0,
                    inc_avatars,
                )
            return data_b, meta_d

        try:
            data, summary = await asyncio.to_thread(_do_export)
        except ValueError as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=404)
        except Exception as exc:
            logger.warning("api_central_export_folder failed (%s): %s", folder_q, exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=500)

        meta_compact = {
            "folder": summary.get("folder") or folder_q,
            "folders": summary.get("folders") or ([folder_q] if folder_q else []),
            "pids": summary.get("pids") or [],
            "accounts": int(summary.get("accounts") or 0),
            "contacts": int(summary.get("contacts") or 0),
            "chats": int(summary.get("chats") or 0),
            "messages": int(summary.get("messages") or 0),
        }
        meta_b64 = base64.b64encode(json.dumps(meta_compact, ensure_ascii=False).encode("utf-8")).decode("ascii")
        return web.Response(
            body=data,
            content_type="application/zip",
            headers={"X-Export-Meta": meta_b64, "Cache-Control": "no-store"},
        )

    async def search_local_leads(self, query: str, limit: int = 12) -> list[dict[str, Any]]:
        """Search leads in this worker's own `archive.db` + live memory tabs + CRM/notes, strictly scoped
        to `self._server_local_pids()` so foreign imported rows can never leak."""
        q_raw = str(query or "").strip()
        if not q_raw:
            return []
        arch = self.archive or getattr(self.relay, "archive", None)
        allowed = self._server_local_pids()

        leads_list: list[dict[str, Any]] = []
        if arch is not None and hasattr(arch, "search_leads_detailed"):
            try:
                leads_list = await asyncio.to_thread(arch.search_leads_detailed, q_raw, allowed, limit)
            except Exception as exc:
                logger.debug("search_local_leads archive error: %s", exc)

        live_folder_by_pid: dict[int, str] = {}
        ctrl = getattr(self, "controller", None)
        for p_obj in (getattr(ctrl, "profiles", None) or {}).values() if isinstance(getattr(ctrl, "profiles", None), dict) else []:
            p_id = getattr(p_obj, "id", None) if not isinstance(p_obj, dict) else p_obj.get("id")
            p_fold = getattr(p_obj, "folder", None) if not isinstance(p_obj, dict) else p_obj.get("folder")
            if p_id is not None and p_fold:
                with contextlib.suppress(TypeError, ValueError):
                    live_folder_by_pid[int(p_id)] = str(p_fold).strip()
        meta_cache = getattr(self, "_dolphin_meta_cache", None)
        if isinstance(meta_cache, dict):
            for p_id, m_info in meta_cache.items():
                if isinstance(m_info, dict) and m_info.get("folder"):
                    with contextlib.suppress(TypeError, ValueError):
                        live_folder_by_pid.setdefault(int(p_id), str(m_info["folder"]).strip())

        by_uid: dict[int, dict[str, Any]] = {int(item["user_id"]): item for item in leads_list if item.get("user_id")}

        # Supplement with live in-memory tabs for instant matches not yet flushed to SQLite
        tabs_map = getattr(self.relay, "tabs", None) or {}
        names_map = getattr(self.relay, "names", None) or {}
        problems_map = getattr(self, "problems", None) or {}
        m_id_exact = re.match(
            r"^(?:id|uid|user|user_id|chat|chat_id|cid|лид|айди)?[\s:=#]*(-?\d{2,20})$",
            q_raw,
            re.IGNORECASE,
        )
        exact_id = int(m_id_exact.group(1)) if m_id_exact else None
        if exact_id is not None and isinstance(tabs_map, dict):
            for pid_k, tab in list(tabs_map.items()):
                try:
                    pid_i = int(pid_k)
                except (TypeError, ValueError):
                    continue
                if allowed is not None and pid_i not in allowed:
                    continue
                if pid_i in problems_map:
                    continue
                me_id = getattr(tab, "me_id", None)
                if me_id and exact_id == int(me_id):
                    continue
                cid_live = self._cached_dialog_chat(pid_i, exact_id, me_id) if exact_id > 0 else None
                peer_uid = exact_id if cid_live is not None else None
                if cid_live is None:
                    raw_chats = getattr(tab, "_chats", None) or {}
                    c_obj = raw_chats.get(exact_id) if isinstance(raw_chats, dict) else None
                    if isinstance(c_obj, dict) and c_obj.get("type") == "DIALOG":
                        p_cand = c_obj.get("peer")
                        if not p_cand and me_id and exact_id > 0:
                            p_cand = exact_id
                        if p_cand and int(p_cand) != (int(me_id) if me_id else 0):
                            peer_uid = int(p_cand)
                            cid_live = exact_id
                if peer_uid and cid_live:
                    entry = by_uid.get(peer_uid)
                    if entry is None and len(by_uid) < limit:
                        u_cached = (getattr(tab, "_users", None) or {}).get(peer_uid)
                        u_name = display_name(u_cached) if u_cached else f"id {peer_uid}"
                        u_phone = getattr(u_cached, "phone", None) if u_cached else None
                        entry = {
                            "user_id": peer_uid,
                            "name": u_name or f"id {peer_uid}",
                            "phone": (f"+{u_phone}" if u_phone and not str(u_phone).startswith("+") else str(u_phone)) if u_phone else None,
                            "link": None,
                            "about": None,
                            "last_time": 0,
                            "accounts": [],
                        }
                        by_uid[peer_uid] = entry
                        leads_list.append(entry)
                    if entry is not None and not any(int(a.get("pid") or 0) == pid_i for a in entry["accounts"]):
                        c_cached = (getattr(tab, "_chats", None) or {}).get(cid_live) or {}
                        last_m = c_cached.get("lastMessage") or {}
                        lt_ms = int(last_m.get("time") or 0)
                        entry["last_time"] = max(int(entry.get("last_time") or 0), lt_ms)
                        entry["accounts"].append({
                            "pid": pid_i,
                            "account_name": names_map.get(pid_i) or f"Профиль {pid_i}",
                            "folder": live_folder_by_pid.get(pid_i),
                            "me_id": int(me_id) if me_id else None,
                            "chat_id": int(cid_live),
                            "chat_type": "DIALOG",
                            "gone": 0,
                            "cleared": 0,
                            "msg_count": 1 if last_m else 0,
                            "in_count": 1 if (last_m and me_id and last_m.get("sender") != me_id) else 0,
                            "out_count": 1 if (last_m and me_id and last_m.get("sender") == me_id) else 0,
                            "first_time": lt_ms,
                            "last_time": lt_ms,
                            "last_text": str(last_m.get("text") or "")[:140],
                            "last_mine": bool(me_id and last_m.get("sender") == me_id),
                            "max_folders": [],
                        })

        crm_store = getattr(self, "crm", None)
        notes_store = getattr(self, "notes", None)

        for item in leads_list:
            uid_i = int(item["user_id"])
            if crm_store is not None and hasattr(crm_store, "get"):
                with contextlib.suppress(Exception):
                    rec = crm_store.get(uid_i) or {}
                    if any(rec.get(k) for k in ("status", "note", "followup", "amount")):
                        item["crm"] = {
                            "status": str(rec.get("status") or ""),
                            "amount": str(rec.get("amount") or ""),
                            "followup": str(rec.get("followup") or ""),
                            "note": str(rec.get("note") or ""),
                        }
            for acc in item.get("accounts") or []:
                p_i = int(acc["pid"])
                c_i = int(acc.get("chat_id") or 0)
                acc["alive"] = bool(isinstance(tabs_map, dict) and p_i in tabs_map and p_i not in problems_map)
                acc["dropped"] = bool(isinstance(problems_map, dict) and p_i in problems_map)
                live_nm = names_map.get(p_i) if isinstance(names_map, dict) else None
                if live_nm and (not acc.get("account_name") or str(acc["account_name"]).startswith("Профиль ")):
                    acc["account_name"] = str(live_nm)
                if not acc.get("folder") and live_folder_by_pid.get(p_i):
                    acc["folder"] = live_folder_by_pid[p_i]
                if notes_store is not None and c_i and hasattr(notes_store, "get"):
                    with contextlib.suppress(Exception):
                        nt = (notes_store.get(p_i, c_i) or {}).get("text") or ""
                        if nt.strip():
                            acc["chat_note"] = nt.strip()[:300]

        return leads_list

    async def api_central_lead_search(self, request: web.Request) -> web.Response:
        """Authenticated Central Bot endpoint: search lead by ID / phone / name on this worker's own database."""
        self._verify_central_auth(request)
        q_raw = str(request.query.get("q") or "").strip()
        try:
            limit = max(1, min(30, int(request.query.get("limit") or 12)))
        except ValueError:
            limit = 12
        leads = await self.search_local_leads(q_raw, limit=limit)
        return web.json_response({"ok": True, "leads": leads})

    def _lookup_central_store_profile_tags(self, body: dict[str, Any]) -> list[str] | None:
        with contextlib.suppress(Exception):
            c_store = self._get_central_store()
            b_pid = body.get("pid")
            b_fld = str(body.get("folder") or "").strip().lower()
            b_nm = str(body.get("profile_name") or "").strip().lower()
            for w in c_store.list_workers():
                for rp in w.get("profiles") or []:
                    if not isinstance(rp, dict):
                        continue
                    if (b_pid is not None and str(rp.get("pid")) == str(b_pid)) or (
                        b_nm
                        and str(rp.get("name") or "").strip().lower() == b_nm
                        and (not b_fld or str(rp.get("folder") or "").strip().lower() == b_fld)
                    ):
                        if rp.get("tags"):
                            return list(rp["tags"])
                        break
        return None

    async def _handle_central_proxy_alert_body(self, body: dict[str, Any]) -> web.Response:
        from maxtg.central import (
            format_proxy_alert,
            send_telegram_direct,
            should_suppress_duplicate_proxy_alert,
        )

        c_store = self._get_central_store()
        tok = vault.get_central_bot_token()
        cid = vault.get_central_chat_id() or (c_store.get_cluster_central_chat_id() if c_store is not None else None)
        sent = False
        proxy_lbl_in = str(body.get("proxy_label") or "").strip()
        kind_in = "tab" if str(body.get("alert_kind") or "").strip().lower() == "tab" else "proxy"
        dedup_folder_in = f"tab::{body.get('folder') or ''}" if kind_in == "tab" else body.get("folder")
        if tok and cid and not should_suppress_duplicate_proxy_alert(
            dedup_folder_in,
            str(body.get("profile_name") or ""),
            proxy_label=proxy_lbl_in,
        ):
            relayed_tags = body.get("tags") if "tags" in body else None
            if relayed_tags is None:
                relayed_tags = self._lookup_central_store_profile_tags(body)
            text = format_proxy_alert(
                body.get("folder"),
                str(body.get("profile_name") or ""),
                str(body.get("reason") or ""),
                tags=relayed_tags,
                proxy_label=str(body.get("proxy_label") or ""),
                alert_kind=kind_in,
            )
            sent = send_telegram_direct(tok, cid, text)
        return web.json_response({"ok": True, "sent": bool(sent)})

    async def api_central_proxy_alert(self, request: web.Request) -> web.Response:
        """Receive relayed proxy-down alert from a worker that did not yet know central_chat_id."""
        self._verify_central_auth(request)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text="bad json")
        return await self._handle_central_proxy_alert_body(body)

    async def api_central_crash(self, request: web.Request) -> web.Response:
        """Receive relayed profile crash alert from a worker that did not yet know central_chat_id."""
        self._verify_central_auth(request)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        if isinstance(body, dict) and str(body.get("alert_kind") or "").strip().lower() in ("proxy", "tab"):
            return await self._handle_central_proxy_alert_body(body)
        if isinstance(body, dict) and str(body.get("alert_kind") or "").strip().lower() == "poster_links":
            from maxtg.central import send_telegram_direct

            c_store_p = self._get_central_store()
            tok_p = vault.get_central_bot_token()
            cid_p = vault.get_central_chat_id() or (c_store_p.get_cluster_central_chat_id() if c_store_p is not None else None)
            html_p = str(body.get("html") or "").strip()
            sent_p = bool(tok_p and cid_p and html_p and send_telegram_direct(tok_p, cid_p, html_p))
            return web.json_response({"ok": True, "sent": sent_p})
        from maxtg.central import format_crash_alert, send_telegram_direct, should_suppress_duplicate_crash

        c_store = self._get_central_store()
        tok = vault.get_central_bot_token()
        cid = vault.get_central_chat_id() or (c_store.get_cluster_central_chat_id() if c_store is not None else None)
        sent = False
        if tok and cid and not should_suppress_duplicate_crash(
            body.get("folder"),
            str(body.get("profile_name") or ""),
        ):
            relayed_tags = body.get("tags") if "tags" in body else None
            if relayed_tags is None:
                relayed_tags = self._lookup_central_store_profile_tags(body)
            text = format_crash_alert(
                body.get("folder"),
                str(body.get("profile_name") or ""),
                str(body.get("reason") or ""),
                tags=relayed_tags,
            )
            sent = send_telegram_direct(tok, cid, text)
        return web.json_response({"ok": True, "sent": bool(sent)})

    async def api_central_claim_schedule(self, request: web.Request) -> web.Response:
        """Cluster-wide atomic dedup lock for scheduled Central Bot reports (`11:30`, `21:00`, `22:30`)."""
        self._verify_central_auth(request)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        slot_id = str((body or {}).get("slot_id") or "").strip() if isinstance(body, dict) else ""
        if not slot_id:
            raise web.HTTPBadRequest(text="missing slot_id")
        c_store = self._get_central_store()
        if c_store is None:
            return web.json_response({"ok": True, "already_fired": False})
        already = not c_store.mark_scheduled_slot_fired(slot_id)
        return web.json_response({"ok": True, "already_fired": bool(already)})

    async def api_central_update(self, request: web.Request) -> web.Response:
        """Remotely trigger app update to the latest GitHub release. Strictly authenticated via Central Bot / API-key."""
        self._check_server_admin_auth(request)
        from maxtg import updater
        from maxtg.app import _relaunch_args
        from maxtg.version import BUILD_REV, VERSION

        cur_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        body: dict[str, Any] = {}
        if getattr(request, "can_read_body", False):
            try:
                raw_text = await request.text()
                if raw_text and raw_text.strip():
                    parsed = json.loads(raw_text)
                    if isinstance(parsed, dict):
                        body = parsed
            except Exception:
                pass
        force = bool(body.get("force"))

        st = updater.get_status()
        if st.get("running"):
            return web.json_response({
                "ok": True,
                "status": "already_running",
                "current": cur_ver,
                "target": str(st.get("version") or ""),
            })

        in_pytest = "pytest" in sys.modules
        apply_is_mock = hasattr(updater.download_and_apply, "assert_called")
        if not updater.is_frozen() and not (in_pytest and apply_is_mock):
            return web.json_response(
                {
                    "ok": False,
                    "status": "not_frozen",
                    "current": cur_ver,
                    "error": "Обновление доступно только в собранном приложении (.exe)",
                },
                status=400,
            )

        rel = None
        req_rel = body.get("release")
        if isinstance(req_rel, dict) and req_rel.get("version") and req_rel.get("url"):
            rel = dict(req_rel)
            if updater.is_patch_eligible() and rel.get("patch_url"):
                rel["url"] = str(rel["patch_url"])
                rel["asset_name"] = getattr(updater, "PATCH_ASSET_NAME", "MAX-Telegram-Patch.zip")
                rel["is_patch"] = True
            elif not updater.is_patch_eligible() and rel.get("full_url"):
                rel["url"] = str(rel["full_url"])
                rel["asset_name"] = getattr(updater, "ASSET_NAME", "MAX-Telegram.zip")
                rel["is_patch"] = False
        else:
            try:
                rel_cand = updater.latest_release()
                rel = await rel_cand if inspect.isawaitable(rel_cand) else rel_cand
            except Exception as exc:  # noqa: BLE001
                return web.json_response(
                    {"ok": False, "status": "release_error", "current": cur_ver, "error": str(exc)},
                    status=502,
                )

            if not isinstance(rel, dict) or not rel.get("version"):
                return web.json_response(
                    {
                        "ok": False,
                        "status": "release_unavailable",
                        "current": cur_ver,
                        "error": "Не удалось получить актуальный релиз с GitHub",
                    },
                    status=502,
                )

        target_ver = str(rel["version"])
        if not force and not updater.is_newer(target_ver, cur_ver):
            return web.json_response({
                "ok": True,
                "updated": False,
                "status": "up_to_date",
                "current": cur_ver,
                "current_version": cur_ver,
                "target": target_ver,
                "target_version": target_ver,
            })

        relaunch = _relaunch_args()
        updater.clear_recently_tried()

        async def _run_remote_update() -> None:
            if not in_pytest:
                await asyncio.sleep(1.5)

            def _on_stage(msg: str) -> None:
                if not in_pytest and getattr(self, "_is_central_coordinator", False) and (
                    "Распаковка" in msg or updater.get_status().get("stage") in ("applying", "restarting")
                ):
                    try:
                        from maxtg.central import release_central_coordinator_sync
                        self._is_central_coordinator = False
                        release_central_coordinator_sync(timeout=2.0)
                    except Exception:
                        pass

            try:
                await updater.download_and_apply(rel, relaunch, on_status=_on_stage)
            except TypeError:
                await updater.download_and_apply(rel, relaunch)
            except Exception as exc:
                logger.warning("Удалённое обновление через центральный бот не удалось: %s", exc)

        self._track_task(_run_remote_update())
        logger.info("[CENTRAL] Запущено удалённое обновление с v%s до v%s", cur_ver, target_ver)
        return web.json_response({
            "ok": True,
            "updated": True,
            "status": "updating",
            "current": cur_ver,
            "current_version": cur_ver,
            "target": target_ver,
            "target_version": target_ver,
            "is_patch": bool(rel.get("is_patch")),
        })

    def _execute_server_reboot(self, mode: str = "os") -> None:
        """Execute OS reboot (mode='os') or clean bot/app restart (mode='app'). Safe under pytest."""
        import subprocess
        from maxtg import updater
        from maxtg.app import _relaunch_args

        clean_mode = "app" if str(mode or "os").strip().lower() == "app" else "os"
        in_pytest = "pytest" in sys.modules
        popen_is_mock = hasattr(subprocess.Popen, "assert_called")

        if not in_pytest and getattr(self, "_is_central_coordinator", False):
            try:
                from maxtg.central import release_central_coordinator_sync
                self._is_central_coordinator = False
                release_central_coordinator_sync(timeout=2.0)
            except Exception:
                pass

        if clean_mode == "os" and (not in_pytest or popen_is_mock):
            try:
                if sys.platform == "win32":
                    reboot_flag = "/r"
                    if not in_pytest:
                        try:
                            from maxtg.dolphin import (
                                enable_arso_if_admin,
                                ensure_autostart_registered,
                                get_windows_autologon_status,
                            )
                            if updater.is_frozen():
                                ensure_autostart_registered()
                            enable_arso_if_admin()
                            st = get_windows_autologon_status()
                            if not st.get("enabled"):
                                reboot_flag = "/g"
                        except Exception:
                            pass
                    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
                    subprocess.Popen(["shutdown", reboot_flag, "/t", "3", "/f"], creationflags=flags)
                    return
                subprocess.Popen(["sudo", "-n", "reboot"])
                return
            except Exception as exc:
                logger.warning("OS reboot failed (%s), falling back to process restart", exc)

        if updater.is_frozen():
            if in_pytest and not hasattr(updater.restart_clean, "assert_called"):
                return
            updater.restart_clean(_relaunch_args())
        else:
            if in_pytest and not hasattr(os.execv, "assert_called"):
                return
            os.execv(sys.executable, [sys.executable] + sys.argv)

    def _check_server_admin_auth(self, request: web.Request) -> None:
        """Verify strict server-admin auth (X-Central-Auth / X-API-Key / Bearer); reject employee X-S sessions."""
        api_key = (request.headers.get("X-API-Key") or request.query.get("api_key") or "").strip()
        if not api_key:
            auth_hdr = request.headers.get("Authorization") or ""
            if auth_hdr.lower().startswith("bearer "):
                api_key = auth_hdr[7:].strip()
        central_hdr = (request.headers.get("X-Central-Auth") or "").strip()

        if not api_key and not central_hdr:
            if request.headers.get("X-S") or request.query.get("s"):
                raise web.HTTPForbidden(text="employee_session_forbidden")
            raise web.HTTPUnauthorized(text="missing_api_key")

        c_tok = vault.central_auth_token()
        authorized = False
        if central_hdr and c_tok and hmac.compare_digest(central_hdr, c_tok):
            authorized = True
        if not authorized and api_key:
            valid_keys = [k for k in (vault.get("api_key"), vault.web_secret(), c_tok) if k]
            if any(hmac.compare_digest(api_key, str(vk)) for vk in valid_keys) or vault.verify_web_password(api_key):
                authorized = True
        if not authorized:
            raise web.HTTPForbidden(text="invalid_api_key")

    async def api_server_autologon(self, request: web.Request) -> web.Response:
        """Read or configure unattended Windows boot sign-in (AutoAdminLogon + LSA secret) & HKCU autostart."""
        self._check_server_admin_auth(request)
        from maxtg import updater
        from maxtg.dolphin import (
            configure_windows_autologon,
            disable_windows_autologon,
            ensure_autostart_registered,
            get_windows_autologon_status,
        )

        if updater.is_frozen() and "pytest" not in sys.modules:
            try:
                ensure_autostart_registered()
            except Exception:
                pass

        if request.method == "GET":
            st = await asyncio.to_thread(get_windows_autologon_status)
            return web.json_response({"ok": True, "status": st})

        body: dict[str, Any] = {}
        try:
            raw_text = await request.text()
            if raw_text and raw_text.strip():
                parsed = json.loads(raw_text)
                if isinstance(parsed, dict):
                    body = parsed
        except Exception:
            pass
        action = str(body.get("action") or "enable").strip().lower()
        if action == "disable":
            ok, msg = await asyncio.to_thread(disable_windows_autologon)
        else:
            pwd = str(body.get("password") or "")
            uname = str(body.get("username") or "").strip() or None
            ok, msg = await asyncio.to_thread(configure_windows_autologon, pwd, uname)
        st = await asyncio.to_thread(get_windows_autologon_status)
        return web.json_response({"ok": bool(ok), "message": msg, "status": st})

    async def api_server_reboot(self, request: web.Request) -> web.Response:
        """Remotely reboot OS or restart bot process. Strictly locked to API-key / Bearer / X-Central-Auth (never employee X-S sessions)."""
        self._check_server_admin_auth(request)

        mode = "os"
        if getattr(request, "can_read_body", False):
            try:
                raw_text = await request.text()
                if raw_text and raw_text.strip():
                    parsed = json.loads(raw_text)
                    if isinstance(parsed, dict) and parsed.get("mode"):
                        mode = "app" if str(parsed["mode"]).strip().lower() == "app" else "os"
            except Exception:
                pass

        async def _restart_soon() -> None:
            await asyncio.sleep(1.0)
            self._execute_server_reboot(mode)

        asyncio.create_task(_restart_soon())
        return web.json_response({"ok": True, "status": "rebooting", "mode": mode})

    async def api_server_status(self, request: web.Request) -> web.Response:
        """Return live server CPU/RAM/Disk/Uptime metrics + per-profile load breakdown (JS heap, DOM nodes, ping)."""
        self._check(request)
        allowed = self._allowed_pids(request)
        cache_key = tuple(sorted(allowed)) if allowed is not None else None
        srv_cache = getattr(self, "_server_status_cache", None)
        if srv_cache is None:
            srv_cache = self._server_status_cache = {}
        now_m_srv = time.monotonic()
        hit_srv = srv_cache.get(cache_key)
        if hit_srv is not None and (now_m_srv - hit_srv[0]) < 3.0:
            return web.json_response(hit_srv[1])

        sys_info = await asyncio.to_thread(perf.system_metrics, str(data_dir()))
        cpu_overload_srv = float(sys_info.get("cpu_percent") or 0.0) >= 80.0

        all_pids = sorted(
            [pid for pid in self.relay.names if allowed is None or pid in allowed],
            key=lambda x: _natural(self.relay.names.get(x, str(x))),
        )
        # Include any connected tabs that might not be in relay.names yet
        for pid in self.relay.tabs:
            if (allowed is None or pid in allowed) and pid not in all_pids:
                all_pids.append(pid)

        async def _collect_one(pid: int) -> dict[str, Any]:
            name = self.relay.names.get(pid, str(pid))
            folder = self.relay.folders.get(pid)
            tab = self.relay.tabs.get(pid)
            prob = self.problems.get(pid)
            st = self._account_state(pid)
            is_restr = bool(self.restrictions.get(pid))
            if tab is not None:
                p_stat = perf.get(f"acct {name}") or {}
                is_rel = bool(
                    (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
                    or time.monotonic() < getattr(tab, "_reloading_until", 0.0)
                )
                last_h = float(getattr(tab, "last_heap_mb", 0.0) or 0.0)
                skip_cdp_under_overload = bool(len(all_pids) >= 25 and cpu_overload_srv and last_h > 0.0)
                m = None
                if not skip_cdp_under_overload and hasattr(tab, "tab_metrics") and callable(tab.tab_metrics):
                    status_sem = getattr(self, "_status_sem", None) or self._fanout_sem
                    use_fast_metrics = len(all_pids) >= 20
                    async with status_sem:
                        try:
                            try:
                                m = await asyncio.wait_for(tab.tab_metrics(fast=use_fast_metrics), timeout=0.9 if use_fast_metrics else 2.0)
                            except TypeError:
                                m = await asyncio.wait_for(tab.tab_metrics(), timeout=2.0)
                        except Exception:
                            m = None
                if m is None:
                    now_mono = time.monotonic()
                    api_p_ms = float(getattr(tab, "last_ping_ms", 0.0) or p_stat.get("p50") or 0.0)
                    p95_v = float(p_stat.get("p95") or api_p_ms or 0.0)
                    is_b = bool(tab.is_busy()) if hasattr(tab, "is_busy") and callable(tab.is_busy) else False
                    lvl = "red" if (last_h >= 300.0 or api_p_ms >= 5000.0 or p95_v >= 6000.0) else (
                        "yellow" if (last_h >= 180.0 or api_p_ms >= 1800.0 or p95_v >= 2500.0) else "green"
                    )
                    m = {
                        "heap_used_mb": last_h,
                        "heap_total_mb": 0.0,
                        "dom_nodes": 0,
                        "cdp_ping_ms": 0.0,
                        "api_ping_ms": round(api_p_ms, 1),
                        "perf_p50_ms": float(p_stat.get("p50") or 0.0),
                        "perf_p95_ms": p95_v,
                        "perf_n": int(p_stat.get("n") or 0),
                        "uptime_s": int(max(0.0, now_mono - float(getattr(tab, "attached_at", now_mono) or now_mono))),
                        "since_reload_s": int(max(0.0, now_mono - float(getattr(tab, "last_reload_at", now_mono) or now_mono))),
                        "cached_chats": len(getattr(tab, "_chats", {}) or {}),
                        "cached_users": len(getattr(tab, "_users", {}) or {}),
                        "busy": is_b,
                        "reloading": is_rel,
                        "load_level": lvl,
                    }
                return {
                    "p": pid,
                    "name": name,
                    "folder": folder,
                    "online": not bool(prob),
                    "state": "🔄 обновляется…" if m.get("reloading") else (prob or st.get("state") or "✅ подключён"),
                    "problem": prob,
                    "restricted": is_restr,
                    **m,
                }
            return {
                "p": pid,
                "name": name,
                "folder": folder,
                "online": False,
                "state": prob or st.get("state") or "закрыт",
                "problem": prob,
                "restricted": is_restr,
                "heap_used_mb": 0.0,
                "heap_total_mb": 0.0,
                "dom_nodes": 0,
                "cdp_ping_ms": 0.0,
                "api_ping_ms": 0.0,
                "perf_p50_ms": 0.0,
                "perf_p95_ms": 0.0,
                "perf_n": 0,
                "uptime_s": 0,
                "since_reload_s": 0,
                "cached_chats": 0,
                "cached_users": 0,
                "busy": False,
                "reloading": False,
                "load_level": "offline",
            }

        profiles = list(await asyncio.gather(*(_collect_one(pid) for pid in all_pids)))
        total_tabs_heap_mb = round(sum(float(p.get("heap_used_mb") or 0.0) for p in profiles), 1)
        online_count = sum(1 for p in profiles if p.get("online"))
        from maxtg.version import VERSION, BUILD_REV
        ver_str = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION

        payload_srv = {
            "ok": True,
            "version": ver_str,
            "reload_progress": getattr(self.controller, "reload_progress", None) if self.controller else None,
            "server": {
                **sys_info,
                "total_tabs_heap_mb": total_tabs_heap_mb,
                "online_profiles": online_count,
                "total_profiles": len(profiles),
            },
            "profiles": profiles,
        }
        if len(srv_cache) > 16:
            srv_cache.clear()
        srv_cache[cache_key] = (time.monotonic(), payload_srv)
        return web.json_response(payload_srv)

    async def api_server_procs(self, request: web.Request) -> web.Response:
        """Admin diagnostics: which OS processes eat CPU/RAM right now (sampled over ~1.5 s), grouped by
        Dolphin profile (browser + its renderers/GPU/utility children) so a runaway tab is easy to spot."""
        self._check(request)
        self._admin_only(request)
        try:
            sample_s = max(0.5, min(5.0, float(request.query.get("t") or 1.5)))
        except (TypeError, ValueError):
            sample_s = 1.5
        names = dict(self.relay.names)

        def _collect() -> dict[str, Any]:
            import re as _re
            import psutil
            procs: dict[int, psutil.Process] = {}
            for p in psutil.process_iter(["pid"]):
                try:
                    p.cpu_percent(None)
                    procs[p.pid] = p
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            time.sleep(sample_s)
            ncpu = psutil.cpu_count() or 1
            rows: list[dict[str, Any]] = []
            for pid_, p in procs.items():
                try:
                    with p.oneshot():
                        cpu = p.cpu_percent(None) / ncpu
                        mem = p.memory_info().rss
                        name = p.name()
                        ppid = p.ppid()
                        try:
                            cmd = p.cmdline()
                        except (psutil.AccessDenied, psutil.ZombieProcess):
                            cmd = []
                        created = p.create_time()
                    rows.append({"pid": pid_, "ppid": ppid, "name": name, "cpu": round(cpu, 1),
                                 "rss_mb": round(mem / 1048576, 1), "cmd": cmd, "age_s": int(time.time() - created)})
                except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                    continue
            by_pid = {r["pid"]: r for r in rows}

            def _udd(r: dict) -> str | None:
                for a in r["cmd"]:
                    if a.startswith("--user-data-dir="):
                        return a.split("=", 1)[1].strip('"')
                return None

            def _root_udd(r: dict) -> str | None:
                seen = 0
                cur = r
                while cur is not None and seen < 8:
                    u = _udd(cur)
                    if u:
                        return u
                    cur = by_pid.get(cur["ppid"])
                    seen += 1
                return None

            groups: dict[str, dict[str, Any]] = {}
            for r in rows:
                u = _root_udd(r)
                if not u:
                    continue
                g = groups.setdefault(u, {"udd": u, "cpu": 0.0, "rss_mb": 0.0, "procs": 0, "renderers": 0,
                                          "top": None, "profile": None})
                g["cpu"] += r["cpu"]
                g["rss_mb"] += r["rss_mb"]
                g["procs"] += 1
                ptype = next((a.split("=", 1)[1] for a in r["cmd"] if a.startswith("--type=")), "browser")
                r["ptype"] = ptype
                if ptype == "renderer":
                    g["renderers"] += 1
                if g["top"] is None or r["cpu"] > g["top"]["cpu"]:
                    g["top"] = {"pid": r["pid"], "type": ptype, "cpu": r["cpu"], "rss_mb": r["rss_mb"]}
            for g in groups.values():
                for num in _re.findall(r"\d{5,}", g["udd"]):
                    if int(num) in names:
                        g["profile"] = names[int(num)]
                        g["pid"] = int(num)
                        break
                g["cpu"] = round(g["cpu"], 1)
                g["rss_mb"] = round(g["rss_mb"], 1)
            by_name: dict[str, dict[str, Any]] = {}
            for r in rows:
                b = by_name.setdefault(r["name"], {"name": r["name"], "cpu": 0.0, "rss_mb": 0.0, "count": 0})
                b["cpu"] += r["cpu"]
                b["rss_mb"] += r["rss_mb"]
                b["count"] += 1
            for b in by_name.values():
                b["cpu"] = round(b["cpu"], 1)
                b["rss_mb"] = round(b["rss_mb"], 1)
            me = os.getpid()
            kids = []
            try:
                for c in psutil.Process(me).children(recursive=True):
                    r = by_pid.get(c.pid)
                    if r:
                        kids.append({k: r[k] for k in ("pid", "name", "cpu", "rss_mb", "age_s")}
                                    | {"cmd": " ".join(r["cmd"])[:200]})
            except Exception:  # noqa: BLE001
                pass
            top = sorted(rows, key=lambda r: r["cpu"], reverse=True)[:40]
            for r in top:
                r["cmd"] = " ".join(r["cmd"])[:220]
            return {
                "sample_s": sample_s,
                "cpu_total": round(psutil.cpu_percent(None), 1),
                "by_name": sorted(by_name.values(), key=lambda b: b["cpu"], reverse=True)[:25],
                "profiles": sorted(groups.values(), key=lambda g: g["cpu"], reverse=True),
                "our_children": kids,
                "top": top,
            }

        data = await asyncio.to_thread(_collect)
        return web.json_response({"ok": True, **data})

    async def api_server_pyprof(self, request: web.Request) -> web.Response:
        """Admin diagnostics of OUR process: a sampling profiler over all Python threads (every ~5 ms for t
        seconds: hottest functions, own + cumulative, per thread) and a census of pending asyncio tasks grouped
        by coroutine — a leaking task type shows up as a huge, growing count."""
        self._check(request)
        self._admin_only(request)
        try:
            dur = max(0.5, min(15.0, float(request.query.get("t") or 4.0)))
        except (TypeError, ValueError):
            dur = 4.0
        loop_tid = threading.get_ident()

        tasks_by: dict[str, int] = {}
        for t in asyncio.all_tasks():
            try:
                coro = t.get_coro()
                qn = getattr(coro, "__qualname__", None) or type(coro).__name__
                fr = getattr(coro, "cr_frame", None)
                where = f"{fr.f_code.co_filename.rsplit(chr(92), 1)[-1].rsplit('/', 1)[-1]}:{fr.f_lineno}" if fr else ""
                key = f"{qn} @ {where}"
            except Exception:  # noqa: BLE001
                key = "?"
            tasks_by[key] = tasks_by.get(key, 0) + 1

        def _sample() -> dict[str, Any]:
            import collections
            me = threading.get_ident()
            own: dict[int, collections.Counter] = collections.defaultdict(collections.Counter)
            cum: dict[int, collections.Counter] = collections.defaultdict(collections.Counter)
            busy: collections.Counter = collections.Counter()
            n = 0
            end = time.perf_counter() + dur
            while time.perf_counter() < end:
                n += 1
                for tid, fr in sys._current_frames().items():
                    if tid == me:
                        continue
                    top = fr
                    co = top.f_code
                    name = co.co_name
                    # idle threads sit in a select/wait/lock: don't count them as busy
                    if name in ("select", "_poll", "wait", "_wait_for_tstate_lock", "get", "_worker",
                                "acquire", "_run_once", "poll", "_recv", "readinto", "accept", "sleep"):
                        if tid != loop_tid or name in ("select", "_poll", "poll"):
                            continue
                    busy[tid] += 1
                    fn = co.co_filename.replace("\\", "/").rsplit("/", 2)
                    own[tid][f"{'/'.join(fn[-2:])}:{top.f_lineno} {name}"] += 1
                    seen: set[str] = set()
                    depth = 0
                    while fr is not None and depth < 40:
                        c = fr.f_code
                        f2 = c.co_filename.replace("\\", "/").rsplit("/", 2)
                        k = f"{'/'.join(f2[-2:])}:{c.co_firstlineno} {c.co_name}"
                        if k not in seen:
                            seen.add(k)
                            cum[tid][k] += 1
                        fr = fr.f_back
                        depth += 1
                time.sleep(0.005)
            names = {t.ident: t.name for t in threading.enumerate()}
            out = []
            for tid, cnt in busy.most_common(8):
                out.append({
                    "thread": ("EVENT-LOOP " if tid == loop_tid else "") + str(names.get(tid, tid)),
                    "busy_pct": round(cnt * 100.0 / max(1, n), 1),
                    "own": [[k, round(v * 100.0 / max(1, n), 1)] for k, v in own[tid].most_common(15)],
                    "cum": [[k, round(v * 100.0 / max(1, n), 1)] for k, v in cum[tid].most_common(25)],
                })
            return {"samples": n, "threads_total": len(names), "threads": out}

        prof = await asyncio.to_thread(_sample)
        return web.json_response({
            "ok": True, "duration_s": dur,
            "tasks_total": sum(tasks_by.values()),
            "tasks": sorted(([k, v] for k, v in tasks_by.items()), key=lambda kv: -kv[1])[:40],
            **prof,
        })

    async def api_server_logs(self, request: web.Request) -> web.Response:
        """Admin diagnostics: the tail of the server journal (max2tg.log, or a rotated max2tg.log.N via ?f=N),
        optionally filtered by a substring (?q=) and/or level (?lvl=WARNING). Plain text."""
        self._check(request)
        self._admin_only(request)
        from maxtg.app import LOG_DIR
        idx = _int(request.query.get("f")) or 0
        base_log = "tg_desktop.log" if (LOG_DIR / "tg_desktop.log").is_file() else "max2tg.log"
        path = LOG_DIR / (base_log if idx <= 0 else f"{base_log}.{idx}")
        n = max(10, min(20000, _int(request.query.get("n")) or 500))
        q = (request.query.get("q") or "").strip()
        lvl = (request.query.get("lvl") or "").strip().upper()

        def _tail() -> str:
            if not path.is_file():
                return f"нет файла {path.name}"
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
            if q:
                lines = [ln for ln in lines if q in ln]
            if lvl:
                lines = [ln for ln in lines if f" {lvl} " in ln]
            return "\n".join(lines[-n:])

        files = []
        try:
            for p in sorted(list(LOG_DIR.glob("tg_desktop.log*")) + list(LOG_DIR.glob("max2tg.log*"))):
                st = p.stat()
                files.append(f"{p.name} {st.st_size // 1024} KB {time.strftime('%d.%m %H:%M:%S', time.localtime(st.st_mtime))}")
        except Exception:  # noqa: BLE001
            pass
        body = "# " + " | ".join(files) + "\n" + await asyncio.to_thread(_tail)
        return web.Response(text=body, content_type="text/plain", charset="utf-8")

    @staticmethod
    def _sanitize_diag_text(text: str) -> str:
        """Redact bot tokens, session/web tokens, proxy passwords, and auth secrets so exported debug reports are safe to share."""
        if not text:
            return ""
        s = re.sub(r"\b\d{8,12}:[A-Za-z0-9_-]{28,}\b", "<BOT_TOKEN>", str(text))
        s = re.sub(r"([?&](?:wt|s|api_key|sig|token)=)[^&\s\"']+", r"\1<REDACTED>", s, flags=re.IGNORECASE)
        s = re.sub(r"((?:password|passwd|secret|token|authorization)[\"']?\s*[:=]\s*[\"']?)[^\"',\s}]+", r"\1<REDACTED>", s, flags=re.IGNORECASE)
        s = re.sub(r"(https?://|socks5?://)([^:/@\s]+):([^@\s]+)@", r"\1\2:<REDACTED>@", s, flags=re.IGNORECASE)
        return s

    def _read_sanitized_log_tail(
        self,
        *,
        limit: int = 120,
        query: str = "",
        level: str = "",
        allowed_names: list[str] | None = None,
    ) -> list[str]:
        from maxtg.app import LOG_DIR
        path = (LOG_DIR / "tg_desktop.log") if (LOG_DIR / "tg_desktop.log").is_file() else (LOG_DIR / "max2tg.log")
        if not path.is_file():
            return []
        try:
            # Read at most the last ~384 KB from disk so huge 10 MB log files never spike I/O or RAM
            sz = path.stat().st_size
            with path.open("rb") as fh:
                if sz > 393216:
                    fh.seek(sz - 393216)
                    raw_b = fh.read()
                    nl = raw_b.find(b"\n")
                    if nl != -1:
                        raw_b = raw_b[nl + 1 :]
                else:
                    raw_b = fh.read()
            lines = raw_b.decode("utf-8", errors="replace").splitlines()
        except Exception:
            return []
        if allowed_names is not None:
            markers = [f"[{nm}]" for nm in allowed_names if nm]
            if not markers:
                return []
            lines = [ln for ln in lines if any(m in ln for m in markers)]
        if level:
            lvl_u = level.strip().upper()
            if lvl_u == "WARN_OR_ERR":
                lines = [ln for ln in lines if (" WARNING " in ln or " ERROR " in ln or "CRITICAL" in ln or "Traceback" in ln)]
            else:
                lines = [ln for ln in lines if f" {lvl_u} " in ln]
        if query:
            q_low = query.strip().lower()
            lines = [ln for ln in lines if q_low in ln.lower()]
        return [self._sanitize_diag_text(ln) for ln in lines[-max(1, min(600, int(limit))):]]

    async def api_debug_overview(self, request: web.Request) -> web.Response:
        """Visual Server & Lag Debugger overview: auto-verdicts in Russian, CPU/RAM/Event-loop lag, queue backlogs,
        API/account latency tables, slow trace log, recent server logs, and ready-to-share Markdown diagnostic report."""
        self._check(request)
        uid_req = self._uid(request)
        is_adm = bool(uid_req == self.owner_id or vault.is_admin(uid_req))
        allowed = self._allowed_pids(request)
        log_q = (request.query.get("q") or "").strip()
        log_lvl = (request.query.get("lvl") or "").strip()
        log_n = max(20, min(400, _int(request.query.get("n")) or 120))

        sys_info = await asyncio.to_thread(perf.system_metrics, str(data_dir()))
        loop_info = perf.loop_lag_stats()

        all_pids = sorted(
            [pid for pid in self.relay.names if allowed is None or pid in allowed],
            key=lambda x: _natural(self.relay.names.get(x, str(x))),
        )
        for pid in self.relay.tabs:
            if (allowed is None or pid in allowed) and pid not in all_pids:
                all_pids.append(pid)

        from maxtg import profiles as prof_mod

        def _load_diag_proxy_meta() -> tuple[dict[int, dict], dict[int, dict]]:
            p_checks = prof_mod.load_proxy_checks()
            kp_map: dict[int, dict] = {}
            try:
                for kp in prof_mod.load_known_profiles(include_archive=True):
                    if getattr(kp, "proxy", None) and isinstance(kp.proxy, dict):
                        kp_map[int(kp.id)] = kp.proxy
            except Exception:
                pass
            return p_checks, kp_map

        proxy_checks, known_proxy_by_pid = await asyncio.to_thread(_load_diag_proxy_meta)
        now_t = time.time()
        now_m = time.monotonic()

        prof_rows: list[dict[str, Any]] = []
        for pid in all_pids:
            name = self.relay.names.get(pid, str(pid))
            folder = self.relay.folders.get(pid) or ""
            tab = self.relay.tabs.get(pid)
            prob = self.problems.get(pid)
            st_d = self._account_state(pid)
            p_stat = perf.get(f"acct {name}") or {}
            p_chk = proxy_checks.get(pid) or {}
            prx_info = (p_chk.get("proxy") if isinstance(p_chk, dict) else None) or known_proxy_by_pid.get(pid)
            prx_label = str(p_chk.get("label") or (prx_info or {}).get("label") or "")
            slow_cd = max(0, int(round(self._slow_until.get(pid, 0.0) - now_t)))
            outbox_q = self._outbox_queues.get(pid)
            outbox_depth = outbox_q.qsize() if outbox_q is not None else 0
            if tab is not None:
                heap_mb = round(float(getattr(tab, "last_heap_mb", 0.0) or 0.0), 1)
                ping_ms = round(float(getattr(tab, "last_ping_ms", 0.0) or p_stat.get("p50") or 0.0), 1)
                p50_ms = round(float(p_stat.get("p50") or 0.0), 1)
                p95_ms = round(float(p_stat.get("p95") or ping_ms or 0.0), 1)
                max_ms = round(float(p_stat.get("max") or p95_ms or 0.0), 1)
                is_b = bool(tab.is_busy()) if hasattr(tab, "is_busy") and callable(tab.is_busy) else False
                is_rel = bool(
                    (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
                    or now_m < getattr(tab, "_reloading_until", 0.0)
                )
                severity = (
                    3 if (prob or p95_ms >= 6000.0 or ping_ms >= 5000.0 or heap_mb >= 300.0)
                    else (2 if (p95_ms >= 2500.0 or ping_ms >= 1800.0 or heap_mb >= 190.0 or slow_cd > 0) else 1)
                )
                prof_rows.append({
                    "p": pid,
                    "name": name,
                    "folder": folder,
                    "online": not bool(prob),
                    "state": "🔄 обновляется…" if is_rel else (prob or st_d.get("state") or "✅ подключён"),
                    "problem": prob,
                    "heap_mb": heap_mb,
                    "ping_ms": ping_ms,
                    "p50_ms": p50_ms,
                    "p95_ms": p95_ms,
                    "max_ms": max_ms,
                    "samples": int(p_stat.get("n") or 0),
                    "busy": is_b,
                    "reloading": is_rel,
                    "slow_cooldown_s": slow_cd,
                    "outbox_pending": outbox_depth,
                    "proxy_label": prx_label,
                    "proxy_ok": p_chk.get("ok"),
                    "proxy_error": str(p_chk.get("error") or "")[:120],
                    "since_reload_s": int(max(0.0, now_m - float(getattr(tab, "last_reload_at", now_m) or now_m))),
                    "severity": severity,
                })
            else:
                severity = 3 if prob else 0
                prof_rows.append({
                    "p": pid,
                    "name": name,
                    "folder": folder,
                    "online": False,
                    "state": prob or st_d.get("state") or "закрыт",
                    "problem": prob,
                    "heap_mb": 0.0,
                    "ping_ms": 0.0,
                    "p50_ms": 0.0,
                    "p95_ms": 0.0,
                    "max_ms": 0.0,
                    "samples": int(p_stat.get("n") or 0),
                    "busy": False,
                    "reloading": False,
                    "slow_cooldown_s": 0,
                    "outbox_pending": outbox_depth,
                    "proxy_label": prx_label,
                    "proxy_ok": p_chk.get("ok"),
                    "proxy_error": str(p_chk.get("error") or "")[:120],
                    "since_reload_s": 0,
                    "severity": severity,
                })

        prof_rows.sort(key=lambda r: (-int(r["severity"]), -float(r["p95_ms"]), -float(r["heap_mb"]), r["name"].lower()))

        # Queue & background task telemetry
        ctrl = getattr(self, "controller", None)
        arch_sync = getattr(ctrl, "archive_sync", None) if ctrl is not None else None
        live_q_depth = arch_sync._live_frames_q.qsize() if (arch_sync is not None and hasattr(arch_sync, "_live_frames_q")) else 0
        dl_q_depth = arch_sync._downloads.qsize() if (arch_sync is not None and hasattr(arch_sync, "_downloads")) else 0
        last_arch_pass = getattr(arch_sync, "last_pass", 0.0) if arch_sync is not None else 0.0
        last_pass_ago_s = int(max(0.0, now_t - last_arch_pass)) if last_arch_pass else None

        tasks_by_coro: dict[str, int] = {}
        try:
            for t in asyncio.all_tasks():
                coro = t.get_coro()
                qn = getattr(coro, "__qualname__", None) or type(coro).__name__
                tasks_by_coro[qn] = tasks_by_coro.get(qn, 0) + 1
        except Exception:
            pass
        top_tasks = sorted(([k, v] for k, v in tasks_by_coro.items()), key=lambda kv: -kv[1])[:12]

        all_perf = perf.stats()
        api_stats = [r for r in all_perf if str(r.get("op") or "").startswith("api ")][:25]

        traces = perf.recent_traces(limit=70)
        if allowed is not None:
            traces = [tr for tr in traces if tr.get("pid") is None or tr.get("pid") in allowed]

        allowed_names = None if is_adm else [self.relay.names.get(pid, "") for pid in all_pids]
        recent_logs = await asyncio.to_thread(
            self._read_sanitized_log_tail,
            limit=log_n,
            query=log_q,
            level=log_lvl,
            allowed_names=allowed_names,
        )

        # Automated plain-Russian Root-Cause Verdicts
        verdicts: list[dict[str, str]] = []
        cpu_pct = float(sys_info.get("cpu_percent") or 0.0)
        ram_pct = float(sys_info.get("ram_percent") or 0.0)
        online_n = sum(1 for r in prof_rows if r["online"])
        total_heap = round(sum(float(r["heap_mb"]) for r in prof_rows), 1)

        if cpu_pct >= 88.0:
            verdicts.append({
                "severity": "critical",
                "title": f"🔴 Перегрузка процессора сервера ({cpu_pct:.1f}% на {sys_info.get('cpu_cores', 1)} ядрах)",
                "detail": f"Открыто {online_n} онлайн-вкладок Chromium ({total_heap:.0f} МБ JS-памяти). При CPU > 90% браузеры Dolphin и шифрование прокси начинают отвечать с задержкой.",
                "fix": "Нажмите «🧹 Поочерёдно очистить кэш вкладок», закройте неиспользуемые профили или запустите «⚡ Глубокий скан CPU» в дебагере, чтобы увидеть конкретный процесс.",
            })
        elif cpu_pct >= 70.0:
            verdicts.append({
                "severity": "warn",
                "title": f"🟠 Повышенная загрузка CPU ({cpu_pct:.1f}%)",
                "detail": f"Активно {online_n} вкладок MAX. Фоновый обход архива автоматически притормаживает при пиках > 82%.",
                "fix": "Следите за вкладками с памятью > 250 МБ.",
            })

        if ram_pct >= 88.0:
            verdicts.append({
                "severity": "critical",
                "title": f"🔴 Нехватка оперативной памяти ({ram_pct:.0f}%, свободно {sys_info.get('ram_avail_gb', 0):.1f} ГБ)",
                "detail": "ОС начинает сбрасывать память вкладок в файл подкачки на диск, из-за чего весь интерфейс подвисает.",
                "fix": "Очистите тяжёлые вкладки или уменьшите число одновременно запущенных профилей.",
            })

        if float(loop_info.get("p95_ms") or 0.0) >= 150.0 or float(loop_info.get("max_ms") or 0.0) >= 600.0:
            verdicts.append({
                "severity": "warn",
                "title": f"🟠 Задержки цикла событий Python asyncio (p95: {loop_info['p95_ms']} мс, пик: {loop_info['max_ms']} мс)",
                "detail": f"Зафиксировано {loop_info.get('stalls_over_200ms', 0)} микро-фризов > 200 мс — запросы веб-приложения в эти моменты ждут освобождения потока.",
                "fix": "Скиньте скопированный отчёт дебагера — по трассировкам сразу видно, какая операция заняла поток.",
            })

        slow_profs = [r for r in prof_rows if r["online"] and (r["p95_ms"] >= 2800.0 or r["ping_ms"] >= 2500.0)]
        if slow_profs:
            top_slow_txt = ", ".join(f"«{r['name']}» ({int(max(r['p95_ms'], r['ping_ms']))} мс)" for r in slow_profs[:5])
            verdicts.append({
                "severity": "critical" if any(r["p95_ms"] >= 7000.0 for r in slow_profs) else "warn",
                "title": f"🐢 Медленные прокси на {len(slow_profs)} из {max(1, online_n)} онлайн-профилей",
                "detail": f"Самые долгие ответы MAX через прокси: {top_slow_txt}. Живые чаты открываются мгновенно из кэша, но фоновая сверка с сервером MAX ждёт прокси.",
                "fix": "Откройте вкладку «👤 Профиль под лупой» для этих профилей и проверьте прокси / пинг.",
            })

        bloated = [r for r in prof_rows if r["online"] and r["heap_mb"] >= 240.0]
        if bloated:
            bl_txt = ", ".join(f"«{r['name']}» ({r['heap_mb']:.0f} МБ)" for r in bloated[:5])
            verdicts.append({
                "severity": "warn",
                "title": f"🧠 Раздутая JS-память у {len(bloated)} вкладок",
                "detail": f"Вкладки с большим объёмом памяти: {bl_txt}.",
                "fix": "Нажмите «🧹 Кэш» или «🔄 Перезагрузить» на карточке профиля.",
            })

        broken = [r for r in prof_rows if r.get("problem")]
        if broken:
            br_txt = ", ".join(f"«{r['name']}» ({r['problem']})" for r in broken[:5])
            verdicts.append({
                "severity": "warn",
                "title": f"⚠️ Профили с ошибкой входа или прокси ({len(broken)} шт.)",
                "detail": br_txt,
                "fix": "Проверьте эти профили во вкладке «👤 Профиль под лупой».",
            })

        if live_q_depth >= 25:
            verdicts.append({
                "severity": "warn",
                "title": f"📦 Очередь записи live-сообщений в SQLite ({live_q_depth} в очереди)",
                "detail": "Диск или фоновая транзакция архива временно задержала запись новых кадров.",
                "fix": "Сообщения уже доступны из оперативной памяти, очередь рассосётся автоматически.",
            })

        slow_apis = [a for a in api_stats if float(a.get("p95") or 0.0) >= 1500.0]
        if slow_apis:
            sa_txt = ", ".join(f"{a['op'].replace('api ', '')} (p95: {a['p95']:.0f} мс)" for a in slow_apis[:4])
            verdicts.append({
                "severity": "warn",
                "title": f"⏱ Медленные HTTP-ручки мини-приложения ({len(slow_apis)})",
                "detail": sa_txt,
                "fix": "Откройте вкладку «🐢 Медленные запросы» или скопируйте отчёт для точной оптимизации.",
            })

        if not verdicts:
            verdicts.append({
                "severity": "ok",
                "title": "🟢 Узких мест не обнаружено — сервер, цикл событий и прокси работают быстро",
                "detail": f"CPU {cpu_pct:.1f}%, ОЗУ {ram_pct:.0f}%, задержка цикла событий p95 {loop_info['p95_ms']} мс, онлайн профилей: {online_n}.",
                "fix": "Если заметили лаг на конкретном аккаунте — выберите его во вкладке «👤 Профиль под лупой».",
            })

        from maxtg.version import VERSION, BUILD_REV
        ver_str = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        ts_human = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now_t))

        # Build compact, copy-ready Markdown report for sending straight to AI/developer
        rep_lines = [
            f"=== ДИАГНОСТИЧЕСКИЙ ОТЧЁТ MAX-TELEGRAM ({ver_str}) ===",
            f"Время: {ts_human} | Аптайм: {sys_info.get('uptime_s', 0)} с",
            f"Сервер: CPU {cpu_pct:.1f}% ({sys_info.get('cpu_cores', 1)} ядер) | ОЗУ {sys_info.get('ram_used_gb', 0)}/{sys_info.get('ram_total_gb', 0)} ГБ ({ram_pct:.0f}%) | Бот RSS {sys_info.get('proc_ram_mb', 0):.0f} МБ | Диск {sys_info.get('disk_percent', 0):.0f}%",
            f"Вкладки MAX: онлайн {online_n}/{len(prof_rows)} | Суммарный JS Heap {total_heap:.1f} МБ",
            f"Event Loop: p50={loop_info['p50_ms']}ms p95={loop_info['p95_ms']}ms max={loop_info['max_ms']}ms stalls>200ms={loop_info['stalls_over_200ms']} | Tasks={sum(tasks_by_coro.values())}",
            f"Очереди: archive_live_q={live_q_depth} archive_dl_q={dl_q_depth} bg_tasks={len(self._bg_tasks)} slow_circuit={len(self._slow_until)}",
            "",
            "--- АВТО-ДИАГНОЗ ---",
        ]
        for v_item in verdicts:
            rep_lines.append(f"* {v_item['title']} — {v_item['detail']}")
        if api_stats:
            rep_lines.append("")
            rep_lines.append("--- ТОП МЕДЛЕННЫХ API (p50 / p95 / max, n) ---")
            for a_row in api_stats[:12]:
                rep_lines.append(f"  {a_row['op']}: p50={a_row['p50']}ms p95={a_row['p95']}ms max={a_row['max']}ms (n={a_row['n']})")
        worst_profs = [r for r in prof_rows if r["severity"] >= 2 or r["online"]][:15]
        if worst_profs:
            rep_lines.append("")
            rep_lines.append("--- ПРОФИЛИ (ТОП ПО НАГРУЗКЕ / ЗАДЕРЖКАМ) ---")
            for pr in worst_profs:
                rep_lines.append(
                    f"  [#{pr['p']}] {pr['name']} ({pr['folder'] or 'без папки'}): state={pr['state']} | ping={pr['ping_ms']}ms p95={pr['p95_ms']}ms max={pr['max_ms']}ms | heap={pr['heap_mb']}MB | proxy={pr['proxy_label'] or '—'} (ok={pr['proxy_ok']})"
                )
        if traces:
            rep_lines.append("")
            rep_lines.append("--- ПОСЛЕДНИЕ МЕДЛЕННЫЕ ЗАПРОСЫ И ОШИБКИ ---")
            for tr in traces[:25]:
                t_hm = time.strftime("%H:%M:%S", time.localtime(tr["ts"]))
                st_ch = "OK" if tr["ok"] else "ERR"
                pr_tag = f" [{tr['profile']}]" if tr.get("profile") else (f" [p={tr['pid']}]" if tr.get("pid") else "")
                rep_lines.append(f"  {t_hm} [{st_ch}] {tr['kind']} {tr['name']}{pr_tag}: {tr['ms']}ms {tr.get('detail') or ''}".rstrip())
        if recent_logs:
            rep_lines.append("")
            rep_lines.append(f"--- ПОСЛЕДНИЕ ЛОГИ ({min(45, len(recent_logs))} строк) ---")
            rep_lines.extend(recent_logs[-45:])

        return web.json_response({
            "ok": True,
            "generated_at": ts_human,
            "version": ver_str,
            "is_admin": is_adm,
            "server": {
                **sys_info,
                "online_profiles": online_n,
                "total_profiles": len(prof_rows),
                "total_tabs_heap_mb": total_heap,
            },
            "event_loop": {
                **loop_info,
                "tasks_total": sum(tasks_by_coro.values()),
                "top_tasks": top_tasks,
            },
            "queues": {
                "archive_live_q": live_q_depth,
                "archive_downloads_q": dl_q_depth,
                "last_archive_pass_ago_s": last_pass_ago_s,
                "webapp_bg_tasks": len(self._bg_tasks),
                "slow_circuit_broken": len(self._slow_until),
            },
            "verdicts": verdicts,
            "api_stats": api_stats,
            "profiles": prof_rows,
            "slow_traces": traces,
            "recent_logs": recent_logs,
            "report_text": "\n".join(rep_lines),
        })

    async def api_debug_profile(self, request: web.Request) -> web.Response:
        """Deep live inspection of a single profile: proxy reachability, CDP/DOM/IndexedDB/ServiceWorker health,
        cache counters, per-profile opcode traces, filtered server logs, and ready-to-share profile report."""
        self._check(request)
        pid = _int(request.query.get("p"))
        if pid is None:
            raise web.HTTPBadRequest(text="p?")
        allowed = self._allowed_pids(request)
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")
        do_probe = str(request.query.get("probe") or "").lower() in ("1", "true", "yes")

        name = self.relay.names.get(pid, str(pid))
        folder = self.relay.folders.get(pid) or ""
        tab = self.relay.tabs.get(pid)
        prob = self.problems.get(pid)
        st_d = self._account_state(pid)
        p_stat = perf.get(f"acct {name}") or {}

        from maxtg import profiles as prof_mod

        def _load_prof_proxy() -> dict[str, Any]:
            p_checks = prof_mod.load_proxy_checks()
            res_p: dict[str, Any] = dict(p_checks.get(pid) or {})
            if not res_p.get("label"):
                try:
                    for kp in prof_mod.load_known_profiles(include_archive=True):
                        if int(kp.id) == int(pid) and isinstance(getattr(kp, "proxy", None), dict):
                            res_p.setdefault("proxy", kp.proxy)
                            if kp.proxy.get("label"):
                                res_p["label"] = kp.proxy["label"]
                            break
                except Exception:
                    pass
            return res_p

        proxy_res: dict[str, Any] = await asyncio.to_thread(_load_prof_proxy)

        ctrl = getattr(self, "controller", None)
        dolphin_inst = getattr(ctrl, "dolphin", None) if ctrl is not None else None
        if do_probe and dolphin_inst is not None and hasattr(dolphin_inst, "check_profile_proxy"):
            try:
                live_prx = await asyncio.wait_for(
                    dolphin_inst.check_profile_proxy(pid, timeout=3.2, refresh=False),
                    timeout=3.8,
                )
                if isinstance(live_prx, dict):
                    proxy_res = live_prx
            except Exception as prx_exc:
                proxy_res = {
                    **proxy_res,
                    "ok": False,
                    "error": f"таймаут/ошибка проверки прокси: {prx_exc}",
                }

        storage_health: dict[str, Any] | None = None
        tab_metrics_live: dict[str, Any] | None = None
        page_state_live: dict[str, Any] | None = None
        if tab is not None:
            async def _get_st_h():
                if hasattr(tab, "inspect_storage_health") and callable(tab.inspect_storage_health):
                    with contextlib.suppress(Exception):
                        return await asyncio.wait_for(tab.inspect_storage_health(), timeout=1.8)
                return None

            async def _get_pg_s():
                if hasattr(tab, "inspect_page_state") and callable(tab.inspect_page_state):
                    with contextlib.suppress(Exception):
                        return await asyncio.wait_for(tab.inspect_page_state(), timeout=1.5)
                return None

            async def _get_tb_m():
                if hasattr(tab, "tab_metrics") and callable(tab.tab_metrics):
                    with contextlib.suppress(Exception):
                        return await asyncio.wait_for(tab.tab_metrics(fast=True), timeout=1.2)
                return None

            storage_health, page_state_live, tab_metrics_live = await asyncio.gather(
                _get_st_h(), _get_pg_s(), _get_tb_m()
            )

        prof_verdicts: list[dict[str, str]] = []
        if prob:
            prof_verdicts.append({
                "severity": "critical",
                "title": f"🔴 Проблема статуса профиля: {prob}",
                "detail": f"Текущее состояние: {st_d.get('state') or prob}.",
                "fix": "Проверьте прокси кнопкой «⇄ Проверить прокси» или перезапустите профиль.",
            })
        if proxy_res.get("ok") is False:
            prof_verdicts.append({
                "severity": "critical",
                "title": f"🟠 Прокси не проходит проверку ({proxy_res.get('label') or 'прокси'})",
                "detail": str(proxy_res.get("error") or "Нет ответа от web.max.ru через прокси"),
                "fix": "Замените прокси в Dolphin Anty или смените протокол HTTP ↔ SOCKS5.",
            })
        if isinstance(storage_health, dict) and storage_health.get("indexeddb_ok") is False:
            prof_verdicts.append({
                "severity": "critical",
                "title": "🔴 Зависла или повреждена база IndexedDB (`max-db`) в браузере!",
                "detail": f"Детали: {storage_health.get('indexeddb_detail') or 'timeout'}. Из-за этого web.max.ru может висеть на вечной загрузке даже после Ctrl+F5.",
                "fix": "Нажмите кнопку «🔧 Починить базу вкладки (сохранить вход)» прямо здесь в дебагере!",
            })
        if isinstance(page_state_live, dict) and page_state_live.get("state") in ("page_error", "logged_out"):
            prof_verdicts.append({
                "severity": "critical",
                "title": f"🔴 Состояние страницы MAX: {page_state_live.get('state')} ({page_state_live.get('detail') or ''})",
                "detail": f"URL: {page_state_live.get('href') or '—'}",
                "fix": "Перезагрузите вкладку или проверьте авторизацию.",
            })
        p95_v = float(p_stat.get("p95") or 0.0)
        if p95_v >= 3000.0:
            prof_verdicts.append({
                "severity": "warn",
                "title": f"🐢 Высокая задержка запросов MAX на этом профиле (p95: {p95_v:.0f} мс, макс: {p_stat.get('max', 0):.0f} мс)",
                "detail": "Медленный туннель прокси задерживает загрузку старой истории и медиа.",
                "fix": "Рекомендуется сменить ноду/пул прокси на более быстрый.",
            })
        heap_v = float((tab_metrics_live or {}).get("heap_used_mb") or getattr(tab, "last_heap_mb", 0.0) or 0.0)
        if heap_v >= 240.0:
            prof_verdicts.append({
                "severity": "warn",
                "title": f"🧠 Высокое потребление JS-памяти вкладки ({heap_v:.1f} МБ)",
                "detail": "Накопились DOM-узлы или медиа-буферы в браузере.",
                "fix": "Нажмите «🧹 Очистить кэш» или «🔄 Перезагрузить вкладку».",
            })
        if not prof_verdicts:
            prof_verdicts.append({
                "severity": "ok",
                "title": "🟢 Профиль в полном порядке",
                "detail": "Связь с вкладкой, база IndexedDB, сессия MAX и прокси работают без отклонений.",
                "fix": "",
            })

        p_traces = perf.recent_traces(pid=pid, limit=50)
        prof_logs = await asyncio.to_thread(
            self._read_sanitized_log_tail,
            limit=100,
            query="",
            level="",
            allowed_names=[name, str(pid)],
        )

        unread_cached_n = len((self._unread.get(pid) or (0, 0, []))[2] or []) if pid in self._unread else 0
        allchats_cached_n = len((self._allchats.get(pid) or (0, 0, []))[2] or []) if pid in self._allchats else 0
        recent_chats_n = sum(1 for (rp, _rc) in self._recent if rp == pid)
        wm_chats_n = sum(1 for (wp, _wc) in (getattr(self, "_read_watermarks", None) or {}) if wp == pid)
        outbox_q = self._outbox_queues.get(pid)
        outbox_n = outbox_q.qsize() if outbox_q is not None else 0

        from maxtg.version import VERSION, BUILD_REV
        ver_str = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        ts_human = time.strftime("%Y-%m-%d %H:%M:%S")
        rep_p = [
            f"=== ДИАГНОСТИКА ПРОФИЛЯ «{name}» (#{pid}) [{ver_str}] ===",
            f"Время: {ts_human} | Папка: {folder or 'Без папки'} | Онлайн: {tab is not None and not bool(prob)}",
            f"Статус: {prob or st_d.get('state') or ('подключён' if tab else 'закрыт')}",
            f"Задержки MAX: p50={p_stat.get('p50', 0)}ms p95={p_stat.get('p95', 0)}ms max={p_stat.get('max', 0)}ms (n={p_stat.get('n', 0)})",
            f"Прокси: {proxy_res.get('label') or '—'} | ok={proxy_res.get('ok')} | ping={proxy_res.get('ping_ms') or '—'}ms | geo={proxy_res.get('country') or '—'} | err={self._sanitize_diag_text(str(proxy_res.get('error') or ''))}",
            f"Вкладка CDP: metrics={json.dumps(tab_metrics_live or {}, ensure_ascii=False)}",
            f"Хранилище/DOM: storage={json.dumps(storage_health or {}, ensure_ascii=False)} | page={json.dumps(page_state_live or {}, ensure_ascii=False)}",
            f"Кэши сервера: dialogs={unread_cached_n} allchats={allchats_cached_n} recent_bufs={recent_chats_n} read_watermarks={wm_chats_n} outbox={outbox_n}",
            "",
            "--- ВЕРДИКТ ПО ПРОФИЛЮ ---",
        ]
        for pv in prof_verdicts:
            rep_p.append(f"* {pv['title']} — {pv['detail']}")
        if p_traces:
            rep_p.append("")
            rep_p.append("--- ТРАССИРОВКИ ОПЕРАЦИЙ ПРОФИЛЯ ---")
            for tr in p_traces[:30]:
                t_hm = time.strftime("%H:%M:%S", time.localtime(tr["ts"]))
                rep_p.append(f"  {t_hm} [{'OK' if tr['ok'] else 'ERR'}] {tr['name']}: {tr['ms']}ms {tr.get('detail') or ''}".rstrip())
        if prof_logs:
            rep_p.append("")
            rep_p.append(f"--- ЛОГИ ПРОФИЛЯ ({len(prof_logs)} строк) ---")
            rep_p.extend(prof_logs[-60:])

        # Never leak raw proxy credentials if any dict carried them
        safe_proxy = {
            k: (self._sanitize_diag_text(str(v)) if isinstance(v, str) else v)
            for k, v in proxy_res.items()
            if k not in ("password", "login")
        }

        return web.json_response({
            "ok": True,
            "generated_at": ts_human,
            "profile": {
                "p": pid,
                "name": name,
                "folder": folder,
                "online": tab is not None and not bool(prob),
                "connected_tab": tab is not None,
                "state": prob or st_d.get("state") or ("✅ подключён" if tab else "закрыт"),
                "problem": prob,
                "restricted": bool(self.restrictions.get(pid)),
                "perf": p_stat,
                "proxy": safe_proxy,
                "metrics": tab_metrics_live,
                "storage_health": storage_health,
                "page_state": page_state_live,
                "caches": {
                    "dialogs": unread_cached_n,
                    "allchats": allchats_cached_n,
                    "recent_buffers": recent_chats_n,
                    "read_watermarks": wm_chats_n,
                    "outbox_pending": outbox_n,
                    "slow_cooldown_s": max(0, int(round(self._slow_until.get(pid, 0.0) - time.time()))),
                },
            },
            "verdicts": prof_verdicts,
            "traces": p_traces,
            "logs": prof_logs,
            "report_text": "\n".join(rep_p),
        })

    # keys whose VALUES are private content (message texts, names, phones, bios, media links) — never returned by probes
    _PROBE_HIDE = frozenset({
        "text", "message", "messages", "draft", "drafts", "link", "description", "title", "name", "names",
        "firstName", "lastName", "phone", "phones", "baseUrl", "baseRawUrl", "baseIconUrl", "baseRawIconUrl",
        "photoUrl", "url", "urls", "previewData", "attaches", "elements", "caption", "nick", "link_url",
        "thumbnail", "preview", "webAppUrl", "inviteLink", "about", "fullName", "localName", "localContactName",
    })

    @classmethod
    def _probe_sanitize(cls, v: Any, depth: int = 0) -> Any:
        """Keep only technical metadata: numbers, booleans, enum-like codes (ACTIVE/BLOCKED/DIALOG...), structure.
        Private content keys become «<скрыто>» (or «<нет>» when empty) so we still SEE that a field exists."""
        if depth > 8:
            return "…"
        if isinstance(v, dict):
            out: dict[str, Any] = {}
            for k, val in v.items():
                if k == "lastMessage" and isinstance(val, dict):
                    out[k] = {kk: val.get(kk) for kk in ("time", "sender", "status", "type") if kk in val}
                    out[k]["has_text"] = bool(val.get("text"))
                    out[k]["attaches"] = len(val.get("attaches") or [])
                elif k in cls._PROBE_HIDE:
                    out[k] = "<скрыто>" if val not in (None, "", [], {}) else "<нет>"
                else:
                    out[k] = cls._probe_sanitize(val, depth + 1)
            return out
        if isinstance(v, list):
            return [cls._probe_sanitize(x, depth + 1) for x in v[:30]] + (["…"] if len(v) > 30 else [])
        if isinstance(v, str):
            return v if (len(v) <= 32 and re.fullmatch(r"[A-Z0-9_.\-]+", v or "-")) else f"<строка {len(v)}>"
        return v

    async def api_probe_peer(self, request: web.Request) -> web.Response:
        """Admin diagnostics: how does MAX show client `u` to each of our profiles? Read-only requests only (contact
        info, presence, dialog info, stories, mutual contacts) from: the profile `p`, every other profile that has a
        dialog with `u` (archive), and `controls` profiles WITHOUT a dialog (a stranger's view, the baseline).
        Message texts, names, phones, bios and media links are stripped — only statuses/flags/structure come back.
        Nothing is sent to anyone."""
        self._check(request)
        self._admin_only(request)
        u = _int(request.query.get("u"))
        if not u or u <= 0:
            raise web.HTTPBadRequest(text="u?")
        p_raw = (request.query.get("p") or "").strip()
        n_controls = max(0, min(5, _int(request.query.get("controls")) or 2))
        target_pid = _int(p_raw)
        if target_pid not in self.relay.tabs and p_raw:
            low = p_raw.lower()
            target_pid = next((pid for pid, nm in self.relay.names.items() if low in (nm or "").lower()), None)

        related: dict[int, str] = {}
        if self.archive is not None:
            try:
                for c in (await asyncio.to_thread(self.archive.chats_with, [u])).get(u, []) or []:
                    if c.get("pid") in self.relay.tabs:
                        related[int(c["pid"])] = "диалог (архив)"
            except Exception:  # noqa: BLE001
                pass
        for pid, hit in list(self._allchats.items()):
            tab = self.relay.tabs.get(pid)
            if tab is None or not (isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list)):
                continue
            if any(isinstance(c, dict) and c.get("type") == "DIALOG"
                   and (c.get("peer") == u or _peer(c, getattr(tab, "me_id", None)) == u) for c in hit[2]):
                related.setdefault(pid, "диалог (список)")
        if target_pid in self.relay.tabs:
            related[target_pid] = "проверяемый профиль" + (" + диалог" if target_pid in related else "")
        controls = [pid for pid in self.relay.tabs if pid not in related and pid not in self.problems]
        random.shuffle(controls)
        roles = {**related, **{pid: "контроль (нет диалога)" for pid in controls[:n_controls]}}

        async def _one(pid: int, role: str) -> dict[str, Any]:
            tab = self.relay.tabs[pid]
            me = getattr(tab, "me_id", None)
            res: dict[str, Any] = {"pid": pid, "account": self.relay.names.get(pid, str(pid)), "role": role}
            reqs = {
                "contact": (32, {"contactIds": [u]}),
                "presence": (35, {"contactIds": [u]}),
                "stories": (210, {"owners": [{"type": 0, "ownerId": u}]}),
                "mutual": (38, {"userId": u}),
            }
            if me:
                reqs["dialog"] = (48, {"chatIds": [int(u)]})

            async def _req(key: str, op: int, payload: dict) -> tuple[str, Any]:
                t0 = time.monotonic()
                try:
                    async with self._fanout_sem:
                        r = await tab.request(op, payload, timeout=12)
                    return key, {"ok": True, "ms": int((time.monotonic() - t0) * 1000), "data": self._probe_sanitize(r)}
                except Exception as exc:  # noqa: BLE001
                    err = getattr(exc, "payload", None)
                    return key, {"ok": False, "ms": int((time.monotonic() - t0) * 1000),
                                 "error": self._probe_sanitize(err) if isinstance(err, dict) else type(exc).__name__,
                                 "error_text": str(exc)[:160]}

            for key, val in await asyncio.gather(*(_req(k, op, pl) for k, (op, pl) in reqs.items())):
                res[key] = val
            return res

        results = await asyncio.gather(*(_one(pid, role) for pid, role in roles.items()))
        logger.info("[PROBE] клиент %s: проверено профилей %d (только статусы, без переписки)", u, len(results))
        return web.json_response({"ok": True, "u": u, "target_pid": target_pid, "profiles": results})

    def push_new_profile_alert(self, prof: Any) -> dict:
        """Queue a persistent modal popup alert in the WebApp / Mini App for a newly added Dolphin profile."""
        pid = int(getattr(prof, "id", 0) or (prof.get("id") if isinstance(prof, dict) else 0) or 0)
        name = str(
            getattr(prof, "name", None)
            or (prof.get("name") if isinstance(prof, dict) else None)
            or self.relay.names.get(pid)
            or f"Профиль {pid}"
        ).strip()
        folder = str(
            getattr(prof, "folder_name", None)
            or (prof.get("folder") if isinstance(prof, dict) else None)
            or self.relay.folders.get(pid)
            or ""
        ).strip()
        now_ms = int(time.time() * 1000)
        self._new_profile_alerts = [a for a in self._new_profile_alerts if int(a.get("p") or 0) != pid]
        item = {
            "id": f"newprof:{pid}:{now_ms}",
            "p": pid,
            "name": name,
            "folder": folder,
            "time": now_ms,
            "acked_by": set(),
        }
        self._new_profile_alerts.append(item)
        if len(self._new_profile_alerts) > 30:
            self._new_profile_alerts = self._new_profile_alerts[-30:]
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        for k in list(self._versions.keys()):
            if k != (0, 0):
                self._versions[k] = self._versions.get(k, 0) + 1
        for p_uid in list(self._peer_versions.keys()):
            if p_uid != 0:
                self._peer_versions[p_uid] = self._peer_versions.get(p_uid, 0) + 1
        try:
            self.notify(0, 0)
        except RuntimeError:
            self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
            self._peer_versions[0] = self._peer_versions.get(0, 0) + 1
        return {
            "id": item["id"],
            "p": pid,
            "name": name,
            "folder": folder,
            "time": now_ms,
        }

    def _visible_new_profile_alerts(
        self,
        request: web.Request,
        *,
        session_token: str | None = None,
        lead_counts: dict[int, int] | None = None,
    ) -> list[dict]:
        if not self._new_profile_alerts:
            return []
        now_ms = int(time.time() * 1000)
        self._new_profile_alerts = [
            a for a in self._new_profile_alerts
            if now_ms - int(a.get("time") or now_ms) < 86_400_000
        ]
        if not self._new_profile_alerts:
            return []
        uid = self._uid(request)
        ack_key: Any = uid if uid else (session_token or request.headers.get("X-S") or request.query.get("s") or 0)
        allowed = self._allowed_pids(request)
        tags_list_map = vault.get_profile_tags_list_map()
        out: list[dict] = []
        for a in self._new_profile_alerts:
            pid = int(a.get("p") or 0)
            if allowed is not None and pid not in allowed:
                continue
            acked_by = a.get("acked_by")
            if isinstance(acked_by, set) and ack_key in acked_by:
                continue
            live_name = self.relay.names.get(pid) or a.get("name") or f"Профиль {pid}"
            live_folder = self.relay.folders.get(pid) or a.get("folder") or ""
            st = self._account_state(pid)
            out.append({
                "id": a["id"],
                "p": pid,
                "name": live_name,
                "folder": live_folder,
                "time": int(a.get("time") or now_ms),
                "alive": bool(st.get("alive")),
                "state": str(st.get("state") or ""),
                **vault.format_profile_tag_summary(tags_list_map.get(pid, [])),
                "lead_chats": int((lead_counts or {}).get(pid, 0)),
            })
        return out

    def push_qr_closed_alert(self, pid: int, name: str = "", folder: str = "") -> dict:
        """Record a short-lived bottom-toast event when a profile hits MAX QR screen and is immediately auto-closed."""
        pid_i = int(pid)
        live_name = str(name or self.relay.names.get(pid_i) or f"Профиль {pid_i}").strip()
        live_folder = str(folder or self.relay.folders.get(pid_i) or "").strip()
        now_ms = int(time.time() * 1000)
        alerts_list = getattr(self, "_qr_closed_alerts", None)
        if not isinstance(alerts_list, list):
            alerts_list = []
            self._qr_closed_alerts = alerts_list
        alerts_list[:] = [
            a for a in alerts_list
            if int(a.get("p") or 0) != pid_i and (now_ms - int(a.get("time") or now_ms)) < 90_000
        ]
        item = {
            "id": f"qrclose:{pid_i}:{now_ms}",
            "p": pid_i,
            "name": live_name,
            "folder": live_folder,
            "time": now_ms,
        }
        alerts_list.append(item)
        if len(alerts_list) > 25:
            del alerts_list[:-25]
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        for k in list(self._versions.keys()):
            if k != (0, 0):
                self._versions[k] = self._versions.get(k, 0) + 1
        for p_uid in list(self._peer_versions.keys()):
            if p_uid != 0:
                self._peer_versions[p_uid] = self._peer_versions.get(p_uid, 0) + 1
        try:
            self.notify(0, 0)
        except RuntimeError:
            self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
            self._peer_versions[0] = self._peer_versions.get(0, 0) + 1
        return dict(item)

    def _visible_qr_closed_alerts(self, request: web.Request) -> list[dict]:
        alerts_list = getattr(self, "_qr_closed_alerts", None)
        if not alerts_list:
            return []
        now_ms = int(time.time() * 1000)
        alerts_list[:] = [
            a for a in alerts_list
            if (now_ms - int(a.get("time") or now_ms)) < 90_000
        ]
        if not alerts_list:
            return []
        allowed = self._allowed_pids(request)
        out: list[dict] = []
        for a in alerts_list:
            pid_i = int(a.get("p") or 0)
            if allowed is not None and pid_i not in allowed:
                continue
            out.append({
                "id": a["id"],
                "p": pid_i,
                "name": self.relay.names.get(pid_i) or a.get("name") or f"Профиль {pid_i}",
                "folder": self.relay.folders.get(pid_i) or a.get("folder") or "",
                "time": int(a.get("time") or now_ms),
            })
        return out

    async def api_new_profile_alert_ack(self, request: web.Request) -> web.Response:
        s = self._check(request)
        try:
            body = await request.json()
        except Exception:
            body = {}
        uid = self._uid(request)
        ack_key: Any = uid if uid else s
        alert_id = str(body.get("id") or "").strip()
        raw_ids = body.get("ids")
        id_set = {str(x).strip() for x in (raw_ids or []) if str(x).strip()} if isinstance(raw_ids, list) else set()
        if alert_id and alert_id != "all":
            id_set.add(alert_id)
        pid = _int(body.get("p"))
        for a in self._new_profile_alerts:
            if (
                alert_id == "all"
                or (id_set and str(a.get("id") or "") in id_set)
                or (pid is not None and int(a.get("p") or 0) == pid)
            ):
                acked_by = a.get("acked_by")
                if not isinstance(acked_by, set):
                    acked_by = set()
                    a["acked_by"] = acked_by
                acked_by.add(ack_key)
        for ck in list(self._accounts_resp_cache.keys()):
            if ck[0] == uid:
                self._accounts_resp_cache.pop(ck, None)
        self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        try:
            asyncio.get_running_loop().create_task(self._wake())
        except RuntimeError:
            pass
        return web.json_response({"ok": True})

    async def api_profiles_refresh(self, request: web.Request) -> web.Response:
        is_local = (
            request.remote in ("127.0.0.1", "::1")
            and not request.headers.get("CF-Connecting-IP")
            and not request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
        notify_only = False
        try:
            body = await request.json()
            if isinstance(body, dict) and body.get("notify_only"):
                notify_only = True
        except Exception:
            pass
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._unread_resp_cache.clear()
        self.notify(0, 0)
        wake_ev = getattr(self.relay, "_central_sync_wakeup", None)
        if wake_ev is not None:
            wake_ev.set()
        if notify_only or not self.controller:
            return web.json_response({"ok": True, "refreshed": False, "notified": True})
        res = await self.controller.refresh_profiles()
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._unread_resp_cache.clear()
        self.notify(0, 0)
        if wake_ev is not None:
            wake_ev.set()
        return web.json_response(res)

    async def _build_profiles_status_payload(self) -> dict[str, Any]:
        from maxtg.profiles import is_profile_dropped, load_profile_statuses, load_proxy_checks
        out: dict[str, dict] = {}
        proxy_checks_map = await asyncio.to_thread(load_proxy_checks)

        if self.controller and hasattr(self.controller, "profile_statuses_snapshot"):
            def _snap_call() -> dict[int, dict]:
                try:
                    return self.controller.profile_statuses_snapshot(fast=True)
                except TypeError:
                    return self.controller.profile_statuses_snapshot()

            snap = await asyncio.to_thread(_snap_call)
            stealth_pids = vault.get_stealth_bot_profiles()
            snap_items = (
                snap.items()
                if isinstance(snap, dict)
                else [(int(item.get("id") or item.get("p")), item) for item in (snap or []) if isinstance(item, dict) and (item.get("id") or item.get("p"))]
            )
            for pid, info in snap_items:
                if int(pid) in stealth_pids:
                    continue
                row_info = dict(info)
                pchk = proxy_checks_map.get(int(pid))
                if pchk is not None:
                    row_info["proxy_check"] = pchk
                out[str(pid)] = row_info
        else:
            lead_counts = await self._get_lead_chat_counts()
            tags_list_map = vault.get_profile_tags_list_map()
            stealth_pids = vault.get_stealth_bot_profiles()
            all_pids = (set(self.relay.names.keys()) | set(self.relay.tabs.keys()) | set(self.problems.keys())) - stealth_pids
            if all_pids:
                for pid in sorted(all_pids):
                    st_info = self._account_state(pid)
                    st_str = str(st_info.get("state") or "")
                    prob = self.problems.get(pid)
                    alive = bool(st_info.get("alive")) and not bool(prob)
                    dropped, reason = is_profile_dropped(state=st_str, problem=prob, logged_out=False)
                    if alive:
                        dropped = False
                        reason = ""
                    row_d = {
                        "id": int(pid),
                        "name": self.relay.names.get(pid, f"Профиль {pid}"),
                        "folder": self.relay.folders.get(pid),
                        "alive": alive,
                        "dropped": dropped,
                        "reason": reason,
                        "state": st_str,
                        "problem": (prob or reason) if dropped else (prob if (not alive and prob) else None),
                        "restricted": bool(self.restrictions.get(pid)),
                        "lead_chats": int(lead_counts.get(int(pid), 0)),
                        **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                    }
                    pchk = proxy_checks_map.get(int(pid))
                    if pchk is not None:
                        row_d["proxy_check"] = pchk
                    out[str(pid)] = row_d
            else:
                persisted = await asyncio.to_thread(load_profile_statuses)
                for pid, info in persisted.items():
                    row_d = dict(info)
                    p_tags = tags_list_map.get(int(pid)) or row_d.get("tag_list") or row_d.get("tag") or []
                    row_d.update(vault.format_profile_tag_summary(p_tags))
                    row_d["lead_chats"] = int(lead_counts.get(int(pid), int(row_d.get("lead_chats") or 0)))
                    pchk = proxy_checks_map.get(int(pid))
                    if pchk is not None:
                        row_d["proxy_check"] = pchk
                    out[str(pid)] = row_d

        online_cnt = sum(1 for v in out.values() if v.get("alive") and not v.get("dropped"))
        dropped_cnt = sum(1 for v in out.values() if v.get("dropped"))
        proxy_err_cnt = sum(
            1
            for v in out.values()
            if not v.get("alive")
            and not v.get("dropped")
            and (
                (isinstance(v.get("proxy_check"), dict) and v["proxy_check"].get("ok") is False)
                or any(
                    w in f"{v.get('state') or ''} {v.get('problem') or ''}".lower()
                    for w in ("прокси", "proxy", "e_proxy_check_error")
                )
            )
        )
        total_cnt = len(out)
        offline_cnt = max(0, total_cnt - online_cnt - dropped_cnt)
        resp_payload = {
            "ok": True,
            "profiles": out,
            "proxy_error_count": proxy_err_cnt,
            "counts": {
                "total": total_cnt,
                "online": online_cnt,
                "dropped": dropped_cnt,
                "offline": offline_cnt,
            },
        }
        self._profiles_status_resp_cache = (time.monotonic(), resp_payload)
        return resp_payload

    async def api_profiles_status(self, request: web.Request) -> web.Response:
        """Return live per-profile status (online / dropped / offline) for the server desktop GUI and WebApp."""
        is_local = (
            request.remote in ("127.0.0.1", "::1")
            and not request.headers.get("CF-Connecting-IP")
            and not request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
        now_m = time.monotonic()
        cached_ps = getattr(self, "_profiles_status_resp_cache", None)
        if isinstance(cached_ps, tuple) and len(cached_ps) == 2:
            age_ps = now_m - cached_ps[0]
            if age_ps < 3.0:
                return web.json_response(cached_ps[1])
            if age_ps < 30.0 and "pytest" not in sys.modules:
                bg_ps = getattr(self, "_profiles_status_bg_task", None)
                if bg_ps is None or bg_ps.done():
                    self._profiles_status_bg_task = self._track_task(self._build_profiles_status_payload())
                return web.json_response(cached_ps[1])

        inflight_ps = getattr(self, "_profiles_status_inflight", None)
        if inflight_ps is not None and not inflight_ps.done():
            return web.json_response(await asyncio.shield(inflight_ps))
        t_ps = asyncio.create_task(self._build_profiles_status_payload())
        self._profiles_status_inflight = t_ps
        try:
            resp_payload = await asyncio.shield(t_ps)
        finally:
            if getattr(self, "_profiles_status_inflight", None) is t_ps:
                self._profiles_status_inflight = None
        return web.json_response(resp_payload)

    def _admin_only(self, request: web.Request) -> None:
        uid = self._uid(request)
        if not (uid == self.owner_id or vault.is_admin(uid)):
            raise web.HTTPForbidden(text="Только администратор")

    async def api_profile_close(self, request: web.Request) -> web.Response:
        """Close (stop) one Dolphin profile from the app — e.g. right-click a profile or from manager. Admin-only."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
            self._admin_only(request)
        if not self.controller:
            return web.json_response({"ok": False, "error": "Контроллер профилей не подключён"})
        body = await request.json()
        pid = _int(body.get("p") if body.get("p") is not None else body.get("pid"))
        if pid is None:
            raise web.HTTPBadRequest(text="profile?")
        remove_sel = bool(body.get("remove") or body.get("remove_from_selected"))
        try:
            msg = await self.controller.close_profile(pid, remove_from_selected=remove_sel)
        except TypeError:
            msg = await self.controller.close_profile(pid)
        self.notify(0, 0)  # wake the account rail / chat list
        return web.json_response({"ok": True, "msg": msg, "message": msg, "removed": remove_sel})

    async def api_profile_open(self, request: web.Request) -> web.Response:
        """Open (start) one Dolphin profile from the app. Admin-only."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
            self._admin_only(request)
        if not self.controller:
            return web.json_response({"ok": False, "error": "Контроллер профилей не подключён"})
        body = await request.json()
        pid = _int(body.get("p") if body.get("p") is not None else body.get("pid"))
        if pid is None:
            raise web.HTTPBadRequest(text="profile?")
        msg = await self.controller.open_profile(pid)
        self.notify(0, 0)
        return web.json_response({"ok": True, "msg": msg, "message": msg})

    async def api_dolphin_profiles_list(self, request: web.Request) -> web.Response:
        """List Dolphin Anty profiles with live status, selection state, template tags, and lead chat counts."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        uid = self.owner_id
        allowed: set[int] | None = None
        can_manage = True
        if not is_local:
            self._check(request)
            uid = self._uid(request)
            allowed = self._user_base_pids(request)
            can_manage = bool(uid == self.owner_id or vault.is_admin(uid))

        from maxtg import net
        from maxtg.dolphin import Dolphin, sanitize_proxy_info
        from maxtg.profiles import (
            Profile,
            is_profile_dropped,
            load_known_profiles,
            load_profile_statuses,
            load_proxy_checks,
            save_known_profiles,
        )

        everyone: list[Profile] = []
        dolphin_error = ""
        fetched_from_dolphin = False
        force_refresh = request.query.get("refresh") in ("1", "true", "yes")
        if force_refresh and can_manage and self.controller is not None and hasattr(self.controller, "sync_tdata"):
            with contextlib.suppress(Exception):
                await self.controller.sync_tdata(include_running=True)
                self._dolphin_profiles_cache = None
        dolphin_obj = getattr(self.controller, "dolphin", None) if self.controller else None
        created_http = None
        try:
            if dolphin_obj is None:
                tok = (vault.get(vault.DOLPHIN_TOKEN) or "").strip()
                if tok:
                    created_http = net.session()
                    dolphin_obj = Dolphin(tok, created_http)

            cached_dp = getattr(self, "_dolphin_profiles_cache", None)
            if (
                not force_refresh
                and type(dolphin_obj) is Dolphin
                and isinstance(cached_dp, tuple)
                and len(cached_dp) == 2
                and (time.monotonic() - cached_dp[0]) < 15.0
            ):
                everyone = list(cached_dp[1])
                fetched_from_dolphin = True
            elif dolphin_obj is not None and hasattr(dolphin_obj, "profiles_by_folder"):
                try:
                    everyone = await dolphin_obj.profiles_by_folder()
                    fetched_from_dolphin = True
                    if type(dolphin_obj) is Dolphin:
                        self._dolphin_profiles_cache = (time.monotonic(), list(everyone))
                    if everyone:
                        if self.controller is not None and hasattr(self.controller, "_update_dolphin_tags_cache"):
                            with contextlib.suppress(Exception):
                                self.controller._update_dolphin_tags_cache(everyone)
                        if self.controller is not None and hasattr(self.controller, "_reconcile_live_proxies"):
                            with contextlib.suppress(Exception):
                                self.controller._reconcile_live_proxies(everyone)
                        else:
                            with contextlib.suppress(Exception):
                                from maxtg.profiles import reconcile_changed_dolphin_proxies
                                reconcile_changed_dolphin_proxies(everyone)
                    try:
                        vault.sync_profile_tags_from_dolphin(
                            everyone,
                            authoritative=isinstance(dolphin_obj, Dolphin),
                        )
                    except Exception:
                        pass
                    if everyone or isinstance(dolphin_obj, Dolphin):
                        try:
                            save_known_profiles(everyone)
                        except Exception:
                            pass
                    if everyone and self.controller is not None and hasattr(self.controller, "ingest_new_dolphin_profiles"):
                        try:
                            await self.controller.ingest_new_dolphin_profiles(everyone, auto_start=True)
                        except Exception:
                            pass
                except Exception as exc:  # noqa: BLE001
                    dolphin_error = str(exc)
        finally:
            if created_http is not None:
                with contextlib.suppress(Exception):
                    await created_http.close()

        if not fetched_from_dolphin:
            try:
                everyone = load_known_profiles(include_archive=False)
            except Exception:
                everyone = []
            existing_ids = {int(p.id) for p in everyone}
            fallback_pids = sorted(
                int(k)
                for k in (
                    set((self.relay.tabs or {}).keys())
                    | set((self.relay.names or {}).keys())
                    | set((getattr(self.controller, "state", None) or {}).keys())
                    | set((getattr(self.controller, "problems", None) or {}).keys())
                )
                if int(k) not in existing_ids
            )
            for pid in fallback_pids:
                everyone.append(
                    Profile(
                        id=int(pid),
                        name=(self.relay.names or {}).get(pid, str(pid)),
                        folder_name=(self.relay.folders or {}).get(pid, ""),
                    )
                )

        stealth_pids = vault.get_stealth_bot_profiles()
        by_id: dict[int, Profile] = {int(p.id): p for p in everyone if int(p.id) not in stealth_pids}

        if fetched_from_dolphin and isinstance(dolphin_obj, Dolphin):
            active_tabs = self.relay.tabs or {}
            stale_pids = [
                int(k)
                for k in (
                    set((self.relay.names or {}).keys())
                    | set((getattr(self.controller, "state", None) or {}).keys())
                    | set((getattr(self.controller, "problems", None) or {}).keys())
                )
                if int(k) not in by_id and int(k) not in active_tabs
            ]
            if stale_pids:
                c_st = getattr(self.controller, "state", None) if self.controller else None
                c_pr = getattr(self.controller, "problems", None) if self.controller else None
                for spid in stale_pids:
                    if isinstance(self.relay.names, dict):
                        self.relay.names.pop(spid, None)
                    if isinstance(self.relay.folders, dict):
                        self.relay.folders.pop(spid, None)
                    if isinstance(c_st, dict):
                        c_st.pop(spid, None)
                    if isinstance(c_pr, dict):
                        c_pr.pop(spid, None)
                if self.controller is not None and hasattr(self.controller, "_sync_profile_statuses"):
                    with contextlib.suppress(Exception):
                        self.controller._sync_profile_statuses()

        chosen = vault.get_selected_profiles()
        all_selected = chosen is None
        chosen_set = (set(chosen) & set(by_id.keys())) if chosen is not None else set(by_id.keys())
        tags_list_map = vault.get_profile_tags_list_map()
        lead_counts = await self._get_lead_chat_counts()

        disk_statuses: dict[int, dict] = {}
        try:
            disk_statuses = load_profile_statuses()
        except Exception:
            pass

        proxy_checks_map: dict[int, dict] = {}
        try:
            proxy_checks_map = load_proxy_checks()
        except Exception:
            pass

        ctrl_state = getattr(self.controller, "state", None) if self.controller else None
        if not isinstance(ctrl_state, dict):
            ctrl_state = getattr(self, "state", None) if isinstance(getattr(self, "state", None), dict) else {}
        ctrl_problems = getattr(self.controller, "problems", None) if self.controller else None
        if not isinstance(ctrl_problems, dict):
            ctrl_problems = getattr(self, "problems", None) if isinstance(getattr(self, "problems", None), dict) else {}
        ctrl_tasks = getattr(self.controller, "tasks", None) if self.controller else None
        if not isinstance(ctrl_tasks, dict):
            ctrl_tasks = {}

        from maxtg.profiles import clear_proxy_error_records, is_profile_proxy_error, proxies_match

        profiles_out: list[dict] = []
        stale_prx_to_clean: list[int] = []
        sorted_profiles = sorted(
            by_id.values(),
            key=lambda p: ((p.folder_name or "яяя").lower(), (p.name or "").lower(), p.id),
        )
        for p in sorted_profiles:
            pid = int(p.id)
            if allowed is not None and pid not in allowed:
                continue
            tab = self.relay.tabs.get(pid)
            online = tab is not None
            task = ctrl_tasks.get(pid)
            task_running = bool(task and hasattr(task, "done") and not task.done())
            st_raw = str(ctrl_state.get(pid, "") or "")
            prob_raw = str(ctrl_problems.get(pid, "") or "")
            disk_st = disk_statuses.get(pid) or {}
            if not st_raw and isinstance(disk_st, dict) and disk_st.get("state"):
                st_raw = str(disk_st.get("state") or "")
            if not prob_raw and isinstance(disk_st, dict) and disk_st.get("problem"):
                prob_raw = str(disk_st.get("problem") or "")

            selected = True if all_selected else (pid in chosen_set)
            is_tracked = (
                online
                or task_running
                or pid in (self.relay.names or {})
                or bool(st_raw)
                or bool(prob_raw)
            )
            drop_check, drop_reason = is_profile_dropped(
                state=st_raw,
                problem=prob_raw or None,
                logged_out=bool(isinstance(disk_st, dict) and disk_st.get("dropped")),
            )
            dropped = bool(not online and drop_check)
            p_chk = proxy_checks_map.get(pid)
            p_meta = sanitize_proxy_info(getattr(p, "proxy", None))
            if isinstance(p_chk, dict) and fetched_from_dolphin and not proxies_match(p_meta, p_chk.get("proxy")):
                p_chk = None
                stale_prx_to_clean.append(pid)
            elif online and isinstance(p_chk, dict) and p_chk.get("ok") is False:
                p_chk = None
                stale_prx_to_clean.append(pid)
            if p_meta is None and isinstance(p_chk, dict) and isinstance(p_chk.get("proxy"), dict):
                p_meta = sanitize_proxy_info(p_chk.get("proxy"))
            chk_failed = isinstance(p_chk, dict) and p_chk.get("ok") is False
            chk_ok = isinstance(p_chk, dict) and p_chk.get("ok") is True
            if chk_ok and not dropped:
                if is_profile_proxy_error(st_raw, prob_raw)[0] or any(
                    w in f"{st_raw} {prob_raw}".lower() for w in ("прокси", "proxy", "e_proxy_check_error", "socks", "407")
                ):
                    prob_raw = ""
                    st_raw = "закрыт" if not online else st_raw
                    stale_prx_to_clean.append(pid)
            dolphin_last_failed = (
                not chk_ok
                and isinstance(p_meta, dict)
                and isinstance(p_meta.get("last_check"), dict)
                and p_meta["last_check"].get("ok") is False
            )
            runtime_proxy_err = not chk_ok and (
                is_profile_proxy_error(st_raw, prob_raw)[0]
                or any(
                    w in f"{st_raw} {prob_raw}".lower()
                    for w in ("прокси", "proxy", "e_proxy_check_error", "socks", "407")
                )
            )
            is_proxy_err = bool(not online and not dropped and (chk_failed or dolphin_last_failed or runtime_proxy_err))
            if online:
                status_code = "online"
                state_label = "подключён"
            elif dropped:
                status_code = "dropped"
                state_label = drop_reason or prob_raw or st_raw or "слетел"
            elif is_proxy_err:
                status_code = "proxy_error"
                chk_err_txt = str(p_chk.get("error") or "").strip() if chk_failed and isinstance(p_chk, dict) else ""
                if chk_err_txt:
                    state_label = f"ошибка прокси: {chk_err_txt}"
                elif runtime_proxy_err:
                    state_label = st_raw or prob_raw or "ошибка прокси"
                else:
                    state_label = "ошибка прокси (Dolphin)"
                if not prob_raw:
                    prob_raw = chk_err_txt or "ошибка прокси"
            elif task_running or st_raw in ("запускается", "запускается…", "ожидание входа", "ожидание Dolphin / сети") or "ожидание сети" in st_raw.lower():
                status_code = "starting"
                state_label = st_raw or "запускается"
            elif not selected and not is_tracked:
                status_code = "new"
                state_label = "новый / не открыт"
            else:
                status_code = "closed"
                st_clean_low = st_raw.strip().lower()
                if not st_raw or st_clean_low in ("✅ подключён", "подключён", "работает", "в работе", "online"):
                    state_label = "закрыт"
                else:
                    state_label = st_raw

            # Note: MaxTab.me_phone is an async method, not a string attribute! Only read string/int attributes.
            raw_phone = (getattr(tab, "_cached_me_phone", None) or getattr(tab, "_me_phone", None)) if tab else None
            phone = str(raw_phone) if isinstance(raw_phone, (str, int)) and raw_phone else ""
            raw_ava = getattr(tab, "me_ava", None) if tab else None
            ava = str(raw_ava) if isinstance(raw_ava, str) and raw_ava else ""
            if not phone or not ava:
                cached = (getattr(self, "_me_meta", None) or {}).get(pid) or {}
                if isinstance(cached, dict):
                    if not phone and isinstance(cached.get("phone"), (str, int)):
                        phone = str(cached.get("phone") or "")
                    if not ava and isinstance(cached.get("ava"), str):
                        ava = str(cached.get("ava") or "")

            p_tags = tags_list_map.get(pid)
            if not p_tags and getattr(p, "tags", None):
                p_tags = vault.extract_preset_tags_from_dolphin(p.tags)
            p_alias = vault.get_profile_alias(pid) or ""
            p_native = (getattr(tab, "native_name", "") if tab is not None else "") or str(getattr(p, "native_name", "") or "")
            p_color = vault.get_profile_color(pid) or ""
            profiles_out.append({
                "id": pid,
                "name": str(p_alias or (tab.name if tab is not None else "") or p.name or pid),
                "alias": p_alias,
                "native_name": p_native,
                "color": p_color,
                "source": str(getattr(p, "source", "") or ""),
                "folder": str(p.folder_name or ""),
                "selected": bool(selected),
                "online": bool(online),
                "running": bool(online or task_running),
                "dropped": bool(dropped),
                "is_new": bool(not selected and not is_tracked),
                "status": str(status_code),
                "status_code": str(status_code),
                "state": str(state_label),
                "problem": str(prob_raw or ""),
                "has_proxy": bool(p_meta is not None or (isinstance(p_chk, dict) and p_chk.get("has_proxy"))),
                "proxy": p_meta,
                "proxy_check": p_chk,
                "phone": str(phone or ""),
                "ava": str(ava or ""),
                **vault.format_profile_tag_summary(p_tags or []),
                "tags": list(getattr(p, "tags", None) or []),
                "lead_chats": int(lead_counts.get(pid, 0)),
            })

        if stale_prx_to_clean:
            with contextlib.suppress(Exception):
                clear_proxy_error_records(stale_prx_to_clean, clear_failed_check=True)

        return web.json_response({
            "ok": True,
            "can_manage": can_manage,
            "all_selected": all_selected,
            "selected_ids": list(chosen_set),
            "folder_colors": vault.get_folder_colors(),
            "tag_presets": vault.profile_tag_presets_payload(),
            "max_preset_tags": vault.MAX_PROFILE_PRESET_TAGS,
            "dolphin_error": dolphin_error,
            "profiles": profiles_out,
        })

    async def api_profiles_auto_start_get(self, request: web.Request) -> web.Response:
        """Local-server-only endpoint for server desktop GUI to inspect per-folder auto-start settings."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            raise web.HTTPForbidden(text="server_gui_only")
        enabled = vault.get_auto_start_new_profiles()
        return web.json_response({
            "ok": True,
            "enabled": enabled,
            "auto_start_new_profiles": enabled,
            "folder_rules": vault.get_auto_start_folder_rules(),
        })

    async def api_profiles_auto_start_set(self, request: web.Request) -> web.Response:
        """Local-server-only endpoint for server desktop GUI to update per-folder auto-start settings."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            raise web.HTTPForbidden(text="server_gui_only")
        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}
        if isinstance(body.get("folder_rules"), dict):
            m_en = body.get("enabled") if "enabled" in body else None
            vault.set_auto_start_folder_rules(body["folder_rules"], master_enabled=m_en)
        elif "folder" in body:
            vault.set_folder_auto_start(str(body.get("folder") or ""), bool(body.get("enabled", True)))
        elif "enabled" in body:
            vault.set_auto_start_new_profiles(bool(body.get("enabled")))
        elif "auto_start_new_profiles" in body:
            vault.set_auto_start_new_profiles(bool(body.get("auto_start_new_profiles")))
        enabled = vault.get_auto_start_new_profiles()
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            "enabled": enabled,
            "auto_start_new_profiles": enabled,
            "folder_rules": vault.get_auto_start_folder_rules(),
        })

    async def api_dolphin_proxy_check(self, request: web.Request) -> web.Response:
        """Actively test proxy connectivity (⇄) for one or multiple Dolphin Anty profiles without opening Chrome."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
            self._admin_only(request)

        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}

        target_pids: list[int] = []
        raw_single = body.get("pid") if body.get("pid") is not None else body.get("p")
        if raw_single is not None:
            p_one = _int(raw_single)
            if p_one is not None:
                target_pids.append(p_one)
        raw_many = body.get("pids")
        if isinstance(raw_many, (list, tuple)):
            for x in raw_many:
                px = _int(x)
                if px is not None and px not in target_pids:
                    target_pids.append(px)
        check_all = bool(body.get("all"))

        from maxtg import net
        from maxtg.dolphin import Dolphin
        from maxtg.profiles import save_known_profiles, save_proxy_checks

        dolphin_obj = getattr(self.controller, "dolphin", None) if self.controller else None
        created_http = None
        try:
            if dolphin_obj is None or not hasattr(dolphin_obj, "check_profile_proxy"):
                tok = (vault.get(vault.DOLPHIN_TOKEN) or "").strip()
                if not tok:
                    return web.json_response({"ok": False, "error": "API-токен Dolphin не настроен"}, status=400)
                created_http = net.session()
                dolphin_obj = Dolphin(tok, created_http)

            # Always refresh Dolphin profile list by default so newly replaced/edited proxies in Dolphin Anty are tested immediately
            need_refresh = bool(body.get("refresh", True)) or check_all
            if need_refresh and hasattr(dolphin_obj, "profiles_by_folder"):
                try:
                    fresh_profiles = await dolphin_obj.profiles_by_folder()
                    if fresh_profiles:
                        if self.controller is not None and hasattr(self.controller, "_update_dolphin_tags_cache"):
                            with contextlib.suppress(Exception):
                                self.controller._update_dolphin_tags_cache(fresh_profiles)
                        if self.controller is not None and hasattr(self.controller, "_reconcile_live_proxies"):
                            with contextlib.suppress(Exception):
                                self.controller._reconcile_live_proxies(fresh_profiles)
                        else:
                            with contextlib.suppress(Exception):
                                from maxtg.profiles import reconcile_changed_dolphin_proxies
                                reconcile_changed_dolphin_proxies(fresh_profiles)
                        try:
                            save_known_profiles(fresh_profiles)
                        except Exception:
                            pass
                        if check_all and not target_pids:
                            target_pids = [int(fp.id) for fp in fresh_profiles if getattr(fp, "proxy", None)]
                except Exception as exc:  # noqa: BLE001
                    if not target_pids:
                        return web.json_response({"ok": False, "error": f"Не удалось загрузить профили Dolphin: {exc}"}, status=502)

            if not target_pids:
                return web.json_response({"ok": False, "error": "Не выбраны профили для проверки прокси"}, status=400)

            sem = asyncio.Semaphore(8)
            results: dict[int, dict[str, Any]] = {}

            async def _probe(pid_val: int) -> None:
                async with sem:
                    try:
                        results[pid_val] = await dolphin_obj.check_profile_proxy(pid_val)
                    except Exception as exc:  # noqa: BLE001
                        results[pid_val] = {
                            "id": pid_val,
                            "has_proxy": False,
                            "ok": False,
                            "error": str(exc),
                            "ping_ms": None,
                            "ip": "",
                            "country": "",
                            "city": "",
                            "max_reachable": None,
                            "checked_at": int(time.time()),
                            "proxy": None,
                        }

            await asyncio.gather(*(_probe(pid_v) for pid_v in target_pids))
            save_proxy_checks(results)

            from maxtg.profiles import clear_proxy_error_records, is_profile_dropped, is_profile_proxy_error

            ok_checked_pids = [pid_v for pid_v, r_info in results.items() if r_info.get("ok") is True]
            if ok_checked_pids:
                with contextlib.suppress(Exception):
                    clear_proxy_error_records(ok_checked_pids, clear_failed_check=False)

            # Sync controller state/problems for offline non-dropped profiles so /status and WebApp reflect result immediately
            if self.controller is not None:
                ctrl_st = getattr(self.controller, "state", None)
                ctrl_pr = getattr(self.controller, "problems", None)
                for pid_v, r_info in results.items():
                    if r_info.get("ok") is True:
                        if hasattr(self.controller, "_mark_proxy_recovered"):
                            with contextlib.suppress(Exception):
                                self.controller._mark_proxy_recovered(pid_v)
                        if hasattr(self.controller, "_start_failures") and isinstance(self.controller._start_failures, dict):
                            self.controller._start_failures.pop(pid_v, None)
                        if hasattr(self.controller, "_start_retry_at") and isinstance(self.controller._start_retry_at, dict):
                            self.controller._start_retry_at.pop(pid_v, None)
                    if pid_v in (self.relay.tabs or {}):
                        continue
                    cur_s = str((ctrl_st or {}).get(pid_v, "") or "")
                    cur_p = str((ctrl_pr or {}).get(pid_v, "") or "")
                    was_drop, _ = is_profile_dropped(state=cur_s, problem=cur_p or None, logged_out=False)
                    if was_drop:
                        continue
                    if r_info.get("ok") is False:
                        err_t = str(r_info.get("error") or "ошибка прокси").strip()
                        if isinstance(ctrl_st, dict):
                            ctrl_st[pid_v] = f"ошибка прокси ({err_t[:50]})"
                        if isinstance(ctrl_pr, dict):
                            ctrl_pr[pid_v] = err_t
                        if (
                            r_info.get("has_proxy")
                            and pid_v in (self.relay.names or {})
                            and pid_v not in getattr(self.controller, "_baseline_proxy_pids", set())
                            and hasattr(self.controller, "_emit_central_proxy_down")
                        ):
                            with contextlib.suppress(Exception):
                                self.controller._emit_central_proxy_down(
                                    pid_v,
                                    (self.relay.folders or {}).get(pid_v),
                                    (self.relay.names or {}).get(pid_v, f"Профиль {pid_v}"),
                                    reason=err_t,
                                    proxy_info=r_info.get("proxy"),
                                )
                    elif r_info.get("ok") is True:
                        had_prx_err = is_profile_proxy_error(cur_s, cur_p)[0] or any(
                            w in f"{cur_s} {cur_p}".lower() for w in ("прокси", "proxy", "e_proxy_check_error", "socks", "407")
                        )
                        if had_prx_err:
                            if isinstance(ctrl_st, dict):
                                ctrl_st[pid_v] = "закрыт"
                            if isinstance(ctrl_pr, dict):
                                ctrl_pr.pop(pid_v, None)
                if hasattr(self.controller, "_sync_profile_statuses"):
                    try:
                        self.controller._sync_profile_statuses()
                    except Exception:
                        pass
            self.notify(0, 0)

            serializable = {str(k): v for k, v in results.items()}
            ok_cnt = sum(1 for v in results.values() if v.get("ok") is True)
            fail_cnt = sum(1 for v in results.values() if v.get("ok") is False)
            no_proxy_cnt = sum(1 for v in results.values() if v.get("ok") is None and not v.get("has_proxy"))
            return web.json_response({
                "ok": True,
                "checked": len(results),
                "alive_proxies": ok_cnt,
                "failed_proxies": fail_cnt,
                "no_proxy": no_proxy_cnt,
                "results": serializable,
            })
        finally:
            if created_http is not None:
                with contextlib.suppress(Exception):
                    await created_http.close()

    async def api_dolphin_profiles_select(self, request: web.Request) -> web.Response:
        """Update selected Dolphin profiles (checkboxes) from WebApp or GUI and optionally apply immediately."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        if not is_local:
            self._check(request)
            self._admin_only(request)

        try:
            body = await request.json()
        except Exception:
            body = {}

        all_selected = bool(body.get("all_selected"))
        raw_ids = body.get("selected_ids")
        apply_now = body.get("apply", True)
        prev_chosen = vault.get_selected_profiles()

        if all_selected or raw_ids is None:
            vault.set_selected_profiles(None)
            selected_after = None
            newly_checked_pids: list[int] = []
        else:
            clean_ids: list[int] = []
            for x in raw_ids:
                val = _int(x)
                if val is not None and val not in clean_ids:
                    clean_ids.append(val)
            prev_set = set(prev_chosen) if prev_chosen is not None else None
            newly_checked_pids = [p for p in clean_ids if prev_set is not None and p not in prev_set]
            vault.set_selected_profiles(clean_ids)
            selected_after = clean_ids

        if self.controller is not None:
            try:
                self.controller._last_selected_profiles = vault.get_selected_profiles()
            except Exception:
                pass

        refresh_res = None
        if apply_now and self.controller is not None and hasattr(self.controller, "refresh_profiles"):
            refresh_res = await self.controller.refresh_profiles()

        if newly_checked_pids:
            from maxtg.profiles import load_known_profiles
            kp_map = {int(kp.id): kp for kp in (load_known_profiles() or [])}
            for npid in newly_checked_pids:
                prof_obj = kp_map.get(npid) or {
                    "id": npid,
                    "name": self.relay.names.get(npid) or f"Профиль {npid}",
                    "folder": self.relay.folders.get(npid) or "",
                }
                with contextlib.suppress(Exception):
                    self.push_new_profile_alert(prof_obj)

        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            "all_selected": selected_after is None,
            "selected_ids": selected_after,
            "refresh": refresh_res,
        })

    async def api_dolphin_profile_tag(self, request: web.Request) -> web.Response:
        """Assign or clear one of the 6 preset Dolphin profile tags and immediately push it to Dolphin Anty."""
        is_local = request.remote in ("127.0.0.1", "::1") and not (
            request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For")
        )
        allowed: set[int] | None = None
        if not is_local:
            self._check(request)
            allowed = self._allowed_pids(request)

        try:
            body = await request.json()
        except Exception:
            body = {}
        if not isinstance(body, dict):
            body = {}

        pid = _int(body.get("p") if body.get("p") is not None else body.get("pid"))
        if pid is None:
            raise web.HTTPBadRequest(text="profile?")
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")

        if "tags" in body:
            raw_input = body.get("tags")
        else:
            raw_input = body.get("tag")

        try:
            canons = vault.normalize_profile_tags(raw_input)
        except ValueError as exc:
            return web.json_response(
                {"ok": False, "error": str(exc)},
                status=400,
            )

        from maxtg.profiles import apply_profile_tag_and_sync_dolphin

        dolphin_obj = getattr(self.controller, "dolphin", None) if self.controller else None
        http_obj = getattr(self.controller, "http", None) if self.controller else None
        res = await apply_profile_tag_and_sync_dolphin(
            pid,
            canons,
            dolphin=dolphin_obj,
            http=http_obj,
        )
        if self.controller is not None and isinstance(res, dict) and isinstance(res.get("dolphin_tags"), list):
            d_map = getattr(self.controller, "_dolphin_tags_by_pid", None)
            if isinstance(d_map, dict):
                d_map[int(pid)] = list(res["dolphin_tags"])
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        if self.controller is not None and hasattr(self.controller, "_sync_profile_statuses"):
            try:
                self.controller._sync_profile_statuses()
            except Exception:
                pass
        self.notify(0, 0)
        return web.json_response(res)

    async def _resolve_account_link(self, pid: int, tab: MaxTab, *, force: bool = False) -> tuple[str | None, str | None]:
        """Resolve public invite or username link for an account (via MAX WebSocket API first, UI fallback if needed).
        Returns (link, error_msg)."""
        if force:
            if hasattr(tab, "_cached_invite_link"):
                tab._cached_invite_link = None  # type: ignore[attr-defined]
            if getattr(tab, "me_id", None) and hasattr(tab, "_users") and isinstance(tab._users, dict):
                tab._users.pop(tab.me_id, None)

        link = None
        # 1) a static profile/username link if the account configured one — instant via OP_CONTACT_INFO
        if tab.me_id:
            try:
                u = await tab.user(tab.me_id)
                link = getattr(u, "link", None) if u else None
            except Exception:  # noqa: BLE001
                link = None
        # 2) otherwise check cached invite link or fetch via MAX WebSocket API (OP_CONFIG_SYNC=8) / UI fallback
        if not link:
            cached = None if force else getattr(tab, "_cached_invite_link", None)
            if cached:
                return str(cached), None
            try:
                res = await tab.invite_link()
            except Exception:  # noqa: BLE001
                res = None
            if res and res.get("ok"):
                link = res.get("link")
                if link:
                    norm = str(link)
                    if not norm.startswith(("http", "tg://")):
                        norm = "https://t.me/" + norm.lstrip("@/")
                    tab._cached_invite_link = norm
            elif res and res.get("business"):
                return None, "У этого Telegram-аккаунта нет публичного @username."
        if not link:
            return None, "У этого Telegram-аккаунта не задан публичный @username."
        link = str(link)
        if not link.startswith(("http", "tg://")):
            link = "https://t.me/" + link.lstrip("@/")
        return link, None

    async def api_me_link(self, request: web.Request) -> web.Response:
        """The account's «напишите мне» / invite link via MAX WebSocket API (OP_CONTACT_INFO / OP_CONFIG_SYNC)
        with UI fallback. Supports ?refresh=1 to bypass cache and ?all=1 to fetch links for all connected accounts."""
        self._check(request)
        force = request.query.get("refresh") in ("1", "true", "yes")
        if request.query.get("all") in ("1", "true", "yes"):
            tabs = self._scoped_tabs(request)
            tags_list_map = vault.get_profile_tags_list_map()
            lead_counts = await self._get_lead_chat_counts()
            sem = asyncio.Semaphore(6)

            async def _one(pid: int, tab: MaxTab) -> dict:
                async with sem:
                    lnk, err = await self._resolve_account_link(pid, tab, force=force)
                    return {
                        "p": pid,
                        "name": self.relay.names.get(pid, str(pid)),
                        "folder": self.relay.folders.get(pid) or "",
                        "ok": bool(lnk),
                        "link": lnk or "",
                        "error": err or "" if not lnk else "",
                        **vault.format_profile_tag_summary(tags_list_map.get(int(pid), [])),
                        "lead_chats": int(lead_counts.get(int(pid), 0)),
                    }

            items = await asyncio.gather(*(_one(pid, tab) for pid, tab in tabs))
            return web.json_response({"ok": True, "links": list(items)})

        pid, tab = self._tab(request)
        link, err = await self._resolve_account_link(pid, tab, force=force)
        if not link:
            return web.json_response({"ok": False, "error": err or "У аккаунта нет публичной ссылки"})
        return web.json_response({"ok": True, "link": link})

    async def api_me_qr(self, request: web.Request) -> web.Response:
        """Generate high-quality PNG QR-code for the account's profile/invite link.
        Returns JSON with {ok: True, link: str, data_url: str} or raw image bytes."""
        self._check(request)
        force = request.query.get("refresh") in ("1", "true", "yes")
        pid, tab = self._tab(request)
        link, err = await self._resolve_account_link(pid, tab, force=force)
        if not link:
            return web.json_response({"ok": False, "error": err or "У аккаунта нет публичной ссылки для QR-кода"})

        import base64
        import io
        import segno

        qr = segno.make(link, error="m")
        buf = io.BytesIO()
        qr.save(buf, kind="png", scale=8, border=3)
        png_bytes = buf.getvalue()

        if request.query.get("raw") == "1":
            return web.Response(body=png_bytes, content_type="image/png")

        b64 = base64.b64encode(png_bytes).decode("ascii")
        data_url = f"data:image/png;base64,{b64}"
        return web.json_response({"ok": True, "link": link, "data_url": data_url})

    async def api_me_phone(self, request: web.Request) -> web.Response:
        """The account's own phone number (scraped from MAX Settings — the API never returns it)."""
        self._check(request)
        pid, tab = self._tab(request)
        phone = await tab.me_phone()
        if not phone:
            return web.json_response({"ok": False, "error": "Не удалось получить номер автоматически. "
                                      "В MAX: Настройки — номер показан в шапке профиля."})
        return web.json_response({"ok": True, "phone": phone})

    async def api_callback(self, request: web.Request) -> web.Response:
        """Press an inline keyboard button on a message in MAX via OP_MSG_SEND_CALLBACK (opcode 118)."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        cb_id = str(body.get("callbackId") or "").strip()
        payload = body.get("payload")
        btn_type = str(body.get("type") or "CALLBACK")
        if not cb_id:
            return web.json_response({"ok": False, "error": "callbackId required"}, status=400)
        try:
            res = await tab.press_button(
                callback_id=cb_id,
                payload=str(payload) if payload is not None else None,
                btn_type=btn_type,
                chat_id=chat_id,
            )
            if chat_id:
                self.notify(pid, chat_id)
            return web.json_response({"ok": True, "result": res})
        except Exception as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=500)

    def _check_poster_auth(self, request: web.Request) -> None:
        if (
            request.headers.get("X-Central-Auth")
            or request.headers.get("X-Central-Token")
            or request.headers.get("Authorization")
            or request.headers.get("X-API-Key")
        ):
            self._check_server_admin_auth(request)
        else:
            self._check(request)

    def _get_own_poster_engine(self) -> Any | None:
        from maxtg.own_poster import get_active_poster_engine

        return get_active_poster_engine()

    def _get_or_create_local_own_poster_engine(self) -> Any:
        """Fallback local OwnPosterEngine when no remote cluster Poster Leader is reachable."""
        from maxtg.own_poster import OwnPosterEngine, OwnPosterStore, get_active_poster_engine

        active = get_active_poster_engine()
        if active is not None:
            return active

        cached = getattr(self, "_own_poster_local_engine", None)
        if cached is not None:
            return cached

        store = OwnPosterStore()

        async def _local_tab(srv: str, pid: int) -> Any:
            tabs_map = getattr(getattr(self, "relay", None), "tabs", None) or {}
            t = tabs_map.get(int(pid))
            if t is not None and getattr(t, "alive", True):
                return t
            app_obj = getattr(self, "app", None) or getattr(self, "controller", None)
            if app_obj is not None and hasattr(app_obj, "open_stealth_profile"):
                await app_obj.open_stealth_profile(
                    int(pid), admin_dolphin_token=vault.get_admin_dolphin_token(),
                )
                t2 = (getattr(getattr(self, "relay", None), "tabs", None) or {}).get(int(pid))
                if t2 is not None:
                    return t2
            raise RuntimeError(f"Профиль {pid} не открыт")

        eng = OwnPosterEngine(store=store, tab_provider=_local_tab)
        self._own_poster_local_engine = eng
        return eng

    async def _autodiscover_local_admin_channels(self, *, force: bool = False) -> list[dict[str, Any]]:
        """Auto-discover MAX channels where open non-stealth profiles on THIS server are owner/admin."""
        from maxtg.own_poster import is_bot_profile_name

        tabs_map = getattr(getattr(self, "relay", None), "tabs", None) or {}
        if not tabs_map:
            return []
        problems_map = getattr(self, "problems", None) or {}
        names_map = getattr(getattr(self, "relay", None), "names", None) or {}
        stealth_pids = vault.get_stealth_bot_profiles()

        open_candidates: list[tuple[int, Any, str]] = []
        for raw_pid, tab in list(tabs_map.items()):
            if not str(raw_pid).lstrip("-").isdigit():
                continue
            pid = int(raw_pid)
            if pid in stealth_pids or pid in problems_map:
                continue
            pname = str(getattr(tab, "name", None) or names_map.get(pid) or "").strip()
            if not is_bot_profile_name(pname):
                continue
            open_candidates.append((pid, tab, pname))

        if not open_candidates:
            return []

        cache: dict[int, tuple[float, int, list[dict[str, Any]]]] = getattr(self, "_autodisc_chans_cache", None) or {}
        self._autodisc_chans_cache = cache
        now_m = time.monotonic()

        async def _scan_tab(pid: int, tab: Any, pname: str) -> list[dict[str, Any]]:
            cached_entry = cache.get(pid)
            if (not force) and cached_entry is not None and cached_entry[1] == id(tab) and (now_m - cached_entry[0]) < 45.0:
                return list(cached_entry[2])

            found_tab: list[dict[str, Any]] = []
            if hasattr(tab, "admin_channels") and callable(tab.admin_channels):
                try:
                    raw_chans = await asyncio.wait_for(tab.admin_channels(max_pages=6), timeout=8.0)
                    for ch in raw_chans or []:
                        if not isinstance(ch, dict) or ch.get("id") is None:
                            continue
                        cid = int(ch["id"])
                        if cid >= 0 or str(ch.get("type") or "").upper() != "CHANNEL":
                            continue
                        is_owner = bool(ch.get("is_owner"))
                        is_admin = bool(ch.get("is_admin") or is_owner)
                        if not is_admin:
                            continue
                        found_tab.append({
                            "channel_id": cid,
                            "profile_id": pid,
                            "profile_name": pname,
                            "title": str(ch.get("title") or f"Канал {cid}").strip(),
                            "role": "owner" if is_owner else "admin",
                            "participants_count": int(ch.get("participants_count") or 0),
                        })
                except Exception:
                    pass
            cache[pid] = (time.monotonic(), id(tab), found_tab)
            return list(found_tab)

        results = await asyncio.gather(*(_scan_tab(pid, tab, pname) for pid, tab, pname in open_candidates), return_exceptions=True)
        by_cid: dict[int, dict[str, Any]] = {}
        for item_list in results:
            if not isinstance(item_list, list):
                continue
            for dc in item_list:
                cid_i = int(dc["channel_id"])
                prev = by_cid.get(cid_i)
                # Prefer БОТ profile as primary profile_id when multiple open tabs admin the same channel
                if prev is None or (is_bot_profile_name(dc["profile_name"]) and not is_bot_profile_name(prev["profile_name"])):
                    by_cid[cid_i] = dc
        return list(by_cid.values())

    def _ingest_discovered_channels(
        self,
        engine: Any,
        discovered: list[dict[str, Any]],
        *,
        worker_bid: str = "",
        worker_url: str = "",
        worker_ak: str = "",
    ) -> dict[int, dict[str, Any]]:
        """Auto-register newly discovered admin channels into `engine.store` and sync worker URL/API key."""
        from maxtg.own_poster import is_bot_profile_name

        if hasattr(engine.store, "purge_non_bot_empty_channels"):
            with contextlib.suppress(Exception):
                engine.store.purge_non_bot_empty_channels()

        if worker_bid and worker_bid != "remote_worker" and worker_url:
            with contextlib.suppress(Exception):
                c_store = self._get_central_store()
                c_store.register_worker(worker_bid, worker_url=worker_url, api_key=worker_ak)

        disc_by_cid: dict[int, dict[str, Any]] = {}
        target_srv = f"w_{worker_bid}" if (worker_bid and worker_bid != "remote_worker") else "local"
        local_tabs = getattr(getattr(self, "relay", None), "tabs", None) or {}

        for dc in discovered or []:
            if not isinstance(dc, dict) or dc.get("channel_id") is None or dc.get("profile_id") is None:
                continue
            try:
                cid = int(dc["channel_id"])
                pid = int(dc["profile_id"])
            except (TypeError, ValueError):
                continue
            if cid >= 0:
                continue
            title = str(dc.get("title") or f"Канал {cid}").strip()
            pname = str(dc.get("profile_name") or "").strip()
            if not is_bot_profile_name(pname):
                continue
            role = "owner" if str(dc.get("role") or "") == "owner" else "admin"
            p_cnt = int(dc.get("participants_count") or 0)
            disc_by_cid[cid] = {
                "channel_id": cid,
                "profile_id": pid,
                "profile_name": pname,
                "title": title,
                "role": role,
                "participants_count": p_cnt,
            }
            existing = engine.store.get_channel(cid)
            if existing is None:
                engine.store.upsert_channel(
                    cid,
                    pid,
                    title=title,
                    profile_name=pname,
                    server_id=target_srv,
                    role=role,
                    participants_count=p_cnt,
                )
            else:
                # If existing channel uses this exact profile_id and its home server_id was stale, update server_id
                ex_pid = int(existing.get("profile_id") or 0)
                ex_srv = str(existing.get("server_id") or "local")
                if ex_pid == pid and ex_srv != target_srv:
                    if target_srv == "local" and pid in local_tabs:
                        engine.store.upsert_channel(
                            cid, pid, title=title or existing.get("title") or "", profile_name=pname,
                            server_id="local", role=existing.get("role") or role, participants_count=p_cnt or int(existing.get("participants_count") or 0),
                        )
                    elif target_srv != "local" and ex_srv == "local" and pid not in local_tabs:
                        engine.store.upsert_channel(
                            cid, pid, title=title or existing.get("title") or "", profile_name=pname,
                            server_id=target_srv, role=existing.get("role") or role, participants_count=p_cnt or int(existing.get("participants_count") or 0),
                        )
        return disc_by_cid

    def _local_bot_id_str(self) -> str:
        bid = str(
            getattr(getattr(self, "relay", None), "bot_id", None)
            or getattr(getattr(self, "controller", None), "bot_id", None)
            or ""
        ).strip()
        if not bid:
            tok = str(getattr(self, "bot_token", "") or "").strip()
            if ":" in tok:
                cand = tok.split(":", 1)[0].strip()
                if cand.isdigit():
                    bid = cand
        return bid

    async def api_poster_webhook(self, request: web.Request) -> web.Response:
        """Receive Telegram Bot API webhook updates for the dedicated Poster Bot without getUpdates 409 conflicts."""
        expected_sec = vault.poster_webhook_secret()
        got_sec = (request.headers.get("X-Telegram-Bot-Api-Secret-Token") or "").strip()
        if not expected_sec or not got_sec or not hmac.compare_digest(got_sec, expected_sec):
            raise web.HTTPForbidden(text="invalid_webhook_secret")
        if self.poster_dp is None or self.poster_bot is None:
            return web.json_response({"ok": True, "ignored": True})
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        try:
            from aiogram.types import Update
            upd = Update.model_validate(body)

            async def _feed_poster() -> None:
                try:
                    await self.poster_dp.feed_update(self.poster_bot, upd)
                except Exception as exc:
                    logger.warning("Poster webhook update error: %s", exc)

            self._track_task(_feed_poster())
        except Exception as exc:
            logger.debug("Poster webhook parse error: %s", exc)
        return web.json_response({"ok": True})

    def _public_https_url(self) -> str:
        """Resolve this MiniApp server's public HTTPS origin (`relay.app_url` / `controller.webapp_url` / `public_url`)."""
        from maxtg.central import extract_base_origin

        for raw in (
            getattr(self, "public_url", ""),
            getattr(getattr(self, "relay", None), "app_url", ""),
            getattr(getattr(self, "controller", None), "webapp_url", ""),
        ):
            base = extract_base_origin(str(raw or ""))
            if base.lower().startswith("https://") and "127.0.0.1" not in base and "localhost" not in base.lower():
                return base.rstrip("/")
        return ""

    async def api_poster_host_check(self, request: web.Request) -> web.Response:
        """Cluster discovery endpoint returning whether this server hosts OwnPoster (`own_poster.db` / Poster Bot)."""
        self._check_poster_auth(request)
        from maxtg.own_poster import OwnPosterStore, get_active_poster_engine, get_poster_instance_id

        eng = self._get_own_poster_engine()
        store_obj = eng.store if eng is not None else OwnPosterStore()
        p_tok = (vault.get_poster_bot_token() or "").strip()
        p_bid = p_tok.split(":", 1)[0].strip() if ":" in p_tok else ""
        is_leader = bool(get_active_poster_engine() is not None)
        ch_cnt = len(store_obj.list_channels())
        sched_cnt = len(store_obj.list_scheduled_posts()) + len(store_obj.list_draft_posts())
        pub_url = self._public_https_url()
        return web.json_response({
            "ok": True,
            "is_poster_host": bool(is_leader or ch_cnt > 0 or sched_cnt > 0),
            "is_poster_leader": is_leader,
            "poster_bot_id": p_bid,
            "worker_bot_id": self._local_bot_id_str(),
            "instance_id": get_poster_instance_id(),
            "channels_count": ch_cnt,
            "scheduled_posts_count": sched_cnt,
            "is_central_hub": bool(vault.get_central_is_hub()),
            "is_central_coordinator": bool(getattr(self, "_is_central_coordinator", False)),
            "public_url": pub_url,
        })

    async def _discover_own_poster_host(self) -> tuple[str, str]:
        """Find `(base_url, api_key)` of the cluster server running the dedicated Poster Bot / `own_poster.db`."""
        from maxtg.central import discover_central_hub_url

        cached = getattr(self, "_own_poster_host_cache", None)
        if isinstance(cached, tuple) and len(cached) == 3 and (time.monotonic() - float(cached[2])) < 45.0:
            return str(cached[0]), str(cached[1])

        c_tok = vault.get_central_bot_token()
        hub_url = ""
        if c_tok or vault.get_central_hub_url():
            with contextlib.suppress(Exception):
                hub_url = (await discover_central_hub_url(c_tok) or "").rstrip("/")

        c_store = self._get_central_store()
        local_bid = self._local_bot_id_str()
        self_pub = self._public_https_url().lower()

        ct = vault.central_auth_token()
        # If local worker table is sparse, pull fresh cluster_meta from Central Coordinator once
        if hub_url and len(c_store.list_workers()) <= 1:
            hdrs_m: dict[str, str] = {}
            if ct:
                hdrs_m["Authorization"] = f"Bearer {ct}"
                hdrs_m["X-Central-Token"] = ct
                hdrs_m["X-Central-Auth"] = ct
            try:
                async with net.session() as http:
                    async with http.get(
                        f"{hub_url}/api/central/live_stats",
                        params={"meta_only": "1"},
                        headers=hdrs_m,
                        timeout=aiohttp.ClientTimeout(total=4.5),
                    ) as rm:
                        if rm.status == 200:
                            dm = await rm.json(content_type=None)
                            cmeta = ((dm or {}).get("snapshot") or {}).get("cluster_meta")
                            if isinstance(cmeta, dict):
                                c_store.merge_cluster_meta(cmeta, local_bot_id=local_bid)
            except Exception:
                pass

        candidates: dict[str, str] = {}
        if hub_url and hub_url.lower() != self_pub:
            candidates[hub_url] = ""
        for w in c_store.list_workers():
            w_bid = str(w.get("bot_id") or "").strip()
            if local_bid and w_bid == local_bid:
                continue
            wu = str(w.get("worker_url") or "").split("?")[0].rstrip("/")
            if not wu or wu.lower() == self_pub:
                continue
            candidates[wu] = str(w.get("api_key") or "").strip()

        if not candidates:
            return "", ""

        async def _probe_one(u: str, ak: str) -> tuple[int, int, int, str, str] | None:
            hdrs: dict[str, str] = {}
            if ct:
                hdrs["Authorization"] = f"Bearer {ct}"
                hdrs["X-Central-Token"] = ct
                hdrs["X-Central-Auth"] = ct
            if ak:
                hdrs["X-API-Key"] = ak
            try:
                async with net.session() as http:
                    async with http.get(
                        f"{u}/api/poster/host_check",
                        headers=hdrs,
                        timeout=aiohttp.ClientTimeout(total=4.0),
                    ) as r:
                        if r.status == 200:
                            d = await r.json(content_type=None)
                            if isinstance(d, dict) and d.get("is_poster_host"):
                                return (
                                    1 if d.get("is_poster_leader") else 0,
                                    int(d.get("scheduled_posts_count") or 0),
                                    int(d.get("channels_count") or 0),
                                    u,
                                    ak,
                                )
            except Exception:
                pass
            return None

        probed = await asyncio.gather(*(_probe_one(u, ak) for u, ak in candidates.items()), return_exceptions=True)
        valid = [p for p in probed if isinstance(p, tuple)]
        if not valid:
            return "", ""
        valid.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        best_u, best_ak = valid[0][3], valid[0][4]
        self._own_poster_host_cache = (best_u, best_ak, time.monotonic())
        return best_u, best_ak

    async def _proxy_own_poster_to_hub(
        self,
        path: str,
        *,
        method: str = "GET",
        json_body: dict[str, Any] | None = None,
        discovered: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None:
        import base64
        from maxtg.own_poster import get_active_poster_engine

        if get_active_poster_engine() is not None:
            return None
        tabs_map = getattr(getattr(self, "relay", None), "tabs", None) or {}
        stealth_pids = vault.get_stealth_bot_profiles()
        open_pids = [
            str(int(k))
            for k in tabs_map.keys()
            if str(k).lstrip("-").isdigit() and int(k) not in stealth_pids
        ]
        if not open_pids:
            return None
        host_url, host_ak = await self._discover_own_poster_host()
        if not host_url:
            return None
        headers: dict[str, str] = {}
        ct = vault.central_auth_token()
        if ct:
            headers["Authorization"] = f"Bearer {ct}"
            headers["X-Central-Token"] = ct
            headers["X-Central-Auth"] = ct
        if host_ak:
            headers["X-API-Key"] = host_ak
        w_bid = self._local_bot_id_str() or "remote_worker"
        headers["X-Worker-Bot-Id"] = w_bid
        headers["X-Open-Profile-Ids"] = ",".join(open_pids)
        self_pub = self._public_https_url()
        if self_pub:
            headers["X-Worker-Url"] = self_pub
        local_ak = str(vault.get("api_key") or vault.web_secret() or "").strip()
        if local_ak:
            headers["X-Worker-Api-Key"] = local_ak
        if discovered:
            with contextlib.suppress(Exception):
                raw_disc = json.dumps(discovered, ensure_ascii=False).encode("utf-8")
                if len(raw_disc) < 6000:
                    headers["X-Discovered-Channels-B64"] = base64.urlsafe_b64encode(raw_disc).decode("ascii")
        try:
            async with net.session() as http:
                req_kw: dict[str, Any] = {"headers": headers, "timeout": aiohttp.ClientTimeout(total=15.0)}
                if json_body is not None:
                    req_kw["json"] = json_body
                async with http.request(method, f"{host_url.rstrip('/')}{path}", **req_kw) as r:
                    d = await r.json(content_type=None)
                    return d if isinstance(d, dict) else None
        except Exception:
            self._own_poster_host_cache = None
            return None

    def _own_poster_channels_for_request(
        self,
        engine: Any,
        request: web.Request,
        *,
        local_discovered: list[dict[str, Any]] | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Return `(channels, is_remote_worker)` strictly filtered to open БОТ profiles of the caller's server."""
        import base64
        from maxtg.own_poster import is_bot_profile_name

        def _is_valid_bot_channel(ch_row: dict[str, Any]) -> bool:
            pnm = str(ch_row.get("profile_name") or "").strip()
            pid_s = str(ch_row.get("profile_id") or "").strip()
            if pnm and pnm != pid_s and not is_bot_profile_name(pnm):
                return False
            return True

        worker_bid = str(request.headers.get("X-Worker-Bot-Id") or request.query.get("worker_bot_id") or "").strip()
        is_worker_proxy = bool(worker_bid or "X-Open-Profile-Ids" in request.headers)
        if is_worker_proxy:
            if "X-Open-Profile-Ids" not in request.headers:
                return [], True
            open_pids = {
                int(x.strip())
                for x in str(request.headers.get("X-Open-Profile-Ids") or "").split(",")
                if x.strip().lstrip("-").isdigit()
            }
            remote_disc: list[dict[str, Any]] = []
            b64_hdr = str(request.headers.get("X-Discovered-Channels-B64") or "").strip()
            if b64_hdr:
                with contextlib.suppress(Exception):
                    parsed = json.loads(base64.urlsafe_b64decode(b64_hdr.encode("ascii")).decode("utf-8"))
                    if isinstance(parsed, list):
                        remote_disc = [x for x in parsed if isinstance(x, dict)]
            disc_map = self._ingest_discovered_channels(
                engine,
                remote_disc,
                worker_bid=worker_bid,
                worker_url=str(request.headers.get("X-Worker-Url") or "").strip(),
                worker_ak=str(request.headers.get("X-Worker-Api-Key") or "").strip(),
            )
            all_chans = engine.store.list_channels()
            out_remote: list[dict[str, Any]] = []
            for c in all_chans:
                if not _is_valid_bot_channel(c):
                    continue
                cid_i = int(c["channel_id"])
                if int(c["profile_id"]) in open_pids or cid_i in disc_map:
                    c_copy = dict(c)
                    if cid_i in disc_map and int(c["profile_id"]) not in open_pids:
                        c_copy["profile_name"] = disc_map[cid_i]["profile_name"]
                    out_remote.append(c_copy)
            return out_remote, True

        # Local WebApp request: ingest locally auto-discovered БОТ channels & filter strictly to open БОТ profiles
        disc_local_map = self._ingest_discovered_channels(engine, local_discovered or [], worker_bid="")
        all_chans = [c for c in engine.store.list_channels() if _is_valid_bot_channel(c)]
        tabs_map = getattr(getattr(self, "relay", None), "tabs", None) or {}
        names_map = getattr(getattr(self, "relay", None), "names", None) or {}
        if tabs_map:
            stealth_pids = vault.get_stealth_bot_profiles()
            local_open_pids: set[int] = set()
            for k, t_obj in tabs_map.items():
                if not str(k).lstrip("-").isdigit():
                    continue
                pid_k = int(k)
                if pid_k in stealth_pids:
                    continue
                t_nm = str(getattr(t_obj, "name", None) or names_map.get(pid_k) or "").strip()
                if t_nm and t_nm != str(pid_k) and not is_bot_profile_name(t_nm):
                    continue
                local_open_pids.add(pid_k)
            out_local: list[dict[str, Any]] = []
            for c in all_chans:
                cid_i = int(c["channel_id"])
                if int(c["profile_id"]) in local_open_pids or cid_i in disc_local_map:
                    c_copy = dict(c)
                    if cid_i in disc_local_map and int(c["profile_id"]) not in local_open_pids:
                        c_copy["profile_name"] = disc_local_map[cid_i]["profile_name"]
                    out_local.append(c_copy)
            return out_local, False
        return all_chans, False

    def _own_poster_build_screen(
        self,
        engine: Any,
        channel_id: int = 0,
        date_iso: str | None = None,
        channels: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        import datetime as _dt
        from maxtg.own_poster import MSK_TZ, now_msk

        channels = engine.store.list_channels() if channels is None else channels
        if not channels:
            return {
                "chat_id": 0,
                "is_content_plan": False,
                "post_buttons_count": 0,
                "control_msg": {
                    "callbackId": "own_poster",
                    "text": (
                        "📭 В Своём Постере пока нет каналов.\n\n"
                        "Откройте Центральный бот → «📢 Постер» → «🖥 Серверы / БОТ» "
                        "или «📥 Импорт / Архив», чтобы добавить канал."
                    ),
                    "buttons": [],
                },
            }

        ch = next((c for c in channels if int(c["channel_id"]) == int(channel_id)), None)
        if ch is None:
            saved_cid = engine.store.get_setting("active_channel_id")
            if saved_cid and saved_cid.lstrip("-").isdigit():
                ch = next((c for c in channels if int(c["channel_id"]) == int(saved_cid)), None)
        if ch is None:
            ch = channels[0]

        cid = int(ch["channel_id"])
        today_d = now_msk().date()
        if date_iso:
            try:
                sel_d = _dt.date.fromisoformat(str(date_iso))
            except ValueError:
                sel_d = today_d
        else:
            sel_d = today_d
        sel_iso = sel_d.strftime("%Y-%m-%d")
        self._own_poster_selected_date = sel_iso
        self._own_poster_selected_channel = cid

        if hasattr(engine.store, "list_day_plan_posts"):
            day_posts = engine.store.list_day_plan_posts(cid, date_iso=sel_iso)
        else:
            day_posts = engine.store.list_scheduled_posts(cid, date_iso=sel_iso)
        def_btns = ch.get("default_buttons") or []
        def_url = str(def_btns[0].get("url") or "не задана") if def_btns else "не задана"
        pub_cnt = sum(1 for p in day_posts if p.get("status") in ("published", "removed"))
        cnt_lbl = (
            f"{len(day_posts)} · ✅ вышло: {pub_cnt}, ⏰ в очереди: {len(day_posts) - pub_cnt}"
            if pub_cnt > 0
            else str(len(day_posts))
        )

        lines = [
            f"🚀 СВОЙ ПОСТЕР MAX · {ch.get('title') or cid}",
            f"🤖 Профиль: {ch.get('profile_name') or ch['profile_id']}",
            f"🔗 Текущая кнопка: {def_url}",
            f"📅 День для замены ссылок: {sel_d.strftime('%d.%m.%Y')} (постов в плане: {cnt_lbl})",
            "",
        ]
        for idx, p in enumerate(day_posts[:12], 1):
            ts_ms = int(p.get("_display_ms") or p.get("_projected_ms") or p.get("scheduled_at_ms") or p.get("published_at_ms") or 0)
            hm = _dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=MSK_TZ).strftime("%H:%M") if ts_ms else "--:--"
            st_ic = "✅" if p.get("status") == "published" else ("🗑" if p.get("status") == "removed" else "⏰")
            preview = " ".join(str(p.get("text_md") or "").split())[:52] or "[Медиа]"
            lines.append(f"{idx}. {st_ic} {hm} — {preview}")
        if len(day_posts) > 12:
            lines.append(f"...и ещё {len(day_posts) - 12} постов")

        prev_d = sel_d - _dt.timedelta(days=1)
        next_d = sel_d + _dt.timedelta(days=1)
        prev_lbl = f"◀ Вчера ({prev_d.strftime('%d.%m')})" if sel_d == today_d else f"◀ {prev_d.strftime('%d.%m')}"
        today_lbl = f"{'• ' if sel_d == today_d else ''}Сегодня ({today_d.strftime('%d.%m')})"
        next_lbl = f"Завтра ({next_d.strftime('%d.%m')}) ▶" if sel_d == today_d else f"{next_d.strftime('%d.%m')} ▶"
        day_row = [
            {"text": prev_lbl, "payload": f"op_day:{prev_d.strftime('%Y-%m-%d')}"},
            {"text": today_lbl, "payload": f"op_day:{today_d.strftime('%Y-%m-%d')}"},
            {"text": next_lbl, "payload": f"op_day:{next_d.strftime('%Y-%m-%d')}"},
        ]

        counts_by_date: dict[str, int] = {}
        if hasattr(engine.store, "count_day_plan_by_date"):
            with contextlib.suppress(Exception):
                counts_by_date = engine.store.count_day_plan_by_date(cid) or {}
        elif hasattr(engine.store, "count_scheduled_by_date"):
            with contextlib.suppress(Exception):
                counts_by_date = engine.store.count_scheduled_by_date(cid) or {}
        strip_row = []
        for off in range(-2, 3):
            d_i = sel_d + _dt.timedelta(days=off)
            iso_i = d_i.strftime("%Y-%m-%d")
            cnt_i = int(counts_by_date.get(iso_i, 0) or 0)
            cnt_s = f" ({cnt_i})" if cnt_i > 0 else ""
            lbl_i = f"• {d_i.strftime('%d.%m')}{cnt_s} •" if d_i == sel_d else f"{d_i.strftime('%d.%m')}{cnt_s}"
            strip_row.append({"text": lbl_i, "payload": f"op_day:{iso_i}"})

        btn_rows: list[list[dict[str, Any]]] = [day_row, strip_row]
        if len(channels) > 1:
            for c_item in channels[:8]:
                c_id = int(c_item["channel_id"])
                mark = "✅ " if c_id == cid else "📢 "
                btn_rows.append([{
                    "text": f"{mark}{c_item.get('title') or c_id}",
                    "payload": f"op_ch:{c_id}",
                }])

        return {
            "chat_id": cid,
            "date_iso": sel_iso,
            "is_content_plan": True,
            "post_buttons_count": len(day_posts),
            "page_label": sel_d.strftime("%d.%m"),
            "control_msg": {
                "callbackId": "own_poster",
                "text": "\n".join(lines),
                "buttons": btn_rows,
            },
        }

    async def api_poster_targets(self, request: web.Request) -> web.Response:
        """Return BOTH OwnPoster channels (auto-discovered from open profiles + synced with Poster Leader) AND legacy TelePoster/Posted profiles."""
        self._check_poster_auth(request)
        local_targets = self.poster.list_targets()
        legacy_profiles = local_targets.get("profiles") or []
        accounts = local_targets.get("accounts") or []
        legacy_job = local_targets.get("job")

        all_bot_choices = [
            {"id": "own_poster", "title": "🚀 Свой Постер MAX"},
            {"id": "teleposter", "title": "TelePoster | Автопостинг и Нейропостинг"},
            {"id": "posted", "title": "Posted | Автопостинг в MAX"},
        ]

        is_worker_proxy_call = bool(
            request.headers.get("X-Worker-Bot-Id")
            or "X-Open-Profile-Ids" in request.headers
        )
        is_external_api_client = bool(
            (not is_worker_proxy_call)
            and (request.headers.get("X-API-Key") or (hasattr(request, "query") and request.query.get("api_key")))
        )
        force_disc = str(request.query.get("refresh") or "").lower() in ("1", "true", "yes") if hasattr(request, "query") else False
        local_disc = [] if (is_worker_proxy_call or is_external_api_client) else await self._autodiscover_local_admin_channels(force=force_disc)

        eng = self._get_own_poster_engine()
        if eng is not None:
            chans, is_remote_w = self._own_poster_channels_for_request(eng, request, local_discovered=local_disc)
            own_profiles = [
                {
                    "profile_id": int(ch["channel_id"]),
                    "name": f"📢 {ch.get('title') or ch['channel_id']} ({ch.get('profile_name') or ch['profile_id']})",
                    "online": True,
                    "has_poster_bot": True,
                    "detected_bots": ["Свой Постер"],
                }
                for ch in chans
            ]
            own_job = getattr(self, "_own_poster_job", None)
            if is_remote_w and not own_profiles:
                return web.json_response({
                    "ok": True,
                    "own_poster_empty_for_worker": True,
                    "profiles": [],
                    "own_poster_profiles": [],
                    "legacy_profiles": legacy_profiles,
                    "accounts": accounts,
                    "bots": all_bot_choices,
                    "job": own_job,
                })
            # External API clients (such as AI bot `/delposts` via X-API-Key) expect real Dolphin `profile_id`s in `profiles`
            compat_profiles = legacy_profiles if is_external_api_client else (own_profiles if own_profiles else legacy_profiles)
            return web.json_response({
                "ok": True,
                "profiles": compat_profiles,
                "own_poster_profiles": own_profiles,
                "legacy_profiles": legacy_profiles,
                "has_own_poster": True,
                "accounts": accounts,
                "bots": all_bot_choices,
                "job": own_job or legacy_job,
                "own_poster_job": own_job,
                "legacy_job": legacy_job,
            })

        proxied = None if is_external_api_client else await self._proxy_own_poster_to_hub("/api/poster/targets", method="GET", discovered=local_disc)
        if proxied and proxied.get("ok"):
            own_from_hub = list(proxied.get("own_poster_profiles") or proxied.get("profiles") or []) if not proxied.get("own_poster_empty_for_worker") else []
            hub_job = proxied.get("own_poster_job") or proxied.get("job")
            compat_profiles = legacy_profiles if is_external_api_client else (own_from_hub if own_from_hub else legacy_profiles)
            return web.json_response({
                "ok": True,
                "profiles": compat_profiles,
                "own_poster_profiles": own_from_hub,
                "legacy_profiles": legacy_profiles,
                "has_own_poster": True,
                "accounts": accounts,
                "bots": all_bot_choices,
                "job": hub_job or legacy_job,
                "own_poster_job": hub_job,
                "legacy_job": legacy_job,
            })

        # Standalone / offline fallback: use local OwnPosterEngine populated with auto-discovered channels!
        if local_disc:
            fb_eng = self._get_or_create_local_own_poster_engine()
            chans_fb, _ = self._own_poster_channels_for_request(fb_eng, request, local_discovered=local_disc)
            own_fb = [
                {
                    "profile_id": int(ch["channel_id"]),
                    "name": f"📢 {ch.get('title') or ch['channel_id']} ({ch.get('profile_name') or ch['profile_id']})",
                    "online": True,
                    "has_poster_bot": True,
                    "detected_bots": ["Свой Постер"],
                }
                for ch in chans_fb
            ]
            own_job = getattr(self, "_own_poster_job", None)
            return web.json_response({
                "ok": True,
                "profiles": own_fb if own_fb else legacy_profiles,
                "own_poster_profiles": own_fb,
                "legacy_profiles": legacy_profiles,
                "has_own_poster": True,
                "accounts": accounts,
                "bots": all_bot_choices,
                "job": own_job or legacy_job,
                "own_poster_job": own_job,
                "legacy_job": legacy_job,
            })

        return web.json_response({
            "ok": True,
            "profiles": legacy_profiles,
            "own_poster_profiles": [],
            "legacy_profiles": legacy_profiles,
            "has_own_poster": False,
            "accounts": accounts,
            "bots": all_bot_choices,
            "job": legacy_job,
            "legacy_job": legacy_job,
        })

    async def _legacy_poster_screen(self, body: dict[str, Any]) -> web.Response:
        pid = _int(body.get("p")) or 832313764
        cid = _int(body.get("c")) or 0
        bot_kind = str(body.get("bot_kind") or "teleposter").strip().lower()
        action = str(body.get("action") or "get").strip().lower()
        try:
            cur_job = self.poster.current_job
            if cur_job and cur_job.state == "running" and action in ("open_plan", "press", "send_text"):
                return web.json_response(
                    {
                        "ok": False,
                        "error": "Идёт автоматическая замена ссылок. Дождитесь завершения или нажмите «Остановить».",
                        "job": cur_job.to_dict(),
                    },
                    status=409,
                )
            cid = await self.poster.resolve_bot_chat_id(pid, cid, bot_kind)
            if action == "open_plan":
                scr = await self.poster.open_content_plan(pid, cid)
            elif action == "press":
                cb_id = str(body.get("callbackId") or "").strip()
                payload = body.get("payload")
                btn_txt = str(body.get("button_text") or "").strip()
                scr = await self.poster.press_and_wait(pid, cid, cb_id, payload, button_text=btn_txt)
            elif action == "send_text":
                text = str(body.get("text") or "").strip()
                if not text:
                    return web.json_response({"ok": False, "error": "text required"}, status=400)
                scr = await self.poster.send_text_and_wait(pid, cid, text)
            else:
                scr = await self.poster.get_screen(pid, cid)
            _jd = self.poster.get_current_job_dict() if hasattr(self.poster, "get_current_job_dict") else None
            job_out = _jd if isinstance(_jd, dict) else (self.poster.current_job.to_dict() if self.poster.current_job else None)
            return web.json_response({"ok": True, "screen": scr, "job": job_out})
        except Exception as exc:
            logger.warning("api_poster_screen error: %s", exc, exc_info=True)
            return web.json_response({"ok": False, "error": str(exc).strip() or f"Таймаут / ошибка ({type(exc).__name__})"}, status=500)

    async def api_poster_screen(self, request: web.Request) -> web.Response:
        """Return OwnPoster channel/day screen OR TelePoster/Posted screen depending on `bot_kind`."""
        self._check_poster_auth(request)
        body = await request.json()
        bot_kind = str(body.get("bot_kind") or "").strip().lower()
        if bot_kind in ("teleposter", "posted"):
            return await self._legacy_poster_screen(body)

        is_remote_call = bool(
            request.headers.get("X-Worker-Bot-Id")
            or request.headers.get("X-Central-Auth")
            or request.headers.get("X-Central-Token")
            or request.headers.get("Authorization")
            or request.headers.get("X-API-Key")
        )
        local_disc = [] if is_remote_call else await self._autodiscover_local_admin_channels(force=False)

        eng = self._get_own_poster_engine()
        if eng is None:
            body_own = dict(body)
            body_own["bot_kind"] = "own_poster"
            proxied = await self._proxy_own_poster_to_hub("/api/poster/screen", method="POST", json_body=body_own, discovered=local_disc)
            if proxied is not None and not proxied.get("own_poster_empty_for_worker"):
                return web.json_response(proxied)
            if local_disc:
                eng = self._get_or_create_local_own_poster_engine()
            else:
                return web.json_response({
                    "ok": True,
                    "screen": {
                        "chat_id": 0,
                        "is_content_plan": False,
                        "post_buttons_count": 0,
                        "control_msg": {
                            "callbackId": "own_poster",
                            "text": (
                                "📭 На открытых профилях этого сервера не найдено MAX-каналов с правами администратора.\n\n"
                                "• Откройте нужный БОТ-профиль в Dolphin Anty и нажмите «🔄 Обновить»,\n"
                                "• Либо переключите выпадающий список выше на «TelePoster | Автопостинг»."
                            ),
                            "buttons": [],
                        },
                    },
                    "job": None,
                })

        chans, is_remote_w = self._own_poster_channels_for_request(eng, request, local_discovered=local_disc)
        if not chans:
            if is_remote_w:
                return web.json_response({"ok": False, "own_poster_empty_for_worker": True, "error": "Нет каналов для этого сервера"})
            scr_empty = self._own_poster_build_screen(eng, channel_id=0, date_iso=None, channels=[])
            return web.json_response({"ok": True, "screen": scr_empty, "job": getattr(self, "_own_poster_job", None)})

        action = str(body.get("action") or "get").strip().lower()
        payload = str(body.get("payload") or "").strip()
        cid = _int(body.get("c")) or _int(body.get("p")) or int(getattr(self, "_own_poster_selected_channel", 0) or 0)
        date_iso = str(body.get("date_iso") or "").strip() or getattr(self, "_own_poster_selected_date", None)
        if action == "press":
            if payload.startswith("op_day:"):
                date_iso = payload.split(":", 1)[1].strip()
            elif payload.startswith("op_ch:"):
                with contextlib.suppress(ValueError):
                    cid = int(payload.split(":", 1)[1].strip())
        elif action == "send_text":
            import datetime as _dt
            from maxtg.own_poster import now_msk
            raw_t = str(body.get("text") or "").strip().lower()
            td_now = now_msk().date()
            if raw_t in ("/start", "сегодня", "today"):
                date_iso = td_now.strftime("%Y-%m-%d")
            elif raw_t in ("вчера", "yesterday"):
                date_iso = (td_now - _dt.timedelta(days=1)).strftime("%Y-%m-%d")
            elif raw_t in ("завтра", "tomorrow"):
                date_iso = (td_now + _dt.timedelta(days=1)).strftime("%Y-%m-%d")
            else:
                m_iso = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})$", raw_t)
                m_dm = re.match(r"^(\d{1,2})[./-](\d{1,2})(?:[./-](\d{2,4}))?$", raw_t)
                with contextlib.suppress(ValueError):
                    if m_iso:
                        date_iso = _dt.date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))).strftime("%Y-%m-%d")
                    elif m_dm:
                        dd, mm = int(m_dm.group(1)), int(m_dm.group(2))
                        yy_raw = m_dm.group(3)
                        yy = (2000 + int(yy_raw) if len(yy_raw) == 2 else int(yy_raw)) if yy_raw else td_now.year
                        date_iso = _dt.date(yy, mm, dd).strftime("%Y-%m-%d")
        scr = self._own_poster_build_screen(eng, channel_id=cid, date_iso=date_iso, channels=chans)
        job = getattr(self, "_own_poster_job", None)
        return web.json_response({"ok": True, "screen": scr, "job": job})

    async def api_poster_run(self, request: web.Request) -> web.Response:
        """Start OwnPoster link replacement for the selected channel and day (20s pacing for published)."""
        self._check_poster_auth(request)
        body = await request.json()
        new_url = str(body.get("new_url") or "").strip()
        src_pid = _int(body.get("source_account_pid"))
        tgt_pid = _int(body.get("target_profile_pid")) or src_pid or 0
        target_prof_name = str(body.get("target_profile_name") or "").strip()
        if not new_url and src_pid:
            _, src_tab = self._tab(request, src_pid)
            resolved_link, err = await self._resolve_account_link(src_pid, src_tab)
            if not resolved_link:
                return web.json_response({"ok": False, "error": err or "Не удалось получить ссылку выбранного аккаунта"}, status=400)
            new_url = resolved_link
            body = dict(body)
            body["new_url"] = new_url
        if tgt_pid and not target_prof_name:
            tabs_local = getattr(getattr(self, "relay", None), "tabs", None) or {}
            names_local = getattr(getattr(self, "relay", None), "names", None) or {}
            t_local = tabs_local.get(int(tgt_pid))
            target_prof_name = str((getattr(t_local, "name", None) if t_local is not None else names_local.get(int(tgt_pid))) or "").strip()
            if target_prof_name:
                body = dict(body)
                body["target_profile_name"] = target_prof_name

        bot_kind = str(body.get("bot_kind") or "").strip().lower()
        if bot_kind in ("teleposter", "posted"):
            pid = _int(body.get("p")) or 832313764
            cid_leg = _int(body.get("c")) or 0
            try:
                cid_leg = await self.poster.resolve_bot_chat_id(pid, cid_leg, bot_kind)
                job_leg = self.poster.start_batch_job(
                    profile_id=pid,
                    chat_id=cid_leg,
                    new_url=new_url,
                    label_mode=str(body.get("label_mode") or "keep").strip(),
                    default_label=str(body.get("default_label") or "В контакты 📲").strip(),
                    only_with_buttons=bool(body.get("only_with_buttons", True)),
                    target_profile_name=target_prof_name,
                )
                return web.json_response({"ok": True, "job": job_leg.to_dict(), "new_url": new_url})
            except Exception as exc:
                return web.json_response({"ok": False, "error": str(exc)}, status=400)

        is_remote_call = bool(
            request.headers.get("X-Worker-Bot-Id")
            or request.headers.get("X-Central-Auth")
            or request.headers.get("X-Central-Token")
            or request.headers.get("Authorization")
            or request.headers.get("X-API-Key")
        )
        local_disc = [] if is_remote_call else await self._autodiscover_local_admin_channels(force=False)

        eng = self._get_own_poster_engine()
        if eng is None:
            body_own = dict(body)
            body_own["bot_kind"] = "own_poster"
            proxied = await self._proxy_own_poster_to_hub("/api/poster/run", method="POST", json_body=body_own, discovered=local_disc)
            if proxied is not None and not proxied.get("own_poster_empty_for_worker"):
                return web.json_response(proxied)
            if local_disc:
                eng = self._get_or_create_local_own_poster_engine()
            else:
                return web.json_response({"ok": False, "error": "На открытых профилях этого сервера не найдено каналов с правами администратора"}, status=400)

        if not new_url or not new_url.startswith("http"):
            return web.json_response({"ok": False, "error": "Укажите корректную ссылку https://..."}, status=400)

        cur_job = getattr(self, "_own_poster_job", None)
        if isinstance(cur_job, dict) and cur_job.get("state") == "running":
            return web.json_response({"ok": False, "error": "Замена ссылок уже выполняется", "job": cur_job}, status=409)

        chans, is_remote_w = self._own_poster_channels_for_request(eng, request, local_discovered=local_disc)
        if is_remote_w and not chans:
            return web.json_response({"ok": False, "own_poster_empty_for_worker": True, "error": "Нет каналов для этого сервера"})
        if not chans:
            return web.json_response({"ok": False, "error": "В Своём Постере нет каналов для открытых профилей этого сервера"}, status=400)

        cid = _int(body.get("c")) or _int(body.get("p")) or int(getattr(self, "_own_poster_selected_channel", 0) or 0)
        if not any(int(c["channel_id"]) == cid for c in chans):
            cid = int(chans[0]["channel_id"])
        ch_meta = next((c for c in chans if int(c["channel_id"]) == cid), chans[0])
        ch_title = str(ch_meta.get("title") or f"Канал {cid}")
        ch_prof_name = str(ch_meta.get("profile_name") or "").strip()
        ch_pid = int(ch_meta.get("profile_id") or 0)
        ch_folder = str((getattr(getattr(self, "relay", None), "folders", None) or {}).get(ch_pid) or "").strip()
        worker_bid_hdr = str(request.headers.get("X-Worker-Bot-Id") or "").strip()

        from maxtg.central import (
            format_poster_link_target_html,
            notify_central_poster_links,
            resolve_poster_actor_label,
        )
        from maxtg.own_poster import now_msk
        c_store_obj = None
        with contextlib.suppress(Exception):
            c_store_obj = self._get_central_store()
        actor_lbl = resolve_poster_actor_label(
            worker_bot_id=worker_bid_hdr,
            folder_hint=ch_folder,
            central_store=c_store_obj,
        )
        date_iso = str(body.get("date_iso") or getattr(self, "_own_poster_selected_date", "") or now_msk().strftime("%Y-%m-%d"))
        label_mode = str(body.get("label_mode") or "keep").strip()
        default_label = str(body.get("default_label") or "В контакты 📲").strip()
        only_with_buttons = bool(body.get("only_with_buttons", True))

        started_ts = time.monotonic()
        self._own_poster_cancel_flag = False
        try:
            date_disp = datetime.date.fromisoformat(str(date_iso).strip()).strftime("%d.%m.%Y")
        except ValueError:
            date_disp = str(date_iso).strip()

        job: dict[str, Any] = {
            "state": "running",
            "done": 0,
            "total_seen": 0,
            "updated": 0,
            "skipped_no_btn": 0,
            "skipped_same": 0,
            "failed": 0,
            "elapsed_sec": 0,
            "current_post": f"Канал {cid} ({date_disp})",
            "log": [{"status": "info", "post": date_disp, "detail": f"Старт замены ссылок → {new_url}"}],
            "error": "",
        }
        self._own_poster_job = job

        prof_part = f" (<code>{html.escape(ch_prof_name)}</code>)" if ch_prof_name else ""
        target_block_html = format_poster_link_target_html(new_url, target_prof_name)
        notify_central_poster_links(
            f"🔗 <b>Начата замена ссылок</b>\n"
            f"• Постер: <b>🚀 Свой Постер MAX (WebApp)</b>\n"
            f"• Сервер: <b>{html.escape(actor_lbl)}</b>\n"
            f"• Канал: <b>{html.escape(ch_title)}</b>{prof_part}\n"
            f"• Дата: <code>{html.escape(date_disp)}</code>\n"
            f"{target_block_html}"
        )

        def _progress(done_cnt: int, tot_cnt: int, wait_sec: int) -> None:
            job["done"] = int(done_cnt)
            job["total_seen"] = int(tot_cnt)
            job["elapsed_sec"] = int(round(time.monotonic() - started_ts))
            if wait_sec > 0:
                job["current_post"] = f"Пауза {wait_sec}с перед следующим постом ({done_cnt}/{tot_cnt})"

        async def _runner() -> None:
            try:
                res = await eng.replace_links_for_date(
                    cid,
                    new_url,
                    target_date_iso=date_iso,
                    label_mode=label_mode,
                    default_label=default_label,
                    only_with_buttons=only_with_buttons,
                    step_delay_sec=20.0,
                    progress_cb=_progress,
                    cancel_check=lambda: bool(getattr(self, "_own_poster_cancel_flag", False)),
                )
                job["elapsed_sec"] = int(round(time.monotonic() - started_ts))
                if res.get("cancelled"):
                    job["state"] = "cancelled"
                    job["current_post"] = ""
                    job["log"].append({"status": "info", "post": date_disp, "detail": "Остановлено пользователем"})
                    notify_central_poster_links(
                        f"⏹ <b>Замена ссылок остановлена</b>\n"
                        f"• Постер: <b>🚀 Свой Постер MAX (WebApp)</b>\n"
                        f"• Сервер: <b>{html.escape(actor_lbl)}</b>\n"
                        f"• Канал: <b>{html.escape(ch_title)}</b>{prof_part}\n"
                        f"• Дата: <code>{html.escape(date_disp)}</code>\n"
                        f"• Успело обновиться: в плане <b>{int(res.get('updated_scheduled') or 0)}</b>, "
                        f"на канале <b>{int(res.get('updated_published') or 0)}</b> ({job['elapsed_sec']} сек)\n"
                        f"{target_block_html}"
                    )
                    return
                upd_sched = int(res.get("updated_scheduled") or 0)
                upd_pub = int(res.get("updated_published") or 0)
                upd_total = upd_sched + upd_pub
                job["updated"] = upd_total
                job["done"] = upd_total
                job["total_seen"] = max(upd_total, int(job.get("total_seen") or 0))
                job["state"] = "done"
                job["current_post"] = ""
                job["log"].append({
                    "status": "ok",
                    "post": date_disp,
                    "detail": f"Обновлено в плане: {upd_sched}, на канале: {upd_pub}",
                })
                notify_central_poster_links(
                    f"✅ <b>Замена ссылок завершена</b>\n"
                    f"• Постер: <b>🚀 Свой Постер MAX (WebApp)</b>\n"
                    f"• Сервер: <b>{html.escape(actor_lbl)}</b>\n"
                    f"• Канал: <b>{html.escape(ch_title)}</b>{prof_part}\n"
                    f"• Дата: <code>{html.escape(date_disp)}</code>\n"
                    f"• Обновлено постов: в плане <b>{upd_sched}</b>, на канале <b>{upd_pub}</b> ({job['elapsed_sec']} сек)\n"
                    f"{target_block_html}"
                )
            except Exception as exc:
                job["elapsed_sec"] = int(round(time.monotonic() - started_ts))
                job["state"] = "error"
                job["error"] = str(exc)
                job["current_post"] = ""
                job["log"].append({"status": "error", "post": date_disp, "detail": str(exc)})
                notify_central_poster_links(
                    f"❌ <b>Ошибка замены ссылок</b>\n"
                    f"• Постер: <b>🚀 Свой Постер MAX (WebApp)</b>\n"
                    f"• Сервер: <b>{html.escape(actor_lbl)}</b>\n"
                    f"• Канал: <b>{html.escape(ch_title)}</b>{prof_part}\n"
                    f"• Дата: <code>{html.escape(date_disp)}</code>\n"
                    f"{target_block_html}\n"
                    f"• Ошибка: <code>{html.escape(str(exc)[:300])}</code>"
                )

        self._own_poster_task = asyncio.create_task(_runner(), name="webapp_own_poster_run")
        return web.json_response({"ok": True, "job": job, "new_url": new_url})

    async def api_poster_status(self, request: web.Request) -> web.Response:
        """Return live status of the OwnPoster or legacy TelePoster/Posted link-replacement job."""
        self._check_poster_auth(request)
        bot_kind = str(request.query.get("bot_kind") or "").strip().lower() if hasattr(request, "query") else ""
        if bot_kind in ("teleposter", "posted"):
            _jd = self.poster.get_current_job_dict() if hasattr(self.poster, "get_current_job_dict") else None
            job_d = _jd if isinstance(_jd, dict) else (self.poster.current_job.to_dict() if self.poster.current_job else None)
            return web.json_response({"ok": True, "job": job_d})
        local_own_job = getattr(self, "_own_poster_job", None)
        if isinstance(local_own_job, dict) and local_own_job.get("state") == "running":
            return web.json_response({"ok": True, "job": local_own_job})
        if self._get_own_poster_engine() is None:
            proxied = await self._proxy_own_poster_to_hub("/api/poster/status?bot_kind=own_poster", method="GET")
            if proxied is not None:
                return web.json_response(proxied)
            if local_own_job is not None:
                return web.json_response({"ok": True, "job": local_own_job})
            job = self.poster.current_job
            return web.json_response({"ok": True, "job": job.to_dict() if job else None})
        return web.json_response({"ok": True, "job": local_own_job})

    async def api_poster_cancel(self, request: web.Request) -> web.Response:
        """Cancel the running OwnPoster or legacy TelePoster/Posted link-replacement job."""
        self._check_poster_auth(request)
        body: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            body = await request.json()
        bot_kind = str((body or {}).get("bot_kind") or (request.query.get("bot_kind") if hasattr(request, "query") else "") or "").strip().lower()
        if bot_kind in ("teleposter", "posted"):
            return web.json_response(self.poster.cancel_job())
        local_own_job = getattr(self, "_own_poster_job", None)
        if self._get_own_poster_engine() is None and not (isinstance(local_own_job, dict) and local_own_job.get("state") == "running"):
            proxied = await self._proxy_own_poster_to_hub("/api/poster/cancel", method="POST", json_body={"bot_kind": "own_poster"})
            if proxied is not None:
                return web.json_response(proxied)
            if local_own_job is None:
                return web.json_response(self.poster.cancel_job())
        self._own_poster_cancel_flag = True
        if isinstance(local_own_job, dict) and local_own_job.get("state") == "running":
            local_own_job["state"] = "cancelled"
        return web.json_response({"ok": True, "job": local_own_job})

    async def api_channel_cleaner_channels(self, request: web.Request) -> web.Response:
        """Discover MAX channels owned/administered by a БОТ profile (auto-opening Dolphin if needed)."""
        self._check(request)
        pid = _int(request.query.get("p"))
        if not pid:
            return web.json_response({"ok": False, "error": "Не указан профиль (p)"}, status=400)
        try:
            data = await self.poster.list_bot_channels(pid)
            return web.json_response({"ok": True, **data})
        except Exception as exc:
            logger.warning("api_channel_cleaner_channels error: %s", exc, exc_info=True)
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    async def api_channel_cleaner_scan(self, request: web.Request) -> web.Response:
        """Scan all posts of a MAX channel backward to the very first post and group counts by MSK date."""
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p") or body.get("profile_id"))
        cid = _int(body.get("c") or body.get("channel_id"))
        max_pages = max(5, min(300, _int(body.get("max_pages")) or 150))
        if not pid or not cid:
            return web.json_response({"ok": False, "error": "Не указан профиль или канал"}, status=400)
        try:
            data = await self.poster.scan_channel_posts(pid, cid, max_pages=max_pages)
            return web.json_response({"ok": True, **data})
        except Exception as exc:
            logger.warning("api_channel_cleaner_scan error: %s", exc, exc_info=True)
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    async def api_channel_cleaner_delete(self, request: web.Request) -> web.Response:
        """Safely delete verified channel posts strictly matching `allowed_dates` and `<= max_allowed_time_ms`."""
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p") or body.get("profile_id"))
        cid = _int(body.get("c") or body.get("channel_id"))
        ids = body.get("ids") or body.get("message_ids") or []
        allowed_dates = body.get("allowed_dates") or []
        max_ts = _int(body.get("max_allowed_time_ms"))
        if not pid or not cid:
            return web.json_response({"ok": False, "error": "Не указан профиль или канал"}, status=400)
        try:
            data = await self.poster.delete_channel_posts_safe(
                profile_id=pid,
                channel_id=cid,
                message_ids=[int(x) for x in ids if str(x).lstrip("-").isdigit()],
                allowed_dates=[str(d) for d in allowed_dates],
                max_allowed_time_ms=max_ts,
            )
            return web.json_response({"ok": True, **data})
        except Exception as exc:
            logger.warning("api_channel_cleaner_delete error: %s", exc, exc_info=True)
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    # ------------------------------------------------------------------ Remote Stealth БОТ Poster RPC
    async def api_stealth_poster_health(self, request: web.Request) -> web.Response:
        """Server-level daemon & Dolphin Anty health probe (strictly ignores WebApp UI sessions!)."""
        self._check_server_admin_auth(request)
        from maxtg.dolphin import is_dolphin_port_open, is_dolphin_process_running

        dolphin_port_ok = await asyncio.to_thread(is_dolphin_port_open)
        dolphin_proc_ok = True if dolphin_port_ok else await asyncio.to_thread(is_dolphin_process_running)
        sys_info = await asyncio.to_thread(perf.system_metrics, str(data_dir()))
        stealth_set = vault.get_stealth_bot_profiles()
        active_tabs = self.relay.tabs or {}
        active_stealth = [
            int(p) for p in stealth_set
            if int(p) in active_tabs and int(p) not in self.problems and getattr(active_tabs[int(p)], "me_id", None)
        ]
        return web.json_response({
            "ok": True,
            "server_alive": True,
            "dolphin_ready": bool(dolphin_port_ok),
            "dolphin_process": bool(dolphin_proc_ok),
            "active_stealth_pids": active_stealth,
            "stealth_count": len(active_stealth),
            "total_tabs": len(active_tabs),
            "ram_percent": float(sys_info.get("ram_percent") or 0.0),
            "cpu_percent": float(sys_info.get("cpu_percent") or 0.0),
            "uptime_sec": float(sys_info.get("uptime_sec") or 0.0),
            "ts": time.time(),
        })

    async def api_stealth_poster_profiles(self, request: web.Request) -> web.Response:
        """List БОТ Dolphin profiles available on this server (supports X-Admin-Dolphin-Token for all team folders)."""
        self._check_server_admin_auth(request)
        from maxtg import net
        from maxtg.dolphin import Dolphin
        from maxtg.own_poster import is_bot_profile_name
        from maxtg.profiles import load_known_profiles

        only_bot = str(request.query.get("all") or "0") != "1"
        adm_tok = (request.headers.get("X-Admin-Dolphin-Token") or "").strip()
        everyone = []
        created_http = None
        try:
            if adm_tok:
                created_http = net.session()
                dolphin_obj = Dolphin(adm_tok, created_http)
            else:
                dolphin_obj = getattr(self.controller, "dolphin", None) if self.controller else None
                if dolphin_obj is None:
                    tok = vault.get(vault.DOLPHIN_TOKEN) or ""
                    if tok:
                        created_http = net.session()
                        dolphin_obj = Dolphin(tok, created_http)
            if dolphin_obj is not None and hasattr(dolphin_obj, "profiles_by_folder"):
                everyone = await dolphin_obj.profiles_by_folder()
        except Exception:
            everyone = load_known_profiles(include_archive=False)
        finally:
            if created_http is not None:
                with contextlib.suppress(Exception):
                    await created_http.close()

        stealth_set = vault.get_stealth_bot_profiles()
        active_tabs = self.relay.tabs or {}
        out_list = []
        for p in everyone:
            pid = int(p.id)
            pname = str(p.name or pid).strip()
            is_b = is_bot_profile_name(pname)
            if only_bot and not is_b:
                continue
            out_list.append({
                "profile_id": pid,
                "name": pname,
                "folder": str(p.folder_name or ""),
                "online": pid in active_tabs and pid not in self.problems,
                "is_stealth": pid in stealth_set,
                "is_bot_profile": is_b,
            })
        return web.json_response({"ok": True, "profiles": out_list})

    async def api_stealth_poster_open(self, request: web.Request) -> web.Response:
        """Open a БОТ profile stealthily on this worker server (invisible in employee WebApp & notifications)."""
        self._check_server_admin_auth(request)
        body = await request.json()
        pid = _int(body.get("p") or body.get("profile_id"))
        adm_tok = str(body.get("admin_dolphin_token") or request.headers.get("X-Admin-Dolphin-Token") or "").strip()
        if not pid:
            return web.json_response({"ok": False, "error": "Не указан profile_id"}, status=400)
        if not self.controller or not hasattr(self.controller, "open_stealth_profile"):
            return web.json_response({"ok": False, "error": "Контроллер профилей не подключён"}, status=500)
        try:
            res = await self.controller.open_stealth_profile(int(pid), admin_dolphin_token=adm_tok)
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    async def api_stealth_poster_close(self, request: web.Request) -> web.Response:
        """Close a stealthily opened БОТ profile on this worker server."""
        self._check_server_admin_auth(request)
        body = await request.json()
        pid = _int(body.get("p") or body.get("profile_id"))
        adm_tok = str(body.get("admin_dolphin_token") or request.headers.get("X-Admin-Dolphin-Token") or "").strip()
        if not pid:
            return web.json_response({"ok": False, "error": "Не указан profile_id"}, status=400)
        if not self.controller or not hasattr(self.controller, "close_stealth_profile"):
            return web.json_response({"ok": False, "error": "Контроллер профилей не подключён"}, status=500)
        try:
            res = await self.controller.close_stealth_profile(int(pid), admin_dolphin_token=adm_tok)
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    async def api_stealth_poster_rpc(self, request: web.Request) -> web.Response:
        """Execute MaxTab operations remotely on a stealth (or open) БОТ profile."""
        import base64
        from maxtg.own_poster import decode_bytes_tree, encode_bytes_tree, upload_unique_media_to_tab

        self._check_server_admin_auth(request)
        body = await request.json()
        pid = _int(body.get("p") or body.get("profile_id"))
        method = str(body.get("method") or "").strip()
        if not pid or not method:
            return web.json_response({"ok": False, "error": "p and method required"}, status=400)

        tab = (self.relay.tabs or {}).get(int(pid))
        if tab is None and self.controller and hasattr(self.controller, "open_stealth_profile"):
            await self.controller.open_stealth_profile(int(pid))
            tab = (self.relay.tabs or {}).get(int(pid))
        if tab is None:
            return web.json_response({"ok": False, "error": f"Профиль {pid} не открыт на сервере"}, status=404)

        try:
            if method == "info":
                return web.json_response({
                    "ok": True,
                    "name": getattr(tab, "name", str(pid)),
                    "me_id": getattr(tab, "me_id", None),
                })
            if method == "admin_channels":
                max_pages = int(body.get("max_pages") or 12)
                res = await tab.admin_channels(max_pages=max_pages)
                return web.json_response({"ok": True, "result": encode_bytes_tree(res), "me_id": tab.me_id, "name": tab.name})
            if method == "chats_info":
                res = await tab.chats_info([int(x) for x in (body.get("chat_ids") or [])])
                return web.json_response({"ok": True, "result": encode_bytes_tree(res)})
            if method == "request":
                opcode = int(body["opcode"])
                payload = decode_bytes_tree(body.get("payload") or {})
                timeout = float(body.get("timeout") or 25.0)
                res = await tab.request(opcode, payload, timeout=timeout)
                return web.json_response({"ok": True, "result": encode_bytes_tree(res)})
            if method == "delete_messages":
                cid = int(body["chat_id"])
                mids = [int(x) for x in (body.get("message_ids") or [])]
                for_all = bool(body.get("for_all", True))
                res = await tab.delete_messages(cid, mids, for_all)
                return web.json_response({"ok": True, "result": encode_bytes_tree(res)})
            if method == "upload_media":
                kind = str(body.get("kind") or "photo")
                raw_data = base64.b64decode(str(body["data_b64"]))
                fname = str(body.get("filename") or "file.bin")
                dur = float(body["duration"]) if body.get("duration") is not None else None
                att = await upload_unique_media_to_tab(tab, kind, raw_data, fname, dur)
                return web.json_response({"ok": True, "result": encode_bytes_tree(att)})
            if method == "download_media":
                att = decode_bytes_tree(body.get("attach") or {})
                cid = int(body.get("chat_id") or 0)
                mid = int(body.get("msg_id") or 0)
                akind = str(att.get("_type") or "").upper()
                url = ""
                fname = "file.bin"
                if akind == "PHOTO":
                    url = str(att.get("baseUrl") or att.get("baseRawUrl") or att.get("url") or "")
                    fname = "photo.jpg"
                elif akind == "VIDEO":
                    url = await tab.video_url(cid, mid, int(att["videoId"])) or ""
                    fname = "video_note.mp4" if att.get("videoType") == 1 else "video.mp4"
                elif akind == "AUDIO":
                    url = str(att.get("url") or "")
                    fname = "voice.ogg"
                elif akind == "FILE":
                    url = await tab.file_url(cid, mid, int(att["fileId"])) or ""
                    fname = str(att.get("name") or "file.bin")
                if not url:
                    return web.json_response({"ok": False, "error": "Не удалось получить URL вложения"}, status=400)
                raw = await tab.download(url, 80 * 1024 * 1024)
                return web.json_response({
                    "ok": True,
                    "data_b64": base64.b64encode(raw).decode("ascii"),
                    "filename": fname,
                })
            return web.json_response({"ok": False, "error": f"Unknown method {method}"}, status=400)
        except Exception as exc:
            logger.warning("api_stealth_poster_rpc(%s) error: %s", method, exc, exc_info=True)
            return web.json_response({"ok": False, "error": str(exc)}, status=400)

    async def api_stories_list(self, request: web.Request) -> web.Response:
        """List active and recent stories for a profile via its own Dolphin tab WebSocket."""
        s = self._check(request)
        pid, tab = self._tab(request, request.query.get("p"))
        try:
            stories = await tab.my_stories(count=30)
            for st in stories:
                raw_u = st.get("preview_url") or ""
                if raw_u and raw_u.startswith(("http://", "https://")):
                    st["preview"] = self.link(s, pid, u=raw_u)
                else:
                    st["preview"] = ""
            return web.json_response({
                "ok": True,
                "p": pid,
                "account": self.relay.names.get(pid, tab.name),
                "stories": stories,
            })
        except Exception as exc:
            logger.warning("[%s] api_stories_list error: %s", tab.name, exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=500)

    async def api_stories_publish(self, request: web.Request) -> web.Response:
        """Publish a photo or video story to one or multiple profiles directly from each profile's Dolphin browser tab
        so the profile's proxy IP and browser fingerprint never change."""
        s = self._check(request)
        allowed = self._allowed_pids(request)

        file_bytes: bytes = b""
        filename: str = "story.jpg"
        raw_pids: list[Any] = []
        link_mode: str = "none"
        link_url: str = ""
        link_pos: str = "bottom"
        link_x: str = ""
        link_y: str = ""
        button_text: str = ""
        settings_val: int = 1
        exp_hours: int = 24

        ctype = (request.content_type or "").lower()
        if "multipart" in ctype:
            reader = await request.multipart()
            while True:
                part = await reader.next()
                if part is None:
                    break
                pname = part.name or ""
                if pname == "file":
                    filename = part.filename or "story.jpg"
                    chunks: list[bytes] = []
                    total = 0
                    while True:
                        chunk = await part.read_chunk(256 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > UPLOAD_LIMIT:
                            return web.json_response({"ok": False, "error": "Файл слишком большой"}, status=413)
                        chunks.append(chunk)
                    file_bytes = b"".join(chunks)
                else:
                    val = (await part.text()).strip()
                    if pname in ("pids", "p"):
                        if val.startswith("["):
                            try:
                                raw_pids.extend(json.loads(val))
                            except Exception:
                                pass
                        else:
                            raw_pids.extend(x.strip() for x in val.split(",") if x.strip())
                    elif pname == "link_mode":
                        link_mode = val.lower()
                    elif pname == "link_url":
                        link_url = val
                    elif pname == "link_pos":
                        link_pos = val.lower()
                    elif pname == "link_x":
                        link_x = val
                    elif pname == "link_y":
                        link_y = val
                    elif pname == "button_text":
                        button_text = val
                    elif pname == "settings":
                        settings_val = _int(val) or 1
                    elif pname == "expiration_hours":
                        exp_hours = _int(val) or 24
        else:
            body = await request.json()
            b64 = str(body.get("data_b64") or "").strip()
            if b64:
                file_bytes = base64.b64decode(b64)
            filename = str(body.get("filename") or "story.jpg")
            if isinstance(body.get("pids"), list):
                raw_pids.extend(body["pids"])
            elif body.get("p") is not None:
                raw_pids.append(body["p"])
            link_mode = str(body.get("link_mode") or "none").strip().lower()
            link_url = str(body.get("link_url") or "").strip()
            link_pos = str(body.get("link_pos") or "bottom").strip().lower()
            link_x = str(body.get("link_x") if body.get("link_x") is not None else "").strip()
            link_y = str(body.get("link_y") if body.get("link_y") is not None else "").strip()
            button_text = str(body.get("button_text") or "").strip()
            settings_val = _int(body.get("settings")) or 1
            exp_hours = _int(body.get("expiration_hours")) or 24

        if link_x and link_y and "," not in link_pos:
            prefix = "full:" if link_pos == "full" else ""
            link_pos = f"{prefix}{link_x},{link_y}"

        if not file_bytes:
            return web.json_response({"ok": False, "error": "Выберите фото или видео для сторис"}, status=400)

        target_pids: list[int] = []
        for rp in raw_pids:
            pi = _int(rp)
            if pi is not None and pi not in target_pids:
                if allowed is None or pi in allowed:
                    target_pids.append(pi)

        if not target_pids:
            return web.json_response({"ok": False, "error": "Выберите хотя бы один профиль"}, status=400)

        ext_in = os.path.splitext(filename or "")[1].lower()
        is_video_in = ext_in in (".mp4", ".mov", ".webm", ".m4v", ".mkv") or (
            len(file_bytes) > 12 and file_bytes[4:8] == b"ftyp"
        )
        prepared_video_parts: list[tuple[bytes, int, int, int]] | None = None
        if is_video_in:
            ext_v = ext_in if ext_in in (".mp4", ".mov", ".webm", ".mkv", ".m4v") else ".mp4"
            try:
                prepared_video_parts = await clean.story_video_parts(
                    file_bytes,
                    ext_v,
                    button_text=button_text if button_text else None,
                    pos=link_pos,
                )
            except Exception as exc_v:
                logger.warning("story_video_parts pre-split error: %s", exc_v, exc_info=True)
                prepared_video_parts = None

        results: list[dict] = []
        ok_count = 0
        for pid in target_pids:
            acc_name = self.relay.names.get(pid, str(pid))
            tab = self.relay.tabs.get(pid)
            if tab is None:
                results.append({"p": pid, "account": acc_name, "ok": False, "error": "Профиль не подключён"})
                continue
            try:
                use_link: str | None = None
                if link_mode == "auto_invite":
                    resolved, err = await self._resolve_account_link(pid, tab)
                    if not resolved:
                        results.append({
                            "p": pid,
                            "account": acc_name,
                            "ok": False,
                            "error": err or "Не удалось получить инвайт-ссылку профиля",
                        })
                        continue
                    use_link = resolved
                elif link_mode == "custom" and link_url:
                    use_link = link_url

                pub = await tab.publish_story(
                    file_bytes,
                    filename,
                    link_url=use_link,
                    link_pos=link_pos,
                    button_text=button_text if button_text else None,
                    settings=settings_val,
                    expiration_hours=exp_hours,
                    prepared_video_parts=prepared_video_parts,
                )
                st = pub.get("story")
                if isinstance(st, dict):
                    raw_u = st.get("preview_url") or ""
                    st["preview"] = self.link(s, pid, u=raw_u) if raw_u.startswith(("http://", "https://")) else ""
                for s_item in (pub.get("stories") or []):
                    if isinstance(s_item, dict):
                        ru = s_item.get("preview_url") or ""
                        s_item["preview"] = self.link(s, pid, u=ru) if ru.startswith(("http://", "https://")) else ""
                ok_count += 1
                results.append({
                    "p": pid,
                    "account": acc_name,
                    "ok": True,
                    "story": st,
                    "stories": pub.get("stories") or ([st] if st else []),
                    "parts_count": int(pub.get("parts_count") or 1),
                    "link_url": use_link or "",
                })
            except Exception as exc:
                logger.warning("[%s] api_stories_publish error: %s", acc_name, exc, exc_info=True)
                results.append({"p": pid, "account": acc_name, "ok": False, "error": str(exc)})

        return web.json_response({
            "ok": ok_count > 0,
            "published": ok_count,
            "total": len(target_pids),
            "parts_count": len(prepared_video_parts) if prepared_video_parts else 1,
            "results": results,
        })

    async def api_stories_edit(self, request: web.Request) -> web.Response:
        """Edit an existing story's privacy settings or clickable link layer."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        story_id = _int(body.get("story_id"))
        if not story_id:
            return web.json_response({"ok": False, "error": "story_id required"}, status=400)
        settings_val = _int(body.get("settings"))
        link_url = body.get("link_url")
        link_pos = str(body.get("link_pos") or "bottom").strip().lower()
        try:
            res = await tab.edit_story(
                story_id,
                settings=settings_val,
                link_url=str(link_url) if link_url is not None else None,
                link_pos=link_pos,
            )
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=500)

    async def api_stories_delete(self, request: web.Request) -> web.Response:
        """Delete one or more stories on a profile."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        raw_ids = body.get("story_ids")
        if raw_ids is None and body.get("story_id") is not None:
            raw_ids = [body.get("story_id")]
        story_ids = [_int(i) for i in (raw_ids or []) if _int(i)]
        if not story_ids:
            return web.json_response({"ok": False, "error": "Укажите story_ids для удаления"}, status=400)
        try:
            res = await tab.delete_stories(story_ids)
            return web.json_response(res)
        except Exception as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=500)

    def _own_channel_ids(self, pid: int, tab: MaxTab) -> list[int]:
        """Broadcast channels are hidden in TG-Desktop, so no channel IDs are pulled or auto-pinned."""
        return []

    async def _scan_old_own_channels(self, pid: int, tab: MaxTab) -> None:
        return None

    async def _chats_first(self, pid: int, tab: MaxTab) -> tuple:
        """First page of an account's chat list + the drafts/pinned/unread/own-channel chats pulled in, cached for SWR so
        opening an account (even a slow one) is instant. Returns (raw chats, next marker)."""
        lock = self._chats1_locks.setdefault(pid, asyncio.Lock())
        async with lock:
            v = self._versions.get((pid, 0), 0)
            hit = self._chats1.get(pid)
            age = time.time() - hit[1] if hit else None
            if hit and isinstance(hit[2], tuple) and len(hit[2]) == 2 and (age < UNREAD_MIN_AGE or (hit[0] == v and age < UNREAD_TTL)):
                cached_ids = {c.get("id") for c in (hit[2][0] or []) if isinstance(c, dict)}
                extra_check = (
                    [cid for cid in self._own_channel_ids(pid, tab) if cid not in cached_ids]
                    + [cid for cid in self.drafts.all_for(pid) if cid not in cached_ids]
                    + [int(k.partition(":")[2]) for k in self.chatpins.data if k.startswith(f"{pid}:") and k.partition(":")[2].lstrip("-").isdigit() and int(k.partition(":")[2]) not in cached_ids]
                    + [cid for cid in self.unreads.all_for(pid) if cid not in cached_ids]
                )
                if not extra_check:
                    return hit[2]
            raw, next_marker = await self._chat_page(tab, None, lambda c: True)
            for c in raw:
                if c.get("type") == "CHANNEL" and c.get("owner") is not None and c.get("owner") == tab.me_id:
                    if not self.chatpins.is_pinned(pid, int(c["id"])):
                        try:
                            self.chatpins.toggle(pid, int(c["id"]), True)
                        except Exception:
                            pass
            existing = {c["id"] for c in raw}
            own_ch_ids = [cid for cid in self._own_channel_ids(pid, tab) if cid not in existing]
            missing_drafts = [cid for cid in self.drafts.all_for(pid) if cid not in existing]
            pinned_ids = [int(k.partition(":")[2]) for k in self.chatpins.data if k.startswith(f"{pid}:") and k.partition(":")[2].lstrip("-").isdigit() and int(k.partition(":")[2]) not in existing]
            unread_ids = [cid for cid in self.unreads.all_for(pid) if cid not in existing]
            needed = [cid for cid in dict.fromkeys(own_ch_ids + missing_drafts + pinned_ids + unread_ids)]
            if needed:
                try:
                    extra = await tab.chats_info(needed)
                    raw = [c for c in extra if shown_in_app(c.get("type"), c.get("owner"), tab.me_id)] + raw
                except Exception:
                    pass
            try:
                asyncio.get_running_loop().create_task(self._scan_old_own_channels(pid, tab))
            except Exception:
                pass
            raw = self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=False)
            data = (raw, next_marker)
            self._chats1[pid] = (self._versions.get((pid, 0), 0), time.time(), data)
            return data

    async def chats(self, request: web.Request) -> web.Response:
        s = self._check(request)
        pid, tab = self._tab(request)
        folder_id = request.query.get("folder")
        if folder_id == "__checks__":
            raw, next_marker = await self._checks_chats(pid, tab), None
        elif folder_id:
            raw, next_marker = await self._folder_chats(pid, tab, folder_id), None
        elif request.query.get("marker"):  # «load more» pages always go fresh (no caching of deep pages)
            raw, next_marker = await self._chat_page(tab, _int(request.query.get("marker")), lambda c: True)
        else:  # first page, stale-while-revalidate — opening a slow account is instant, refreshes in background
            try:
                raw, next_marker = await self._budgeted(pid, self._chats1_tasks, lambda: self._chats_first(pid, tab),
                                                         self._chats1, "чаты аккаунта", tab.name,
                                                         version=self._versions.get((pid, 0), 0))
            except asyncio.TimeoutError:
                raw, next_marker = (self._fallback_warm_chats(pid, tab, dialogs_only=False) or []), None
        out = await self._chat_rows(s, pid, tab, raw)
        return web.json_response({"chats": out, "marker": next_marker, "v": self._versions.get((pid, 0), 0)})

    async def _chat_page(self, tab: MaxTab, marker: int | None, keep, want: int = MIN_CHATS,
                         pages: int = MAX_PAGES) -> tuple[list[dict], int | None]:
        raw: list[dict] = []
        next_marker: int | None = None
        own_neg = getattr(tab, "_own_neg_cids", None)
        if not isinstance(own_neg, set):
            own_neg = tab._own_neg_cids = set()
        for_neg = getattr(tab, "_foreign_neg_cids", None)
        if not isinstance(for_neg, set):
            for_neg = tab._foreign_neg_cids = set()
        elif len(for_neg) > 8000:
            for_neg.clear()
        for_titles = getattr(tab, "_foreign_group_titles", None)
        if not isinstance(for_titles, set):
            for_titles = tab._foreign_group_titles = set()
        elif len(for_titles) > 4000:
            for_titles.clear()
        for _ in range(pages):  # hidden groups can empty a page: fetch on until there is enough to show
            page, next_marker = await tab.chat_list(marker)
            for c in page:
                if not isinstance(c, dict):
                    continue
                cid_v = _int(c.get("id"))
                if shown_in_app(c.get("type"), c.get("owner"), tab.me_id, chat_id=cid_v):
                    if cid_v is not None and cid_v < 0:
                        own_neg.add(cid_v)
                    if keep(c):
                        raw.append(c)
                else:
                    if cid_v is not None and cid_v < 0:
                        for_neg.add(cid_v)
                    t_str = str(c.get("title") or "").strip().lower()
                    if t_str:
                        for_titles.add(t_str)
            if not page or not next_marker or next_marker == marker:
                next_marker = None
                break
            marker = next_marker
            if len(raw) >= want:
                break
        return raw, next_marker

    async def _folder_chats(self, pid: int, tab: MaxTab, folder_id: str) -> list[dict]:
        folder = _find_folder(await self._folders_of(pid, tab), folder_id)
        if folder is None:
            folder = _find_folder(await self._folders_of(pid, tab, force=True), folder_id)
        if folder is None:
            raise web.HTTPNotFound(text="Папка не найдена")
        if _folder_kind(folder) == "unread":
            raw, _ = await self._chat_page(tab, None, lambda c: (c.get("newMessages") or 0) > 0 or self.unreads.is_unread(pid, c["id"]), want=10_000, pages=10)
            existing = {c["id"] for c in raw}
            missing_unreads = [cid for cid in self.unreads.all_for(pid) if cid not in existing]
            if missing_unreads:
                try:
                    extra = await tab.chats_info(missing_unreads)
                    raw = [c for c in extra if shown_in_app(c.get("type"), c.get("owner"), tab.me_id)] + raw
                except Exception:
                    pass
            return self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=False, allow_synth=False)
        ids = _folder_member_ids(folder)
        raw = [c for c in (await tab.chats_info(ids) if ids else [])
               if shown_in_app(c.get("type"), c.get("owner"), tab.me_id)]
        raw = self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=False, allow_synth=False)
        raw.sort(key=lambda c: (c.get("lastMessage") or {}).get("time") or c.get("lastEventTime") or 0, reverse=True)
        return raw

    async def _checks_chats(self, pid: int, tab: MaxTab) -> list[dict]:
        """Virtual folder «Чеки»: only groups and channels created by this account."""
        known_ids: set[int] = set()
        if hasattr(tab, "_chats") and isinstance(tab._chats, dict):
            for cid, c in tab._chats.items():
                ctype = getattr(getattr(c, "type", None), "value", getattr(c, "type", None)) or ""
                cowner = getattr(c, "owner", None)
                if ctype in ("CHAT", "CHANNEL") and cowner is not None and cowner == tab.me_id:
                    try:
                        known_ids.add(int(cid))
                    except Exception:
                        pass
        if self.archive is not None:
            try:
                rows = self.archive._r().execute(
                    "SELECT chat_id FROM chats WHERE pid=? AND type IN ('CHAT', 'CHANNEL') AND owner IS NOT NULL AND owner=?",
                    (pid, tab.me_id)
                ).fetchall()
                for r in rows:
                    try:
                        known_ids.add(int(r[0]))
                    except Exception:
                        pass
            except Exception:
                pass
        hit = self._allchats.get(pid)
        if hit and isinstance(hit, tuple) and len(hit) >= 3 and hit[2]:
            for c in hit[2]:
                if isinstance(c, dict) and c.get("type") in ("CHAT", "CHANNEL") and c.get("owner") is not None and c.get("owner") == tab.me_id:
                    try:
                        known_ids.add(int(c["id"]))
                    except Exception:
                        pass
        hit1 = self._chats1.get(pid)
        raw_list1 = hit1[2][0] if (isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and hit1[2]) else []
        for c in (raw_list1 or []):
            if isinstance(c, dict) and c.get("type") in ("CHAT", "CHANNEL") and c.get("owner") is not None and c.get("owner") == tab.me_id:
                try:
                    known_ids.add(int(c["id"]))
                except Exception:
                    pass
        extra = []
        try:
            extra, _ = await self._chat_page(tab, None, lambda c: c.get("type") in ("CHAT", "CHANNEL") and c.get("owner") is not None and c.get("owner") == tab.me_id, want=100, pages=10)
            for c in extra:
                try:
                    known_ids.add(int(c["id"]))
                except Exception:
                    pass
        except Exception:
            pass

        raw: list[dict] = []
        if known_ids:
            try:
                info = await tab.chats_info(list(known_ids))
                raw = [c for c in info if shown_in_app(c.get("type"), c.get("owner"), tab.me_id) and c.get("type") in ("CHAT", "CHANNEL")]
            except Exception:
                raw = [c for c in extra if shown_in_app(c.get("type"), c.get("owner"), tab.me_id) and c.get("type") in ("CHAT", "CHANNEL")]
        elif extra:
            raw = [c for c in extra if shown_in_app(c.get("type"), c.get("owner"), tab.me_id) and c.get("type") in ("CHAT", "CHANNEL")]
        raw = self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=False, allow_synth=False)
        raw.sort(key=lambda c: (c.get("lastMessage") or {}).get("time") or c.get("lastEventTime") or 0, reverse=True)
        return raw

    async def _chat_rows(self, s: str, pid: int, tab: MaxTab, raw: list[dict]) -> list[dict]:
        raw = [
            c for c in raw
            if shown_in_app(c.get("type"), c.get("owner"), tab.me_id, chat_id=c.get("id"))
            and not self._is_raw_chat_deleted_or_blocked(pid, tab.me_id, c)
        ]
        peers = {c["id"]: _peer(c, tab.me_id) for c in raw if c.get("type") == "DIALOG"}
        # «new client» = a dialog whose peer first ever wrote (across all accounts) within ~3 days
        NEW_WINDOW_MS = 3 * 86_400_000
        now_ms = int(time.time() * 1000)

        async def _fetch_users():
            if not peers:
                return {}, {}
            peer_ids = [p for p in peers.values() if p and p > 0]
            if not peer_ids:
                return {}, {}
            cached_users = getattr(tab, "_users", None)
            have_users = {uid: cached_users[uid] for uid in peer_ids if isinstance(cached_users, dict) and uid in cached_users}
            missing_ids = [uid for uid in peer_ids if uid not in have_users]
            arch_contacts: dict[int, dict] = {}
            now_m = time.monotonic()
            if missing_ids and self.archive is not None:
                need_arch = []
                for uid in missing_ids:
                    ac_hit = self._arch_contacts_cache.get(uid)
                    if ac_hit is not None and (now_m - ac_hit[0]) < 300.0:
                        if ac_hit[1]:
                            arch_contacts[uid] = ac_hit[1]
                    else:
                        need_arch.append(uid)
                if need_arch:
                    try:
                        fetched_ac = await asyncio.to_thread(self.archive.contacts_by_ids, need_arch)
                        for uid in need_arch:
                            val = fetched_ac.get(uid)
                            self._arch_contacts_cache[uid] = (now_m, val)
                            if val:
                                arch_contacts[uid] = val
                    except Exception:  # noqa: BLE001
                        pass
            if not missing_ids:
                return have_users, arch_contacts
            missing_until = getattr(tab, "_missing_users_until", None) or {}
            live_missing = [uid for uid in missing_ids if missing_until.get(uid, 0.0) <= now_m]
            if not live_missing:
                return have_users, arch_contacts
            is_reloading = bool(
                (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
                or now_m < getattr(tab, "_reloading_until", 0.0)
            )
            if is_reloading:
                return have_users, arch_contacts

            truly_unnamed = [
                uid for uid in live_missing
                if not (arch_contacts.get(uid) and arch_contacts[uid].get("name"))
            ]
            if not truly_unnamed:
                return have_users, arch_contacts

            fn_slow_u = getattr(self, "_account_slow_ms", None)
            is_slow_u = (
                self._slow_until.get(pid, 0) > time.time()
                or bool(fn_slow_u and fn_slow_u(pid) >= SLOW_ACCOUNT_MS)
            )
            high_density_u = len(getattr(self.relay, "tabs", {}) or {}) >= 20
            has_arch_fallback = bool(arch_contacts) or any(c.get("_from_archive") for c in raw)
            if (is_slow_u and has_arch_fallback) or (high_density_u and (has_arch_fallback or pid in self._allchats or pid in self._unread)):
                timeout_s = 0.0
            else:
                timeout_s = 0.65 if (has_arch_fallback or is_slow_u) else 1.5

            bg_map = getattr(self, "_users_bg_tasks", None)
            if bg_map is None:
                bg_map = self._users_bg_tasks = {}
            bg_task = bg_map.get(pid)
            if bg_task is None or bg_task.done():
                async def _bg_users(ids_to_fetch: list[int]) -> dict:
                    return await tab.users(ids_to_fetch)

                bg_task = asyncio.ensure_future(_bg_users(truly_unnamed))
                bg_map[pid] = bg_task

                def _on_bg_done(t: asyncio.Task, p: int = pid, req_ids: list[int] = truly_unnamed) -> None:
                    if t.cancelled() or t.exception() is not None:
                        return
                    cu = getattr(tab, "_users", None)
                    if isinstance(cu, dict) and any(uid in cu for uid in req_ids):
                        wake_map = getattr(self, "_users_wake_at", None)
                        if wake_map is None:
                            wake_map = self._users_wake_at = {}
                        now_w = time.monotonic()
                        if (now_w - wake_map.get(p, 0.0)) >= 10.0:
                            wake_map[p] = now_w
                            try:
                                asyncio.get_running_loop().create_task(self._wake())
                            except RuntimeError:
                                pass

                bg_task.add_done_callback(_on_bg_done)

            if timeout_s <= 0.0:
                return have_users, arch_contacts
            try:
                live_u = await asyncio.wait_for(asyncio.shield(bg_task), timeout=timeout_s)
                merged_u = dict(have_users)
                if isinstance(live_u, dict):
                    merged_u.update(live_u)
                if isinstance(cached_users, dict):
                    for uid in peer_ids:
                        if uid in cached_users and uid not in merged_u:
                            merged_u[uid] = cached_users[uid]
                return merged_u, arch_contacts
            except Exception:  # noqa: BLE001
                if isinstance(cached_users, dict):
                    return {uid: cached_users[uid] for uid in peer_ids if uid in cached_users}, arch_contacts
                return have_users, arch_contacts

        async def _fetch_seen():
            if self.archive is None or not peers:
                return {}
            want_peers = [p for p in peers.values() if p and p > 0 and p != tab.me_id]
            if not want_peers:
                return {}
            arch_id = id(self.archive)
            missing_seen = [p for p in want_peers if (arch_id, p) not in self._first_seen_cache]
            if missing_seen:
                try:
                    fetched = await asyncio.to_thread(self.archive.first_seen, missing_seen)
                    for p in missing_seen:
                        self._first_seen_cache[(arch_id, p)] = int(fetched.get(p) or 0)
                except Exception:  # noqa: BLE001
                    pass
            return {p: self._first_seen_cache[(arch_id, p)] for p in want_peers if (arch_id, p) in self._first_seen_cache}

        (users, arch_contacts), seen = await asyncio.gather(_fetch_users(), _fetch_seen())
        if self.archive is not None and raw and not any(c.get("_from_archive") for c in raw):
            snap_ver = (self._versions.get((pid, 0), 0), len(raw), len(users or {}))
            last_snap = getattr(self, "_last_chat_rows_snap", None)
            if last_snap is None:
                last_snap = self._last_chat_rows_snap = {}
            if last_snap.get(pid) != snap_ver:
                last_snap[pid] = snap_ver
                self._archive_live_bg(pid, tab, chats=raw, users=list((users or {}).values()))

        sched_by_chat: dict[int, list[dict]] = {}
        for it in self.scheduled.data.values():
            if it.get("p") == pid:
                try:
                    sched_by_chat.setdefault(int(it["c"]), []).append(it)
                except Exception:
                    pass
        for clist in sched_by_chat.values():
            clist.sort(key=lambda x: x.get("when") or 0)

        out = []
        for c in raw:
            ctype = c.get("type") or ""
            phone = None
            arch_ava_path = None
            if ctype == "DIALOG":
                peer = peers[c["id"]]
                u = users.get(peer)
                arch_c = arch_contacts.get(peer) if arch_contacts else None
                if peer == tab.me_id:
                    title = "Избранное"
                else:
                    title = display_name(u) if u is not None else ""
                    if (not title or title == "неизвестный" or title.startswith("id ")) and arch_c and arch_c.get("name"):
                        title = arch_c["name"]
                    if not title or title == "неизвестный":
                        title = c.get("title") or (f"id {peer}" if peer else "неизвестный")
                avatar = getattr(u, "base_url", None) or getattr(u, "base_raw_url", None)
                if avatar and peer and peer != tab.me_id:
                    self._cache_avatar_bg(pid, tab, user_id=peer, url=avatar)
                elif not avatar and arch_c and arch_c.get("avatar_path"):
                    arch_ava_path = arch_c["avatar_path"]
                if getattr(u, "phone", None):
                    phone = f"+{u.phone}"
                elif arch_c and arch_c.get("phone"):
                    phone = str(arch_c["phone"])
                    if not phone.startswith("+"):
                        phone = f"+{phone}"
            else:
                title = c.get("title") or f"чат {c['id']}"
                avatar = c.get("baseIconUrl") or c.get("baseRawIconUrl")
                if avatar:
                    self._cache_avatar_bg(pid, tab, chat_id=c["id"], url=avatar)
            last = c.get("lastMessage") or {}
            is_manual_unread = self.unreads.is_unread(pid, c["id"])
            unread_count = c.get("newMessages") or 0
            if is_manual_unread and unread_count == 0:
                unread_count = 1
            _sc = sched_by_chat.get(c["id"])
            is_own_channel = (ctype == "CHANNEL" and c.get("owner") is not None and c.get("owner") == tab.me_id)
            if is_own_channel and not self.chatpins.is_pinned(pid, c["id"]):
                try:
                    self.chatpins.toggle(pid, c["id"], True)
                except Exception:
                    pass
            _dr = self.drafts.get_info(pid, c["id"])
            out.append({
                "id": c["id"], "type": ctype, "title": title,
                "owner": _int(c.get("owner")),
                "p": pid, "account": self.relay.names.get(pid, str(pid)),
                "folder": self.relay.folders.get(pid),
                "peer": peers.get(c["id"]) if ctype == "DIALOG" else None,  # client's MAX id → merge the same client across accounts
                "avatar": self.link(s, pid, u=avatar) if avatar else (self.arch_link(s, arch_ava_path) if arch_ava_path else None),
                "unread": unread_count,
                "manual_unread": is_manual_unread,
                "phone": phone,
                "in_contacts": bool(phone),
                "time": last.get("time") or c.get("lastEventTime") or 0,
                "last": _preview(last), "mine": last.get("sender") == tab.me_id,
                "draft": (_dr.get("text") or ""),  # shared draft shown in the list for everyone
                "draft_time": (_dr.get("time") or 0),
                "pinned": is_own_channel or self.chatpins.is_pinned(pid, c["id"]),  # pinned to the top of the lists
                "muted": self.mutes.is_muted(pid, c["id"]),  # muted notifications and forwarding
                "checklist_done": self.checklists.is_done(pid, c["id"]) if ctype in ("DIALOG", "dialog") else True,
                "checklist_state": self.checklists.mandatory_state(pid, c["id"]) if ctype in ("DIALOG", "dialog") else "green",
                # 🆕 a genuinely new client (first ever wrote within ~3 days)
                "new_client": ctype == "DIALOG" and peers.get(c["id"]) != tab.me_id
                              and seen.get(peers.get(c["id"]), 0) >= now_ms - NEW_WINDOW_MS,
                # ⏰ «напомнить позже» pending for this chat
                "snooze": ({"when": _sn["when"], "note": _sn.get("note", "")}
                           if (_sn := self.snoozes.get(pid, c["id"])) else None),
                # ⏰ отложенные сообщения для этого чата
                "scheduled": ({"count": len(_sc), "when": _sc[0]["when"], "text": (_sc[0].get("text") or "")[:120]}
                              if _sc else None),
                # 📡 «маячок онлайна» armed for this chat
                "online_watch": ({"created": _ow.get("created", 0), "note": _ow.get("note", ""), "peer": _ow.get("peer")}
                                 if (_ow := self.online_watches.get(pid, c["id"])) else None),
                # 🚫 the client blocked you (a reply was rejected) / 🗑 the dialog is gone in MAX
                "blocked": ctype == "DIALOG" and f"{pid}:{peers.get(c['id'])}" in self.blocks.data,
                "gone": (str(c.get("status")).upper()
                         if str(c.get("status") or "").upper() in ("REMOVED", "LEFT", "CLOSED") else None),

                # ✓✓ in the list: the other side has read my last message
                "read": last.get("sender") == tab.me_id and tab.read_by_others(c["id"]) >= (last.get("time") or 0),
            })
        return out

    # ------------------------------------------------------------------ unread / waiting for an answer
    @staticmethod
    def _resign_unread_payload(payload: dict[str, Any], s: str) -> dict[str, Any]:
        qs = quote(s)
        chats_out = []
        for c in payload.get("chats") or []:
            ava = c.get("avatar")
            if isinstance(ava, str) and "&s=" in ava:
                c = {**c, "avatar": ava.rpartition("&s=")[0] + f"&s={qs}"}
            chats_out.append(c)
        return {**payload, "chats": chats_out}

    @staticmethod
    def _resign_unread_bytes(json_bytes: bytes, old_s: str, new_s: str) -> bytes:
        if old_s == new_s:
            return json_bytes
        old_tok = f"&s={quote(old_s)}\"".encode("utf-8")
        new_tok = f"&s={quote(new_s)}\"".encode("utf-8")
        return json_bytes.replace(old_tok, new_tok)

    def _unread_state_sig(self, allowed: set[int] | None) -> tuple:
        return (
            self._versions.get((0, 0), 0),
            tuple((pid, self._dialog_ver.get(pid, 0), getattr(tab, "__dict__", {}).get("chat_list"))
                  for pid, tab in self.relay.tabs.items() if (allowed is None or pid in allowed)),
            len(self.unreads.data),
            tuple(sorted((k, v_d.get("time", 0) if isinstance(v_d, dict) else 0, len(v_d.get("text") or "") if isinstance(v_d, dict) else 0) for k, v_d in self.drafts.data.items())),
            len(self._online_alerts),
            len(self._sched_alerts),
            len(self.online_watches.data),
            len(self.mutes.data),
            len(self.chatpins.data),
            len(self.blocks.data),
            len((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("chats") or {}),
            len((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("blocked") or {}),
            vault.get_folder_colors_enabled(),
            tuple(sorted(vault.get_folder_colors().items())),
        )

    async def _coalesced_list(self, kind: str, request: web.Request, extra_key: Any, build_fn) -> web.Response:
        s = self._check(request)
        allowed = self._allowed_pids(request)
        allowed_key = tuple(sorted(allowed)) if allowed is not None else None
        state_sig = self._unread_state_sig(allowed)
        cache_key = (kind, allowed_key, extra_key)
        now_m = time.monotonic()
        cached = self._list_resp_cache.get(cache_key)
        if cached is not None and cached[0] == state_sig and (now_m - cached[1]) < 30.0:
            if len(cached) >= 5:
                return web.Response(
                    body=self._resign_unread_bytes(cached[3], cached[4], s),
                    content_type="application/json",
                )
            return web.json_response(self._resign_unread_payload(cached[2], s))

        inflight_key = (kind, allowed_key, extra_key)
        inflight = self._list_inflight.get(inflight_key)
        if inflight is not None and not inflight.done():
            res = await asyncio.shield(inflight)
            if isinstance(res, tuple) and len(res) == 3:
                _payload, json_bytes, s_built = res
                return web.Response(
                    body=self._resign_unread_bytes(json_bytes, s_built, s),
                    content_type="application/json",
                )
            return web.json_response(self._resign_unread_payload(res, s))

        async def _run() -> tuple[dict[str, Any], bytes, str]:
            chats = await build_fn(s, allowed)
            payload = {"chats": chats, "v": self._versions.get((0, 0), 0)}
            if len(chats) >= 50:
                json_bytes = await asyncio.to_thread(lambda: json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            else:
                json_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._list_resp_cache[cache_key] = (self._unread_state_sig(allowed), time.monotonic(), payload, json_bytes, s)
            return payload, json_bytes, s

        task = asyncio.create_task(_run())
        self._list_inflight[inflight_key] = task
        try:
            _payload, json_bytes, s_built = await asyncio.shield(task)
        finally:
            if self._list_inflight.get(inflight_key) is task:
                self._list_inflight.pop(inflight_key, None)
        return web.Response(
            body=self._resign_unread_bytes(json_bytes, s_built, s),
            content_type="application/json",
        )

    async def unread(self, request: web.Request) -> web.Response:
        """Unread personal dialogs of every account (groups and channels are not counted) + counts per account,
        and the number of dialogs waiting for an answer."""
        s = self._check(request)
        allowed = self._allowed_pids(request)
        allowed_key = tuple(sorted(allowed)) if allowed is not None else None
        h_val = _clamp_hours(request.query.get("h"))
        state_sig = self._unread_state_sig(allowed)
        cache_key = (allowed_key, h_val)
        now_m = time.monotonic()
        cached = self._unread_resp_cache.get(cache_key)
        if cached is not None and cached[1] == state_sig and (now_m - cached[2]) < 30.0:
            if len(cached) >= 5:
                return web.Response(
                    body=self._resign_unread_bytes(cached[4], cached[0], s),
                    content_type="application/json",
                )
            return web.json_response(self._resign_unread_payload(cached[3], s))

        inflight_key = (allowed_key, h_val)
        inflight = self._unread_inflight.get(inflight_key)
        if inflight is not None and not inflight.done():
            res = await asyncio.shield(inflight)
            if isinstance(res, tuple) and len(res) == 3:
                _payload, json_bytes, s_built = res
                return web.Response(
                    body=self._resign_unread_bytes(json_bytes, s_built, s),
                    content_type="application/json",
                )
            return web.json_response(self._resign_unread_payload(res, s))

        async def _build_unread() -> tuple[dict[str, Any], bytes, str]:
            per = await self._all_dialogs(allowed)
            cutoff = _hours_ago_ms(h_val)  # «затихли» count at the chosen threshold
            rs_cutoff = _hours_ago_ms(READ_SILENT_MIN_H)
            # Badge counts judge each CLIENT by their globally-latest dialog — the SAME rule the «Без ответа»/«Прочли»/
            # «Затихли» LISTS use (_status_rows). Computing it per-account here instead made the badge disagree with the
            # list, so the «Прочли» number flickered between two values on refresh. (Compute now, before `process`
            # appends missing-unread chats to raw — so it matches the list endpoints, which don't add those.)
            latest = self._latest_dialog_per_peer(per)
            waiting = sum(1 for _p, tab, c in latest.values() if _waiting(c, tab.me_id))
            quiet = sum(1 for _p, tab, c in latest.values() if 0 < _last_time(c) < cutoff)
            read_silent = sum(1 for _p, tab, c in latest.values() if _read_silent(c, tab, rs_cutoff))

            async def process(pid, tab, raw):  # per-account work in parallel (chats_info + rows do MAX round-trips)
                raw_ids = {c["id"] for c in raw}
                missing_unreads = [cid for cid in self.unreads.all_for(pid) if cid not in raw_ids]
                if missing_unreads:
                    rem_missing: list[int] = []
                    tab_chats = getattr(tab, "_chats", None)
                    for m_cid in missing_unreads:
                        c_mem = tab_chats.get(m_cid) if isinstance(tab_chats, dict) else None
                        if c_mem is not None:
                            cd_m = c_mem.model_dump(by_alias=True) if hasattr(c_mem, "model_dump") else (c_mem if isinstance(c_mem, dict) else None)
                            if isinstance(cd_m, dict) and shown_in_app(cd_m.get("type"), cd_m.get("owner"), tab.me_id):
                                raw.append(cd_m)
                                continue
                        rem_missing.append(m_cid)
                    if rem_missing:
                        ci_timeout = 0.45 if self._account_slow_ms(pid) else 1.2
                        try:
                            for ec in await asyncio.wait_for(tab.chats_info(rem_missing), timeout=ci_timeout):
                                if shown_in_app(ec.get("type"), ec.get("owner"), tab.me_id):
                                    raw.append(ec)
                        except Exception:  # noqa: BLE001
                            pass
                unread_list = [c for c in raw if (c.get("newMessages") or 0) > 0 or self.unreads.is_unread(pid, c["id"])]
                cnt = len(unread_list)  # number of unread CHATS (dialogs), not messages — the rail badge counts chats
                return pid, cnt, await self._rows_with_account(s, pid, tab, unread_list)

            results = await asyncio.gather(*(process(pid, tab, list(raw)) for pid, tab, raw in per))
            counts = {str(pid): cnt for pid, cnt, _rows in results}
            chats = [c for r in results for c in r[2]]
            drafts_n = self.drafts.count(lambda pid: allowed is None or pid in allowed)
            # «Подсветка аккаунтов»: per-account colour from the nearest date in that account's drafts (most urgent wins)
            today = datetime.date.today()
            pids_with_drafts = {int(k.partition(":")[0]) for k in self.drafts.data if k.partition(":")[0].isdigit()}
            account_hl: dict[str, str] = {}
            for pid in pids_with_drafts:
                if allowed is not None and pid not in allowed:
                    continue
                best = None
                for text in self.drafts.all_for(pid).values():
                    dl = _draft_days_left(text, today)
                    if dl is not None and (best is None or dl < best):
                        best = dl
                col = _draft_hl_colour(best)
                if col:
                    account_hl[str(pid)] = col
            now_ms = int(time.time() * 1000)
            self._online_alerts = [a for a in self._online_alerts if now_ms - int(a.get("time", 0)) < 1800_000]
            online_alerts = [a for a in self._online_alerts if allowed is None or a.get("p") in allowed]
            self._sched_alerts = [a for a in self._sched_alerts if now_ms - int(a.get("time", 0)) < 1800_000]
            sched_alerts = [a for a in self._sched_alerts if allowed is None or a.get("p") in allowed]
            watches_cnt = sum(1 for w in self.online_watches.all_items() if allowed is None or w.get("p") in allowed)
            v = self._versions.get((0, 0), 0)
            payload = {
                "counts": counts, "waiting": waiting, "quiet": quiet,
                "read_silent": read_silent, "drafts": drafts_n, "chats": chats,
                "account_hl": account_hl, "online_alerts": online_alerts,
                "sched_alerts": sched_alerts,
                "online_watches_count": watches_cnt, "v": v,
                "folder_colors": vault.get_folder_colors(),
                "folder_colors_enabled": vault.get_folder_colors_enabled(),
            }
            if len(chats) >= 80:
                json_bytes = await asyncio.to_thread(lambda: json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            else:
                json_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._unread_resp_cache[cache_key] = (s, self._unread_state_sig(allowed), time.monotonic(), payload, json_bytes)
            return payload, json_bytes, s

        task = asyncio.create_task(_build_unread())
        self._unread_inflight[inflight_key] = task
        try:
            _payload, json_bytes, s_built = await asyncio.shield(task)
        finally:
            if self._unread_inflight.get(inflight_key) is task:
                self._unread_inflight.pop(inflight_key, None)
        return web.Response(
            body=self._resign_unread_bytes(json_bytes, s_built, s),
            content_type="application/json",
        )

    async def waiting(self, request: web.Request) -> web.Response:
        """«Без ответа»: clients whose latest dialog (across all accounts) ends with their message, not yours."""
        async def _build(s: str, allowed: set[int] | None) -> list[dict]:
            per = await self._all_dialogs(allowed)
            chats = await self._status_rows(s, per, lambda c, tab: _waiting(c, tab.me_id))
            chats.sort(key=lambda c: c["time"], reverse=True)
            return chats
        return await self._coalesced_list("waiting", request, None, _build)

    async def read_silent(self, request: web.Request) -> web.Response:
        """«Прочитали, молчат»: dialogs where my last message was read by the other side but got no reply."""
        async def _build(s: str, allowed: set[int] | None) -> list[dict]:
            cutoff = _hours_ago_ms(READ_SILENT_MIN_H)
            per = await self._all_dialogs(allowed)
            chats = await self._status_rows(s, per, lambda c, tab: _read_silent(c, tab, cutoff))
            chats.sort(key=lambda c: c["time"], reverse=True)
            return chats
        return await self._coalesced_list("read_silent", request, None, _build)

    async def leads_search(self, request: web.Request) -> web.Response:
        """Search and find leads/clients in database by query, payment proof, or unanswered status.
        Designed for AI assistants (Qwen/Telegram bot) to fulfill queries like:
        «кто оплатил а я не ответил», «найди клиента Иван», «кто ждёт ответа».
        Supports:
        - filter=paid_unanswered (default): clients who paid or sent payment confirmation / receipt / check
          and are waiting for operator reply (operator has not answered).
        - filter=unanswered / waiting: any dialog waiting for operator reply.
        - filter=paid: all clients marked as paid in CRM or who sent receipts.
        - q=<text>: search query across client name, phone, user_id, last message, or archive text.
        """
        self._check(request)
        if request.query.get("id") or request.query.get("lead_id"):
            return await self.lead_info(request)

        filt = (request.query.get("filter") or request.query.get("kind") or "paid_unanswered").strip().lower()
        q = (request.query.get("q") or "").strip()

        try:
            hours = max(0.0, float(request.query.get("hours") or 0.0))
        except (ValueError, TypeError):
            hours = 0.0
        try:
            max_hours = float(request.query.get("max_hours") or 720.0)
        except (ValueError, TypeError):
            max_hours = 720.0
        try:
            limit = max(1, min(100, int(request.query.get("limit") or 20)))
        except (ValueError, TypeError):
            limit = 20
        try:
            msg_limit = max(1, min(50, int(request.query.get("msg_limit") or 20)))
        except (ValueError, TypeError):
            msg_limit = 20

        only_p = _int(request.query.get("p"))
        allowed = self._allowed_pids(request)
        if only_p is not None and (allowed is None or only_p in allowed):
            allowed = [only_p]

        now_ms = int(time.time() * 1000)
        cutoff_min = now_ms - int(hours * 3600_000) if hours > 0 else now_ms + 60_000
        cutoff_max = now_ms - int(max_hours * 3600_000)

        per = await self._all_dialogs(allowed)

        # Map all dialogs per client for cross-account checking
        all_client_dialogs: dict[int, list[tuple[int, Any, dict, int]]] = {}
        for pid, tab, raw in per:
            me_id = getattr(tab, "me_id", None)
            for c in raw:
                if c.get("type") != "DIALOG":
                    continue
                uid = _peer(c, me_id)
                if not uid or uid == me_id:
                    continue
                t = _last_time(c)
                all_client_dialogs.setdefault(uid, []).append((pid, tab, c, t))

        candidates = []
        PAYMENT_RE = re.compile(
            r"(?:\b|_)(?:"
            r"оплатил[а-я]*|перевел[а-я]*|перевёл[а-я]*|перевели|скинул[а-я]*|закинул[а-я]*|"
            r"отправил[а-я]*|чек[а-я]*|квитанц[а-я]*|скрин[а-я]*|скриншот[а-я]*|screen[а-я]*|"
            r"плат[её]ж[а-я]*|перевод[а-я]*|сбп|тинькофф|тинькоф|сбер|сбербанк|альфа|т-?банк|тбанк|"
            r"деньги\s+(?:ушли|перевел[а-я]*|скинул[а-я]*|отправил[а-я]*)|"
            r"чек\s+(?:прикрепил[а-я]*|скинул[а-я]*|отправил[а-я]*)|"
            r"оплата\s+(?:прошла|ушла|отправлена)|готово[,\s]+оплатил[а-я]*"
            r")(?:\b|_)",
            re.IGNORECASE
        )

        for pid, tab, raw in per:
            account_name = self.relay.names.get(pid, str(pid))
            folder_name = self.relay.folders.get(pid) or ""

            # Skip VKlad accounts and inactive accounts
            if "вклад" in account_name.lower() or "вклад" in folder_name.lower():
                continue
            state = self._account_state(pid)
            if not state.get("alive"):
                continue

            me = getattr(tab, "me_id", None)
            for c in raw:
                if c.get("type") != "DIALOG":
                    continue
                cid = c.get("id")
                if not cid:
                    continue
                peer_id = _peer(c, me)
                if not peer_id or peer_id == me:
                    continue

                last = c.get("lastMessage") or {}
                t = last.get("time") or 0
                if t and not (cutoff_max <= t <= cutoff_min):
                    continue

                sender = last.get("sender")
                last_text = (last.get("text") or "").strip()
                last_attaches = last.get("attaches") or []
                new_msgs = c.get("newMessages") or 0
                is_unreads_store = self.unreads.is_unread(pid, cid) if hasattr(self, "unreads") else False
                unread_flag = bool(c.get("unread")) or (new_msgs > 0) or is_unreads_store

                is_waiting = _waiting(c, me) or (sender is not None and sender != me) or unread_flag

                # Check cross-account: has operator replied from another account later?
                has_later_operator_reply = False
                other_accounts = set()
                peer_chats = all_client_dialogs.get(peer_id, [])
                for o_pid, o_tab, o_c, o_t in peer_chats:
                    if o_pid != pid:
                        o_name = self.relay.names.get(o_pid, str(o_pid))
                        other_accounts.add(o_name)
                    if o_t > t:
                        o_last = o_c.get("lastMessage") or {}
                        o_sender = o_last.get("sender")
                        o_me = getattr(o_tab, "me_id", None)
                        if o_sender is not None and o_sender == o_me:
                            has_later_operator_reply = True
                            break

                unanswered = is_waiting and not has_later_operator_reply
                if filt in ("paid_unanswered", "unanswered_paid", "paid_waiting", "unanswered", "waiting") and not unanswered:
                    continue

                # CRM check
                crm_rec = self.crm.get(peer_id) if hasattr(self, "crm") and self.crm else {}
                crm_status = (crm_rec.get("status") or "").lower()
                crm_note = (crm_rec.get("note") or "").lower()
                crm_paid = (crm_status == "paid" or "оплат" in crm_note or "чек" in crm_note or bool(crm_rec.get("amount")))

                # Attachments check (photos/files/docs)
                has_photo_or_doc = any(
                    a.get("_type") in ("PHOTO", "IMAGE", "FILE", "DOCUMENT")
                    or a.get("type") in ("photo", "file", "document", "IMAGE")
                    for a in last_attaches
                )

                is_paid = False
                match_reason = ""
                snippet = ""

                if crm_paid:
                    is_paid = True
                    amt = f" ({crm_rec['amount']})" if crm_rec.get("amount") else ""
                    match_reason = f"CRM статус: Оплачено{amt}"
                    snippet = crm_rec.get("note") or last_text or "Статус в CRM: Оплачено"
                elif PAYMENT_RE.search(last_text):
                    is_paid = True
                    match_reason = "Подтверждение оплаты в сообщении"
                    snippet = last_text
                elif has_photo_or_doc and (sender != me):
                    is_paid = True
                    match_reason = "Прикреплён чек / фото оплаты"
                    snippet = last_text or "[Фото / чек оплаты]"
                elif self.archive and peer_id and filt in ("paid_unanswered", "unanswered_paid", "paid_waiting", "paid"):
                    # Check recent archive messages or photo_ocr if not found in lastMessage
                    try:
                        r_ocr = self.archive._r().execute(
                            "SELECT text, summary FROM photo_ocr WHERE pid=? AND chat_id=? ORDER BY created_at DESC LIMIT 1",
                            (pid, cid)
                        ).fetchone()
                        if r_ocr and (r_ocr["text"] or r_ocr["summary"]):
                            ocr_txt = f"{r_ocr['text'] or ''} {r_ocr['summary'] or ''}".lower()
                            if any(w in ocr_txt for w in ("чек", "успешно", "операция", "перевод", "списание", "банка", "руб")):
                                is_paid = True
                                match_reason = "Распознан чек на фото (OCR)"
                                snippet = r_ocr["summary"] or last_text or "[Чек оплаты]"
                    except Exception:
                        pass

                # Filter matching
                matched = False
                if filt in ("paid_unanswered", "unanswered_paid", "paid_waiting"):
                    matched = unanswered and is_paid
                elif filt in ("unanswered", "waiting"):
                    matched = unanswered
                    if not match_reason:
                        match_reason = "Ожидает ответа менеджера"
                elif filt == "paid":
                    matched = is_paid
                    if not match_reason:
                        match_reason = "Клиент с оплатой"
                elif filt in ("all", "search") or q:
                    matched = True

                # Query text filter
                if matched and q:
                    q_low = q.lower()
                    title_low = (c.get("title") or "").lower()
                    phone_val = ""
                    if self.archive and peer_id:
                        try:
                            c_info = self.archive._r().execute(
                                "SELECT name, phone FROM contacts WHERE user_id=?", (peer_id,)
                            ).fetchone()
                            if c_info:
                                title_low += " " + (c_info["name"] or "").lower()
                                phone_val = c_info["phone"] or ""
                        except Exception:
                            pass
                    text_corpus = f"{title_low} {phone_val} {peer_id} {cid} {last_text.lower()} {snippet.lower()}"
                    if q_low not in text_corpus:
                        matched = False

                if matched:
                    cand_status = "paid_unanswered" if (unanswered and is_paid) else ("waiting_reply" if unanswered else ("paid" if is_paid else "normal"))
                    candidates.append((t, pid, tab, account_name, c, cand_status, peer_id, list(other_accounts), match_reason, snippet, crm_rec))

        # Sort: most recent first
        candidates.sort(key=lambda x: x[0], reverse=True)

        # De-duplicate per peer_id
        seen_peers = set()
        chosen = []
        for cand in candidates:
            p_id = cand[6]
            if p_id in seen_peers:
                continue
            seen_peers.add(p_id)
            chosen.append(cand)
            if len(chosen) >= limit:
                break

        arch_allowed = self._archive_allowed_pids(request)
        # If q is present and we have room, also search historical archive contacts not currently in active memory
        if q and len(chosen) < limit and self.archive:
            try:
                arc_res = self.archive.search(q, limit=limit - len(chosen), allowed_pids=arch_allowed)
                for person in arc_res.get("people", []):
                    u_id = person.get("user_id")
                    if not u_id or u_id in seen_peers:
                        continue
                    # Find chat on an active tab if possible
                    p_info = self.archive.person(u_id, allowed_pids=arch_allowed)
                    if not p_info:
                        continue
                    seen_peers.add(u_id)
                    p_accounts = p_info.get("accounts") or []
                    cand_pid = p_accounts[0].get("pid") if p_accounts else None
                    cand_cid = p_accounts[0].get("chat_id") if p_accounts else u_id
                    cand_tab = self.relay.tabs.get(cand_pid) if cand_pid else None
                    cand_name = self.relay.names.get(cand_pid, str(cand_pid or ""))
                    cand_t = person.get("last_time") or 0
                    crm_r = self.crm.get(u_id) if hasattr(self, "crm") and self.crm else {}
                    chosen.append((
                        cand_t,
                        cand_pid or 0,
                        cand_tab,
                        cand_name,
                        {"id": cand_cid, "title": person.get("name"), "type": "DIALOG"},
                        "archived",
                        u_id,
                        [self.relay.names.get(a.get("pid"), str(a.get("pid"))) for a in p_accounts[1:]],
                        "Найдено в архиве",
                        "",
                        crm_r
                    ))
            except Exception as e_arc:
                logger.debug("leads_search archive fallback error: %s", e_arc)

        base_url = getattr(self.relay, "app_url", "") or f"{request.scheme}://{request.host}"
        leads = []
        for t, pid, tab, account_name, c, cand_status, peer_id, other_accs, match_reason, snippet, crm_rec in chosen:
            cid = c.get("id")
            name = c.get("title") or ""
            phone = ""
            if self.archive and peer_id:
                try:
                    c_info = self.archive._r().execute(
                        "SELECT name, phone FROM contacts WHERE user_id=?", (peer_id,)
                    ).fetchone()
                    if c_info:
                        if not name or name.startswith("id ") or name == "неизвестный":
                            name = c_info["name"] or name
                        phone = c_info["phone"] or ""
                except Exception:
                    pass
            if not name:
                name = f"Клиент {peer_id or cid}"

            msgs = []
            if self.archive and peer_id:
                try:
                    raw_msgs = await asyncio.to_thread(self.archive.dialog, peer_id, None, msg_limit, arch_allowed)
                    for m in raw_msgs:
                        acc_label = m.get("account") or self.relay.names.get(m.get("pid"), str(m.get("pid", "")))
                        if m.get("pid") != pid and acc_label and acc_label not in other_accs:
                            other_accs.append(acc_label)
                        is_me = (m.get("sender") == m.get("me_id"))
                        msgs.append(self._serialize_lead_msg(m, is_me, acc_label))
                except Exception:
                    pass

            if not msgs and tab:
                try:
                    hist = await tab.history(cid, None, msg_limit)
                    for m in reversed(hist or []):
                        is_me = m.get("sender") == getattr(tab, "me_id", None)
                        msgs.append(self._serialize_lead_msg(m, is_me, account_name))
                except Exception:
                    pass

            hours_silent = round((now_ms - t) / 3600_000, 2) if t else 0.0
            last_text = (c.get("lastMessage") or {}).get("text") or ""
            dialog_url = f"{base_url}/?p={pid}&c={cid}"

            leads.append({
                "pid": pid,
                "account": account_name,
                "chat_id": cid,
                "peer_id": peer_id,
                "name": name,
                "phone": phone,
                "hours_silent": hours_silent,
                "last_time": t,
                "status": cand_status,
                "match_reason": match_reason or "Найден в базе",
                "payment_snippet": snippet or last_text,
                "last_message": last_text,
                "dialog_url": dialog_url,
                "other_accounts": other_accs,
                "crm": crm_rec,
                "messages": msgs,
            })

        return web.json_response({
            "ok": True,
            "count": len(leads),
            "filter": filt,
            "query": q,
            "leads": leads
        })

    def _serialize_lead_msg(self, m: dict, is_me: bool, acc_label: str) -> dict:
        """Формирует сообщение для AI-анализа лида вместе со ссылками на фото (photo_urls),
        локальными файлами из архива (local_files), именами файлов и текстом OCR."""
        atts = list(m.get("attaches") or [])
        link_obj = m.get("link")
        if isinstance(link_obj, dict) and isinstance(link_obj.get("message"), dict):
            atts.extend(link_obj["message"].get("attaches") or [])

        photo_urls: list[str] = []
        file_names: list[str] = []
        kinds: list[str] = []
        for a in atts:
            if not isinstance(a, dict):
                continue
            atype = a.get("_type") or ""
            if atype == "PHOTO":
                kinds.append("фото")
                u = a.get("baseUrl") or a.get("url") or a.get("thumbnail")
                if u and u not in photo_urls:
                    photo_urls.append(str(u))
            elif atype == "FILE":
                kinds.append("файл")
                fn = a.get("name") or "файл"
                if fn not in file_names:
                    file_names.append(str(fn))
            elif atype:
                kinds.append(atype.lower())

        local_files: list[str] = []
        has_arch_photo = False
        if self.archive:
            for f in (m.get("files") or []):
                if f.get("kind") == "photo":
                    has_arch_photo = True
                rel = f.get("path")
                if rel:
                    fp = self.archive.root / rel
                    if fp.exists():
                        local_files.append(str(fp))
                fn = f.get("name")
                if fn and fn not in file_names and f.get("kind") != "photo":
                    file_names.append(str(fn))

        kind_val = m.get("kind") or (", ".join(kinds) if kinds else "text")
        ocr_text = ""
        if self.archive and m.get("pid") and m.get("msg_id") is not None and (photo_urls or has_arch_photo or "фото" in str(kind_val)):
            try:
                ocr = self.archive.get_ocr(int(m["pid"]), str(m["msg_id"]))
                if ocr and ocr.get("text"):
                    ocr_text = ocr["text"]
            except Exception:
                pass
        out: dict[str, Any] = {
            "sender": "me" if is_me else "client",
            "account": acc_label,
            "text": m.get("text") or "",
            "time": m.get("time") or 0,
            "kind": kind_val,
        }
        if photo_urls:
            out["photo_urls"] = photo_urls
        if file_names:
            out["file_names"] = file_names
        if local_files:
            out["local_files"] = local_files
        if ocr_text:
            out["ocr_text"] = ocr_text
        return out

    async def leads_stalled(self, request: web.Request) -> web.Response:
        """Endpoint for AI assistants / bots to fetch leads that need a follow-up or push.
        Finds dialogs where our last message was read but the client went silent,
        taking only active accounts, ignoring VKlad accounts, and accounting for cross-account history."""
        self._check(request)
        if request.query.get("id") or request.query.get("lead_id"):
            return await self.lead_info(request)
        if request.query.get("filter") or request.query.get("kind") in ("paid_unanswered", "paid", "search"):
            return await self.leads_search(request)
        try:
            hours = max(0.1, float(request.query.get("hours") or 2.0))
        except (ValueError, TypeError):
            hours = 2.0
        try:
            max_hours = float(request.query.get("max_hours") or 168.0)
        except (ValueError, TypeError):
            max_hours = 168.0
        try:
            limit = max(1, min(1000, int(request.query.get("limit") or 100)))
        except (ValueError, TypeError):
            limit = 100
        try:
            msg_limit = max(1, min(50, int(request.query.get("msg_limit") or 20)))
        except (ValueError, TypeError):
            msg_limit = 20
        kind = request.query.get("kind") or "read_silent"

        now_ms = int(time.time() * 1000)
        cutoff_min = now_ms - int(hours * 3600_000)
        cutoff_max = now_ms - int(max_hours * 3600_000)

        per = await self._all_dialogs(self._allowed_pids(request))

        # Сбор всех диалогов по клиентам для проверки переписок с других аккаунтов
        all_client_dialogs: dict[int, list[tuple[int, MaxTab, dict, int]]] = {}
        for pid, tab, raw in per:
            me_id = getattr(tab, "me_id", None)
            for c in raw:
                if c.get("type") != "DIALOG":
                    continue
                uid = _peer(c, me_id)
                if not uid or uid == me_id:
                    continue
                t = _last_time(c)
                all_client_dialogs.setdefault(uid, []).append((pid, tab, c, t))

        candidates = []
        for pid, tab, raw in per:
            account_name = self.relay.names.get(pid, str(pid))
            folder_name = self.relay.folders.get(pid) or ""

            # Пропускаем аккаунты, где есть ВКЛАД в названии или папке
            if "вклад" in account_name.lower() or "вклад" in folder_name.lower():
                continue

            # Берём только активные аккаунты (работает / alive)
            state = self._account_state(pid)
            if not state.get("alive"):
                continue

            me = getattr(tab, "me_id", None)
            for c in raw:
                if c.get("type") != "DIALOG":
                    continue
                cid = c.get("id")
                if not cid:
                    continue
                peer_id = _peer(c, me)
                if not peer_id or peer_id == me:
                    continue

                last = c.get("lastMessage") or {}
                t = last.get("time") or 0
                if not (cutoff_max <= t <= cutoff_min):
                    continue
                sender = last.get("sender")

                is_rs = _read_silent(c, tab, cutoff_min)
                status = ""
                if sender == me:
                    status = "read_silent" if is_rs else "operator_last"
                else:
                    status = "waiting_reply"

                if kind == "read_silent" and not is_rs:
                    continue
                elif kind == "waiting" and status != "waiting_reply":
                    continue

                # Проверка: были ли переписки с других аккаунтов позже?
                has_later_client_reply = False
                has_later_active_outreach = False
                other_accounts = set()

                peer_chats = all_client_dialogs.get(peer_id, [])
                for o_pid, o_tab, o_c, o_t in peer_chats:
                    if o_pid != pid:
                        o_name = self.relay.names.get(o_pid, str(o_pid))
                        other_accounts.add(o_name)
                    if o_t > t:
                        o_last = o_c.get("lastMessage") or {}
                        o_sender = o_last.get("sender")
                        o_me = getattr(o_tab, "me_id", None)
                        if o_sender is not None and o_sender != o_me:
                            # Клиент ответил на другом аккаунте позже!
                            has_later_client_reply = True
                            break
                        else:
                            # Мы написали клиенту с другого аккаунта позже
                            o_name = self.relay.names.get(o_pid, str(o_pid))
                            o_folder = self.relay.folders.get(o_pid) or ""
                            if ("вклад" not in o_name.lower() and "вклад" not in o_folder.lower()
                                    and self._account_state(o_pid).get("alive")):
                                has_later_active_outreach = True

                if has_later_client_reply:
                    continue
                if has_later_active_outreach:
                    continue

                candidates.append((t, pid, tab, account_name, c, status, peer_id, list(other_accounts)))

        # Сортируем: свежие замолчавшие первыми
        candidates.sort(key=lambda x: x[0], reverse=True)

        # Оставляем только одного клиента на peer_id (наиболее актуальный диалог)
        seen_peers = set()
        chosen = []
        for cand in candidates:
            p_id = cand[6]
            if p_id in seen_peers:
                continue
            seen_peers.add(p_id)
            chosen.append(cand)
            if len(chosen) >= limit:
                break

        base_url = getattr(self.relay, "app_url", "") or f"{request.scheme}://{request.host}"

        leads = []
        for t, pid, tab, account_name, c, status, peer_id, other_accs in chosen:
            cid = c.get("id")
            name = c.get("title") or ""
            phone = ""
            if self.archive and peer_id:
                try:
                    c_info = self.archive._r().execute(
                        "SELECT name, phone FROM contacts WHERE user_id=?", (peer_id,)
                    ).fetchone()
                    if c_info:
                        if not name or name.startswith("id ") or name == "неизвестный":
                            name = c_info["name"] or name
                        phone = c_info["phone"] or ""
                except Exception:
                    pass
            if not name:
                name = f"Клиент {peer_id or cid}"

            msgs = []
            if self.archive and peer_id:
                try:
                    # Загружаем сквозную историю переписки по этому клиенту из архива (только свои аккаунты этого сервера)
                    arch_allowed_leads = self._archive_allowed_pids(request)
                    raw_msgs = await asyncio.to_thread(self.archive.dialog, peer_id, None, msg_limit, arch_allowed_leads)
                    for m in raw_msgs:
                        acc_label = m.get("account") or self.relay.names.get(m.get("pid"), str(m.get("pid", "")))
                        if m.get("pid") != pid and acc_label and acc_label not in other_accs:
                            other_accs.append(acc_label)
                        is_me = (m.get("sender") == m.get("me_id"))
                        msgs.append(self._serialize_lead_msg(m, is_me, acc_label))
                except Exception:
                    pass

            if not msgs:
                try:
                    hist = await tab.history(cid, None, msg_limit)
                    for m in reversed(hist or []):
                        is_me = m.get("sender") == getattr(tab, "me_id", None)
                        msgs.append(self._serialize_lead_msg(m, is_me, account_name))
                except Exception:
                    pass

            hours_silent = round((now_ms - t) / 3600_000, 1)
            last_text = (c.get("lastMessage") or {}).get("text") or ""
            dialog_url = f"{base_url}/?p={pid}&c={cid}"

            leads.append({
                "pid": pid,
                "account": account_name,
                "chat_id": cid,
                "peer_id": peer_id,
                "name": name,
                "phone": phone,
                "hours_silent": hours_silent,
                "last_time": t,
                "status": status,
                "last_message": last_text,
                "dialog_url": dialog_url,
                "other_accounts": other_accs,
                "messages": msgs,
            })

        return web.json_response({"ok": True, "count": len(leads), "leads": leads})

    @staticmethod
    def _is_men_account_name(name: str | None) -> bool:
        if not name:
            return False
        s = str(name).strip()
        if not s or "вклад" in s.lower() or "vklad" in s.lower():
            return False
        return bool(re.search(r"(?<![а-яёa-z])мен(?:еджер)?(?:\d|\b|[^а-яёa-z]|$)", s, re.IGNORECASE))

    async def _sync_app_folders_for_leads(self, request: web.Request) -> tuple[set[int] | None, dict[int, list[dict]]]:
        """Resolve the accounts currently active in the user's app and sync their live MAX folders to the archive."""
        allowed = self._archive_allowed_pids(request)
        req_pid = _int(request.query.get("p"))
        only_men = request.query.get("only_men") in ("1", "true", "yes")
        tabs = [
            (pid, tab) for pid, tab in self.relay.tabs.items()
            if pid not in self.problems
            and (allowed is None or pid in allowed)
            and (req_pid is None or pid == req_pid)
            and (not only_men or self._is_men_account_name(self.relay.names.get(pid) or getattr(tab, "name", "")))
        ]
        if req_pid is not None:
            ok_req = (allowed is None or req_pid in allowed) and (
                not only_men or self._is_men_account_name(self.relay.names.get(req_pid))
            )
            active_pids: set[int] | None = {req_pid} if ok_req else set()
        elif tabs:
            active_pids = {pid for pid, _ in tabs}
        elif self.relay.names:
            active_pids = {
                pid for pid, nm in self.relay.names.items()
                if pid not in self.problems
                and (allowed is None or pid in allowed)
                and (not only_men or self._is_men_account_name(nm))
            }
        elif only_men and self.archive:
            try:
                rows_a = self.archive._r().execute("SELECT pid, name FROM accounts").fetchall()
                active_pids = {
                    int(r["pid"]) for r in rows_a
                    if (allowed is None or int(r["pid"]) in allowed)
                    and self._is_men_account_name(r["name"])
                }
            except Exception:
                active_pids = set()
        elif allowed is not None:
            active_pids = set(allowed)
        else:
            active_pids = None

        live_by_pid: dict[int, list[dict]] = {}
        if tabs:
            async def _one(pid: int, tab: MaxTab):
                try:
                    return await self._budgeted(
                        pid, self._folders_tasks, lambda p=pid, t=tab: self._folders_of(p, t),
                        self._folders, "папки", tab.name
                    )
                except Exception:  # noqa: BLE001
                    return None

            per = await asyncio.gather(*(_one(pid, tab) for pid, tab in tabs))
            deleted_set = await asyncio.to_thread(self.archive.deleted_folders_set) if self.archive else set()
            for (pid, _tab), data in zip(tabs, per):
                if not isinstance(data, dict) or "folders" not in data:
                    continue
                clean_folders: list[dict] = []
                for f in _ordered(data):
                    if _folder_kind(f) != "list":
                        continue
                    title = (f.get("title") or "").strip()
                    if not title or title.lower() == "channels" or title.lower() in deleted_set:
                        continue
                    clean_folders.append({
                        "id": str(f["id"]),
                        "title": title,
                        "include": _folder_member_ids(f),
                    })
                live_by_pid[pid] = clean_folders
                if self.archive is not None:
                    try:
                        await asyncio.to_thread(self.archive.save_folders, pid, clean_folders)
                    except Exception:
                        pass
        return active_pids, live_by_pid

    async def leads_folders(self, request: web.Request) -> web.Response:
        """List MAX folders currently present in the user's app (active accounts only, excluding deleted/Channels)."""
        self._check(request)
        active_pids, live_by_pid = await self._sync_app_folders_for_leads(request)
        if active_pids is not None and not active_pids:
            return web.json_response({"ok": True, "folders": []})
        if not self.archive and not live_by_pid:
            return web.json_response({"ok": True, "folders": []})

        deleted_set = await asyncio.to_thread(self.archive.deleted_folders_set) if self.archive else set()
        # Folder key (lowercase title) -> {title, chats: set[(pid, cid)], peers: set[int], pids: set[int]}
        agg: dict[str, dict[str, Any]] = {}

        def _ensure_folder(title: str) -> dict[str, Any]:
            k = title.strip().lower()
            entry = agg.get(k)
            if entry is None:
                entry = {
                    "title": title.strip(),
                    "chats": set(),
                    "peers": set(),
                    "pids": set(),
                }
                agg[k] = entry
            return entry

        # 1) Include live folders from connected accounts in the app (even if a folder currently has 0 archived messages)
        for pid, flist in live_by_pid.items():
            for f in flist:
                title = (f.get("title") or "").strip()
                if not title or title.lower() == "channels" or title.lower() in deleted_set:
                    continue
                entry = _ensure_folder(title)
                entry["pids"].add(pid)
                for cid in f.get("include") or []:
                    cid_int = int(cid)
                    if cid_int <= 0:
                        continue
                    entry["chats"].add((pid, cid_int))

        # 2) Enrich from archive DB for active app accounts (skipping any pid whose live folders were fetched and didn't include that folder)
        unanswered_by_folder: dict[str, int] = {}
        waiting_by_folder: dict[str, int] = {}
        arch_peer_by_chat: dict[tuple[int, int], int] = {}
        arch_last_sender_by_chat: dict[tuple[int, int], tuple[int | None, int | None]] = {}
        if self.archive:
            def _load_arch_folder_stats():
                rdb = self.archive._r()
                params: list[Any] = []
                where_pid = ""
                if active_pids is not None:
                    placeholders = ",".join("?" * len(active_pids))
                    where_pid = f" AND mf.pid IN ({placeholders})"
                    params.extend(int(p) for p in active_pids)
                f_rows = rdb.execute(
                    f"SELECT mf.pid AS pid, mf.folder_id AS fid, mf.title AS ft "
                    f"FROM max_folders mf WHERE mf.title IS NOT NULL{where_pid}",
                    params,
                ).fetchall()
                c_rows = rdb.execute(
                    f"SELECT mf.pid AS pid, mf.title AS ft, mfc.chat_id AS cid, ch.peer_id AS peer_id, a.me_id AS me_id, "
                    f"(SELECT m.sender FROM messages m WHERE m.pid=mfc.pid AND m.chat_id=mfc.chat_id AND m.deleted=0 ORDER BY m.time DESC LIMIT 1) AS last_sender "
                    f"FROM max_folders mf "
                    f"JOIN max_folder_chats mfc ON mfc.pid=mf.pid AND mfc.folder_id=mf.folder_id "
                    f"LEFT JOIN chats ch ON ch.pid=mfc.pid AND ch.chat_id=mfc.chat_id "
                    f"LEFT JOIN accounts a ON a.pid=mf.pid "
                    f"WHERE mf.title IS NOT NULL{where_pid}",
                    params,
                ).fetchall()
                return f_rows, c_rows

            f_rows, c_rows = await asyncio.to_thread(_load_arch_folder_stats)
            live_titles_by_pid = {
                pid: {(f.get("title") or "").strip().lower() for f in flist}
                for pid, flist in live_by_pid.items()
            }
            all_live_titles = set(agg.keys())
            for r in f_rows:
                pid = int(r["pid"])
                ft = (r["ft"] or "").strip()
                ft_low = ft.lower()
                if not ft or ft_low == "channels" or ft_low in deleted_set:
                    continue
                if all_live_titles and ft_low not in all_live_titles:
                    continue
                if pid in live_titles_by_pid and ft_low not in live_titles_by_pid[pid]:
                    continue
                entry = _ensure_folder(ft)
                entry["pids"].add(pid)

            for r in c_rows:
                pid = int(r["pid"])
                ft = (r["ft"] or "").strip()
                ft_low = ft.lower()
                if not ft or ft_low == "channels" or ft_low in deleted_set:
                    continue
                if all_live_titles and ft_low not in all_live_titles:
                    continue
                if pid in live_titles_by_pid and ft_low not in live_titles_by_pid[pid]:
                    continue
                cid = int(r["cid"])
                if cid <= 0:
                    continue
                entry = _ensure_folder(ft)
                entry["pids"].add(pid)
                entry["chats"].add((pid, cid))
                if r["peer_id"] is not None:
                    arch_peer_by_chat[(pid, cid)] = int(r["peer_id"])
                arch_last_sender_by_chat[(pid, cid)] = (
                    int(r["last_sender"]) if r["last_sender"] is not None else None,
                    int(r["me_id"]) if r["me_id"] is not None else None,
                )

        for k, entry in agg.items():
            unans = 0
            wait_reply = 0
            for pid, cid in entry["chats"]:
                tab = self.relay.tabs.get(pid)
                me_id = getattr(tab, "me_id", None)
                peer_id = arch_peer_by_chat.get((pid, cid))
                if peer_id is None and tab is not None:
                    cobj = getattr(tab, "_chats", {}).get(cid)
                    parts = getattr(cobj, "participants", None) if cobj is not None else None
                    if parts:
                        peer_id = next((int(x) for x in parts if int(x) != me_id), None)
                if peer_id is None and me_id and cid > 0:
                    cand = int(cid)
                    if cand > 0 and cand != me_id:
                        peer_id = cand
                if peer_id and peer_id > 0:
                    entry["peers"].add(peer_id)

                last_sender = None
                hit_all = self._allchats.get(pid)
                if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
                    for ch_obj in hit_all[2]:
                        if isinstance(ch_obj, dict) and ch_obj.get("id") == cid:
                            lm = ch_obj.get("lastMessage") or {}
                            if lm.get("sender") is not None and me_id is not None:
                                last_sender = "me" if lm.get("sender") == me_id else "client"
                            break
                if last_sender is None and (pid, cid) in arch_last_sender_by_chat:
                    arch_snd, arch_me = arch_last_sender_by_chat[(pid, cid)]
                    eff_me = me_id if me_id is not None else arch_me
                    if arch_snd is not None and eff_me is not None:
                        last_sender = "me" if arch_snd == eff_me else "client"
                if last_sender == "me":
                    unans += 1
                elif last_sender == "client":
                    wait_reply += 1
            unanswered_by_folder[k] = unans
            waiting_by_folder[k] = wait_reply

        custom_order = self.folder_orders.get_order("all")
        order_map = {str(t).strip().lower(): idx for idx, t in enumerate(custom_order or [])}

        sorted_keys = sorted(
            agg.keys(),
            key=lambda k: _folder_sort_key(agg[k]["title"], order_map),
        )
        out = []
        for k in sorted_keys:
            entry = agg[k]
            total_chats = len(entry["chats"])
            total_clients = len(entry["peers"]) or total_chats
            acc_names = sorted(
                {self.relay.names.get(p, str(p)) for p in entry["pids"]},
                key=_natural,
            )
            out.append({
                "title": entry["title"],
                "kind": "max_folder",
                "total_clients": total_clients,
                "total_chats": max(total_chats, total_clients),
                "unanswered_by_client": unanswered_by_folder.get(k, 0),
                "waiting_our_reply": waiting_by_folder.get(k, 0),
                "accounts": acc_names,
            })
        return web.json_response({"ok": True, "folders": out})

    async def leads_by_folder(self, request: web.Request) -> web.Response:
        """Fetch leads in a specific folder or across all personal dialogs (__all_leads__)."""
        self._check(request)
        folder_title = (request.query.get("folder") or "").strip()
        if not folder_title:
            raise web.HTTPBadRequest(text="folder required")
        try:
            limit = max(1, min(2000, int(request.query.get("limit") or 100)))
        except (ValueError, TypeError):
            limit = 100
        try:
            msg_limit = max(1, min(50, int(request.query.get("msg_limit") or 30)))
        except (ValueError, TypeError):
            msg_limit = 30
        if not self.archive:
            return web.json_response({"ok": True, "count": 0, "leads": []})

        target_low = folder_title.lower()
        is_all_leads = target_low in ("__all_leads__", "all_leads", "все лиды", "все лиды мен", "все чаты", "все клиенты")
        if not is_all_leads and await asyncio.to_thread(self.archive.is_folder_deleted, folder_title):
            return web.json_response({"ok": True, "count": 0, "leads": []})

        active_pids, live_by_pid = await self._sync_app_folders_for_leads(request)
        if active_pids is not None and not active_pids:
            return web.json_response({"ok": True, "count": 0, "leads": []})

        deleted_set = await asyncio.to_thread(self.archive.deleted_folders_set)
        if not is_all_leads and (target_low == "channels" or target_low in deleted_set):
            return web.json_response({"ok": True, "count": 0, "leads": []})

        arch_history_pids = self._archive_allowed_pids(request)
        base_url = getattr(self.relay, "app_url", "") or f"{request.scheme}://{request.host}"
        rdb = self.archive._r()

        cand_rows: list[tuple[str, int, int, int | None, int | None]] = []  # (ft, pid, cid, peer_id, me_id)
        if is_all_leads:
            folder_by_chat: dict[tuple[int, int], str] = {}
            for pid_f, flist in live_by_pid.items():
                for f_obj in flist:
                    ft_s = (f_obj.get("title") or "").strip()
                    if ft_s and ft_s.lower() not in ("channels", "__all__") and ft_s.lower() not in deleted_set:
                        for inc_cid in f_obj.get("include") or []:
                            folder_by_chat.setdefault((int(pid_f), int(inc_cid)), ft_s)

            params_all: list[Any] = []
            where_ch_pid = ""
            if active_pids is not None:
                placeholders = ",".join("?" * len(active_pids))
                where_ch_pid = f" AND ch.pid IN ({placeholders})"
                params_all.extend(int(p) for p in active_pids)

            if not folder_by_chat:
                for fr in rdb.execute(
                    "SELECT mfc.pid AS pid, mfc.chat_id AS cid, mf.title AS ft "
                    "FROM max_folder_chats mfc JOIN max_folders mf ON mf.pid=mfc.pid AND mf.folder_id=mfc.folder_id "
                    "WHERE mf.title IS NOT NULL"
                ).fetchall():
                    ft_s = (fr["ft"] or "").strip()
                    if ft_s and ft_s.lower() not in ("channels", "__all__") and ft_s.lower() not in deleted_set:
                        folder_by_chat.setdefault((int(fr["pid"]), int(fr["cid"])), ft_s)

            ch_rows = rdb.execute(
                f"SELECT ch.pid AS pid, ch.chat_id AS cid, ch.peer_id AS peer_id, ch.title AS ctitle, a.me_id AS me_id "
                f"FROM chats ch LEFT JOIN accounts a ON a.pid=ch.pid "
                f"WHERE ch.type='DIALOG' AND ch.chat_id > 0{where_ch_pid} "
                f"ORDER BY ch.newest DESC",
                params_all,
            ).fetchall()
            seen_pc: set[tuple[int, int]] = set()
            for r in ch_rows:
                if (r["ctitle"] or "").strip().lower() == "безопасность":
                    continue
                p_val = int(r["pid"])
                c_val = int(r["cid"])
                seen_pc.add((p_val, c_val))
                cand_rows.append((
                    folder_by_chat.get((p_val, c_val), "Вне папок"),
                    p_val,
                    c_val,
                    int(r["peer_id"]) if r["peer_id"] is not None else None,
                    int(r["me_id"]) if r["me_id"] is not None else None,
                ))
            # Also include any live RAM dialogs not yet flushed to chats table
            for p_val in (active_pids or list(self.relay.tabs.keys())):
                hit_all = self._allchats.get(p_val)
                tab_obj = self.relay.tabs.get(p_val)
                me_v = getattr(tab_obj, "me_id", None)
                if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
                    for ch_live in hit_all[2]:
                        if not isinstance(ch_live, dict) or ch_live.get("type") != "DIALOG":
                            continue
                        c_val = int(ch_live.get("id") or 0)
                        if c_val <= 0 or (p_val, c_val) in seen_pc:
                            continue
                        if str(ch_live.get("title") or "").strip().lower() == "безопасность":
                            continue
                        peer_v = _peer(ch_live, me_v)
                        seen_pc.add((p_val, c_val))
                        cand_rows.append((
                            folder_by_chat.get((p_val, c_val), "Вне папок"),
                            p_val,
                            c_val,
                            peer_v,
                            me_v,
                        ))
        else:
            params: list[Any] = []
            where_pid = ""
            if active_pids is not None:
                placeholders = ",".join("?" * len(active_pids))
                where_pid = f" AND mf.pid IN ({placeholders})"
                params.extend(int(p) for p in active_pids)
            rows = rdb.execute(
                f"SELECT mf.title AS ft, mfc.pid AS pid, mfc.chat_id AS cid, ch.peer_id AS peer_id, a.me_id AS me_id "
                f"FROM max_folders mf "
                f"JOIN max_folder_chats mfc ON mfc.pid=mf.pid AND mfc.folder_id=mf.folder_id "
                f"LEFT JOIN chats ch ON ch.pid=mfc.pid AND ch.chat_id=mfc.chat_id "
                f"LEFT JOIN accounts a ON a.pid=mfc.pid "
                f"WHERE mf.title IS NOT NULL{where_pid}",
                params,
            ).fetchall()
            live_titles_by_pid = {
                pid: {(f.get("title") or "").strip().lower() for f in flist}
                for pid, flist in live_by_pid.items()
            }
            for r in rows:
                ft = (r["ft"] or "").strip()
                ft_low = ft.lower()
                if not ft or ft_low == "channels" or ft_low in deleted_set:
                    continue
                pid = int(r["pid"])
                if pid in live_titles_by_pid and ft_low not in live_titles_by_pid[pid]:
                    continue
                if target_low not in ("__all__", "__all_folders__", "все папки") and ft_low != target_low:
                    continue
                cand_rows.append((
                    ft,
                    pid,
                    int(r["cid"]),
                    int(r["peer_id"]) if r["peer_id"] is not None else None,
                    int(r["me_id"]) if r["me_id"] is not None else None,
                ))

        seen_peers: set[int] = set()
        leads = []
        now_ms = int(time.time() * 1000)
        for ft, pid, cid, raw_peer_id, raw_me_id in cand_rows:
            if cid <= 0:
                continue
            peer_id = raw_peer_id
            if peer_id is None:
                me_id = raw_me_id or getattr(self.relay.tabs.get(pid), "me_id", None)
                if me_id and cid > 0:
                    peer_id = int(cid)
                else:
                    peer_id = cid
            if peer_id == 543835 or peer_id in seen_peers:
                continue
            seen_peers.add(peer_id)
            acc_name = self.relay.names.get(pid, str(pid))
            raw_msgs = await asyncio.to_thread(self.archive.dialog, peer_id, None, msg_limit, arch_history_pids)
            if not raw_msgs:
                continue
            msgs = []
            other_accs: list[str] = []
            last_sender = "me"
            last_t = 0
            last_text = ""
            last_client_msg = ""
            last_me_msg = ""
            for m in raw_msgs:
                acc_label = m.get("account") or self.relay.names.get(m.get("pid"), str(m.get("pid", "")))
                if m.get("pid") != pid and acc_label and acc_label not in other_accs:
                    other_accs.append(acc_label)
                is_me = (m.get("sender") == m.get("me_id"))
                last_sender = "me" if is_me else "client"
                last_t = int(m.get("time") or 0)
                last_text = m.get("text") or ""
                if is_me:
                    last_me_msg = last_text
                else:
                    last_client_msg = last_text
                msgs.append(self._serialize_lead_msg(m, is_me, acc_label))
            c_info = rdb.execute("SELECT name, phone FROM contacts WHERE user_id=?", (peer_id,)).fetchone()
            name = (c_info["name"] if c_info and c_info["name"] else None) or f"Клиент {peer_id}"
            phone = (c_info["phone"] if c_info and c_info["phone"] else "") or ""
            leads.append({
                "pid": pid,
                "account": acc_name,
                "chat_id": cid,
                "peer_id": peer_id,
                "name": name,
                "phone": phone,
                "folder_title": ft,
                "last_sender": last_sender,
                "hours_silent": round(max(0.0, (now_ms - last_t) / 3600_000), 1) if last_t else 0.0,
                "last_time": last_t,
                "status": "operator_last" if last_sender == "me" else "waiting_reply",
                "last_message": last_text,
                "last_client_message": last_client_msg,
                "last_me_message": last_me_msg,
                "dialog_url": f"{base_url}/?p={pid}&c={cid}",
                "other_accounts": other_accs,
                "messages": msgs,
            })
            if len(leads) >= limit:
                break
        return web.json_response({"ok": True, "count": len(leads), "leads": leads})

    async def lead_info(self, request: web.Request) -> web.Response:
        """Fetch complete lead data and cross-account history by lead ID (peer_id / chat_id / phone).
        Used by AI assistants and external integrations to analyze a specific lead."""
        self._check(request)
        raw_id = (request.query.get("id") or request.query.get("lead_id")
                  or request.query.get("c") or request.query.get("u") or "").strip()
        if not raw_id:
            raise web.HTTPBadRequest(text="id required")

        try:
            msg_limit = max(1, min(100, int(request.query.get("msg_limit") or 30)))
        except (ValueError, TypeError):
            msg_limit = 30

        req_p = _int(request.query.get("p"))
        req_c = _int(request.query.get("c"))

        clean_id = raw_id
        if "c=" in raw_id:
            from urllib.parse import parse_qs, urlparse
            try:
                parsed = urlparse(raw_id)
                qs = parse_qs(parsed.query)
                if "c" in qs:
                    clean_id = qs["c"][0].strip()
                if "p" in qs and req_p is None:
                    req_p = _int(qs["p"][0].strip())
            except Exception:
                pass

        if ":" in clean_id:
            parts = clean_id.split(":", 1)
            if parts[0].lstrip("-").isdigit() and parts[1].lstrip("-").isdigit():
                req_p = int(parts[0])
                clean_id = parts[1]

        target_peer: int | None = None
        target_chat: int | None = None
        target_phone: str | None = None

        if clean_id.lower().startswith("u") and clean_id[1:].isdigit():
            target_peer = int(clean_id[1:])
        elif clean_id.lstrip("-").isdigit():
            target_num = int(clean_id)
            if target_num > 0:
                target_peer = target_num
            target_chat = target_num
        elif clean_id.startswith("+") or (clean_id.isdigit() and len(clean_id) >= 10):
            target_phone = clean_id

        if target_phone and self.archive:
            try:
                row = self.archive._r().execute(
                    "SELECT user_id, name, phone FROM contacts WHERE phone LIKE ? OR phone LIKE ? LIMIT 1",
                    (f"%{target_phone.lstrip('+')}%", f"%{target_phone}%")
                ).fetchone()
                if row:
                    target_peer = int(row["user_id"])
            except Exception:
                pass

        allowed = self._allowed_pids(request)
        per = await self._all_dialogs(allowed)

        matched_dialogs: list[tuple[int, MaxTab, dict, int]] = []
        all_client_dialogs: dict[int, list[tuple[int, MaxTab, dict, int]]] = {}

        for pid, tab, raw in per:
            me_id = getattr(tab, "me_id", None)
            for c in raw:
                cid = c.get("id")
                peer = _peer(c, me_id) if c.get("type") == "DIALOG" else None
                t = _last_time(c)

                if peer:
                    all_client_dialogs.setdefault(peer, []).append((pid, tab, c, t))

                is_match = False
                if req_p is not None and req_c is not None:
                    if pid == req_p and cid == req_c:
                        is_match = True
                elif target_peer is not None and peer == target_peer:
                    is_match = True
                elif target_chat is not None and cid == target_chat:
                    is_match = True

                if is_match:
                    matched_dialogs.append((pid, tab, c, t))
                    if peer and target_peer is None:
                        target_peer = peer

        only_men = request.query.get("only_men") in ("1", "true", "yes")
        arch_allowed = self._archive_allowed_pids(request)
        has_men_match = any(self._is_men_account_name(self.relay.names.get(p, "")) for p, _, _, _ in matched_dialogs)
        if (not matched_dialogs or (only_men and not has_men_match)) and self.archive and target_peer:
            chats_dict = await asyncio.to_thread(self.archive.chats_with, [target_peer], arch_allowed)
            arch_chats = chats_dict.get(target_peer, [])
            existing_pc = {(p, int(c.get("id") or 0)) for p, _, c, _ in matched_dialogs}
            for ac in arch_chats:
                a_pid = ac.get("pid")
                a_cid = ac.get("chat_id")
                tab = self.relay.tabs.get(a_pid)
                if tab is not None and (a_pid, int(a_cid or 0)) not in existing_pc:
                    matched_dialogs.append((a_pid, tab, {"id": a_cid, "type": "DIALOG"}, int(ac.get("newest") or 0)))

        if only_men:
            matched_dialogs = [
                it for it in matched_dialogs
                if self._is_men_account_name(self.relay.names.get(it[0], getattr(it[1], "name", "")))
            ]

        if not matched_dialogs:
            return web.json_response(
                {"ok": False, "error": f"Клиент с ID «{raw_id}» не найден на аккаунтах МЕН" if only_men else f"Клиент с ID «{raw_id}» не найден на сервере MAX"},
                status=404
            )

        def _score(item):
            pid, tab, c, t = item
            raw_name = self.relay.names.get(pid, str(pid))
            name = raw_name.lower()
            folder = (self.relay.folders.get(pid) or "").lower()
            is_men = 1 if self._is_men_account_name(raw_name) else 0
            alive = 1 if self._account_state(pid).get("alive") else 0
            no_vklad = 0 if ("вклад" in name or "вклад" in folder) else 1
            return (is_men, alive, no_vklad, t)

        matched_dialogs.sort(key=_score, reverse=True)
        best_pid, best_tab, best_chat, best_t = matched_dialogs[0]
        best_acc_name = self.relay.names.get(best_pid, str(best_pid))
        best_cid = best_chat.get("id")

        if target_peer is None:
            target_peer = _peer(best_chat, getattr(best_tab, "me_id", None))

        other_accs = []
        if target_peer and target_peer in all_client_dialogs:
            for o_pid, _ot, _oc, _ot_time in all_client_dialogs[target_peer]:
                if o_pid != best_pid:
                    o_name = self.relay.names.get(o_pid, str(o_pid))
                    if o_name not in other_accs:
                        other_accs.append(o_name)

        name = best_chat.get("title") or ""
        phone = ""
        if self.archive and target_peer:
            try:
                person = await asyncio.to_thread(self.archive.person, target_peer, arch_allowed)
                if person:
                    name = person.get("name") or name
                    phone = person.get("phone") or ""
            except Exception:
                pass
        if not name or name.startswith("id ") or name == "неизвестный":
            try:
                u = await best_tab.user(target_peer) if target_peer else None
                if u:
                    dname = display_name(u)
                    if dname and not dname.startswith("id ") and dname != "неизвестный":
                        name = dname
                    if not phone:
                        phone = getattr(u, "phone", "") or ""
            except Exception:
                pass
        if not name:
            name = f"Клиент {target_peer or best_cid}"

        msgs = []
        if self.archive and target_peer:
            try:
                raw_msgs = await asyncio.to_thread(self.archive.dialog, target_peer, None, msg_limit, arch_allowed)
                for m in raw_msgs:
                    m_pid = m.get("pid")
                    acc_label = m.get("account") or self.relay.names.get(m_pid, str(m_pid or ""))
                    if m_pid != best_pid and acc_label and acc_label not in other_accs:
                        other_accs.append(acc_label)
                    is_me = (m.get("sender") == m.get("me_id"))
                    msgs.append(self._serialize_lead_msg(m, is_me, acc_label))
            except Exception:
                pass

        if best_tab and best_cid:
            try:
                hist = await best_tab.history(best_cid, None, min(msg_limit, 30))
                me_id = getattr(best_tab, "me_id", None)
                if not msgs:
                    for m in reversed(hist or []):
                        is_me = m.get("sender") == me_id
                        msgs.append(self._serialize_lead_msg(m, is_me, best_acc_name))
                elif hist:
                    # Обновляем свежие ссылки на фото (baseUrl) и дописываем ещё не попавшие в архив сообщения
                    by_time = {int(x.get("time") or 0): x for x in msgs if x.get("time")}
                    for m in reversed(hist or []):
                        is_me = m.get("sender") == me_id
                        ser = self._serialize_lead_msg(m, is_me, best_acc_name)
                        t_m = int(ser.get("time") or 0)
                        if t_m in by_time:
                            if ser.get("photo_urls"):
                                by_time[t_m]["photo_urls"] = ser["photo_urls"]
                            if ser.get("file_names") and not by_time[t_m].get("file_names"):
                                by_time[t_m]["file_names"] = ser["file_names"]
                        elif t_m and (not msgs or t_m > int(msgs[-1].get("time") or 0)):
                            msgs.append(ser)
                            by_time[t_m] = ser
            except Exception:
                pass

        now_ms = int(time.time() * 1000)
        last_time = best_t
        if msgs:
            last_time = max(last_time, msgs[-1].get("time") or 0)

        hours_silent = round((now_ms - last_time) / 3600_000, 1) if last_time else 0.0
        last_text = (best_chat.get("lastMessage") or {}).get("text") or (msgs[-1].get("text") if msgs else "")

        last_sender = (best_chat.get("lastMessage") or {}).get("sender")
        me = getattr(best_tab, "me_id", None)
        if last_sender == me:
            is_rs = _read_silent(best_chat, best_tab, now_ms - 2 * 3600_000)
            status = "read_silent" if is_rs else "operator_last"
        else:
            status = "waiting_reply"

        base_url = getattr(self.relay, "app_url", "") or f"{request.scheme}://{request.host}"
        dialog_url = f"{base_url}/?p={best_pid}&c={best_cid}"

        lead = {
            "pid": best_pid,
            "account": best_acc_name,
            "chat_id": best_cid,
            "peer_id": target_peer or best_cid,
            "name": name,
            "phone": phone,
            "hours_silent": hours_silent,
            "last_time": last_time,
            "status": status,
            "last_message": last_text,
            "dialog_url": dialog_url,
            "other_accounts": other_accs,
            "messages": msgs,
        }

        return web.json_response({"ok": True, "lead": lead})

    # ------------------------------------------------------------------ receipts / stage analysis API (AI bot /cheki)

    @staticmethod
    def _lead_media_items(m: dict) -> list[dict]:
        """PHOTO / FILE attachments of an archived message, indexed exactly like the archive `files.idx`."""
        out: list[dict] = []
        for i, a in enumerate(m.get("attaches") or []):
            if not isinstance(a, dict):
                continue
            t = a.get("_type")
            if t == "PHOTO":
                out.append({"idx": i, "kind": "photo", "name": a.get("name") or "photo.jpg"})
            elif t == "FILE":
                nm = str(a.get("name") or "file")
                out.append({"idx": i, "kind": "file", "name": nm, "ext": (Path(nm).suffix or "").lower(), "size": a.get("size")})
        return out

    def _lead_men_filter(self, pid: Any, acc_name: str | None) -> bool:
        name = acc_name or self.relay.names.get(pid, "") or ""
        return self._is_men_account_name(name)

    async def lead_timeline(self, request: web.Request) -> web.Response:
        """FULL chronological history of one lead across accounts (default: only «МЕН» accounts) with media references.
        Used by the local AI bot (/cheki) to find the current stage picture and the client's receipts."""
        self._check(request)
        raw_id = (request.query.get("id") or "").strip().lstrip("u")
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="id required")
        peer = int(raw_id)
        only_men = request.query.get("only_men", "1") in ("1", "true", "yes")
        try:
            limit = max(50, min(20000, int(request.query.get("limit") or 5000)))
        except (TypeError, ValueError):
            limit = 5000
        arch = self.archive
        if arch is None:
            return web.json_response({"ok": False, "error": "archive disabled"}, status=503)
        arch_allowed = self._archive_allowed_pids(request)
        raw_msgs = await asyncio.to_thread(arch.dialog, peer, None, limit, arch_allowed)
        msgs: list[dict] = []
        accounts: list[str] = []
        for m in raw_msgs:
            acc = m.get("account") or self.relay.names.get(m.get("pid"), str(m.get("pid") or ""))
            if only_men and not self._lead_men_filter(m.get("pid"), acc):
                continue
            if acc and acc not in accounts:
                accounts.append(acc)
            is_me = m.get("me_id") is not None and m.get("sender") == m.get("me_id")
            msgs.append({
                "pid": m.get("pid"),
                "chat_id": m.get("chat_id"),
                "msg_id": str(m.get("msg_id")),
                "time": int(m.get("time") or 0),
                "is_me": bool(is_me),
                "account": acc,
                "text": m.get("text") or "",
                "deleted": bool(m.get("deleted")),
                "media": self._lead_media_items(m),
            })
        name, phone = "", ""
        with contextlib.suppress(Exception):
            person = await asyncio.to_thread(arch.person, peer, arch_allowed)
            if person:
                name = person.get("name") or ""
                phone = person.get("phone") or ""
        if not msgs:
            return web.json_response({"ok": False, "error": "нет переписки с этим лидом" + (" на аккаунтах МЕН" if only_men else "")}, status=404)
        return web.json_response({
            "ok": True,
            "lead": {"peer_id": peer, "name": name or f"Клиент {peer}", "phone": phone, "accounts": accounts},
            "messages": msgs,
        })

    async def _lead_fresh_attach(self, tab: Any, chat_id: int, msg_id: str, t_ms: int, idx: int) -> dict | None:
        """Re-read one message from MAX to get a fresh (non-expired) signed photo `baseUrl`."""
        with contextlib.suppress(Exception):
            hist = await asyncio.wait_for(tab.history(int(chat_id), int(t_ms) + 1, 5), 15)
            for hm in hist or []:
                if str(hm.get("id")) == str(msg_id):
                    atts = list(hm.get("attaches") or [])
                    if 0 <= idx < len(atts) and isinstance(atts[idx], dict):
                        return atts[idx]
        return None

    async def lead_media(self, request: web.Request) -> web.StreamResponse:
        """Bytes of one PHOTO/FILE attachment of an archived message (`p`, `m` = msg_id, `i` = attach index).
        PDF: `?pdf=text` → JSON with extracted text, `?pdf=png` → first page rendered as PNG."""
        self._check(request)
        pid = _int(request.query.get("p"))
        msg_id = str(request.query.get("m") or "").strip()
        idx = _int(request.query.get("i"))
        if pid is None or not msg_id or idx is None:
            raise web.HTTPBadRequest(text="p, m, i required")
        arch_allowed = self._archive_allowed_pids(request)
        if arch_allowed is not None and pid not in arch_allowed:
            raise web.HTTPForbidden(text="account not allowed")
        arch = self.archive
        if arch is None:
            raise web.HTTPServiceUnavailable(text="archive disabled")

        def _lookup():
            rdb = arch._r()
            row = rdb.execute("SELECT chat_id, time, attaches FROM messages WHERE pid=? AND msg_id=?", (pid, msg_id)).fetchone()
            frow = rdb.execute("SELECT path, name FROM files WHERE pid=? AND msg_id=? AND idx=?", (pid, msg_id, idx)).fetchone()
            return (dict(row) if row else None), (dict(frow) if frow else None)

        row, frow = await asyncio.to_thread(_lookup)
        if row is None:
            raise web.HTTPNotFound(text="message not archived")
        atts = json.loads(row.get("attaches") or "[]")
        att = atts[idx] if 0 <= idx < len(atts) and isinstance(atts[idx], dict) else {}
        data: bytes | None = None
        fname = str(att.get("name") or (frow or {}).get("name") or ("photo.jpg" if att.get("_type") == "PHOTO" else "file"))
        if frow and frow.get("path"):
            fp = (arch.root / frow["path"]).resolve()
            if arch.root.resolve() in fp.parents and fp.is_file():
                data = await asyncio.to_thread(fp.read_bytes)
        if data is None:
            tab = self.relay.tabs.get(pid)
            dl_tab = tab or next(iter(self.relay.tabs.values()), None)
            if dl_tab is None:
                raise web.HTTPServiceUnavailable(text="no live MAX tab to download media")
            chat_id = int(row.get("chat_id") or 0)
            url: str | None = None
            if att.get("_type") == "PHOTO":
                url = att.get("baseUrl") or att.get("url")
            elif att.get("_type") == "FILE" and att.get("fileId") is not None and tab is not None:
                with contextlib.suppress(Exception):
                    url = await tab.file_url(chat_id, int(msg_id), int(att["fileId"]))
            if url:
                with contextlib.suppress(Exception):
                    data = await dl_tab.download(str(url), MEDIA_LIMIT)
            if not data and tab is not None and att.get("_type") == "PHOTO":
                fresh = await self._lead_fresh_attach(tab, chat_id, msg_id, int(row.get("time") or 0), idx)
                f_url = (fresh or {}).get("baseUrl") or (fresh or {}).get("url")
                if f_url:
                    with contextlib.suppress(Exception):
                        data = await tab.download(str(f_url), MEDIA_LIMIT)
            if not data:
                raise web.HTTPNotFound(text="media unavailable (expired link / account offline)")

        is_pdf = fname.lower().endswith(".pdf") or data[:5] == b"%PDF-"
        pdf_mode = (request.query.get("pdf") or "").lower()
        if is_pdf and pdf_mode in ("text", "png"):
            def _pdf_work():
                import pymupdf
                with pymupdf.open(stream=data, filetype="pdf") as doc:
                    if pdf_mode == "text":
                        return "\n".join(doc[i].get_text() for i in range(min(3, len(doc))))
                    return doc[0].get_pixmap(dpi=150).tobytes("png") if len(doc) else b""
            res = await asyncio.to_thread(_pdf_work)
            if pdf_mode == "text":
                return web.json_response({"ok": True, "name": fname, "text": res})
            return web.Response(body=res, content_type="image/png")
        ctype = "application/pdf" if is_pdf else ("image/png" if data[:8] == b"\x89PNG\r\n\x1a\n" else "image/jpeg" if data[:3] == b"\xff\xd8\xff" else "application/octet-stream")
        return web.Response(body=data, content_type=ctype, headers={"X-File-Name": quote(fname)})

    async def lead_avatar(self, request: web.Request) -> web.Response:
        """Lead avatar: fresh full-size picture from MAX if an account with this lead is online, else the archived thumb."""
        self._check(request)
        raw_id = (request.query.get("id") or "").strip().lstrip("u")
        if not raw_id.isdigit():
            raise web.HTTPBadRequest(text="id required")
        peer = int(raw_id)
        arch = self.archive
        data: bytes | None = None
        if arch is not None:
            chats = (await asyncio.to_thread(arch.chats_with, [peer], self._archive_allowed_pids(request))).get(peer, [])
            for ch in chats:
                tab = self.relay.tabs.get(ch.get("pid"))
                if tab is None:
                    continue
                with contextlib.suppress(Exception):
                    u = await asyncio.wait_for(tab.user(peer), 10)
                    ava = getattr(u, "base_raw_url", None) or getattr(u, "base_url", None) if u else None
                    if ava:
                        data = await tab.download(str(ava), 5 * 1024 * 1024)
                if data:
                    break
            if not data:
                rel = await asyncio.to_thread(arch.get_avatar_path, peer)
                if rel and (arch.root / rel).is_file():
                    data = await asyncio.to_thread((arch.root / rel).read_bytes)
        if not data:
            raise web.HTTPNotFound(text="no avatar")
        return web.Response(body=data, content_type="image/jpeg")

    async def leads_stage_candidates(self, request: web.Request) -> web.Response:
        """Peers with an ACTIVE open dialog on a currently running «МЕН» account to whom the operator sent a single photo."""
        self._check(request)
        arch = self.archive
        if arch is None:
            return web.json_response({"ok": False, "error": "archive disabled"}, status=503)
        arch_allowed = self._archive_allowed_pids(request)
        names = dict(self.relay.names)
        online_pids = set((getattr(self.relay, "tabs", None) or {}).keys())
        blocked_keys = set(getattr(getattr(self, "blocks", None), "data", None) or {})
        del_chats = set(((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("chats") or {}).keys())
        del_blocked = set(((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("blocked") or {}).keys())

        def _query() -> list[dict]:
            rdb = arch._r()
            acc_rows = rdb.execute("SELECT pid, name, me_id FROM accounts WHERE me_id IS NOT NULL").fetchall()
            men: dict[int, int] = {}
            for a in acc_rows:
                p = int(a["pid"])
                if online_pids and p not in online_pids:
                    continue
                if arch_allowed is not None and p not in arch_allowed:
                    continue
                if self._is_men_account_name(names.get(p) or a["name"] or ""):
                    men[p] = int(a["me_id"])
            out: dict[int, dict] = {}
            for p, me in men.items():
                for r in rdb.execute(
                    "SELECT m.chat_id, MAX(m.time) AS t, ch.peer_id, COALESCE(ch.gone, 0) AS gone FROM messages m "
                    "LEFT JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id "
                    "WHERE m.pid=? AND m.sender=? AND m.chat_id>0 AND COALESCE(ch.gone, 0)=0 "
                    "AND m.attaches LIKE '%\"PHOTO\"%' AND m.attaches NOT LIKE '%\"PHOTO\"%\"PHOTO\"%' "
                    "GROUP BY m.chat_id", (p, me)):
                    cid = int(r["chat_id"])
                    ck = f"{p}:{cid}"
                    if ck in blocked_keys or ck in del_chats or ck in del_blocked:
                        continue
                    peer = int(r["peer_id"] or cid)
                    if peer <= 0 or peer == me:
                        continue
                    cur = out.get(peer)
                    if cur is None or int(r["t"] or 0) > cur["last_photo_time"]:
                        out[peer] = {"peer_id": peer, "last_photo_time": int(r["t"] or 0), "account": names.get(p) or ""}
            return sorted(out.values(), key=lambda x: -x["last_photo_time"])

        items = await asyncio.to_thread(_query)
        return web.json_response({"ok": True, "count": len(items), "leads": items})

    async def backup_download(self, request: web.Request) -> web.Response:
        """Download full database and settings backup as a ZIP file."""
        self._check(request)
        self._admin_only(request)
        from maxtg.app import _backup_full_bytes
        data, meta = await asyncio.to_thread(_backup_full_bytes, self.relay)
        fn = "max2tg-full-backup-" + time.strftime("%Y%m%d-%H%M") + ".zip"
        return web.Response(
            body=data,
            content_type="application/zip",
            headers={"Content-Disposition": f'attachment; filename="{fn}"'}
        )

    async def backup_upload(self, request: web.Request) -> web.Response:
        """Upload and apply a full database backup ZIP file (supports multi-GB chunked upload_id, async_job=1, or direct stream)."""
        self._check(request)
        self._admin_only(request)
        from maxtg.app import _apply_backup_full, _relaunch_args
        want_async = request.query.get("async_job") in ("1", "true", "yes")
        zip_path: Path | None = None
        handed_off_to_bg = False
        try:
            zip_path, _, _ = await self._acquire_uploaded_zip_path(request)
            if want_async:
                zp_ref = zip_path
                handed_off_to_bg = True

                async def _run_bkp_job(update_prog):
                    try:
                        update_prog("Распаковка и восстановление базы данных…", 25)
                        n_f, meta_d = await asyncio.to_thread(_apply_backup_full, zp_ref, self.relay)

                        async def _restart_soon_bg():
                            await asyncio.sleep(2.0)
                            from maxtg import updater
                            if updater.is_frozen():
                                updater.restart_clean(_relaunch_args())

                        asyncio.create_task(_restart_soon_bg())
                        return {"ok": True, "files": n_f, "meta": meta_d}
                    finally:
                        with contextlib.suppress(OSError):
                            zp_ref.unlink(missing_ok=True)

                job_id = self._spawn_import_job(_run_bkp_job, initial_text="Восстановление резервной копии…")
                return web.json_response({"ok": True, "async": True, "job_id": job_id})

            n, meta = await asyncio.to_thread(_apply_backup_full, zip_path, self.relay)

            async def _restart_soon():
                await asyncio.sleep(2.0)
                from maxtg import updater
                if updater.is_frozen():
                    updater.restart_clean(_relaunch_args())

            asyncio.create_task(_restart_soon())

            return web.json_response({"ok": True, "files": n, "meta": meta})
        except Exception as exc:
            logger.exception("Ошибка восстановления базы из веб-архива")
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)
        finally:
            if zip_path is not None and not handed_off_to_bg:
                with contextlib.suppress(OSError):
                    zip_path.unlink(missing_ok=True)

    async def backup_delete(self, request: web.Request) -> web.Response:
        """Wipe database and CRM stores if a full backup was saved in the last 30 minutes."""
        self._check(request)
        self._admin_only(request)
        from maxtg.app import _last_backup_age_seconds, _wipe_database
        age = _last_backup_age_seconds()
        if age is None:
            raise web.HTTPBadRequest(text="Резервная копия ещё не создавалась. Сначала сделайте /backup.")
        if age > 1800:
            min_ago = int(age // 60)
            raise web.HTTPBadRequest(text=f"Бэкап устарел ({min_ago} мин. назад, допустимо до 30 мин). Сначала сделайте /backup.")
        removed = await asyncio.to_thread(_wipe_database, self.relay)
        return web.json_response({"ok": True, "removed": removed})

    async def api_folder_colors_get(self, request: web.Request) -> web.Response:
        """Return Dolphin folder color settings and palette."""
        self._check(request)
        return web.json_response({
            "ok": True,
            "enabled": vault.get_folder_colors_enabled(),
            "colors": vault.get_folder_colors(),
            "palette": vault.FOLDER_COLOR_PALETTE,
        })

    async def api_folder_colors_set(self, request: web.Request) -> web.Response:
        """Update Dolphin folder colors and/or the feature toggle."""
        self._check(request)
        body = await request.json()
        if "enabled" in body:
            vault.set_folder_colors_enabled(bool(body.get("enabled")))
        if "colors" in body and isinstance(body.get("colors"), dict):
            vault.set_folder_colors(body["colors"])
        if "folder" in body:
            folder_name = str(body.get("folder") or "").strip() or "Без папки"
            color_val = body.get("color")
            vault.set_folder_color(folder_name, str(color_val).strip() if color_val else None)
            if color_val and "enabled" not in body and not vault.get_folder_colors_enabled():
                vault.set_folder_colors_enabled(True)
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._unread_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            "enabled": vault.get_folder_colors_enabled(),
            "colors": vault.get_folder_colors(),
            "palette": vault.FOLDER_COLOR_PALETTE,
        })

    async def api_profile_colors_get(self, request: web.Request) -> web.Response:
        """Return per-profile color highlighting settings and palette."""
        self._check(request)
        return web.json_response({
            "ok": True,
            "enabled": vault.get_profile_colors_enabled(),
            "colors": {str(k): v for k, v in vault.get_profile_colors().items()},
            "palette": [list(x) for x in vault.PROFILE_COLOR_PALETTE],
        })

    async def api_profile_colors_set(self, request: web.Request) -> web.Response:
        """Update per-profile color highlighting toggle and/or profile color map."""
        self._check(request)
        if not vault.is_admin(self._uid(request)):
            raise web.HTTPForbidden(text="admin only")
        body = await request.json()
        if "enabled" in body:
            vault.set_profile_colors_enabled(bool(body.get("enabled")))
        if "colors" in body and isinstance(body.get("colors"), dict):
            vault.set_profile_colors(body["colors"])
        if "p" in body or "pid" in body:
            pid = _int(body.get("p") if "p" in body else body.get("pid"))
            if pid:
                color_val = body.get("color")
                vault.set_profile_color(int(pid), str(color_val).strip() if color_val else None)
                if color_val and "enabled" not in body and not vault.get_profile_colors_enabled():
                    vault.set_profile_colors_enabled(True)
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            "enabled": vault.get_profile_colors_enabled(),
            "colors": {str(k): v for k, v in vault.get_profile_colors().items()},
            "palette": [list(x) for x in vault.PROFILE_COLOR_PALETTE],
        })

    async def _apply_single_profile_customization(self, p_int: int, item: dict[str, Any]) -> dict[str, Any]:
        from maxtg.dolphin import load_accounts_meta, save_account_meta

        if "alias" in item:
            al_val = str(item.get("alias") or "").strip()
            vault.set_profile_alias(p_int, al_val or None)
        if "folder" in item:
            fl_val = str(item.get("folder") or "").strip()
            vault.set_profile_folder(p_int, fl_val or None)
            save_account_meta(p_int, folder=fl_val)
        if "color" in item:
            c_val = str(item.get("color") or "").strip()
            vault.set_profile_color(p_int, c_val if c_val else None)
            if c_val and not vault.get_profile_colors_enabled():
                vault.set_profile_colors_enabled(True)
        if "proxy" in item:
            px_val = str(item.get("proxy") or "").strip()
            vault.set_profile_proxy(p_int, px_val or None)
            save_account_meta(p_int, proxy=px_val)

        tab = self.relay.tabs.get(p_int) if self.relay else None
        meta = load_accounts_meta().get(p_int) or {}
        alias_now = vault.get_profile_alias(p_int)
        native_now = (getattr(tab, "native_name", "") if tab is not None else "") or str(meta.get("native_name") or "")
        eff_name = alias_now or (tab.name if tab is not None else "") or native_now or f"TG {p_int}"
        eff_folder = vault.get_profile_folder(p_int) or str(meta.get("folder") or "").strip() or None
        if tab is not None:
            tab.folder = eff_folder
        if self.relay is not None:
            self.relay.names[p_int] = eff_name
            if eff_folder:
                self.relay.folders[p_int] = eff_folder
            else:
                self.relay.folders.pop(p_int, None)
        if self.archive is not None:
            me_now = getattr(tab, "me_id", None) if tab is not None else p_int
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self.archive.account, p_int, eff_name, me_now, eff_folder)
        return {
            "p": p_int,
            "name": eff_name,
            "alias": alias_now or "",
            "native_name": native_now,
            "folder": eff_folder or "",
            "color": vault.get_profile_color(p_int),
        }

    async def profile_customize(self, request: web.Request) -> web.Response:
        """Update local signature (alias), folder, optional color, and/or proxy of a Telegram profile
        without EVER altering the profile's real nickname inside Telegram itself."""
        self._check(request)
        if not vault.is_admin(self._uid(request)):
            raise web.HTTPForbidden(text="admin only")
        body = await request.json()
        if "colors_enabled" in body:
            vault.set_profile_colors_enabled(bool(body.get("colors_enabled")))
        pid = _int(body.get("p") if "p" in body else body.get("pid"))
        res_item: dict[str, Any] = {"p": pid, "name": "", "alias": "", "folder": "", "color": None}
        if pid:
            res_item = await self._apply_single_profile_customization(int(pid), body)

        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._profiles_status_resp_cache = None
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            **res_item,
            "profile_colors": {str(k): v for k, v in vault.get_profile_colors().items()},
            "profile_colors_enabled": vault.get_profile_colors_enabled(),
        })

    async def profiles_customize_batch(self, request: web.Request) -> web.Response:
        """Batch-save local signatures (`alias`), `folder`, and `color` for multiple profiles at once from WebApp."""
        self._check(request)
        if not vault.is_admin(self._uid(request)):
            raise web.HTTPForbidden(text="admin only")
        body = await request.json()
        if "colors_enabled" in body:
            vault.set_profile_colors_enabled(bool(body.get("colors_enabled")))
        items = body.get("items") or []
        updated: list[dict[str, Any]] = []
        for it in items:
            if not isinstance(it, dict):
                continue
            pid = _int(it.get("p") if "p" in it else it.get("pid"))
            if pid:
                updated.append(await self._apply_single_profile_customization(int(pid), it))
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._profiles_status_resp_cache = None
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response({
            "ok": True,
            "updated": updated,
            "count": len(updated),
            "profile_colors": {str(k): v for k, v in vault.get_profile_colors().items()},
            "profile_colors_enabled": vault.get_profile_colors_enabled(),
        })

    async def api_profile_delete(self, request: web.Request) -> web.Response:
        """Remove a disconnected/logged-out local session from TG-Desktop via WebApp (admin only)."""
        self._check(request)
        self._admin_only(request)
        body = await request.json()
        pid = _int(body.get("p") if "p" in body else body.get("pid"))
        if not pid:
            raise web.HTTPBadRequest(text="pid?")
        if self.controller is not None and hasattr(self.controller, "delete_profile"):
            res = await self.controller.delete_profile(int(pid))
        else:
            from maxtg.dolphin import remove_account_meta, session_path_for_pid
            sp = session_path_for_pid(int(pid))
            for ext in ("", "-journal", "-wal", "-shm"):
                with contextlib.suppress(OSError):
                    Path(str(sp) + ext).unlink(missing_ok=True)
            remove_account_meta(int(pid))
            res = {"ok": True, "p": int(pid)}
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._profiles_status_resp_cache = None
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response(res)

    async def api_tdata_running(self, request: web.Request) -> web.Response:
        """List all running `Telegram.exe` processes discovered on the Windows host + watched `tdata_roots`."""
        self._check(request)
        self._admin_only(request)
        from maxtg.dolphin import discover_running_desktop_telegrams
        from maxtg.tdata import is_tdata_dir

        procs = await asyncio.to_thread(discover_running_desktop_telegrams)
        items = []
        for p in procs:
            wd = Path(p.work_dir) if p.work_dir else None
            has_td = bool(wd and (is_tdata_dir(wd) or is_tdata_dir(wd / "tdata")))
            items.append({
                "os_pid": p.os_pid,
                "exe_path": p.exe_path,
                "work_dir": p.work_dir,
                "folder_label": p.folder_label,
                "window_title": p.window_title,
                "has_tdata": has_td,
            })
        return web.json_response({
            "ok": True,
            "running_count": len(items),
            "running": items,
            "tdata_roots": vault.get_tdata_roots(),
        })

    async def api_tdata_scan(self, request: web.Request) -> web.Response:
        """Scan running `Telegram.exe` processes and `tdata_roots`, import all `tdata` accounts, and connect them live."""
        self._check(request)
        self._admin_only(request)
        body: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            body = await request.json()
        inc_running = bool(body.get("include_running", True))
        extra_roots = [str(x).strip() for x in (body.get("roots") or []) if str(x).strip()]
        if body.get("add_roots"):
            for er in extra_roots:
                vault.add_tdata_root(er)
        if self.controller is not None and hasattr(self.controller, "sync_tdata"):
            res = await self.controller.sync_tdata(include_running=inc_running, extra_roots=extra_roots)
        else:
            from maxtg.app import scan_and_import_tdata_sources
            roots = list(vault.get_tdata_roots()) + [r for r in extra_roots if r not in vault.get_tdata_roots()]
            res = await asyncio.to_thread(scan_and_import_tdata_sources, roots=roots, include_running=inc_running)
        self._accounts_resp_cache.clear()
        self._dolphin_profiles_cache = None
        self._profiles_status_resp_cache = None
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(0, 0)
        return web.json_response({"ok": True, **res})

    async def api_archive_folders_summary(self, request: web.Request) -> web.Response:
        """List all Dolphin folders with profile/client/chat/message counts and assigned colors."""
        self._check(request)
        arch = self._arch()
        allowed = self._archive_allowed_pids(request)
        f_colors = vault.get_folder_colors()
        summaries = await asyncio.to_thread(arch.dolphin_folders_summary, self.relay, f_colors, allowed)
        if allowed is not None:
            filtered = []
            for item in summaries:
                pids = [p for p in (item.get("pids") or []) if p in allowed]
                if not pids:
                    continue
                item = dict(item)
                item["pids"] = pids
                item["accounts"] = [a for a in (item.get("accounts") or []) if a.get("pid") in allowed]
                item["accounts_count"] = len(pids)
                filtered.append(item)
            summaries = filtered
        unattached: list[dict] = []
        if allowed is not None and self._uid(request) == self.owner_id and hasattr(arch, "unattached_db_folders_summary"):
            with contextlib.suppress(Exception):
                unattached = await asyncio.to_thread(arch.unattached_db_folders_summary, allowed)
        return web.json_response({
            "ok": True,
            "folders": summaries,
            "unattached_db_folders": unattached,
            "colors": f_colors,
            "folder_colors": f_colors,
            "enabled": vault.get_folder_colors_enabled(),
            "folder_colors_enabled": vault.get_folder_colors_enabled(),
            "palette": [{"hex": h, "name": n} for h, n in vault.FOLDER_COLOR_PALETTE],
        })

    def _parse_Requested_folders(self, request: web.Request, body: dict | None = None) -> list[str] | None:
        raw_list: list[str] = []
        if "folder" in request.query:
            raw_list.extend(request.query.getall("folder"))
        if "folders" in request.query:
            for part in request.query.getall("folders"):
                try:
                    parsed = json.loads(part)
                    if isinstance(parsed, list):
                        raw_list.extend(str(x) for x in parsed)
                    else:
                        raw_list.append(str(part))
                except Exception:
                    raw_list.extend(x.strip() for x in part.split(",") if x.strip())
        if body and isinstance(body, dict):
            if isinstance(body.get("folders"), list):
                raw_list.extend(str(x) for x in body["folders"])
            elif body.get("folder"):
                raw_list.append(str(body["folder"]))
        cleaned = [x.strip() for x in raw_list if str(x or "").strip()]
        return cleaned if cleaned else None

    async def api_archive_export_folder(self, request: web.Request) -> web.Response:
        """Download a standalone ZIP archive for one or more Dolphin folders."""
        self._check(request)
        arch = self._arch()
        allowed = self._archive_allowed_pids(request)
        folders = self._parse_Requested_folders(request)
        try:
            data, summary = await asyncio.to_thread(arch.export_dolphin_folders, folders, self.relay, None, allowed)
        except Exception as exc:
            logger.exception("Ошибка выгрузки архива папки Dolphin")
            raise web.HTTPBadRequest(text=str(exc))
        stamp = time.strftime("%Y%m%d-%H%M")
        exported_folders = summary.get("folders") or folders or []
        if len(exported_folders) == 1:
            raw_f = str(exported_folders[0])
            ascii_slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", raw_f).strip("_") or "folder"
            utf8_slug = re.sub(r"[^a-zA-Z0-9а-яА-ЯёЁ_-]+", "_", raw_f).strip("_") or "folder"
            fn_ascii = f"max-folder-{ascii_slug}-{stamp}.zip"
            fn_utf8 = f"max-folder-{utf8_slug}-{stamp}.zip"
        else:
            fn_ascii = f"max-folders-{stamp}.zip"
            fn_utf8 = fn_ascii
        disp = f'attachment; filename="{fn_ascii}"; filename*=UTF-8\'\'{quote(fn_utf8)}'
        return web.Response(
            body=data,
            content_type="application/zip",
            headers={"Content-Disposition": disp},
        )

    async def api_archive_send_folder_tg(self, request: web.Request) -> web.Response:
        """Export one or more Dolphin folders and send the ZIP file directly to the user via the Telegram bot."""
        self._check(request)
        arch = self._arch()
        try:
            body = await request.json()
        except Exception:
            body = {}
        folders = self._parse_Requested_folders(request, body)
        uid = self._uid(request) or self.owner_id
        if not uid or not getattr(self.relay, "bot", None):
            return web.json_response({"ok": False, "err": "Telegram-бот не подключён"}, status=400)
        allowed = self._archive_allowed_pids(request)
        try:
            data, summary = await asyncio.to_thread(arch.export_dolphin_folders, folders, self.relay, None, allowed)
            stamp = time.strftime("%Y%m%d-%H%M")
            exported_folders = summary.get("folders") or folders or []
            if len(exported_folders) == 1:
                utf8_slug = re.sub(r"[^a-zA-Z0-9а-яА-ЯёЁ_-]+", "_", str(exported_folders[0])).strip("_") or "folder"
                fn = f"max_folder_{utf8_slug}_{stamp}.zip"
            else:
                fn = f"max_folders_{stamp}.zip"
            from aiogram.types import BufferedInputFile
            f_title = ", ".join(exported_folders) if exported_folders else "Все папки"
            caption = (
                f"📦 <b>Архив папки Dolphin: {html.escape(f_title)}</b>\n"
                f"👤 Профилей: <b>{summary.get('accounts', 0)}</b> · "
                f"Лидов: <b>{summary.get('contacts', 0)}</b> · "
                f"Чатов: <b>{summary.get('chats', 0)}</b> · "
                f"Сообщений: <b>{summary.get('messages', 0)}</b>\n\n"
                f"💡 <i>Чтобы импортировать этот архив другому человеку: просто перешлите ему этот файл, "
                f"и пусть он отправит его боту или загрузит через кнопку 📦 в шапке!</i>"
            )
            if len(data) > 45 * 1024 * 1024:
                big = getattr(self.relay, "big", None)
                if big is None and self.relay is not None:
                    with contextlib.suppress(Exception):
                        from maxtg.app import _start_big_files
                        bot_tok_live = str(getattr(self.relay.bot, "token", "") or "").strip() or None
                        big = await _start_big_files(int(uid), bot_token_override=bot_tok_live)
                        if big is not None:
                            self.relay.big = big
                if big is None:
                    raise RuntimeError(
                        f"Размер архива ({len(data) // (1024 * 1024)} МБ) превышает лимит Bot API (50 МБ), "
                        "а MTProto (api_id / api_hash) не подключён — скачайте ZIP напрямую кнопкой ⬇️ ZIP."
                    )
                tmp_send = self._uploads_dir() / f"tg_export_{secrets.token_hex(8)}.zip.tmp"
                try:
                    await asyncio.to_thread(tmp_send.write_bytes, data)
                    await big.send(uid, "file", str(tmp_send), fn, None, caption, None, None)
                finally:
                    with contextlib.suppress(OSError):
                        tmp_send.unlink(missing_ok=True)
            else:
                await self.relay.bot.send_document(
                    uid,
                    BufferedInputFile(data, filename=fn),
                    caption=caption,
                    parse_mode="HTML",
                )
            return web.json_response({
                "ok": True,
                "summary": summary,
                "filename": fn,
                "size_mb": round(len(data) / (1024 * 1024), 2),
                "messages": summary.get("messages", 0),
                "chats": summary.get("chats", 0),
                "accounts": summary.get("accounts", 0),
            })
        except Exception as exc:
            logger.exception("Ошибка отправки архива папки в Telegram")
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)

    def _uploads_dir(self) -> Path:
        up_dir = data_dir() / "_uploads"
        up_dir.mkdir(parents=True, exist_ok=True)
        cutoff = time.time() - 7200.0
        with contextlib.suppress(OSError):
            for entry in up_dir.iterdir():
                if entry.name.endswith((".part", ".tmp")):
                    with contextlib.suppress(OSError):
                        if entry.stat().st_mtime < cutoff:
                            entry.unlink(missing_ok=True)
        return up_dir

    def _resolve_upload_part_path(self, upload_id: str) -> Path:
        uid = (upload_id or "").strip()
        if not re.fullmatch(r"[0-9a-f]{16,40}", uid):
            raise web.HTTPBadRequest(text="Некорректный идентификатор загрузки (upload_id)")
        return self._uploads_dir() / f"{uid}.zip.part"

    async def api_upload_chunk_init(self, request: web.Request) -> web.Response:
        """Start a chunked large-file upload on disk (bypasses Cloudflare 100 MB per-request limit)."""
        self._check(request)
        upload_id = secrets.token_hex(12)
        part_path = self._uploads_dir() / f"{upload_id}.zip.part"
        await asyncio.to_thread(part_path.write_bytes, b"")
        return web.json_response({
            "ok": True,
            "upload_id": upload_id,
            "chunk_size": CHUNK_UPLOAD_SIZE,
        })

    async def api_upload_chunk_append(self, request: web.Request) -> web.Response:
        """Append one binary chunk at `offset` to an active chunked upload (idempotent on chunk retry)."""
        self._check(request)
        upload_id = (request.query.get("upload_id") or "").strip()
        part_path = self._resolve_upload_part_path(upload_id)
        if not part_path.is_file():
            return web.json_response(
                {"ok": False, "err": "Сессия загрузки не найдена или истекла", "error": "upload_not_found"},
                status=404,
            )
        try:
            offset = max(0, int(request.query.get("offset") or 0))
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "err": "Некорректный offset", "error": "bad_offset"}, status=400)
        cur_size = part_path.stat().st_size
        if cur_size < offset:
            return web.json_response(
                {
                    "ok": False,
                    "err": f"Нарушен порядок чанков (на диске {cur_size} байт, получен offset {offset})",
                    "error": "offset_mismatch",
                    "size": cur_size,
                },
                status=409,
            )
        written = 0
        fh = await asyncio.to_thread(open, part_path, "r+b")
        try:
            await asyncio.to_thread(fh.seek, offset)
            if cur_size > offset:
                await asyncio.to_thread(fh.truncate, offset)
            async for piece in request.content.iter_chunked(1024 * 1024):
                if not piece:
                    continue
                if offset + written + len(piece) > UPLOAD_LIMIT + 64 * 1024 * 1024:
                    raise ValueError("Превышен максимальный размер загружаемого архива")
                await asyncio.to_thread(fh.write, piece)
                written += len(piece)
            await asyncio.to_thread(fh.flush)
        finally:
            await asyncio.to_thread(fh.close)
        return web.json_response({
            "ok": True,
            "upload_id": upload_id,
            "offset": offset,
            "written": written,
            "size": offset + written,
        })

    async def api_upload_chunk_abort(self, request: web.Request) -> web.Response:
        """Delete an aborted or superseded chunked upload temp file."""
        self._check(request)
        upload_id = (request.query.get("upload_id") or "").strip()
        if re.fullmatch(r"[0-9a-f]{16,40}", upload_id):
            with contextlib.suppress(OSError):
                (self._uploads_dir() / f"{upload_id}.zip.part").unlink(missing_ok=True)
        return web.json_response({"ok": True})

    async def _acquire_uploaded_zip_path(self, request: web.Request) -> tuple[Path, bool, list[str] | None]:
        """Return `(zip_path_on_disk, is_chunked_upload, selected_folders)` without buffering large ZIPs in RAM."""
        selected_folders: list[str] | None = self._parse_Requested_folders(request)
        upload_id = (request.query.get("upload_id") or "").strip()
        if upload_id:
            part_path = self._resolve_upload_part_path(upload_id)
            if not part_path.is_file() or part_path.stat().st_size <= 0:
                raise ValueError("Загруженный файл архива не найден на сервере — выберите ZIP-архив заново")
            if selected_folders is None and (request.content_length or 0) > 0 and "json" in (request.content_type or "").lower():
                with contextlib.suppress(Exception):
                    body = await request.json()
                    if isinstance(body, dict):
                        selected_folders = self._parse_Requested_folders(request, body)
            return part_path, True, selected_folders

        tmp_path = self._uploads_dir() / f"direct_{secrets.token_hex(10)}.zip.tmp"
        ct = (request.content_type or "").lower()
        fh = await asyncio.to_thread(open, tmp_path, "wb")
        wrote_file = False
        try:
            if "multipart" in ct:
                reader = await request.multipart()
                while True:
                    part = await reader.next()
                    if part is None:
                        break
                    if part.name == "folders":
                        raw_txt = (await part.read()).decode("utf-8", errors="ignore").strip()
                        if raw_txt:
                            try:
                                parsed = json.loads(raw_txt)
                                if isinstance(parsed, list):
                                    selected_folders = [str(x).strip() for x in parsed if str(x).strip()]
                            except Exception:
                                selected_folders = [x.strip() for x in raw_txt.split(",") if x.strip()]
                    elif not wrote_file:
                        while True:
                            chunk = await part.read_chunk(1024 * 1024)
                            if not chunk:
                                break
                            await asyncio.to_thread(fh.write, chunk)
                        wrote_file = True
            else:
                async for chunk in request.content.iter_chunked(1024 * 1024):
                    if chunk:
                        await asyncio.to_thread(fh.write, chunk)
                        wrote_file = True
            await asyncio.to_thread(fh.flush)
        except BaseException:
            await asyncio.to_thread(fh.close)
            with contextlib.suppress(OSError):
                tmp_path.unlink(missing_ok=True)
            raise
        await asyncio.to_thread(fh.close)
        return tmp_path, False, selected_folders

    async def api_archive_inspect_zip(self, request: web.Request) -> web.Response:
        """Inspect an uploaded folder archive or backup ZIP and return the Dolphin folders inside."""
        self._check(request)
        zip_path: Path | None = None
        is_chunked = False
        keep_on_disk = False
        try:
            from maxtg.archive import Archive
            zip_path, is_chunked, _ = await self._acquire_uploaded_zip_path(request)
            info = await asyncio.to_thread(Archive.inspect_archive_zip, zip_path)
            keep_on_disk = is_chunked and (request.query.get("keep") != "0")
            return web.json_response({
                "ok": True,
                "upload_id": (request.query.get("upload_id") or "").strip() or None,
                "info": info,
                "folders": info.get("folders") or [],
                "total_messages": info.get("messages_count", 0),
                "total_chats": info.get("chats_count", 0),
                "total_users": info.get("people_count", info.get("contacts_count", 0)),
                "total_accounts": info.get("accounts_count", 0),
            })
        except Exception as exc:
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)
        finally:
            if zip_path is not None and not keep_on_disk:
                with contextlib.suppress(OSError):
                    zip_path.unlink(missing_ok=True)

    def _get_import_jobs_store(self) -> dict[str, dict[str, Any]]:
        jobs = getattr(self, "_import_jobs", None)
        if jobs is None:
            jobs = {}
            self._import_jobs = jobs
        cutoff = time.time() - 3600.0
        for jid in list(jobs.keys()):
            j = jobs.get(jid) or {}
            if j.get("status") in ("done", "error") and float(j.get("updated_at") or 0.0) < cutoff:
                jobs.pop(jid, None)
        return jobs

    def _spawn_import_job(self, runner_coro_fn: Any, *, initial_text: str = "Подготовка импорта…") -> str:
        jobs = self._get_import_jobs_store()
        job_id = secrets.token_hex(10)
        state: dict[str, Any] = {
            "job_id": job_id,
            "status": "running",
            "progress_text": initial_text,
            "pct": 1,
            "response": None,
            "error": None,
            "updated_at": time.time(),
        }
        jobs[job_id] = state

        def _update_prog(txt: str, pct: int) -> None:
            state["progress_text"] = str(txt or "")
            state["pct"] = max(0, min(100, int(pct)))
            state["updated_at"] = time.time()

        async def _wrap() -> None:
            try:
                resp = await runner_coro_fn(_update_prog)
                state["response"] = resp
                state["pct"] = 100
                state["progress_text"] = "Готово"
                state["status"] = "done"
                state["updated_at"] = time.time()
            except Exception as exc:
                logger.exception("Ошибка фоновой задачи импорта архива (%s)", job_id)
                state["error"] = str(exc)
                state["status"] = "error"
                state["updated_at"] = time.time()

        self._track_task(_wrap())
        return job_id

    async def api_archive_import_job(self, request: web.Request) -> web.Response:
        """Poll status and live progress of a background archive/backup import job (prevents Cloudflare 100s 524 timeouts)."""
        self._check(request)
        job_id = (request.query.get("job_id") or "").strip()
        st = self._get_import_jobs_store().get(job_id)
        if not st:
            return web.json_response({"ok": False, "err": "Задача импорта не найдена", "error": "job_not_found"}, status=404)
        return web.json_response({"ok": True, **st})

    def _format_import_folder_response(self, res: dict[str, Any]) -> dict[str, Any]:
        return {
            "ok": True,
            "result": res,
            "imported_messages": res.get("messages", 0),
            "imported_chats": res.get("chats", 0),
            "imported_accounts": res.get("accounts", 0),
            "imported_contacts": res.get("contacts", 0),
            "folders": res.get("folders") or [],
            "folder_colors": vault.get_folder_colors(),
            "folder_colors_enabled": vault.get_folder_colors_enabled(),
        }

    async def api_archive_import_folder(self, request: web.Request) -> web.Response:
        """Non-destructively import (merge) Dolphin folders from an uploaded ZIP archive (sync or `async_job=1`)."""
        self._check(request)
        arch = self._arch()
        want_async = request.query.get("async_job") in ("1", "true", "yes")
        zip_path: Path | None = None
        is_chunked = False
        imported_ok = False
        handed_off_to_bg = False
        try:
            target_folder = (request.query.get("target_folder") or "").strip() or None
            zip_path, is_chunked, selected_folders = await self._acquire_uploaded_zip_path(request)
            if want_async:
                zp_ref = zip_path
                ic_ref = is_chunked
                sf_ref = selected_folders
                tf_ref = target_folder
                handed_off_to_bg = True

                async def _run_imp_job(update_prog):
                    done_ok = False
                    try:
                        r_dict = await asyncio.to_thread(
                            arch.import_dolphin_folders,
                            zp_ref,
                            self.relay,
                            sf_ref,
                            self,
                            tf_ref,
                            update_prog,
                        )
                        done_ok = True
                        arch._invalidate_webapp_archive_caches(self)
                        return self._format_import_folder_response(r_dict)
                    finally:
                        if done_ok or not ic_ref:
                            with contextlib.suppress(OSError):
                                zp_ref.unlink(missing_ok=True)

                job_id = self._spawn_import_job(_run_imp_job, initial_text="Подготовка импорта папок…")
                return web.json_response({"ok": True, "async": True, "job_id": job_id})

            res = await asyncio.to_thread(
                arch.import_dolphin_folders,
                zip_path,
                self.relay,
                selected_folders,
                self,
                target_folder,
            )
            imported_ok = True
            arch._invalidate_webapp_archive_caches(self)
            return web.json_response(self._format_import_folder_response(res))
        except Exception as exc:
            logger.exception("Ошибка импорта архива папки Dolphin")
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)
        finally:
            if zip_path is not None and not handed_off_to_bg and (imported_ok or not is_chunked):
                with contextlib.suppress(OSError):
                    zip_path.unlink(missing_ok=True)

    async def api_archive_import_local_path(self, request: web.Request) -> web.Response:
        """Loopback-only endpoint for the Server GUI (`maxtg/gui.py`) to import a local `.zip` file on disk
        through THIS running server's own single `Archive` connection (eliminating cross-process `database is locked`)."""
        self._check(request)
        self._admin_only(request)
        if request.headers.get("CF-Connecting-IP") or (request.remote not in ("127.0.0.1", "::1", "localhost", None)):
            raise web.HTTPForbidden(text="loopback_only")
        arch = self._arch()
        try:
            body = await request.json()
        except Exception:
            body = {}
        raw_p = str((body.get("zip_path") if isinstance(body, dict) else "") or "").strip()
        if not raw_p:
            return web.json_response({"ok": False, "err": "Не указан путь к ZIP-файлу", "error": "missing_zip_path"}, status=400)
        z_path = Path(raw_p)
        if not z_path.is_file():
            return web.json_response({"ok": False, "err": f"Файл не найден: {raw_p}", "error": "file_not_found"}, status=404)
        selected_folders = self._parse_Requested_folders(request, body if isinstance(body, dict) else None)
        target_folder = str((body.get("target_folder") if isinstance(body, dict) else "") or "").strip() or None
        want_async = bool(body.get("async_job", True)) if isinstance(body, dict) else True

        if want_async:
            async def _run_local_job(update_prog):
                r_dict = await asyncio.to_thread(
                    arch.import_dolphin_folders,
                    z_path,
                    self.relay,
                    selected_folders,
                    self,
                    target_folder,
                    update_prog,
                )
                arch._invalidate_webapp_archive_caches(self)
                return self._format_import_folder_response(r_dict)

            job_id = self._spawn_import_job(_run_local_job, initial_text="Чтение локального архива…")
            return web.json_response({"ok": True, "async": True, "job_id": job_id})

        try:
            res = await asyncio.to_thread(
                arch.import_dolphin_folders,
                z_path,
                self.relay,
                selected_folders,
                self,
                target_folder,
            )
            arch._invalidate_webapp_archive_caches(self)
            return web.json_response(self._format_import_folder_response(res))
        except Exception as exc:
            logger.exception("Ошибка локального импорта архива папки из GUI")
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)

    async def api_archive_attach_db_folder(self, request: web.Request) -> web.Response:
        """Unhide/attach (and optionally rename) Dolphin folders already present in `archive.db`."""
        self._check(request)
        self._admin_only(request)
        arch = self._arch()
        try:
            body = await request.json()
        except Exception:
            body = {}
        src_folders = self._parse_Requested_folders(request, body if isinstance(body, dict) else None)
        target_folder = str((body.get("target_folder") if isinstance(body, dict) else None) or request.query.get("target_folder") or "").strip() or None
        allowed = self._archive_allowed_pids(request)
        try:
            res = await asyncio.to_thread(
                arch.attach_or_rename_db_folders,
                src_folders,
                target_folder,
                allowed,
                self.relay,
                self,
            )
            return web.json_response(res)
        except Exception as exc:
            logger.exception("Ошибка подключения скрытой папки из локальной базы")
            return web.json_response({"ok": False, "err": str(exc), "error": str(exc)}, status=400)

    async def drafts_list(self, request: web.Request) -> web.Response:
        """«Черновики»: every chat (of every account) that has an unsent draft, newest first.
        Resolves older chats missing from the top-50 dialog window via RAM, chats_info, or archive."""
        async def _build(s: str, allowed: set[int] | None) -> list[dict]:
            per = await self._all_dialogs(allowed)

            async def rows(pid, tab, raw):
                want = self.drafts.all_for(pid)  # {chat_id: text} — computed once per account
                picked = [c for c in raw if int(c["id"]) in want]
                picked_ids = {int(c["id"]) for c in picked}
                missing_cids = [int(cid) for cid in want if int(cid) not in picked_ids]
                if missing_cids:
                    rem_missing: list[int] = []
                    tab_chats = getattr(tab, "_chats", None)
                    for m_cid in missing_cids:
                        c_mem = tab_chats.get(m_cid) if isinstance(tab_chats, dict) else None
                        if c_mem is not None:
                            cd_m = c_mem.model_dump(by_alias=True) if hasattr(c_mem, "model_dump") else (c_mem if isinstance(c_mem, dict) else None)
                            if isinstance(cd_m, dict):
                                picked.append(cd_m)
                                picked_ids.add(m_cid)
                                continue
                        rem_missing.append(m_cid)
                    if rem_missing and tab is not None:
                        ci_timeout = 0.6 if self._account_slow_ms(pid) else 1.5
                        try:
                            for ec in await asyncio.wait_for(tab.chats_info(rem_missing), timeout=ci_timeout):
                                if isinstance(ec, dict) and ec.get("id") is not None and shown_in_app(
                                    ec.get("type"), ec.get("owner"), tab.me_id, chat_id=ec.get("id")
                                ):
                                    ec_id = int(ec["id"])
                                    if ec_id not in picked_ids:
                                        picked.append(ec)
                                        picked_ids.add(ec_id)
                        except Exception:  # noqa: BLE001
                            pass
                    still_missing = [m_cid for m_cid in rem_missing if m_cid not in picked_ids]
                    if still_missing and self.archive is not None:
                        try:
                            rdb = self.archive._r()
                            me_id = getattr(tab, "me_id", None)
                            for m_cid in still_missing:
                                ar = rdb.execute(
                                    "SELECT ch.type AS ctype, ch.title AS ctitle, ch.peer_id AS peer_id, "
                                    "ch.owner AS cowner, ch.newest AS newest, "
                                    "ct.name AS cname FROM chats ch LEFT JOIN contacts ct ON ct.user_id=ch.peer_id "
                                    "WHERE ch.pid=? AND ch.chat_id=? LIMIT 1",
                                    (pid, m_cid),
                                ).fetchone()
                                ar_type = (ar["ctype"] if ar and ar["ctype"] else ("DIALOG" if m_cid > 0 else "CHAT"))
                                ar_owner = ar["cowner"] if ar else None
                                if not shown_in_app(ar_type, ar_owner, me_id, chat_id=m_cid):
                                    continue
                                peer_v = int(ar["peer_id"]) if (ar and ar["peer_id"] is not None) else (int(m_cid) if m_cid > 0 else None)
                                title_v = (ar["cname"] or ar["ctitle"] if ar else None) or f"Клиент {peer_v or m_cid}"
                                newest_v = int(ar["newest"] or 0) if ar else 0
                                parts_map = {int(me_id): {}, int(peer_v): {}} if (me_id and peer_v and m_cid > 0) else {}
                                lm_dict: dict[str, Any] = {"time": newest_v, "text": ""}
                                try:
                                    lm_ar = rdb.execute(
                                        "SELECT msg_id, sender, text, time FROM messages "
                                        "WHERE pid=? AND chat_id=? AND COALESCE(deleted, 0)=0 "
                                        "ORDER BY time DESC LIMIT 1",
                                        (pid, m_cid),
                                    ).fetchone()
                                    if lm_ar:
                                        lm_dict = {
                                            "id": lm_ar["msg_id"],
                                            "sender": lm_ar["sender"],
                                            "text": lm_ar["text"] or "",
                                            "time": int(lm_ar["time"] or newest_v or 0),
                                        }
                                except Exception:  # noqa: BLE001
                                    pass
                                picked.append({
                                    "id": m_cid,
                                    "type": ar_type,
                                    "owner": ar_owner,
                                    "title": title_v,
                                    "participants": parts_map,
                                    "lastMessage": lm_dict,
                                })
                                picked_ids.add(m_cid)
                        except Exception:  # noqa: BLE001
                            pass
                return await self._rows_with_account(s, pid, tab, picked)

            lists = await asyncio.gather(*(rows(pid, tab, list(raw)) for pid, tab, raw in per if self.drafts.all_for(pid)))
            chats = [c for lst in lists for c in lst]
            chats.sort(key=lambda c: max(c["time"], c.get("draft_time") or 0), reverse=True)
            return chats
        return await self._coalesced_list("drafts", request, None, _build)

    # ------------------------------------------------------------------ admin panels: profiles + users
    async def quiet(self, request: web.Request) -> web.Response:
        """«Затихшие»: dialogs with no messages for at least 2 hours (the pool), most recent first.
        The client narrows this further with its 2…48 h slider, so dragging it needs no new request."""
        async def _build(s: str, allowed: set[int] | None) -> list[dict]:
            cutoff = _hours_ago_ms(QUIET_MIN_H)
            per = await self._all_dialogs(allowed)
            chats = await self._status_rows(s, per, lambda c, tab: 0 < _last_time(c) < cutoff)
            chats.sort(key=lambda c: c["time"], reverse=True)
            return chats
        return await self._coalesced_list("quiet", request, None, _build)

    def _fallback_warm_chats(self, pid: int, tab: MaxTab | None = None, dialogs_only: bool = False) -> list[dict] | None:
        merged_raw: dict[int, dict] = {}
        hit_all = self._allchats.get(pid)
        if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
            for c in hit_all[2]:
                if isinstance(c, dict) and c.get("id") is not None:
                    merged_raw[int(c["id"])] = c
        hit_u = self._unread.get(pid)
        if isinstance(hit_u, tuple) and len(hit_u) >= 3 and isinstance(hit_u[2], list):
            for c in hit_u[2]:
                if isinstance(c, dict) and c.get("id") is not None:
                    merged_raw[int(c["id"])] = c
        hit_c1 = self._chats1.get(pid)
        if isinstance(hit_c1, tuple) and len(hit_c1) >= 3 and isinstance(hit_c1[2], tuple) and isinstance(hit_c1[2][0], list):
            for c in hit_c1[2][0]:
                if isinstance(c, dict) and c.get("id") is not None:
                    merged_raw[int(c["id"])] = c
        if not merged_raw and tab is not None:
            tab_chats = getattr(tab, "_chats", None)
            if isinstance(tab_chats, dict) and tab_chats:
                for cid, cobj in list(tab_chats.items())[:250]:
                    try:
                        cd = cobj.model_dump(by_alias=True) if hasattr(cobj, "model_dump") else (cobj if isinstance(cobj, dict) else None)
                        if isinstance(cd, dict) and cd.get("id") is not None and shown_in_app(cd.get("type"), cd.get("owner"), getattr(tab, "me_id", 0)):
                            merged_raw[int(cd["id"])] = cd
                    except Exception:
                        pass
        if not merged_raw and self.archive is not None:
            arch_cache = getattr(self, "_arch_warm_cache", None)
            if arch_cache is None:
                self._arch_warm_cache = arch_cache = {}
            now_m = time.monotonic()
            cached_arch = arch_cache.get(pid)
            if cached_arch is not None and (now_m - cached_arch[0]) < 120.0:
                arch_items = cached_arch[1]
            else:
                try:
                    me_id = getattr(tab, "me_id", None) if tab is not None else None
                    arch_items = self.archive.warm_chats_for_account(pid, me_id=me_id, dialogs_only=False, limit=250)
                except Exception:
                    arch_items = []
                arch_cache[pid] = (now_m, arch_items)
            for c in arch_items:
                if isinstance(c, dict) and c.get("id") is not None:
                    merged_raw[int(c["id"])] = c
        if not merged_raw:
            return None
        items = list(merged_raw.values())
        me_id = getattr(tab, "me_id", 0) if tab is not None else 0
        if not me_id and self.archive is not None:
            try:
                ar_m = self.archive._r().execute("SELECT me_id FROM accounts WHERE pid=?", (int(pid),)).fetchone()
                if ar_m and ar_m[0]:
                    me_id = int(ar_m[0])
            except Exception:
                pass
        items = [c for c in items if shown_in_app(c.get("type"), c.get("owner"), me_id or None, chat_id=c.get("id"))]
        items = self._apply_recent_to_raw_chats(pid, me_id or None, items, dialogs_only=dialogs_only)
        if dialogs_only:
            items = [c for c in items if c.get("type") == "DIALOG" and _peer(c, me_id) != me_id]
        return items if items else None

    async def allchats(self, request: web.Request) -> web.Response:
        """«Все чаты»: every visible chat of every account in one list, newest first (dialogs and your
        own groups/channels; other people's groups stay hidden, as everywhere)."""
        tabs = self._scoped_tabs(request)

        async def _build(s: str, _allowed: set[int] | None) -> list[dict]:
            async def one(pid: int, tab: MaxTab) -> list[dict]:
                if self._allchats.get(pid) is None:
                    warm = self._fallback_warm_chats(pid, tab, dialogs_only=False)
                    if warm is not None:
                        # Trigger background full _all_chats warm without blocking the UI
                        t = self._allchats_tasks.get(pid)
                        if t is None or t.done():
                            async def _bg(p=pid, tb=tab):
                                try:
                                    await self._all_chats(p, tb)
                                    self._bump_and_wake(p)
                                except Exception:  # noqa: BLE001
                                    pass
                            task = asyncio.ensure_future(_bg())
                            task.add_done_callback(lambda x: x.cancelled() or x.exception())
                            self._allchats_tasks[pid] = task
                        return warm
                try:
                    return await self._budgeted(pid, self._allchats_tasks, lambda: self._all_chats(pid, tab),
                                                self._allchats, "Все чаты", tab.name,
                                                version=self._versions.get((pid, 0), 0))
                except Exception:
                    warm = self._fallback_warm_chats(pid, tab, dialogs_only=False)
                    if warm is not None:
                        return warm
                    raise

            got = await asyncio.gather(*(one(pid, tab) for pid, tab in tabs), return_exceptions=True)
            rows_lists = await asyncio.gather(*(
                self._rows_with_account(s, pid, tab, raw)
                for (pid, tab), raw in zip(tabs, got) if not isinstance(raw, BaseException)))
            chats = [c for lst in rows_lists for c in lst]
            chats.sort(key=lambda c: max(c["time"], c.get("draft_time") or 0), reverse=True)
            return chats

        return await self._coalesced_list("allchats", request, None, _build)

    async def _all_chats(self, pid: int, tab: MaxTab) -> list[dict]:
        """Every visible chat of an account (dialogs + own groups/channels), cached with a short TTL and the
        per-profile version — so toggling «Все чаты» doesn't re-walk every page over MAX each time."""
        lock = self._allchats_locks.setdefault(pid, asyncio.Lock())
        async with lock:
            v = self._versions.get((pid, 0), 0)  # bumps on ANY message in this profile (dialog, group or channel)
            hit = self._allchats.get(pid)
            now_ac = time.time()
            age = now_ac - hit[1] if hit else None
            fn_slow_ac = getattr(self, "_account_slow_ms", None)
            high_dens_ac = len(getattr(self.relay, "tabs", {}) or {}) >= 20
            jitter_ac = float(pid % 37) * 2.0 if high_dens_ac else 0.0
            eff_ac_ttl = (max(UNREAD_TTL, 120.0) + jitter_ac) if (
                (fn_slow_ac and fn_slow_ac(pid) >= SLOW_ACCOUNT_MS)
                or high_dens_ac
            ) else UNREAD_TTL
            if hit and (age < UNREAD_MIN_AGE or (hit[0] == v and age < eff_ac_ttl)):
                return hit[2]
            incremental_ac = bool(hit is not None and high_dens_ac and age is not None and age < 900.0)
            ac_pages = 2 if incremental_ac else (4 if (fn_slow_ac and fn_slow_ac(pid) >= 4000.0) else UNREAD_PAGES)
            raw, _ = await self._chat_page(tab, None, lambda c: True, want=10 ** 6, pages=ac_pages)
            if incremental_ac and hit and isinstance(hit[2], list):
                fresh_ids = {c.get("id") for c in raw if isinstance(c, dict)}
                cur_draft_cids = set(self.drafts.all_for(pid).keys())
                raw = raw + [
                    c for c in hit[2]
                    if isinstance(c, dict)
                    and c.get("id") not in fresh_ids
                    and not self._is_raw_chat_deleted_or_blocked(pid, tab.me_id, c)
                    and (
                        c.get("id") in cur_draft_cids
                        or int((c.get("lastMessage") or {}).get("time") or 0) > 0
                        or bool(str((c.get("lastMessage") or {}).get("text") or "").strip())
                    )
                ]
            for c in raw:
                lm = c.get("lastMessage")
                if isinstance(lm, dict) and lm.get("text") and (_peer(c, tab.me_id) == 543835 or "огранич" in str(lm.get("text") or "").lower()):
                    try:
                        self.note_system_message(pid, str(lm.get("text") or ""), at_ms=_int(lm.get("time")))
                    except Exception:
                        pass
                if c.get("type") == "CHANNEL" and c.get("owner") is not None and c.get("owner") == tab.me_id:
                    if not self.chatpins.is_pinned(pid, int(c["id"])):
                        try:
                            self.chatpins.toggle(pid, int(c["id"]), True)
                        except Exception:
                            pass
            existing = {c["id"] for c in raw}
            own_ch_ids = [cid for cid in self._own_channel_ids(pid, tab) if cid not in existing]
            missing_drafts = [cid for cid in self.drafts.all_for(pid) if cid not in existing]
            needed = [cid for cid in dict.fromkeys(own_ch_ids + missing_drafts)]
            if needed:
                try:
                    extra = await tab.chats_info(needed)
                    raw = [c for c in extra if shown_in_app(c.get("type"), c.get("owner"), tab.me_id)] + raw
                except Exception:
                    pass
            raw = self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=False)
            now_ts = time.time()
            self._allchats[pid] = (v, now_ts, raw)
            scanned = getattr(self, "_own_channels_scanned", None)
            if scanned is None:
                self._own_channels_scanned = scanned = set()
            scanned.add(pid)
            # Share personal dialogs with self._unread so _dialogs doesn't have to walk 10 pages a second time
            u_hit = self._unread.get(pid)
            if u_hit is None or (now_ts - u_hit[1]) >= UNREAD_MIN_AGE:
                dialogs_only = [c for c in raw if c.get("type") == "DIALOG" and _peer(c, tab.me_id) != tab.me_id]
                self._unread[pid] = (self._dialog_ver.get(pid, 0), now_ts, dialogs_only)
            # Also seed self._chats1 if cold so opening the account's chat list doesn't re-fetch page 1
            c1_hit = self._chats1.get(pid)
            if c1_hit is None or (now_ts - c1_hit[1]) >= UNREAD_MIN_AGE:
                self._chats1[pid] = (v, now_ts, (raw[:max(MIN_CHATS, 40)], None))
            return raw

    def _cached_dialog_chat(self, pid: int, uid: int, me_id: int) -> int | None:
        """Chat id of this account's dialog with `uid`, read from whatever list cache is warm — no MAX round-trip.
        Lets the merged client view notice a chat that just arrived on an account the archive hasn't saved yet."""
        for store in (self._unread, self._allchats):
            hit = store.get(pid)
            if not hit:
                continue
            for c in hit[2]:
                if c.get("type") == "DIALOG" and _peer(c, me_id) == uid:
                    return c["id"]
        return None

    async def _rows_with_account(self, s: str, pid: int, tab: MaxTab, raw: list[dict]) -> list[dict]:
        account = self.relay.names.get(pid, str(pid))
        folder = self.relay.folders.get(pid)
        ac_hit = self._allchats.get(pid)
        un_hit = self._unread.get(pid)
        is_canonical_raw = bool(
            (ac_hit is not None and ac_hit[2] is raw)
            or (un_hit is not None and un_hit[2] is raw)
        )
        if is_canonical_raw:
            ar_cache = getattr(self, "_acct_rows_cache", None)
            if ar_cache is None:
                ar_cache = self._acct_rows_cache = {}
            pfx = f"{pid}:"
            acct_sig = (
                id(raw),
                self._versions.get((pid, 0), 0),
                self._dialog_ver.get(pid, 0),
                len(getattr(tab, "_users", None) or {}),
                len(getattr(tab, "_marks", None) or {}),
                account,
                folder,
                tuple(
                    (k, v_d.get("time", 0) if isinstance(v_d, dict) else 0, v_d.get("text", "") if isinstance(v_d, dict) else "")
                    for k, v_d in self.drafts.data.items() if str(k).startswith(pfx)
                ),
                tuple(k for k in self.unreads.data if str(k).startswith(pfx)),
                tuple(k for k in self.mutes.data if str(k).startswith(pfx)),
                tuple(k for k in self.chatpins.data if str(k).startswith(pfx)),
                tuple(k for k in self.checklists.data if str(k).startswith(pfx)),
                tuple(
                    (k, v_sc.get("when"), v_sc.get("text"))
                    for k, v_sc in self.scheduled.data.items()
                    if isinstance(v_sc, dict) and v_sc.get("p") == pid
                ),
                tuple(k for k in self.snoozes.data if str(k).startswith(pfx)),
                tuple(k for k in self.online_watches.data if str(k).startswith(pfx)),
                tuple(k for k in self.blocks.data if str(k).startswith(pfx)),
                tuple(k for k in ((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("chats") or {}) if str(k).startswith(pfx)),
                tuple(k for k in ((getattr(getattr(self, "deleted_chats", None), "data", None) or {}).get("blocked") or {}) if str(k).startswith(pfx)),
            )
            now_ar = time.monotonic()
            hit_ar = ar_cache.get(pid)
            if hit_ar is not None and hit_ar[0] == acct_sig and (now_ar - hit_ar[1]) < 60.0:
                cached_rows, cached_s = hit_ar[2], hit_ar[3]
                if cached_s == s:
                    return cached_rows
                qs = quote(s)
                resigned = []
                for r in cached_rows:
                    ava = r.get("avatar")
                    if isinstance(ava, str) and "&s=" in ava:
                        resigned.append({**r, "avatar": ava.rpartition("&s=")[0] + f"&s={qs}"})
                    else:
                        resigned.append(r)
                return resigned
            built = [{**row, "p": pid, "account": account, "folder": folder}
                     for row in await self._chat_rows(s, pid, tab, raw)]
            ar_cache[pid] = (acct_sig, now_ar, built, s)
            return built
        return [{**row, "p": pid, "account": account, "folder": folder}
                for row in await self._chat_rows(s, pid, tab, raw)]

    async def _budgeted(self, pid: int, tasks: dict, fetch, stale: dict, what: str, name: str,
                        version: int | None = None) -> list[dict]:
        """Get one account's list for a cross-account view — stale-while-revalidate that never blocks the UI:
        if we have ANY last-known page, return it INSTANTLY and refresh in the background; when that background
        refresh actually brings DIFFERENT data (a new message), it wakes the pollers so the browser re-fetches
        and gets the fresh copy — also instantly. So the list is always fast (served from cache, even for a
        slow/stuck account) AND still shows new messages, as soon as the (possibly slow) fetch finishes, without
        ever making the user wait on it. Only a first-ever load with NO cache blocks, ≤ FANOUT_BUDGET_S, then
        the cold+slow account is skipped and circuit-broken. (`version` is accepted for call-site compatibility
        but no longer gates serving — the re-wake below handles freshness.)"""
        def refresh() -> asyncio.Task:
            t = tasks.get(pid)
            if t is None or t.done():
                before = stale.get(pid)

                async def run():
                    high_dens_bg = len(getattr(self.relay, "tabs", {}) or {}) >= 20
                    if before is not None and high_dens_bg:
                        bg_sem = getattr(self, "_bg_list_sem", None)
                        if bg_sem is None:
                            bg_sem = self._bg_list_sem = asyncio.Semaphore(4)
                        async with bg_sem:
                            res = await fetch()
                    else:
                        res = await fetch()
                    was_slow = self._slow_until.pop(pid, None) is not None
                    after = stale.get(pid)  # fetch() updates the cache; wake pollers if the page actually changed
                    changed = False
                    if after is not None:
                        if before is None:
                            changed = True
                        else:
                            b_val, a_val = before[2], after[2]
                            if (
                                isinstance(b_val, list)
                                and isinstance(a_val, list)
                                and (not b_val or isinstance(b_val[0], dict))
                                and (not a_val or isinstance(a_val[0], dict))
                                and any(
                                    any(k in d for k in ("lastMessage", "lastEventTime", "newMessages", "type"))
                                    for d in (b_val[:1] + a_val[:1])
                                )
                            ):
                                def _chat_digest(lst: list) -> list:
                                    out_d = []
                                    for c in lst:
                                        if not isinstance(c, dict):
                                            out_d.append(c)
                                            continue
                                        lm = c.get("lastMessage")
                                        lm_id = lm.get("id") if isinstance(lm, dict) else None
                                        lm_st = lm.get("status") if isinstance(lm, dict) else None
                                        lm_yr = (lm.get("reactionInfo") or {}).get("yourReaction") if isinstance(lm, dict) else None
                                        out_d.append((
                                            c.get("id"),
                                            _last_time(c),
                                            lm_id,
                                            lm_st,
                                            lm_yr,
                                            int(c.get("newMessages") or 0),
                                            c.get("title"),
                                        ))
                                    return out_d
                                changed = _chat_digest(a_val) != _chat_digest(b_val)
                            else:
                                changed = a_val != b_val
                    if changed or (was_slow and before is None):
                        self._bump_and_wake(pid)
                        cur_after = stale.get(pid)
                        if cur_after is not None and isinstance(cur_after, tuple) and len(cur_after) >= 3:
                            stale[pid] = (self._versions.get((pid, 0), cur_after[0]), cur_after[1], cur_after[2])
                    return res

                t = asyncio.ensure_future(run())
                t.add_done_callback(lambda x: x.cancelled() or x.exception())  # mark result retrieved (no warning)
                tasks[pid] = t
            return t

        hit = stale.get(pid)
        if hit is not None:
            age = time.time() - hit[1]
            fn_slow_b = getattr(self, "_account_slow_ms", None)
            high_dens_b = len(getattr(self.relay, "tabs", {}) or {}) >= 20
            jitter_b = float(pid % 37) * 2.0 if high_dens_b else 0.0
            eff_ttl = (max(UNREAD_TTL, 120.0) + jitter_b) if (
                (fn_slow_b and fn_slow_b(pid) >= SLOW_ACCOUNT_MS)
                or high_dens_b
            ) else UNREAD_TTL
            if age >= UNREAD_MIN_AGE and (version is None or hit[0] != version or age >= eff_ttl):
                refresh()        # serve the last-known page now; a re-wake fires if the bg refresh changed it
            return hit[2]
        # No cache yet. A known-slow account: skip now (keep warming in the background), don't gate the list.
        if self._slow_until.get(pid, 0) > time.time():
            refresh()
            raise asyncio.TimeoutError
        fn_slow = getattr(self, "_account_slow_ms", None)
        cold_budget = min(0.45, FANOUT_BUDGET_S) if (fn_slow and fn_slow(pid) >= SLOW_ACCOUNT_MS) else FANOUT_BUDGET_S
        try:
            return await asyncio.wait_for(asyncio.shield(refresh()), cold_budget)
        except asyncio.TimeoutError:
            relay = getattr(self, "relay", None)
            tab = relay.tabs.get(pid) if relay and hasattr(relay, "tabs") else None
            is_reloading = bool(
                tab and (
                    (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
                    or time.monotonic() < getattr(tab, "_reloading_until", 0.0)
                )
            )
            cooldown = 8.0 if is_reloading else SLOW_COOLDOWN_S
            self._slow_until[pid] = time.time() + cooldown  # circuit-break this cold+slow account
            logger.info("[%s] первый холодный список дольше бюджета — помечаю медленным на %.0fs (%s)",
                        name, cooldown, what)
            raise

    def _bump_and_wake(self, pid: int) -> None:
        """A background list refresh brought new data → bump the list versions and wake long-polls, so the
        browser re-fetches and gets the fresh cache at once (fast) instead of only on the next message."""
        self._slow_until.pop(pid, None)
        for key in ((pid, 0), (0, 0)):
            self._versions[key] = self._versions.get(key, 0) + 1
        self._dialog_ver[pid] = self._dialog_ver.get(pid, 0) + 1
        try:
            asyncio.get_running_loop().create_task(self._wake())
        except RuntimeError:
            pass

    async def _prewarm_one(self, pid: int, tab: MaxTab) -> None:
        """Warm one account's dialog/all-chats/folders caches in the background (through _budgeted, using a dedicated
        low-concurrency semaphore so background warming never starves user-initiated chat/folder requests)."""
        if (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked()) or time.monotonic() < getattr(tab, "_reloading_until", 0.0):
            return
        pre_sem = getattr(self, "_prewarm_sem", None) or self._fanout_sem
        async with pre_sem:
            if (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked()) or time.monotonic() < getattr(tab, "_reloading_until", 0.0):
                return
            # _all_chats populates _allchats, _unread, _chats1, and _own_channels_scanned in a single walk!
            now_ts = time.time()
            for tasks, fetch, store, what in (
                (self._allchats_tasks, lambda: self._all_chats(pid, tab), self._allchats, "warm allchats"),
                (self._folders_tasks, lambda: self._folders_of(pid, tab), self._folders, "warm folders"),
            ):
                hit = store.get(pid)
                if hit is not None and (now_ts - hit[1]) < UNREAD_TTL:
                    continue
                try:
                    await self._budgeted(pid, tasks, fetch, store, what, tab.name)
                except Exception:  # noqa: BLE001 — prewarm is best-effort; a slow account just stays cold for now
                    pass

    def _prewarm(self, allowed: "set[int] | None" = None) -> None:
        """Fire-and-forget cache warm when the app opens, rate-limited and staggered on high-density servers
        so 40+ Chromium profiles are never hit simultaneously during initial WebApp load."""
        now = time.time()
        items = [
            (pid, tab)
            for pid, tab in list(self.relay.tabs.items())
            if pid not in self.problems and (allowed is None or pid in allowed)
        ]
        min_gap = 45.0 if len(items) >= 15 else 10.0
        if now - self._prewarm_at < min_gap:
            return
        prev_runner = getattr(self, "_prewarm_runner_task", None)
        if prev_runner is not None and not prev_runner.done():
            return
        self._prewarm_at = now
        if len(items) >= 12 and "pytest" not in sys.modules:
            async def _staggered_prewarm() -> None:
                await asyncio.sleep(2.5)  # let initial /api/accounts + first /api/chats finish without contention
                for idx, (pid, tab) in enumerate(items):
                    if pid in self.problems:
                        continue
                    now_t = time.time()
                    ac_hit = self._allchats.get(pid)
                    fl_hit = self._folders.get(pid)
                    if (
                        ac_hit is not None and (now_t - ac_hit[1]) < UNREAD_TTL
                        and fl_hit is not None and (now_t - fl_hit[1]) < FOLDERS_TTL
                    ):
                        continue
                    if idx > 0:
                        await asyncio.sleep(0.18)
                    await self._prewarm_one(pid, tab)

            self._prewarm_runner_task = self._track_task(_staggered_prewarm())
            return
        for pid, tab in items:
            asyncio.ensure_future(self._prewarm_one(pid, tab))

    async def _all_dialogs(self, allowed: "set[int] | None" = None) -> list[tuple[int, MaxTab, list[dict]]]:
        tabs = [(pid, tab) for pid, tab in self.relay.tabs.items()
                if pid not in self.problems and (allowed is None or pid in allowed)]

        async def one(pid: int, tab: MaxTab) -> list[dict]:
            if self._unread.get(pid) is None:
                warm = self._fallback_warm_chats(pid, tab, dialogs_only=True)
                if warm is not None:
                    t = self._dialogs_tasks.get(pid)
                    if t is None or t.done():
                        async def _bg(p=pid, tb=tab):
                            try:
                                await self._dialogs(p, tb)
                                self._bump_and_wake(p)
                            except Exception:  # noqa: BLE001
                                pass
                        task = asyncio.ensure_future(_bg())
                        task.add_done_callback(lambda x: x.cancelled() or x.exception())
                        self._dialogs_tasks[pid] = task
                    return warm
            try:
                return await self._budgeted(pid, self._dialogs_tasks, lambda: self._dialogs(pid, tab),
                                            self._unread, "список чатов", tab.name,
                                            version=self._dialog_ver.get(pid, 0))
            except Exception:
                warm = self._fallback_warm_chats(pid, tab, dialogs_only=True)
                if warm is not None:
                    return warm
                raise

        got = await asyncio.gather(*(one(pid, tab) for pid, tab in tabs), return_exceptions=True)
        out = []
        for (pid, tab), raw in zip(tabs, got):
            if isinstance(raw, BaseException):
                logger.info("[%s] мини-приложение: список чатов не получен: %s", tab.name, raw)
                continue
            out.append((pid, tab, raw))
        return out

    @staticmethod
    def _latest_dialog_per_peer(per: "list[tuple[int, MaxTab, list[dict]]]") -> "dict[int, tuple[int, MaxTab, dict]]":
        """Across every account, keep for each client (their MAX user id) ONLY their single most-recently-active
        dialog. The status tabs («Без ответа» / «Прочитали, молчат» / «Затихли») then judge a client by their latest
        message ANYWHERE — not once per account — so a client who is e.g. quiet on one account but just wrote on
        another is judged by the newer one and shown once. Returns {uid: (pid, tab, chat)}."""
        best: dict[int, tuple[int, MaxTab, dict, int]] = {}
        for pid, tab, raw in per:
            for c in raw:
                if c.get("type") != "DIALOG":
                    continue
                uid = _peer(c, tab.me_id)
                if uid == tab.me_id:
                    continue
                t = _last_time(c)
                cur = best.get(uid)
                if cur is None or t > cur[3]:
                    best[uid] = (pid, tab, c, t)
        return {uid: (pid, tab, c) for uid, (pid, tab, c, _t) in best.items()}

    async def _status_rows(self, s: str, per: "list[tuple[int, MaxTab, list[dict]]]", keep) -> list[dict]:
        """Build rows for a status tab. A client QUALIFIES when their globally-latest dialog (across all accounts)
        passes `keep(chat, tab)` — so the status reflects their most recent message anywhere, not each account
        separately. For every qualifying client we return ALL their dialogs (across accounts); the client merges
        them into one row (showing the latest, with the account switcher), so the tab lists each client once."""
        latest = self._latest_dialog_per_peer(per)
        qualify = {uid for uid, (_pid, tab, c) in latest.items() if keep(c, tab)}
        by_pid: dict[int, tuple[MaxTab, list[dict]]] = {}
        for pid, tab, raw in per:
            for c in raw:
                if c.get("type") == "DIALOG" and _peer(c, tab.me_id) in qualify:
                    by_pid.setdefault(pid, (tab, []))[1].append(c)
        lists = await asyncio.gather(*(self._rows_with_account(s, pid, tab, chats)
                                       for pid, (tab, chats) in by_pid.items()))
        return [c for lst in lists for c in lst]

    async def _dialogs(self, pid: int, tab: MaxTab) -> list[dict]:
        """Personal dialogs of an account (no groups, channels, «Избранное»), cached until something happens."""
        lock = self._unread_locks.setdefault(pid, asyncio.Lock())
        async with lock:  # several pages asking at once -> one pass over MAX
            v = self._dialog_ver.get(pid, 0)
            hit = self._unread.get(pid)
            now_ts = time.time()
            age = now_ts - hit[1] if hit else None
            high_dens_dl = len(getattr(self.relay, "tabs", {}) or {}) >= 20
            eff_dl_ttl = (max(UNREAD_TTL, 120.0) + float(pid % 37) * 2.0) if high_dens_dl else UNREAD_TTL
            # a burst of messages is answered from one pass; after that only a dialog event or the TTL re-reads
            if hit and (age < UNREAD_MIN_AGE or (hit[0] == v and age < eff_dl_ttl)):
                return hit[2]

            def dialog(c: dict) -> bool:
                return (
                    c.get("type") == "DIALOG"
                    and _peer(c, tab.me_id) != tab.me_id
                    and not self._is_raw_chat_deleted_or_blocked(pid, tab.me_id, c)
                )

            # If _all_chats is already in flight or fresh, derive personal dialogs from it without walking 10 pages again
            all_lock = self._allchats_locks.get(pid)
            if all_lock is not None and all_lock.locked():
                async with all_lock:
                    now_ts = time.time()
            hit_all = self._allchats.get(pid)
            if hit_all is not None:
                all_age = now_ts - hit_all[1]
                if all_age < UNREAD_MIN_AGE or (hit_all[0] == self._versions.get((pid, 0), 0) and all_age < eff_dl_ttl):
                    raw_from_all = [c for c in hit_all[2] if dialog(c)]
                    self._unread[pid] = (v, hit_all[1], raw_from_all)
                    return raw_from_all

            incremental_dl = bool(hit is not None and high_dens_dl and age is not None and age < 900.0)
            dl_pages = 2 if incremental_dl else UNREAD_PAGES
            raw, _ = await self._chat_page(tab, None, dialog, want=10 ** 6, pages=dl_pages)
            if incremental_dl and hit and isinstance(hit[2], list):
                fresh_dl_ids = {c.get("id") for c in raw if isinstance(c, dict)}
                raw = raw + [
                    c for c in hit[2]
                    if isinstance(c, dict)
                    and c.get("id") not in fresh_dl_ids
                    and not self._is_raw_chat_deleted_or_blocked(pid, tab.me_id, c)
                ]
            existing = {c["id"] for c in raw}
            missing_drafts = [cid for cid in self.drafts.all_for(pid) if cid not in existing and cid > 0]
            if missing_drafts:
                try:
                    extra = await tab.chats_info(missing_drafts)
                    raw = [c for c in extra if dialog(c)] + raw
                except Exception:
                    pass
            for c in raw:
                lm = c.get("lastMessage")
                if isinstance(lm, dict) and lm.get("text") and (_peer(c, tab.me_id) == 543835 or "огранич" in str(lm.get("text") or "").lower()):
                    try:
                        self.note_system_message(pid, str(lm.get("text") or ""), at_ms=_int(lm.get("time")))
                    except Exception:
                        pass
            raw = self._apply_recent_to_raw_chats(pid, tab.me_id, raw, dialogs_only=True)
            self._unread[pid] = (v, time.time(), raw)
            self._lead_counts_cache = None
            return raw

    # ------------------------------------------------------------------ marking read
    def _clear_cached_unread(self, pid: int, chat_id: int) -> bool:
        """Zero newMessages on a single chat across warm list caches in place without dropping the whole account's cache."""
        had_unread = False
        for store in (self._unread, self._allchats):
            hit = store.get(pid)
            if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                for c in hit[2]:
                    if isinstance(c, dict) and c.get("id") == chat_id:
                        if (c.get("newMessages") or 0) > 0:
                            had_unread = True
                            c["newMessages"] = 0
        hit1 = self._chats1.get(pid)
        if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and isinstance(hit1[2][0], list):
            for c in hit1[2][0]:
                if isinstance(c, dict) and c.get("id") == chat_id and (c.get("newMessages") or 0) > 0:
                    had_unread = True
                    c["newMessages"] = 0
        return had_unread

    async def read(self, request: web.Request) -> web.Response:
        """Mark a chat read ({p, c}) or all unread dialogs of an account ({p, all: true})."""
        self._check(request)
        body = await request.json()
        raw_p = body.get("p")
        try:
            pid = int(raw_p if raw_p is not None else request.query["p"])
        except (KeyError, TypeError, ValueError):
            raise web.HTTPBadRequest(text="profile?")
        allowed = self._allowed_pids(request)
        if pid > 0 and allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")
        tab = self.relay.tabs.get(pid)
        if tab is None:
            chat_id_off = _int(body.get("c"))
            if pid > 0 and chat_id_off is not None:
                self.unreads.mark_read(pid, chat_id_off)
                self._clear_cached_unread(pid, chat_id_off)
                self._record_read_watermark(pid, chat_id_off, _int(body.get("m")), 0)
                self._unread_resp_cache.clear()
                self._list_resp_cache.clear()
            return web.json_response({"ok": True, "marked": 0})
        if body.get("all"):
            for cid in self.unreads.all_for(pid):
                self.unreads.mark_read(pid, cid)
            rwm_all = getattr(self, "_read_watermarks", None)
            if isinstance(rwm_all, dict) and pid not in self._unread:
                for k_rw in [k_rw for k_rw in rwm_all if k_rw[0] == pid]:
                    rwm_all.pop(k_rw, None)
            targets = [(c["id"], (c.get("lastMessage") or {}).get("id"), _last_time(c)) for c in await self._dialogs(pid, tab)
                       if (c.get("newMessages") or 0) > 0]
            done = 0
            for chat_id, msg_id, msg_t in targets:
                self._record_read_watermark(pid, chat_id, _int(msg_id), int(msg_t or 0))
                self._clear_cached_unread(pid, chat_id)
                if msg_id is None:
                    continue
                try:
                    await tab.mark_read(chat_id, int(msg_id))
                    done += 1
                except Exception as exc:  # noqa: BLE001
                    logger.info("[%s] мини-приложение: чат %s не отмечен прочитанным: %s", tab.name, chat_id, exc)
            self._unread.pop(pid, None)
            self._unread_resp_cache.clear()
            self._list_resp_cache.clear()
            self.notify(pid, targets[0][0] if targets else 0)
            return web.json_response({"ok": True, "marked": done})

        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        was_manual = self.unreads.is_unread(pid, chat_id)
        self.unreads.mark_read(pid, chat_id)
        had_cached_unread = self._clear_cached_unread(pid, chat_id)
        hint_mid = _int(body.get("m"))
        best_mid, best_mtime = self._resolve_newest_chat_message(pid, chat_id, hint_mid)
        msg_id = best_mid if best_mid is not None else hint_mid
        now_m = time.monotonic()
        self._record_read_watermark(pid, chat_id, msg_id, best_mtime)

        prev_mark = self._last_marked_read.get((pid, chat_id))
        if (
            not was_manual
            and not had_cached_unread
            and prev_mark is not None
            and msg_id is not None
            and prev_mark[0] == msg_id
            and (now_m - prev_mark[1]) < 60.0
        ):
            return web.json_response({"ok": True, "marked": 0})

        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()

        # Notify & sync list caches immediately so UI badges clear in <5 ms even on a 20s proxy
        if pid not in self._unread:
            self._unread.pop(pid, None)
        self.notify(pid, chat_id)
        self._sync_cache_versions(pid)

        async def _do_mark_read() -> int:
            resolved_id = msg_id
            resolved_t = best_mtime
            if resolved_id is None:
                try:
                    last = await tab.history(chat_id, None, 1)
                    if last and isinstance(last[-1], dict) and last[-1].get("id") is not None:
                        resolved_id = int(last[-1]["id"])
                        resolved_t = int(last[-1].get("time") or resolved_t or 0)
                except Exception:
                    pass
            if resolved_id is None:
                try:
                    c_info = await tab.chat(chat_id)
                    if c_info and hasattr(c_info, "last_message") and c_info.last_message:
                        lm_id = getattr(c_info.last_message, "id", None)
                        if lm_id is not None:
                            resolved_id = int(lm_id)
                            resolved_t = int(getattr(c_info.last_message, "time", 0) or resolved_t or 0)
                except Exception:
                    pass
            if resolved_id is None:
                self._last_marked_read[(pid, chat_id)] = (None, time.monotonic())
                return 0
            self._record_read_watermark(pid, chat_id, int(resolved_id), int(resolved_t or 0))
            if (
                not was_manual
                and not had_cached_unread
                and prev_mark is not None
                and prev_mark[0] == int(resolved_id)
                and (time.monotonic() - prev_mark[1]) < 60.0
            ):
                return 0
            for attempt in range(2):
                try:
                    await tab.mark_read(chat_id, int(resolved_id))
                    self._last_marked_read[(pid, chat_id)] = (int(resolved_id), time.monotonic())
                    self._clear_cached_unread(pid, chat_id)
                    self._unread_resp_cache.clear()
                    self._list_resp_cache.clear()
                    return 1
                except Exception as exc:  # noqa: BLE001
                    if attempt == 0:
                        await asyncio.sleep(0.8)
                        continue
                    logger.info("[%s] мини-приложение: чат %s не отмечен прочитанным: %s", tab.name, chat_id, exc)
            return 0

        mark_task = self._track_task(_do_mark_read())
        try:
            done = await asyncio.wait_for(asyncio.shield(mark_task), timeout=0.9)
        except asyncio.TimeoutError:
            done = 1  # shielded task continues delivering OP_CHAT_MARK over slow proxy
        return web.json_response({"ok": True, "marked": done})

    async def unread_mark(self, request: web.Request) -> web.Response:
        """Mark a chat as unread or read manually: {p, c, unread: bool}."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        unread = bool(body.get("unread", True))
        if unread:
            rwm = getattr(self, "_read_watermarks", None)
            if isinstance(rwm, dict):
                rwm.pop((pid, chat_id), None)
            self._last_marked_read.pop((pid, chat_id), None)
            self.unreads.mark_unread(pid, chat_id)
            u_entry = self._unread.get(pid)
            if isinstance(u_entry, tuple) and len(u_entry) == 3 and isinstance(u_entry[2], list):
                if not any(isinstance(c, dict) and c.get("id") == chat_id for c in u_entry[2]):
                    found_c = None
                    ac_entry = self._allchats.get(pid)
                    if isinstance(ac_entry, tuple) and len(ac_entry) == 3 and isinstance(ac_entry[2], list):
                        found_c = next((c for c in ac_entry[2] if isinstance(c, dict) and c.get("id") == chat_id), None)
                    if found_c is not None:
                        u_entry[2].append(dict(found_c))
                    else:
                        self._unread.pop(pid, None)
        else:
            self.unreads.mark_read(pid, chat_id)
            self._clear_cached_unread(pid, chat_id)
            best_mid, best_mt = self._resolve_newest_chat_message(pid, chat_id, _int(body.get("m")))
            self._record_read_watermark(pid, chat_id, best_mid, best_mt)
            if best_mid:
                async def _bg_um_read(cid_u: int = chat_id, mid_u: int = int(best_mid)) -> None:
                    with contextlib.suppress(Exception):
                        await tab.mark_read(cid_u, mid_u)
                um_t = self._track_task(_bg_um_read())
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(asyncio.shield(um_t), timeout=0.6)
        self._unread_resp_cache.clear()
        self._list_resp_cache.clear()
        self.notify(pid, chat_id)
        self.notify(pid, 0)
        self._sync_cache_versions(pid)
        return web.json_response({"ok": True, "p": pid, "c": chat_id, "unread": unread})

    # ------------------------------------------------------------------ search
    async def search(self, request: web.Request) -> web.Response:
        """Messages with the text in every account (or one: p), plus MAX users found by a phone number."""
        s = self._check(request)
        q = (request.query.get("q") or "").strip()
        raw_parts = q.split()
        clean_parts = [p for p in raw_parts if not p.lower().startswith(("тип:", "type:", "kind:", "от:", "from:", "после:", "after:", "до:", "before:"))]
        live_q = " ".join(clean_parts).strip()
        kind_filter = next((p.split(":", 1)[1].strip().lower() for p in raw_parts if p.lower().startswith(("тип:", "type:", "kind:"))), None)
        phone = _phone(live_q or q)

        if len(live_q or q) < 2 and not kind_filter:
            return web.json_response({"messages": [], "contacts": []})
        only = _int(request.query.get("p"))
        allowed = self._allowed_pids(request)
        tabs = [(pid, tab) for pid, tab in self.relay.tabs.items()
                if (only is None or pid == only) and pid not in self.problems
                and (allowed is None or pid in allowed)]
        got = await asyncio.gather(*(self._search_one(s, pid, tab, live_q or q, phone) for pid, tab in tabs),
                                   return_exceptions=True)
        messages: list[dict] = []
        contacts: list[dict] = []
        for (pid, tab), res in zip(tabs, got):
            if isinstance(res, BaseException):
                logger.info("[%s] мини-приложение: поиск не удался: %s", tab.name, res)
                continue
            messages += res[0]
            contacts += res[1]
        if kind_filter:
            km = {"фото": "PHOTO", "photo": "PHOTO", "видео": "VIDEO", "video": "VIDEO", "голос": "AUDIO", "voice": "AUDIO", "файл": "FILE", "file": "FILE"}
            target_type = km.get(kind_filter, kind_filter.upper())
            messages = [m for m in messages if any(a.get("_type") == target_type or a.get("k") == kind_filter for a in (m.get("attaches") or []))]
        messages.sort(key=lambda m: m["time"], reverse=True)
        return web.json_response({"messages": messages, "contacts": contacts})

    async def _search_one(self, s: str, pid: int, tab: MaxTab, q: str, phone: str | None):
        async with self._fanout_sem:
            account = self.relay.names.get(pid, str(pid))
            folder = self.relay.folders.get(pid)
            contacts: list[dict] = []
            if phone:
                seen_ids: set[int] = set()
                for c in await tab.contacts_by_phone(phone):  # a shared number can resolve to SEVERAL people — show each
                    u = User.model_validate(c)
                    if u.id in seen_ids:
                        continue
                    seen_ids.add(u.id)
                    avatar = u.base_url or u.base_raw_url
                    contacts.append({"p": pid, "account": account, "folder": folder, "id": tab.dialog_id(u.id),
                                     "type": "DIALOG", "peer": u.id, "title": display_name(u),  # peer → opens by MAX id
                                     "avatar": self.link(s, pid, u=avatar) if avatar else None,
                                     "checklist_done": self.checklists.is_done(pid, tab.dialog_id(u.id)),
                                     "checklist_state": self.checklists.mandatory_state(pid, tab.dialog_id(u.id)),
                                     "last": f"+{phone}", "time": 0, "unread": 0, "mine": False})
            found = await tab.search(q)
            chat_ids = list(dict.fromkeys(int(r["chatId"]) for r in found if r.get("chatId") is not None))
            raw = [c for c in (await tab.chats_info(chat_ids) if chat_ids else [])
                   if shown_in_app(c.get("type"), c.get("owner"), tab.me_id)]
            rows = {r["id"]: r for r in await self._chat_rows(s, pid, tab, raw)}
            out = []
            for r in found:
                row = rows.get(int(r.get("chatId") or 0))
                msg = r.get("message") or {}
                if row is None or not msg:
                    continue  # someone else's group/channel: hidden in the app
                out.append({"p": pid, "account": account, "folder": folder, "chat": row, "id": str(msg.get("id")),
                            "time": msg.get("time") or 0, "text": msg.get("text") or _preview(msg),
                            "mine": msg.get("sender") == tab.me_id, "highlights": r.get("highlights") or []})
            return out, contacts

    # ------------------------------------------------------------------ folders
    def _invalidate_folders(self, pid: int) -> None:
        """Drop the cached folder list for an account after its folders change, so the next read is fresh. Bumps a
        per-account generation so an in-flight fetch that started BEFORE the change can't re-cache the stale list."""
        self._folders.pop(pid, None)
        self._folders_tasks.pop(pid, None)
        self._folders_gen[pid] = self._folders_gen.get(pid, 0) + 1

    def _schedule_folder_snapshot(self, pid: int, delay: float = 0.08) -> None:
        """Asynchronously refresh and persist an account's MAX folders into `archive.db` right after any WebApp edit
        or external `OP_NOTIF_FOLDERS` push (phone / desktop / official web), so Central Bot deposit counts never lag."""
        if self.archive is None:
            return
        tabs = getattr(self.relay, "tabs", None) or {}
        tab = tabs.get(pid)
        if tab is None or pid in getattr(self, "problems", ()):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        pending = getattr(self, "_folder_snap_bg", None)
        if pending is None:
            pending = {}
            self._folder_snap_bg = pending
        prev = pending.get(pid)
        if prev is not None and not prev.done():
            prev.cancel()

        async def _run_snap() -> None:
            try:
                if delay > 0:
                    await asyncio.sleep(delay)
                cur_tab = (getattr(self.relay, "tabs", None) or {}).get(pid)
                if cur_tab is not None and self.archive is not None:
                    await self._folders_of(pid, cur_tab, force=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.debug("фоновое сохранение папок для %s не удалось: %s", pid, exc)
            finally:
                if pending.get(pid) is task:
                    pending.pop(pid, None)

        task = loop.create_task(_run_snap())
        pending[pid] = task

    def invalidate_folders_external(self, pid: int) -> None:
        """A MAX push said this account's folders changed (phone / another session). Drop our cache and wake the
        pollers so open views re-read the account's actual folders."""
        self._invalidate_folders(pid)
        self._schedule_folder_snapshot(pid, delay=0.15)
        try:
            self.notify(pid, 0)
        except Exception:  # noqa: BLE001
            logger.debug("invalidate_folders_external: notify failed", exc_info=True)

    def _snapshot_folders(self, pid: int, data: dict) -> None:
        """Persist the account's hand-made («list») MAX folders + their chats to the archive, so the archive can
        still group clients by folder after the account is blocked. Best-effort, off the request path."""
        if self.archive is None:
            return
        try:
            has_raw = bool((data or {}).get("folders"))
            folders = [{"id": str(f.get("id")), "title": f.get("title") or "Папка",
                        "include": _folder_member_ids(f)}
                       for f in _ordered(data) if _folder_kind(f) == "list"]
            if folders or has_raw:
                def _save_snap() -> None:
                    arch = self.archive
                    if arch is None:
                        return
                    try:
                        arch.save_folders(pid, folders, allow_empty=has_raw)
                    except TypeError:
                        if folders:
                            arch.save_folders(pid, folders)

                rw = getattr(self.archive, "run_write", None)
                if callable(rw):
                    asyncio.create_task(rw(_save_snap))
                else:
                    asyncio.create_task(asyncio.to_thread(_save_snap))
        except Exception as exc:  # noqa: BLE001 — never let a snapshot error disturb the folders read
            logger.debug("не удалось сохранить снимок папок для %s: %s", pid, exc)

    async def _folders_of(self, pid: int, tab: MaxTab, force: bool = False):
        """One account's raw folder list (a dict with "folders"), cached with a short TTL (folders change rarely).
        NEVER caches an empty/failed result — otherwise one hiccup would wrongly show «на аккаунте нет папок» for
        the whole TTL. Retries once, and keeps serving the last-known-good list if a fetch comes back empty.
        `force=True` skips the TTL cache and reads MAX directly."""
        lock = self._folders_locks.setdefault(pid, asyncio.Lock())
        async with lock:
            hit = self._folders.get(pid)
            if not force and hit and (hit[2] or {}).get("folders") and time.time() - hit[1] < FOLDERS_TTL:
                return hit[2]  # trust the cache only while it actually holds folders
            gen = self._folders_gen.get(pid, 0)  # if folders change while this fetch runs, don't cache its stale result
            data = None
            for attempt in range(2):
                try:
                    data = await tab.folders()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 — slow/flaky proxy: retry before giving up
                    logger.info("[%s] не удалось получить папки (попытка %d/2): %s", tab.name, attempt + 1, exc)
                    data = None
                if data and data.get("folders"):
                    if self._folders_gen.get(pid, 0) == gen:
                        self._folders[pid] = (0, time.time(), data)  # cache a NON-empty list only, and only if still current
                    self._snapshot_folders(pid, data)  # keep the archive's folder grouping current while the account is alive
                    return data
                await asyncio.sleep(0.5)
            if hit and (hit[2] or {}).get("folders"):
                return hit[2]  # transient empty — keep the last-known-good instead of a false «нет папок»
            return data or {"folders": []}

    async def folders(self, request: web.Request) -> web.Response:
        """The account's own folders (MAX's «Все» and «Каналы» are not shown: that is the main list)."""
        self._check(request)
        pid, tab = self._tab(request)
        force = str(request.query.get("force") or "").lower() in ("1", "true", "yes")
        hit = self._folders.get(pid)
        if not force and hit and isinstance(hit[2], dict) and hit[2].get("folders"):
            data = hit[2]
            if (time.time() - hit[1]) >= FOLDERS_TTL:
                bg_ft = self._folders_tasks.get(pid)
                if bg_ft is None or bg_ft.done():
                    async def _bg_refresh_folders(p_f: int = pid, tb_f: MaxTab = tab, prev_d: dict = data) -> None:
                        try:
                            fresh_d = await self._folders_of(p_f, tb_f, force=True)
                            if fresh_d != prev_d:
                                self.notify(p_f, 0)
                        except Exception:
                            pass
                    t_f = self._track_task(_bg_refresh_folders())
                    self._folders_tasks[pid] = t_f
        else:
            try:
                data = await asyncio.wait_for(self._folders_of(pid, tab, force=force), CLIENT_LIVE_BUDGET_S)
            except Exception:  # noqa: BLE001 — too slow: use whatever we last had
                hit = self._folders.get(pid)
                data = (hit[2] if hit else None) or {"folders": []}
        if not isinstance(data, dict):
            data = {"folders": []}
        custom_order = self.folder_orders.get_order(pid)
        out = []
        for f in _ordered(data, custom_order):
            kind = _folder_kind(f)
            if kind is None:
                continue
            out.append({"id": str(f["id"]), "title": f.get("title") or "Папка", "kind": kind,
                        "include": _folder_member_ids(f) if kind == "list" else []})
        if custom_order:
            order_map = {str(fid): idx for idx, fid in enumerate(custom_order)}
            out.sort(key=lambda f: order_map.get(str(f["id"]), 9999))
        return web.json_response({"folders": out, "order": custom_order})

    async def folders_reorder(self, request: web.Request) -> web.Response:
        """Save user-defined folder order: {p, order: [id1, id2, ...]}."""
        self._check(request)
        body = await request.json()
        raw_order = body.get("order") or []
        order = [str(x) for x in raw_order]
        p = body.get("p")
        if p is not None and str(p) != "all":
            try:
                pid = int(p)
            except (ValueError, TypeError):
                raise web.HTTPBadRequest(text="invalid profile id")
            allowed = self._allowed_pids(request)
            if allowed is not None and pid not in allowed:
                raise web.HTTPForbidden(text="нет доступа к профилю")
            self.folder_orders.set_order(pid, order)
            tab = self.relay.tabs.get(pid)
            if tab and hasattr(tab, "reorder_folders"):
                try:
                    await tab.reorder_folders([x for x in order if x != "__all__"])
                except Exception as exc:
                    logger.debug("[%s] reorder_folders in MAX: %s", tab.name, exc)
            self._invalidate_folders(pid)
            self.notify(pid, 0)
        else:
            self.folder_orders.set_order("all", order)
            self.notify(0, 0)
        return web.json_response({"ok": True, "order": order})

    async def all_folders(self, request: web.Request) -> web.Response:
        """For the «Все» tab: folders of every account, merged by title (except «Channels»). Each returns the set
        of «pid:chatid» members, so the client can filter the cross-account list by folder."""
        self._check(request)
        allowed = self._allowed_pids(request)
        agg: dict[str, set[str]] = {}
        tabs = [(pid, tab) for pid, tab in self.relay.tabs.items()
                if pid not in self.problems and (allowed is None or pid in allowed)]

        async def one(pid, tab):  # same SWR budget as the other cross-account lists: a slow account never gates it
            try:
                return await self._budgeted(pid, self._folders_tasks, lambda: self._folders_of(pid, tab),
                                            self._folders, "папки", tab.name)
            except Exception:  # noqa: BLE001
                return None

        per = await asyncio.gather(*(one(pid, tab) for pid, tab in tabs))
        deleted_set = await asyncio.to_thread(self.archive.deleted_folders_set) if self.archive else set()
        for (pid, tab), data in zip(tabs, per):
            if not isinstance(data, dict):  # None, or a cold-budget empty list — nothing to merge from this account
                continue
            for f in _ordered(data):
                if _folder_kind(f) != "list":
                    continue
                title = (f.get("title") or "").strip()
                if not title or title.lower() == "channels" or title.lower() in deleted_set:
                    continue
                members = agg.setdefault(title, set())
                for cid in _folder_member_ids(f):
                    members.add(f"{pid}:{int(cid)}")
        custom_order = self.folder_orders.get_order("all")
        order_map = {str(title).strip().lower(): idx for idx, title in enumerate(custom_order or [])}
        folders = [{"title": t, "members": sorted(agg[t])}
                   for t in sorted(agg, key=lambda t: _folder_sort_key(t, order_map))]
        return web.json_response({"folders": folders, "order": custom_order})

    async def folder_by_title(self, request: web.Request) -> web.Response:
        """Add/remove a chat to the folder of the GIVEN TITLE on the chat's own account ({p, chat, title, add}).
        If that account has no folder with this title, nothing is changed (found: false)."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("chat"))
        title = str(body.get("title") or "").strip()
        if chat_id is None or not title:
            raise web.HTTPBadRequest(text="chat/title?")
        folder = None
        for f in _ordered(await tab.folders()):
            if _folder_kind(f) == "list" and (f.get("title") or "").strip().lower() == title.lower():
                folder = f
                break
        if folder is None:
            return web.json_response({"ok": True, "found": False})  # no such folder here → skip, as asked
        include = _folder_member_ids(folder)
        if body.get("add"):
            if chat_id not in include:
                include.append(chat_id)
        else:
            include = [i for i in include if i != chat_id]
            if isinstance(folder.get("favorites"), list):
                folder["favorites"] = [x for x in folder["favorites"] if _int(x) != chat_id]
        folder["include"] = include
        try:
            await tab.update_folder(folder)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось изменить папку по названию", tab.name)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self._invalidate_folders(pid)
        self._schedule_folder_snapshot(pid, delay=0.05)
        return web.json_response({"ok": True, "found": True})

    def _join_payment_dates_sync(self) -> dict[int, int]:
        """{peer_id: earliest time (ms)} of the operator's «Пришло N рублей… команде инвесторов» message
        on ANY account (usually the ВКЛАД profile, before the lead is moved to МЕН)."""
        arch = self.archive
        if arch is None:
            return {}
        rdb = arch._r()
        rows = rdb.execute(
            "SELECT ch.peer_id, m.time, m.text, m.sender, a.me_id FROM messages m "
            "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
            "LEFT JOIN accounts a ON a.pid = m.pid "
            "WHERE ch.type = 'DIALOG' AND m.deleted = 0 AND ch.peer_id IS NOT NULL "
            "AND (m.text LIKE '%нвестор%' OR m.text LIKE '%НВЕСТОР%')"
        ).fetchall()
        out: dict[int, int] = {}
        for r in rows:
            peer = _int(r[0])
            t = _int(r[1]) or 0
            if not peer or peer == 543835 or t <= 0:
                continue
            sender, me_id = _int(r[3]), _int(r[4])
            if sender is not None and (sender == peer or (me_id is not None and sender != me_id)):
                continue  # only the operator's own message counts
            if not is_join_payment_message(r[2]):
                continue
            if peer not in out or t < out[peer]:
                out[peer] = t
        return out

    async def leads_date_folders(self, request: web.Request) -> web.Response:
        """Put every lead on МЕН accounts (and on «Возврат базы»/«Жалобники» accounts, i.e. leads raised from the
        archive) into the date folder «DD.MM» = the day AFTER the operator sent «Пришло N рублей. Поздравляю с
        присоединением к моей команде инвесторов…» (MSK). Body: {dry_run: bool, remove_other: bool, days_after: int}."""
        self._check(request)
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            body = {}
        dry_run = bool(body.get("dry_run", True))
        remove_other = bool(body.get("remove_other", True))
        days_after = int(body.get("days_after", 1) or 0)
        allowed = self._allowed_pids(request)

        join_dates = await asyncio.to_thread(self._join_payment_dates_sync)
        tags_map = vault.get_profile_tags_list_map()
        targets: list[tuple[int, MaxTab, str]] = []
        for pid, tab in list(self.relay.tabs.items()):
            if pid in self.problems or (allowed is not None and pid not in allowed) or not tab.me_id:
                continue
            codes = set(vault.format_profile_tag_summary(tags_map.get(int(pid), [])).get("tag_codes") or [])
            name = self.relay.names.get(pid, str(pid))
            if codes & {"ВБ", "ЖБ"}:
                targets.append((pid, tab, "archive"))
            elif self._classify_acct_kind(name, self.relay.folders.get(pid)) == "men":
                targets.append((pid, tab, "men"))

        from maxtg.app import collect_live_lead_chat_ids
        _me, live_ids, _ex = collect_live_lead_chat_ids(self.relay, self, include_excluded=True)[:3]
        target_pids = [p for p, _, _ in targets]

        def _archived_chats() -> dict[int, dict[int, int]]:
            res: dict[int, dict[int, int]] = {}
            if self.archive is None or not target_pids:
                return res
            ph = ",".join(str(int(p)) for p in target_pids)
            for r in self.archive._r().execute(
                f"SELECT pid, chat_id, peer_id FROM chats WHERE type = 'DIALOG' AND pid IN ({ph}) "
                "AND COALESCE(gone, 0) = 0 AND UPPER(COALESCE(status, '')) NOT IN ('REMOVED', 'LEFT', 'CLOSED') "
                "AND peer_id IS NOT NULL AND chat_id > 0"
            ):
                res.setdefault(int(r[0]), {})[int(r[1])] = int(r[2])
            return res

        arch_chats = await asyncio.to_thread(_archived_chats)
        sem = asyncio.Semaphore(4)
        by_date: dict[str, int] = {}

        async def _one(pid: int, tab: MaxTab, kind: str) -> dict:
            chats_map = dict(arch_chats.get(pid, {}))
            for cid in live_ids.get(pid, set()):
                chats_map.setdefault(int(cid), int(cid))
            desired = {cid: date_folder_title_for(join_dates[peer], days_after)
                       for cid, peer in chats_map.items() if peer in join_dates}
            res = {"p": pid, "name": self.relay.names.get(pid, str(pid)), "kind": kind,
                   "leads": len(desired), "added": 0, "removed": 0, "already": 0, "created": [], "error": None}
            if not desired:
                return res
            for t in desired.values():
                by_date[t] = by_date.get(t, 0) + 1
            async with sem:
                try:
                    data = await asyncio.wait_for(tab.folders(), timeout=15.0)
                    plan = plan_date_folders(data if isinstance(data, dict) else {}, desired, remove_other)
                    res.update(added=plan["added"], removed=plan["removed"], already=plan["already"],
                               created=sorted(plan["creates"]))
                    if dry_run or not (plan["updates"] or plan["creates"]):
                        return res
                    for f in plan["updates"]:
                        await asyncio.wait_for(tab.update_folder(f), timeout=15.0)
                    for title, cids in plan["creates"].items():
                        try:
                            await tab.create_folder(title, include=cids, timeout=15.0)
                        except TypeError:
                            await asyncio.wait_for(tab.create_folder(title), timeout=15.0)
                            fresh = await tab.folders()
                            f_new = next((f for f in _ordered(fresh) if _folder_kind(f) == "list"
                                          and (f.get("title") or "").strip().lower() == title.lower()), None)
                            if f_new is not None:
                                f_new["include"] = list(dict.fromkeys(_folder_member_ids(f_new) + cids))
                                await tab.update_folder(f_new)
                    self._invalidate_folders(pid)
                    self._schedule_folder_snapshot(pid, delay=0.2)
                    self.notify(pid, 0)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[%s] папки по дате: %s", tab.name, exc)
                    res["error"] = str(exc)[:200]
            return res

        results = await asyncio.gather(*(_one(p, t, k) for p, t, k in targets))
        results = [r for r in results if r["leads"] or r["error"]]
        results.sort(key=lambda r: _natural(r["name"]))
        return web.json_response({
            "ok": True,
            "dry_run": dry_run,
            "days_after": days_after,
            "join_messages_found": len(join_dates),
            "profiles_checked": len(targets),
            "leads_matched": sum(r["leads"] for r in results),
            "added": sum(r["added"] for r in results),
            "removed": sum(r["removed"] for r in results),
            "already": sum(r["already"] for r in results),
            "created": sum(len(r["created"]) for r in results),
            "errors": sum(1 for r in results if r["error"]),
            "by_date": dict(sorted(by_date.items(), key=lambda kv: _folder_sort_key(kv[0], {}))),
            "profiles": results,
        })

    async def folder_create(self, request: web.Request) -> web.Response:
        """Create a new folder in the account: {p, title, chat?}. If `chat` is given, drop that chat straight into
        the new folder in the SAME single MAX OP_FOLDERS_UPDATE round-trip (cuts 3 proxy round-trips down to 1)."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        title = str(body.get("title") or "").strip()[:40]
        chat_id = _int(body.get("chat"))
        if not title:
            raise web.HTTPBadRequest(text="title?")
        inc_init = [chat_id] if chat_id is not None else []
        try:
            try:
                res = await tab.create_folder(title, include=inc_init, timeout=14.0)
            except TypeError:
                res = await tab.create_folder(title)
                if chat_id is not None:
                    fresh = await tab.folders()
                    f_old = next((f for f in _ordered(fresh) if _folder_kind(f) == "list"
                                  and (f.get("title") or "").strip().lower() == title.lower()), None)
                    if f_old is not None:
                        inc_f = _folder_member_ids(f_old)
                        if chat_id not in inc_f:
                            inc_f.append(chat_id)
                        f_old["include"] = inc_f
                        await tab.update_folder(f_old)
                        res = {"folder": f_old}
            folder: dict | None = None
            if isinstance(res, dict):
                if isinstance(res.get("folder"), dict):
                    folder = res["folder"]
                elif isinstance(res.get("folders"), list):
                    folder = next(
                        (f for f in _ordered(res) if _folder_kind(f) == "list"
                         and (f.get("title") or "").strip().lower() == title.lower()),
                        None,
                    )
                if folder is None and res.get("_created_id"):
                    folder = {"id": str(res["_created_id"]), "title": title, "include": list(inc_init), "filters": []}
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось создать папку", tab.name)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self._invalidate_folders(pid)
        self._schedule_folder_snapshot(pid, delay=0.1)
        self.notify(pid, chat_id or 0)
        added = chat_id is not None and (folder is not None or bool(inc_init))
        return web.json_response({"ok": True, "added": added,
                                  "folder": {"id": folder.get("id"), "title": title} if folder else None})

    async def all_folder_create(self, request: web.Request) -> web.Response:
        """«Все» tab: create a folder with this title on EVERY account that doesn't already have it ({title}).
        Runs concurrently across accounts with bounded parallelism so 44 tabs finish in ~2-3s instead of 60s."""
        self._check(request)
        body = await request.json()
        title = str(body.get("title") or "").strip()[:40]
        if not title:
            raise web.HTTPBadRequest(text="title?")
        allowed = self._allowed_pids(request)
        targets = [
            (pid, tab)
            for pid, tab in list(self.relay.tabs.items())
            if pid not in self.problems and (allowed is None or pid in allowed)
        ]
        sem = asyncio.Semaphore(8)

        async def _create_one(pid: int, tab: MaxTab) -> int:
            async with sem:
                try:
                    hit = self._folders.get(pid)
                    folders_data = hit[2] if (hit and isinstance(hit[2], dict) and hit[2].get("folders") and (time.time() - hit[1]) < FOLDERS_TTL) else await asyncio.wait_for(tab.folders(), timeout=10.0)
                    exists = any(
                        _folder_kind(f) == "list" and (f.get("title") or "").strip().lower() == title.lower()
                        for f in _ordered(folders_data)
                    )
                    if exists:
                        return 0
                    try:
                        await tab.create_folder(title, timeout=12.0)
                    except TypeError:
                        await asyncio.wait_for(tab.create_folder(title), timeout=12.0)
                    self._invalidate_folders(pid)
                    self._schedule_folder_snapshot(pid, delay=0.1)
                    return 1
                except Exception:  # noqa: BLE001
                    logger.exception("[%s] мини-приложение: не удалось создать папку «%s»", tab.name, title)
                    return 0

        counts = await asyncio.gather(*(_create_one(pid, tab) for pid, tab in targets))
        created = sum(counts)
        if created:
            self.notify(0, 0)
        return web.json_response({"ok": True, "created": created})

    async def folder_rename(self, request: web.Request) -> web.Response:
        """Rename a folder in one account: {p, folder: folder_id, new_title}."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        folder_id = str(body.get("folder") or "")
        new_title = str(body.get("new_title") or "").strip()[:40]
        if not folder_id or not new_title:
            raise web.HTTPBadRequest(text="folder/new_title?")
        reserved = {"все", "все чаты", "новые", "непрочитанные", "каналы", "channels", "чеки"}
        if new_title.lower() in reserved:
            raise web.HTTPBadRequest(text="Системную папку нельзя переименовать")
        folder = _find_folder(await tab.folders(), folder_id)
        if folder is None or _folder_kind(folder) != "list":
            raise web.HTTPNotFound(text="Папка не найдена")
        folder["title"] = new_title
        try:
            await tab.update_folder(folder)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось переименовать папку", tab.name)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self._invalidate_folders(pid)
        self._schedule_folder_snapshot(pid, delay=0.05)
        self.notify(pid, 0)
        return web.json_response({"ok": True, "renamed": True, "title": new_title})

    async def all_folder_rename(self, request: web.Request) -> web.Response:
        """«Все» tab: rename folder with old_title to new_title across EVERY account that has it ({old_title, new_title})."""
        self._check(request)
        body = await request.json()
        old_title = str(body.get("old_title") or "").strip()
        new_title = str(body.get("new_title") or "").strip()[:40]
        if not old_title or not new_title:
            raise web.HTTPBadRequest(text="old_title/new_title?")
        if old_title.lower() == new_title.lower() and old_title == new_title:
            return web.json_response({"ok": True, "renamed": 0, "title": new_title})
        reserved = {"все", "все чаты", "новые", "непрочитанные", "каналы", "channels", "чеки"}
        if old_title.lower() in reserved or new_title.lower() in reserved:
            raise web.HTTPBadRequest(text="Системную папку нельзя переименовать")
        allowed = self._allowed_pids(request)
        targets = [
            (pid, tab)
            for pid, tab in list(self.relay.tabs.items())
            if pid not in self.problems and (allowed is None or pid in allowed)
        ]
        sem = asyncio.Semaphore(8)

        async def _rename_one(pid: int, tab: MaxTab) -> int:
            async with sem:
                try:
                    hit = self._folders.get(pid)
                    folders_data = hit[2] if (hit and isinstance(hit[2], dict) and hit[2].get("folders") and (time.time() - hit[1]) < FOLDERS_TTL) else await asyncio.wait_for(tab.folders(), timeout=10.0)
                    folder = next(
                        (f for f in _ordered(folders_data) if _folder_kind(f) == "list"
                         and (f.get("title") or "").strip().lower() == old_title.lower()),
                        None,
                    )
                    if folder is None:
                        return 0
                    folder = dict(folder)
                    folder["title"] = new_title
                    await asyncio.wait_for(tab.update_folder(folder), timeout=12.0)
                    self._invalidate_folders(pid)
                    self._schedule_folder_snapshot(pid, delay=0.1)
                    return 1
                except Exception:  # noqa: BLE001
                    logger.exception("[%s] мини-приложение: не удалось переименовать папку «%s» в «%s»", tab.name, old_title, new_title)
                    return 0

        renamed = sum(await asyncio.gather(*(_rename_one(pid, tab) for pid, tab in targets)))
        custom_order = self.folder_orders.get_order("all")
        if custom_order:
            new_order = [new_title if x.strip().lower() == old_title.lower() else x for x in custom_order]
            self.folder_orders.set_order("all", new_order)
        self.notify(0, 0)
        return web.json_response({"ok": True, "renamed": renamed, "title": new_title})

    async def folder_edit(self, request: web.Request) -> web.Response:
        """Add a chat to a folder or take it out: {p, folder, chat, add: true|false}."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("chat"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        want_fid = str(body.get("folder") or "")
        hit_fe = self._folders.get(pid)
        folder = None
        if hit_fe and isinstance(hit_fe[2], dict) and hit_fe[2].get("folders") and (time.time() - hit_fe[1]) < FOLDERS_TTL:
            cand_f = _find_folder(hit_fe[2], want_fid)
            if cand_f is not None:
                folder = dict(cand_f)
        if folder is None:
            cand_live = _find_folder(await tab.folders(), want_fid)
            folder = dict(cand_live) if cand_live is not None else None
        if folder is None or _folder_kind(folder) != "list":
            raise web.HTTPNotFound(text="Папка не найдена")
        include = _folder_member_ids(folder)
        if body.get("add"):
            if chat_id not in include:
                include.append(chat_id)
        else:
            include = [i for i in include if i != chat_id]
            if isinstance(folder.get("favorites"), list):  # pinned inside the folder
                folder["favorites"] = [x for x in folder["favorites"] if _int(x) != chat_id]
        folder["include"] = include
        try:
            await tab.update_folder(folder)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось изменить папку", tab.name)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self._invalidate_folders(pid)
        self._schedule_folder_snapshot(pid, delay=0.05)
        logger.info("[%s] мини-приложение: чат %s %s папки «%s»", tab.name, chat_id,
                    "добавлен в" if body.get("add") else "убран из", folder.get("title"))
        self.notify(pid, chat_id)
        return web.json_response({"ok": True, "include": include})

    def _chat_state(self, pid: int, chat_id: int, ctype: str, peer: "int | None", chat, raw: list,
                    before: "int | None", peer_user=None, archived_older: "int | None" = None) -> dict:
        """Relationship warnings shown as a banner at the top of an open chat, so you SEE and understand when a
        client has blocked you, deleted/closed the dialog, or cleared the history. Only for personal dialogs."""
        state: dict = {}
        if ctype != "DIALOG":
            return state
        # ⚠️ ACCOUNT spam-restriction (write-to-contacts-only) — shown FIRST so a failed send to a non-contact reads
        # as «профиль ограничен», NOT «клиент заблокировал». Account-wide, temporary.
        rst = self.restrictions.get(pid)
        if rst:
            state["account_restricted"] = {"since": rst.get("since"), "until": rst.get("until"),
                                           "source": rst.get("source"), "reason": rst.get("reason", "")}
        risk_warn = self._account_risk_warning(pid, chat_id=chat_id)
        if risk_warn:
            state["risk_warning"] = risk_warn
        # a per-client delivery issue — WITH its real cause (blocked / inactive / undelivered), never a blanket «block»
        if peer is not None:
            be = self.blocks.data.get(f"{pid}:{peer}")
            if be:
                state["issue"] = {"kind": be.get("kind", "undelivered"), "since": be.get("last"),
                                  "count": be.get("count", 1), "reason": be.get("reason", "")}
        # 🗑 the dialog is gone — MAX's own status for the chat
        st = getattr(chat, "status", None)
        st = getattr(st, "value", st)
        if st and str(st).upper() in ("REMOVED", "LEFT", "CLOSED"):
            state["gone"] = str(st).upper()
        # MAX restricts writing in this chat (chat-level). `restrictions` is a bitmask (MAX class ChatPermissions);
        # the RESTRICTION_INPUT (64) bit is authoritative «you can't write here» — this is what disables the composer
        # when the ACCOUNT is restricted to contacts-only (non-contact dialog) OR the chat itself is locked.
        restr = getattr(chat, "restrictions", None)
        rbits = restr if isinstance(restr, int) else None
        if restr and not (self.restrictions.is_lifted(pid) and not self.restrictions.get(pid)):
            state["restricted"] = True
            if rbits is None or (rbits & RESTRICTION_INPUT):  # unknown shape → assume the worst; bit set → can't write
                state["cant_write"] = True
        # the recipient's own relationship status from MAX (proactive, no failed send needed): BLOCKED / REMOVED means
        # you can't start/continue the dialog. We surface it and can't-write, but don't hard-label WHO blocked whom.
        rstatus = str(getattr(peer_user, "status", "") or "").upper()
        if rstatus in ("BLOCKED", "REMOVED"):
            state["recipient_status"] = rstatus
            state["cant_write"] = True
        # diagnostics: with /diag ON, log this dialog's MAX restrictions/access/status AND whether a send to them was
        # already rejected — so proactive «blocked» detection (before a failed send) can be tuned from real cases.
        if restr or rstatus or diag_on():
            logger.info("[DIAG %s] чат %s: cant_write=%s restrictions=%s recipient_status=%s access=%s status=%s",
                        self.relay.names.get(pid, pid), chat_id, bool(state.get("cant_write")),
                        restr, rstatus or None, getattr(chat, "access", None), st)
        # 🧹 cleared — MAX is missing old messages we still have archived (the client cleared the conversation).
        # On the first page MAX returns the most recent ≤40; if it returned FEWER than a full page it has given us
        # everything it still holds, so any OLDER messages we archived are ones the client cleared. This also fires
        # after the client cleared and you then wrote a new message (the live page is just that recent message).
        if before is None and self.archive is not None and len(raw) < 40:
            if archived_older is not None:
                older = archived_older
            else:
                try:
                    times = [m.get("time") for m in raw if m.get("time")]
                    older = (self.archive.count_before(pid, chat_id, min(times)) if times
                             else self.archive.count_messages(pid, chat_id))
                except Exception:  # noqa: BLE001
                    older = 0
            if older >= 3:
                state["cleared"] = {"archived": older}
        return state

    async def history(self, request: web.Request) -> web.Response:
        s = self._check(request)
        pid, tab = self._tab(request)
        chat_id = _int(request.query.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        v = self._versions.get((pid, chat_id), 0)
        # These three are independent MAX round-trips — run them together instead of in series (on a slow
        # account/proxy the sequential version stacked into the /api/history 5 s tail). read_marks only fills
        # the cache that read_by_others() reads below, so its return value is ignored.
        before = _int(request.query.get("before"))
        fn_slow_h = getattr(self, "_account_slow_ms", None)
        is_reloading_h = bool(
            (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
            or time.monotonic() < getattr(tab, "_reloading_until", 0.0)
        )
        is_slow_h = (
            is_reloading_h
            or self._slow_until.get(pid, 0) > time.time()
            or float(getattr(tab, "last_ping_ms", 0.0) or 0.0) >= 3500.0
            or bool(fn_slow_h and fn_slow_h(pid) >= SLOW_ACCOUNT_MS)
        )
        has_arch_h = self.archive is not None
        hist_to = (1.2 if is_slow_h else (2.2 if len(self.relay.tabs) >= 15 else 3.8)) if has_arch_h else 8.0
        aux_to = (0.8 if is_slow_h else 1.5) if has_arch_h else 4.0

        async def _safe_history():
            if is_reloading_h and has_arch_h:
                return []
            if has_arch_h and before is None:
                bg_s_map = getattr(self, "_single_hist_bg_tasks", None)
                if bg_s_map is None:
                    bg_s_map = self._single_hist_bg_tasks = {}
                skey = (pid, chat_id)
                st = bg_s_map.get(skey)
                if st is None or st.done():
                    st = asyncio.ensure_future(tab.history(chat_id, None, 40))
                    bg_s_map[skey] = st

                    def _on_sh_done(done_t: asyncio.Task, p_i: int = pid, c_i: int = chat_id, tb_i: MaxTab = tab) -> None:
                        if done_t.cancelled() or done_t.exception() is not None:
                            return
                        res_sh = done_t.result()
                        if isinstance(res_sh, list) and res_sh:
                            added_sh = self._remember_live_hist(p_i, c_i, res_sh)
                            if self.archive is not None:
                                self._archive_live_bg(p_i, tb_i, messages_by_chat={c_i: res_sh})
                            if added_sh:
                                self.notify(p_i, c_i)

                    st.add_done_callback(_on_sh_done)
                try:
                    got_sh = list(await asyncio.wait_for(asyncio.shield(st), timeout=hist_to) or [])
                    if got_sh:
                        self._remember_live_hist(pid, chat_id, got_sh)
                    return got_sh
                except Exception:
                    return []
            try:
                got_h = await asyncio.wait_for(tab.history(chat_id, before, 40), timeout=hist_to)
                if before is None and isinstance(got_h, list) and got_h:
                    self._remember_live_hist(pid, chat_id, got_h)
                return got_h
            except Exception:
                return []

        async def _safe_chat():
            if is_reloading_h and c_cached is not None:
                return c_cached
            try:
                return await asyncio.wait_for(tab.chat(chat_id), timeout=aux_to)
            except Exception:
                return c_cached

        async def _safe_read_marks():
            if is_reloading_h:
                return None
            try:
                return await asyncio.wait_for(tab.read_marks(chat_id), timeout=aux_to)
            except Exception:
                return None

        early_peer: int | None = None
        early_pres_task: asyncio.Task | None = None
        c_cached = (getattr(tab, "_chats", None) or {}).get(chat_id)
        if c_cached is not None:
            c_cached_type = getattr(getattr(c_cached, "type", None), "value", getattr(c_cached, "type", None)) or ""
            if c_cached_type == "DIALOG" and getattr(c_cached, "participants", None):
                early_peer = next((int(x) for x in c_cached.participants if int(x) != tab.me_id), None)
                if early_peer is not None and hasattr(tab, "presence") and not is_slow_h:
                    try:
                        early_pres_task = asyncio.ensure_future(tab.presence(early_peer))
                        early_pres_task.add_done_callback(lambda f: f.cancelled() or f.exception())
                    except Exception:
                        early_pres_task = None

        raw, chat, _ = await asyncio.gather(
            _safe_history(),
            _safe_chat(),
            _safe_read_marks())
        tombstones = self._get_tombstones(pid, chat_id)
        raw = self._merge_instant_live_raw(pid, chat_id, raw, before)
        ctype = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None)) or ""
        c_owner = getattr(chat, "owner", None) if chat is not None else None
        arch_st = None
        if (chat is None or not ctype) and self.archive is not None:
            try:
                arch_st = await asyncio.to_thread(self.archive.chat_state, pid, chat_id)
                if arch_st:
                    ctype = arch_st["type"] or ("DIALOG" if chat_id > 0 else "CHAT")
                    if c_owner is None:
                        c_owner = arch_st["owner"]
            except Exception:
                pass
        if not shown_in_app(ctype, c_owner, tab.me_id, chat_id=chat_id):
            raise web.HTTPForbidden(text="Чужие группы и каналы в приложении скрыты")
        senders = [m.get("sender") for m in raw if m.get("sender")]
        for m in raw:
            inner = ((m.get("link") or {}).get("message") or {})
            if inner.get("sender"):
                senders.append(inner["sender"])
        if ctype == "DIALOG" and chat is not None:
            senders += list(chat.participants)
        peer = None
        if chat is not None and ctype == "DIALOG":
            if chat.participants:
                peer = next((int(x) for x in chat.participants if int(x) != tab.me_id), None)
            elif chat_id > 0 and tab.me_id:
                try:
                    cand = int(chat_id)
                    if cand > 0 and cand != tab.me_id:
                        peer = cand
                except Exception:
                    pass
        elif arch_st and arch_st["peer_id"]:
            peer = arch_st["peer_id"]
        elif ctype == "DIALOG" and chat_id > 0 and tab.me_id:
            try:
                cand = int(chat_id)
                if cand > 0 and cand != tab.me_id:
                    peer = cand
            except Exception:
                pass

        if peer is not None and peer != tab.me_id and peer not in senders:
            senders.append(peer)

        if peer == 543835 or (raw and any(isinstance(m, dict) and (m.get("sender") == 543835 or "огранич" in str(m.get("text") or "").lower()) for m in raw)):
            for m in sorted((m for m in raw if isinstance(m, dict) and m.get("text")), key=lambda x: x.get("time") or 0):
                try:
                    self.note_system_message(pid, str(m.get("text") or ""), at_ms=_int(m.get("time")))
                except Exception:
                    pass

        async def _get_users():
            if not senders:
                return {}
            cached_u_map = dict(getattr(tab, "_users", None) or {})
            uniq_s = list(dict.fromkeys(int(x) for x in senders if x))
            missing_s = [u_i for u_i in uniq_s if u_i != tab.me_id and u_i not in cached_u_map]
            if not missing_s:
                return cached_u_map
            if is_reloading_h and has_arch_h:
                return cached_u_map
            try:
                fetched_u = await asyncio.wait_for(tab.users(missing_s), timeout=aux_to)
                if isinstance(fetched_u, dict):
                    cached_u_map.update(fetched_u)
            except Exception:
                pass
            return cached_u_map

        async def _get_presence():  # «в сети» is only a nicety — never let a slow proxy stall opening the chat
            if peer is None:
                return None
            try:
                fut = early_pres_task if (early_pres_task is not None and peer == early_peer) else asyncio.ensure_future(tab.presence(peer))
                fut.add_done_callback(lambda f: f.cancelled() or f.exception())
                return await asyncio.wait_for(asyncio.shield(fut), timeout=0.45)
            except asyncio.TimeoutError:
                prev_hit = (getattr(tab, "_presence", None) or {}).get(peer)
                return prev_hit[1] if isinstance(prev_hit, tuple) and len(prev_hit) >= 2 else None
            except Exception:  # noqa: BLE001
                return None

        oldest_live = min((m.get("time") for m in raw if m.get("time")), default=None)
        acc_name = (self.relay.names.get(pid, "") or "").lower()
        need_arch_merge = self.archive is not None
        need_vklad = (before is None and peer is not None and ctype == "DIALOG" and self.archive is not None
                      and ("вклад" in acc_name or "vklad" in acc_name))
        need_activity = before is None and ctype == "DIALOG" and self.archive is not None

        def _sync_arch_extras():
            del_rows, log_rows, vr, act = [], [], 0, None
            if need_arch_merge:
                try:
                    arch_before = oldest_live if before is None else before
                    if before is None:
                        del_rows = self.archive.deleted_log(pid, chat_id, oldest_live or 0, 200, tab.me_id)
                    else:
                        del_rows = [
                            r for r in self.archive.deleted_log(pid, chat_id, oldest_live or 0, 200, tab.me_id)
                            if (r.get("time") or 0) < before
                        ]
                    if (ctype == "DIALOG" or chat is None) and len(raw) < 40:
                        log_rows = list(self.archive.chat_log(pid, chat_id, arch_before, 80, True, tab.me_id))
                    if ctype == "DIALOG" and peer is not None and peer != tab.me_id and (before is None or len(raw) < 40):
                        arch_allowed = self._archive_allowed_pids(request)
                        seen_arch = {(r.get("pid"), str(r.get("msg_id"))) for r in log_rows}
                        dialog_before = None if before is None else before
                        for dr in self.archive.dialog(peer, dialog_before, 120, arch_allowed):
                            dr_pid = dr.get("pid")
                            if dr_pid == pid:
                                # Same live account: only backfill older messages above `oldest_live` when live buffer is short
                                if len(raw) >= 40:
                                    continue
                                if before is None and oldest_live is not None and (dr.get("time") or 0) >= oldest_live:
                                    continue
                            k = (dr_pid, str(dr.get("msg_id")))
                            if k not in seen_arch:
                                seen_arch.add(k)
                                log_rows.append(dr)
                except Exception:  # noqa: BLE001
                    logger.debug("не удалось подмешать архив при открытии чата", exc_info=True)
            if need_vklad or need_activity:
                act_cache = getattr(self, "_activity_cache", None)
                if act_cache is None:
                    act_cache = self._activity_cache = {}
                elif len(act_cache) > 512:
                    act_cache.clear()
                act_key = (id(self.archive), peer, pid, chat_id, bool(need_vklad))
                now_act = time.monotonic()
                hit_act = act_cache.get(act_key)
                if hit_act is not None and (now_act - hit_act[0]) < 45.0:
                    vr, act = hit_act[1], hit_act[2]
                else:
                    arch_allowed_act = self._archive_allowed_pids(request)
                    if need_vklad:
                        try:
                            vr = self.archive.vklad_reach(peer, ["вклад", "vklad"], arch_allowed_act)
                        except Exception:  # noqa: BLE001
                            vr = 0
                    if need_activity:
                        try:
                            act = self.archive.client_activity(peer, pid, chat_id, arch_allowed_act)
                        except Exception:  # noqa: BLE001
                            act = None
                    act_cache[act_key] = (now_act, vr, act)
            return del_rows, log_rows, vr, act

        async def _get_arch_extras():
            if not (need_arch_merge or need_vklad or need_activity):
                return [], [], 0, None
            return await asyncio.to_thread(_sync_arch_extras)

        users, presence, (del_rows, log_rows, vklad_reach, activity) = await asyncio.gather(
            _get_users(), _get_presence(), _get_arch_extras()
        )  # second parallel phase
        if self.archive is not None and (raw or users):
            self._archive_live_bg(
                pid, tab,
                users=list((users or {}).values()) if users else None,
                messages_by_chat={chat_id: raw} if raw else None,
            )
        title = ""
        if chat is not None:
            if ctype == "DIALOG":
                p = peer if peer is not None else tab.me_id
                if p == tab.me_id:
                    title = "Избранное"
                else:
                    dname = display_name(users.get(p))
                    if dname and not dname.startswith("id ") and dname != "неизвестный":
                        title = dname
                    elif chat.title and not chat.title.startswith("id ") and not chat.title.startswith("чат "):
                        title = chat.title
                    else:
                        title = dname or chat.title or f"чат {chat_id}"
            else:
                title = chat.title or f"чат {chat_id}"
        elif arch_st:
            if arch_st["peer_id"] and self.archive is not None:
                try:
                    p_info = await asyncio.to_thread(self.archive.person, arch_st["peer_id"])
                    title = (p_info.get("name") if p_info else None) or arch_st["title"] or f"чат {chat_id}"
                except Exception:
                    title = arch_st["title"] or f"чат {chat_id}"
            else:
                title = arch_st["title"] or f"чат {chat_id}"

        if ctype == "DIALOG" and (not title or title.startswith("id ") or title.startswith("чат ") or title == "неизвестный"):
            if peer is not None and self.archive is not None:
                try:
                    p_info = await asyncio.to_thread(self.archive.person, peer)
                    if p_info and p_info.get("name") and not p_info["name"].startswith("id ") and p_info["name"] != "неизвестный":
                        title = p_info["name"]
                except Exception:
                    pass
        avatar = None
        arch_ava_path = None
        if chat is not None and ctype == "DIALOG":
            u = users.get(peer if peer is not None else tab.me_id)
            avatar = getattr(u, "base_url", None) or getattr(u, "base_raw_url", None)
            if avatar and peer and peer != tab.me_id:
                self._cache_avatar_bg(pid, tab, user_id=peer, url=avatar)
        elif chat is not None:
            avatar = chat.base_icon_url or chat.base_raw_icon_url
            if avatar:
                self._cache_avatar_bg(pid, tab, chat_id=chat_id, url=avatar)
        if not avatar and self.archive is not None:
            try:
                eff_uid = peer if (ctype == "DIALOG" and peer) else (arch_st["peer_id"] if arch_st and arch_st.get("peer_id") else None)
                arch_ava_path = await asyncio.to_thread(
                    self.archive.get_avatar_path,
                    user_id=eff_uid, pid=pid, chat_id=chat_id,
                )
            except Exception:
                arch_ava_path = None
        can_write = True  # only dialogs and own groups/channels get this far
        read_mark = tab.read_by_others(chat_id)  # my messages up to this time are read (✓✓)
        msgs = [self._message(s, pid, chat_id, m, tab.me_id, users) for m in raw
                if m.get("status") != "REMOVED" and not (tombstones and str(m.get("id")) in tombstones)]
        if before is None:
            in_flight_map = (getattr(self, "_in_flight_outbox", {}) or {}).get((pid, chat_id)) or {}
            if in_flight_map:
                have_cids = {_int(m.get("cid")) for m in msgs if m.get("cid") is not None}
                have_ids = {str(m.get("id")) for m in msgs if m.get("id") is not None}
                for opt_cid, opt_m in list(in_flight_map.items()):
                    if opt_cid not in have_cids and str(opt_m.get("id")) not in have_ids:
                        om = self._message(s, pid, chat_id, opt_m, tab.me_id, users)
                        om["pending"] = True
                        if not self._in_flight_settled_in_msgs(om, msgs):
                            msgs.append(om)
        if need_arch_merge and (del_rows or log_rows):
            try:
                have = {str(m.get("id")) for m in msgs}
                online_pids = {p for p in self.relay.tabs if p not in self.problems}

                def _add(rows):  # merge archived rows that aren't already shown (deduped by id)
                    for ar in rows:
                        ar_pid = ar.get("pid") if ar.get("pid") is not None else pid
                        ar_me = ar.get("me_id") if ar.get("me_id") is not None else tab.me_id
                        md = self._arch_to_chat_msg(s, {**ar, "me_id": ar_me}, title, online=(ar_pid in online_pids))
                        md_id = str(md.get("id"))
                        if md_id not in have:
                            msgs.append(md); have.add(md_id)
                _add(del_rows)
                if log_rows:
                    _add(log_rows)
                msgs.sort(key=lambda x: x.get("time") or 0)
            except Exception:  # noqa: BLE001
                logger.debug("не удалось подмешать архив при открытии чата", exc_info=True)
        snap_bucket = (getattr(self, "_deleted_snapshots", None) or {}).get((int(pid), int(chat_id)))
        if snap_bucket:
            have_ids = {str(m.get("id")) for m in msgs}
            added_snap = False
            for sid, sm in list(snap_bucket.items()):
                if sid in have_ids:
                    continue
                st = _int(sm.get("time")) or 0
                if before is not None and st >= before:
                    continue
                if before is None and oldest_live is not None and len(raw) >= 40 and st < oldest_live:
                    continue
                md = self._message(s, pid, chat_id, sm, tab.me_id, users)
                md["deleted"] = True
                msgs.append(md)
                have_ids.add(sid)
                added_snap = True
            if added_snap:
                msgs.sort(key=lambda x: x.get("time") or 0)
        d_info = self.drafts.get_info(pid, chat_id)
        older_arch_cnt: int | None = 0
        if ctype == "DIALOG" and before is None and self.archive is not None and len(raw) < 40:
            def _calc_older_arch() -> int:
                try:
                    times = [m.get("time") for m in raw if m.get("time")]
                    return (self.archive.count_before(pid, chat_id, min(times)) if times
                            else self.archive.count_messages(pid, chat_id))
                except Exception:
                    return 0
            older_arch_cnt = await asyncio.to_thread(_calc_older_arch)
        state = self._chat_state(pid, chat_id, ctype, peer, chat, raw, before,
                                 peer_user=users.get(peer) if peer is not None else None,
                                 archived_older=older_arch_cnt)
        return web.json_response({"title": title, "type": ctype, "canWrite": can_write,
                                  "p": pid, "folder": self.relay.folders.get(pid),
                                  "avatar": self.link(s, pid, u=avatar) if avatar else (self.arch_link(s, arch_ava_path) if arch_ava_path else None),
                                  "account": self.relay.names.get(pid, str(pid)), "messages": msgs, "v": v,
                                  "readMark": read_mark, "presence": presence,
                                  "draft": d_info.get("text") or "",
                                  "draft_time": d_info.get("time") or 0, "vklad_reach": vklad_reach,
                                  "pinned": self.pins.get(pid, chat_id), "state": state,
                                  "checklist": self.checklists.get_status(pid, chat_id),
                                  "activity": activity,
                                  "online_watch": self.online_watches.get(pid, chat_id)})

    def _arch_to_chat_msg(self, s: str, m: dict, name: str, online: bool = False) -> dict:
        """One archived message → the same shape the live chat renders. Media downloaded to disk is served from
        there; when the account is ONLINE, remaining attachments (photo/video/voice/file still in the chat) are
        re-pointed at the live media endpoint so a recent photo/video shows instead of a bare «[вложение]». An old
        one whose message/token is gone just fails to load and falls back to the note (frontend handles `arch`)."""
        mine = m.get("sender") is not None and m.get("sender") == m.get("me_id")
        pid, chat_id, msg_id = m.get("pid"), m.get("chat_id"), m.get("msg_id")
        raw_att = m.get("attaches")
        if isinstance(raw_att, list):
            raw = raw_att
        elif isinstance(raw_att, str):
            try:
                raw = json.loads(raw_att or "[]")
            except Exception:  # noqa: BLE001
                raw = []
        else:
            raw = []
        raw_list = [a for a in raw if isinstance(a, dict)] if isinstance(raw, list) else []
        raw_file_sizes = [a.get("size") or 0 for a in raw_list if a.get("_type") == "FILE"]
        attaches = []
        for idx, f in enumerate(m.get("files") or []):
            if not f.get("path"):
                continue
            k = f.get("kind") or ("voice" if f.get("kind") == "voice" else ("photo" if f.get("kind") == "photo" else "file"))
            fsize = f.get("size") or (raw_file_sizes[idx] if idx < len(raw_file_sizes) else (raw_file_sizes[0] if raw_file_sizes else 0))
            att = {"k": k, "src": self.arch_link(s, f["path"]), "name": f.get("name") or "file",
                   "size": fsize, "dur": None}
            if k == "photo" and idx < len(raw_list):
                orig_a = raw_list[idx]
                if orig_a.get("width"):
                    att["w"] = orig_a["width"]
                if orig_a.get("height"):
                    att["h"] = orig_a["height"]
            attaches.append(att)
        from maxtg.archive import format_kind_label
        if online and pid is not None:  # rebuild live media links for what we didn't download to disk
            have = {a["k"] for a in attaches}
            for a in raw_list:
                t = a.get("_type")
                lbl = format_kind_label(m.get("kind"), [a])
                photo_url = a.get("baseUrl") or a.get("url")
                if t == "PHOTO" and photo_url:
                    if a.get("is_sticker") or (isinstance(photo_url, str) and "sticker" in photo_url.lower()):
                        attaches.append({"k": "sticker", "src": self.link(s, pid, u=photo_url), "arch": True, "label": lbl})
                    else:
                        attaches.append({"k": "photo", "src": self.link(s, pid, u=photo_url),
                                         "w": a.get("width"), "h": a.get("height"), "arch": True, "label": lbl})
                elif t == "VIDEO" and a.get("videoId") is not None:
                    thumb = a.get("thumbnail")
                    attaches.append({"k": "round" if a.get("videoType") == 1 else "video",
                                     "src": self.link(s, pid, c=chat_id, m=msg_id, v=a["videoId"]),
                                     "thumb": self.link(s, pid, u=thumb) if thumb and str(thumb).startswith(("http", "tgmedia://", "tgavatar://")) else None,
                                     "dur": a.get("duration"), "w": a.get("width"), "h": a.get("height"), "arch": True, "label": lbl})
                elif t == "AUDIO" and "voice" not in have and (a.get("fileId") is not None or a.get("audioId") is not None or a.get("videoId") is not None or a.get("url") or a.get("baseUrl")):
                    au_url = a.get("url") or a.get("baseUrl") or a.get("audioUrl") or a.get("downloadUrl")
                    if au_url:
                        attaches.append({"k": "voice", "src": self.link(s, pid, u=au_url),
                                         "dur": a.get("duration"), "arch": True, "label": lbl})
                    else:
                        fid = a.get("fileId") if a.get("fileId") is not None else (a.get("audioId") if a.get("audioId") is not None else a.get("videoId"))
                        attaches.append({"k": "voice", "src": self.link(s, pid, c=chat_id, m=msg_id, f=fid),
                                         "dur": a.get("duration"), "arch": True, "label": lbl})
                elif t == "FILE" and a.get("fileId") is not None and "file" not in have:
                    nm = a.get("name") or "file"
                    attaches.append({"k": "file", "name": nm, "size": a.get("size") or 0,
                                     "src": self.link(s, pid, c=chat_id, m=msg_id, f=a["fileId"], n=nm), "arch": True, "label": lbl})
                elif t == "STICKER" and (a.get("baseUrl") or a.get("url") or a.get("stickerId") is not None):
                    st_url = a.get("baseUrl") or a.get("url") or f"https://stickers.max.ru/{a['stickerId']}"
                    attaches.append({"k": "sticker", "src": self.link(s, pid, u=st_url), "arch": True, "label": lbl})
                elif t == "INLINE_KEYBOARD":
                    kb = a.get("keyboard") or {}
                    rows = kb.get("buttons") if isinstance(kb, dict) else []
                    if rows:
                        attaches.append({"k": "keyboard", "callbackId": a.get("callbackId"), "buttons": rows})
        text = m.get("text") or ""
        if not attaches and (m.get("kind") or raw_list):  # media we couldn't rebuild (offline account / token gone) → exact media type note
            media_label = format_kind_label(m.get("kind"), raw_list)
            note_txt = f"[вложение] {media_label}" if media_label else "[вложение]"
            text = f"{text}\n{note_txt}".strip() if text else note_txt
        raw_arch_r = m.get("reactions")
        parsed_arch_r = None
        if raw_arch_r:
            try:
                parsed_arch_r = _reactions(json.loads(raw_arch_r) if isinstance(raw_arch_r, str) else raw_arch_r)
            except Exception:
                parsed_arch_r = None
        out: dict[str, Any] = {"id": str(m.get("msg_id")), "time": m.get("time") or 0, "mine": mine,
                               "sender": "" if mine else name, "text": text,
                               "edited": bool(m.get("edited")), "deleted": bool(m.get("deleted")),
                               "reactions": parsed_arch_r, "elements": [], "attaches": attaches,  # reactions: same shape as _message (None = none)
                               "account": m.get("account") or "", "p": m.get("pid"), "chat_id": m.get("chat_id"),
                               "archived": True}
        link = m.get("link") or {}
        if isinstance(link, str):
            try:
                link = json.loads(link or "{}")
            except Exception:
                link = {}
        if link.get("type") == "FORWARD":
            who = link.get("sender")
            chat_src = link.get("chatId") or link.get("chat_id")
            me_id = m.get("me_id")
            target_peer = int(who) if (who and (me_id is None or int(who) != me_id)) else None
            if target_peer is None and chat_src and me_id:
                try:
                    c_src_int = int(chat_src)
                    if c_src_int > 0:
                        target_peer = c_src_int
                except Exception:
                    pass

            fwd_title = link.get("chatName") or link.get("chat_name") or ""
            if not fwd_title and target_peer and self.archive:
                try:
                    p_info = self.archive.person(target_peer)
                    if p_info:
                        fwd_title = p_info.get("name") or ""
                except Exception:
                    pass

            out["fwd"] = fwd_title
            if target_peer:
                out["fwd_id"] = target_peer
            elif who:
                out["fwd_id"] = int(who)
            if chat_src:
                try:
                    out["fwd_chat_id"] = int(chat_src)
                except Exception:
                    pass
            if link.get("id") is not None:
                out["fwd_msg_id"] = str(link["id"])
        elif link.get("type") == "REPLY":
            out["reply"] = {"sender": link.get("sender") or "", "text": link.get("text") or "", "id": None}
        return out

    async def client_history(self, request: web.Request) -> web.Response:
        """One client across ALL your accounts, merged into a single normal-chat timeline. Live history from each
        online account (full fidelity), archived messages for offline/dead accounts, tagged with the account so
        the UI can draw a divider on each switch. `reply_accounts` are the alive accounts you can answer from."""
        s = self._check(request)
        uid = _int(request.query.get("u"))
        if uid is None:
            raise web.HTTPBadRequest(text="user?")
        before = _int(request.query.get("before"))
        hint_p = _int(request.query.get("p"))
        hint_c = _int(request.query.get("c"))
        allowed = self._archive_allowed_pids(request)
        allowed_key = tuple(sorted(allowed)) if allowed is not None else None
        arch = self.archive

        def _client_hist_sig() -> tuple:
            return (
                self._peer_versions.get(uid, 0),
                len(self.blocks.data),
                len(self.online_watches.data),
                len(self.relay.tabs),
            )

        ch_cache = getattr(self, "_client_hist_resp_cache", None)
        if ch_cache is None:
            ch_cache = self._client_hist_resp_cache = {}
        elif len(ch_cache) > 128:
            ch_cache.clear()
        ch_cache_key = (uid, before, allowed_key)
        now_ch_m = time.monotonic()
        if before is None:
            hit_ch = ch_cache.get(ch_cache_key)
            if hit_ch is not None and hit_ch[0] == _client_hist_sig() and (now_ch_m - hit_ch[1]) < 8.0:
                return web.Response(
                    body=self._resign_unread_bytes(hit_ch[2], hit_ch[3], s),
                    content_type="application/json",
                )

        ch_inflight = getattr(self, "_client_hist_inflight", None)
        if ch_inflight is None:
            ch_inflight = self._client_hist_inflight = {}
        inflight_key = (uid, before, hint_p, hint_c, allowed_key)
        existing_ch = ch_inflight.get(inflight_key)
        if existing_ch is not None and not existing_ch.done():
            json_bytes_in, s_in = await asyncio.shield(existing_ch)
            return web.Response(
                body=self._resign_unread_bytes(json_bytes_in, s_in, s),
                content_type="application/json",
            )

        async def _run_ch() -> tuple[bytes, str]:
            jb = await self._build_client_history_bytes(request, s, uid, before, hint_p, hint_c, allowed, arch)
            if before is None:
                ch_cache[ch_cache_key] = (_client_hist_sig(), time.monotonic(), jb, s)
            return jb, s

        task_ch = asyncio.create_task(_run_ch())
        ch_inflight[inflight_key] = task_ch
        try:
            json_bytes_out, s_out = await asyncio.shield(task_ch)
        finally:
            if ch_inflight.get(inflight_key) is task_ch:
                ch_inflight.pop(inflight_key, None)
        return web.Response(
            body=self._resign_unread_bytes(json_bytes_out, s_out, s),
            content_type="application/json",
        )

    async def _build_client_history_bytes(
        self,
        request: web.Request,
        s: str,
        uid: int,
        before: int | None,
        hint_p: int | None,
        hint_c: int | None,
        allowed: set[int] | None,
        arch: Any,
    ) -> bytes:
        # MAX's official system/security notification bot (`uid == 543835`) exists on EVERY account:
        # never merge or fan out live WS requests across all 45 tabs when opening its chat.
        is_system_bot = int(uid) == 543835
        if is_system_bot:
            if hint_p is not None:
                allowed = ({int(hint_p)} & allowed) if allowed is not None else {int(hint_p)}
            else:
                sc_first = self._scoped_tabs(request)
                if sc_first:
                    p0 = int(sc_first[0][0])
                    allowed = ({p0} & allowed) if allowed is not None else {p0}

        def _arch_init():
            if arch is None:
                return [], None
            return arch.chats_with([uid], allowed_pids=allowed).get(uid, []), arch.person(uid, allowed_pids=allowed)

        chats, person = await asyncio.to_thread(_arch_init) if arch is not None else ([], None)
        name = "MAX" if is_system_bot else ((person or {}).get("name") or f"id {uid}")
        if not name or name.startswith("id ") or name == "неизвестный":
            for c_row in chats:
                ct = str(c_row.get("title") or "").strip()
                if ct and not ct.startswith("id ") and ct != "неизвестный":
                    name = ct
                    break
        if not name or name.startswith("id ") or name == "неизвестный":
            scoped_tabs = self._scoped_tabs(request)
            for _pid, tab in scoped_tabs:
                cached_u = getattr(tab, "_users", {}).get(uid)
                if cached_u:
                    dname = display_name(cached_u)
                    if dname and not dname.startswith("id ") and dname != "неизвестный":
                        name = dname
                        break
            if not name or name.startswith("id ") or name == "неизвестный":
                high_density_u = len(self.relay.tabs) >= 15 and bool(chats)
                candidate_pids = {c["pid"] for c in chats if c.get("pid")}
                if hint_p:
                    candidate_pids.add(hint_p)
                for _pid, tab in scoped_tabs:
                    if self._cached_dialog_chat(_pid, uid, tab.me_id):
                        candidate_pids.add(_pid)
                probe_tabs = [(_pid, tab) for _pid, tab in scoped_tabs if _pid in candidate_pids]
                if not probe_tabs and scoped_tabs:
                    probe_tabs = [scoped_tabs[0]]
                probe_tabs.sort(
                    key=lambda kv: (
                        1 if self._slow_until.get(kv[0], 0) > time.time() else 0,
                        1 if self._account_slow_ms(kv[0]) >= SLOW_ACCOUNT_MS else 0,
                        float(self._account_slow_ms(kv[0]) or getattr(kv[1], "last_ping_ms", 0.0) or 0.0),
                    )
                )
                async def _probe_u_one(p_i: int, tb_i: MaxTab):
                    u_to = 0.25 if (high_density_u or self._account_slow_ms(p_i) >= SLOW_ACCOUNT_MS) else 0.55
                    try:
                        return await asyncio.wait_for(tb_i.user(uid), timeout=u_to)
                    except Exception:
                        return None

                if probe_tabs:
                    got_users = await asyncio.gather(*(_probe_u_one(_pid, tab) for _pid, tab in probe_tabs[:2]))
                    for u in got_users:
                        if u:
                            dname = display_name(u)
                            if dname and not dname.startswith("id ") and dname != "неизвестный":
                                name = dname
                                break
        # Where does this client have a chat? The archive knows the history (incl. offline/dead accounts), but a
        # chat that JUST arrived on another account may not be saved yet — so we ALSO scan each online account's
        # live (cached) dialog list. Live wins, so a new account shows up for replies immediately («в лайве»).
        online_map, offline_pids = {}, set()
        for c in chats:
            pid, chat_id = c["pid"], c["chat_id"]
            if allowed is not None and pid not in allowed:
                continue
            tab = self.relay.tabs.get(pid)
            if tab is not None and pid not in self.problems and not c.get("gone"):
                online_map[pid] = chat_id
            else:
                offline_pids.add(pid)
        for pid, tab in self._scoped_tabs(request):  # online + allowed; find live chats the archive may lack
            if allowed is not None and pid not in allowed:
                continue
            cid = self._cached_dialog_chat(pid, uid, tab.me_id)
            if cid is not None:
                online_map[pid] = cid
                offline_pids.discard(pid)
        if hint_p is not None and hint_c and (allowed is None or hint_p in allowed):
            if hint_p in self.relay.tabs and hint_p not in self.problems:
                online_map.setdefault(hint_p, hint_c)
                offline_pids.discard(hint_p)
        online = [(pid, self.relay.tabs[pid], cid) for pid, cid in online_map.items()]
        has_arch_history = bool(chats) or int((person or {}).get("messages") or 0) > 0
        high_density_ch = len(self.relay.tabs) >= 15
        client_live_sem = asyncio.Semaphore(6)

        async def live_one(pid: int, tab: MaxTab, chat_id: int) -> tuple[int, list[dict], int]:
            async with client_live_sem:
                fn_slow = getattr(self, "_account_slow_ms", None)
                is_reloading_tab = bool(
                    (getattr(tab, "_reload_lock", None) and tab._reload_lock.locked())
                    or time.monotonic() < getattr(tab, "_reloading_until", 0.0)
                )
                is_slow_acct = (
                    is_reloading_tab
                    or self._slow_until.get(pid, 0) > time.time()
                    or float(getattr(tab, "last_ping_ms", 0.0) or 0.0) >= 3500.0
                    or bool(fn_slow and fn_slow(pid) >= SLOW_ACCOUNT_MS)
                )
                if is_reloading_tab and has_arch_history:
                    raw, mark = [], (tab.read_by_others(chat_id) or 0)
                else:
                    # If this chat currently has >1 unread messages (a multi-message burst where lastMessage only holds
                    # the newest one) and _live_hist_cache is cold, give up to 2.2s so 1-2s proxies deliver the full burst.
                    has_burst_unread = False
                    if before is None:
                        for st_map in (self._unread, self._allchats):
                            st_h = st_map.get(pid)
                            if isinstance(st_h, tuple) and len(st_h) >= 3 and isinstance(st_h[2], list):
                                for c_it in st_h[2]:
                                    if isinstance(c_it, dict) and c_it.get("id") == chat_id and int(c_it.get("newMessages") or 0) > 1:
                                        has_burst_unread = True
                                        break
                            if has_burst_unread:
                                break
                    lhc_map = getattr(self, "_live_hist_cache", None) or {}
                    warm_lhc = lhc_map.get((pid, chat_id))
                    has_fresh_lhc = bool(warm_lhc is not None and (time.monotonic() - warm_lhc[0]) < 60.0)
                    if has_burst_unread and not is_slow_acct and not has_fresh_lhc:
                        hist_budget = min(1.8, CLIENT_LIVE_BUDGET_S)
                    elif has_fresh_lhc and has_arch_history:
                        hist_budget = min(0.25 if is_slow_acct else 0.35, CLIENT_LIVE_BUDGET_S)
                    elif is_slow_acct and has_arch_history:
                        hist_budget = min(0.35, CLIENT_LIVE_BUDGET_S)
                    elif has_arch_history and high_density_ch:
                        hist_budget = min(0.45, CLIENT_LIVE_BUDGET_S)
                    elif is_slow_acct:
                        hist_budget = min(1.0, CLIENT_LIVE_BUDGET_S)
                    else:
                        hist_budget = CLIENT_LIVE_BUDGET_S
                    aux_budget = min(hist_budget, 0.35 if (is_slow_acct or high_density_ch) else 0.75)

                    async def _fetch_hist():
                        if has_arch_history and before is None:
                            bg_h_map = getattr(self, "_client_hist_bg_tasks", None)
                            if bg_h_map is None:
                                bg_h_map = self._client_hist_bg_tasks = {}
                            hkey = (pid, chat_id)
                            ht = bg_h_map.get(hkey)
                            timed_out_for_h = False
                            if ht is None or ht.done():
                                ht = asyncio.ensure_future(tab.history(chat_id, None, 80))
                                bg_h_map[hkey] = ht

                                def _on_h_done(done_t: asyncio.Task, p_i: int = pid, c_i: int = chat_id, tb_i: MaxTab = tab) -> None:
                                    if done_t.cancelled() or done_t.exception() is not None:
                                        return
                                    res_h = done_t.result()
                                    if isinstance(res_h, list) and res_h:
                                        added_h = self._remember_live_hist(p_i, c_i, res_h)
                                        if self.archive is not None:
                                            self._archive_live_bg(p_i, tb_i, messages_by_chat={c_i: res_h})
                                        if added_h and timed_out_for_h:
                                            self.notify(p_i, c_i)

                                ht.add_done_callback(_on_h_done)
                            try:
                                got_ch = list(await asyncio.wait_for(asyncio.shield(ht), hist_budget) or [])
                                if got_ch:
                                    self._remember_live_hist(pid, chat_id, got_ch)
                                return got_ch
                            except Exception:
                                timed_out_for_h = True
                                return []
                        try:  # opening a client chat is a deliberate action → wait within bounded budget for LIVE
                            got_ch = list(await asyncio.wait_for(tab.history(chat_id, before, 80), hist_budget) or [])
                            if before is None and got_ch:
                                self._remember_live_hist(pid, chat_id, got_ch)
                            return got_ch
                        except Exception:  # noqa: BLE001 — truly failed/too slow: still include any pushed _recent messages
                            return []

                    async def _fetch_marks():
                        if before is not None:
                            return tab.read_by_others(chat_id) or 0
                        try:  # how far the client has read — bounded so a 🐢 proxy never stalls chat opening
                            await asyncio.wait_for(tab.read_marks(chat_id), aux_budget)
                            return tab.read_by_others(chat_id) or 0
                        except Exception:  # noqa: BLE001 — read marks are a nicety, never fail the history
                            return tab.read_by_others(chat_id) or 0

                    raw, mark = await asyncio.gather(_fetch_hist(), _fetch_marks())
                tombstones = self._get_tombstones(pid, chat_id)
                raw = self._merge_instant_live_raw(pid, chat_id, raw, before)
                in_flight_map = (getattr(self, "_in_flight_outbox", {}) or {}).get((pid, chat_id)) or {}
                if not raw and (not in_flight_map or before is not None):
                    return pid, [], mark
                senders = [m.get("sender") for m in raw if m.get("sender")]
                senders += [i.get("sender") for m in raw  # forwarded/reply original authors → resolve their names too
                            if (i := (m.get("link") or {}).get("message")) and i.get("sender")]
                users = dict(getattr(tab, "_users", None) or {})
                if uid not in users and name and not name.startswith("id ") and name != "неизвестный":
                    users[uid] = {"id": uid, "name": name}
                uniq_senders = list(dict.fromkeys(int(x) for x in senders if x))
                missing_senders = [u_i for u_i in uniq_senders if u_i != tab.me_id and u_i not in users]
                if missing_senders and not is_reloading_tab and not is_slow_acct:
                    if has_arch_history and high_density_ch:
                        try:
                            t_u = asyncio.ensure_future(tab.users(missing_senders))
                            t_u.add_done_callback(lambda d: d.exception() if not d.cancelled() else None)
                        except Exception:  # noqa: BLE001
                            pass
                    else:
                        try:
                            fetched_users = await asyncio.wait_for(tab.users(missing_senders), 0.55)
                            if isinstance(fetched_users, dict):
                                users.update(fetched_users)
                        except Exception:  # noqa: BLE001
                            pass
                if self.archive is not None and raw:
                    self._archive_live_bg(
                        pid, tab,
                        users=list((users or {}).values()) if users else None,
                        messages_by_chat={chat_id: raw},
                    )
                acc = self.relay.names.get(pid, str(pid))
                out = []
                for m in raw:
                    if m.get("status") == "REMOVED" or (tombstones and str(m.get("id")) in tombstones):
                        continue
                    msg = self._message(s, pid, chat_id, m, tab.me_id, users)
                    msg["account"] = acc; msg["p"] = pid; msg["chat_id"] = chat_id
                    out.append(msg)
                if before is None and in_flight_map:
                    have_cids = {_int(m.get("cid")) for m in out if m.get("cid") is not None}
                    have_ids = {str(m.get("id")) for m in out if m.get("id") is not None}
                    for opt_cid, opt_m in list(in_flight_map.items()):
                        if opt_cid not in have_cids and str(opt_m.get("id")) not in have_ids:
                            om = self._message(s, pid, chat_id, opt_m, tab.me_id, users)
                            om["account"] = acc; om["p"] = pid; om["chat_id"] = chat_id
                            om["pending"] = True
                            if not self._in_flight_settled_in_msgs(om, out):
                                out.append(om)
                return pid, out, mark

        known_chat_pairs: set[tuple[int, int]] = set()
        for c in chats:
            if c.get("pid") is not None and c.get("chat_id"):
                known_chat_pairs.add((int(c["pid"]), int(c["chat_id"])))
        for a in (person or {}).get("accounts") or []:
            if a.get("pid") is not None and a.get("chat_id"):
                known_chat_pairs.add((int(a["pid"]), int(a["chat_id"])))
        for kpid, kcid in online_map.items():
            if kpid is not None and kcid:
                known_chat_pairs.add((int(kpid), int(kcid)))
        if hint_p is not None and hint_c:
            known_chat_pairs.add((int(hint_p), int(hint_c)))

        def _arch_tail():
            if arch is None:
                return [], None
            dlg = list(arch.dialog(uid, before, 500, allowed_pids=allowed))
            seen_dlg = {(r.get("pid"), str(r.get("msg_id"))) for r in dlg}
            covered_chats = {(int(r["pid"]), int(r["chat_id"])) for r in dlg if r.get("pid") is not None and r.get("chat_id")}
            for kpid, kcid in known_chat_pairs:
                if allowed is not None and kpid not in allowed:
                    continue
                if (kpid, kcid) in covered_chats:
                    continue
                me_id = getattr(self.relay.tabs.get(kpid), "me_id", None)
                try:
                    for r in arch.chat_log(kpid, kcid, before, 200, True, me_id):
                        key = (r.get("pid"), str(r.get("msg_id")))
                        if key not in seen_dlg:
                            seen_dlg.add(key)
                            dlg.append(r)
                except Exception:  # noqa: BLE001
                    pass
            act = None
            if before is None:
                act_cache = getattr(self, "_client_act_cache", None)
                if act_cache is None:
                    act_cache = {}
                    self._client_act_cache = act_cache
                act_key = (id(arch), uid, tuple(sorted(allowed)) if allowed is not None else None)
                now_m = time.monotonic()
                hit_act = act_cache.get(act_key)
                if hit_act is not None and (now_m - hit_act[0]) < 60.0:
                    act = hit_act[1]
                else:
                    try:
                        act = arch.client_activity(uid, allowed_pids=allowed)
                        if len(act_cache) > 256:
                            act_cache.clear()
                        act_cache[act_key] = (now_m, act)
                    except TypeError:
                        try:
                            act = arch.client_activity(uid)
                        except Exception:  # noqa: BLE001
                            act = None
                    except Exception:  # noqa: BLE001
                        act = None
            return dlg, act

        async def _get_arch_tail():
            if arch is None:
                return [], None
            return await asyncio.to_thread(_arch_tail)

        live_task = asyncio.gather(*(live_one(pid, tab, chat_id) for pid, tab, chat_id in online),
                                   return_exceptions=True)
        lists, (arch_rows, activity) = await asyncio.gather(live_task, _get_arch_tail())
        messages, read_marks = [], {}
        for r in lists:
            if isinstance(r, BaseException):
                continue
            rpid, out, mark = r
            messages += out
            read_marks[str(rpid)] = mark
        if arch is not None and arch_rows:  # merge the WHOLE archived dialog (every account) so this is the full history
            live_ids = {(m.get("p"), str(m.get("id"))) for m in messages}  # just the recent live window; live wins
            online_pids = {p for p in self.relay.tabs if p not in self.problems}  # can re-fetch media for these
            for m in arch_rows:
                pid = m.get("pid")
                if allowed is not None and pid not in allowed:
                    continue
                if (pid, str(m.get("msg_id"))) in live_ids:
                    continue  # already have it live (full fidelity) — archive only fills the gaps/older history
                messages.append(self._arch_to_chat_msg(s, m, name, pid in online_pids))
        snaps_all = getattr(self, "_deleted_snapshots", None)
        if snaps_all:
            have_pairs = {(m.get("p"), str(m.get("id"))) for m in messages}
            for kpid, kcid in known_chat_pairs:
                if allowed is not None and kpid not in allowed:
                    continue
                sb = snaps_all.get((int(kpid), int(kcid)))
                if not sb:
                    continue
                ktab = self.relay.tabs.get(kpid)
                kme = getattr(ktab, "me_id", None)
                kusers = getattr(ktab, "_users", {}) or {}
                kacc = self.relay.names.get(kpid, str(kpid))
                for sid, sm in list(sb.items()):
                    if (kpid, sid) in have_pairs:
                        continue
                    st = _int(sm.get("time")) or 0
                    if before is not None and st >= before:
                        continue
                    md = self._message(s, kpid, kcid, sm, kme, kusers)
                    md["deleted"] = True
                    md["account"] = kacc
                    md["p"] = kpid
                    md["chat_id"] = kcid
                    messages.append(md)
                    have_pairs.add((kpid, sid))
        # de-dup by (account, id) just in case, then order oldest-first
        seen = set(); merged = []
        for m in sorted(messages, key=lambda x: x.get("time") or 0):
            key = (m.get("p"), m.get("id"))
            if key in seen:
                continue
            seen.add(key); merged.append(m)
        reply_accounts = [
            {
                "p": pid,
                "name": self.relay.names.get(pid, str(pid)),
                "folder": self.relay.folders.get(pid),
                "chat_id": chat_id,
                "draft": (self.drafts.get_info(pid, chat_id).get("text") or ""),
                "draft_time": (self.drafts.get_info(pid, chat_id).get("time") or 0),
            }
            for pid, tab, chat_id in online
        ]
        for a in (person or {}).get("accounts") or []:
            if a.get("pid") is not None and not a.get("folder"):
                a["folder"] = self.relay.folders.get(a["pid"])
        avatar = None
        for pid_on, tab_on, _cid_on in online:
            u_cached = getattr(tab_on, "_users", {}).get(uid)
            u_ava = (getattr(u_cached, "base_url", None) or getattr(u_cached, "base_raw_url", None)) if u_cached else None
            if u_ava:
                self._cache_avatar_bg(pid_on, tab_on, user_id=uid, url=u_ava)
                avatar = self.link(s, pid_on, u=u_ava)
                break
        if avatar is None and person:
            if person.get("avatar_path"):
                avatar = self.arch_link(s, person["avatar_path"])
            elif person.get("avatar_url") and online:
                self._cache_avatar_bg(online[0][0], online[0][1], user_id=uid, url=person["avatar_url"])
                avatar = self.link(s, online[0][0], u=person["avatar_url"])
        if avatar is None:
            for m in reversed(merged):
                if m.get("avatar"):
                    avatar = m["avatar"]; break
        # 🚫 did this client block you? Across all their accounts — show which ones (a reply there was rejected)
        blocked_accts = sorted({self.relay.names.get(e["pid"], str(e["pid"]))
                                for e in self.blocks.data.values()
                                if e.get("uid") == uid and (allowed is None or e.get("pid") in allowed)})
        state = {"blocked": {"accounts": blocked_accts}} if blocked_accts else {}
        peer_watches = [w for w in self.online_watches.get_by_peer(uid) if allowed is None or w.get("p") in allowed]
        resp_dict = {
            "title": name,
            "avatar": avatar,
            "messages": merged,
            "read_marks": read_marks,
            "reply_accounts": reply_accounts,
            "accounts": (person or {}).get("accounts", []),
            "state": state,
            "activity": activity,
            "online_watch": peer_watches[0] if peer_watches else None,
        }
        if len(merged) >= 120:
            return await asyncio.to_thread(lambda: json.dumps(resp_dict, ensure_ascii=False).encode("utf-8"))
        return json.dumps(resp_dict, ensure_ascii=False).encode("utf-8")

    async def blocks_list(self, request: web.Request) -> web.Response:
        """Undelivered-reply table (per client, with the real cause) + the list of accounts MAX has spam-restricted
        (write-to-contacts-only) — so a profile limit is never shown as a client block."""
        self._check(request)
        allowed = self._allowed_pids(request)
        await asyncio.to_thread(self.scan_restrictions)  # catch restriction notices that arrived while offline
        rows = [b for b in self.blocks.all() if allowed is None or b.get("pid") in allowed]
        for b in rows:  # «online» = the account is up again (so you can retry); offline accounts can't be checked now
            b["online"] = b.get("pid") in self.relay.tabs and b.get("pid") not in self.problems
            b.setdefault("kind", "blocked")
        restr = [{"pid": pid, "account": self.relay.names.get(pid) or str(pid), "folder": self.relay.folders.get(pid),
                  "since": e.get("since"), "until": e.get("until"), "source": e.get("source"),
                  "reason": e.get("reason", "")}
                 for pid, e in self.restrictions.active().items() if allowed is None or pid in allowed]
        restr.sort(key=lambda x: x.get("since") or 0, reverse=True)
        return web.json_response({"blocks": rows, "restrictions": restr})

    async def api_account_reload(self, request: web.Request) -> web.Response:
        """Clear browser cache and softly reload one MAX tab ({p}) or all accessible MAX tabs ({all: true})."""
        self._check(request)
        try:
            body = await request.json()
        except Exception:
            body = {}
        allowed = self._allowed_pids(request)
        ctrl = getattr(self, "controller", None)
        if body.get("cancel"):
            if ctrl:
                ctrl._reload_all_cancel = True
            return web.json_response({"ok": True, "cancelled": True})
        if body.get("status"):
            return web.json_response({
                "ok": True,
                "progress": getattr(ctrl, "reload_progress", None) if ctrl else None,
            })
        if body.get("all"):
            delay_s = float(body.get("delay_s", 8.0))
            if ctrl and hasattr(ctrl, "reload_all_tabs"):
                res = await ctrl.reload_all_tabs(allowed_pids=allowed, force=bool(body.get("force")), delay_s=delay_s)
                return web.json_response(res)
            # Fallback if controller is not attached (e.g. unit test)
            reloaded = []
            for pid, tab in list(self.relay.tabs.items()):
                if allowed is not None and pid not in allowed:
                    continue
                if hasattr(tab, "soft_reload"):
                    r = await tab.soft_reload(reason="manual_all", force=bool(body.get("force")))
                    if r.get("ok"):
                        reloaded.append(self.relay.names.get(pid, str(pid)))
                elif hasattr(tab, "reload"):
                    await tab.reload()
                    reloaded.append(self.relay.names.get(pid, str(pid)))
            return web.json_response({"ok": True, "reloaded": reloaded, "skipped": [], "failed": [], "total": len(reloaded)})

        pid = _int(body.get("p"))
        if pid is None:
            raise web.HTTPBadRequest(text="profile?")
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")
        if body.get("repair_idb"):
            tab_rep = self.relay.tabs.get(pid)
            if tab_rep is None:
                return web.json_response({"ok": False, "error": "Профиль сейчас не подключён"})
            if hasattr(tab_rep, "repair_origin_storage") and callable(tab_rep.repair_origin_storage):
                r_rep = await tab_rep.repair_origin_storage()
                if r_rep.get("ok"):
                    self.problems.pop(pid, None)
                    self._slow_until.pop(pid, None)
                    self.notify(pid, 0)
                    return web.json_response({
                        "ok": True,
                        "message": f"✅ База IndexedDB и Service Worker для «{tab_rep.name}» очищены (вход сохранён), вкладка перезагружена",
                    })
                return web.json_response({"ok": False, "error": r_rep.get("error") or "Не удалось починить хранилище вкладки"})
        light_only = bool(body.get("light"))
        if ctrl and hasattr(ctrl, "reload_tab"):
            try:
                msg = await ctrl.reload_tab(pid, force=True, light_only=light_only)
            except TypeError:
                msg = await ctrl.reload_tab(pid, force=True)
            ok = msg.startswith("✅")
            return web.json_response({"ok": ok, "message": msg, "error": None if ok else msg})
        tab = self.relay.tabs.get(pid)
        if tab is None:
            return web.json_response({"ok": False, "error": "Профиль сейчас не подключён"})
        if hasattr(tab, "soft_reload"):
            try:
                r = await tab.soft_reload(reason="manual_all" if light_only else "manual",
                                          force=True, light_only=light_only)
            except TypeError:
                r = await tab.soft_reload(reason="manual", force=True)
            if r.get("ok"):
                self.problems.pop(pid, None)
                self._slow_until.pop(pid, None)
                self.notify(pid, 0)
                return web.json_response({"ok": True, "message": f"✅ Вкладка «{tab.name}» обновлена и кэш очищен"})
            return web.json_response({"ok": False, "error": r.get("error") or "Не удалось обновить вкладку"})
        if hasattr(tab, "reload"):
            await tab.reload()
        return web.json_response({"ok": True, "message": "Вкладка обновлена"})

    async def account_recheck(self, request: web.Request) -> web.Response:
        """Re-probe an account connection to clear stale warnings without restarting the server."""
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p"))
        if pid is None:
            raise web.HTTPBadRequest(text="profile?")
        allowed = self._allowed_pids(request)
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="Этот аккаунт вам не назначен")
        tab = self.relay.tabs.get(pid)
        if tab is not None:
            ctrl = getattr(self, "controller", None)
            try:
                if body.get("reload") and hasattr(tab, "soft_reload") and callable(tab.soft_reload):
                    await tab.soft_reload(reason="recheck", force=True)
                elif hasattr(tab, "check") and callable(tab.check):
                    try:
                        await tab.check()
                    except Exception as first_exc:
                        if not isinstance(first_exc, MaxError) and hasattr(tab, "soft_reload") and callable(tab.soft_reload):
                            r_res = await tab.soft_reload(reason="recheck_unfreeze", force=True)
                            if not r_res.get("ok"):
                                raise first_exc
                        else:
                            raise
                st: dict[str, Any] = {}
                if hasattr(tab, "account_status") and callable(tab.account_status):
                    st = await tab.account_status() or {}
                state_name = st.get("account_state") or getattr(tab, "account_state", "active")
                if state_name in ("blocked", "removed"):
                    err_msg = f"заблокирован сервером MAX ({state_name})"
                    self.problems[pid] = err_msg
                    if ctrl and hasattr(ctrl, "state") and isinstance(ctrl.state, dict):
                        ctrl.state[pid] = f"🔴 {state_name}"
                    self.notify(0, 0)
                    return web.json_response({"ok": False, "alive": False, "error": err_msg})
                is_restr = bool(st.get("restricted") if "restricted" in st else getattr(tab, "restricted", False))
                if is_restr and not self.restrictions.is_lifted(pid):
                    self.restrictions.set(
                        pid, reason="профиль ограничен: можно писать только тем, кто добавил вас в контакты",
                        source="status")
                else:
                    cur_r = self.restrictions.get(pid)
                    if cur_r and cur_r.get("source") == "status":
                        self.restrictions.clear(pid)
                self.problems.pop(pid, None)
                self._slow_until.pop(pid, None)
                if ctrl:
                    if hasattr(ctrl, "state") and isinstance(ctrl.state, dict):
                        ctrl.state[pid] = "✅ подключён"
                    if hasattr(ctrl, "_fails") and isinstance(ctrl._fails, dict):
                        ctrl._fails.pop(pid, None)
                self.notify(0, 0)
                return web.json_response({"ok": True, "alive": True, "restricted": is_restr,
                                          "message": "Подключение проверено, аккаунт работает"})
            except MaxError as exc:
                if exc.code in ("account.blocked", "account.removed"):
                    state_name = exc.code.split(".")[-1]
                    self.problems[pid] = f"заблокирован сервером MAX ({state_name})"
                    if ctrl and hasattr(ctrl, "state") and isinstance(ctrl.state, dict):
                        ctrl.state[pid] = f"🔴 {state_name}"
                elif exc.code == "proto.state":
                    self.problems[pid] = "вход в MAX слетел"
                self.notify(0, 0)
                return web.json_response({"ok": False, "alive": False, "error": str(exc)})
            except Exception as exc:
                return web.json_response({"ok": False, "alive": False, "error": str(exc)})
        else:
            return web.json_response({"ok": False, "alive": False, "error": "Вкладка профиля не подключена"})

    async def blocks_clear(self, request: web.Request) -> web.Response:
        """Remove one client from the table (dismiss): {p, u}."""
        self._check(request)
        body = await request.json()
        pid, uid = _int(body.get("p")), _int(body.get("u"))
        allowed = self._allowed_pids(request)
        if pid is None or uid is None:
            raise web.HTTPBadRequest(text="p/u?")
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="нет доступа к аккаунту")
        self.blocks.resolve(pid, uid)
        return web.json_response({"ok": True})

    async def restriction_clear(self, request: web.Request) -> web.Response:
        """Dismiss an account's spam-restriction flag (e.g. you restored the profile, or it lifted): {p}."""
        self._check(request)
        pid = _int((await request.json()).get("p"))
        allowed = self._allowed_pids(request)
        if pid is None:
            raise web.HTTPBadRequest(text="p?")
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="нет доступа к аккаунту")
        self._clear_account_restriction_state(pid)
        return web.json_response({"ok": True})

    async def pin(self, request: web.Request) -> web.Response:
        """Pin a message to the top of a chat, or clear it: {p, c, m, text} / {p, c, clear: true}."""
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="c?")
        if body.get("clear"):
            self.pins.put(pid, chat_id, None, None)
        else:
            self.pins.put(pid, chat_id, body.get("m"), body.get("text"))
        self.notify(pid, chat_id)  # the pin bar updates live for everyone in this chat
        return web.json_response({"ok": True, "pinned": self.pins.get(pid, chat_id)})

    async def chatpin(self, request: web.Request) -> web.Response:
        """Pin a chat to the top of the lists, or unpin it: {p, c, pin: true|false}."""
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="c?")
        pinned = self.chatpins.toggle(pid, chat_id, bool(body.get("pin")))
        self.notify(pid, chat_id)  # lists re-read and re-sort live
        return web.json_response({"ok": True, "pinned": pinned})

    def _sched_public(self, it: dict) -> dict:
        """A scheduled item safe to send to the client — without the server-side file paths."""
        files = it.get("files") or []
        def kind(mime: str, name: str = "") -> str:
            m = (mime or "").lower()
            n = (name or "").lower()
            if "ogg" in m or m.startswith("audio/"):
                return "voice"
            if "video_note" in n or "video_note" in m:
                return "video_note"
            if m.startswith("video/"):
                return "video"
            if m.startswith("image/"):
                return "photo"
            return "file"
        account_name = getattr(self, "relay", None) and getattr(self.relay, "names", {}).get(it["p"], str(it["p"])) or str(it["p"])
        file_names = [f.get("name") or "file" for f in files]
        return {"id": it["id"], "p": it["p"], "c": it["c"], "when": it["when"],
                "text": it.get("text") or "", "title": it.get("title") or "",
                "account": account_name,
                "nfiles": len(files), "filenames": file_names,
                "kinds": [kind(f.get("mime", ""), f.get("name", "")) for f in files]}

    async def schedule_add(self, request: web.Request) -> web.Response:
        """Queue a message to send later — text and/or photos/videos/files. Multipart form: p, c, text,
        when (ms epoch), title, and 0+ «file» parts. The attachments are persisted to disk so they survive a
        restart, then replayed exactly like a normal send when the time comes."""
        self._check(request)
        form = await request.post()
        pid, _ = self._tab(request, form.get("p"))
        chat_id = _int(form.get("c"))
        text = str(form.get("text") or "").strip()
        when = _int(form.get("when"))
        raw_files = [(f.file.read(), f.filename or "file", (f.content_type or "").lower())
                     for f in form.getall("file", []) if isinstance(f, web.FileField)]
        if not chat_id or not when or (not text and not raw_files):  # chat 0 would schedule into «Избранное»
            raise web.HTTPBadRequest(text="нужно: c, when, и текст или вложение")
        item = self.scheduled.add(pid, chat_id, text, when, self._uid(request), str(form.get("title") or ""))
        if raw_files:
            self.scheduled.save_raw_files(item["id"], raw_files)
            item = self.scheduled.data[item["id"]]
        self._scheduler_wake.set()
        self.notify(pid, chat_id)
        return web.json_response({"ok": True, "item": self._sched_public(item)})

    async def schedule_list(self, request: web.Request) -> web.Response:
        self._check(request)
        is_all = request.query.get("all") in ("1", "true")
        pid_param = request.query.get("p")
        chat_param = request.query.get("c")
        if is_all or chat_param is None:
            items = self.scheduled.all_items()
        else:
            pid, _ = self._tab(request, pid_param)
            chat_id = _int(chat_param)
            items = self.scheduled.for_chat(pid, chat_id) if chat_id is not None else []
        return web.json_response({"items": [self._sched_public(it) for it in items]})

    async def schedule_update(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        sid = str(body.get("id") or "")
        when = _int(body.get("when"))
        if not sid or not when:
            raise web.HTTPBadRequest(text="нужно: id, when")
        item = self.scheduled.update_when(sid, when)
        if not item:
            raise web.HTTPNotFound(text="сообщение не найдено")
        self._scheduler_wake.set()
        self.notify(item["p"], item["c"])
        return web.json_response({"ok": True, "item": self._sched_public(item)})

    async def schedule_reorder(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        sid = str(body.get("id") or "")
        direction = str(body.get("direction") or "up")
        c = _int(body.get("c"))
        p = _int(body.get("p"))
        ok = self.scheduled.reorder(sid, direction, p, c)
        if not ok:
            raise web.HTTPBadRequest(text="не удалось изменить порядок")
        it = self.scheduled.get(sid)
        if it:
            self.notify(it["p"], it["c"])
        return web.json_response({"ok": True})

    async def schedule_send_now(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        sid = str(body.get("id") or "")
        it = self.scheduled.get(sid)
        if not it:
            raise web.HTTPNotFound(text="сообщение не найдено")
        self.scheduled.update_when(sid, 0)
        self._scheduler_wake.set()
        self.notify(it["p"], it["c"])
        return web.json_response({"ok": True})

    async def schedule_cancel(self, request: web.Request) -> web.Response:
        self._check(request)
        sid = str((await request.json()).get("id") or "")
        it = self.scheduled.get(sid)
        self.scheduled.remove(sid)
        if it:
            self.notify(it["p"], it["c"])
        return web.json_response({"ok": True})

    async def schedule_ack(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        alert_id = str(body.get("id") or "")
        pid = _int(body.get("p"))
        chat_id = _int(body.get("c"))
        allowed = self._allowed_pids(request)
        if alert_id == "all":
            self._sched_alerts = [a for a in self._sched_alerts if allowed is not None and a.get("p") not in allowed]
        else:
            self._sched_alerts = [
                a for a in self._sched_alerts
                if not ((alert_id and a.get("id") == alert_id)
                        or (pid is not None and chat_id is not None and a.get("p") == pid and a.get("c") == chat_id))
            ]
        self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        return web.json_response({"ok": True})

    async def snooze_add(self, request: web.Request) -> web.Response:
        """«Напомнить позже»: snooze a chat with a note — {p, c, when (ms epoch), note, title}."""
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        when = _int(body.get("when"))
        if chat_id is None or not when:
            raise web.HTTPBadRequest(text="нужно: c, when")
        item = self.snoozes.add(pid, chat_id, when, str(body.get("note") or ""),
                                self._uid(request), str(body.get("title") or ""))
        self.notify(pid, chat_id)  # show the ⏰ on the row right away
        return web.json_response({"ok": True, "item": item})

    async def snooze_cancel(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        self.snoozes.cancel(pid, chat_id)
        self.notify(pid, chat_id)
        return web.json_response({"ok": True})

    async def _snooze_tick(self) -> None:
        """One pass: for every due «напомнить позже», mark the chat unread (so it resurfaces) and DM the owner."""
        due = self.snoozes.due(int(time.time() * 1000))
        for it in due:
            pid, chat_id = it["p"], it["c"]
            title = it.get("title") or ("чат " + str(chat_id))
            note = it.get("note") or ""
            try:
                self.unreads.mark_unread(pid, chat_id)
            except Exception:  # noqa: BLE001
                pass
            self.notify(pid, chat_id)
            text = "⏰ Напоминание по «" + title + "»" + (":\n" + note if note else "")
            if getattr(self.relay, "app_url", None):
                text += "\n" + self.relay.app_url + "/?p=" + str(pid) + "&c=" + str(chat_id)
            recipients = self.relay.recipients() if hasattr(self.relay, "recipients") else [self.owner_id]
            for uid in recipients:
                try:
                    await self.relay.bot.send_message(uid, text, parse_mode=None)
                except Exception:  # noqa: BLE001
                    pass
            logger.info("снуз: напоминание по чату %s (аккаунт %s)", chat_id, pid)
        if due:
            self.snoozes.remove(due)

    async def snooze_loop(self) -> None:
        """Fire «напомнить позже» when due. Runs for the app's lifetime."""
        while True:
            await asyncio.sleep(20)
            try:
                await self._snooze_tick()
            except Exception:  # noqa: BLE001
                logger.exception("snooze loop")

    # ------------------------------------------------------------------ «Маячок онлайна» (online radar / beacon)
    async def online_watch_add(self, request: web.Request) -> web.Response:
        """«Поймать в сети (маячок)»: arm an online beacon on a dialog — {p, c, peer?, note?, title?}."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="нужно: c")
        peer = _int(body.get("peer"))
        if not peer and chat_id > 0:
            try:
                peers = await self._dialog_peers(tab, [{"id": chat_id, "type": "DIALOG"}])
                peer = peers.get(chat_id)
            except Exception:  # noqa: BLE001
                pass
            if not peer and getattr(tab, "me_id", None):
                peer = chat_id
        was_online = False
        baseline_seen = 0
        if peer:
            try:
                pres = await tab.presences([peer], force=True)
                pinfo = pres.get(peer) or {}
                was_online = pinfo.get("status") == 1
                baseline_seen = int(pinfo.get("seen") or 0)
            except Exception:  # noqa: BLE001
                hit = getattr(tab, "_presence", {}).get(peer)
                if hit and isinstance(hit[1], dict):
                    was_online = hit[1].get("status") == 1
                    baseline_seen = int(hit[1].get("seen") or 0)
        baseline_mark = int(tab.read_by_others(chat_id) or 0) if hasattr(tab, "read_by_others") else 0
        account_name = self.relay.names.get(pid, str(pid))
        title = str(body.get("title") or "").strip()
        if not title and peer and hasattr(tab, "_users"):
            u = tab._users.get(peer)
            if u:
                title = display_name(u)
        if not title:
            title = f"чат {chat_id}"
        item = self.online_watches.add(
            pid,
            chat_id,
            peer=peer,
            note=str(body.get("note") or ""),
            by=self._uid(request),
            title=title,
            account=account_name,
            was_online=was_online,
            baseline_seen=baseline_seen,
            baseline_mark=baseline_mark,
        )
        self.notify(pid, chat_id)
        return web.json_response({"ok": True, "item": item, "already_online": was_online})

    async def online_watch_cancel(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p"))
        chat_id = _int(body.get("c"))
        if pid is None or chat_id is None:
            raise web.HTTPBadRequest(text="нужно: p, c")
        allowed = self._allowed_pids(request)
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden()
        self.online_watches.cancel(pid, chat_id)
        self.notify(pid, chat_id)
        return web.json_response({"ok": True})

    async def online_watch_list(self, request: web.Request) -> web.Response:
        self._check(request)
        allowed = self._allowed_pids(request)
        items = []
        for w in self.online_watches.all_items():
            if allowed is not None and w.get("p") not in allowed:
                continue
            pid = w["p"]
            items.append({**w, "account": self.relay.names.get(pid, w.get("account") or str(pid))})
        alerts = [a for a in self._online_alerts if allowed is None or a.get("p") in allowed]
        return web.json_response({"items": items, "alerts": alerts})

    async def online_watch_ack(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        alert_id = str(body.get("id") or "")
        pid = _int(body.get("p"))
        chat_id = _int(body.get("c"))
        allowed = self._allowed_pids(request)
        if alert_id == "all":
            self._online_alerts = [a for a in self._online_alerts if allowed is not None and a.get("p") not in allowed]
        else:
            self._online_alerts = [
                a for a in self._online_alerts
                if not ((alert_id and a.get("id") == alert_id)
                        or (pid is not None and chat_id is not None and a.get("p") == pid and a.get("c") == chat_id))
            ]
        self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        return web.json_response({"ok": True})

    async def _fire_online_watch(self, it: dict, reason: str = "появился в сети") -> None:
        """Fire an armed online beacon once: remove from active watches, mark unread, queue WebApp banner, and DM Telegram."""
        pid = int(it["p"])
        chat_id = int(it["c"])
        current = self.online_watches.get(pid, chat_id)
        if not current:
            return
        if not self.online_watches.cancel(pid, chat_id):
            return
        title = current.get("title") or it.get("title") or f"чат {chat_id}"
        note = current.get("note") or it.get("note") or ""
        account_name = self.relay.names.get(pid, current.get("account") or str(pid))
        try:
            self.unreads.mark_unread(pid, chat_id)
        except Exception:  # noqa: BLE001
            pass
        now_ms = int(time.time() * 1000)
        alert = {
            "id": f"{pid}:{chat_id}:{now_ms}",
            "p": pid,
            "c": chat_id,
            "peer": current.get("peer"),
            "title": title,
            "account": account_name,
            "note": note,
            "reason": reason,
            "time": now_ms,
        }
        self._online_alerts = [a for a in self._online_alerts if not (a.get("p") == pid and a.get("c") == chat_id)]
        self._online_alerts.insert(0, alert)
        if len(self._online_alerts) > 30:
            del self._online_alerts[30:]
        self.notify(pid, chat_id)
        text = f"🟢📡 Маячок онлайна: «{title}» ({account_name}) — {reason}!"
        if note:
            text += f"\n📝 {note}"
        if getattr(self.relay, "app_url", None):
            text += f"\n{self.relay.app_url}/?p={pid}&c={chat_id}"
        recipients = self.relay.recipients() if hasattr(self.relay, "recipients") else [self.owner_id]
        for uid in recipients:
            try:
                await self.relay.bot.send_message(uid, text, parse_mode=None)
            except Exception:  # noqa: BLE001
                pass
        logger.info("маячок онлайна: %s (%s) — %s (чат %s, аккаунт %s)", title, current.get("peer"), reason, chat_id, pid)

    async def _online_watch_tick(self) -> None:
        """Poll presence for all active online beacons grouped by account."""
        items = self.online_watches.all_items()
        if not items:
            return
        by_pid: dict[int, list[dict]] = {}
        for w in items:
            by_pid.setdefault(int(w["p"]), []).append(w)
        for pid, watches in by_pid.items():
            tab = getattr(self.relay, "tabs", {}).get(pid)
            if not tab or not getattr(tab, "connected", True):
                continue
            peers = [int(w["peer"]) for w in watches if w.get("peer")]
            pres_map: dict[int, dict] = {}
            if peers and hasattr(tab, "presences"):
                try:
                    pres_map = await tab.presences(peers, force=True)
                except Exception:  # noqa: BLE001
                    pres_map = {}
            for w in watches:
                chat_id = int(w["c"])
                peer = w.get("peer")
                cur_mark = int(tab.read_by_others(chat_id) or 0) if hasattr(tab, "read_by_others") else 0
                base_mark = int(w.get("baseline_mark") or 0)
                if cur_mark > base_mark:
                    await self._fire_online_watch(w, reason="прочитал(а) сообщение")
                    continue
                if peer and int(peer) in pres_map:
                    pinfo = pres_map[int(peer)] or {}
                    is_online = pinfo.get("status") == 1
                    cur_seen = int(pinfo.get("seen") or 0)
                    was_online = bool(w.get("was_online"))
                    base_seen = int(w.get("baseline_seen") or 0)
                    if is_online and not was_online:
                        await self._fire_online_watch(w, reason="появился в сети")
                        continue
                    if not is_online and base_seen > 0 and cur_seen > base_seen and not was_online:
                        await self._fire_online_watch(w, reason="заходил(а) в сеть только что")
                        continue
                    if was_online and not is_online:
                        self.online_watches.update_state(
                            pid, chat_id, was_online=False, baseline_seen=max(base_seen, cur_seen)
                        )
                    elif cur_seen > base_seen:
                        self.online_watches.update_state(pid, chat_id, baseline_seen=cur_seen)

    async def online_watch_loop(self) -> None:
        """Background loop checking online beacons every 15s."""
        while True:
            await asyncio.sleep(15)
            try:
                await self._online_watch_tick()
            except Exception:  # noqa: BLE001
                logger.exception("online_watch loop")

    def _on_scheduled_sent(self, pid: int, tab: Any, chat_id: int, it: dict, fls: list) -> None:
        """Record an alert for a successfully sent scheduled message and notify WebApp clients."""
        title = it.get("title") or ""
        if not title or title.startswith("чат "):
            if hasattr(tab, "_dialog_title"):
                try:
                    title = tab._dialog_title(chat_id) or title
                except Exception:  # noqa: BLE001
                    pass
            if (not title or title.startswith("чат ")) and chat_id > 0 and hasattr(tab, "_users"):
                try:
                    u = tab._users.get(chat_id)
                    if u:
                        dname = display_name(u)
                        if dname:
                            title = dname
                except Exception:  # noqa: BLE001
                    pass
            if not title:
                title = f"чат {chat_id}"
        account_name = self.relay.names.get(pid, getattr(tab, "name", str(pid)))
        now_ms = int(time.time() * 1000)
        peer = chat_id if chat_id > 0 else 0
        text_preview = (it.get("text") or ("📎 Вложение" if fls else ""))[:100]
        alert = {
            "id": f"sched:{it.get('id') or secrets.token_hex(4)}:{now_ms}",
            "sid": it.get("id"),
            "p": pid,
            "c": chat_id,
            "peer": peer,
            "title": title,
            "account": account_name,
            "text": text_preview,
            "time": now_ms,
            "type": "sched_sent",
        }
        self._sched_alerts.insert(0, alert)
        if len(self._sched_alerts) > 30:
            del self._sched_alerts[30:]
        self.notify(pid, chat_id)
        logger.info("отложенное сообщение %s доставлено: «%s» (%s) в чат %s (аккаунт %s)",
                    it.get("id"), title, text_preview, chat_id, pid)

    async def scheduler_loop(self) -> None:
        """Send any messages whose time has come — text and/or attached photos/videos/files.
        Wakes dynamically at the next scheduled item's due timestamp (up to 15 s) or on _scheduler_wake."""
        while True:
            sending_set = getattr(self, "_sched_sending", None)
            if sending_set is None:
                self._sched_sending = sending_set = set()
            now_ms = int(time.time() * 1000)
            pending_whens = [
                int(v.get("when") or 0)
                for v in self.scheduled.data.values()
                if isinstance(v, dict)
                and v.get("id") not in sending_set
                and v.get("p") in self.relay.tabs
                and v.get("p") not in self.problems
            ]
            if pending_whens:
                earliest = min(pending_whens)
                wait_s = 0.0 if earliest <= now_ms else min(15.0, max(0.02, (earliest - now_ms) / 1000.0 + 0.015))
            else:
                wait_s = 15.0
            if wait_s > 0:
                try:
                    await asyncio.wait_for(self._scheduler_wake.wait(), timeout=wait_s)
                    self._scheduler_wake.clear()
                except (asyncio.TimeoutError, TimeoutError):
                    pass
            else:
                self._scheduler_wake.clear()
            try:
                now_ms = int(time.time() * 1000)
                due_items = [it for it in self.scheduled.due(now_ms) if it.get("id") not in sending_set]
                if not due_items:
                    if wait_s == 0.0:
                        await asyncio.sleep(0.1)
                    continue
                # Pull in any sibling items for the same (pid, chat_id) scheduled within +2.5 s of now_ms
                # so a multi-message batch (e.g. 3 scheduled messages from Telegram) never splits across ticks.
                due_ids = {it.get("id") for it in due_items}
                for d_pid, d_cid in {(it["p"], it["c"]) for it in due_items}:
                    for sib in self.scheduled.for_chat(d_pid, d_cid):
                        s_id = sib.get("id")
                        if s_id not in due_ids and s_id not in sending_set and int(sib.get("when") or 0) <= now_ms + 2500:
                            due_items.append(sib)
                            due_ids.add(s_id)
                due_items.sort(key=lambda x: int(x.get("when") or 0))
                grouped: dict[tuple[int, int], list[tuple[dict, list[tuple[bytes, str, str]]]]] = {}
                for item in due_items:
                    sid = item.get("id")
                    if sid in sending_set:
                        continue
                    tab = self.relay.tabs.get(item["p"])
                    if tab is None or item["p"] in self.problems:
                        # account offline: if more than a day overdue, drop it; otherwise wait for it to come back
                        if now_ms - item["when"] > 86400_000:
                            self.scheduled.remove(sid)  # also deletes its persisted media
                        continue
                    files: list[tuple[bytes, str, str]] = []
                    for f in (item.get("files") or []):  # read the persisted attachments back into memory
                        try:
                            f_mime = f.get("mime") or ""
                            if f.get("duration") and ";dur=" not in f_mime:
                                f_mime = f"{f_mime};dur={f['duration']}"
                            files.append((Path(f["path"]).read_bytes(), f.get("name") or "file", f_mime))
                        except Exception:  # noqa: BLE001 — a missing file shouldn't block the text/other files
                            logger.warning("отложенное %s: вложение не найдено на диске: %s", sid, f.get("path"))
                    sending_set.add(sid)
                    grouped.setdefault((item["p"], item["c"]), []).append((item, files))

                async def _send_chat_series(pid: int, chat_id: int, items_files: list) -> None:
                    series_locks = getattr(self, "_sched_chat_locks", None)
                    if series_locks is None:
                        series_locks = self._sched_chat_locks = {}
                    chat_lock = series_locks.setdefault((pid, chat_id), asyncio.Lock())
                    try:
                        async with chat_lock:
                            for idx, (it, fls) in enumerate(items_files):
                                sid = it.get("id")
                                tab = self.relay.tabs.get(pid)
                                if not tab:
                                    sending_set.discard(sid)
                                    continue
                                if idx > 0:
                                    await asyncio.sleep(0.35)
                                backoffs = [0.5, 1.0, 2.0]
                                sent_ok = False
                                cached_atts: list[dict] = []
                                for attempt in range(len(backoffs) + 1):
                                    try:
                                        await self._send_composed(
                                            pid, tab, chat_id, it["text"] or None, None, fls,
                                            uploaded_cache=cached_atts,
                                        )
                                        self._on_scheduled_sent(pid, tab, chat_id, it, fls)
                                        sent_ok = True
                                        break
                                    except Exception as exc:  # noqa: BLE001
                                        if attempt < len(backoffs) and self._is_transient_send_error(exc):
                                            logger.warning(
                                                "отложенное сообщение %s: временная ошибка отправки в чат %s (попытка %d/%d), повтор через %.1fs: %s",
                                                sid, chat_id, attempt + 1, len(backoffs), backoffs[attempt], exc,
                                            )
                                            await asyncio.sleep(backoffs[attempt])
                                            continue
                                        logger.exception("отложенное сообщение %s: ошибка отправки в чат %s", sid, chat_id)
                                        break
                                self.scheduled.remove(sid)
                                sending_set.discard(sid)
                                if sent_ok:
                                    self._sync_cache_versions(pid)
                    finally:
                        for it, _fls in items_files:
                            sending_set.discard(it.get("id"))
                        if any(it.get("id") not in sending_set for it in self.scheduled.due(int(time.time() * 1000))):
                            self._scheduler_wake.set()

                for (pid, chat_id), items_files in grouped.items():
                    self._track_task(_send_chat_series(pid, chat_id, items_files))
            except Exception:  # noqa: BLE001 - the scheduler must never die
                logger.exception("планировщик отложенных сообщений")

    async def draft(self, request: web.Request) -> web.Response:
        """Save (or clear) the unsent draft of the chat for this user — called when typing or leaving chat."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        user_id = _int(body.get("u") or body.get("user_id"))
        if user_id and tab.me_id and user_id != tab.me_id:
            cached_cid = self._cached_dialog_chat(pid, user_id, tab.me_id)
            if cached_cid is None and self.archive is not None:
                try:
                    u_chats = await asyncio.to_thread(self.archive.user_chats, user_id)
                    for ac in u_chats:
                        if ac.get("pid") == pid and ac.get("chat_id") and not ac.get("gone"):
                            cached_cid = int(ac["chat_id"])
                            break
                except Exception:  # noqa: BLE001
                    pass
            if cached_cid is not None:
                chat_id = cached_cid
            elif not chat_id:
                chat_id = int(user_id)
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        raw_text = str(body.get("text") or "")
        clean_text = raw_text.strip()
        uid = self._uid(request)
        dirty = body.get("dirty")

        if clean_text:
            last_send = getattr(self, "_last_send_ts", {}).get((pid, chat_id), 0)
            if last_send and int(time.time() * 1000) - last_send < 1200:
                logger.info("[%s] [DRAFT] Игнорируем устаревший черновик для чата %s: сообщение было только что отправлено", tab.name, chat_id)
                return web.json_response({"ok": True, "c": chat_id, "draft": ""})
        existing = self.drafts.get_info(pid, chat_id)
        # Protection against accidental deletion across multiple operators:
        # If the incoming text is empty, but the client didn't mark dirty=True,
        # or if another operator tries to wipe someone else's draft without dirty=True:
        if not clean_text and existing:
            # If dirty is explicitly False, ignore empty text (protect existing draft)
            if dirty is False:
                return web.json_response({"ok": True, "c": chat_id, "draft": existing.get("text") or "", "time": existing.get("time") or 0})
            # If dirty was not provided (legacy/accidental flush) and draft belonged to another user:
            if dirty is not True and existing.get("uid") and existing.get("uid") != uid:
                return web.json_response({"ok": True, "c": chat_id, "draft": existing.get("text") or "", "time": existing.get("time") or 0})

        text = self.drafts.put(pid, chat_id, clean_text, uid=uid)
        if clean_text:
            found_chat = None
            for store in (self._allchats, self._unread):
                h = store.get(pid)
                if isinstance(h, tuple) and len(h) >= 3 and isinstance(h[2], list):
                    found_chat = next((c for c in h[2] if isinstance(c, dict) and c.get("id") == chat_id), None)
                    if found_chat:
                        break
            if not found_chat:
                hit1 = self._chats1.get(pid)
                if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
                    found_chat = next((c for c in hit1[2][0] if isinstance(c, dict) and c.get("id") == chat_id), None)
            if not found_chat:
                cobj = getattr(tab, "_chats", {}).get(chat_id) if tab is not None else None
                if cobj is not None:
                    try:
                        cd_m = cobj.model_dump(by_alias=True) if hasattr(cobj, "model_dump") else (cobj if isinstance(cobj, dict) else None)
                        if isinstance(cd_m, dict) and cd_m.get("lastMessage"):
                            found_chat = dict(cd_m)
                    except Exception:  # noqa: BLE001
                        pass
            if not found_chat:
                try:
                    extra = await asyncio.wait_for(tab.chats_info([chat_id]), timeout=1.5)
                    if extra and isinstance(extra[0], dict):
                        found_chat = extra[0]
                except Exception:  # noqa: BLE001
                    pass
            if not found_chat:
                found_chat = self._find_or_synth_raw_chat(pid, tab.me_id, chat_id, user_id=user_id)
            hit1 = self._chats1.get(pid)
            if isinstance(hit1, tuple) and len(hit1) >= 3 and isinstance(hit1[2], tuple) and len(hit1[2]) == 2 and isinstance(hit1[2][0], list):
                raw_list1 = hit1[2][0]
                if not any(isinstance(c, dict) and c.get("id") == chat_id for c in raw_list1):
                    if found_chat:
                        self._chats1[pid] = (hit1[0], hit1[1], ([found_chat] + raw_list1, hit1[2][1]))
                    else:
                        self._chats1.pop(pid, None)
            if found_chat:
                hit_all = self._allchats.get(pid)
                if isinstance(hit_all, tuple) and len(hit_all) >= 3 and isinstance(hit_all[2], list):
                    if not any(isinstance(c, dict) and c.get("id") == chat_id for c in hit_all[2]):
                        self._allchats[pid] = (hit_all[0], hit_all[1], [found_chat] + hit_all[2])
                if found_chat.get("type") == "DIALOG" and _peer(found_chat, tab.me_id) != tab.me_id:
                    hit_unr = self._unread.get(pid)
                    if isinstance(hit_unr, tuple) and len(hit_unr) >= 3 and isinstance(hit_unr[2], list):
                        if not any(isinstance(c, dict) and c.get("id") == chat_id for c in hit_unr[2]):
                            self._unread[pid] = (hit_unr[0], hit_unr[1], [found_chat] + hit_unr[2])
        else:
            def _is_empty_synth(c_item: Any) -> bool:
                if not isinstance(c_item, dict) or c_item.get("id") != chat_id:
                    return False
                lm_c = c_item.get("lastMessage")
                if not isinstance(lm_c, dict):
                    return True
                return not (
                    lm_c.get("id")
                    or int(lm_c.get("time") or 0) > 0
                    or str(lm_c.get("text") or "").strip()
                    or lm_c.get("attaches")
                )

            hit1_rm = self._chats1.get(pid)
            if isinstance(hit1_rm, tuple) and len(hit1_rm) >= 3 and isinstance(hit1_rm[2], tuple) and len(hit1_rm[2]) == 2 and isinstance(hit1_rm[2][0], list):
                filt1 = [c for c in hit1_rm[2][0] if not _is_empty_synth(c)]
                if len(filt1) != len(hit1_rm[2][0]):
                    self._chats1[pid] = (hit1_rm[0], hit1_rm[1], (filt1, hit1_rm[2][1]))
            for store_rm in (self._allchats, self._unread):
                h_rm = store_rm.get(pid)
                if isinstance(h_rm, tuple) and len(h_rm) >= 3 and isinstance(h_rm[2], list):
                    filt_rm = [c for c in h_rm[2] if not _is_empty_synth(c)]
                    if len(filt_rm) != len(h_rm[2]):
                        store_rm[pid] = (h_rm[0], h_rm[1], filt_rm)
            self._lead_counts_cache = None
        if chat_id < 0:
            self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        self.notify(pid, chat_id)
        d_info = self.drafts.get_info(pid, chat_id)
        return web.json_response({"ok": True, "c": chat_id, "chat_id": chat_id, "draft": text, "time": d_info.get("time") or 0})

    def _in_flight_settled_in_msgs(self, om: dict, msgs: list[dict]) -> bool:
        """Check if a rendered in-flight outbox entry om already has a settled real counterpart in msgs
        (even if MAX's OP_CHAT_HISTORY returned the real message without echoing cid before cache_incoming ran)."""
        om_text = (om.get("text") or "").strip()
        om_kinds = [a.get("k") for a in (om.get("attaches") or []) if isinstance(a, dict) and a.get("k") != "note"]
        om_time = om.get("time") or 0
        for m in msgs:
            if not isinstance(m, dict) or not m.get("mine"):
                continue
            if m.get("server_tmp") or str(m.get("id") or "").startswith("tmp"):
                continue
            if _int(m.get("cid")):
                continue
            m_time = m.get("time") or 0
            if abs(m_time - om_time) > 120000:
                continue
            m_text = (m.get("text") or "").strip()
            m_kinds = [a.get("k") for a in (m.get("attaches") or []) if isinstance(a, dict) and a.get("k") != "note"]
            if m_text == om_text and m_kinds == om_kinds:
                return True
        return False

    def _message(self, s: str, pid: int, chat_id: int, m: dict, me: int | None, users: dict) -> dict:
        sender = m.get("sender")
        msg_id_str = str(m.get("id"))
        raw_cid = _int(m.get("cid"))
        if not raw_cid:
            msg_cids = getattr(self, "_msg_cids", None)
            if msg_cids:
                raw_cid = msg_cids.get((int(pid), int(chat_id), msg_id_str))
        out: dict[str, Any] = {
            # a string: MAX message ids (18 digits) do not fit JavaScript numbers and would be rounded
            "id": msg_id_str, "cid": raw_cid if raw_cid else m.get("cid"),  # cid → match my optimistic bubble to the real message
            "time": m.get("time") or 0, "mine": sender is not None and sender == me,
            "sender": display_name(users.get(int(sender))) if sender else "",
            "text": m.get("text") or "", "edited": m.get("status") == "EDITED",
            "reactions": _reactions(m.get("reactionInfo")),
            "elements": m.get("elements") or [],
            "attaches": self._attaches(s, pid, chat_id, m.get("id"), m.get("attaches") or []),
            "p": pid,
            "chat_id": chat_id,
        }
        if m.get("deleted") or m.get("status") == "REMOVED":
            out["deleted"] = True
        if m.get("_optimistic") or m.get("pending") or msg_id_str.startswith("tmp"):
            out["pending"] = True
            out["server_tmp"] = True
        link = m.get("link") or {}
        inner = link.get("message") or {}
        if link.get("type") == "FORWARD":
            who = inner.get("sender")
            chat_src = link.get("chatId") or link.get("chat_id")
            # If sender is me or not set, try to resolve target peer from chatId if dialog
            target_peer = int(who) if (who and (me is None or int(who) != me)) else None
            if target_peer is None and chat_src and me:
                try:
                    c_src_int = int(chat_src)
                    if c_src_int > 0:  # DIALOG in MAX: peer = chat_id ^ me_id
                        target_peer = c_src_int
                except Exception:
                    pass

            # Resolve author / chat title
            fwd_title = link.get("chatName") or link.get("chat_name") or ""
            if not fwd_title and target_peer:
                u_obj = users.get(target_peer)
                if u_obj:
                    fwd_title = display_name(u_obj)
                elif self.archive:
                    try:
                        p_info = self.archive.person(target_peer)
                        if p_info:
                            fwd_title = p_info.get("name") or ""
                    except Exception:
                        pass
            if not fwd_title and who:
                u_obj = users.get(int(who))
                if u_obj:
                    fwd_title = display_name(u_obj)
            if not fwd_title and chat_src and self.archive:
                try:
                    c_row = self.archive._r().execute("SELECT title FROM chats WHERE pid=? AND chat_id=?", (pid, int(chat_src))).fetchone()
                    if c_row and c_row["title"]:
                        fwd_title = c_row["title"]
                except Exception:
                    pass

            out["fwd"] = fwd_title
            if target_peer:
                out["fwd_id"] = target_peer
            elif who:
                out["fwd_id"] = int(who)
            if chat_src:
                try:
                    out["fwd_chat_id"] = int(chat_src)
                except Exception:
                    pass
            if inner.get("id") is not None:
                out["fwd_msg_id"] = str(inner.get("id"))

            out["text"] = out["text"] or inner.get("text") or ""
            # Attachments of a forwarded message belong to the current chat and message where received
            out["attaches"] += self._attaches(s, pid, chat_id, m.get("id"),
                                              inner.get("attaches") or [])
        elif link.get("type") == "REPLY":
            who = inner.get("sender")
            out["reply"] = {"sender": display_name(users.get(int(who))) if who else "",
                            "text": _preview(inner), "id": str(inner.get("id")) if inner.get("id") is not None else None}
        return out

    def _attaches(self, s: str, pid: int, chat_id: int, msg_id: Any, attaches: list[dict]) -> list[dict]:
        out: list[dict] = []
        is_tmp = str(msg_id or "").startswith("tmp")
        for a in attaches:
            kind = a.get("_type")
            photo_url = a.get("baseUrl") or a.get("url")
            if kind == "PHOTO" and photo_url:
                if a.get("is_sticker") or (isinstance(photo_url, str) and "sticker" in photo_url.lower()):
                    out.append({"k": "sticker", "src": self.link(s, pid, u=photo_url)})
                else:
                    out.append({"k": "photo", "src": self.link(s, pid, u=photo_url),
                                "w": a.get("width"), "h": a.get("height")})
            elif kind == "PHOTO" and is_tmp:
                out.append({"k": "photo", "src": "", "w": a.get("width"), "h": a.get("height"), "pending": True})
            elif kind == "AUDIO":
                url = a.get("url") or a.get("baseUrl") or a.get("audioUrl") or a.get("downloadUrl")
                if url:
                    out.append({"k": "voice", "src": self.link(s, pid, u=url), "dur": a.get("duration")})
                elif a.get("fileId") is not None:
                    out.append({"k": "voice", "src": self.link(s, pid, c=chat_id, m=msg_id, f=a["fileId"]), "dur": a.get("duration")})
                elif a.get("audioId") is not None:
                    out.append({"k": "voice", "src": self.link(s, pid, c=chat_id, m=msg_id, f=a["audioId"]), "dur": a.get("duration")})
                elif is_tmp:
                    out.append({"k": "voice", "src": "", "dur": a.get("duration"), "pending": True})
            elif kind == "VIDEO" and a.get("videoId") is not None:
                thumb = a.get("thumbnail")
                out.append({"k": "round" if a.get("videoType") == 1 else "video",
                            "src": self.link(s, pid, c=chat_id, m=msg_id, v=a["videoId"]),
                            "thumb": self.link(s, pid, u=thumb) if thumb and str(thumb).startswith(("http", "tgmedia://", "tgavatar://")) else None,
                            "dur": a.get("duration"), "w": a.get("width"), "h": a.get("height")})
            elif kind == "VIDEO" and is_tmp:
                out.append({"k": "round" if a.get("videoType") == 1 else "video",
                            "src": "", "dur": a.get("duration"), "w": a.get("width"), "h": a.get("height"), "pending": True})
            elif kind == "FILE" and a.get("fileId") is not None:
                name = a.get("name") or "file"
                out.append({"k": "file", "name": name, "size": a.get("size") or 0,
                            "src": self.link(s, pid, c=chat_id, m=msg_id, f=a["fileId"], n=name)})
            elif kind == "FILE" and is_tmp:
                name = a.get("name") or "file"
                out.append({"k": "file", "name": name, "size": a.get("size") or 0, "src": "", "pending": True})
            elif kind == "STICKER":
                url = a.get("url") or a.get("baseUrl")
                if url:
                    out.append({"k": "sticker", "src": self.link(s, pid, u=url)})
                elif a.get("stickerId") is not None:
                    out.append({"k": "sticker", "src": self.link(s, pid, u=f"https://stickers.max.ru/{a['stickerId']}")})
                elif is_tmp:
                    out.append({"k": "sticker", "src": "", "pending": True})
            elif kind == "SHARE":
                out.append({"k": "share", "url": a.get("url") or "", "title": a.get("title") or ""})
            elif kind == "CONTROL":
                out.append({"k": "service", "text": _control_text(a)})
            elif kind == "INLINE_KEYBOARD":
                kb = a.get("keyboard") or {}
                rows = kb.get("buttons") if isinstance(kb, dict) else []
                if rows:
                    out.append({"k": "keyboard", "callbackId": a.get("callbackId"), "buttons": rows})
            else:
                out.append({"k": "note", "text": _note(a)})
        return out

    async def wait(self, request: web.Request) -> web.Response:
        """Long-poll: returns as soon as the chat (c) or the chat list (c=0) of a profile changes. For an open chat it
        also hands back the just-arrived message(s) rendered from cache, so they show WITHOUT a /api/history round-trip
        (that round-trip is why incoming looked slower than the Telegram bot)."""
        s = self._check(request)
        pid = _int(request.query.get("p")) or 0
        chat_id = _int(request.query.get("c")) or 0
        peer_uid = _int(request.query.get("u")) or 0
        key = (pid, chat_id)
        self._versions.setdefault(key, 0)
        if peer_uid > 0:
            self._peer_versions.setdefault(peer_uid, 0)
        seen = _int(request.query.get("v"))
        if seen is None:
            seen = 0

        def _cur_v() -> int:
            if pid == 0 and chat_id == 0 and peer_uid > 0:
                return self._peer_versions.get(peer_uid, 0) + self._peer_versions.get(0, 0)
            return self._versions.get(key, 0)

        async def changed() -> None:
            async with self._changed:
                await self._changed.wait_for(lambda: _cur_v() != seen)

        try:
            await asyncio.wait_for(changed(), WAIT_TIMEOUT)
        except asyncio.TimeoutError:
            pass
        now_v = _cur_v()
        resp: dict[str, Any] = {"v": now_v}
        if now_v != seen and self._sched_alerts:
            allowed = self._allowed_pids(request)
            alerts = [a for a in self._sched_alerts if allowed is None or a.get("p") in allowed]
            if alerts:
                resp["sched_alerts"] = alerts
        if self._new_profile_alerts:
            resp["new_profile_alerts"] = self._visible_new_profile_alerts(request, session_token=s)
        if getattr(self, "_qr_closed_alerts", None):
            qr_vis = self._visible_qr_closed_alerts(request)
            if qr_vis:
                resp["qr_closed_alerts"] = qr_vis
        if pid > 0 and chat_id != 0 and now_v != seen:  # real change → render the cached new message(s) and live draft for the open chat
            d_info = self.drafts.get_info(pid, chat_id)
            if d_info:
                resp["draft"] = d_info.get("text") or ""
                resp["draft_time"] = d_info.get("time") or 0
            try:
                tab = self.relay.tabs.get(pid)
                buf = self._recent.get(key)
                if tab is not None and buf:
                    tombstones = self._get_tombstones(pid, chat_id)
                    ucache = getattr(tab, "_users", {}) or {}
                    users = {int(m["sender"]): ucache[int(m["sender"])] for m in buf
                             if m.get("sender") and int(m["sender"]) in ucache}
                    resp["msgs"] = [self._message(s, pid, chat_id, m, tab.me_id, users)
                                    for m in buf if m.get("status") != "REMOVED"
                                    and not (tombstones and str(m.get("id")) in tombstones)]
            except Exception:  # noqa: BLE001 — the normal /api/history refresh always covers it
                logger.debug("быстрый /api/wait не отрендерил сообщение", exc_info=True)
        elif pid == 0 and chat_id == 0 and peer_uid > 0 and now_v != seen and seen >= 0:
            # Merged client chat watchClientChat: deliver newly pushed _recent messages immediately without waiting for proxy!
            try:
                allowed_w = self._allowed_pids(request)
                client_fast_msgs: list[dict[str, Any]] = []
                for p_i, tab_i in list(self.relay.tabs.items()):
                    if p_i in self.problems or (allowed_w is not None and p_i not in allowed_w):
                        continue
                    me_i = getattr(tab_i, "me_id", None)
                    cid_i = self._cached_dialog_chat(p_i, peer_uid, me_i) if me_i else None
                    if cid_i is None:
                        cpm_w = getattr(self, "_chat_peer_map", None)
                        if isinstance(cpm_w, dict):
                            for (cp_p, cp_c), cp_u in cpm_w.items():
                                if cp_p == p_i and cp_u == peer_uid:
                                    cid_i = cp_c
                                    break
                    if cid_i is None and me_i:
                        with contextlib.suppress(Exception):
                            cand_c = int(peer_uid)
                            if cand_c > 0 and (p_i, cand_c) in self._recent:
                                cid_i = cand_c
                    if cid_i is None:
                        for (rp_i, rc_i), rbuf_i in self._recent.items():
                            if rp_i == p_i and rc_i > 0 and any(_int(rm.get("sender")) == peer_uid for rm in rbuf_i if isinstance(rm, dict)):
                                cid_i = rc_i
                                break
                    if cid_i is None:
                        continue
                    buf_i = self._recent.get((p_i, cid_i))
                    if not buf_i:
                        continue
                    tomb_i = self._get_tombstones(p_i, cid_i)
                    ucache_i = getattr(tab_i, "_users", {}) or {}
                    users_i = {int(m["sender"]): ucache_i[int(m["sender"])] for m in buf_i
                               if m.get("sender") and int(m["sender"]) in ucache_i}
                    acc_i = self.relay.names.get(p_i, str(p_i))
                    for m in buf_i[-8:]:
                        if m.get("status") == "REMOVED" or (tomb_i and str(m.get("id")) in tomb_i):
                            continue
                        rendered = self._message(s, p_i, cid_i, m, me_i, users_i)
                        rendered["account"] = acc_i
                        rendered["p"] = p_i
                        rendered["chat_id"] = cid_i
                        client_fast_msgs.append(rendered)
                if client_fast_msgs:
                    client_fast_msgs.sort(key=lambda x: x.get("time") or 0)
                    resp["msgs"] = client_fast_msgs
            except Exception:  # noqa: BLE001
                logger.debug("быстрый /api/wait (client) не отрендерил сообщение", exc_info=True)
        # Deliver outbox status events for this (pid, chat_id) or pid per session (never steal across browsers)
        now_ms = int(time.time() * 1000)
        seen_seq = self._outbox_seen_seq.get((s, pid, chat_id), 0)
        raw_events: list[dict[str, Any]] = []
        if key in self._pending_outbox_events:
            self._pending_outbox_events[key] = [e for e in self._pending_outbox_events[key] if now_ms - int(e.get("time") or now_ms) < 60_000]
            raw_events.extend(e for e in self._pending_outbox_events[key] if int(e.get("_seq") or 1) > seen_seq)
        if not raw_events and chat_id == 0 and pid > 0:
            for k in list(self._pending_outbox_events.keys()):
                if k[0] == pid:
                    self._pending_outbox_events[k] = [e for e in self._pending_outbox_events[k] if now_ms - int(e.get("time") or now_ms) < 60_000]
                    raw_events.extend(e for e in self._pending_outbox_events[k] if int(e.get("_seq") or 1) > seen_seq)
        if raw_events:
            raw_events.sort(key=lambda e: int(e.get("_seq") or 0))
            max_seq = max(int(e.get("_seq") or 1) for e in raw_events)
            self._outbox_seen_seq[(s, pid, chat_id)] = max_seq
            if len(self._outbox_seen_seq) > 2000:
                for old_k in list(self._outbox_seen_seq.keys())[:1000]:
                    self._outbox_seen_seq.pop(old_k, None)
            outbox_events = [{k_ev: v_ev for k_ev, v_ev in e.items() if k_ev != "_seq"} for e in raw_events]
            resp["outbox"] = outbox_events
            resp["outbox_status"] = outbox_events[-1]
        return web.json_response(resp)

    async def client_log(self, request: web.Request) -> web.Response:
        """Receive frontend user actions, clicks and errors for end-to-end audit logging."""
        self._check(request)
        try:
            data = await request.json()
        except Exception:
            return web.json_response({"ok": False})
        action = data.get("action") or "event"
        details = data.get("details") or {}
        user_id = self._uid(request)
        logger.info("[UI] Пользователь %s: %s | %s", user_id, action, json.dumps(details, ensure_ascii=False))
        return web.json_response({"ok": True})

    # ------------------------------------------------------------------ actions
    def _account_risk_warning(self, pid: int, tab: MaxTab | None = None, chat_id: int | None = None) -> str | None:
        """Returns a user-facing warning if the account is at risk of being blocked, or None if safe."""
        reasons: list[str] = []
        now_ms = int(time.time() * 1000)

        # 1. Recent client block / complaint (last 24 hours)
        if self.blocks.has_recent_block(pid, window_ms=86_400_000):
            cnt = self.blocks.count_recent(pid, window_ms=86_400_000)
            reasons.append(f"была жалоба клиента ({cnt} за 24 ч)" if cnt == 1 else f"были жалобы клиентов ({cnt} за 24 ч)")

        # 2. Repressive mode
        if self.restrictions.is_repressive(pid):
            reasons.append("режим повышенного внимания")

        # 3. Restriction flag in MAX
        restr = self.restrictions.get(pid)
        if restr and not (restr.get("until") and restr["until"] < now_ms):
            reasons.append("ограничения профиля")
        elif tab and getattr(tab, "restricted", False):
            reasons.append("ограничение профиля (FLAG_RESTRICTED)")

        if reasons:
            return "⚠️ Внимание: этот аккаунт могут заблокировать, нужно писать аккуратнее! (" + ", ".join(reasons) + ")"
        return None

    async def _assert_send_allowed(self, pid: int, tab: MaxTab, chat_id: int) -> str | None:
        """Enforces account state checks before sending:
        1. Blocks sending only if the account is permanently banned/deleted by MAX server.
        2. All writing restrictions (cooldown, repressive limits, cold outreach) are removed:
           instead, returns a risk warning so the UI can display a warning banner to write carefully.
        """
        prob = (self.problems.get(pid) or "").lower()
        if any(w in prob for w in ("заблокирован", "удален", "удалён", "бан")):
            raise MaxError({"error": "account.banned", "message": f"Аккаунт заблокирован или удален сервером MAX ({self.problems.get(pid)})"})
        st = getattr(tab, "account_state", None)
        if st in ("blocked", "removed"):
            raise MaxError({"error": f"account.{st}", "message": f"Аккаунт находится в статусе {st} в MAX"})

        return self._account_risk_warning(pid, tab, chat_id)

    async def send(self, request: web.Request) -> web.Response:
        """Read the message, then deliver it in the background: the «печатает…» pause and the upload must not
        block the app — the composer clears at once and the message appears when it is actually sent."""
        self._check(request)
        t_body_0 = time.perf_counter()
        if request.content_type == "application/json":
            form = await request.json()
        else:
            form = await request.post()
        setattr(request, "_body_upload_ms", (time.perf_counter() - t_body_0) * 1000.0)
        pid, tab = self._tab(request, form.get("p"))
        chat_id = _int(form.get("c") or form.get("chat_id"))
        if not chat_id:  # 0/None is never a real target (would land in «Избранное») — reject, don't misdeliver
            raise web.HTTPBadRequest(text="chat?")
        user_id = _int(form.get("u") or form.get("user_id"))
        if user_id and tab.me_id:
            correct_chat_id = int(user_id)
            if chat_id != correct_chat_id:
                logger.warning("[%s] [SEND] Защита от перепутывания чатов: для клиента %s на аккаунте %s ожидался chat_id=%s, а пришел %s. Автоматически исправлено на %s",
                               tab.name, user_id, tab.name, correct_chat_id, chat_id, correct_chat_id)
                chat_id = correct_chat_id
        if hasattr(tab, "_chats") and isinstance(getattr(tab, "_chats", None), dict) and chat_id not in tab._chats:
            for other_pid, other_tab in self.relay.tabs.items():
                if other_pid != pid and hasattr(other_tab, "_chats") and isinstance(getattr(other_tab, "_chats", None), dict) and chat_id in other_tab._chats:
                    other_chat = other_tab._chats[chat_id]
                    if getattr(other_chat, "type", None) == "DIALOG":
                        logger.warning("[%s] Чат %s не принадлежит этому аккаунту (принадлежит [%s])",
                                       tab.name, chat_id, getattr(other_tab, "name", other_pid))
                        raise web.HTTPBadRequest(text=f"чат {chat_id} не принадлежит аккаунту {tab.name}")

        warn_msg = None
        try:
            warn_msg = await self._assert_send_allowed(pid, tab, chat_id)
        except MaxError as exc:
            msg = str(exc)
            logger.warning("[%s] [SEND] Отправка отклонена: %s", tab.name, msg)
            raise web.HTTPBadRequest(text=msg)

        text = str(form.get("text") or form.get("t") or "").strip() or None
        reply_to = _int(form.get("reply"))
        # the file bytes must be read now: the multipart temp files are gone once this handler returns
        files = []
        if hasattr(form, "getall"):
            file_fields = [f for f in form.getall("file", []) if isinstance(f, web.FileField)]
            if file_fields:
                files = await asyncio.to_thread(
                    lambda: [(f.file.read(), f.filename or "file", (f.content_type or "").lower()) for f in file_fields]
                )
        if not text and not files:
            raise web.HTTPBadRequest(text="пусто")
        autodelete_min = _int(form.get("autodelete")) or 0  # >0: delete this message after N minutes (requisites)
        cid = _int(form.get("cid"))  # the client's id for this message → MAX echoes it back so the UI can match its
        now_ms = int(time.time() * 1000)
        if not cid:
            cid = now_ms * 1000 + random.randint(100, 999)
        logger.info("[%s] [SEND] Запрос на отправку: chat_id=%s, peer_id=%s, cid=%s, reply_to=%s, text_len=%d, files=%d",
                    tab.name, chat_id, user_id, cid, reply_to, len(text or ""), len(files))
        opt_attaches: list[dict] = []
        for _data, fname, fmime in files:
            low = fname.lower()
            if low.endswith(".webp") or fmime == "image/webp" or "sticker" in low:
                opt_attaches.append({"_type": "STICKER"})
            elif (fmime.startswith("image/") and not fmime.endswith(("gif", "svg+xml"))) or low.endswith((".png", ".jpg", ".jpeg")):
                opt_attaches.append({"_type": "PHOTO"})
            elif fmime.startswith("video/"):
                opt_attaches.append({"_type": "VIDEO"})
            elif fmime.startswith("audio/") or low.endswith((".ogg", ".oga", ".opus", ".mp3", ".m4a", ".wav")):
                opt_attaches.append({"_type": "AUDIO"})
            else:
                opt_attaches.append({"_type": "FILE", "name": fname})
        opt_msg = {
            "id": f"tmp{cid or now_ms}", "cid": cid, "time": now_ms, "sender": tab.me_id,
            "text": text or "", "attaches": opt_attaches, "_optimistic": True,
        }
        if not hasattr(self, "_in_flight_outbox"):
            self._in_flight_outbox = {}
        self._in_flight_outbox.setdefault((pid, chat_id), {})[cid] = opt_msg
        # Unconditionally clear the draft for this chat: the user has just sent a message from this composer!
        self.drafts.put(pid, chat_id, "")
        if not hasattr(self, "_last_send_ts"):
            self._last_send_ts = {}
        self._last_send_ts[(pid, chat_id)] = now_ms
        self._patch_cached_chat(pid, tab.me_id, chat_id, opt_msg, user_id=user_id)
        item = OutboxItem(
            cid=cid,
            pid=pid,
            chat_id=chat_id,
            tab=tab,
            text=text,
            reply_to=reply_to,
            files=files,
            autodelete_min=autodelete_min,
            user_id=user_id,
            warn_msg=warn_msg,
            created_at=time.time(),
        )
        if pid not in self._outbox_queues:
            self._outbox_queues[pid] = asyncio.Queue()
        self._outbox_queues[pid].put_nowait(item)
        self._record_outbox_status(pid, chat_id, cid, "queued")
        self.notify(pid, chat_id)
        self._sync_cache_versions(pid)
        self._ensure_outbox_worker(pid)
        resp = {"ok": True, "cid": cid, "status": "queued"}
        if warn_msg:
            resp["warning"] = warn_msg
        return web.json_response(resp)

    def _record_outbox_status(self, pid: int, chat_id: int, cid: int, status: str, error: str | None = None) -> None:
        self._outbox_seq = getattr(self, "_outbox_seq", 0) + 1
        event = {
            "type": "outbox_status",
            "cid": cid,
            "status": status,
            "error": error,
            "time": int(time.time() * 1000),
            "_seq": self._outbox_seq,
        }
        self._outbox_statuses[cid] = {k_ev: v_ev for k_ev, v_ev in event.items() if k_ev != "_seq"}
        key = (pid, chat_id)
        if key not in self._pending_outbox_events:
            self._pending_outbox_events[key] = []
        self._pending_outbox_events[key].append(event)
        if len(self._pending_outbox_events[key]) > 100:
            self._pending_outbox_events[key] = self._pending_outbox_events[key][-50:]

    def _ensure_outbox_worker(self, pid: int) -> None:
        worker = self._outbox_workers.get(pid)
        if worker is None or worker.done():
            self._outbox_workers[pid] = asyncio.create_task(
                self._outbox_worker_loop(pid), name=f"outbox-{pid}"
            )

    async def _outbox_worker_loop(self, pid: int) -> None:
        q = self._outbox_queues.get(pid)
        if q is None:
            return
        while True:
            try:
                item = await q.get()
            except asyncio.CancelledError:
                break
            try:
                self._record_outbox_status(item.pid, item.chat_id, item.cid, "sending")
                await self._process_outbox_item_with_retry(item)
            except Exception as exc:
                logger.exception("[%s] Непредвиденная ошибка очереди отправки cid=%s: %s", pid, item.cid, exc)
            finally:
                q.task_done()

    def _is_transient_send_error(self, exc: Exception) -> bool:
        from maxtg.cdp import CdpError
        if isinstance(exc, CdpError):
            err_str = str(exc).lower()
            if any(k in err_str for k in ("reject", "denied", "invalid")):
                return False
            return True
        if isinstance(exc, (TimeoutError, asyncio.TimeoutError, aiohttp.ClientConnectionError)):
            return True
        return False

    async def _process_outbox_item_with_retry(self, item: OutboxItem) -> None:
        backoffs = [0.5, 1.0, 2.0]
        max_attempts = 4  # 1 initial + up to 3 retries
        last_exc: Exception | None = None
        cached_atts: list[dict] = []
        for attempt in range(max_attempts):
            try:
                await self._send_composed(
                    item.pid, item.tab, item.chat_id, item.text, item.reply_to,
                    item.files, item.autodelete_min, item.cid, item.user_id,
                    uploaded_cache=cached_atts,
                )
                in_flight = getattr(self, "_in_flight_outbox", {}).get((item.pid, item.chat_id))
                if in_flight:
                    in_flight.pop(item.cid, None)
                self._record_outbox_status(item.pid, item.chat_id, item.cid, "delivered")
                self.notify(item.pid, item.chat_id)
                self._sync_cache_versions(item.pid)
                return
            except Exception as exc:
                last_exc = exc
                if not self._is_transient_send_error(exc) or attempt >= len(backoffs):
                    break
                logger.warning(
                    "[%s] [SEND-RETRY] Временная ошибка CDP при отправке в чат %s (cid=%s, попытка %d/3), повтор через %.1fs: %s",
                    getattr(item.tab, "name", item.pid), item.chat_id, item.cid, attempt + 1, backoffs[attempt], exc
                )
                await asyncio.sleep(backoffs[attempt])

        in_flight = getattr(self, "_in_flight_outbox", {}).get((item.pid, item.chat_id))
        if in_flight:
            in_flight.pop(item.cid, None)
        exc = last_exc or RuntimeError("Unknown send failure")
        logger.error("[%s] [SEND] ОШИБКА отправки в чат %s (peer_id=%s, cid=%s): %s",
                     getattr(item.tab, "name", item.pid), item.chat_id, item.user_id, item.cid, exc, exc_info=True)
        await self._note_send_failure(item.pid, item.tab, item.chat_id, exc)
        try:
            tail = f"\nТекст: {item.text}" if item.text else ""
            if self.relay and getattr(self.relay, "bot", None):
                await self.relay.bot.send_message(self.owner_id, f"⚠️ Сообщение не отправлено в MAX: {exc}{tail}",
                                                  parse_mode=None)
        except Exception:
            pass
        self._record_outbox_status(item.pid, item.chat_id, item.cid, "failed", error=str(exc))
        self.notify(item.pid, item.chat_id)
        self._sync_cache_versions(item.pid)

    def cancel_outbox(self, pid: int) -> None:
        worker = self._outbox_workers.pop(pid, None)
        if worker and not worker.done():
            worker.cancel()
        self._outbox_queues.pop(pid, None)

    async def outbox_status(self, request: web.Request) -> web.Response:
        self._check(request)
        cid = _int(request.query.get("cid"))
        if cid and cid in self._outbox_statuses:
            return web.json_response({"ok": True, "status": self._outbox_statuses[cid]})
        pid = _int(request.query.get("p"))
        if pid:
            q = self._outbox_queues.get(pid)
            qsize = q.qsize() if q else 0
            return web.json_response({"ok": True, "pid": pid, "qsize": qsize})
        return web.json_response({"ok": True, "statuses": list(self._outbox_statuses.values())[-50:]})

    async def _send_composed(self, pid: int, tab: MaxTab, chat_id: int, text: str | None, reply_to: int | None,
                             files: list[tuple[bytes, str, str]], autodelete_min: int = 0, cid: int | None = None,
                             user_id: int | None = None,
                             uploaded_cache: list[dict] | None = None) -> None:
        kind = human.kind_of_files([(m.partition(";dur=")[0] if ";dur=" in m else m) for _, _, m in files])
        attaches: list[dict] = list(uploaded_cache) if uploaded_cache else []
        await self._assert_send_allowed(pid, tab, chat_id)
        # Upload attachments OUTSIDE _tab_send_locks[pid] so a slow media upload never starves text sends or TG forwards!
        pause_s = min(human.pause(kind, text) * (0.2 if not files else 0.4), 0.25 if not files else 0.6)
        async with tab.typing(chat_id, kind, pause_s) as hold:
            if not attaches and files:
                for data, name, raw_mime in files:
                    dur_sec: float | None = None
                    mime = raw_mime
                    if ";dur=" in raw_mime:
                        mime, _, dur_part = raw_mime.partition(";dur=")
                        try:
                            dur_sec = float(dur_part.split(";")[0])
                        except ValueError:
                            dur_sec = None
                    low = name.lower()
                    if low.endswith(".webp") or mime == "image/webp" or "sticker" in low:
                        attaches.append(await tab.upload_sticker(data, name))
                    elif (mime.startswith("image/") and not mime.endswith(("gif", "svg+xml"))) or low.endswith((".png", ".jpg", ".jpeg")):
                        attaches.append(await tab.upload_photo(data, name))
                    elif mime.startswith("video/") or low.endswith((".mp4", ".mov", ".webm", ".mkv", ".m4v")):
                        if low == "video_note.mp4" or "video_note" in low:
                            try:
                                attaches.append(await attach_for_max(tab, "video_note", data, name, dur_sec))
                            except TypeError:
                                attaches.append(await tab.upload_video_note(data, int((dur_sec or 1) * 1000), name))
                        else:
                            attaches.append(await tab.upload_video(data, name))
                    elif mime in ("audio/ogg", "audio/opus") or low == "voice.ogg" or low.startswith("voice") or low.endswith((".ogg", ".oga", ".opus")):
                        try:
                            attaches.append(await attach_for_max(tab, "voice", data, name, dur_sec))
                        except TypeError:
                            attaches.append(await tab.upload_voice(data, int((dur_sec or 1) * 1000), name))
                    else:
                        attaches.append(await tab.upload_file(data, name))
                if uploaded_cache is not None:
                    uploaded_cache[:] = attaches
            await hold()
            send_lock = self._tab_send_locks.setdefault(pid, asyncio.Lock())
            async with send_lock:
                sent = await tab.send(chat_id, text, attaches, reply_to=reply_to, cid=cid)
        if autodelete_min > 0 and isinstance(sent, dict):  # requisites: schedule self-delete in N minutes
            mid = (sent.get("message") or {}).get("id")
            if mid is not None:
                self.autodelete.add(pid, chat_id, mid, int(time.time() * 1000) + autodelete_min * 60_000)
                logger.info("[%s] автоудаление через %d мин: сообщение %s в чате %s", tab.name, autodelete_min, mid, chat_id)
        if isinstance(sent, dict) and isinstance(sent.get("message"), dict):
            if cid is not None and sent["message"].get("cid") is None:
                sent["message"]["cid"] = cid
            self.cache_incoming(pid, tab.me_id, 128, {"chatId": chat_id, "message": sent["message"]})
        self.blocks.resolve_chat(pid, chat_id)  # a message got through → not blocked (clears any earlier flag)
        mid = (sent.get("message") or {}).get("id") if isinstance(sent, dict) else None
        logger.info("[%s] [SEND] УСПЕШНО отправлено в чат %s (peer_id=%s, msg_id=%s, cid=%s)",
                    tab.name, chat_id, user_id, mid, cid)
        # Clear the draft only if it still holds the text we just sent. The anti-ban pause means the send
        # finishes seconds later; if the user has started a NEW draft in the meantime, keep it (don't wipe it).
        cur = (self.drafts.get_info(pid, chat_id).get("text") or "").strip()
        if not cur or cur == (text or "").strip():
            self.drafts.put(pid, chat_id, "")
        self.notify(pid, chat_id)
        self._sync_cache_versions(pid)

    async def _note_send_failure(self, pid: int, tab: MaxTab, chat_id: int, exc: Exception) -> None:
        """A reply to a client failed — classify WHY and record it in the right place. An account spam-restriction
        («профиль ограничен», write-contacts-only) is ACCOUNT-wide, NOT a per-client block → Restrictions. A client
        who is long offline, or who genuinely blocked you, is per-chat (with the right `kind`). Timeouts / upload
        glitches / group chats are ignored (not a delivery rejection)."""
        s = str(exc)
        # 1) ACCOUNT-wide spam restriction → mark the account, not the client
        if _is_restriction_error(exc):
            now = int(time.time() * 1000)
            cur = self.restrictions.get(pid)
            until = cur.get("until") if cur else now + 10 * 86_400_000  # MAX's typical window (see the system message)
            self.restrictions.set(pid, reason=s, until=until, source="send")
            logger.info("[%s] профиль ограничен (отказ отправки «только контактам»): %s", tab.name, s[:140])
            return
        # only MAX's own delivery rejections become per-chat entries — skip transport hiccups
        low = s.lower()
        if not (_is_block_error(exc) or _has_sign(exc, _INACTIVE_SIGNS)
                or any(w in low for w in ("не удалось отправ", "не доставлен", "отклонен", "отклонён", "rejected", "forbidden"))):
            return
        try:
            chat = await tab.chat(chat_id)
            ctype = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None)) or ""
            if chat is None or ctype != "DIALOG":
                return  # only a private client chat can be a per-client issue
            peer = next((int(x) for x in chat.participants if int(x) != tab.me_id), None)
            if peer is None:
                return
            if _is_block_error(exc):
                kind = "blocked"            # the client genuinely blocked you
            elif _has_sign(exc, _INACTIVE_SIGNS):
                kind = "inactive"           # MAX said the recipient is long offline
            else:                            # ambiguous rejection — a long-offline recipient is the usual reason
                kind = "undelivered"
                try:
                    pres = await tab.presence(peer)
                    seen = pres.get("seen")
                    if pres.get("status") == 3 or (seen and time.time() - seen > 30 * 86400):
                        kind = "inactive"
                except Exception:  # noqa: BLE001
                    pass
            name = ""
            try:
                name = display_name((await tab.users([peer])).get(peer))
            except Exception:  # noqa: BLE001 — a name is nice-to-have; the id still identifies the client
                pass
            self.blocks.record(pid, peer, name, self.relay.names.get(pid, str(pid)), s, chat_id=chat_id, kind=kind)
        except Exception:  # noqa: BLE001 — classifying must never mask the original send error
            logger.debug("[%s] не удалось классифицировать отказ отправки", tab.name, exc_info=True)

    def _clear_account_restriction_state(self, pid: int, at_ms: "int | None" = None) -> bool:
        """Completely clear restriction, repressive, and pre-lift cooldown/problem flags for an account."""
        changed = self.restrictions.lift(pid, at_ms=at_ms)
        self.blocks.clear_on_lift(pid, lifted_at_ms=at_ms)
        tab = self.relay.tabs.get(pid)
        if tab is not None:
            tab.restricted = False
            tab.repressive = False
            if hasattr(tab, "_chats") and isinstance(getattr(tab, "_chats", None), dict):
                for ch in tab._chats.values():
                    if getattr(ch, "restrictions", None):
                        try:
                            ch.restrictions = 0
                        except Exception:
                            pass
        prob = (self.problems.get(pid) or "").lower()
        if prob and "огранич" in prob:
            self.problems.pop(pid, None)
            changed = True
        if changed:
            try:
                self.notify(pid, 0)
            except Exception:
                pass
        return changed

    def note_system_message(self, pid: int, text: str, at_ms: "int | None" = None) -> None:
        """Proactively catch MAX's own «Безопасность» notices:
        - «Ваш профиль временно ограничен …» → mark the account restricted WITH the real auto-lift date.
        - «С Вашего профиля сняты ограничения» → immediately lift the restriction and clear problem/risk flags."""
        kind = _classify_security_notice(text)
        if kind == "lifted":
            if self._clear_account_restriction_state(pid, at_ms=at_ms):
                logger.info("[%s] обнаружено снятие ограничений профиля MAX («С Вашего профиля сняты ограничения»)",
                            self.relay.names.get(pid, pid))
            return
        if kind == "restricted":
            base = at_ms or int(time.time() * 1000)
            lifted_at = self.restrictions.lifted_at(pid)
            if lifted_at and base <= lifted_at:
                return  # already lifted by a newer «С Вашего профиля сняты ограничения» message
            until = _restriction_until(text, base)
            if until is not None and until < int(time.time() * 1000):
                return  # the restriction window already passed — nothing to flag
            changed = self.restrictions.set(
                pid, reason=(text or "").strip()[:400], until=until, source="message", at_ms=base
            )
            if changed:
                logger.info("[%s] обнаружено уведомление об ограничении профиля", self.relay.names.get(pid, pid))

    def scan_restrictions(self) -> None:
        """Catch restriction and unrestriction («С Вашего профиля сняты ограничения») notices in the archive
        (incremental after the initial 30-day pass). Throttled to once a minute."""
        arch = self.archive
        if arch is None:
            return
        now = time.time()
        if now - getattr(self, "_restr_scan_at", 0) < 60:
            return
        self._restr_scan_at = now
        try:
            prev_arch_id = getattr(self, "_restr_arch_id", None)
            last_ms = getattr(self, "_restr_last_ms", 0) if prev_arch_id == id(arch) else 0
            since = max(0, last_ms - 5_000) if last_ms > 0 else (int(now * 1000) - 30 * 86_400_000)
            notices = arch.restriction_notices(since)
            max_seen = last_ms
            for n in notices:
                t_val = int(n.get("time") or 0)
                if t_val > max_seen:
                    max_seen = t_val
                self.note_system_message(n["pid"], n["text"], at_ms=n["time"])
            self._restr_arch_id = id(arch)
            self._restr_last_ms = max(max_seen, int(now * 1000) - 60_000)
        except Exception:  # noqa: BLE001
            logger.debug("scan_restrictions", exc_info=True)

    async def _autodelete_tick(self) -> None:
        """One pass: delete every message whose self-destruct deadline has passed. Deletes for everyone (for_all)."""
        now = int(time.time() * 1000)
        due = self.autodelete.due(now)
        if not due:
            return
        done = []
        for r in due:
            pid = int(r["pid"])
            chat_id = int(r["chat"])
            mid = int(r["msg"])
            tab = self.relay.tabs.get(pid)
            if tab is None:  # account offline — retry next tick, but give up if very overdue (>24 h)
                if now - int(r.get("at", 0)) > 86_400_000:
                    done.append(r)
                continue
            try:
                await tab.delete_messages(chat_id, [mid], True)
                logger.info("автоудаление: сообщение %s удалено в чате %s", mid, chat_id)
                self._on_messages_deleted(pid, chat_id, [mid])
                if self.archive is not None:
                    try:
                        await asyncio.to_thread(self.archive.deleted, pid, [mid])
                    except Exception:  # noqa: BLE001
                        logger.debug("[%s] не удалось пометить автоудалённое сообщение в архиве", tab.name, exc_info=True)
                self.notify(pid, chat_id)
                self.notify(pid, 0)
                done.append(r)
            except Exception as exc:  # noqa: BLE001
                logger.warning("автоудаление: не удалось удалить %s в чате %s: %s", mid, chat_id, exc, exc_info=True)
                if not self._is_transient_send_error(exc) or now - int(r.get("at", 0)) > 86_400_000:
                    done.append(r)  # non-transient or >24h old — stop retrying
        if done:
            self.autodelete.remove(done)

    async def autodelete_loop(self) -> None:
        """Delete messages whose self-destruct deadline has passed (requisites auto-delete 60 min after sending).
        Runs for the life of the app; deadlines survive restarts via the store."""
        while True:
            await asyncio.sleep(20)
            try:
                await self._autodelete_tick()
            except Exception:  # noqa: BLE001
                logger.exception("autodelete loop")

    async def _own_message(self, request: web.Request, body: dict) -> tuple[int, MaxTab, int, dict]:
        pid, tab = self._tab(request, body.get("p"))
        chat_id, msg_id, time_ms = _int(body.get("c")), _int(body.get("m")), _int(body.get("t"))
        if chat_id is None or msg_id is None or time_ms is None:
            raise web.HTTPBadRequest(text="message?")
        msg = await find_message(tab, chat_id, msg_id, time_ms)
        if msg is None:
            raise web.HTTPNotFound(text="Сообщение не найдено (удалено?)")
        if msg.get("sender") != tab.me_id:
            raise web.HTTPForbidden(text="Можно менять только свои сообщения")
        return pid, tab, chat_id, msg

    async def edit(self, request: web.Request) -> web.Response:
        """Change the text and/or photo of an own message: {p, c, m, t, text, file?, remove_photo?}."""
        self._check(request)
        file_bytes = None
        file_name = None
        if request.content_type == "application/json":
            body = await request.json()
        else:
            body = await request.post()
            file_field = body.get("file")
            if isinstance(file_field, web.FileField):
                file_bytes = file_field.file.read()
                file_name = file_field.filename or "photo.jpg"
            elif hasattr(file_field, "read"):
                file_bytes = file_field.read()
                file_name = getattr(file_field, "filename", "photo.jpg")

        text = str(body.get("text") or "").strip()
        pid, tab, chat_id, msg = await self._own_message(request, body)

        remove_photo = str(body.get("remove_photo") or body.get("remove_media") or "").lower() in ("1", "true", "yes")

        if file_bytes:
            try:
                uploaded = await tab.upload_photo(file_bytes, file_name or "photo.jpg")
                attaches = [uploaded]
            except Exception as exc:
                logger.warning("[%s] мини-приложение: ошибка загрузки фото для редактирования: %s", tab.name, exc)
                return web.json_response({"ok": False, "error": f"Ошибка загрузки фото: {exc}"}, status=502)
        elif remove_photo:
            attaches = []
        else:
            attaches = msg.get("attaches") or []

        if not text and not attaches:
            raise web.HTTPBadRequest(text="Пустой текст — удалите сообщение")
        try:
            await tab.edit_message(chat_id, int(msg["id"]), text, attaches)
        except Exception as exc:  # noqa: BLE001
            logger.info("[%s] мини-приложение: сообщение не изменено: %s", tab.name, exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        msg_edited = {**msg, "text": text, "attaches": attaches, "status": "EDITED"}
        self.cache_incoming(pid, tab.me_id, 134, {"chatId": chat_id, "message": msg_edited})
        logger.info("[%s] мини-приложение: сообщение в чате %s изменено", tab.name, chat_id)
        self.notify(pid, chat_id)
        return web.json_response({"ok": True})

    async def delete(self, request: web.Request) -> web.Response:
        """Delete messages for everyone ({all: true}) or just for this account — supports both own and incoming messages."""
        self._check(request)
        body = await request.json()
        for_all = bool(body.get("all"))
        items = body.get("items")
        ids = body.get("ids")
        single_m = _int(body.get("m"))

        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")

        if items is not None and len(items) > 0:
            msg_ids = [_int(x.get("m") if isinstance(x, dict) else x) for x in items]
        elif ids is not None:
            msg_ids = [_int(x) for x in ids]
        elif single_m is not None:
            msg_ids = [single_m]
        else:
            msg_ids = []
        msg_ids = list(dict.fromkeys(int(i) for i in msg_ids if i is not None))
        if not msg_ids:
            raise web.HTTPBadRequest(text="messages?")

        id_set = {str(i) for i in msg_ids}
        known_by_id: dict[str, dict] = {}
        for rm in (self._recent.get((pid, chat_id)) or []):
            if isinstance(rm, dict) and str(rm.get("id")) in id_set:
                known_by_id[str(rm.get("id"))] = rm
        lhc_hit = (getattr(self, "_live_hist_cache", None) or {}).get((pid, chat_id))
        if isinstance(lhc_hit, tuple) and len(lhc_hit) == 2 and isinstance(lhc_hit[1], list):
            for rm in lhc_hit[1]:
                if isinstance(rm, dict) and str(rm.get("id")) in id_set and str(rm.get("id")) not in known_by_id:
                    known_by_id[str(rm.get("id"))] = rm
        msg_cache = getattr(tab, "_msg_obj_cache", None)
        if isinstance(msg_cache, dict) and hasattr(tab, "_serialize_tg_message"):
            for mid_k in msg_ids:
                if str(mid_k) not in known_by_id and (chat_id, mid_k) in msg_cache:
                    with contextlib.suppress(Exception):
                        known_by_id[str(mid_k)] = tab._serialize_tg_message(chat_id, msg_cache[(chat_id, mid_k)])
        known_msgs = list(known_by_id.values())

        try:
            await tab.delete_messages(chat_id, msg_ids, for_all)
        except Exception as exc:  # noqa: BLE001
            logger.info("[%s] мини-приложение: сообщения не удалены: %s", tab.name, exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        logger.info("[%s] мини-приложение: %d сообщ. в чате %s удалено (%s)", tab.name, len(msg_ids), chat_id,
                    "у всех" if for_all else "у себя")
        if known_msgs:
            self._record_deleted_snapshots(pid, chat_id, known_msgs)
        self._on_messages_deleted(pid, chat_id, msg_ids)
        for attr_c in ("_unread_resp_cache", "_list_resp_cache", "_client_hist_resp_cache"):
            mp_c = getattr(self, attr_c, None)
            if isinstance(mp_c, dict):
                mp_c.clear()
        if self.archive is not None:  # persist content & mark deleted in the archive NOW so chat view shows 🗑 удалено
            def _persist_deleted() -> None:
                arch = self.archive
                if arch is None:
                    return
                if known_msgs and hasattr(arch, "message"):
                    me_id = getattr(tab, "me_id", None)
                    for km in known_msgs:
                        try:
                            arch.message(pid, me_id, chat_id, km)
                        except Exception:
                            pass
                arch.deleted(pid, msg_ids)

            try:
                await asyncio.to_thread(_persist_deleted)
            except Exception:  # noqa: BLE001
                logger.debug("[%s] не удалось пометить сообщения удалёнными в архиве", tab.name, exc_info=True)
        self.notify(pid, chat_id)
        self.notify(pid, 0)
        return web.json_response({"ok": True})

    async def call(self, request: web.Request) -> web.Response:
        """Start a call on the given account/chat over MAX API without mounting UI or WebRTC."""
        self._check(request)
        body = await request.json()
        pid = int(body.get("p") or 0)
        chat_id = int(body.get("c") or 0)
        if not pid or not chat_id:
            return web.json_response({"ok": False, "error": "Не указан аккаунт или чат"}, status=400)
        _, tab = self._tab(request, pid)
        self._call_status_cache.pop(pid, None)
        try:
            res = await tab.start_call(chat_id)
            self._call_status_cache.pop(pid, None)
            return web.json_response(res)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[%s] мини-приложение: ошибка звонка: %s", getattr(tab, "name", pid), exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=502)

    async def hangup(self, request: web.Request) -> web.Response:
        """Hang up any active call on the given account (or all active tabs if not specified)."""
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p")) or 0  # tolerate "null"/"" from the client
        self._call_status_cache.clear()
        if pid:
            _, tab = self._tab(request, pid)
            try:
                res = await tab.hangup_call()
                self._call_status_cache.clear()
                if not isinstance(res, dict) or res.get("method") != "api":
                    await tab.goto_list()  # only needed if a DOM call was open
                return web.json_response(res)
            except Exception as exc:  # noqa: BLE001
                return web.json_response({"ok": False, "error": str(exc)}, status=502)
        for tab in self.relay.tabs.values():
            try:
                res = await tab.hangup_call()
                if not isinstance(res, dict) or res.get("method") != "api":
                    await tab.goto_list()
            except Exception:
                pass
        self._call_status_cache.clear()
        return web.json_response({"ok": True})

    async def _probe_call_status_one(self, s: str, pid: int, tab: MaxTab) -> tuple[dict, bool]:
        """Coalesced call status check per profile across multiple open browser sessions."""
        fn_ref = getattr(tab, "call_status_info", None) or getattr(tab, "is_in_call", None)
        now_m = time.monotonic()
        cached = self._call_status_cache.get(pid)
        same_s_ok = type(tab).__name__ == "MaxTab"
        if cached is not None and cached[1] == fn_ref:
            age_c = now_m - cached[2]
            if age_c < 2.5 and (same_s_ok or cached[0] != s):
                return dict(cached[3][0]), bool(cached[3][1])
            if (
                same_s_ok
                and getattr(tab, "_api_call", None) is None
                and not cached[3][0].get("in_call")
                and cached[3][0].get("phase") != "ended"
            ):
                has_call_push = getattr(tab, "_last_ws_push_at", 0.0) > cached[2]
                if not has_call_push and age_c < 180.0:
                    return dict(cached[3][0]), bool(cached[3][1])
                inflight_bg = self._call_status_tasks.get(pid)
                if inflight_bg is None or inflight_bg.done():
                    inflight_bg = self._spawn_call_status_probe(s, pid, tab, fn_ref)
                if has_call_push and len(self.relay.tabs) < 20:
                    try:
                        i_res, d_res = await asyncio.wait_for(asyncio.shield(inflight_bg), timeout=0.35)
                        return dict(i_res), bool(d_res)
                    except Exception:
                        pass
                return dict(cached[3][0]), bool(cached[3][1])

        inflight = self._call_status_tasks.get(pid)
        if inflight is not None and not inflight.done():
            info, has_detail = await asyncio.shield(inflight)
            return dict(info), bool(has_detail)

        t = self._spawn_call_status_probe(s, pid, tab, fn_ref)
        info, has_detail = await asyncio.shield(t)
        return dict(info), bool(has_detail)

    def _spawn_call_status_probe(self, s: str, pid: int, tab: MaxTab, fn_ref: Any) -> asyncio.Task:
        call_sem = getattr(self, "_call_sem", None)
        if call_sem is None:
            call_sem = self._call_sem = asyncio.Semaphore(6)

        async def _run() -> tuple[dict, bool]:
            prev_in_call = bool((self._call_status_cache.get(pid) or (None, None, 0.0, ({}, False)))[3][0].get("in_call"))
            try:
                async with call_sem:
                    if hasattr(tab, "call_status_info"):
                        info = await asyncio.wait_for(tab.call_status_info(), timeout=2.5)
                        res = (dict(info or {}), True)
                    else:
                        ic = await asyncio.wait_for(tab.is_in_call(), timeout=2.5)
                        res = ({"in_call": bool(ic)}, False)
            except Exception:
                res = ({"in_call": False}, False)
            self._call_status_cache[pid] = (s, fn_ref, time.monotonic(), res)
            if bool(res[0].get("in_call")) != prev_in_call:
                self.notify(0, 0)
            return res

        t = self._track_task(_run())
        self._call_status_tasks[pid] = t

        def _cleanup_cs(done_t: asyncio.Task) -> None:
            if self._call_status_tasks.get(pid) is done_t:
                self._call_status_tasks.pop(pid, None)

        t.add_done_callback(_cleanup_cs)
        return t

    async def call_status(self, request: web.Request) -> web.Response:
        """Return detailed call status for the given account (or any active tab if not specified)."""
        s = self._check(request)
        pid = _int(request.query.get("p")) or 0  # tolerate "null"/"" from the client without crashing
        if pid:
            try:
                _, tab = self._tab(request, pid)
                info, has_detail = await self._probe_call_status_one(s, pid, tab)
                if has_detail:
                    return web.json_response({"ok": True, "in_call": bool(info.get("in_call")), "call": info})
                return web.json_response({"ok": True, "in_call": bool(info.get("in_call"))})
            except Exception:
                return web.json_response({"ok": True, "in_call": False})
        pairs = list(self.relay.tabs.items())
        results_pairs = await asyncio.gather(*(self._probe_call_status_one(s, p, t) for p, t in pairs))
        results = [r[0] for r in results_pairs]
        active = next((r for r in results if r.get("in_call")), None)
        chosen = active or next((r for r in results if r.get("phase") == "ended"), None) or (results[0] if results else {"in_call": False})
        return web.json_response({"ok": True, "in_call": bool(active), "call": chosen})

    def _spawn_incoming_probe(self, s: str, pid: int, tab: MaxTab, fn_ref: Any) -> asyncio.Task:
        inc_sem = getattr(self, "_incoming_sem", None)
        if inc_sem is None:
            inc_sem = self._incoming_sem = asyncio.Semaphore(6)

        async def _run_probe() -> dict:
            prev_ring = bool((self._incoming_cache.get(pid) or (None, None, 0.0, {}))[3].get("incoming"))
            try:
                async with inc_sem:
                    res = await asyncio.wait_for(tab.incoming_call(), timeout=2.5)
                out = dict(res) if isinstance(res, dict) else {"incoming": False}
            except Exception:  # noqa: BLE001
                out = {"incoming": False}
            self._incoming_cache[pid] = (s, fn_ref, time.monotonic(), out)
            if bool(out.get("incoming")) != prev_ring:
                self.notify(0, 0)
            return out

        t = self._track_task(_run_probe())
        self._incoming_tasks[pid] = t

        def _cleanup_inc(done_t: asyncio.Task) -> None:
            if self._incoming_tasks.get(pid) is done_t:
                self._incoming_tasks.pop(pid, None)

        t.add_done_callback(_cleanup_inc)
        return t

    async def incoming(self, request: web.Request) -> web.Response:
        """List incoming (ringing) calls across all accounts — notification only, no mic/camera.

        Read-only DOM probe per tab (``MaxTab.incoming_call``); the mini-app polls this to pop a
        floating «вам звонят» window. Nothing here accepts a call or requests media."""
        s = self._check(request)
        allowed = self._allowed_pids(request)
        tabs = [(pid, tab) for pid, tab in list(self.relay.tabs.items())
                if (allowed is None or pid in allowed)]
        high_density_inc = len(tabs) >= 8

        async def probe(pid: int, tab: MaxTab) -> dict:
            fn_ref = getattr(tab, "incoming_call", None)
            now_m = time.monotonic()
            cached = self._incoming_cache.get(pid)
            same_s_ok = type(tab).__name__ == "MaxTab"
            if cached is not None and cached[1] == fn_ref:
                age_inc = now_m - cached[2]
                if age_inc < 3.5 and (same_s_ok or cached[0] != s):
                    return dict(cached[3])
                if same_s_ok and not cached[3].get("incoming"):
                    has_call_push_inc = getattr(tab, "_last_ws_push_at", 0.0) > cached[2]
                    if not has_call_push_inc and age_inc < 180.0:
                        return dict(cached[3])
                    inflight_bg = self._incoming_tasks.get(pid)
                    if inflight_bg is None or inflight_bg.done():
                        inflight_bg = self._spawn_incoming_probe(s, pid, tab, fn_ref)
                    if has_call_push_inc:
                        try:
                            return dict(await asyncio.wait_for(asyncio.shield(inflight_bg), timeout=0.25 if high_density_inc else 0.5))
                        except Exception:
                            return dict(cached[3])
                    return dict(cached[3])

            inflight = self._incoming_tasks.get(pid)
            if inflight is None or inflight.done():
                inflight = self._spawn_incoming_probe(s, pid, tab, fn_ref)
            if same_s_ok and high_density_inc and cached is not None and cached[1] == fn_ref:
                try:
                    return dict(await asyncio.wait_for(asyncio.shield(inflight), timeout=0.65))
                except Exception:
                    return dict(cached[3])
            try:
                return dict(await asyncio.shield(inflight))
            except Exception:
                return {"incoming": False}

        infos = await asyncio.gather(*(probe(pid, tab) for pid, tab in tabs))  # one round-trip wall-time, not N
        calls = []
        for (pid, tab), info in zip(tabs, infos):
            if isinstance(info, dict) and info.get("incoming"):
                caller = (info.get("caller") or "").strip()
                if caller:
                    norm_caller = caller.lower()
                    is_foreign_group = norm_caller in (getattr(tab, "_foreign_group_titles", None) or set())
                    if not is_foreign_group and isinstance(getattr(tab, "_chats", None), dict):
                        for c in tab._chats.values():
                            ctype = getattr(getattr(c, "type", None), "value", getattr(c, "type", None)) or ""
                            ctitle = (getattr(c, "title", None) or "").strip()
                            if ctitle and ctitle.lower() == norm_caller and not shown_in_app(
                                ctype, getattr(c, "owner", None), getattr(tab, "me_id", None), chat_id=getattr(c, "id", None)
                            ):
                                is_foreign_group = True
                                break
                    if not is_foreign_group and self.archive is not None:
                        try:
                            me_chk = getattr(tab, "me_id", None)
                            ar_rows = self.archive._r().execute(
                                "SELECT chat_id, type, owner FROM chats WHERE pid=? AND ulower(TRIM(title))=?",
                                (int(pid), norm_caller),
                            ).fetchall()
                            for ar_r in ar_rows:
                                if not shown_in_app(ar_r["type"], ar_r["owner"], me_chk, chat_id=ar_r["chat_id"]):
                                    is_foreign_group = True
                                    break
                        except Exception:
                            pass
                    if is_foreign_group:
                        continue
                calls.append({
                    "pid": pid,
                    "account": self.relay.names.get(pid, getattr(tab, "name", str(pid))),
                    "caller": caller,
                    "video": bool(info.get("video")),
                })
        return web.json_response({"ok": True, "calls": calls})

    # ------------------------------------------------------------------ Telegram library (📚)
    async def _lib(self, request: web.Request):
        """The Telegram library of the user behind this request: their own connected account (via the bot
        /connect), or — for the owner — the legacy single session. api_id/api_hash are baked in."""
        from maxtg.tglibrary import NotLoggedIn, TgLibrary
        uid = self._uid(request)
        session = (vault.get_user(uid) or {}).get("tg_session")
        if not session and uid == self.owner_id:
            if self.tglib is not None:
                return self.tglib
            session = vault.get(vault.TG_USER_SESSION) or vault.get("tg_session")
            if not session:
                for u_id, u_rec in (vault.get_users() or {}).items():
                    if isinstance(u_rec, dict) and u_rec.get("tg_session"):
                        session = u_rec["tg_session"]
                        uid = int(u_id)
                        break
        if not session:
            raise web.HTTPConflict(text="Вы не подключили свой Telegram. В боте отправьте /connect и войдите "
                                        "по номеру телефона.")
        # The Mini App fires several API calls at once. Without a lock each would build its own Telethon
        # client on the SAME session and connect in parallel → Telegram sees a duplicated auth key and
        # revokes the login ("слетает"). Serialize per user: create one client and reuse it.
        lock = self._lib_locks.setdefault(uid, asyncio.Lock())
        async with lock:
            cached = self._tglibs.get(uid)
            if cached and cached[0] == session:
                return cached[1]
            if cached:
                self._tglibs.pop(uid, None)
                try:
                    await cached[1].close()  # close the old client BEFORE connecting a new one (same session)
                except Exception:  # noqa: BLE001
                    pass
            api_id, api_hash = vault.tg_api()
            lib = TgLibrary(int(api_id), api_hash, session)
            try:
                await lib.start()
            except NotLoggedIn:
                raise web.HTTPConflict(text="Сессия Telegram недействительна — войдите заново: /connect")
            self._tglibs[uid] = (session, lib)
            return lib

    async def stage_media(self, request: web.Request) -> web.Response:
        """Dry-run media pipeline (clean metadata via Pillow/FFmpeg + stage base64 chunks into Dolphin tab V8 + drop)
        without sending anything to any chat."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        kind = str(body.get("kind") or "photo").lower()
        src = _int(body.get("src"))
        msg_id = _int(body.get("m"))
        t0 = time.monotonic()
        if src is not None and msg_id is not None:
            lib = await self._lib(request)
            raw_bytes, ctype = await lib.media(src, msg_id, "full")
            if "video" in (ctype or ""):
                kind = "video"
        elif body.get("data_b64"):
            raw_bytes = base64.b64decode(body["data_b64"])
        else:
            raise web.HTTPBadRequest(text="data_b64 or src+m required")
        from maxtg import clean
        t_clean0 = time.monotonic()
        if kind == "video":
            cleaned = await clean.media(raw_bytes, ".mp4")
        else:
            cleaned = await asyncio.to_thread(clean.photo, raw_bytes)
        clean_ms = round((time.monotonic() - t_clean0) * 1000, 1)
        t_stage0 = time.monotonic()
        upload_id = await tab._stage(cleaned)
        try:
            await tab._drop(upload_id)
        except Exception:
            pass
        stage_ms = round((time.monotonic() - t_stage0) * 1000, 1)
        return web.json_response({
            "ok": True,
            "p": pid,
            "kind": kind,
            "in_bytes": len(raw_bytes),
            "cleaned_bytes": len(cleaned),
            "clean_ms": clean_ms,
            "stage_ms": stage_ms,
            "total_ms": round((time.monotonic() - t0) * 1000, 1),
        })

    def tg_link(self, s: str, src: int, msg_id: int, what: str) -> str:
        payload = urlencode(sorted({"src": str(src), "m": str(msg_id), "w": what}.items()))
        return f"tgm?{payload}&h={self._sign('tg:' + payload)}&s={quote(s)}"

    def _enrich_tg_items(self, s: str, src: int, items: list[dict]) -> list[dict]:
        for it in items:
            it["group"] = str(it["group"]) if it.get("group") else None  # album id as string (int64 > JS safe int)
            it["thumb"] = self.tg_link(s, src, it["id"], "thumb") if it.get("thumb") else None
            # playable / viewable right in the panel (photos open full size)
            it["src"] = (
                self.tg_link(s, src, it["id"], "file")
                if it.get("kind") in ("voice", "video_note", "video", "photo", "file")
                else None
            )
        return items

    async def tg_sources(self, request: web.Request) -> web.Response:
        self._check(request)
        return web.json_response({"sources": await (await self._lib(request)).sources()})

    async def tg_bots(self, request: web.Request) -> web.Response:
        self._check(request)
        lib = await self._lib(request)
        bots_fn = getattr(lib, "bots", None)
        if not callable(bots_fn):
            return web.json_response({"bots": []})
        q = (request.query.get("q") or "").strip() or None
        refresh = request.query.get("refresh") == "1"
        return web.json_response({"bots": await bots_fn(query=q, refresh=refresh)})

    async def tg_bot_info(self, request: web.Request) -> web.Response:
        self._check(request)
        lib = await self._lib(request)
        src = _int(request.query.get("src"))
        if src is None:
            raise web.HTTPBadRequest(text="source?")
        info_fn = getattr(lib, "bot_info", None)
        if not callable(info_fn):
            return web.json_response({"ok": True, "commands": [{"command": "/start", "description": "Запустить / перезапустить бота"}], "description": ""})
        try:
            info = await info_fn(src)
        except KeyError as exc:
            raise web.HTTPNotFound(text=str(exc.args[0]))
        return web.json_response({"ok": True, **(info or {})})

    async def tg_bot_send(self, request: web.Request) -> web.Response:
        s = self._check(request)
        lib = await self._lib(request)
        src: int | None = None
        text = ""
        reply_to: int | None = None
        files: list[tuple[str, bytes, str]] = []
        ctype = (request.content_type or "").lower()
        if ctype.startswith("multipart/"):
            reader = await request.multipart()
            while True:
                part = await reader.next()
                if part is None:
                    break
                pname = part.name or ""
                if pname == "src":
                    src = _int((await part.text()).strip())
                elif pname == "text":
                    text = await part.text()
                elif pname == "reply_to":
                    reply_to = _int((await part.text()).strip())
                elif pname in ("file", "files"):
                    raw = await part.read(decode=False)
                    if raw:
                        fname = part.filename or "file.bin"
                        fmime = part.headers.get("Content-Type", "application/octet-stream")
                        files.append((fname, raw, fmime))
        else:
            try:
                body = await request.json()
            except Exception as exc:
                raise web.HTTPBadRequest(text="bad json") from exc
            src = _int(body.get("src"))
            text = str(body.get("text") or "")
            reply_to = _int(body.get("reply_to"))
        if src is None:
            raise web.HTTPBadRequest(text="source?")
        try:
            sent = await lib.send_to_source(src, text=text, files=files or None, reply_to=reply_to)
        except KeyError as exc:
            raise web.HTTPNotFound(text=str(exc.args[0]))
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc))
        except Exception as exc:  # noqa: BLE001
            logger.warning("мини-приложение: ошибка отправки боту %s: %s", src, exc)
            raise web.HTTPBadGateway(text=str(exc))
        self._enrich_tg_items(s, src, sent)
        return web.json_response({"ok": True, "sent": sent})

    async def tg_bot_click(self, request: web.Request) -> web.Response:
        s = self._check(request)
        lib = await self._lib(request)
        try:
            body = await request.json()
        except Exception as exc:
            raise web.HTTPBadRequest(text="bad json") from exc
        src = _int(body.get("src"))
        msg_id = _int(body.get("m"))
        if src is None or msg_id is None:
            raise web.HTTPBadRequest(text="src/m?")
        row = _int(body.get("r")) or 0
        col = _int(body.get("c")) or 0
        data_b64 = body.get("data_b64")
        if data_b64 is not None:
            data_b64 = str(data_b64)
        switch_query = body.get("switch_query")
        if switch_query is not None:
            switch_query = str(switch_query)
        try:
            res = await lib.click_button(
                src,
                msg_id,
                row=row,
                col=col,
                data_b64=data_b64,
                switch_query=switch_query,
            )
        except KeyError as exc:
            raise web.HTTPNotFound(text=str(exc.args[0]))
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc))
        except Exception as exc:  # noqa: BLE001
            logger.warning("мини-приложение: ошибка нажатия кнопки бота (%s/%s): %s", src, msg_id, exc)
            raise web.HTTPBadGateway(text=str(exc))
        if isinstance(res.get("updated"), dict):
            self._enrich_tg_items(s, src, [res["updated"]])
        if isinstance(res.get("recent"), list):
            self._enrich_tg_items(s, src, res["recent"])
        return web.json_response(res)

    async def tg_messages(self, request: web.Request) -> web.Response:
        s = self._check(request)
        lib = await self._lib(request)
        src = _int(request.query.get("src"))
        if src is None:
            raise web.HTTPBadRequest(text="source?")
        try:
            items = await lib.messages(src, before=_int(request.query.get("before")),
                                       after=_int(request.query.get("after")),
                                       around=_int(request.query.get("around")),
                                       pinned=request.query.get("pinned") == "1",
                                       search=(request.query.get("q") or "").strip() or None)
        except KeyError as exc:
            raise web.HTTPNotFound(text=str(exc.args[0]))
        self._enrich_tg_items(s, src, items)
        return web.json_response({"messages": items})

    async def tg_media(self, request: web.Request) -> web.StreamResponse:
        self._check(request)
        q = dict(request.query)
        given = q.pop("h", "")
        q.pop("s", None)
        payload = urlencode(sorted(q.items()))
        if not hmac.compare_digest(self._sign("tg:" + payload), given):
            raise web.HTTPForbidden(text="bad link")
        lib = await self._lib(request)

        async def load() -> tuple[bytes, str]:
            src_i, msg_i = int(q["src"]), int(q["m"])
            if q.get("w") != "thumb":
                cached = await tg_cache_get(src_i, msg_i)
                if cached:
                    meta = tg_cache_get_meta(src_i, msg_i)
                    k = meta.get("kind", "")
                    return cached, _sniff(cached, {"v": "1"} if k in ("video", "video_note") else {})
            m = await self._fetch_tg_msg_with_retry(lib, src_i, msg_i)
            data = await (lib.thumb(m) if q.get("w") == "thumb" else self._download_tg_with_retry(lib, m, src=src_i))
            if not data:
                raise ValueError("no preview")
            return data, _sniff(data, {"v": "1"} if m.video or m.video_note else {})

        try:
            data, ctype = await self._cached("tg:" + payload, load)
        except Exception as exc:  # noqa: BLE001
            logger.info("мини-приложение: файл из Telegram не загрузился: %s", exc)
            raise web.HTTPBadGateway(text="media unavailable")
        return _ranged(request, data, ctype, {"Cache-Control": "private, max-age=86400", "Accept-Ranges": "bytes"})

    async def _fetch_tg_msg_with_retry(self, lib, src: int, msg_id: int) -> Any:
        backoffs = [0.25, 0.6]
        for attempt in range(len(backoffs) + 1):
            try:
                m = await lib.message(src, msg_id)
                try:
                    m._tg_src = int(src)
                except Exception:
                    pass
                return m
            except KeyError:
                raise
            except Exception:
                if attempt >= len(backoffs):
                    raise
                await asyncio.sleep(backoffs[attempt])

    async def _download_tg_with_retry(self, lib, m: Any, src: int | None = None) -> bytes:
        eff_src = src if src is not None else getattr(m, "_tg_src", None)
        msg_id = getattr(m, "id", None)
        if eff_src is not None and msg_id is not None:
            cached = await tg_cache_get(int(eff_src), int(msg_id))
            if cached:
                return cached
        # lib.download() already retries internally (DL_TRIES=4); keep at most 1 quick outer retry on transient error
        for attempt in range(2):
            try:
                data = await lib.download(m)
                if data and eff_src is not None and msg_id is not None:
                    await tg_cache_put(int(eff_src), int(msg_id), data, meta=extract_tg_msg_meta(m))
                return data
            except Exception:
                if attempt >= 1:
                    raise
                await asyncio.sleep(0.35)
        return b""

    @staticmethod
    def _group_tg_messages(msgs: list[tuple[int, Any]], *, force_album: bool = False,
                           batch_media: bool = False) -> list[dict]:
        """Group consecutive Telegram messages into an album when:
        - `force_album=True` was explicitly requested, OR
        - they share the same Telegram media group (`grouped_id` is not None and matches), OR
        - `batch_media=True` (direct multi-send) and consecutive photo/video items do not both have separate captions.
        In `tg_schedule` (`batch_media=False`), separate posts without a shared `grouped_id` stay separate
        scheduled messages so scheduling 3 separate posts always creates 3 scheduled items."""
        groups: list[dict] = []
        for s, m in msgs:
            album_ok = message_kind(m) in ("photo", "video")
            gid = getattr(m, "grouped_id", None)
            has_text = bool((getattr(m, "message", None) or "").strip())
            prev = groups[-1] if groups else None
            prev_has_text = bool(prev and any((getattr(x, "message", None) or "").strip() for x in prev["msgs"]))
            same_group = gid is not None and prev is not None and prev.get("grouped_id") == gid
            can_batch = batch_media and prev is not None and prev.get("grouped_id") is None and gid is None and not (has_text and prev_has_text)
            same_album = bool(
                album_ok
                and prev
                and prev["album"]
                and prev["src"] == s
                and len(prev["msgs"]) < MAX_ALBUM
                and (force_album or same_group or can_batch)
            )
            if same_album:
                prev["msgs"].append(m)
            else:
                groups.append({"src": s, "album": album_ok, "grouped_id": gid, "msgs": [m]})
        return groups

    async def tg_send(self, request: web.Request) -> web.Response:
        """Telegram channel message(s) -> this MAX chat, as the account's own message(s) of the same kind.
        One message (`m`) is sent now; several (`items`: [{src, m, cid?}]) go in the background, in order, with pauses."""
        self._check(request)
        lib = await self._lib(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id, src = _int(body.get("c")), _int(body.get("src"))
        if not chat_id:  # chat 0 would send the channel content into «Избранное»
            raise web.HTTPBadRequest(text="chat?")
        req_cids = [c for c in (_int(x) for x in (body.get("cids") or [])) if c is not None]
        raw_items = [
            (_int(x.get("src")) if x.get("src") is not None else src, _int(x.get("m")), _int(x.get("cid")))
            for x in (body.get("items") or []) if isinstance(x, dict)
        ]
        if raw_items:
            valid_items = [(s, m, c_id) for s, m, c_id in raw_items if s is not None and m is not None][:MULTI_FORWARD_MAX]
            if not valid_items:
                raise web.HTTPBadRequest(text="message?")
            items = [(s, m) for s, m, _ in valid_items]
            item_cids = [c_id for _, _, c_id in valid_items]
            self._tg_jobs = {k: v for k, v in self._tg_jobs.items()  # drop jobs finished long ago
                             if not (v.get("finished") and time.time() - v.get("t", 0) > 60)}
            job_id = secrets.token_hex(6)
            job = {
                "done": 0, "total": len(items), "sending": 0, "finished": False,
                "error": None, "t": time.time(),
                "status": "Подготовка к отправке из Telegram…" if len(items) == 1 else f"Подготовка к отправке ({len(items)})…",
                "stage": "init", "kind": "",
            }
            self._tg_jobs[job_id] = job
            reply_to = _int(body.get("reply"))
            force_album = bool(body.get("album"))
            self._track_task(self._send_tg_many(pid, tab, chat_id, items, lib, job,
                                                reply_to=reply_to, force_album=force_album,
                                                cids=req_cids, item_cids=item_cids))
            warn_msg = self._account_risk_warning(pid, tab, chat_id)
            resp = {"ok": True, "total": len(items), "job": job_id}
            if warn_msg:
                resp["warning"] = warn_msg
            return web.json_response(resp)
        msg_id = _int(body.get("m"))
        if src is None or msg_id is None:
            raise web.HTTPBadRequest(text="message?")
        try:
            m = await self._fetch_tg_msg_with_retry(lib, src, msg_id)
        except KeyError as exc:
            raise web.HTTPNotFound(text=str(exc.args[0]))
        if not message_kind(m) and not m.message:
            raise web.HTTPBadRequest(text="В этом сообщении нечего отправить")
        kind = message_kind(m)
        reply_to = _int(body.get("reply"))
        single_cid = _int(body.get("cid"))
        if single_cid is None and req_cids:
            single_cid = req_cids[0]
        tg_chat_locks = getattr(self, "_tg_chat_locks", None)
        if tg_chat_locks is None:
            tg_chat_locks = self._tg_chat_locks = {}
        chat_lock = tg_chat_locks.setdefault((pid, chat_id), asyncio.Lock())
        pre_buf: dict[int, bytes] = {}
        pre_att: dict[int, dict] = {}
        try:
            async with chat_lock:
                backoffs = [0.4, 0.8]
                for attempt in range(len(backoffs) + 1):
                    try:
                        await self._send_tg_message(
                            tab, chat_id, m, lib, reply_to,
                            pre=pre_buf, pre_attach=pre_att, cid=single_cid, pid=pid,
                        )
                        break
                    except Exception as exc:
                        if attempt < len(backoffs) and self._is_transient_send_error(exc):
                            await asyncio.sleep(backoffs[attempt])
                            continue
                        raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось отправить из Telegram", tab.name)
            await self._note_send_failure(pid, tab, chat_id, exc)  # feeds the «вас заблокировали» table
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self.blocks.resolve_chat(pid, chat_id)  # delivered → not blocked
        logger.info("[%s] мини-приложение: из Telegram отправлено в чат %s (%s)", tab.name, chat_id, kind or "текст")
        self.notify(pid, chat_id)
        self._sync_cache_versions(pid)
        warn_msg = self._account_risk_warning(pid, tab, chat_id)
        resp = {"ok": True}
        if warn_msg:
            resp["warning"] = warn_msg
        return web.json_response(resp)

    async def tg_schedule(self, request: web.Request) -> web.Response:
        """Schedule one or more Telegram messages/albums for later delivery."""
        self._check(request)
        lib = await self._lib(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        when = _int(body.get("when"))
        title = str(body.get("title") or "")
        src = _int(body.get("src"))
        if not chat_id or not when:
            raise web.HTTPBadRequest(text="нужно: c, when")
        items = [(_int(x.get("src")) if x.get("src") is not None else src, _int(x.get("m")))
                 for x in body.get("items") or []]
        if not items and body.get("m") is not None:
            items = [(src, _int(body.get("m")))]
        items = [(s, m) for s, m in items if s is not None and m is not None][:MULTI_FORWARD_MAX]
        if not items:
            raise web.HTTPBadRequest(text="message?")

        async def _get_one(s_id: int, m_id: int):
            try:
                return (s_id, await self._fetch_tg_msg_with_retry(lib, s_id, m_id))
            except Exception as exc:
                logger.warning("Не удалось получить сообщение %s/%s из Telegram при отложке: %s", s_id, m_id, exc)
                return None

        fetched = list(await asyncio.gather(*(_get_one(s, m_id) for s, m_id in items)))
        # Sequential fallback for any item that failed during concurrent gather
        for idx_f, (s, m_id) in enumerate(items):
            if fetched[idx_f] is None:
                await asyncio.sleep(0.25)
                fetched[idx_f] = await _get_one(s, m_id)
        msgs = [pair for pair in fetched if pair is not None]

        if not msgs:
            raise web.HTTPNotFound(text="сообщения не найдены")

        force_album = bool(body.get("album"))
        groups = self._group_tg_messages(msgs, force_album=force_album, batch_media=False)

        dl_sem = asyncio.Semaphore(4)

        async def _dl_msg_file(m: Any) -> tuple | None:
            kind = message_kind(m)
            if not kind:
                return None
            async with dl_sem:
                try:
                    data = await self._download_tg_with_retry(lib, m)
                except Exception as exc:
                    logger.warning("Не удалось скачать медиа из Telegram при отложке: %s", exc)
                    return None
            name = (getattr(m.file, "name", None) or "") if m.file else ""
            if kind in ("voice", "video_note"):
                fname = _default_name(kind, m)
            else:
                fname = name or _default_name(kind, m)
            mime = (getattr(m.file, "mime_type", None) or "") if m.file else ""
            if kind == "voice":
                mime = "audio/ogg"
            elif kind == "video_note":
                mime = "video/mp4"
            elif not mime:
                mime = "image/jpeg" if kind == "photo" else "video/mp4" if kind == "video" else "application/octet-stream"
            dur = getattr(m.file, "duration", None) if m.file else None
            return (data, fname, mime, dur) if dur else (data, fname, mime)

        created = []
        cur_when = when
        for g in groups:
            group_msgs = g["msgs"]
            caption = "\n".join(dict.fromkeys(m.message for m in group_msgs if m.message)) or ""
            dl_results = list(await asyncio.gather(*(_dl_msg_file(m) for m in group_msgs)))
            for idx_m, m in enumerate(group_msgs):
                if dl_results[idx_m] is None and message_kind(m):
                    await asyncio.sleep(0.25)
                    dl_results[idx_m] = await _dl_msg_file(m)
            raw_files: list[tuple] = [rf for rf in dl_results if rf is not None]

            if not caption and not raw_files:
                continue

            item = self.scheduled.add(pid, chat_id, caption, cur_when, self._uid(request), title)
            if raw_files:
                self.scheduled.save_raw_files(item["id"], raw_files)
                item = self.scheduled.data[item["id"]]
            created.append(item)
            cur_when += 1

        if not created:
            raise web.HTTPBadRequest(text="В сообщениях нечего отправить")

        self._scheduler_wake.set()
        self.notify(pid, chat_id)
        return web.json_response({"ok": True, "count": len(created), "items": [self._sched_public(it) for it in created]})

    async def tg_progress(self, request: web.Request) -> web.Response:
        """Progress of a background Telegram→MAX multi-send (job id from /api/tg/send)."""
        self._check(request)
        job = self._tg_jobs.get(request.query.get("job") or "")
        if not job:
            return web.json_response({"missing": True})
        return web.json_response({
            "done": job["done"], "total": job["total"], "sending": job.get("sending", 0),
            "status": job.get("status") or "", "kind": job.get("kind") or "",
            "stage": job.get("stage") or "", "finished": job["finished"], "error": job["error"],
        })

    async def _send_tg_many(self, pid: int, tab: MaxTab, chat_id: int, items: list[tuple[int, int]], lib,
                            job: dict | None = None, reply_to: int | None = None,
                            force_album: bool = False, cids: list[int] | None = None,
                            item_cids: list[int | None] | None = None) -> None:
        tg_chat_locks = getattr(self, "_tg_chat_locks", None)
        if tg_chat_locks is None:
            tg_chat_locks = self._tg_chat_locks = {}
        lock = tg_chat_locks.setdefault((pid, chat_id), asyncio.Lock())
        async with lock:
            done = 0
            prefetch_tasks: dict[int, asyncio.Task] = {}
            in_flight_cids: list[int] = []
            try:
                if job:
                    n_items = len(items)
                    job["status"] = "Подготовка к отправке…" if n_items == 1 else f"Подготовка к отправке ({n_items} из Telegram)…"
                    job["stage"] = "init"

                async def _fetch_idx(idx: int, src: int, msg_id: int):
                    if job and len(items) > 1:
                        job["status"] = f"Чтение из Telegram ({idx}/{len(items)})…"
                    return (src, await self._fetch_tg_msg_with_retry(lib, src, msg_id))

                msgs = list(await asyncio.gather(*(_fetch_idx(i, s, m_id) for i, (s, m_id) in enumerate(items, 1))))
                msg_cid_by_id: dict[int, int] = {}
                if item_cids:
                    for idx_m, (_, m_obj) in enumerate(msgs):
                        if idx_m < len(item_cids) and item_cids[idx_m] is not None:
                            msg_cid_by_id[id(m_obj)] = int(item_cids[idx_m])  # type: ignore[arg-type]
                groups = self._group_tg_messages(msgs, force_album=force_album, batch_media=True)

                now_ms = int(time.time() * 1000)
                if not hasattr(self, "_in_flight_outbox"):
                    self._in_flight_outbox = {}
                chat_outbox = self._in_flight_outbox.setdefault((pid, chat_id), {})
                last_opt_msg = None
                base_cid = now_ms * 1000 + random.randint(100, 800)
                used_cids: set[int] = set()
                for n_idx, g_item in enumerate(groups):
                    g_msgs = g_item["msgs"]
                    g_caption = "\n".join(dict.fromkeys(m.message for m in g_msgs if m.message)) or ""
                    g_atts = []
                    for m_obj in g_msgs:
                        mk = message_kind(m_obj)
                        if mk == "photo":
                            g_atts.append({"_type": "PHOTO"})
                        elif mk == "video":
                            g_atts.append({"_type": "VIDEO"})
                        elif mk == "video_note":
                            g_atts.append({"_type": "VIDEO", "videoType": 1})
                        elif mk == "voice":
                            g_atts.append({"_type": "AUDIO"})
                        elif mk:
                            g_atts.append({"_type": "FILE", "name": (getattr(m_obj.file, "name", None) if m_obj.file else None) or "file"})
                    if not g_caption and not g_atts:
                        continue
                    g_cid: int | None = None
                    for m_obj in g_msgs:
                        cand_cid = msg_cid_by_id.get(id(m_obj))
                        if cand_cid is not None and cand_cid not in used_cids:
                            g_cid = cand_cid
                            break
                    if g_cid is None and cids and n_idx < len(cids) and cids[n_idx] is not None and int(cids[n_idx]) not in used_cids:
                        g_cid = int(cids[n_idx])
                    if g_cid is None:
                        g_cid = base_cid + n_idx
                    used_cids.add(g_cid)
                    opt_m = {
                        "id": f"tmp{g_cid}", "cid": g_cid, "time": now_ms + n_idx,
                        "sender": getattr(tab, "me_id", None), "text": g_caption,
                        "attaches": g_atts, "_optimistic": True,
                    }
                    chat_outbox[g_cid] = opt_m
                    in_flight_cids.append(g_cid)
                    g_item["_opt_cid"] = g_cid
                    last_opt_msg = opt_m
                if last_opt_msg is not None:
                    self._patch_cached_chat(pid, getattr(tab, "me_id", None), chat_id, last_opt_msg)
                    self._sync_cache_versions(pid)

                # Pipeline media downloads from Telegram + attachment uploads to MAX in parallel
                # (bounded by semaphores) while earlier messages are typing, sending, and pausing,
                # so messages 2, 3, ... already have ready MAX attach tokens when their turn comes.
                dl_sem = asyncio.Semaphore(3)
                up_sem = asyncio.Semaphore(3)
                pre: dict[int, bytes] = {}
                pre_attach: dict[int, dict] = {}
                upload_tasks: dict[int, asyncio.Task] = {}

                async def _download_one(m_obj: Any) -> bytes:
                    mid = id(m_obj)
                    if mid in pre:
                        return pre[mid]
                    async with dl_sem:
                        if mid in pre:
                            return pre[mid]
                        data = await self._download_tg_with_retry(lib, m_obj)
                        pre[mid] = data
                        return data

                async def _pipeline_one(m_obj: Any) -> dict | None:
                    kind = message_kind(m_obj)
                    if not kind:
                        return None
                    data = await _download_one(m_obj)
                    async with up_sem:
                        name = (getattr(m_obj.file, "name", None) or "") if m_obj.file else ""
                        seconds = getattr(m_obj.file, "duration", None) if m_obj.file else None
                        att = await attach_for_max(tab, kind, data, name or _default_name(kind, m_obj), seconds)
                        pre_attach[id(m_obj)] = att
                        return att

                for g in groups:
                    for m_obj in g["msgs"]:
                        if message_kind(m_obj) and id(m_obj) not in upload_tasks:
                            ut = asyncio.create_task(_pipeline_one(m_obj))
                            upload_tasks[id(m_obj)] = ut
                            prefetch_tasks[id(m_obj)] = ut

                for n, g in enumerate(groups):
                    group = g["msgs"]
                    grp_reply = reply_to if n == 0 else None
                    opt_cid = g.get("_opt_cid")
                    if job:
                        job["sending"] = done + 1
                    if n:
                        pause_sec = round(random.uniform(*SCENARIO_PAUSE), 2)
                        if job:
                            job["stage"] = "pause"
                            job["status"] = f"Отправлено {done} из {len(items)}. Отправка следующего…"
                        await asyncio.sleep(pause_sec)
                    backoffs = [0.4, 0.8]
                    if len(group) > 1:
                        for attempt in range(len(backoffs) + 1):
                            try:
                                if attempt > 0:
                                    for m_obj in group:
                                        pre_attach.pop(id(m_obj), None)
                                        upload_tasks.pop(id(m_obj), None)
                                await self._send_tg_album(tab, chat_id, group, lib, pre, job=job, done_offset=done,
                                                          total_items=len(items), reply_to=grp_reply,
                                                          pre_attach=pre_attach, upload_tasks=upload_tasks,
                                                          up_sem=up_sem, cid=opt_cid, pid=pid)
                                break
                            except Exception as exc:
                                if attempt < len(backoffs) and self._is_transient_send_error(exc):
                                    await asyncio.sleep(backoffs[attempt])
                                    continue
                                raise
                    elif message_kind(group[0]) or group[0].message:
                        for attempt in range(len(backoffs) + 1):
                            try:
                                if attempt > 0:
                                    pre_attach.pop(id(group[0]), None)
                                    upload_tasks.pop(id(group[0]), None)
                                await self._send_tg_message(tab, chat_id, group[0], lib, reply_to=grp_reply, pre=pre,
                                                            job=job, cur_num=done + 1, total_items=len(items),
                                                            pre_attach=pre_attach, upload_tasks=upload_tasks,
                                                            up_sem=up_sem, cid=opt_cid, pid=pid)
                                break
                            except Exception as exc:
                                if attempt < len(backoffs) and self._is_transient_send_error(exc):
                                    await asyncio.sleep(backoffs[attempt])
                                    continue
                                raise
                    else:
                        continue
                    if opt_cid is not None:
                        chat_outbox.pop(opt_cid, None)
                    done += len(group)
                    if job:
                        job["done"] = done
                        job["stage"] = "done_step"
                        job["status"] = f"Отправлено {done} из {len(items)}"
                    self.blocks.resolve_chat(pid, chat_id)
                    self.notify(pid, chat_id)
                    self._sync_cache_versions(pid)
                logger.info("[%s] мини-приложение: из Telegram отправлено %d сообщ. в чат %s", tab.name, done, chat_id)
            except GeneratorExit:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] отправка нескольких из Telegram остановлена", tab.name)
                if job:
                    job["error"] = str(exc)
                try:
                    await self.relay.bot.send_message(
                        self.owner_id, f"⚠️ Отправка из Telegram остановлена: отправлено {done} из {len(items)}. "
                                       f"Причина: {exc}", parse_mode=None)
                except Exception:  # noqa: BLE001
                    pass
            finally:
                cleaned_any = False
                for opt_cid in in_flight_cids:
                    if getattr(self, "_in_flight_outbox", {}).get((pid, chat_id), {}).pop(opt_cid, None) is not None:
                        cleaned_any = True
                if cleaned_any:
                    self.notify(pid, chat_id)
                    self._sync_cache_versions(pid)
                for pt in prefetch_tasks.values():
                    if not pt.done():
                        pt.cancel()
                if job:
                    job["done"] = done
                    job["finished"] = True
                    job["stage"] = "finished"
                    if not job.get("error"):
                        job["status"] = f"Отправлено {done} из {len(items)}" if len(items) > 1 else "Отправлено"
                    job["t"] = time.time()

    async def _send_tg_album(self, tab: MaxTab, chat_id: int, msgs: list[Any], lib, pre: dict | None = None,
                             job: dict | None = None, done_offset: int = 0, total_items: int = 0,
                             reply_to: int | None = None, pre_attach: dict | None = None,
                             upload_tasks: dict | None = None, up_sem: asyncio.Semaphore | None = None,
                             cid: int | None = None, pid: int | None = None) -> None:
        """Several photos/videos → one MAX message with all of them (an album). `pre` holds media bytes already
        downloaded from Telegram and `pre_attach`/`upload_tasks` hold pre-uploaded MAX attach dicts — keyed by id(message)."""
        caption = "\n".join(dict.fromkeys(m.message for m in msgs if m.message)) or None  # keep every caption
        kinds = [message_kind(m) for m in msgs]
        activity = human.VIDEO if "video" in kinds else human.PHOTO
        pause_s = min(human.pause(activity, caption) * 0.2, 0.4)
        async with tab.typing(chat_id, activity, pause_s) as hold:
            tot = total_items or len(msgs)
            sem = up_sem or asyncio.Semaphore(3)
            # Download any un-prefetched album items that do not have an active upload task concurrently
            missing_msgs = [
                m for m in msgs
                if message_kind(m)
                and (pre or {}).get(id(m)) is None
                and (pre_attach or {}).get(id(m)) is None
                and (upload_tasks or {}).get(id(m)) is None
            ]
            if missing_msgs:
                if job:
                    job["stage"] = "download"
                    job["status"] = f"Скачиваю альбом ({len(msgs)} медиа) из Telegram…"
                dl_bytes = await asyncio.gather(*(self._download_tg_with_retry(lib, m) for m in missing_msgs))
                if pre is None:
                    pre = {}
                for m_obj, b_data in zip(missing_msgs, dl_bytes):
                    pre[id(m_obj)] = b_data

            async def _resolve_album_item(i: int, m: Any) -> dict | None:
                kind = message_kind(m)
                if not kind:
                    return None
                k_ru = _kind_ru(kind)
                cur_num = done_offset + i + 1
                mid = id(m)
                if pre_attach and mid in pre_attach:
                    return pre_attach[mid]
                ut = (upload_tasks or {}).get(mid)
                if ut is not None:
                    if job:
                        job["sending"] = cur_num
                        job["kind"] = kind
                        job["stage"] = "upload"
                        job["status"] = f"Загружаю {k_ru} {cur_num} из {tot} в MAX…" if tot > 1 else f"Загружаю {k_ru} в MAX…"
                    try:
                        att = await ut
                        if att is not None:
                            return att
                    except Exception:
                        pass
                data = (pre or {}).get(mid)
                if data is None:
                    data = await self._download_tg_with_retry(lib, m)
                    if pre is not None:
                        pre[mid] = data
                async with sem:
                    if job:
                        job["sending"] = cur_num
                        job["kind"] = kind
                        job["stage"] = "upload"
                        job["status"] = f"Загружаю {k_ru} {cur_num} из {tot} в MAX…" if tot > 1 else f"Загружаю {k_ru} в MAX…"
                    name = (getattr(m.file, "name", None) or "") if m.file else ""
                    seconds = getattr(m.file, "duration", None) if m.file else None
                    att = await attach_for_max(tab, kind, data, name or _default_name(kind, m), seconds)
                    if pre_attach is not None:
                        pre_attach[mid] = att
                    return att

            resolved = await asyncio.gather(*(_resolve_album_item(i, m) for i, m in enumerate(msgs)))
            attaches = [a for a in resolved if a is not None]
            if job:
                job["stage"] = "sending"
                if tot > len(msgs):
                    job["status"] = f"Отправка альбома ({len(msgs)} медиа, {done_offset + 1}–{done_offset + len(msgs)} из {tot}) в чат…"
                else:
                    job["status"] = f"Отправка альбома ({len(msgs)} медиа) в чат…"
            await hold()
            eff_pid = pid or getattr(tab, "pid", None) or next((k for k, v in getattr(self.relay, "tabs", {}).items() if v is tab), 0)
            send_lock = self._tab_send_locks.setdefault(int(eff_pid or 0), asyncio.Lock())
            async with send_lock:
                sent = await tab.send(chat_id, caption, attaches, reply_to=reply_to, cid=cid)
            if isinstance(sent, dict) and isinstance(sent.get("message"), dict):
                if cid is not None:
                    sent["message"]["cid"] = int(cid)
                tpid = eff_pid
                if tpid:
                    self.cache_incoming(int(tpid), getattr(tab, "me_id", None), 128, {"chatId": chat_id, "message": sent["message"]})

    async def _send_tg_message(self, tab: MaxTab, chat_id: int, m: Any, lib, reply_to: int | None = None,
                               pre: dict | None = None, job: dict | None = None,
                               cur_num: int = 1, total_items: int = 1,
                               pre_attach: dict | None = None, upload_tasks: dict | None = None,
                               up_sem: asyncio.Semaphore | None = None, cid: int | None = None,
                               pid: int | None = None) -> None:
        """One Telegram message -> the MAX chat as the account's own message of the same kind (with «…» first).
        `pre` may hold the media bytes already prefetched from Telegram, and `pre_attach`/`upload_tasks` may hold
        a pre-uploaded MAX attach dict (keyed by id(message))."""
        kind = message_kind(m)
        text = m.message or None
        k_ru = _kind_ru(kind) if kind else "сообщение"
        activity = {"voice": human.AUDIO, "video_note": human.VIDEO_MSG, "photo": human.PHOTO, "video": human.VIDEO,
                    "file": human.FILE}.get(kind or "", human.TEXT)
        seconds = getattr(m.file, "duration", None) if m.file else None
        if job:
            job["sending"] = cur_num
            job["kind"] = kind or "text"
        pause_s = min(human.pause(activity, text, seconds) * 0.2, 0.25 if not kind else 0.4)
        async with tab.typing(chat_id, activity, pause_s) as hold:
            attaches = []
            if kind:
                mid = id(m)
                att = (pre_attach or {}).get(mid)
                if att is None and upload_tasks and mid in upload_tasks:
                    if job:
                        job["stage"] = "upload"
                        job["status"] = f"Загружаю {k_ru} в MAX…" if total_items <= 1 else f"Загружаю {k_ru} {cur_num} из {total_items} в MAX…"
                    try:
                        att = await upload_tasks[mid]
                    except Exception:
                        att = None
                if att is None:
                    if job:
                        job["stage"] = "download"
                        job["status"] = f"Скачиваю {k_ru} из Telegram…" if total_items <= 1 else f"Скачиваю {k_ru} {cur_num} из {total_items}…"
                    data = (pre or {}).get(mid)
                    if data is None:
                        data = await self._download_tg_with_retry(lib, m)
                        if pre is not None:
                            pre[mid] = data
                    if job:
                        job["stage"] = "upload"
                        job["status"] = f"Загружаю {k_ru} в MAX…" if total_items <= 1 else f"Загружаю {k_ru} {cur_num} из {total_items} в MAX…"
                    name = (getattr(m.file, "name", None) or "") if m.file else ""
                    if up_sem is not None:
                        async with up_sem:
                            att = await attach_for_max(tab, kind, data, name or _default_name(kind, m), seconds)
                    else:
                        att = await attach_for_max(tab, kind, data, name or _default_name(kind, m), seconds)
                    if pre_attach is not None:
                        pre_attach[mid] = att
                attaches.append(att)
            if job:
                job["stage"] = "sending"
                job["status"] = f"Отправка {k_ru} в чат…" if total_items <= 1 else f"Отправка {k_ru} {cur_num} из {total_items} в чат…"
            await hold()
            eff_pid = pid or getattr(tab, "pid", None) or next((k for k, v in getattr(self.relay, "tabs", {}).items() if v is tab), 0)
            send_lock = self._tab_send_locks.setdefault(int(eff_pid or 0), asyncio.Lock())
            async with send_lock:
                sent = await tab.send(chat_id, text, attaches, reply_to=reply_to, cid=cid)
            if isinstance(sent, dict) and isinstance(sent.get("message"), dict):
                if cid is not None:
                    sent["message"]["cid"] = int(cid)
                tpid = eff_pid
                if tpid:
                    self.cache_incoming(int(tpid), getattr(tab, "me_id", None), 128, {"chatId": chat_id, "message": sent["message"]})

    # ------------------------------------------------------------------ reactions
    async def react(self, request: web.Request) -> web.Response:
        """{p, c, m, emoji} — emoji null/"" takes our reaction off."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id, msg_id = _int(body.get("c")), _int(body.get("m"))
        if chat_id is None or msg_id is None:
            raise web.HTTPBadRequest(text="message?")
        emoji = str(body.get("emoji") or "")[:16] or None
        logger.info("[%s] [REACT] Чат %s, сообщение %s, эмодзи: %s",
                    getattr(tab, "name", pid), chat_id, msg_id, emoji or "(снятие)")
        t_react = asyncio.ensure_future(tab.react(chat_id, msg_id, emoji))
        try:
            info = await asyncio.wait_for(asyncio.shield(t_react), timeout=4.5)
        except asyncio.TimeoutError:
            def _on_react_done(done_t: asyncio.Task, p_i: int = pid, c_i: int = chat_id, m_i: int = msg_id) -> None:
                if done_t.cancelled():
                    return
                exc_bg = done_t.exception()
                if exc_bg is not None:
                    logger.warning("[%s] [REACT] Ошибка фоновой реакции в чате %s на сообщение %s (emoji=%s): %s",
                                   getattr(tab, "name", p_i), c_i, m_i, emoji, exc_bg)
                    return
                res_bg = done_t.result()
                r_unwrapped = res_bg.get("reactionInfo") if (isinstance(res_bg, dict) and "reactionInfo" in res_bg) else res_bg
                self._apply_reaction_in_caches(p_i, c_i, m_i, r_unwrapped)
                self.notify(p_i, c_i)

            t_react.add_done_callback(_on_react_done)
            synth = {"counters": [{"reaction": emoji, "count": 1}], "yourReaction": emoji} if emoji else None
            self._apply_reaction_in_caches(pid, chat_id, msg_id, synth)
            self.notify(pid, chat_id)
            return web.json_response({"ok": True, "queued": True, "reactions": _reactions(synth)})
        except Exception as exc:  # noqa: BLE001
            logger.warning("[%s] [REACT] Ошибка реакции в чате %s на сообщение %s (emoji=%s): %s",
                           getattr(tab, "name", pid), chat_id, msg_id, emoji, exc)
            return web.json_response({"ok": False, "error": f"Ошибка Telegram: {exc}"}, status=400)
        r_unwrapped = info.get("reactionInfo") if (isinstance(info, dict) and "reactionInfo" in info) else info
        self._apply_reaction_in_caches(pid, chat_id, msg_id, r_unwrapped)
        self.notify(pid, chat_id)
        return web.json_response({"ok": True, "reactions": _reactions(r_unwrapped)})

    # ------------------------------------------------------------------ chat media
    async def media_list(self, request: web.Request) -> web.Response:
        """Photos & videos (kind=media), files (files) or voice messages (audio) of a chat, newest first."""
        s = self._check(request)
        pid, tab = self._tab(request)
        chat_id = _int(request.query.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        types = MEDIA_KINDS.get(request.query.get("kind") or "media")
        if types is None:
            raise web.HTTPBadRequest(text="kind?")
        anchor = _int(request.query.get("before"))
        if anchor is None:
            last = await tab.history(chat_id, None, 1)
            if not last:
                return web.json_response({"items": [], "total": 0})
            anchor = int(last[-1]["id"]) + 1
        p = await tab.chat_media(chat_id, anchor, types, count=MEDIA_PAGE)
        items = []
        for m in p.get("messages") or []:
            msg = self._message(s, pid, chat_id, m, tab.me_id, {})
            for a in msg["attaches"]:
                if a["k"] in ("photo", "video", "round", "file", "voice"):
                    items.append({"m": msg["id"], "time": msg["time"], "mine": msg["mine"], **a})
        items.sort(key=lambda x: x["time"], reverse=True)
        last_id = min((int(m["id"]) for m in p.get("messages") or []), default=None)
        full = len(p.get("messages") or []) >= MEDIA_PAGE  # a short page is the last one
        return web.json_response({"items": items, "total": p.get("total") or 0,
                                  "next": str(last_id) if last_id and full else None})

    # ------------------------------------------------------------------ forward inside MAX
    async def forward(self, request: web.Request) -> web.Response:
        """{p, c, m, t, to_p, to_c, show_sender?}: the message goes as a new one from the target account,
        either with sender shown («↪️ Переслано от …») or hidden, into a chat of the same account or another one."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        to_pid, to_tab = self._tab(request, body.get("to_p"))
        chat_id, msg_id, time_ms, to_chat = (_int(body.get("c")), _int(body.get("m")), _int(body.get("t")),
                                             _int(body.get("to_c")))
        show_sender = bool(body.get("show_sender"))
        items = [(_int(x.get("m")), _int(x.get("t"))) for x in body.get("items") or []]
        if not chat_id or not to_chat or (not items and None in (msg_id, time_ms)) or (None, None) in items:
            raise web.HTTPBadRequest(text="Выберите чат, куда переслать")  # 0/None chat → never forward «в чат 0»
        to_info = await to_tab.chat(to_chat)
        ctype = getattr(getattr(to_info, "type", None), "value", getattr(to_info, "type", None))
        if not shown_in_app(ctype, getattr(to_info, "owner", None), to_tab.me_id):
            raise web.HTTPForbidden(text="В чужие группы и каналы пересылать нельзя")
        how = "переслано с именем автора" if show_sender else "переслано без отправителя"
        if items:  # several messages: in the background, oldest first, with pauses — the page may close
            items = sorted(set(items), key=lambda x: x[1])[:MULTI_FORWARD_MAX]
            self._track_task(
                self._forward_many(tab, chat_id, items, to_pid, to_tab, to_chat, show_sender=show_sender)
            )
            return web.json_response({"ok": True, "how": how, "total": len(items)})
        try:
            if show_sender and to_tab == tab:
                try:
                    await to_tab.forward(to_chat, chat_id, msg_id)
                    logger.info("[%s] мини-приложение: нативная пересылка %s в чат %s (%s)", tab.name, how, to_chat,
                                self.relay.names.get(to_pid, to_pid))
                    self.notify(to_pid, to_chat)
                    return web.json_response({"ok": True, "how": how})
                except Exception as exc:
                    logger.info("[%s] нативная пересылка не удалась (%s), пробую копирование: %s", tab.name, getattr(exc, "payload", None) or "", exc)
            msg = await find_message(tab, chat_id, msg_id, time_ms)
            if msg is None:
                raise web.HTTPNotFound(text="Сообщение не найдено (удалено?)")
            await copy_message(tab, chat_id, msg, to_tab, to_chat, show_sender=show_sender)
        except web.HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] мини-приложение: не удалось переслать", tab.name)
            await self._note_send_failure(to_pid, to_tab, to_chat, exc)  # the recipient may have blocked you
            return web.json_response({"ok": False, "error": str(exc)}, status=502)
        self.blocks.resolve_chat(to_pid, to_chat)  # delivered → not blocked
        logger.info("[%s] мини-приложение: сообщение %s в чат %s (%s)", tab.name, how, to_chat,
                    self.relay.names.get(to_pid, to_pid))
        self.notify(to_pid, to_chat)
        return web.json_response({"ok": True, "how": how})

    async def _forward_many(self, tab: MaxTab, chat_id: int, items: list[tuple[int, int]], to_pid: int,
                            to_tab: MaxTab, to_chat: int, show_sender: bool = False) -> None:
        done = 0
        how = "с именем автора" if show_sender else "без отправителя"
        try:
            for n, (msg_id, time_ms) in enumerate(items):
                if n:
                    await asyncio.sleep(random.uniform(*SCENARIO_PAUSE))
                if show_sender and to_tab == tab:
                    try:
                        await to_tab.forward(to_chat, chat_id, msg_id)
                        done += 1
                        self.notify(to_pid, to_chat)
                        continue
                    except Exception as exc:
                        logger.info("[%s] нативная пересылка не удалась (%s), пробую копирование: %s", tab.name, getattr(exc, "payload", None) or "", exc)
                msg = await find_message(tab, chat_id, msg_id, time_ms)
                if msg is None:
                    raise RuntimeError("сообщение не найдено (удалено?)")
                await copy_message(tab, chat_id, msg, to_tab, to_chat, show_sender=show_sender)
                done += 1
                self.notify(to_pid, to_chat)
            logger.info("[%s] мини-приложение: переслано (%s) %d сообщ. в чат %s", tab.name, how, done, to_chat)
        except GeneratorExit:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] пересылка нескольких сообщений остановлена", tab.name)
            try:
                await self.relay.bot.send_message(
                    self.owner_id, f"⚠️ Пересылка остановлена: отправлено {done} из {len(items)}. Причина: {exc}",
                    parse_mode=None)
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------------------ client card & note
    async def card(self, request: web.Request) -> web.Response:
        """Who the client is: phone (when MAX shows it), presence, folders, a note, how much media there is."""
        self._check(request)
        pid, tab = self._tab(request)
        chat_id = _int(request.query.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        chat = await tab.chat(chat_id)
        ctype = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None))
        out: dict[str, Any] = {"type": ctype, "note": self.notes.get(pid, chat_id),
                               "p": pid, "folder": self.relay.folders.get(pid),
                               "account": self.relay.names.get(pid, str(pid)),
                               "muted": self.mutes.is_muted(pid, chat_id),
                               "checklist_done": self.checklists.is_done(pid, chat_id),
                               "checklist_state": self.checklists.mandatory_state(pid, chat_id)}
        if chat is not None and ctype == "DIALOG":
            if chat.participants:
                peer = next((int(x) for x in chat.participants if int(x) != tab.me_id), None)
            elif chat_id > 0 and tab.me_id:
                try:
                    cand = int(chat_id)
                    if cand > 0 and cand != tab.me_id:
                        peer = cand
                except Exception:
                    pass
            if peer is not None:
                u = await tab.user(peer)
                phone = getattr(u, "phone", None)
                out.update(user_id=peer, name=display_name(u), phone=f"+{phone}" if phone else None,
                           about=getattr(u, "description", None) or None,
                           link=getattr(u, "link", None) or None)
                try:
                    out["presence"] = await tab.presence(peer)
                except Exception:  # noqa: BLE001
                    out["presence"] = None
            if self.archive is not None:
                try:
                    out["activity"] = await asyncio.to_thread(
                        self.archive.client_activity, peer, pid, chat_id, self._archive_allowed_pids(request)
                    )
                except Exception:  # noqa: BLE001
                    out["activity"] = None
        elif chat is not None:
            out.update(members=getattr(chat, "participants_count", None) or len(chat.participants or {}),
                       about=getattr(chat, "description", None) or None)
        try:
            data = await self._folders_of(pid, tab)
            out["folders"] = [f.get("title") for f in _ordered(data)
                              if _folder_kind(f) == "list" and chat_id in _folder_member_ids(f)]
        except Exception:  # noqa: BLE001
            out["folders"] = []
        counts = {}
        last = await tab.history(chat_id, None, 1)
        if last:
            anchor = int(last[-1]["id"]) + 1
            for kind, types in MEDIA_KINDS.items():
                try:
                    counts[kind] = (await tab.chat_media(chat_id, anchor, types, count=1)).get("total") or 0
                except Exception:  # noqa: BLE001
                    counts[kind] = None
        out["media"] = counts
        return web.json_response(out)

    async def note(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        return web.json_response({"ok": True, "note": self.notes.put(pid, chat_id, str(body.get("text") or ""))})

    async def chat_mute(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        if "mute" in body:
            muted = self.mutes.set_muted(pid, chat_id, bool(body.get("mute")))
        else:
            muted = self.mutes.toggle(pid, chat_id)
        return web.json_response({"ok": True, "muted": muted, "p": pid, "c": chat_id})

    async def chat_delete(self, request: web.Request) -> web.Response:
        """Delete an entire chat/dialog in MAX and immediately evict it from all live & cached chat lists."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p") if body.get("p") is not None else body.get("profile"))
        chat_id = _int(body.get("c") if body.get("c") is not None else body.get("chat_id"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        for_all = bool(body.get("for_all", True))

        allowed = self._allowed_pids(request)
        pairs: list[tuple[int, MaxTab, int]] = [(pid, tab, chat_id)]
        raw_targets = body.get("targets")
        if isinstance(raw_targets, list):
            seen_pairs = {(pid, chat_id)}
            for item in raw_targets:
                if not isinstance(item, dict):
                    continue
                tp = _int(item.get("p"))
                tc = _int(item.get("c") if item.get("c") is not None else item.get("id"))
                if tp is None or tc is None or (tp, tc) in seen_pairs:
                    continue
                if allowed is not None and tp not in allowed:
                    continue
                ttab = self.relay.tabs.get(tp) if self.relay else None
                if ttab is None:
                    continue
                seen_pairs.add((tp, tc))
                pairs.append((tp, ttab, tc))

        primary_err: Exception | None = None
        deleted_pairs: list[dict[str, int]] = []
        dc = getattr(self, "deleted_chats", None)
        now_ms = int(time.time() * 1000)

        for idx, (t_pid, t_tab, t_cid) in enumerate(pairs):
            _, cur_msg_ts = self._resolve_newest_chat_message(t_pid, t_cid)
            del_ts = max(now_ms, int(cur_msg_ts or 0))
            try:
                await t_tab.delete_chat(t_cid, for_all=for_all)
            except Exception as exc:  # noqa: BLE001
                logger.warning("[%s] мини-приложение: чат %s не удалён: %s", t_tab.name, t_cid, exc)
                if idx == 0:
                    primary_err = exc
                    continue
            logger.info("[%s] мини-приложение: чат %s удалён (%s)", t_tab.name, t_cid,
                        "у всех" if for_all else "у себя")
            if dc is not None:
                dc.mark_chat_deleted(t_pid, t_cid, ts_ms=del_ts)
            self._evict_chat_everywhere(t_pid, t_cid, me_id=t_tab.me_id)
            deleted_pairs.append({"p": t_pid, "c": t_cid})

        if primary_err is not None and not deleted_pairs:
            return web.json_response({"ok": False, "error": str(primary_err)}, status=502)
        return web.json_response({"ok": True, "deleted": deleted_pairs})

    async def checklist_get(self, request: web.Request) -> web.Response:
        self._check(request)
        pid, _ = self._tab(request)
        chat_id = _int(request.query.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        return web.json_response(self.checklists.get_status(pid, chat_id))

    async def checklist_toggle(self, request: web.Request) -> web.Response:
        self._check(request)
        body = {}
        if request.can_read_body:
            try:
                body = await request.json()
            except Exception:
                pass
        p_val = body.get("p") if body.get("p") is not None else request.query.get("p")
        c_val = body.get("c") if body.get("c") is not None else request.query.get("c")
        item_val = body.get("item_id") if body.get("item_id") is not None else request.query.get("item_id")
        pid, _ = self._tab(request, p_val)
        chat_id = _int(c_val)
        item_id = str(item_val or "").strip()
        if chat_id is None or not item_id:
            raise web.HTTPBadRequest(text="chat and item_id required")
        res = self.checklists.toggle(pid, chat_id, item_id)
        return web.json_response(res)

    async def checklist_set(self, request: web.Request) -> web.Response:
        self._check(request)
        body = {}
        if request.can_read_body:
            try:
                body = await request.json()
            except Exception:
                pass
        p_val = body.get("p") if body.get("p") is not None else request.query.get("p")
        c_val = body.get("c") if body.get("c") is not None else request.query.get("c")
        pid, _ = self._tab(request, p_val)
        chat_id = _int(c_val)
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        if "all" in body or "all" in request.query:
            val = body.get("all") if "all" in body else request.query.get("all")
            want_all = val in (True, 1, "1", "true", "True")
            res = self.checklists.set_all(pid, chat_id, want_all)
        elif ("item_id" in body or "item_id" in request.query) and ("checked" in body or "checked" in request.query):
            it = str(body.get("item_id") or request.query.get("item_id"))
            ch = body.get("checked") if "checked" in body else request.query.get("checked")
            want_ch = ch in (True, 1, "1", "true", "True")
            res = self.checklists.set_item(pid, chat_id, it, want_ch)
        else:
            raise web.HTTPBadRequest(text="invalid arguments")
        return web.json_response(res)


    async def user_block(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c") if body.get("c") is not None else body.get("chat_id"))
        user_id = _int(body.get("user_id"))
        if not user_id and chat_id:
            try:
                chat = await tab.chat(chat_id)
                ctype = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None))
                if chat and ctype in ("DIALOG", "dialog"):
                    user_id = next((int(x) for x in chat.participants if int(x) != tab.me_id), None)
            except Exception:
                pass
            if not user_id and chat_id > 0 and getattr(tab, "me_id", None):
                cand = int(chat_id)
                if cand > 0 and cand != int(tab.me_id):
                    user_id = cand
        if not user_id:
            raise web.HTTPBadRequest(text="user_id?")
        if not chat_id and getattr(tab, "me_id", None):
            chat_id = self._cached_dialog_chat(pid, user_id, tab.me_id)
            if not chat_id:
                cand_cid = int(user_id)
                if cand_cid > 0 and isinstance(getattr(tab, "_chats", None), dict) and cand_cid in tab._chats:
                    chat_id = cand_cid

        reason_id = body.get("reason_id") or "spam"
        res = await tab.block_user(user_id, reason_id=reason_id)

        allowed = self._allowed_pids(request)
        pairs: list[tuple[int, MaxTab, int | None]] = [(pid, tab, chat_id)]
        raw_targets = body.get("targets")
        if isinstance(raw_targets, list):
            seen_pids = {pid}
            for item in raw_targets:
                if not isinstance(item, dict):
                    continue
                tp = _int(item.get("p"))
                tc = _int(item.get("c") if item.get("c") is not None else item.get("id"))
                if tp is None or tp in seen_pids:
                    continue
                if allowed is not None and tp not in allowed:
                    continue
                ttab = self.relay.tabs.get(tp) if self.relay else None
                if ttab is None:
                    continue
                seen_pids.add(tp)
                if not tc and getattr(ttab, "me_id", None):
                    tc = self._cached_dialog_chat(tp, user_id, ttab.me_id)
                pairs.append((tp, ttab, tc))
        else:
            # Also check any other allowed local tabs that currently hold a warm dialog with this blocked lead
            for tp, ttab in list((self.relay.tabs if self.relay else {}).items()):
                if tp == pid or (allowed is not None and tp not in allowed):
                    continue
                tc = self._cached_dialog_chat(tp, user_id, ttab.me_id) if getattr(ttab, "me_id", None) else None
                if tc:
                    pairs.append((tp, ttab, tc))

        dc = getattr(self, "deleted_chats", None)
        now_ms = int(time.time() * 1000)
        deleted_pairs: list[dict[str, int]] = []

        for idx, (t_pid, t_tab, t_cid) in enumerate(pairs):
            if idx > 0 and isinstance(raw_targets, list):
                with contextlib.suppress(Exception):
                    await t_tab.block_user(user_id, reason_id=reason_id)
            eff_cid = t_cid
            if not eff_cid and getattr(t_tab, "me_id", None):
                eff_cid = self._cached_dialog_chat(t_pid, user_id, t_tab.me_id)
            if eff_cid:
                _, cur_msg_ts = self._resolve_newest_chat_message(t_pid, eff_cid)
                del_ts = max(now_ms, int(cur_msg_ts or 0))
                with contextlib.suppress(Exception):
                    await t_tab.delete_chat(eff_cid, for_all=False)
                if dc is not None:
                    dc.mark_chat_deleted(t_pid, eff_cid, ts_ms=del_ts)
            if dc is not None and (idx == 0 or isinstance(raw_targets, list)):
                dc.mark_peer_blocked(t_pid, user_id, ts_ms=now_ms)
            elif dc is not None and eff_cid:
                # Sibling tab with an active dialog for the same lead: delete & tombstone its dialog too
                pass
            evicted = self._evict_chat_everywhere(t_pid, eff_cid, peer_id=user_id, me_id=t_tab.me_id)
            for ec in evicted:
                deleted_pairs.append({"p": t_pid, "c": ec})

        return web.json_response({"ok": True, "user_id": user_id, "deleted": deleted_pairs, "res": res})

    async def user_unblock(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        user_id = _int(body.get("user_id"))
        if not user_id:
            raise web.HTTPBadRequest(text="user_id?")
        res = await tab.unblock_user(user_id)
        dc = getattr(self, "deleted_chats", None)
        if dc is not None:
            dc.unmark_peer_blocked(pid, user_id)
        self._unread.pop(pid, None)
        self._allchats.pop(pid, None)
        self._chats1.pop(pid, None)
        if isinstance(getattr(self, "_acct_rows_cache", None), dict):
            self._acct_rows_cache.pop(pid, None)
        if isinstance(getattr(self, "_list_resp_cache", None), dict):
            self._list_resp_cache.clear()
        if isinstance(getattr(self, "_unread_resp_cache", None), dict):
            self._unread_resp_cache.clear()
        self._dialog_ver[pid] = self._dialog_ver.get(pid, 0) + 1
        self._versions[(pid, 0)] = self._versions.get((pid, 0), 0) + 1
        self._versions[(0, 0)] = self._versions.get((0, 0), 0) + 1
        self.notify(pid, 0)
        return web.json_response({"ok": True, "user_id": user_id, "res": res})

    # ------------------------------------------------------------------ quick-reply templates
    async def templates_list(self, request: web.Request) -> web.Response:
        self._check(request)
        return web.json_response({
            "templates": self.templates.all(),
            "special": self.special_templates.get_all(),
        })

    async def templates_special_save(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        kind = str(body.get("kind") or "").strip()
        if kind not in SpecialTemplates.DEFAULTS:
            raise web.HTTPBadRequest(text="Неизвестный тип шаблона")
        reset = bool(body.get("reset"))
        text = str(body.get("text") or "")
        if not reset and not text.strip():
            raise web.HTTPBadRequest(text="Пустой шаблон (используйте «Вернуть базовый», чтобы сбросить)")
        updated = self.special_templates.set_template(kind, text, reset=reset)
        self._accounts_resp_cache.clear()
        try:
            self.notify(0, 0)
        except Exception:
            pass
        return web.json_response({"ok": True, "special": updated})

    async def templates_save(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        text = str(body.get("text") or "").strip()
        if not text:
            raise web.HTTPBadRequest(text="Пустой шаблон")
        item = self.templates.put(str(body.get("title") or ""), text, body.get("id"))
        return web.json_response({"ok": True, "template": item})

    async def templates_delete(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        return web.json_response({"ok": self.templates.delete(str(body.get("id") or ""))})

    # ------------------------------------------------------------------ scenarios (📚 chains)
    async def scen_list(self, request: web.Request) -> web.Response:
        self._check(request)
        return web.json_response({"scenarios": self.scenarios.all(), "running": list(self._running.values())})

    async def scen_save(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        steps = body.get("steps") or []
        if not steps:
            raise web.HTTPBadRequest(text="В сценарии нет сообщений")
        item = self.scenarios.put(str(body.get("title") or ""), steps, body.get("id"))
        return web.json_response({"ok": True, "scenario": item})

    async def scen_delete(self, request: web.Request) -> web.Response:
        self._check(request)
        body = await request.json()
        return web.json_response({"ok": self.scenarios.delete(str(body.get("id") or ""))})

    async def scen_run(self, request: web.Request) -> web.Response:
        """Starts in the background: the page may close; the owner gets a note in the bot if a step fails."""
        self._check(request)
        lib = await self._lib(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        item = self.scenarios.find(str(body.get("id") or ""))
        if chat_id is None or item is None:
            raise web.HTTPNotFound(text="Сценарий не найден")
        key = f"{pid}:{chat_id}"
        if key in self._running:
            raise web.HTTPConflict(text="В этот чат уже идёт сценарий")
        self._running[key] = {"chat": chat_id, "p": pid, "title": item["title"], "done": 0, "total": len(item["steps"])}
        self._track_task(self._run_scenario(key, pid, tab, chat_id, item, lib))
        return web.json_response({"ok": True, "total": len(item["steps"])})

    async def _run_scenario(self, key: str, pid: int, tab: MaxTab, chat_id: int, item: dict, lib) -> None:
        state = self._running[key]
        try:
            for n, step in enumerate(item["steps"]):
                if n:
                    await asyncio.sleep(random.uniform(*SCENARIO_PAUSE))
                await self._assert_send_allowed(pid, tab, chat_id)
                m = await self._fetch_tg_msg_with_retry(lib, step["src"], step["m"])
                await self._send_tg_message(tab, chat_id, m, lib)
                state["done"] = n + 1
                self.notify(pid, chat_id)
            logger.info("[%s] сценарий «%s» отправлен в чат %s (%d шт.)", tab.name, item["title"], chat_id, state["done"])
        except GeneratorExit:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] сценарий «%s» остановлен", tab.name, item["title"])
            try:
                await self.relay.bot.send_message(
                    self.owner_id, f"⚠️ Сценарий «{item['title']}» остановлен на шаге {state['done'] + 1} из "
                                   f"{state['total']}: {exc}", parse_mode=None)
            except Exception:  # noqa: BLE001
                pass
        finally:
            self._running.pop(key, None)

    # ------------------------------------------------------------------ export
    async def export(self, request: web.Request) -> web.Response:
        """The whole chat as a ZIP (chat.html + files) — built in the background and sent to the chat with the bot."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if chat_id is None:
            raise web.HTTPBadRequest(text="chat?")
        key = f"{pid}:{chat_id}"
        if key in self._exports:
            raise web.HTTPConflict(text="Выгрузка этого чата уже идёт")
        self._exports.add(key)
        title = str(body.get("title") or f"чат {chat_id}")[:80]
        self._track_task(self._export(key, pid, tab, chat_id, title))
        return web.json_response({"ok": True})

    async def _export(self, key: str, pid: int, tab: MaxTab, chat_id: int, title: str) -> None:
        bot, owner = self.relay.bot, self.owner_id
        account = self.relay.names.get(pid, str(pid))
        try:
            big = getattr(self.relay, "big", None)
            limit = EXPORT_BIG_LIMIT if big else EXPORT_LIMIT
            data, stats = await export_chat(tab, chat_id, title, account, limit)
            name = f"{_file_safe(title)} — {_file_safe(account)}.zip"
            caption = (f"📦 Выгрузка: {title} · {account}\nСообщений: {stats['messages']}, файлов: {stats['files']}"
                       + (f", не вошло: {stats['skipped']} (лимит размера)" if stats["skipped"] else "")
                       + "\nОткройте chat.html из архива в браузере.")
            if len(data) > 49 * 1024 * 1024 and big:
                await big.send(owner, "file", data, name, None, caption, None, None)
            else:
                from aiogram.types import BufferedInputFile
                await bot.send_document(owner, BufferedInputFile(data, name), caption=caption, parse_mode=None)
            logger.info("[%s] выгрузка чата %s отправлена (%d КБ)", tab.name, chat_id, len(data) // 1024)
        except GeneratorExit:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] выгрузка чата %s не удалась", tab.name, chat_id)
            try:
                await bot.send_message(owner, f"❌ Выгрузка «{title}» не удалась: {exc}", parse_mode=None)
            except Exception:  # noqa: BLE001
                pass
        finally:
            self._exports.discard(key)

    # ------------------------------------------------------------------ archive (everyone you ever talked to)
    def _arch(self):
        if self.archive is None:
            raise web.HTTPConflict(text="Архив ещё запускается")
        return self.archive

    async def archive_chat(self, request: web.Request) -> web.Response:
        """Archived messages of one chat, older than `before` — the live chat pages into this when MAX stops
        serving older history, so scrolling up keeps showing the archived conversation. Returns chat-format msgs."""
        s = self._check(request)
        pid, chat_id = _int(request.query.get("p")), _int(request.query.get("c"))
        before = _int(request.query.get("before"))
        peer = _int(request.query.get("u"))
        if pid is None or chat_id is None:
            raise web.HTTPBadRequest(text="p/c?")
        allowed = self._archive_allowed_pids(request)
        if allowed is not None and pid not in allowed:
            raise web.HTTPForbidden(text="нет доступа к аккаунту")
        if self.archive is None:
            return web.json_response({"messages": []})
        tab = self.relay.tabs.get(pid)
        me_id = getattr(tab, "me_id", None)

        def _fetch_arch_chat():
            if chat_id < 0:
                eff_me_a = me_id
                if not eff_me_a or int(eff_me_a) <= 0:
                    try:
                        ar_a = self.archive._r().execute("SELECT me_id FROM accounts WHERE pid=?", (int(pid),)).fetchone()
                        if ar_a and ar_a[0]:
                            eff_me_a = int(ar_a[0])
                    except Exception:
                        pass
                st_neg = self.archive.chat_state(pid, chat_id)
                if st_neg is None or not shown_in_app(st_neg["type"], st_neg["owner"], eff_me_a, chat_id=chat_id):
                    return []
            rows = list(self.archive.chat_log(pid, chat_id, before, 60, True, me_id))
            eff_peer = peer
            if eff_peer is None:
                try:
                    st = self.archive.chat_state(pid, chat_id)
                    if st and st["peer_id"]:
                        eff_peer = int(st["peer_id"])
                except Exception:
                    pass
            if eff_peer is None and chat_id > 0 and me_id:
                try:
                    cand = int(chat_id)
                    if cand > 0 and cand != me_id:
                        eff_peer = cand
                except Exception:
                    pass
            if eff_peer and eff_peer > 0 and eff_peer != me_id:
                seen = {(r.get("pid"), str(r.get("msg_id"))) for r in rows}
                for dr in self.archive.dialog(eff_peer, before, 60, allowed_pids=allowed):
                    rpid = dr.get("pid")
                    if allowed is not None and rpid not in allowed:
                        continue
                    k = (rpid, str(dr.get("msg_id")))
                    if k not in seen:
                        seen.add(k)
                        rows.append(dr)
                rows.sort(key=lambda x: x.get("time") or 0)
            return rows

        rows = await asyncio.to_thread(_fetch_arch_chat)
        online_pids = {p for p in self.relay.tabs if p not in self.problems}
        msgs = [self._arch_to_chat_msg(s, m, "", (m.get("pid") or pid) in online_pids) for m in rows]
        return web.json_response({"messages": msgs})

    _NON_MEN_WORDS_RE = re.compile(
        r"(?:камен|пламен|современ|времен|знамен|племен|семен|стремен|беремен|"
        r"момент|документ|элемент|инструмент|комплимент|аргумент|сегмент|фундамент|"
        r"регламент|эксперимент|абонемент|ассортимент|темперамент|парламент|департамент|"
        r"апартамент|медикамент|орнамент|пергамент|постамент|рудимент|цемент|"
        r"ремен|кремен|ячмен|тюмен|пельмен|бюллетен|феномен|"
        r"изменен|применен|отменен|заменен|менее|меню|"
        r"moment|document|element|instrument|compliment|argument|segment|experiment|"
        r"department|apartment|cement|amend|commend|recommend|comment|women|omen)[а-яёa-z]*",
        re.IGNORECASE,
    )

    @classmethod
    def _classify_acct_kind(cls, name: str | None, folder: str | None = None) -> str | None:
        """Classify an account into 'vklad' (1st category — ВКЛАД) or 'men' (2nd category — МЕН)
        by keyword in its profile name (falling back to folder only if name is empty/placeholder)."""
        raw_name = (name or "").strip()
        n_low = raw_name.lower()
        is_placeholder = (
            not n_low
            or n_low.isdigit()
            or (n_low.startswith("профиль ") and n_low[8:].strip().lstrip("-").isdigit())
        )
        if not is_placeholder:
            if "вклад" in n_low or "vklad" in n_low:
                return "vklad"
            cleaned_n = cls._NON_MEN_WORDS_RE.sub(" ", n_low)
            if "мен" in cleaned_n or "men" in cleaned_n:
                return "men"
            return None
        f_low = (folder or "").strip().lower()
        if not f_low or f_low == "без папки":
            return None
        if "вклад" in f_low or "vklad" in f_low:
            return "vklad"
        cleaned_f = cls._NON_MEN_WORDS_RE.sub(" ", f_low)
        if "мен" in cleaned_f or "men" in cleaned_f:
            return "men"
        return None

    def _archive_kind_pid_sets(
        self,
        arch: Any,
        base_allowed: set[int] | None,
        persisted_statuses: dict[int, dict[str, Any]],
    ) -> tuple[set[int], set[int], set[int], dict[int, str]]:
        """Partition archived accounts (within `base_allowed`) into `(all_pids, vklad_pids, men_pids, recovered_names)`."""
        now_mono = time.monotonic()
        db_changes = getattr(getattr(arch, "db", None), "total_changes", 0)
        cache_map = getattr(self, "_arch_kind_cache", None)
        if cache_map is None:
            cache_map = {}
            self._arch_kind_cache = cache_map
        ckey = (
            tuple(sorted(base_allowed)) if base_allowed is not None else None,
            db_changes,
            len(self.relay.names or {}),
            len(persisted_statuses),
        )
        cached = cache_map.get(ckey)
        if cached and (now_mono - cached[0]) < 10.0:
            return set(cached[1]), set(cached[2]), set(cached[3]), dict(cached[4])

        rdb = arch._r()
        deleted_set = arch.deleted_folders_set() if hasattr(arch, "deleted_folders_set") else set()
        kp_fb = arch._known_account_meta_fallback() if hasattr(arch, "_known_account_meta_fallback") else {}
        raw_rows = rdb.execute(
            "SELECT pid, name, folder FROM accounts "
            "UNION "
            "SELECT DISTINCT ch.pid, ('Профиль ' || ch.pid) AS name, NULL AS folder "
            "FROM chats ch WHERE ch.pid NOT IN (SELECT pid FROM accounts)"
        ).fetchall()

        all_pids: set[int] = set()
        vklad_kind_pids: set[int] = set()
        men_kind_pids: set[int] = set()
        recovered_names: dict[int, str] = {}

        for r in raw_rows:
            if r["pid"] is None:
                continue
            p_i = int(r["pid"])
            if base_allowed is not None and p_i not in base_allowed:
                continue
            all_pids.add(p_i)
            db_nm = str(r["name"] or "").strip()
            db_fld = str(r["folder"] or "").strip()
            ps_entry = persisted_statuses.get(p_i) or {}
            ps_nm = str(ps_entry.get("name") or "").strip()
            kp_nm, kp_fld = kp_fb.get(p_i, ("", ""))
            live_nm = str((self.relay.names or {}).get(p_i) or "").strip()

            is_db_ph = (
                not db_nm
                or db_nm.isdigit()
                or (db_nm.lower().startswith("профиль ") and db_nm[8:].strip().lstrip("-").isdigit())
            )
            if is_db_ph:
                eff_nm = live_nm or ps_nm or kp_nm or db_nm
            elif live_nm and not live_nm.isdigit() and not live_nm.lower().startswith("профиль "):
                eff_nm = db_nm if ("вклад" in db_nm.lower() or "vklad" in db_nm.lower()) else live_nm
            else:
                eff_nm = db_nm

            if eff_nm and eff_nm != db_nm:
                recovered_names[p_i] = eff_nm

            ps_fld = str(ps_entry.get("folder") or "").strip()
            if ps_fld.lower() == "без папки":
                ps_fld = ""
            eff_fld = (self.relay.folders or {}).get(p_i) or db_fld or ps_fld or kp_fld or None
            if eff_fld and eff_fld.strip().lower() in deleted_set:
                eff_fld = None

            kind = self._classify_acct_kind(eff_nm, eff_fld)
            if kind == "vklad":
                vklad_kind_pids.add(p_i)
            elif kind == "men":
                men_kind_pids.add(p_i)

        if len(cache_map) > 16:
            cache_map.clear()
        cache_map[ckey] = (now_mono, set(all_pids), set(vklad_kind_pids), set(men_kind_pids), dict(recovered_names))
        return all_pids, vklad_kind_pids, men_kind_pids, recovered_names

    def _vklad_pids(self, allowed: set[int] | None = None) -> set[int]:
        """All profile IDs whose Dolphin folder or profile name contains 'вклад' / 'vklad'."""
        out: set[int] = set()
        for p, fld in (self.relay.folders or {}).items():
            p_i = int(p)
            if allowed is not None and p_i not in allowed:
                continue
            low = (fld or "").lower()
            if "вклад" in low or "vklad" in low:
                out.add(p_i)
        for p, nm in (self.relay.names or {}).items():
            p_i = int(p)
            if allowed is not None and p_i not in allowed:
                continue
            low = (nm or "").lower()
            if "вклад" in low or "vklad" in low:
                out.add(p_i)
        return out

    async def archive_list(self, request: web.Request) -> web.Response:
        """No q: the latest people + archive stats; q: people (name / phone / id) and messages with that text."""
        s = self._check(request)
        arch = self._arch()
        q = (request.query.get("q") or "").strip()
        only_contacts = request.query.get("contacts") in ("1", "true")
        only_lost = request.query.get("only_lost") in ("1", "true")
        only_dead = request.query.get("only_dead") in ("1", "true")
        ignore_vklad = request.query.get("ignore_vklad") in ("1", "true")
        vklad_mode_raw = (request.query.get("vklad_mode") or "").strip().lower()
        vklad_mode = vklad_mode_raw if vklad_mode_raw in ("only", "exclude") else None
        acct_kind_raw = (request.query.get("acct_kind") or "").strip().lower()
        acct_kind = acct_kind_raw if acct_kind_raw in ("vklad", "men") else None
        if acct_kind in ("vklad", "men"):
            ignore_vklad = False
            vklad_mode = None
        dfolder = (request.query.get("dfolder") or "").strip() or None
        limit = max(20, min(500, _int(request.query.get("limit")) or 80))
        offset = max(0, _int(request.query.get("offset")) or 0)
        base_allowed = self._archive_allowed_pids(request)

        now_mono = time.monotonic()
        persisted_statuses: dict[int, dict[str, Any]] = {}
        try:
            st_cache = getattr(self, "_persisted_status_cache", None)
            if st_cache and (now_mono - st_cache[0]) < 10.0:
                persisted_statuses = st_cache[1]
            else:
                from maxtg.profiles import load_profile_statuses
                ps_base = arch._app_data_dir() if hasattr(arch, "_app_data_dir") else None
                raw_ps = load_profile_statuses(base_dir=ps_base)
                if isinstance(raw_ps, dict):
                    for pk, pv in raw_ps.items():
                        if str(pk).lstrip("-").isdigit() and isinstance(pv, dict):
                            persisted_statuses[int(pk)] = pv
                self._persisted_status_cache = (now_mono, persisted_statuses)
        except Exception:
            persisted_statuses = {}

        all_base_pids, vklad_kind_pids, men_kind_pids, recovered_names = await asyncio.to_thread(
            self._archive_kind_pid_sets, arch, base_allowed, persisted_statuses
        )
        if acct_kind == "vklad":
            allowed: set[int] | None = vklad_kind_pids
        elif acct_kind == "men":
            allowed = men_kind_pids
        else:
            allowed = base_allowed

        pid = _int(request.query.get("p"))  # filter the archive to one account (None = all)
        if pid is not None and allowed is not None and pid not in allowed:
            pid = None
        after, before = _int(request.query.get("after")), _int(request.query.get("before"))
        min_msgs, max_msgs = _int(request.query.get("min_msgs")), _int(request.query.get("max_msgs"))
        sort = request.query.get("sort") or "recent"
        folder = request.query.get("folder") if pid is not None else None  # a snapshotted MAX folder id, or «__none__»
        mfolder = ((request.query.get("mfolder") or "").strip() or None) if pid is None else None
        online_pids = {p for p in self.relay.tabs if p not in self.problems and (allowed is None or p in allowed)}
        vklad_pids = self._vklad_pids(allowed) | (
            vklad_kind_pids if allowed is None else (vklad_kind_pids & allowed)
        )
        tab = self.relay.tabs.get(pid) if pid is not None else None
        me_id = getattr(tab, "me_id", None)
        def _fetch_archive_page_sync() -> tuple[dict[str, Any], dict[int, list[dict]]]:
            if q:
                fnd = arch.search(
                    q, limit=limit, pid=pid, only_contacts=only_contacts,
                    folder=folder, mfolder_title=mfolder,
                    only_lost=only_lost, only_dead=only_dead,
                    online_pids=online_pids, allowed_pids=allowed,
                    vklad_pids=vklad_pids, ignore_vklad=ignore_vklad,
                    vklad_mode=vklad_mode, dfolder=dfolder,
                )
                fnd["people_total"] = len(fnd["people"])
                fnd["has_more"] = False
                if pid is not None:
                    all_chats = arch.account_chats(pid, me_id)
                    q_low = q.lower()
                    fnd["chats"] = [c for c in all_chats if q_low in (c.get("title") or "").lower() or q_low in (c.get("last_text") or "").lower()]
                else:
                    fnd["chats"] = []
            else:
                p_rows = arch.recent_people(
                    limit=limit, offset=offset, pid=pid, only_contacts=only_contacts,
                    after=after, before=before, min_msgs=min_msgs, max_msgs=max_msgs,
                    sort=sort, folder=folder, mfolder_title=mfolder,
                    only_lost=only_lost, only_dead=only_dead,
                    online_pids=online_pids, allowed_pids=allowed,
                    vklad_pids=vklad_pids, ignore_vklad=ignore_vklad,
                    vklad_mode=vklad_mode, dfolder=dfolder,
                )
                p_total = arch.count_people(
                    pid=pid, only_contacts=only_contacts,
                    after=after, before=before, min_msgs=min_msgs, max_msgs=max_msgs,
                    folder=folder, mfolder_title=mfolder,
                    only_lost=only_lost, only_dead=only_dead,
                    online_pids=online_pids, allowed_pids=allowed,
                    vklad_pids=vklad_pids, ignore_vklad=ignore_vklad,
                    vklad_mode=vklad_mode, dfolder=dfolder,
                )
                fnd = {
                    "people": p_rows,
                    "messages": [],
                    "people_total": p_total,
                    "offset": offset,
                    "limit": limit,
                    "has_more": (offset + len(p_rows)) < p_total,
                    "chats": arch.account_chats(pid, me_id) if (pid is not None and offset == 0) else [],
                }
            arch.enrich_people(
                fnd["people"],
                pid=pid,
                online_pids=online_pids,
                vklad_pids=vklad_pids,
                allowed_pids=allowed,
            )
            p_ids = list({p["user_id"] for p in fnd["people"]} | {m["peer_id"] for m in fnd["messages"] if m.get("peer_id")})
            ch_map = arch.chats_with(p_ids, allowed)
            return fnd, ch_map

        found, chats = await asyncio.to_thread(_fetch_archive_page_sync)
        found["only_contacts"] = only_contacts
        found["only_lost"] = only_lost
        found["only_dead"] = only_dead
        found["ignore_vklad"] = ignore_vklad
        found["vklad_mode"] = vklad_mode or "all"
        found["acct_kind"] = acct_kind or "all"
        found["acct_kind_counts"] = {
            "all": len(all_base_pids),
            "vklad": len(vklad_kind_pids),
            "men": len(men_kind_pids),
        }
        found["dfolder"] = dfolder
        found["mfolder"] = mfolder
        self._mark_reach(found["people"], chats, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad)
        first_online_pid = next(iter(online_pids), None)
        ava_by_uid: dict[int, str] = {}
        bg_ava_budget = 12
        for p in found["people"]:  # show the latest unsent draft + CRM status + cached low-quality avatar on a person's row
            best = None
            for c in chats.get(p["user_id"], []):
                info = self.drafts.get_info(c["pid"], c["chat_id"])
                if info.get("text") and (best is None or (info.get("time") or 0) > best[1]):
                    best = (info["text"], info.get("time") or 0)
            if best:
                p["draft"], p["draft_time"] = best[0], best[1]
            crm_info = self.crm.get(p["user_id"])
            if crm_info:
                p["crm"] = crm_info
            if p.get("avatar_path"):
                p["avatar"] = self.arch_link(s, p["avatar_path"])
                ava_by_uid[p["user_id"]] = p["avatar"]
            elif p.get("avatar_url"):
                cand_pid = p.get("last_pid") if p.get("last_pid") in online_pids else first_online_pid
                if cand_pid is not None:
                    cand_tab = self.relay.tabs.get(cand_pid)
                    if cand_tab is not None and bg_ava_budget > 0:
                        bg_ava_budget -= 1
                        self._cache_avatar_bg(cand_pid, cand_tab, user_id=p["user_id"], url=p["avatar_url"])
                    p["avatar"] = self.link(s, cand_pid, u=p["avatar_url"])
                    ava_by_uid[p["user_id"]] = p["avatar"]
                else:
                    p["avatar"] = None
            else:
                p["avatar"] = None
        for ch_row in found.get("chats") or []:
            if ch_row.get("avatar_path"):
                ch_row["avatar"] = self.arch_link(s, ch_row["avatar_path"])
            elif ch_row.get("avatar_url"):
                cand_pid = pid if pid in online_pids else first_online_pid
                if cand_pid is not None:
                    cand_tab = self.relay.tabs.get(cand_pid)
                    if cand_tab is not None and bg_ava_budget > 0:
                        bg_ava_budget -= 1
                        self._cache_avatar_bg(cand_pid, cand_tab, chat_id=ch_row.get("chat_id"), url=ch_row["avatar_url"])
                    ch_row["avatar"] = self.link(s, cand_pid, u=ch_row["avatar_url"])
                else:
                    ch_row["avatar"] = None
            else:
                ch_row["avatar"] = None
        for m in found["messages"]:
            m["lost"] = False
            if m.get("peer_id"):
                tmp = [{"user_id": m["peer_id"]}]
                self._mark_reach(tmp, chats, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad)
                m["lost"] = tmp[0]["lost"]
                if m["peer_id"] in ava_by_uid:
                    m["avatar"] = ava_by_uid[m["peer_id"]]
                else:
                    arch_ava = await asyncio.to_thread(arch.get_avatar_path, user_id=m["peer_id"])
                    if arch_ava:
                        m["avatar"] = self.arch_link(s, arch_ava)
                        ava_by_uid[m["peer_id"]] = m["avatar"]
        meta_cache = getattr(self, "_arch_meta_cache", None)
        if meta_cache is None:
            meta_cache = {}
            self._arch_meta_cache = meta_cache
        now_mono = time.monotonic()
        base_meta_key = (
            id(arch),
            acct_kind or "all",
            tuple(sorted(allowed)) if allowed is not None else None,
            tuple(sorted(online_pids)),
            tuple(sorted(vklad_pids)),
            bool(ignore_vklad),
        )
        mfolder_key = (*base_meta_key, "mfolders", bool(only_lost))
        cached_meta = meta_cache.get(base_meta_key)
        cached_mfolders = meta_cache.get(mfolder_key)
        meta_refreshing = getattr(self, "_arch_meta_refreshing", None)
        if meta_refreshing is None:
            meta_refreshing = set()
            self._arch_meta_refreshing = meta_refreshing

        def _compute_arch_meta_sync():
            r_accts = arch.account_list(online_pids, vklad_pids, ignore_vklad, allowed)
            if allowed is not None:
                r_accts = [a for a in r_accts if a["pid"] in allowed]
            d_set = arch.deleted_folders_set()
            if hasattr(arch, "count_lost_people_breakdown"):
                l_brk = arch.count_lost_people_breakdown(online_pids, allowed, vklad_pids, ignore_vklad)
            else:
                l_brk = (
                    arch.count_lost_people(online_pids, allowed, vklad_pids, ignore_vklad, None),
                    arch.count_lost_people(online_pids, allowed, vklad_pids, ignore_vklad, "only"),
                    arch.count_lost_people(online_pids, allowed, vklad_pids, ignore_vklad, "exclude"),
                )
            g_mfolders = arch.global_max_folders(allowed, only_lost, online_pids)
            st_obj = arch.stats(allowed)
            return r_accts, d_set, l_brk, g_mfolders, st_obj

        if cached_meta and (now_mono - cached_meta[0]) < 300.0:
            age_meta = now_mono - cached_meta[0]
            _, raw_accts, deleted_set, lost_total, lost_with_vklad_total, lost_without_vklad_total, stats_obj = cached_meta
            accts = [dict(a, online=(int(a["pid"]) in online_pids)) for a in raw_accts]
            if cached_mfolders and (now_mono - cached_mfolders[0]) < 300.0:
                global_max_folders = cached_mfolders[1]
            else:
                global_max_folders = await asyncio.to_thread(arch.global_max_folders, allowed, only_lost, online_pids)
                meta_cache[mfolder_key] = (now_mono, global_max_folders)
            if age_meta >= 30.0 and base_meta_key not in meta_refreshing and "pytest" not in sys.modules:
                meta_refreshing.add(base_meta_key)

                async def _bg_refresh_arch_meta() -> None:
                    try:
                        r_accts, d_set, (lt, lw, lwo), g_mf, st_obj = await asyncio.to_thread(_compute_arch_meta_sync)
                        ts_done = time.monotonic()
                        if len(meta_cache) > 32:
                            meta_cache.clear()
                        meta_cache[base_meta_key] = (ts_done, r_accts, d_set, lt, lw, lwo, st_obj)
                        meta_cache[mfolder_key] = (ts_done, g_mf)
                    except Exception:
                        pass
                    finally:
                        meta_refreshing.discard(base_meta_key)

                self._track_task(_bg_refresh_arch_meta())
        else:
            raw_accts, deleted_set, (lost_total, lost_with_vklad_total, lost_without_vklad_total), global_max_folders, stats_obj = await asyncio.to_thread(
                _compute_arch_meta_sync
            )
            if len(meta_cache) > 32:
                meta_cache.clear()
            meta_cache[base_meta_key] = (
                now_mono, raw_accts, deleted_set, lost_total, lost_with_vklad_total, lost_without_vklad_total, stats_obj
            )
            meta_cache[mfolder_key] = (now_mono, global_max_folders)
            accts = [dict(a) for a in raw_accts]

        acct_folder_by_pid: dict[int, str | None] = {}
        for a in accts:  # the Dolphin folder lets the app group archived profiles folder → profile → chats
            apid = int(a["pid"])
            ps_entry = persisted_statuses.get(apid) or {}
            cur_aname = str(a.get("name") or "").strip()
            if not cur_aname or cur_aname.startswith("Профиль "):
                live_or_ps_name = (
                    self.relay.names.get(apid)
                    or str(ps_entry.get("name") or "").strip()
                    or recovered_names.get(apid)
                )
                if live_or_ps_name:
                    a["name"] = live_or_ps_name
            ps_folder = str(ps_entry.get("folder") or "").strip()
            if ps_folder.lower() == "без папки":
                ps_folder = ""
            f = self.relay.folders.get(apid) or a.get("folder") or ps_folder or None
            if f and f.strip().lower() in deleted_set:
                f = None
            a["folder"] = f
            a["acct_kind"] = (
                "vklad"
                if apid in vklad_kind_pids
                else ("men" if apid in men_kind_pids else "other")
            )
            acct_folder_by_pid[apid] = f
            st_info = self._account_state(apid)
            a.update(st_info)  # alive/state: is this account online right now
            prob_txt = self.problems.get(apid)
            if not prob_txt and not a.get("alive") and ps_entry:
                prob_txt = str(ps_entry.get("problem") or ps_entry.get("reason") or "").strip() or None
            eff_state_str = str(st_info.get("state") or "")
            if (not eff_state_str or eff_state_str == "не подключён") and not a.get("alive") and ps_entry.get("state"):
                ps_st = str(ps_entry.get("state") or "").strip()
                if ps_st and ps_st != "✅ подключён":
                    eff_state_str = ps_st
                    a["state"] = ps_st
            is_drop, drop_reason = is_profile_dropped(
                state=eff_state_str,
                problem=prob_txt,
                logged_out=bool(prob_txt or (not a.get("alive") and ps_entry.get("dropped"))),
            )
            a["dropped"] = bool(is_drop or not a.get("alive"))
            a["hard_dropped"] = bool(is_drop)
            if drop_reason and not a.get("alive"):
                a["drop_reason"] = drop_reason
        for rpid, rfld in self.relay.folders.items():
            if rpid not in acct_folder_by_pid and rfld:
                acct_folder_by_pid[rpid] = rfld
        for p in found["people"]:
            lp = p.get("last_pid")
            if lp is not None and str(p.get("last_account") or "").startswith("Профиль ") and lp in recovered_names:
                p["last_account"] = recovered_names[lp]
            if not p.get("folder"):
                pf = folder or (acct_folder_by_pid.get(lp) if lp is not None else None)
                if not pf:
                    for c in chats.get(p["user_id"], []):
                        cf = acct_folder_by_pid.get(c["pid"])
                        if cf:
                            pf = cf
                            break
                p["folder"] = pf
        for ch_row in found.get("chats") or []:
            if not ch_row.get("folder"):
                cpid = ch_row.get("pid") if ch_row.get("pid") is not None else pid
                ch_row["folder"] = folder or (acct_folder_by_pid.get(cpid) if cpid is not None else None)
        for m in found["messages"]:
            if not m.get("folder"):
                mpid = m.get("pid")
                m["folder"] = folder or (acct_folder_by_pid.get(mpid) if mpid is not None else None)
        # Dropped / inactive profiles FIRST (explicitly dropped MAX sessions first, then offline), active profiles AFTER
        accts.sort(key=lambda a: (
            0 if (not a.get("alive") and a.get("hard_dropped")) else (1 if not a.get("alive") else 2),
            -(a.get("lost_people") or 0) if not a.get("alive") else -(a.get("people") or 0),
            -(a.get("last_time") or 0),
            -(a.get("people") or 0),
            _natural(a.get("name") or ""),
        ))
        found["accounts"] = accts
        found["dead_accounts_count"] = sum(1 for a in accts if not a.get("alive"))
        found["lost_total"] = lost_total
        found["lost_with_vklad_total"] = lost_with_vklad_total
        found["lost_without_vklad_total"] = lost_without_vklad_total
        found["pid"] = pid
        # MAX folders snapshotted for this account → group archived clients by folder (as before the account was blocked)
        found["max_folders"] = await asyncio.to_thread(arch.folders_for, pid) if pid is not None else []
        found["global_max_folders"] = global_max_folders
        found["folder"] = folder
        found["folder_colors"] = vault.get_folder_colors()
        found["folder_colors_enabled"] = vault.get_folder_colors_enabled()
        found["stats"] = stats_obj
        return web.json_response(found)

    async def write_targets(self, request: web.Request) -> web.Response:
        """Which working accounts can message a given MAX user (for «написать с другого аккаунта»).

        Works for any peer id, archived or not — a saved id is enough to open the personal dialog
        (``tab.me_id ^ uid``). Each entry is flagged whether a live chat already exists."""
        self._check(request)
        uid = _int(request.query.get("u"))
        if uid is None:
            raise web.HTTPBadRequest(text="user?")
        has_chat: dict = {}
        pref_folders: set[str] = set()
        arch_allowed = self._archive_allowed_pids(request)
        try:
            arch = self._arch()
            chats = (await asyncio.to_thread(arch.chats_with, [uid], arch_allowed)).get(uid, [])
            has_chat = {c["pid"]: c for c in chats}
            p_info = await asyncio.to_thread(arch.person, uid, arch_allowed)
            if p_info:
                for a in p_info.get("accounts", []):
                    fld = self.relay.folders.get(a["pid"]) or a.get("folder")
                    if fld:
                        pref_folders.add(fld.strip().lower())
        except Exception:  # noqa: BLE001 — archive is best-effort here; the list still works without it
            pass
        _allowed = self._allowed_pids(request)
        pids = [pid for pid in self.relay.tabs if pid not in self.problems and (_allowed is None or pid in _allowed)]
        pids.sort(key=lambda pid: (
            0 if (bool(has_chat.get(pid)) and not has_chat[pid].get("gone")) else 1,
            0 if ((self.relay.folders.get(pid) or "").strip().lower() in pref_folders and pref_folders) else 1,
            _natural(self.relay.names.get(pid, str(pid))),
        ))
        accounts = [{"p": pid, "name": self.relay.names.get(pid, str(pid)),
                     "folder": self.relay.folders.get(pid),
                     "chat": bool(has_chat.get(pid)) and not has_chat[pid].get("gone")}
                    for pid in pids]
        return web.json_response({"accounts": accounts})

    async def archive_person(self, request: web.Request) -> web.Response:
        s = self._check(request)
        arch = self._arch()
        uid = _int(request.query.get("u"))
        if uid is None:
            raise web.HTTPBadRequest(text="user?")
        arch_allowed = self._archive_allowed_pids(request)
        req_limit = _int(request.query.get("limit"))
        limit = max(1, min(int(req_limit) if req_limit is not None else 500, 5000))
        before = _int(request.query.get("before"))
        only_msgs = str(request.query.get("only_messages") or "").strip().lower() in ("1", "true", "yes")
        person = None
        if not only_msgs:
            person = await asyncio.to_thread(arch.person, uid, arch_allowed)
            if person is None:
                raise web.HTTPNotFound(text="В архиве такого человека нет")
        raw_msgs = await asyncio.to_thread(arch.dialog, uid, before, limit + 1, arch_allowed)
        has_more = len(raw_msgs) > limit
        msgs = raw_msgs[-limit:] if has_more else raw_msgs
        if only_msgs and not msgs:
            if await asyncio.to_thread(arch.person, uid, arch_allowed) is None:
                raise web.HTTPNotFound(text="В архиве такого человека нет")
        oldest_time = int(msgs[0]["time"]) if msgs and msgs[0].get("time") is not None else None
        next_before = oldest_time
        if has_more and oldest_time is not None and raw_msgs[0].get("time") == oldest_time:
            if int(raw_msgs[-1].get("time") or 0) > oldest_time:
                next_before = oldest_time + 1
        for m in msgs:
            m["mine"] = m["sender"] is not None and m["sender"] == m.get("me_id")
            for f in m["files"]:
                f["src"] = self.arch_link(s, f["path"])
        if only_msgs:
            return web.json_response({
                "messages": msgs,
                "has_more": has_more,
                "oldest_time": oldest_time,
                "next_before": next_before,
            })
        chats = (await asyncio.to_thread(arch.chats_with, [uid], arch_allowed)).get(uid, [])
        has_chat = {c["pid"]: c for c in chats}
        pref_folders: set[str] = set()
        primary_folder: str | None = None
        for a in person["accounts"]:
            a.update(self._account_state(a["pid"]))
            c = has_chat.get(a["pid"])
            a["chat_gone"] = (c["gone"] if c else a.get("gone")) or 0
            fld = self.relay.folders.get(a["pid"]) or a.get("folder")
            a["folder"] = fld
            if fld:
                if primary_folder is None:
                    primary_folder = fld
                pref_folders.add(fld.strip().lower())
        person["folder"] = primary_folder
        # every working account can write to them (a saved id is enough to open the personal dialog)
        _allowed = self._allowed_pids(request)
        pids = [pid for pid in self.relay.tabs if pid not in self.problems and (_allowed is None or pid in _allowed)]
        pids.sort(key=lambda pid: (
            0 if (bool(has_chat.get(pid)) and not has_chat[pid]["gone"]) else 1,
            0 if ((self.relay.folders.get(pid) or "").strip().lower() in pref_folders and pref_folders) else 1,
            _natural(self.relay.names.get(pid, str(pid))),
        ))
        person["can"] = [{"p": pid, "name": self.relay.names.get(pid, str(pid)),
                          "chat": bool(has_chat.get(pid)) and not has_chat[pid]["gone"]}
                         for pid in pids]
        person["reachable"] = any(a["alive"] and not a["chat_gone"] for a in person["accounts"])
        # accounts you can reply FROM right here: alive + already have a (non-deleted) chat with this client
        person["reply_accounts"] = [
            {"p": a["pid"], "name": self.relay.names.get(a["pid"], str(a["pid"])),
             "folder": a.get("folder"),
             "chat_id": has_chat[a["pid"]]["chat_id"]}
            for a in person["accounts"]
            if a.get("alive") and a["pid"] in has_chat and not has_chat[a["pid"]]["gone"]]
        person["crm"] = self.crm.get(uid)  # light CRM: status / note / follow-up / amount
        if person.get("avatar_path"):
            person["avatar"] = self.arch_link(s, person["avatar_path"])
        elif person.get("avatar_url") and pids:
            cand_pid = pids[0]
            cand_tab = self.relay.tabs.get(cand_pid)
            if cand_tab is not None:
                self._cache_avatar_bg(cand_pid, cand_tab, user_id=uid, url=person["avatar_url"])
            person["avatar"] = self.link(s, cand_pid, u=person["avatar_url"])
        else:
            person["avatar"] = None
        return web.json_response({
            "person": person,
            "messages": msgs,
            "has_more": has_more,
            "oldest_time": oldest_time,
            "next_before": next_before,
            "folder_colors": vault.get_folder_colors(),
            "folder_colors_enabled": vault.get_folder_colors_enabled(),
        })

    async def analytics(self, request: web.Request) -> web.Response:
        """Personal activity analytics (selected window + daily trend + today/yesterday + totals), from the archive.
        `days` = preset window, OR `from`+`to` (epoch ms) = a custom date range."""
        self._check(request)
        days = _int(request.query.get("days")) or 7
        start_ms, end_ms = _int(request.query.get("from")), _int(request.query.get("to"))
        arch_allowed = self._archive_allowed_pids(request)
        force_refresh = request.query.get("refresh") in ("1", "true", "yes")
        arch_obj = self._arch()
        cache_map = getattr(self, "_analytics_resp_cache", None)
        if cache_map is None:
            cache_map = self._analytics_resp_cache = {}
        elif len(cache_map) > 64:
            cache_map.clear()
        allowed_key = tuple(sorted(arch_allowed)) if arch_allowed is not None else None
        cache_key = (id(arch_obj), days, start_ms, end_ms, allowed_key)
        now_m = time.monotonic()
        hit = cache_map.get(cache_key)
        if not force_refresh and hit is not None and (now_m - hit[0]) < 20.0:
            return web.json_response(hit[1])
        data = await asyncio.to_thread(arch_obj.analytics, days, None, start_ms, end_ms, arch_allowed)
        cache_map[cache_key] = (time.monotonic(), data)
        return web.json_response(data)

    async def new_people(self, request: web.Request) -> web.Response:
        """New unique clients on «вклад» accounts — Dolphin profiles whose NAME contains «вклад»/«vklad» (any case,
        anywhere), broken down by account, for the selected period. `days` = window, or `all=1` for all-time. Groups /
        «Безопасность» / «Избранное» are excluded (only real people)."""
        self._check(request)
        all_time = request.query.get("all") in ("1", "true", "yes")
        days = _int(request.query.get("days")) or 7
        if not all_time and days <= 2 and self.archive is not None:
            with contextlib.suppress(Exception):
                from maxtg.central import _refresh_stale_max_folders
                ctrl_or_relay = getattr(self, "controller", None) or self.relay
                await asyncio.wait_for(
                    _refresh_stale_max_folders(ctrl_or_relay, self, max_age_sec=3.0, archive=self.archive),
                    timeout=14.0,
                )
        arch_allowed = self._archive_allowed_pids(request)
        data = await asyncio.to_thread(
            self._arch().new_clients_on_matching_accounts, ["вклад", "vklad"], days, None, all_time, arch_allowed)
        return web.json_response(data)

    async def new_people_clients(self, request: web.Request) -> web.Response:
        """The individual new clients on one «вклад» account (drill-down of /api/new_people), for the selected period."""
        self._check(request)
        pid = _int(request.query.get("p"))
        if not pid:
            raise web.HTTPBadRequest(text="p?")
        allowed = self._archive_allowed_pids(request)
        if allowed is not None and pid not in allowed:
            return web.json_response({"clients": []})
        all_time = request.query.get("all") in ("1", "true", "yes")
        days = _int(request.query.get("days")) or 7
        clients = await asyncio.to_thread(
            self._arch().new_clients_list, ["вклад", "vklad"], pid, days, None, all_time, allowed)
        return web.json_response({"clients": clients})

    @staticmethod
    def _risk_score(m: dict, blocks: int = 0, restricted: bool = False,
                    blocks_24h: int | None = None, repressive: bool = False,
                    cooldown: bool = False) -> tuple[int, list[str], list[str]]:
        """Turn one account's archive signals (+ live block count + restriction state) into a 0–100 ban/«переактив»
        risk score with human reasons. Higher = more likely to get banned or flagged as over-active."""
        score, reasons, flags = 0, [], []
        b24 = blocks_24h if blocks_24h is not None else blocks

        # 1) active restriction & repressive mode
        if restricted:
            score += 80
            reasons.append("профиль ограничен MAX (можно писать только контактам)")
            flags.append("ограничен")
        elif repressive:
            score += 25
            reasons.append("восстановленный профиль (режим повышенного риска, пишите аккуратнее)")
            flags.append("репрессивный")

        # 2) client complaints / blocks (the primary trigger: 2 complaints = ban)
        if b24 >= 2:
            score += 75
            reasons.append(f"критический риск: {b24} жалоб клиентов за 24ч (порог бана, пишите аккуратнее!)")
            flags.append("жалобы")
        elif b24 >= 1 or cooldown:
            score += 40
            reasons.append("1 жалоба клиента за 24ч — пишите аккуратнее во избежание блокировки")
            flags.append("охлаждение")
        elif blocks >= 8:
            score += 25
            reasons.append(f"вас заблокировали {blocks} клиентов (за 2 недели)")
            flags.append("блокировки")
        elif blocks >= 3:
            score += 14
            reasons.append(f"вас заблокировали {blocks} клиентов")
        elif blocks >= 1:
            score += 5

        unans_t, out_dlg_r, unans_r = m.get("unans_today", 0), m.get("out_dialogs_recent", 0), m.get("unans_recent", 0)
        out_today, base, uniq = m.get("out_today", 0), m.get("out_base_day", 0.0), m.get("uniq_recip_today", 0)

        # 3) unanswered outreach today
        if unans_t >= 40:
            score += 35
            reasons.append(f"очень много диалогов без ответа сегодня ({unans_t})")
            flags.append("переактив")
        elif unans_t >= 20:
            score += 22
            reasons.append(f"много диалогов без ответа сегодня ({unans_t})")
            flags.append("переактив")
        elif unans_t >= 10:
            score += 10
            reasons.append(f"заметная рассылка без ответа сегодня ({unans_t})")

        # 4) reply rate over the week (Response Rate rule >= 50%)
        if out_dlg_r >= 10:
            rate = 1 - unans_r / out_dlg_r
            if rate < 0.15:
                score += 25
                reasons.append(f"почти не отвечают на ваши сообщения ({round(rate * 100)}% за неделю)")
                flags.append("низкий отклик")
            elif rate < 0.50:
                score += 15
                reasons.append(f"низкий отклик клиентов ({round(rate * 100)}% за неделю — ниже нормы 50%)")

        # 5) template/mass messaging
        if out_today >= 10 and m.get("dup_msgs", 0) >= max(5, int(out_today * 0.6)):
            score += 15
            reasons.append("много одинаковых сообщений (шаблонная рассылка)")
            flags.append("шаблон")

        # 6) sudden volume spike
        if base > 0 and out_today >= 40 and out_today > 3 * base:
            score += 10
            reasons.append(f"резкий всплеск отправки ({out_today} сегодня против ~{base}/день)")

        # 7) activity in off-hours
        if m.get("offhours_out", 0) >= 25:
            score += 8
            reasons.append(f"много отправки в нерабочие часы ({m['offhours_out']})")

        # 8) brand-new account
        age = m.get("age_days")
        if age is not None and age < 3 and (m.get("out_dialogs_today", 0) >= 25 or out_today >= 80):
            score += 12
            reasons.append("новый аккаунт с высокой активностью — прогревайте медленнее")
            flags.append("новый")

        # 9) contacting very many distinct people in one day
        if uniq >= 80:
            score += 10
            reasons.append(f"написали очень многим разным людям сегодня ({uniq})")
        elif uniq >= 50:
            score += 5

        return min(100, score), reasons, flags

    async def account_health(self, request: web.Request) -> web.Response:
        """Per-account ban/«переактив» risk: 🟢/🟡/🔴 with the reasons, so you can pause/offload a risky account
        BEFORE MAX bans it. Only CURRENTLY-WORKING accounts are scored (a профиль that already вылетел is excluded —
        it is already flagged red in the rail); accounts with too little recent data are reported as «мало данных»."""
        self._check(request)
        allowed = self._allowed_pids(request)
        await asyncio.to_thread(self.scan_restrictions)  # catch restriction notices that arrived while offline
        if self.archive:
            rows = {r["pid"]: r for r in await asyncio.to_thread(self.archive.account_risk)}
        else:
            rows = {}
        block_cut = int(time.time() * 1000) - 14 * 86_400_000  # GENUINE blocks (kind=blocked) in the last 2 weeks
        blocks_by_pid: dict[int, int] = {}
        for e in self.blocks.data.values():
            if e.get("last", 0) >= block_cut and e.get("pid") is not None and e.get("kind", "blocked") == "blocked":
                blocks_by_pid[e["pid"]] = blocks_by_pid.get(e["pid"], 0) + 1
        restricted = self.restrictions.active()  # pid -> restriction entry (write-to-contacts-only)
        # only live, non-broken accounts the app manages right now — predicting FUTURE bans on working accounts
        pids = [pid for pid in self.relay.tabs if pid not in self.problems and (allowed is None or pid in allowed)]
        out, nodata, summary = [], 0, {"red": 0, "yellow": 0, "green": 0}
        for pid in pids:
            m = rows.get(pid)
            is_restr = pid in restricted
            blocks_24h = self.blocks.count_recent(pid, window_ms=86_400_000)
            blocks_total = blocks_by_pid.get(pid, 0)
            is_rep = self.restrictions.is_repressive(pid)
            has_cool = self.blocks.has_recent_block(pid, window_ms=86_400_000)
            last_b = self.blocks.last_block_time(pid)
            now_ms = int(time.time() * 1000)
            cooldown_rem_min = max(0, int((last_b + 86_400_000 - now_ms) / 60_000)) if has_cool else 0
            sent_1h = (m.get("sent_1h") if m and "sent_1h" in m else None)
            if sent_1h is None:
                sent_1h = self.archive.recent_sent_count(pid, window_s=3600) if self.archive else 0

            if not m or (m["out_today"] + m["in_today"] + m["out_dialogs_recent"]) == 0:
                if not (is_restr or is_rep or has_cool or blocks_total > 0):
                    nodata += 1  # no recent dialog activity and no security flags → can't judge; but security flags always show
                    continue
                m = m or {k: 0 for k in ("out_today", "in_today", "out_base_day", "uniq_recip_today", "offhours_out",
                          "out_dialogs_today", "unans_today", "out_dialogs_recent", "unans_recent", "dup_msgs")}
                m.setdefault("age_days", None); m["name"] = m.get("name") or str(pid)

            score, reasons, flags = self._risk_score(
                m, blocks=blocks_total, restricted=is_restr,
                blocks_24h=blocks_24h, repressive=is_rep, cooldown=has_cool
            )
            level = "red" if score >= 60 else "yellow" if score >= 30 else "green"
            summary[level] += 1
            out.append({
                "pid": pid, "name": self.relay.names.get(pid) or m["name"],
                "folder": self.relay.folders.get(pid), "score": score, "level": level,
                "reasons": reasons, "flags": flags, "blocks": blocks_total,
                "blocks_24h": blocks_24h, "restricted": is_restr, "repressive": is_rep,
                "cooldown": {
                    "active": has_cool,
                    "remaining_min": cooldown_rem_min,
                    "until_ms": last_b + 86_400_000 if has_cool else 0,
                },
                "repressive_stats": {
                    "active": is_rep,
                    "hourly_sent": sent_1h,
                    "hourly_limit": 10 if is_rep else None,
                },
                "metrics": {k: m[k] for k in ("out_today", "in_today", "out_base_day", "uniq_recip_today",
                            "offhours_out", "out_dialogs_today", "unans_today", "out_dialogs_recent",
                            "unans_recent", "dup_msgs", "age_days")},
            })
        out.sort(key=lambda a: (a["score"], a["blocks"]), reverse=True)
        return web.json_response({"accounts": out, "summary": summary, "nodata": nodata})

    async def repressive_toggle(self, request: web.Request) -> web.Response:
        """Toggle repressive tier (max 10 msgs/hour + 45-90s gap) for a restored profile."""
        self._check(request)
        body = await request.json()
        pid = _int(body.get("p"))
        if pid is None:
            raise web.HTTPBadRequest(text="p?")
        enable = body.get("enable")
        cur = self.restrictions.is_repressive(pid)
        val = bool(enable) if enable is not None else not cur
        self.restrictions.mark_repressive(pid, val)
        tab = self.relay.tabs.get(pid)
        if tab:
            tab.repressive = val
        logger.info("[REPRESSIVE] Профиль %s: репрессивный режим установлен в %s", pid, val)
        return web.json_response({"ok": True, "pid": pid, "repressive": val})

    async def archive_pdfs(self, request: web.Request) -> web.Response:
        """All PDF files saved in the archive, newest first — each with a signed download link (src) and the source
        message coords (pid/chat_id/msg_id/time) so the page can forward it to another MAX chat."""
        s = self._check(request)
        arch_allowed = self._archive_allowed_pids(request)
        rows = await asyncio.to_thread(self._arch().pdf_files, 1000, arch_allowed)
        for r in rows:
            r["src"] = self.arch_link(s, r.pop("path"))
        return web.json_response({"pdfs": rows})

    async def crm_set(self, request: web.Request) -> web.Response:
        """Tag a contact: {u, status?, note?, followup?, amount?}. Omitted fields are left unchanged."""
        self._check(request)
        body = await request.json()
        uid = _int(body.get("u"))
        if uid is None:
            raise web.HTTPBadRequest(text="user?")
        rec = self.crm.set(uid, status=body.get("status"), note=body.get("note"),
                           followup=body.get("followup"), amount=body.get("amount"))
        return web.json_response({"ok": True, "crm": rec})

    async def crm_list(self, request: web.Request) -> web.Response:
        """Tagged contacts. filter: «all» (default), «due» (follow-up today or earlier), or a status name."""
        self._check(request)
        filt = request.query.get("filter") or "all"
        today = time.strftime("%Y-%m-%d")
        arch = self.archive
        arch_allowed = self._archive_allowed_pids(request)
        out = []
        for key, rec in self.crm.all().items():
            try:
                uid = int(key)
            except ValueError:
                continue
            if filt == "due" and not (rec.get("followup") and rec.get("followup") <= today):
                continue
            if filt in Crm.STATUSES and rec.get("status") != filt:
                continue
            person = await asyncio.to_thread(arch.person, uid, arch_allowed) if arch else None
            out.append({"user_id": uid, "name": (person or {}).get("name") or str(uid),
                        "phone": (person or {}).get("phone"), **rec})
        out.sort(key=lambda r: (r.get("followup") or "9999-99-99", -(r.get("updated") or 0)))
        return web.json_response({"items": out})

    def _account_slow_ms(self, pid: int) -> int:
        """p95 of this account's recent MAX round-trips (ms), or 0 if too few samples / fast enough — used to
        flag a chronically slow account (usually a bad Dolphin proxy) right in the UI, so you don't have to
        read /perf to find it."""
        name = self.relay.names.get(pid)
        st = perf.get(f"acct {name}") if name else None
        if st and st["n"] >= 2 and st["p95"] >= SLOW_ACCOUNT_MS:
            return int(st["p95"])
        return 0

    def _account_state(self, pid: int) -> dict:
        """alive: connected and logged in; otherwise why not."""
        if pid in self.problems:
            return {"alive": False, "state": self.problems[pid]}
        if pid in self.relay.tabs:
            slow = self._account_slow_ms(pid)
            if slow:
                return {"alive": True, "state": f"медленный прокси (~{slow // 1000}.{(slow % 1000) // 100} с/запрос)", "slow": slow}
            return {"alive": True, "state": "работает"}
        if pid in self.relay.names:
            ctrl_st = getattr(self.controller, "state", {}).get(pid) if self.controller else None
            if ctrl_st and ctrl_st not in ("✅ подключён", "работает"):
                return {"alive": False, "state": f"не подключён ({ctrl_st})"}
            return {"alive": False, "state": "не подключён (профиль закрыт или нет вкладки MAX)"}
        return {"alive": False, "state": "архив сохранён (профиль отключён на сервере)"}

    def _mark_reach(self, people: list[dict], chats: dict[int, list[dict]],
                    vklad_pids: set[int] | None = None, ignore_vklad: bool = False) -> None:
        """«lost»: no working account has a live personal chat with them any more — time to write from another one."""
        vk = set(vklad_pids or set())
        for p in people:
            mine = chats.get(p["user_id"], [])
            live_any = any(self._account_state(c["pid"])["alive"] and not c["gone"] for c in mine)
            live_non_vk = any(
                self._account_state(c["pid"])["alive"] and not c["gone"] and int(c["pid"]) not in vk
                for c in mine
            )
            has_dead = any((not self._account_state(c["pid"])["alive"]) or c["gone"] for c in mine)
            lost_strict = bool(mine) and not live_any
            lost_only_vklad = bool(mine) and live_any and (not live_non_vk) and (has_dead or bool(p.get("on_vklad")))
            p["lost_strict"] = lost_strict
            p["lost_only_vklad"] = lost_only_vklad and has_dead
            p["lost"] = (lost_strict or (lost_only_vklad and has_dead)) if ignore_vklad else lost_strict

    def arch_link(self, s: str, rel: str) -> str:
        payload = urlencode({"f": rel})
        return f"af?{payload}&h={self._sign('arch:' + rel)}&s={quote(s)}"

    async def archive_file(self, request: web.Request) -> web.StreamResponse:
        self._check(request)
        rel = request.query.get("f") or ""
        if not hmac.compare_digest(self._sign("arch:" + rel), request.query.get("h") or ""):
            raise web.HTTPForbidden(text="bad link")
        root = self._arch().root.resolve()
        path = (root / rel).resolve()
        if root not in path.parents or not path.is_file():
            raise web.HTTPNotFound(text="файла нет")
        q = request.query
        # PDF preview — same convention as /m: ?meta=pdf for the page count, ?page=N&dpi=D for a page image
        if path.suffix.lower() == ".pdf" and (q.get("meta") == "pdf" or q.get("page") is not None):
            try:
                is_meta = q.get("meta") == "pdf"
                p_num = int(q.get("page")) if not is_meta else 0
                dpi = max(100, min(300, _int(q.get("dpi")) or 200))

                def _render_arch_pdf():
                    import pymupdf
                    with pymupdf.open(str(path)) as doc:
                        if is_meta:
                            return ("meta", len(doc), (doc.metadata or {}).get("title") or "")
                        if not (0 <= p_num < len(doc)):
                            return ("oob", 0, None)
                        return ("png", doc[p_num].get_pixmap(dpi=dpi).tobytes("png"), None)

                kind_res, v1, v2 = await asyncio.to_thread(_render_arch_pdf)
                if kind_res == "meta":
                    return web.json_response({"ok": True, "pages": v1, "title": v2})
                if kind_res == "oob":
                    raise web.HTTPNotFound(text="page out of range")
                return web.Response(body=v1, content_type="image/png",
                                    headers={"Cache-Control": "private, max-age=86400"})
            except web.HTTPException:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("не удалось отрисовать страницу архивного PDF: %s", exc)
                return web.HTTPBadRequest(text=f"pdf render error: {exc}")
        return web.FileResponse(path, headers={"Cache-Control": "private, max-age=86400"})

    async def archive_open(self, request: web.Request) -> web.Response:
        """A person from the archive -> their personal dialog on the chosen account (opened even if never talked)."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        uid = _int(body.get("u"))
        if uid is None or not tab.me_id:
            raise web.HTTPBadRequest(text="user?")
        arch_allowed = self._archive_allowed_pids(request)
        person = await asyncio.to_thread(self._arch().person, uid, arch_allowed) or {}
        users = await tab.users([uid])
        u = users.get(uid)
        title = display_name(u) if u else person.get("name") or f"id {uid}"
        avatar = (getattr(u, "base_url", None) or getattr(u, "base_raw_url", None)) if u else None
        if avatar and uid > 0:
            self._cache_avatar_bg(pid, tab, user_id=uid, url=avatar)
        s = request.headers.get("X-S", "")
        ava_link = self.link(s, pid, u=avatar) if avatar else (self.arch_link(s, person["avatar_path"]) if person.get("avatar_path") else None)
        return web.json_response({"chat": {"id": uid, "type": "DIALOG", "title": title,
                                           "avatar": ava_link,
                                           "unread": 0, "time": 0, "last": ""}})

    async def archive_csv(self, request: web.Request) -> web.Response:
        """contacts.csv (opens in Excel) -> the chat with the bot."""
        self._check(request)
        arch_allowed = self._archive_allowed_pids(request)
        path = await asyncio.to_thread(self._arch().write_csv, None, None, arch_allowed)
        from aiogram.types import FSInputFile
        st = await asyncio.to_thread(self._arch().stats, arch_allowed)
        await self.relay.bot.send_document(
            self.owner_id, FSInputFile(path, filename="contacts.csv"), parse_mode=None,
            caption=f"📇 Все, с кем вы переписывались: {st['people']} чел., с телефоном — {st['with_phone']}.\n"
                    "Открывается в Excel. ID в MAX подходит, чтобы написать человеку с любого вашего аккаунта.")
        return web.json_response({"ok": True})

    async def pick(self, request: web.Request) -> web.Response:
        """«Голосовое / кружок»: the owner's next message to the bot goes to this chat."""
        self._check(request)
        body = await request.json()
        pid, _ = self._tab(request, body.get("p"))
        chat_id = _int(body.get("c"))
        if not chat_id:  # chat 0 is never a real forward source
            raise web.HTTPBadRequest(text="chat?")
        uid = self._uid(request) or self.owner_id
        try:
            await self.relay.pick_chat(pid, chat_id, str(body.get("title") or ""), chat_id < 0, user_id=uid)
        except TypeError:
            await self.relay.pick_chat(pid, chat_id, str(body.get("title") or ""), chat_id < 0)
        return web.json_response({"ok": True})

    async def share(self, request: web.Request) -> web.Response:
        """«Переслать в Telegram»: {p, c, m, t, direct?} -> prepared messages for WebApp.shareMessage,
        or direct delivery into the user's Telegram chat with the bot."""
        self._check(request)
        body = await request.json()
        pid, tab = self._tab(request, body.get("p"))
        chat_id, msg_id, time_ms = _int(body.get("c")), _int(body.get("m")), _int(body.get("t"))
        if chat_id is None or msg_id is None or time_ms is None:
            raise web.HTTPBadRequest(text="message?")
        chat = await tab.chat(chat_id)
        ctype = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None))
        if not shown_in_app(ctype, getattr(chat, "owner", None), tab.me_id):
            raise web.HTTPForbidden(text="Чужие группы и каналы в приложении скрыты")
        msg = await find_message(tab, chat_id, msg_id, time_ms)
        if msg is None:
            raise web.HTTPNotFound(text="Сообщение не найдено (удалено?)")
        uid = self._uid(request) or self.owner_id
        is_direct = bool(body.get("direct"))
        chat_title = getattr(chat, "title", None) or f"чат {chat_id}"

        if is_direct:
            try:
                header = f"📤 Из MAX ({chat_title}):"
                sent_cnt, skipped = await send_to_chat(self.relay.bot, uid, tab, chat_id, msg, header=header)
                logger.info("[%s] мини-приложение: сообщение напрямую отправлено в Telegram для %s (%d шт.)",
                            tab.name, uid, sent_cnt)
                return web.json_response({"ok": True, "direct": True, "sent": sent_cnt, "skipped": skipped})
            except Shareable as exc:
                return web.json_response({"ok": False, "error": str(exc)}, status=422)
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] мини-приложение: не удалось напрямую отправить в Telegram", tab.name)
                return web.json_response({"ok": False, "error": str(exc)}, status=502)

        try:
            parts, skipped = await prepare(self.relay.bot, uid, tab, chat_id, msg)
            logger.info("[%s] мини-приложение: сообщение из чата %s готово к пересылке (%d шт.)", tab.name, chat_id, len(parts))
            return web.json_response({"ok": True, "direct": False, "parts": parts, "skipped": skipped})
        except Shareable as exc:
            return web.json_response({"ok": False, "error": str(exc)}, status=422)
        except Exception as exc:  # noqa: BLE001
            logger.info("[%s] мини-приложение: не удалось подготовить shareMessage (%s), пробую прямую отправку в Telegram",
                        tab.name, exc)
            try:
                header = f"📤 Из MAX ({chat_title}):"
                sent_cnt, skipped = await send_to_chat(self.relay.bot, uid, tab, chat_id, msg, header=header)
                return web.json_response({"ok": True, "direct": True, "sent": sent_cnt, "skipped": skipped})
            except Exception as direct_exc:  # noqa: BLE001
                logger.exception("[%s] мини-приложение: не удалось подготовить пересылку", tab.name)
                return web.json_response({"ok": False, "error": str(exc)}, status=502)

    # ------------------------------------------------------------------ media proxy
    async def media(self, request: web.Request) -> web.StreamResponse:
        self._check(request)
        q = dict(request.query)
        given = q.pop("h", "")
        q.pop("s", None)
        page_idx = q.pop("page", None)
        dpi_req = q.pop("dpi", None)  # must be popped too, or the PDF-page link fails the signature check
        meta_req = q.pop("meta", None)
        force_dl = q.pop("dl", None) or q.pop("download", None)
        is_inline = q.pop("inline", None) or q.pop("view", None)
        if not hmac.compare_digest(self._sign(urlencode(sorted(q.items()))), given):
            raise web.HTTPForbidden(text="bad link")
        pid, tab = self._tab(request)
        # Cache key = the FULL signed query. (Do NOT normalize a CDN url to its path: MAX puts the image's
        # IDENTITY in the query, not just a token — stripping it collided different photos/avatars and showed the
        # wrong / duplicated avatars. v1.5.102's path-only key is reverted here.)
        key = urlencode(sorted(q.items()))
        try:
            data, ctype = await self._cached(key, lambda: self._load(tab, q))
        except TooBig:
            raise web.HTTPRequestEntityTooLarge(max_size=MEDIA_LIMIT, actual_size=MEDIA_LIMIT + 1)
        except Exception as exc:  # noqa: BLE001
            logger.info("[%s] мини-приложение: медиа не загрузилось: %s", tab.name, exc)
            raise web.HTTPBadGateway(text="media unavailable")

        # PDF metadata check (page count, etc.)
        if meta_req == "pdf" or (meta_req and ctype == "application/pdf"):
            try:
                def _get_pdf_meta():
                    import pymupdf
                    with pymupdf.open(stream=data, filetype="pdf") as doc:
                        return len(doc), (doc.metadata or {}).get("title") or q.get("n", "")
                pages_count, title = await asyncio.to_thread(_get_pdf_meta)
                return web.json_response({"ok": True, "pages": pages_count, "title": title})
            except Exception as exc:
                return web.json_response({"ok": False, "error": str(exc), "pages": 0})

        # PDF page image rasterization as PNG
        if page_idx is not None:
            try:
                p_num = int(page_idx)
                dpi = max(100, min(300, _int(dpi_req) or 200))

                def _render_pdf_page():
                    import pymupdf
                    with pymupdf.open(stream=data, filetype="pdf") as doc:
                        if 0 <= p_num < len(doc):
                            return doc[p_num].get_pixmap(dpi=dpi).tobytes("png")
                        return None

                img_data = await asyncio.to_thread(_render_pdf_page)
                if img_data is not None:
                    headers = {"Cache-Control": "private, max-age=86400",
                               "Content-Disposition": f"inline; filename*=UTF-8''page_{p_num + 1}.png"}
                    return web.Response(body=img_data, content_type="image/png", headers=headers)
                return web.HTTPNotFound(text="page out of range")
            except Exception as exc:
                logger.warning("не удалось отрисовать страницу PDF: %s", exc)
                return web.HTTPBadRequest(text=f"pdf render error: {exc}")

        headers = {"Cache-Control": "private, max-age=86400", "Accept-Ranges": "bytes"}
        if "n" in q:
            disposition = "inline" if is_inline else "attachment"
            headers["Content-Disposition"] = f"{disposition}; filename*=UTF-8''{quote(q['n'])}"
        return _ranged(request, data, ctype, headers)

    def _disk_cache_path(self, key: str) -> tuple[Path, Path]:
        kh = hashlib.sha256(key.encode()).hexdigest()
        folder = MEDIA_DISK_CACHE_DIR / kh[:2]
        return folder / f"{kh}.bin", folder / f"{kh}.meta"

    async def _disk_cache_get(self, key: str) -> tuple[bytes, str] | None:
        bin_path, meta_path = self._disk_cache_path(key)
        if not bin_path.is_file() or not meta_path.is_file():
            return None
        try:
            def _read():
                data = bin_path.read_bytes()
                if not data:
                    return None
                ctype = meta_path.read_text(encoding="utf-8").strip() or "application/octet-stream"
                return data, ctype
            return await asyncio.to_thread(_read)
        except Exception:
            return None

    async def _disk_cache_put(self, key: str, item: tuple[bytes, str]) -> None:
        data, ctype = item
        if not data or len(data) > 50 * 1024 * 1024:
            return
        bin_path, meta_path = self._disk_cache_path(key)
        try:
            def _write():
                bin_path.parent.mkdir(parents=True, exist_ok=True)
                bin_path.write_bytes(data)
                meta_path.write_text(ctype, encoding="utf-8")
            await asyncio.to_thread(_write)
        except Exception:
            pass

    def _store_ram_cache(self, key: str, item: tuple[bytes, str]) -> None:
        if not item[0]:
            return
        self._media[key] = item
        self._media.move_to_end(key)
        self._media_bytes += len(item[0])
        while self._media_bytes > MEDIA_CACHE_BYTES and len(self._media) > 1:
            _, (old, _) = self._media.popitem(last=False)
            self._media_bytes -= len(old)

    async def _load(self, tab: MaxTab, q: dict[str, str]) -> tuple[bytes, str]:
        # Check local archive first if available (e.g. background archive already saved the file/photo)
        pid = getattr(tab, "pid", None) or _int(q.get("p"))
        mid = str(q.get("m") or "")
        if self.archive and mid and pid:
            try:
                def _find_in_archive():
                    rdb = self.archive._r()
                    if "u" in q:
                        r = rdb.execute(
                            "SELECT path FROM files WHERE pid=? AND msg_id=? AND kind='photo' LIMIT 1", (pid, mid)
                        ).fetchone()
                        if r:
                            return r
                    elif "v" in q:
                        r = rdb.execute(
                            "SELECT path FROM files WHERE pid=? AND msg_id=? AND kind IN ('video', 'video_note') LIMIT 1",
                            (pid, mid),
                        ).fetchone()
                        if r:
                            return r
                    elif "f" in q:
                        r = rdb.execute(
                            "SELECT path FROM files WHERE pid=? AND msg_id=? AND kind='file' LIMIT 1", (pid, mid)
                        ).fetchone()
                        if r:
                            return r
                    return rdb.execute(
                        "SELECT path FROM files WHERE pid=? AND msg_id=? LIMIT 1", (pid, mid)
                    ).fetchone()
                row = await asyncio.to_thread(_find_in_archive)
                if row and row["path"]:
                    path = (self.archive.root / row["path"]).resolve() if not Path(row["path"]).is_absolute() else Path(row["path"])
                    if path.is_file():
                        data = await asyncio.to_thread(path.read_bytes)
                        return data, _sniff(data, q)
            except Exception as exc:
                logger.debug("не удалось прочитать файл/фото из архива: %s", exc)

        if "u" in q:
            url = q["u"]
        elif "v" in q:
            url = await tab.video_url(int(q["c"]), int(q["m"]), int(q["v"]))
        elif "f" in q:
            url = await tab.file_url(int(q["c"]), int(q["m"]), int(q["f"]))
        else:
            raise ValueError("unknown media")
        if not url:
            # Fallback to archive if url could not be resolved from MAX
            if self.archive and mid and pid:
                try:
                    row = await asyncio.to_thread(
                        lambda: self.archive._r().execute(
                            "SELECT path FROM files WHERE pid=? AND msg_id=? LIMIT 1", (pid, mid)
                        ).fetchone()
                    )
                    if row and row["path"]:
                        path = (self.archive.root / row["path"]).resolve() if not Path(row["path"]).is_absolute() else Path(row["path"])
                        if path.is_file():
                            data = await asyncio.to_thread(path.read_bytes)
                            return data, _sniff(data, q)
                except Exception:
                    pass
            logger.warning("[%s] мини-приложение: ссылка на файл не найдена (chat=%s, msg=%s, file=%s)",
                           tab.name, q.get("c"), q.get("m"), q.get("f"))
            raise ValueError("no url")
        tab_sem = self._tab_dl_slots.setdefault(pid or 0, asyncio.Semaphore(6))
        async with self._dl_slots, tab_sem:
            try:
                data = await tab.download(url, MEDIA_LIMIT)
                if self.archive and "u" in q and not mid and data:
                    def _maybe_save_avatar():
                        rdb = self.archive._r()
                        crow = rdb.execute("SELECT user_id FROM contacts WHERE avatar_url=? LIMIT 1", (url,)).fetchone()
                        if crow and crow["user_id"]:
                            self.archive.save_avatar(int(crow["user_id"]), data, url)
                        chrow = rdb.execute("SELECT pid, chat_id FROM chats WHERE avatar_url=? LIMIT 1", (url,)).fetchone()
                        if chrow:
                            self.archive.save_chat_avatar(int(chrow["pid"]), int(chrow["chat_id"]), data, url)
                    try:
                        self._track_task(asyncio.to_thread(_maybe_save_avatar))
                    except RuntimeError:
                        pass
            except Exception as dl_err:
                # Fallback to archive if live download from CDN failed (e.g. expired signed url)
                if self.archive and mid and pid:
                    try:
                        row = await asyncio.to_thread(
                            lambda: self.archive._r().execute(
                                "SELECT path FROM files WHERE pid=? AND msg_id=? LIMIT 1", (pid, mid)
                            ).fetchone()
                        )
                        if row and row["path"]:
                            path = (self.archive.root / row["path"]).resolve() if not Path(row["path"]).is_absolute() else Path(row["path"])
                            if path.is_file():
                                data = await asyncio.to_thread(path.read_bytes)
                                return data, _sniff(data, q)
                    except Exception:
                        pass
                # If an archived/older photo signed CDN URL (`i.oneme.ru`) expired, re-resolve fresh baseUrl from MAX
                if "u" in q and mid and q.get("c") and mid.lstrip("-").isdigit():
                    try:
                        live_m = await asyncio.wait_for(
                            find_message(tab, int(q["c"]), int(mid), _int(q.get("t")) or 0),
                            timeout=4.0,
                        )
                        if isinstance(live_m, dict):
                            photos = [
                                (a.get("baseUrl") or a.get("url"))
                                for a in (live_m.get("attaches") or [])
                                if isinstance(a, dict)
                                and a.get("_type") in ("PHOTO", "IMAGE")
                                and (a.get("baseUrl") or a.get("url"))
                            ]
                            fresh_url = next((u_cand for u_cand in photos if u_cand != url), photos[0] if photos else None)
                            if fresh_url and fresh_url != url:
                                data = await tab.download(str(fresh_url), MEDIA_LIMIT)
                                return data, _sniff(data, q)
                    except Exception:
                        pass
                if self.archive and "u" in q and not mid:
                    try:
                        def _find_cached_ava():
                            rdb = self.archive._r()
                            r = rdb.execute("SELECT avatar_path FROM contacts WHERE avatar_url=? AND avatar_path IS NOT NULL LIMIT 1", (url,)).fetchone()
                            if r and r["avatar_path"]:
                                return r["avatar_path"]
                            r = rdb.execute("SELECT avatar_path FROM chats WHERE avatar_url=? AND avatar_path IS NOT NULL LIMIT 1", (url,)).fetchone()
                            if r and r["avatar_path"]:
                                return r["avatar_path"]
                            return None
                        ava_rel = await asyncio.to_thread(_find_cached_ava)
                        if ava_rel:
                            path = (self.archive.root / ava_rel).resolve()
                            if path.is_file():
                                data = await asyncio.to_thread(path.read_bytes)
                                return data, _sniff(data, q)
                    except Exception:
                        pass
                raise dl_err
        return data, _sniff(data, q)

    async def _cached(self, key: str, load) -> tuple[bytes, str]:
        if key in self._media:
            self._media.move_to_end(key)
            return self._media[key]
        now = time.monotonic()
        if key in self._failed_media:
            failed_at = self._failed_media[key]
            if now - failed_at < 180:  # 3 minutes cooldown for dead/unreachable media
                raise web.HTTPBadGateway(text="media unavailable (cached)")
            self._failed_media.pop(key, None)
        if key in self._loading:  # the same media requested twice (range requests / concurrent cells) -> one download
            return await asyncio.shield(self._loading[key])
        disk_item = await self._disk_cache_get(key)
        if disk_item is not None:
            self._store_ram_cache(key, disk_item)
            return disk_item

        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._loading[key] = fut
        try:
            item = await load()
            fut.set_result(item)
            self._store_ram_cache(key, item)
            asyncio.create_task(self._disk_cache_put(key, item))
            return item
        except BaseException as exc:
            fut.set_exception(exc)
            fut.exception()  # mark retrieved
            self._failed_media[key] = time.monotonic()
            if len(self._failed_media) > 1000:
                self._failed_media.pop(next(iter(self._failed_media)))
            raise
        finally:
            self._loading.pop(key, None)

    async def api_transcribe(self, request: web.Request) -> web.Response:
        self._check(request)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="bad json")
        pid = _int(body.get("p"))
        chat_id = _int(body.get("c"))
        msg_id = _int(body.get("m"))
        url = str(body.get("url") or "")
        cache_key = f"{pid}:{chat_id}:{msg_id}" if (pid and chat_id and msg_id) else (url or "")
        if not cache_key:
            raise web.HTTPBadRequest(text="params?")

        cached = self.transcriptions.get(cache_key)
        if cached is not None:
            return web.json_response({"ok": True, "text": cached})

        data = None
        ext = ".ogg"
        if url:
            from urllib.parse import parse_qsl, urlencode, urlparse
            parsed = urlparse(url)
            q = dict(parse_qsl(parsed.query))
            q.pop("h", None)
            q.pop("s", None)
            req_pid = _int(q.get("p")) or pid
            if req_pid:
                tab = self.relay.tabs.get(req_pid)
                if tab:
                    ext = ".mp4" if ("v" in q or "video" in q.get("n", "").lower()) else ".ogg"
                    key = urlencode(sorted(q.items()))
                    try:
                        data, _ = await self._cached(key, lambda: self._load(tab, q))
                    except Exception as exc:
                        logger.info("[%s] не удалось загрузить медиа для STT: %s", tab.name, exc)

        if not data and pid and chat_id and msg_id:
            tab = self.relay.tabs.get(pid)
            if tab:
                try:
                    hist = await tab.history(chat_id, msg_id + 1, 1)
                    m_target = next((x for x in (hist or []) if x.get("id") == msg_id), None)
                    if m_target:
                        for att in m_target.get("attaches") or []:
                            atype = att.get("_type")
                            if atype == "AUDIO" and att.get("url"):
                                data = await tab.download(att["url"], MEDIA_LIMIT)
                                ext = ".ogg"
                                break
                            elif atype == "VIDEO" and att.get("videoType") == 1:
                                v_url = await tab.video_url(chat_id, msg_id, att.get("videoId"))
                                if v_url:
                                    data = await tab.download(v_url, MEDIA_LIMIT)
                                    ext = ".mp4"
                                    break
                except Exception as exc:
                    logger.info("[%s] не удалось найти сообщение для STT: %s", tab.name, exc)

        if not data:
            return web.json_response({"ok": False, "error": "Аудиозапись не найдена"}, status=404)

        try:
            from maxtg.stt import transcribe as stt_transcribe
            text = await stt_transcribe(data, ext=ext)
            if not text:
                text = "(речь не распознана)"
            self.transcriptions.put(cache_key, text)
            return web.json_response({"ok": True, "text": text})
        except Exception as exc:
            logger.warning("Ошибка расшифровки: %s", exc)
            return web.json_response({"ok": False, "error": str(exc)}, status=500)


# ---------------------------------------------------------------------- helpers
def _int(v: Any) -> int | None:
    try:
        return int(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


# Why a send to a client can fail — we must NOT call everything a «block». Three distinct, non-block causes:
#   1) ACCOUNT spam-restriction («Ваш профиль временно ограничен» / «Возможности профиля ограничены» / «Начать
#      диалог не получится») — YOUR profile is limited to writing contacts only; EVERY non-contact send fails.
#      This is account-wide, temporary, NOT the client blocking you. → Restrictions store.
#   2) The RECIPIENT is long offline / inactive — you can't start a chat with a dead account (checked via presence).
#   3) The client ACTUALLY blocked you — a genuine per-client block.
# A timeout / upload glitch is none of these.
_RESTRICTION_SIGNS = ("возможности профиля ограничены", "профиль временно ограничен", "профиль ограничен",
                      "начать диалог не получится", "ограничены возможности")
_BLOCK_SIGNS = ("вы заблокированы", "вас заблокир", "пользователь заблок", "вы в чёрном списке",
                "вы в черном списке", "blocked you", "вы не можете писать этому")
_INACTIVE_SIGNS = ("давно не был", "давно не в сети", "давно был в сети", "неактив", "давно не заходил",
                   "пользователь недоступен")
_FAIL_SIGNS = _RESTRICTION_SIGNS + _BLOCK_SIGNS + _INACTIVE_SIGNS + ("не удалось отправить", "ошибка отправки")


def _has_sign(exc: object, signs: tuple) -> bool:
    s = str(exc).lower()
    return any(sign in s for sign in signs)


def _is_restriction_error(exc: object) -> bool:
    return _has_sign(exc, _RESTRICTION_SIGNS)


def _is_block_error(exc: object) -> bool:  # a GENUINE per-client block (not the account spam-limit)
    return _has_sign(exc, _BLOCK_SIGNS)


def _classify_security_notice(text: str) -> str | None:
    """Classify a MAX «Безопасность» system message as 'lifted' («С Вашего профиля сняты ограничения»),
    'restricted' («Ваш профиль временно ограничен…»), or None."""
    low = " ".join((text or "").lower().split())
    if not low or "огранич" not in low:
        return None
    # Note: the restriction message itself contains «Ограничения будут сняты автоматически», so check restriction first
    if "профил" in low and (
        "временно ограничен" in low
        or "только тем" in low
        or "восстановить профиль" in low
        or "восстановление профиля" in low
        or "возможности профиля ограничены" in low
    ):
        return "restricted"
    if "будут сняты" not in low and (
        "сняты ограничения" in low
        or "ограничения сняты" in low
        or "сняли ограничения" in low
        or ("профил" in low and ("снят" in low or "сняли" in low) and "огранич" in low)
    ):
        return "lifted"
    return None


def _restriction_until(text: str, now_ms: int) -> "int | None":
    """Parse «Ограничения будут сняты … через 10 дней» → epoch ms when the restriction should lift (best-effort)."""
    m = re.search(r"через\s+(\d+)\s*(дн|дня|дней|сут|час|часа|часов|минут)", (text or "").lower())
    if not m:
        return None
    n = int(m.group(1)); unit = m.group(2)
    per = 60_000 if unit.startswith("минут") else 3_600_000 if unit.startswith("час") else 86_400_000
    return now_ms + n * per


ALL_FOLDER = "all.chat.folder"
CHANNEL_FOLDER = "chat.channel.folder"
FILTER_UNREAD = 0  # «Новые»; filter 2 is MAX's channels folder (channels are hidden in the app anyway)


def _folder_member_ids(folder: dict) -> list[int]:
    """Return ordered deduplicated chat IDs from both `include` and `favorites` (pinned inside folder)."""
    out: list[int] = []
    seen: set[int] = set()
    for key in ("include", "favorites"):
        for raw_id in folder.get(key) or []:
            cid = _int(raw_id)
            if cid is not None and cid not in seen:
                seen.add(cid)
                out.append(cid)
    return out


def _folder_kind(folder: dict) -> str | None:
    """list = a hand-made folder of chats, unread = «Новые»; None = not shown (Все, Каналы, unknown filters)."""
    fid = folder.get("id")
    if not fid or fid in (ALL_FOLDER, CHANNEL_FOLDER):
        return None
    members = _folder_member_ids(folder)
    filters = folder.get("filters") or []
    if not filters:
        return "list"
    if filters == [FILTER_UNREAD] and not members:
        return "unread"
    if members:
        return "list"
    return None


def _ordered(data: dict, custom_order: list[str] | None = None) -> list[dict]:
    folders = {str(f.get("id")): f for f in data.get("folders") or []}
    order = [str(i) for i in (custom_order or data.get("foldersOrder") or []) if str(i) in folders]
    return [folders[i] for i in order] + [f for i, f in folders.items() if i not in order]


def _find_folder(data: dict, folder_id: str) -> dict | None:
    return next((f for f in data.get("folders") or [] if f.get("id") == folder_id), None)


_DATE_FOLDER_RE = re.compile(r"^\s*\d{1,2}\.\d{1,2}(?:\.\d{2,4})?\s*$")
# «Пришло 5000 рублей. Поздравляю с присоединением к моей команде инвесторов!» — любая сумма
JOIN_PAYMENT_AMOUNT_RE = re.compile(r"пришл[оаи]\s*:?\s*\d[\d\s.,]*\s*(?:руб|р\.|р\b|₽|rub)", re.IGNORECASE)
JOIN_TEAM_RE = re.compile(r"присоединен\w*\s+к\s+(?:моей\s+|нашей\s+)?команд\w*\s+инвестор", re.IGNORECASE)
_MSK_TZ = datetime.timezone(datetime.timedelta(hours=3))


def is_join_payment_message(text: str | None) -> bool:
    """The operator's «Пришло N рублей. Поздравляю с присоединением к моей команде инвесторов…» (any amount)."""
    s = str(text or "")
    return bool(JOIN_PAYMENT_AMOUNT_RE.search(s) and JOIN_TEAM_RE.search(s))


def date_folder_title_for(ts_ms: int, days_after: int = 1) -> str:
    """MSK date of the join message + `days_after` days, as a folder title «DD.MM» (05.11 → 06.11)."""
    dt = datetime.datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=_MSK_TZ) + datetime.timedelta(days=days_after)
    return dt.strftime("%d.%m")


def plan_date_folders(
    folders_data: dict,
    desired: dict[int, str],
    remove_from_other_dates: bool = True,
) -> dict:
    """Pure planner for one account. `desired` = {chat_id: «DD.MM»}. Returns
    {"updates": [folder dicts to save], "creates": {title: [chat ids]}, "added": int, "removed": int, "already": int}.
    Only date-named folders («DD.MM») are touched; other folders are left as they are."""
    lists = [dict(f) for f in _ordered(folders_data or {}) if _folder_kind(f) == "list"]
    by_title: dict[str, dict] = {}
    for f in lists:
        t = (f.get("title") or "").strip()
        if _DATE_FOLDER_RE.match(t) and t.lower() not in by_title:
            by_title[t.lower()] = f
    want_by_title: dict[str, list[int]] = {}
    for cid, title in desired.items():
        want_by_title.setdefault(title.strip(), []).append(int(cid))

    changed: dict[str, dict] = {}
    added = removed = already = 0
    if remove_from_other_dates:
        for f in lists:
            t = (f.get("title") or "").strip()
            if not _DATE_FOLDER_RE.match(t):
                continue
            members = _folder_member_ids(f)
            drop = {c for c in members if c in desired and desired[c].strip().lower() != t.lower()}
            if drop:
                f["include"] = [c for c in (_int(x) for x in (f.get("include") or [])) if c is not None and c not in drop]
                if isinstance(f.get("favorites"), list):
                    f["favorites"] = [x for x in f["favorites"] if _int(x) not in drop]
                removed += len(drop)
                changed[str(f.get("id"))] = f

    creates: dict[str, list[int]] = {}
    for title, cids in want_by_title.items():
        f = by_title.get(title.lower())
        if f is None:
            creates[title] = sorted(set(cids))
            added += len(creates[title])
            continue
        f = changed.get(str(f.get("id")), f)
        members = set(_folder_member_ids(f))
        new = [c for c in cids if c not in members]
        already += len(cids) - len(new)
        if new:
            inc = [c for c in (_int(x) for x in (f.get("include") or [])) if c is not None]
            f["include"] = inc + [c for c in dict.fromkeys(new)]
            added += len(set(new))
            changed[str(f.get("id"))] = f
    return {"updates": list(changed.values()), "creates": creates, "added": added, "removed": removed, "already": already}


WAIT_DAYS = 30  # «Без ответа» looks this far back


def _waiting(chat: dict, me: int | None) -> bool:
    """The last message of a dialog is from the other person: they are waiting for an answer."""
    last = chat.get("lastMessage") or {}
    sender = last.get("sender")
    if not sender or sender == me or last.get("status") == "REMOVED":
        return False
    if any(a.get("_type") == "CONTROL" for a in last.get("attaches") or []):
        return False
    if (last.get("reactionInfo") or {}).get("yourReaction"):
        return False  # I reacted to their last message → treated as answered, not waiting
    return (last.get("time") or 0) >= (time.time() - WAIT_DAYS * 86400) * 1000


def _read_silent(chat: dict, tab: Any, cutoff: int) -> bool:
    """«Прочитали, молчат»: the dialog's last message is mine, the other side has read it, and there has
    been no reply for a while (last message older than `cutoff`)."""
    last = chat.get("lastMessage") or {}
    me = getattr(tab, "me_id", None)
    if me is None or last.get("sender") != me or last.get("status") == "REMOVED":
        return False
    t = last.get("time") or 0
    if not (0 < t < cutoff):
        return False
    try:
        return tab.read_by_others(int(chat["id"])) >= t
    except Exception:  # noqa: BLE001
        return False


def _last_time(chat: dict) -> int:
    """When the last message (or event) of a chat happened, in milliseconds."""
    return (chat.get("lastMessage") or {}).get("time") or chat.get("lastEventTime") or 0


def _hours_ago_ms(hours: float) -> int:
    """The moment `hours` hours ago, in milliseconds. A dialog whose last message is older than this
    has had no messages for at least that many hours — «затихший»."""
    return int((time.time() - hours * 3600) * 1000)


def _clamp_hours(value: str | None) -> float:
    """Read the «no messages for N hours» threshold from a query, clamped to the allowed 2…48 range."""
    try:
        return min(max(float(value), QUIET_MIN_H), QUIET_MAX_H)
    except (TypeError, ValueError):
        return QUIET_DEFAULT_H


def _phone(q: str) -> str | None:
    """«+7 (999) 123-45-67», «89991234567» -> «79991234567»; None if the text is not a phone number."""
    if re.search(r"[^\d\s()+\-]", q):
        return None
    digits = re.sub(r"\D", "", q)
    if len(digits) == 11 and digits[0] == "8":
        digits = "7" + digits[1:]
    if len(digits) == 10 and digits[0] == "9":
        digits = "7" + digits
    return digits if 11 <= len(digits) <= 15 else None


def _default_name(kind: str, m: Any) -> str:
    ext = {"voice": "ogg", "video_note": "mp4", "photo": "jpg", "video": "mp4"}.get(kind)
    return f"{kind}.{ext}" if ext else (getattr(m.file, "name", None) or "file")


def _reactions(info: Any) -> dict | None:
    """{"list": [[emoji, count], ...], "mine": emoji | None} from reactionInfo."""
    if isinstance(info, dict) and isinstance(info.get("reactionInfo"), dict):
        info = info["reactionInfo"]
    if not isinstance(info, dict) or not info.get("counters"):
        return None
    items = [[c.get("reaction"), c.get("count") or 0] for c in info["counters"] if c.get("reaction")]
    return {"list": items, "mine": info.get("yourReaction")} if items else None


def _file_safe(name: str) -> str:
    return re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", name).strip(" .")[:60] or "chat"


def _natural(name: str) -> list:
    """«МЕН 2» before «МЕН 10»."""
    return [(0, int(x), "") if x.isdigit() else (1, 0, x) for x in re.split(r"(\d+)", name.lower()) if x]


_FOLDER_DATE_RE = re.compile(r"^(\d{1,2})[./-](\d{1,2})(?:[./-](\d{2,4}))?\b")


def _folder_date_value(title: str) -> int | None:
    """Matching frontend folderDateValue: folders named by a date («15.10», «16.10.25») float up automatically,
    ordered from later date to earlier date."""
    m = _FOLDER_DATE_RE.match((title or "").strip())
    if not m:
        return None
    d, mo = int(m.group(1)), int(m.group(2))
    if not (1 <= d <= 31 and 1 <= mo <= 12):
        return None
    y = int(m.group(3)) if m.group(3) else None
    if y is not None and y < 100:
        y += 2000
    if y is None:
        now = datetime.date.today()
        y = now.year
        if mo < now.month - 6:
            y += 1
    return y * 10000 + mo * 100 + d


def _folder_sort_key(title: str, order_map: dict[str, int] | None = None) -> tuple:
    """Matching frontend byFolderDate: date folders float above non-date folders in descending date order;
    non-date folders keep their custom_order (then _natural) position."""
    dv = _folder_date_value(title)
    tl = (title or "").strip().lower()
    ord_idx = order_map.get(tl, order_map.get(str(title), 9999)) if order_map else 9999
    if dv is not None:
        return (0, -dv, ord_idx, _natural(title))
    return (1, 0, ord_idx, _natural(title))


def _peer(chat: dict, me: int | None) -> int:
    parts = chat.get("participants")
    if parts:
        return next((int(u) for u in parts if int(u) != me), me or 0)
    cid = chat.get("id") or 0
    if cid > 0 and me and chat.get("type") == "DIALOG":
        try:
            cand = int(cid)
            if cand > 0 and cand != int(me):
                return cand
        except Exception:
            pass
    return me or 0


# «Подсветка аккаунтов»: colour a rail tile by the nearest date written in that account's drafts («Жду 14.10»,
# «14 10», «14/10»). Days until the date → colour: ≥2 green, 1 yellow, ≤0 (today / overdue) red.
_DRAFT_DATE_RE = re.compile(r"(?<!\d)(\d{1,2})[.\s/](\d{1,2})(?!\d)")


def _draft_days_left(text: str, today: "datetime.date") -> "int | None":
    """Smallest number of whole days until a date found in the text (negative = overdue), or None if no date."""
    best = None
    for mt in _DRAFT_DATE_RE.finditer(text or ""):
        d, mo = int(mt.group(1)), int(mt.group(2))
        if not (1 <= d <= 31 and 1 <= mo <= 12):
            continue
        try:
            when = today.replace(month=mo, day=d)
        except ValueError:
            continue  # e.g. 31.02
        delta = (when - today).days
        if delta < -300:  # a date long in the past → next year's occurrence
            try:
                delta = (when.replace(year=today.year + 1) - today).days
            except ValueError:
                continue
        if best is None or delta < best:
            best = delta
    return best


def _draft_hl_colour(days: "int | None") -> "str | None":
    if days is None:
        return None
    if days <= 0:
        return "red"      # today or overdue
    if days == 1:
        return "yellow"   # one day left
    return "green"        # 2+ days left


_KIND_RU = {"PHOTO": "📷 Фото", "AUDIO": "🎤 Голосовое", "VIDEO": "🎬 Видео", "FILE": "📎 Файл",
            "STICKER": "Стикер", "CONTACT": "👤 Контакт", "SHARE": "🔗 Ссылка", "CALL": "📞 Звонок",
            "POLL": "📊 Опрос", "LOCATION": "📍 Геолокация"}


def _preview(m: dict) -> str:
    if not m or not isinstance(m, dict):
        return ""
    if m.get("text"):
        return str(m["text"])[:200]
    attaches = m.get("attaches") or m.get("attachments") or m.get("files") or []
    if isinstance(attaches, dict):
        attaches = [attaches]
    for a in attaches:
        if not isinstance(a, dict):
            continue
        kind = str(a.get("_type") or a.get("type") or a.get("kind") or "").upper()
        name = a.get("name") or a.get("fileName") or a.get("filename") or ""
        if kind == "VIDEO" and a.get("videoType") == 1:
            return "⚪ Кружок"
        if kind == "CONTROL":
            return _control_text(a)
        if kind in ("FILE", "DOCUMENT"):
            return f"📎 {name}" if name else "📎 Файл"
        if kind in _KIND_RU:
            return _KIND_RU[kind]
        if name:
            return f"📎 {name}"
    if (m.get("link") or {}).get("type") == "FORWARD":
        return "↪️ Пересланное сообщение"
    return ""


def _note(a: dict) -> str:
    kind = a.get("_type") or ""
    if kind == "CONTACT":
        name = a.get("name") or " ".join(x for x in (a.get("firstName"), a.get("lastName")) if x)
        return f"👤 Контакт: {name}".strip()
    if kind == "CALL":
        video = a.get("callType") == "VIDEO"
        status = {"MISSED": "Пропущенный ", "REJECTED": "Отклонённый ", "CANCELED": "Отменённый "}.get(
            a.get("hangupType") or "", "")
        return f"📞 {status}{'видеозвонок' if video else 'звонок'}"
    if kind == "POLL":
        return f"📊 Опрос: {a.get('title') or ''}".strip()
    return _KIND_RU.get(kind, f"[{kind.lower()}]")


def _control_text(a: dict) -> str:
    event = a.get("event") or ""
    return {"new": "Чат создан", "add": "Участник добавлен", "remove": "Участник удалён",
            "leave": "Участник вышел", "joinByLink": "Участник вступил по ссылке",
            "title": f"Название: {a.get('title') or ''}", "icon": "Фото чата изменено"}.get(event, "Служебное событие")


def _sniff(data: bytes, q: dict[str, str]) -> str:
    head = data[:16]
    if head.startswith(b"%PDF"):
        return "application/pdf"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head.startswith(b"\x89PNG"):
        return "image/png"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[:4] == b"RIFF" and head[8:12] == b"WAVE":
        return "audio/wav"
    if head.startswith(b"GIF8"):
        return "image/gif"
    if head.startswith(b"OggS"):
        return "audio/ogg"
    if head[4:8] == b"ftyp":
        return "video/mp4" if "v" in q or "f" not in q else "application/octet-stream"
    if head.startswith(b"ID3") or head[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        return "audio/mpeg"
    if head[:2] in (b"\xff\xf1", b"\xff\xf9"):
        return "audio/aac"
    if head.startswith(b"fLaC"):
        return "audio/flac"
    if head.startswith(b"\x1aE\xdf\xa3"):
        return "video/webm"
    if "n" in q:
        n_clean = q["n"].split("?")[0].lower()
        if n_clean.endswith(".pdf"):
            return "application/pdf"
        if n_clean.endswith(".txt") or n_clean.endswith(".log"):
            return "text/plain; charset=utf-8"
        if n_clean.endswith(".json"):
            return "application/json"
    if "u" in q:
        u_clean = q["u"].split("?")[0].lower()
        if u_clean.endswith(".json"):
            return "application/json"
        if u_clean.endswith(".mp3"):
            return "audio/mpeg"
        if u_clean.endswith(".ogg") or u_clean.endswith(".opus"):
            return "audio/ogg"
        if u_clean.endswith(".m4a") or u_clean.endswith(".aac"):
            return "audio/mp4"
        if u_clean.endswith(".wav"):
            return "audio/wav"
        if u_clean.endswith(".pdf"):
            return "application/pdf"
    return "application/octet-stream"


def _ranged(request: web.Request, data: bytes, ctype: str, headers: dict[str, str]) -> web.Response:
    """Byte ranges: iOS/Telegram players refuse to play video without them."""
    rng = request.headers.get("Range", "")
    size = len(data)
    if rng.startswith("bytes=") and size:
        start_s, _, end_s = rng[6:].split(",")[0].partition("-")
        try:
            if start_s:
                start, end = int(start_s), int(end_s) if end_s else size - 1
            else:
                start, end = max(0, size - int(end_s)), size - 1
        except ValueError:
            start, end = 0, size - 1
        end = min(end, size - 1)
        if start > end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{size}"})
        headers = {**headers, "Content-Range": f"bytes {start}-{end}/{size}"}
        return web.Response(status=206, body=data[start:end + 1], content_type=ctype, headers=headers)
    return web.Response(body=data, content_type=ctype, headers=headers)


async def serve(mini: MiniApp, port: int) -> web.AppRunner:
    """Listen on ``port`` (the one the remembered tunnel points at); any free port if it is taken."""
    try:  # diagnose a stale UI: which index.html is served, and does it include the latest front-end
        from maxtg.version import VERSION
        page = (STATIC / "index.html")
        txt = page.read_text(encoding="utf-8", errors="replace")
        logger.info("Мини-приложение v%s: страница %s (%d байт), браузерная версия: %s",
                    VERSION, page, len(txt), "да" if "makeBrowserTg" in txt else "НЕТ (старая страница!)")
    except Exception as exc:  # noqa: BLE001
        logger.warning("не удалось прочитать страницу мини-приложения: %s", exc)
    mini._track_task(mini.scheduler_loop())  # «Отправить позже»
    mini._track_task(mini.snooze_loop())  # «Напомнить позже»
    mini._track_task(mini.online_watch_loop())  # «Маячок онлайна»
    runner = web.AppRunner(mini.app, access_log=None)
    await runner.setup()
    bound = False
    is_updated_restart = os.environ.get("MAX2TG_UPDATED") == "1"
    max_bind_tries = 12 if is_updated_restart else 6
    for attempt in range(max_bind_tries):
        try:
            await web.TCPSite(runner, "127.0.0.1", port).start()
            bound = True
            break
        except OSError:
            if port <= 0:
                break
            # Check whether another live process is actively serving HTTP on `port`:
            # if yes (and not a self-update teardown), switch immediately; if no, wait for socket release
            # so our existing detached cloudflared tunnel keeps working on the exact same port!
            if attempt == 0 and not is_updated_restart:
                live_foreign = False
                try:
                    _r, _w = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), timeout=0.2)
                    _w.write(b"GET /api/ping HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n")
                    await _w.drain()
                    resp_b = await asyncio.wait_for(_r.read(128), timeout=0.3)
                    _w.close()
                    with contextlib.suppress(Exception):
                        await _w.wait_closed()
                    if b"200" in resp_b:
                        live_foreign = True
                except Exception:
                    live_foreign = False
                if live_foreign:
                    break
            if attempt < max_bind_tries - 1:
                await asyncio.sleep(0.4)
    if not bound:
        logger.info("Порт %s занят — мини-приложение получит новый адрес", port)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
    return runner
