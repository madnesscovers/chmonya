"""
The owner's own Telegram account, read-only: channels (and «Избранное») to pick a message from and send it
to a MAX chat as one's own (Mini App 📚).

Logged in once with ``python max2tg.py tg-login`` (api_id/api_hash from ``tg-api``); the session string lives in
the Windows Credential Manager. This client never sends, reads-marks or changes anything in Telegram.
"""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict
import getpass
import io
import json
import logging
import os
from pathlib import Path
import re
import time
from typing import Any

from telethon import TelegramClient, functions, types
from telethon.errors import BotResponseTimeoutError, SessionPasswordNeededError
from telethon.sessions import StringSession
from telethon.tl.types import Channel, Chat, InputMessagesFilterPinned, User

from maxtg import vault

logger = logging.getLogger(__name__)

SAVED = 0             # «Избранное» (Saved Messages) in the list of sources
DIALOGS_TTL = 300.0   # the chat list is re-read at most this often
DIALOGS_MAX = 300     # how many recent chats to list
PAGE = 30
PINNED_MAX = 100      # pinned messages listed at most
MEDIA_LIMIT = 300 * 1024 * 1024
DL_TRIES = 4          # Telegram's GetFileRequest times out transiently («Telegram is having internal issues») — retry
DL_GAP = 1.2          # seconds between download retries (grows each attempt)

TG_CACHE_DIR: Path | None = None
TG_DISK_CACHE_MAX_BYTES = 512 * 1024 * 1024  # 512 MB LRU disk cache for downloaded Telegram media
TG_RAM_CACHE_MAX_BYTES = 128 * 1024 * 1024   # 128 MB in-memory LRU cache

_TG_RAM_CACHE: OrderedDict[tuple[int, int], bytes] = OrderedDict()
_TG_RAM_META: dict[tuple[int, int], dict[str, Any]] = {}
_TG_RAM_BYTES: int = 0
_TG_RAM_DIR: Path | None = None


def _get_tg_cache_dir() -> Path:
    if TG_CACHE_DIR is not None:
        return Path(TG_CACHE_DIR)
    try:
        from maxtg import webapp
        return Path(webapp.MEDIA_DISK_CACHE_DIR) / "tg_lib"
    except Exception:
        from maxtg.paths import data_dir
        return data_dir() / "cache" / "media" / "tg_lib"


def _sync_tg_ram_dir() -> Path:
    global _TG_RAM_DIR, _TG_RAM_BYTES
    cur = _get_tg_cache_dir()
    if _TG_RAM_DIR != cur:
        _TG_RAM_CACHE.clear()
        _TG_RAM_META.clear()
        _TG_RAM_BYTES = 0
        _TG_RAM_DIR = cur
    return cur


def _tg_cache_paths(cache_dir: Path, src_id: int, msg_id: int) -> tuple[Path, Path]:
    base = f"tg_{int(src_id)}_{int(msg_id)}"
    return cache_dir / f"{base}.bin", cache_dir / f"{base}.json"


def _store_tg_ram(key: tuple[int, int], data: bytes, meta: dict[str, Any] | None = None) -> None:
    global _TG_RAM_BYTES
    if not data or len(data) > TG_RAM_CACHE_MAX_BYTES:
        return
    old = _TG_RAM_CACHE.pop(key, None)
    if old is not None:
        _TG_RAM_BYTES -= len(old)
    _TG_RAM_CACHE[key] = data
    _TG_RAM_BYTES += len(data)
    if meta:
        _TG_RAM_META[key] = dict(meta)
    while _TG_RAM_BYTES > TG_RAM_CACHE_MAX_BYTES and len(_TG_RAM_CACHE) > 1:
        k_old, v_old = _TG_RAM_CACHE.popitem(last=False)
        _TG_RAM_BYTES -= len(v_old)
        _TG_RAM_META.pop(k_old, None)


def _prune_tg_disk_cache(cache_dir: Path, max_bytes: int | None = None) -> None:
    limit = TG_DISK_CACHE_MAX_BYTES if max_bytes is None else int(max_bytes)
    if not cache_dir.is_dir():
        return
    entries: list[tuple[int, str, Path, int]] = []
    total = 0
    try:
        with os.scandir(cache_dir) as it:
            for e in it:
                if not e.is_file() or not e.name.endswith(".bin"):
                    continue
                try:
                    st = e.stat()
                    total += st.st_size
                    entries.append((st.st_mtime_ns, e.name, Path(e.path), st.st_size))
                except OSError:
                    continue
    except OSError:
        return
    if total <= limit:
        return
    entries.sort(key=lambda x: (x[0], x[1]))
    for _, _, p_bin, sz in entries:
        if total <= limit:
            break
        try:
            p_bin.unlink(missing_ok=True)
            total -= sz
        except OSError:
            pass
        try:
            p_bin.with_suffix(".json").unlink(missing_ok=True)
        except OSError:
            pass


async def tg_cache_get(src_id: int, msg_id: int) -> bytes | None:
    """Return cached Telegram media bytes for (src_id, msg_id) from RAM or disk (0 ms network), or None."""
    cache_dir = _sync_tg_ram_dir()
    key = (int(src_id), int(msg_id))
    hit = _TG_RAM_CACHE.get(key)
    if hit is not None:
        _TG_RAM_CACHE.move_to_end(key)
        bin_path, _ = _tg_cache_paths(cache_dir, key[0], key[1])
        if bin_path.is_file():
            try:
                os.utime(bin_path, None)
            except OSError:
                pass
        return hit
    bin_path, meta_path = _tg_cache_paths(cache_dir, key[0], key[1])
    if not bin_path.is_file():
        return None

    def _read_disk() -> tuple[bytes | None, dict[str, Any] | None]:
        try:
            raw = bin_path.read_bytes()
            try:
                os.utime(bin_path, None)
            except OSError:
                pass
            meta_obj = None
            if meta_path.is_file():
                try:
                    meta_obj = json.loads(meta_path.read_text(encoding="utf-8"))
                except Exception:
                    meta_obj = None
            return raw, meta_obj
        except OSError:
            return None, None

    data, meta = await asyncio.to_thread(_read_disk)
    if data:
        _store_tg_ram(key, data, meta)
        return data
    return None


def tg_cache_get_meta(src_id: int, msg_id: int) -> dict[str, Any] | None:
    """Return cached metadata (duration, kind, name, mime) for (src_id, msg_id) if available."""
    cache_dir = _sync_tg_ram_dir()
    key = (int(src_id), int(msg_id))
    if key in _TG_RAM_META:
        return dict(_TG_RAM_META[key])
    _, meta_path = _tg_cache_paths(cache_dir, key[0], key[1])
    if meta_path.is_file():
        try:
            meta_obj = json.loads(meta_path.read_text(encoding="utf-8"))
            if isinstance(meta_obj, dict):
                _TG_RAM_META[key] = meta_obj
                return dict(meta_obj)
        except Exception:
            pass
    return None


async def tg_cache_put(src_id: int, msg_id: int, data: bytes, meta: dict[str, Any] | None = None) -> None:
    """Persist downloaded Telegram media bytes for (src_id, msg_id) into RAM and LRU disk cache."""
    if not data:
        return
    cache_dir = _sync_tg_ram_dir()
    key = (int(src_id), int(msg_id))
    _store_tg_ram(key, data, meta)
    if len(data) > TG_DISK_CACHE_MAX_BYTES:
        return
    bin_path, meta_path = _tg_cache_paths(cache_dir, key[0], key[1])

    def _write_disk() -> None:
        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            tmp_bin = bin_path.with_suffix(f".{os.getpid()}_{time.monotonic_ns()}.tmp")
            tmp_bin.write_bytes(data)
            os.replace(tmp_bin, bin_path)
            if meta:
                tmp_meta = meta_path.with_suffix(f".{os.getpid()}_{time.monotonic_ns()}.tmp")
                tmp_meta.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
                os.replace(tmp_meta, meta_path)
            _prune_tg_disk_cache(cache_dir)
        except OSError:
            pass

    await asyncio.to_thread(_write_disk)


def extract_tg_msg_meta(m: Any) -> dict[str, Any]:
    f = getattr(m, "file", None)
    kind = message_kind(m)
    dur = getattr(f, "duration", None) if f else None
    name = (getattr(f, "name", None) or "") if f else ""
    mime = (getattr(f, "mime_type", None) or "") if f else ""
    out: dict[str, Any] = {}
    if kind:
        out["kind"] = kind
    if dur is not None:
        out["duration"] = dur
    if name:
        out["name"] = name
    if mime:
        out["mime"] = mime
    return out


class NotLoggedIn(RuntimeError):
    pass


def _webp_to_readable(data: bytes) -> bytes:
    """WEBP → a normal, readable image: JPEG when the picture is opaque (a photo), PNG when it has transparency
    (keeps it intact). MAX treats WEBP as a sticker (shrinks it to ≤512px), so a WEBP «photo» arrived tiny — this
    makes it an ordinary full-size photo instead. Returns the original bytes if conversion is not possible."""
    try:
        import io

        from PIL import Image
        img = Image.open(io.BytesIO(data))
        has_alpha = img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info)
        out = io.BytesIO()
        if has_alpha:
            if img.mode not in ("RGBA", "LA", "P"):
                img = img.convert("RGBA")
            img.save(out, "PNG")
        else:
            img.convert("RGB").save(out, "JPEG", quality=92)
        return out.getvalue()
    except Exception as exc:  # noqa: BLE001
        logger.info("WEBP не сконвертирован (%s) — отдаю как есть", exc)
        return data


def message_kind(m: Any) -> str | None:
    """voice | video_note | photo | video | file | None (text only / unsupported)."""
    if m.voice:
        return "voice"
    if m.video_note:
        return "video_note"
    if m.photo:
        return "photo"
    if getattr(m, "sticker", None):
        return "photo"
    if m.video or m.gif:
        return "video"
    name = (getattr(getattr(m, "file", None), "name", None) or "").lower()
    mime = (getattr(getattr(m, "file", None), "mime_type", None) or getattr(getattr(m, "document", None), "mime_type", None) or "").lower()
    if name.endswith(".webp") or mime == "image/webp":
        return "photo"
    if m.document or m.audio:
        return "file"
    return None


def extract_tg_buttons(m: Any) -> tuple[list[list[dict]] | None, dict | None]:
    """Extract inline buttons (ReplyInlineMarkup) or reply keyboard (ReplyKeyboardMarkup / Hide) from a Telethon Message.
    Supports both Telethon 1.45+ typed buttons (btn.type = InlineButtonType*) and older/mocked button attributes."""
    rm = getattr(m, "reply_markup", None)
    if rm is None:
        return None, None
    cls_name = type(rm).__name__
    if isinstance(rm, types.ReplyInlineMarkup) or cls_name == "ReplyInlineMarkup":
        rows_out: list[list[dict]] = []
        for r_idx, row in enumerate(getattr(rm, "rows", None) or []):
            btns_out: list[dict] = []
            for c_idx, btn in enumerate(getattr(row, "buttons", None) or []):
                text = str(getattr(btn, "text", "") or "")
                btype = getattr(btn, "type", None)
                btype_name = type(btype).__name__ if btype is not None else type(btn).__name__
                entry: dict[str, Any] = {"r": r_idx, "c": c_idx, "text": text}
                raw_data = getattr(btype, "data", None) if btype is not None else getattr(btn, "data", None)
                url_val = getattr(btype, "url", None) if btype is not None else getattr(btn, "url", None)
                copy_val = getattr(btype, "copy_text", None) if btype is not None else getattr(btn, "copy_text", None)
                query_val = getattr(btype, "query", None) if btype is not None else getattr(btn, "query", None)
                if raw_data is not None:
                    raw_bytes = bytes(raw_data) if isinstance(raw_data, (bytes, bytearray, memoryview)) else str(raw_data).encode("utf-8")
                    entry["type"] = "callback"
                    entry["data_b64"] = base64.b64encode(raw_bytes).decode("ascii")
                elif url_val:
                    entry["type"] = "webview" if "WebView" in btype_name else "url"
                    entry["url"] = str(url_val)
                elif copy_val is not None:
                    entry["type"] = "copy"
                    entry["copy_text"] = str(copy_val)
                elif query_val is not None:
                    entry["type"] = "switch_inline"
                    entry["query"] = str(query_val)
                    entry["same_peer"] = bool(
                        getattr(btype, "same_peer", False) if btype is not None else getattr(btn, "same_peer", False)
                    )
                elif "Game" in btype_name:
                    entry["type"] = "game"
                else:
                    entry["type"] = "other"
                btns_out.append(entry)
            if btns_out:
                rows_out.append(btns_out)
        return (rows_out or None), None

    if isinstance(rm, types.ReplyKeyboardMarkup) or cls_name == "ReplyKeyboardMarkup":
        kb_rows: list[list[dict]] = []
        for r_idx, row in enumerate(getattr(rm, "rows", None) or []):
            btns_out = []
            for c_idx, btn in enumerate(getattr(row, "buttons", None) or []):
                text = str(getattr(btn, "text", "") or "")
                btype = getattr(btn, "type", None)
                btype_name = type(btype).__name__ if btype is not None else type(btn).__name__
                url_val = getattr(btype, "url", None) if btype is not None else getattr(btn, "url", None)
                item: dict[str, Any] = {"r": r_idx, "c": c_idx, "text": text, "type": "text"}
                if url_val:
                    item["type"] = "webview"
                    item["url"] = str(url_val)
                elif "Phone" in btype_name:
                    item["type"] = "request_phone"
                elif "Geo" in btype_name:
                    item["type"] = "request_geo"
                elif "Poll" in btype_name:
                    item["type"] = "request_poll"
                btns_out.append(item)
            if btns_out:
                kb_rows.append(btns_out)
        if not kb_rows:
            return None, None
        return None, {
            "hide": False,
            "resize": bool(getattr(rm, "resize", False)),
            "single_use": bool(getattr(rm, "single_use", False)),
            "placeholder": str(getattr(rm, "placeholder", None) or ""),
            "rows": kb_rows,
        }

    if isinstance(rm, types.ReplyKeyboardHide) or cls_name == "ReplyKeyboardHide":
        return None, {"hide": True}

    return None, None


class TgLibrary:
    def __init__(self, api_id: int, api_hash: str, session: str) -> None:
        self.client = TelegramClient(StringSession(session), api_id, api_hash, receive_updates=False)
        self._sources: dict[int, Any] = {}
        self._bot_sources: dict[int, Any] = {}
        self._listed: list[dict] = []
        self._bots_listed: list[dict] = []
        self._listed_at = 0.0
        self._bots_listed_at = 0.0
        self._bot_info_cache: dict[int, dict[str, Any]] = {}
        self._msg_cache: OrderedDict[tuple[int, int], tuple[float, Any]] = OrderedDict()
        self._page_cache: dict[tuple, tuple[float, list[dict]]] = {}
        self._thumb_sem = asyncio.Semaphore(4)
        self._dl_sem = asyncio.Semaphore(3)
        self._lock = asyncio.Lock()

    def _remember_msg(self, source: int, m: Any) -> None:
        mid = getattr(m, "id", None)
        if mid is None:
            return
        try:
            m._tg_src = int(source)
        except Exception:
            pass
        key = (int(source), int(mid))
        self._msg_cache[key] = (time.monotonic(), m)
        self._msg_cache.move_to_end(key)
        while len(self._msg_cache) > 1500:
            self._msg_cache.popitem(last=False)

    def _invalidate_source_pages(self, source: int) -> None:
        src_i = int(source)
        for k in [k for k in self._page_cache if k and k[0] == src_i]:
            self._page_cache.pop(k, None)

    @classmethod
    def from_vault(cls) -> "TgLibrary | None":
        api_id, api_hash = vault.tg_api()  # fixed app credentials
        session = vault.get(vault.TG_USER_SESSION)
        if not session:
            return None
        return cls(int(api_id), api_hash, session)

    async def start(self) -> str:
        await self.client.connect()
        if not await self.client.is_user_authorized():
            raise NotLoggedIn("сессия Telegram недействительна — выполните python max2tg.py tg-login")
        me = await self.client.get_me()
        return " ".join(x for x in (me.first_name, me.last_name) if x) or str(me.id)

    async def close(self) -> None:
        await self.client.disconnect()

    # ------------------------------------------------------------------ sources & bots
    async def _scan_dialogs_locked(self) -> None:
        out = [{"id": SAVED, "title": "Избранное", "kind": "saved"}]
        bots_out: list[dict] = []
        new_sources: dict[int, Any] = dict(self._sources)
        new_sources[SAVED] = "me"
        new_bots: dict[int, Any] = dict(self._bot_sources)
        me_id = await self._me_id()
        async for d in self.client.iter_dialogs(limit=DIALOGS_MAX):
            ent = d.entity
            if isinstance(ent, User):
                if getattr(ent, "deleted", False) or ent.id == me_id:
                    continue
                if getattr(ent, "bot", False):
                    new_bots[ent.id] = ent
                    uname = getattr(ent, "username", None) or ""
                    title = d.name or " ".join(x for x in (getattr(ent, "first_name", None), getattr(ent, "last_name", None)) if x) or uname or "Бот"
                    bots_out.append({
                        "id": ent.id,
                        "title": title,
                        "kind": "bot",
                        "username": uname,
                        "unread": d.unread_count or 0,
                    })
                    continue
                kind = "user"
            elif isinstance(ent, Channel):
                kind = "channel" if ent.broadcast else "group"
            elif isinstance(ent, Chat):
                kind = "group"
            else:
                continue
            new_sources[ent.id] = ent
            out.append({
                "id": ent.id,
                "title": d.name or "чат",
                "kind": kind,
                "username": getattr(ent, "username", None) or "",
                "unread": d.unread_count or 0,
            })
        now = time.monotonic()
        self._sources = new_sources
        self._bot_sources = new_bots
        self._listed, self._listed_at = out, now
        self._bots_listed, self._bots_listed_at = bots_out, now

    async def sources(self) -> list[dict]:
        """«Избранное» + all the account's chats (private, groups, channels), newest activity first."""
        async with self._lock:
            if self._listed and time.monotonic() - self._listed_at < DIALOGS_TTL:
                return self._listed
            await self._scan_dialogs_locked()
            return self._listed

    async def bots(self, query: str | None = None, *, refresh: bool = False) -> list[dict]:
        """All Telegram bot dialogs in the connected account (newest first), plus optional @username lookup."""
        async with self._lock:
            if refresh or not self._bots_listed and time.monotonic() - self._bots_listed_at >= DIALOGS_TTL or (
                time.monotonic() - self._bots_listed_at >= DIALOGS_TTL
            ):
                await self._scan_dialogs_locked()
            items = list(self._bots_listed)

        q_raw = (query or "").strip()
        if not q_raw:
            return items

        q_low = q_raw.lower()
        # Clean @username or https://t.me/username handle for optional direct resolution
        handle = q_raw
        if "t.me/" in handle.lower():
            handle = handle.split("t.me/", 1)[1].split("?", 1)[0].split("/", 1)[0]
        handle = handle.lstrip("@").strip()

        filtered = [
            b for b in items
            if q_low in (b.get("title") or "").lower()
            or (handle and handle.lower() in (b.get("username") or "").lower())
        ]
        # If user typed a valid Telegram bot username not yet in dialogs, resolve via get_entity
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{3,31}", handle) and (
            q_raw.startswith("@") or "t.me/" in q_raw.lower() or handle.lower().endswith("bot")
        ):
            already = any((b.get("username") or "").lower() == handle.lower() for b in filtered)
            if not already:
                try:
                    ent = await self.client.get_entity(handle)
                    if isinstance(ent, User) and getattr(ent, "bot", False) and not getattr(ent, "deleted", False):
                        uname = getattr(ent, "username", None) or handle
                        title = " ".join(
                            x for x in (getattr(ent, "first_name", None), getattr(ent, "last_name", None)) if x
                        ) or uname
                        rec = {"id": ent.id, "title": title, "kind": "bot", "username": uname, "unread": 0}
                        async with self._lock:
                            self._bot_sources[ent.id] = ent
                            if not any(x["id"] == ent.id for x in self._bots_listed):
                                self._bots_listed.insert(0, rec)
                        if not any(x["id"] == ent.id for x in filtered):
                            filtered.insert(0, rec)
                except Exception as exc:  # noqa: BLE001
                    logger.debug("Telegram bot lookup %r failed: %s", handle, exc)
        return filtered

    async def _me_id(self) -> int:
        if not getattr(self, "_mid", None):
            self._mid = (await self.client.get_me()).id
        return self._mid

    async def _entity(self, source: int) -> Any:
        if source in self._sources:
            return self._sources[source]
        if source in self._bot_sources:
            return self._bot_sources[source]
        await self.sources()
        if source in self._sources:
            return self._sources[source]
        if source in self._bot_sources:
            return self._bot_sources[source]
        if hasattr(self.client, "get_entity"):
            try:
                ent = await self.client.get_entity(int(source))
                if ent is not None:
                    if isinstance(ent, User) and getattr(ent, "bot", False):
                        self._bot_sources[int(source)] = ent
                    else:
                        self._sources[int(source)] = ent
                    return ent
            except Exception:  # noqa: BLE001
                pass
        raise KeyError("канал или бот не найден (вы от него отписались?)")

    async def messages(self, source: int, before: int | None = None, after: int | None = None,
                       around: int | None = None, pinned: bool = False, search: str | None = None) -> list[dict]:
        """A page of messages, newest first. before: older than that id; after: newer than that id;
        around: the page that has that message in the middle (jump to a pinned one); pinned: only pinned ones;
        search: only messages containing this text."""
        src_i = int(source)
        cache_key = (src_i, before, after, around, bool(pinned), search or "")
        ttl = 25.0 if pinned else (0.0 if search else 2.5)
        if ttl > 0:
            hit = self._page_cache.get(cache_key)
            if hit is not None and (time.monotonic() - hit[0]) < ttl:
                return [dict(x) for x in hit[1]]
        entity = await self._entity(src_i)
        raw_msgs: list[Any] = []
        if isinstance(self.client, TelegramClient) and hasattr(self.client, "get_messages"):
            if search:
                fetched = await self.client.get_messages(entity, limit=PAGE, search=search, offset_id=before or 0)
            elif pinned:
                fetched = await self.client.get_messages(entity, limit=min(PINNED_MAX, 50), filter=InputMessagesFilterPinned())
            elif after:
                fetched = await self.client.get_messages(entity, limit=PAGE, min_id=after, reverse=True)
            elif around:
                fetched = await self.client.get_messages(entity, limit=PAGE, offset_id=around + PAGE // 2)
            else:
                fetched = await self.client.get_messages(entity, limit=PAGE, offset_id=before or 0)
            raw_msgs = list(fetched or [])
        else:
            if search:
                found = self.client.iter_messages(entity, limit=PAGE, search=search, offset_id=before or 0)
            elif pinned:
                found = self.client.iter_messages(entity, limit=PINNED_MAX, filter=InputMessagesFilterPinned())
            elif after:
                found = self.client.iter_messages(entity, limit=PAGE, min_id=after, reverse=True)
            elif around:
                found = self.client.iter_messages(entity, limit=PAGE, offset_id=around + PAGE // 2)
            else:
                found = self.client.iter_messages(entity, limit=PAGE, offset_id=before or 0)
            raw_msgs = [m async for m in found]
        items: list[dict] = []
        for m in raw_msgs:
            if m is None:
                continue
            self._remember_msg(src_i, m)
            it = self._item(m)
            if it:
                items.append(it)
        if after:
            items.reverse()
        if ttl > 0:
            if len(self._page_cache) > 128:
                self._page_cache.clear()
            self._page_cache[cache_key] = (time.monotonic(), [dict(x) for x in items])
        return items

    @staticmethod
    def _item(m: Any) -> dict | None:
        kind = message_kind(m)
        text = m.message or ""
        inline_buttons, reply_keyboard = extract_tg_buttons(m)
        if not kind and not text and not inline_buttons and not reply_keyboard:
            return None  # service messages, polls, stickers...
        f = getattr(m, "file", None)
        edit_dt = getattr(m, "edit_date", None)
        reply_hdr = getattr(m, "reply_to", None)
        out: dict[str, Any] = {
            "id": m.id, "time": int(m.date.timestamp() * 1000), "text": text, "kind": kind,
            "group": getattr(m, "grouped_id", None),  # Telegram album id (photos/videos sent together); None otherwise
            "duration": getattr(f, "duration", None) if f else None,
            "name": (getattr(f, "name", None) or "") if kind == "file" else "",
            "size": (getattr(f, "size", 0) or 0) if f else 0,
            "thumb": bool(kind in ("photo", "video", "video_note") or (getattr(m, "document", None) and m.document.thumbs)),
            "pinned": bool(getattr(m, "pinned", False)),
            "out": bool(getattr(m, "out", False)),
        }
        if edit_dt is not None and hasattr(edit_dt, "timestamp"):
            out["edit_date"] = int(edit_dt.timestamp() * 1000)
        if reply_hdr is not None and getattr(reply_hdr, "reply_to_msg_id", None):
            out["reply_to"] = int(reply_hdr.reply_to_msg_id)
        if inline_buttons:
            out["inline_buttons"] = inline_buttons
        if reply_keyboard:
            out["reply_keyboard"] = reply_keyboard
        return out

    async def send_to_source(
        self,
        source: int,
        text: str = "",
        files: list[tuple[str, bytes, str]] | None = None,
        reply_to: int | None = None,
    ) -> list[dict]:
        """Send a text message and/or uploaded file(s) to a Telegram bot (or peer) and return serialized sent items."""
        entity = await self._entity(source)
        sent_msgs: list[Any] = []
        clean_text = (text or "").strip()
        file_list = files or []
        if not clean_text and not file_list:
            raise ValueError("пустое сообщение")
        if file_list:
            streams: list[io.BytesIO] = []
            for fname, fbytes, _mime in file_list:
                bio = io.BytesIO(fbytes)
                bio.name = fname or "file.bin"
                streams.append(bio)
            res = await self.client.send_file(
                entity,
                streams[0] if len(streams) == 1 else streams,
                caption=clean_text or None,
                reply_to=reply_to,
            )
            if isinstance(res, list):
                sent_msgs.extend(res)
            elif res is not None:
                sent_msgs.append(res)
        else:
            res = await self.client.send_message(entity, clean_text, reply_to=reply_to)
            if res is not None:
                sent_msgs.append(res)

        # Bump this bot to the top of cached _bots_listed so recent bot order stays fresh
        async with self._lock:
            idx = next((i for i, b in enumerate(self._bots_listed) if b["id"] == int(source)), -1)
            if idx > 0:
                rec = self._bots_listed.pop(idx)
                self._bots_listed.insert(0, rec)

        self._invalidate_source_pages(int(source))
        for m in sent_msgs:
            self._remember_msg(int(source), m)
        items = [it for m in sent_msgs if (it := self._item(m))]
        return items

    async def click_button(
        self,
        source: int,
        msg_id: int,
        row: int = 0,
        col: int = 0,
        data_b64: str | None = None,
        switch_query: str | None = None,
    ) -> dict[str, Any]:
        """Press an inline callback / game / switch_inline button in a Telegram bot chat and fetch updated messages."""
        entity = await self._entity(source)
        ans = None
        if switch_query is not None:
            try:
                await self.client(
                    functions.messages.StartBotRequest(
                        bot=entity,
                        peer=entity,
                        start_param=switch_query or "start",
                    )
                )
            except Exception as exc:  # noqa: BLE001
                logger.info("StartBotRequest failed for bot=%s: %s", source, exc)
        else:
            raw_data: bytes | None = None
            is_game = False
            if data_b64:
                raw_data = base64.b64decode(data_b64)
            else:
                m = await self.message(source, msg_id)
                inline_rows, _ = extract_tg_buttons(m)
                if inline_rows and 0 <= row < len(inline_rows) and 0 <= col < len(inline_rows[row]):
                    btn_meta = inline_rows[row][col]
                    if btn_meta.get("data_b64"):
                        raw_data = base64.b64decode(btn_meta["data_b64"])
                    elif btn_meta.get("type") == "game":
                        is_game = True
            if raw_data is None and not is_game:
                raise ValueError("кнопка не содержит callback-данных")
            req = functions.messages.GetBotCallbackAnswerRequest(
                peer=entity,
                msg_id=int(msg_id),
                data=raw_data,
                game=True if is_game else None,
            )
            try:
                ans = await asyncio.wait_for(self.client(req), timeout=8.5)
            except (BotResponseTimeoutError, asyncio.TimeoutError):
                ans = None

        # Brief settle so fast bots that edit the message or reply right after answerCallbackQuery are captured immediately
        await asyncio.sleep(0.28)
        self._invalidate_source_pages(int(source))
        updated_item = None
        try:
            refreshed = await self.client.get_messages(entity, ids=int(msg_id))
            if refreshed is not None:
                self._remember_msg(int(source), refreshed)
                updated_item = self._item(refreshed)
        except Exception:  # noqa: BLE001
            pass
        recent = await self.messages(source)
        return {
            "ok": True,
            "message": str(getattr(ans, "message", None) or "") if ans is not None else "",
            "alert": bool(getattr(ans, "alert", False)) if ans is not None else False,
            "url": str(getattr(ans, "url", None) or "") if ans is not None else "",
            "updated": updated_item,
            "recent": recent,
        }

    async def bot_info(self, source: int) -> dict[str, Any]:
        """Return bot description and /commands menu for a Telegram bot."""
        src_i = int(source)
        if src_i in self._bot_info_cache:
            return self._bot_info_cache[src_i]
        entity = await self._entity(src_i)
        commands: list[dict[str, str]] = []
        description = ""
        try:
            full = await self.client(functions.users.GetFullUserRequest(entity))
            full_user = getattr(full, "full_user", None)
            binfo = getattr(full_user, "bot_info", None)
            if binfo is not None:
                description = str(getattr(binfo, "description", None) or "")
                for cmd in getattr(binfo, "commands", None) or []:
                    c_name = str(getattr(cmd, "command", None) or "").strip().lstrip("/")
                    if c_name:
                        commands.append({
                            "command": "/" + c_name,
                            "description": str(getattr(cmd, "description", None) or ""),
                        })
        except Exception as exc:  # noqa: BLE001
            logger.debug("GetFullUserRequest failed for bot %s: %s", src_i, exc)
        if not any(c["command"] == "/start" for c in commands):
            commands.insert(0, {"command": "/start", "description": "Запустить / перезапустить бота"})
        info = {"commands": commands, "description": description}
        self._bot_info_cache[src_i] = info
        return info

    async def message(self, source: int, msg_id: int) -> Any:
        src_i, mid_i = int(source), int(msg_id)
        hit = self._msg_cache.get((src_i, mid_i))
        if hit is not None and (time.monotonic() - hit[0]) < 900.0:
            self._msg_cache.move_to_end((src_i, mid_i))
            return hit[1]
        entity = await self._entity(src_i)
        m = await self.client.get_messages(entity, ids=mid_i)
        if m is None:
            raise KeyError("сообщение не найдено")
        self._remember_msg(src_i, m)
        return m

    async def _dl_retry(self, make, tries: int = DL_TRIES, gap: float = DL_GAP):
        """Download with retries — a single GetFileRequest often times out on Telegram's side but succeeds on a
        retry. `make` is a zero-arg factory returning a fresh download coroutine."""
        last = None
        for i in range(tries):
            try:
                return await make()
            except Exception as exc:  # noqa: BLE001 — transient Telegram/network error; retry
                last = exc
                logger.info("Telegram: скачивание не удалось (попытка %d/%d): %s", i + 1, tries, exc)
                if i + 1 < tries:
                    await asyncio.sleep(gap * (i + 1))
        if last:
            raise last
        return None

    async def _photo_fallback(self, m: Any) -> bytes | None:
        """When the full-size photo keeps timing out, download the largest size that WILL come down (smaller sizes
        live on different storage), so the user at least gets the image instead of nothing."""
        sizes = getattr(getattr(m, "photo", None), "sizes", None) or []
        for idx in range(len(sizes) - 1, -1, -1):  # largest available size → smallest
            try:
                data = await self._dl_retry(lambda idx=idx: self.client.download_media(m, file=bytes, thumb=idx), tries=2)
                if data:
                    logger.info("Telegram: полный размер фото таймаутит — отдаю уменьшенный (size #%d)", idx)
                    return data
            except Exception:  # noqa: BLE001
                continue
        return None

    async def download(self, m: Any, source: int | None = None) -> bytes:
        src_id = source if source is not None else getattr(m, "_tg_src", None)
        if src_id is None:
            src_id = getattr(m, "chat_id", None)
        msg_id = getattr(m, "id", None)
        if src_id is not None and msg_id is not None:
            cached = await tg_cache_get(int(src_id), int(msg_id))
            if cached is not None:
                return cached
        size = (m.file.size or 0) if getattr(m, "file", None) else 0
        if size > MEDIA_LIMIT:
            raise ValueError(f"файл {size // 1048576} МБ — слишком большой")
        dl_sem = getattr(self, "_dl_sem", None)
        async def _dl_once():
            coro = self.client.download_media(m, file=bytes)
            if dl_sem is not None:
                async with dl_sem:
                    return await asyncio.wait_for(coro, timeout=60.0)
            return await asyncio.wait_for(coro, timeout=60.0)
        try:
            data = await self._dl_retry(_dl_once)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Telegram не отдал файл после %d попыток: %s", DL_TRIES, exc)
            data = None
        if not data and getattr(m, "photo", None):  # a photo whose full size keeps timing out → a smaller size
            data = await self._photo_fallback(m)
        if not data:
            raise RuntimeError("Не удалось скачать файл из Telegram (сервер Telegram сейчас недоступен) — попробуйте ещё раз")
        if data[:4] == b"RIFF" and data[8:12] == b"WEBP":  # a WEBP image/sticker → convert to a normal readable
            data = await asyncio.to_thread(_webp_to_readable, data)  # photo (JPEG / PNG), so it isn't sent as a tiny sticker
        if src_id is not None and msg_id is not None and data:
            await tg_cache_put(int(src_id), int(msg_id), data, meta=extract_tg_msg_meta(m))
        return data

    @staticmethod
    def _stripped(m: Any) -> bytes | None:
        """The tiny preview EMBEDDED in the message (PhotoStrippedSize, in a photo's sizes or a document's thumbs)
        → expanded to a JPEG LOCALLY, with NO network call. Instant and can't time out."""
        try:
            from telethon import utils as tl_utils
            from telethon.tl.types import PhotoStrippedSize
            pools = []
            if getattr(m, "photo", None):
                pools.append(getattr(m.photo, "sizes", None) or [])
            doc = getattr(m, "document", None)
            if doc is not None:
                pools.append(getattr(doc, "thumbs", None) or [])
            for pool in pools:
                for s in pool:
                    if isinstance(s, PhotoStrippedSize) and getattr(s, "bytes", None):
                        return tl_utils.stripped_photo_to_jpg(s.bytes)
        except Exception as exc:  # noqa: BLE001
            logger.debug("stripped preview failed: %s", exc)
        return None

    async def thumb(self, m: Any) -> bytes | None:
        """A small preview: ONE fast attempt at the real (network) thumbnail — bounded by _thumb_sem and a tight
        timeout so 20+ channel thumbnails never saturate Telethon's single MTProto socket or starve tg_send."""
        thumb_sem = getattr(self, "_thumb_sem", None)
        try:
            idx = (-2 if len(m.photo.sizes) > 1 else -1) if m.photo else -1
            if thumb_sem is not None:
                async with thumb_sem:
                    data = await asyncio.wait_for(self.client.download_media(m, file=bytes, thumb=idx), timeout=8.0)
            else:
                data = await asyncio.wait_for(self.client.download_media(m, file=bytes, thumb=idx), timeout=8.0)
            if data:
                return data
        except Exception as exc:  # noqa: BLE001 — one slow/failed try; use the instant embedded preview below
            logger.info("Telegram: сетевое превью не получено msg=%s: %s", getattr(m, "id", "?"), exc)
        return self._stripped(m)  # instant local fallback (blurry) — only when the network preview didn't come


def login() -> None:
    """Interactive one-time login: python max2tg.py tg-login."""
    api_id, api_hash = vault.tg_api()  # fixed app credentials
    print("Вход в ВАШ аккаунт Telegram — только для чтения каналов в мини-приложении (📚).")
    print("Программа ничего не отправляет от вашего имени. Сессия хранится в Диспетчере учётных данных Windows.\n")

    async def go() -> None:
        client = TelegramClient(StringSession(), int(api_id), api_hash, receive_updates=False)
        await client.connect()
        try:
            phone = input("Номер телефона (в международном формате, например +380671234567): ").strip()
            sent = await client.send_code_request(phone)
            code = input("Код из Telegram: ").strip()
            try:
                await client.sign_in(phone, code, phone_code_hash=sent.phone_code_hash)
            except SessionPasswordNeededError:
                await client.sign_in(password=getpass.getpass("Пароль двухэтапной проверки (ввод скрыт): "))
            me = await client.get_me()
            if not isinstance(me, User) or me.bot:
                raise SystemExit("Это не пользовательский аккаунт.")
            vault.put(vault.TG_USER_SESSION, client.session.save())
            print(f"✅ Вход выполнен: {me.first_name or ''} {me.last_name or ''}".strip())
            print("Перезапустите программу — в мини-приложении появится кнопка 📚.")
        finally:
            await client.disconnect()

    asyncio.run(go())
