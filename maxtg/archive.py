"""
Permanent archive of every MAX conversation of every account, on this computer — so that people can be
reached again even if an account is lost (blocked, logged out, deleted).

Kept: all messages (text and files; voice messages, photos and videos only as a note), edits (with the original
text) and deletions (the text stays), and for every person: MAX user id, name, phone (when MAX shows it),
profile link, and which of your accounts talked to them. ``contacts.csv`` next to the database opens in Excel
even without this program.

Filled two ways: every new message is saved the moment it arrives (``on_frame``), and a sync pass every
SYNC_EVERY catches what was sent from a phone or while the program was off. Old history is fetched once, in
the background, slowly (a global pace of one request per REQUEST_GAP seconds) so the accounts stay calm.
Someone else's channels (news, not people) are not archived.

Writing to someone from another account later: a personal dialog's id is (my id XOR their id), so the saved
user id is enough to open the dialog from any account (unless their privacy allows only contacts — then the
phone number is the way).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import csv
import functools
import json
import logging
import os
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo

from maxtg import store, vault
from maxtg.card import display_name

logger = logging.getLogger(__name__)

SYNC_EVERY = 600.0            # a full check of every account
REQUEST_GAP = 1.2             # seconds between two archive requests to MAX (all accounts together)
HISTORY_PAGE = 100
GONE_STATUSES = ("REMOVED", "LEFT", "CLOSED")  # MAX's own word that a chat is gone
CHAT_PAGES = 50               # chat list pages looked at per account (thousands of chats)
CONTACT_REFRESH = 7 * 86400   # names / phones are re-read weekly
FILE_LIMIT = 50 * 1024 * 1024  # files up to this size are saved to disk

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA temp_store=MEMORY;
CREATE TABLE IF NOT EXISTS accounts (pid INTEGER PRIMARY KEY, name TEXT, me_id INTEGER, folder TEXT);
CREATE TABLE IF NOT EXISTS chats (
  pid INTEGER, chat_id INTEGER, type TEXT, title TEXT, peer_id INTEGER, owner INTEGER,
  newest INTEGER DEFAULT 0,      -- time of the newest saved message
  oldest INTEGER DEFAULT 0,      -- time of the oldest saved message
  complete INTEGER DEFAULT 0,    -- 1: history saved back to the very first message
  avatar_url TEXT, avatar_path TEXT,
  PRIMARY KEY (pid, chat_id));
CREATE TABLE IF NOT EXISTS contacts (
  user_id INTEGER PRIMARY KEY, name TEXT, phone TEXT, link TEXT, about TEXT, updated INTEGER,
  seen INTEGER DEFAULT NULL, in_contacts INTEGER DEFAULT 0,
  avatar_url TEXT, avatar_path TEXT);
CREATE TABLE IF NOT EXISTS contact_accounts (
  user_id INTEGER, pid INTEGER, chat_id INTEGER, last_time INTEGER, PRIMARY KEY (user_id, pid));
CREATE INDEX IF NOT EXISTS contact_accounts_pid ON contact_accounts (pid, last_time DESC);
CREATE INDEX IF NOT EXISTS contact_accounts_last_time ON contact_accounts (last_time DESC, user_id);
CREATE TABLE IF NOT EXISTS messages (
  pid INTEGER, chat_id INTEGER, msg_id TEXT, time INTEGER, sender INTEGER, text TEXT, orig_text TEXT,
  kind TEXT, attaches TEXT, link TEXT, reactions TEXT, edited INTEGER DEFAULT 0, deleted INTEGER DEFAULT 0, saved INTEGER,
  PRIMARY KEY (pid, msg_id));
CREATE INDEX IF NOT EXISTS messages_chat ON messages (pid, chat_id, time);
CREATE INDEX IF NOT EXISTS messages_chat_alive ON messages (pid, chat_id, deleted, time DESC);
CREATE INDEX IF NOT EXISTS messages_pid_time ON messages (pid, time);
CREATE INDEX IF NOT EXISTS messages_time ON messages (time);
CREATE INDEX IF NOT EXISTS messages_central_sync ON messages (COALESCE(saved, time, 0), pid, msg_id);
CREATE INDEX IF NOT EXISTS chats_peer ON chats (peer_id);
CREATE INDEX IF NOT EXISTS chats_pid_type_peer ON chats (pid, type, peer_id);
CREATE INDEX IF NOT EXISTS messages_sender ON messages (sender, time);
CREATE TABLE IF NOT EXISTS files (
  pid INTEGER, msg_id TEXT, idx INTEGER, kind TEXT, name TEXT, path TEXT, size INTEGER,
  PRIMARY KEY (pid, msg_id, idx));
-- MAX chat folders snapshotted while the account is alive, so the archive can still group clients by
-- the folders they were in after the account is blocked (no live tab to read folders from any more).
CREATE TABLE IF NOT EXISTS max_folders (
  pid INTEGER, folder_id TEXT, title TEXT, position INTEGER DEFAULT 0, updated INTEGER,
  PRIMARY KEY (pid, folder_id));
CREATE TABLE IF NOT EXISTS max_folder_chats (
  pid INTEGER, folder_id TEXT, chat_id INTEGER, PRIMARY KEY (pid, folder_id, chat_id));
CREATE INDEX IF NOT EXISTS max_folder_chats_lookup ON max_folder_chats (pid, chat_id);
CREATE TABLE IF NOT EXISTS photo_ocr (
  pid INTEGER, chat_id INTEGER, msg_id TEXT, url TEXT, text TEXT, summary TEXT, created_at INTEGER,
  PRIMARY KEY (pid, msg_id));
CREATE INDEX IF NOT EXISTS photo_ocr_lookup ON photo_ocr (pid, chat_id);
CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
  text, orig_text,
  content='messages',
  content_rowid='rowid',
  tokenize='unicode61 remove_diacritics 2'
);
CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
  INSERT INTO messages_fts(rowid, text, orig_text) VALUES (new.rowid, new.text, new.orig_text);
END;
CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
  INSERT INTO messages_fts(messages_fts, rowid, text, orig_text) VALUES('delete', old.rowid, old.text, old.orig_text);
END;
CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
  INSERT INTO messages_fts(messages_fts, rowid, text, orig_text) VALUES('delete', old.rowid, old.text, old.orig_text);
  INSERT INTO messages_fts(rowid, text, orig_text) VALUES (new.rowid, new.text, new.orig_text);
END;
CREATE TABLE IF NOT EXISTS deleted_folders (folder TEXT PRIMARY KEY, deleted_at INTEGER);
"""


def compress_avatar(data: bytes, size: int = 64, quality: int = 55) -> bytes | None:
    """Compress and resize an avatar image into a tiny low-quality JPEG thumbnail (~1.5-3 KB) for permanent archive storage."""
    if not data:
        return None
    try:
        import io
        from PIL import Image, ImageOps

        with Image.open(io.BytesIO(data)) as img:
            img = ImageOps.exif_transpose(img)
            if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
                bg = Image.new("RGB", img.size, (30, 35, 48))
                rgba = img.convert("RGBA")
                bg.paste(rgba, mask=rgba.split()[3])
                img = bg
            elif img.mode != "RGB":
                img = img.convert("RGB")
            w, h = img.size
            if w > 0 and h > 0 and w != h:
                side = min(w, h)
                left = (w - side) // 2
                top = (h - side) // 2
                img = img.crop((left, top, left + side, top + side))
            if img.size != (size, size):
                resample = getattr(getattr(Image, "Resampling", Image), "LANCZOS", Image.BICUBIC)
                img = img.resize((size, size), resample)
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            return buf.getvalue()
    except Exception:
        if len(data) <= 16384 and data.startswith((b"\xff\xd8\xff", b"\x89PNG", b"GIF8", b"RIFF")):
            return data
        return None


def _kind(attaches: list[dict]) -> str:
    kinds = []
    for a in attaches:
        t = a.get("_type")
        if t == "VIDEO" and a.get("videoType") == 1:
            kinds.append("кружок")
        else:
            kinds.append({"PHOTO": "фото", "VIDEO": "видео", "AUDIO": "голосовое", "FILE": "файл", "STICKER": "стикер",
                          "CONTACT": "контакт", "CALL": "звонок", "POLL": "опрос", "SHARE": "ссылка",
                          "CONTROL": "служебное"}.get(t or "", (t or "").lower()))
    return ", ".join(k for k in kinds if k)


def format_kind_label(kind_str: str | None, attaches_raw: Any = None) -> str:
    """Format an archived attachment kind into a clear human-readable Russian label with icon."""
    raw_list: list[dict] = []
    if isinstance(attaches_raw, list):
        raw_list = [a for a in attaches_raw if isinstance(a, dict)]
    elif isinstance(attaches_raw, str) and attaches_raw.strip():
        try:
            parsed = json.loads(attaches_raw)
            if isinstance(parsed, list):
                raw_list = [a for a in parsed if isinstance(a, dict)]
        except Exception:
            raw_list = []

    def _fmt_dur(d: Any) -> str:
        try:
            val = float(d)
            if val <= 0:
                return ""
            if val > 1000:  # ms -> sec
                val = val / 1000.0
            sec = max(1, int(round(val)))
            return f"{sec // 60}:{sec % 60:02d}"
        except Exception:
            return ""

    parts: list[str] = []
    for a in raw_list:
        t = a.get("_type") or ""
        dur = _fmt_dur(a.get("duration"))
        dur_suffix = f" ({dur})" if dur else ""
        if t == "VIDEO" and a.get("videoType") == 1:
            parts.append(f"📹 Кружок (видеосообщение){dur_suffix}")
        elif t == "AUDIO":
            parts.append(f"🎤 Голосовое сообщение{dur_suffix}")
        elif t == "PHOTO":
            if a.get("is_sticker"):
                parts.append("🎭 Стикер")
            else:
                parts.append("📷 Фото")
        elif t == "VIDEO":
            parts.append(f"🎬 Видео{dur_suffix}")
        elif t == "FILE":
            nm = (a.get("name") or "").strip()
            parts.append(f"📄 Файл: {nm}" if nm else "📄 Файл")
        elif t == "STICKER":
            parts.append("🎭 Стикер")
        elif t == "CALL":
            parts.append("📞 Звонок")
        elif t == "CONTACT":
            nm = " ".join(x for x in (a.get("firstName"), a.get("lastName")) if x).strip()
            parts.append(f"👤 Контакт: {nm}" if nm else "👤 Контакт")
        elif t == "POLL":
            parts.append("📊 Опрос")
        elif t == "SHARE":
            parts.append("🔗 Ссылка")
    if parts:
        return ", ".join(parts)

    k_map = {
        "кружок": "📹 Кружок (видеосообщение)",
        "голосовое": "🎤 Голосовое сообщение",
        "фото": "📷 Фото",
        "видео": "🎬 Видео",
        "файл": "📄 Файл",
        "стикер": "🎭 Стикер",
        "звонок": "📞 Звонок",
        "контакт": "👤 Контакт",
        "опрос": "📊 Опрос",
        "ссылка": "🔗 Ссылка",
        "служебное": "ℹ️ Служебное сообщение",
    }
    raw_kinds = [x.strip() for x in (kind_str or "").split(",") if x.strip()]
    if raw_kinds:
        return ", ".join(k_map.get(rk.lower(), f"📎 {rk}") for rk in raw_kinds)
    return ""


def _slim(a: dict) -> dict:
    """What is worth keeping about an attachment. `videoId`/`fileId`/`audioId` are stable ids the media endpoint
    re-resolves to a fresh download link, so archived video/file/voice stay playable while the message is still in
    MAX. Photos have no such id — they live only at `baseUrl` (a signed link), so we keep it: a RECENTLY archived
    photo still in the chat renders from it; an old one whose token expired falls back to a typed media note."""
    keep = ("_type", "name", "size", "duration", "videoType", "fileId", "videoId", "audioId", "stickerId", "token",
            "firstName", "lastName", "contactId", "title", "url", "event", "hangupType", "callType", "baseUrl",
            "thumbnail", "width", "height", "callbackId", "keyboard")
    out = {k: a[k] for k in keep if k in a and a[k] not in (None, "")}
    if out.get("_type") in ("AUDIO", "PHOTO", "VIDEO"):
        out.pop("url", None)  # the temporary signed download link expires; photos keep the (also signed) baseUrl
    return out


EXCLUDED_LEAD_DIALOG_TITLES: frozenset[str] = frozenset({
    "избранное",
    "saved messages",
    "безопасность",
    "служба безопасности",
    "безопасность max",
    "уведомления",
    "системные уведомления",
})


def is_excluded_lead_dialog_title(title: str | None) -> bool:
    """Return True if a dialog title/contact name belongs to Избранное or MAX Безопасность/system notifications."""
    if not title:
        return False
    norm = " ".join(str(title).strip().lower().split())
    return norm in EXCLUDED_LEAD_DIALOG_TITLES


class Archive:
    def __init__(self, root: Path | None = None, *, read_only_init: bool = False) -> None:
        self.root = root or (store.DATA_DIR / "archive")
        self.root.mkdir(parents=True, exist_ok=True)
        self.avatars = self.root / "avatars"
        self.avatars.mkdir(parents=True, exist_ok=True)
        self._read_only_init = bool(read_only_init and (self.root / "archive.db").is_file())
        self._tls = threading.local()  # per-thread read-only connections (see _r) so reads never block on the writer
        self._ro_lock = threading.Lock()
        self._ro_conns: set[sqlite3.Connection] = set()
        self._ro_gen = 0
        self._accounts_gen = 0
        self._last_full_heal_mono = time.monotonic()
        self._write_lock = threading.RLock()
        self._write_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="archive-writer")
        self.db = sqlite3.connect(self.root / "archive.db", timeout=60.0, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("ulower", 1, lambda s: str(s).lower() if s is not None else "")
        self.db.execute("PRAGMA busy_timeout=60000")  # wait up to 60s for a lock instead of erroring
        if self._read_only_init:
            self.db.execute("PRAGMA query_only=1")
            self.db.execute("PRAGMA cache_size=-8000")
            self.db.execute("PRAGMA temp_store=MEMORY")
            return
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA cache_size=-32000")  # 32 MB writer page cache
        self.db.execute("PRAGMA mmap_size=67108864")  # 64 MB memory-mapped I/O (bounded RSS)
        self.db.execute("PRAGMA temp_store=MEMORY")
        self.db.execute("PRAGMA wal_autocheckpoint=1000")
        self.db.executescript(SCHEMA)
        have = {r[1] for r in self.db.execute("PRAGMA table_info(chats)")}
        for col, decl in (("status", "TEXT"), ("seen", "INTEGER DEFAULT 0"), ("gone", "INTEGER DEFAULT 0"),
                          ("gone_notified", "INTEGER DEFAULT 0"), ("cleared", "INTEGER DEFAULT 0"),
                          ("cleared_notified", "INTEGER DEFAULT 0"),
                          ("avatar_url", "TEXT"), ("avatar_path", "TEXT")):
            if col not in have:  # archives made before chats could be marked deleted / have cached avatars
                self.db.execute(f"ALTER TABLE chats ADD COLUMN {col} {decl}")
                if col == "gone_notified":  # don't spam Telegram about chats that were already gone before this version
                    self.db.execute("UPDATE chats SET gone_notified=1 WHERE gone>0")
        have_c = {r[1] for r in self.db.execute("PRAGMA table_info(contacts)")}
        for col, decl in (("seen", "INTEGER DEFAULT NULL"), ("in_contacts", "INTEGER DEFAULT 0"),
                          ("avatar_url", "TEXT"), ("avatar_path", "TEXT")):
            if col not in have_c:
                self.db.execute(f"ALTER TABLE contacts ADD COLUMN {col} {decl}")
        have_a = {r[1] for r in self.db.execute("PRAGMA table_info(accounts)")}
        if "folder" not in have_a:
            self.db.execute("ALTER TABLE accounts ADD COLUMN folder TEXT")
        have_m = {r[1] for r in self.db.execute("PRAGMA table_info(messages)")}
        if "reactions" not in have_m:
            self.db.execute("ALTER TABLE messages ADD COLUMN reactions TEXT")
        try:
            # Mark any legacy archived bot dialogs (@*bot in link or about) as type='BOT' so cold startup never surfaces bots
            self.db.execute(
                "UPDATE chats SET type='BOT', owner=0 WHERE type='DIALOG' AND peer_id IN ("
                "SELECT user_id FROM contacts WHERE "
                "(link IS NOT NULL AND LOWER(TRIM(link)) LIKE '%bot') "
                "OR (about IS NOT NULL AND LOWER(TRIM(about)) LIKE '@%bot'))"
            )
        except Exception:
            pass
        # Composite covering indexes for frequent People / Lost / History / Account-Chats lookups
        self.db.executescript("""
            CREATE INDEX IF NOT EXISTS chats_peer_type_pid ON chats (peer_id, type, pid, gone);
            CREATE INDEX IF NOT EXISTS chats_pid_type_peer ON chats (pid, type, peer_id, chat_id);
            CREATE INDEX IF NOT EXISTS messages_chat_live ON messages (pid, chat_id, deleted, time DESC);
            CREATE INDEX IF NOT EXISTS contact_accounts_user_time ON contact_accounts (user_id, last_time DESC, pid, chat_id);
        """)
        # Self-heal DIALOG chats where peer_id was NULL/0 and backfill any missing contact_accounts / contacts rows
        try:
            with self._write_lock, self.transaction():
                self._heal_dialog_contact_links()
        except Exception:
            logger.debug("архив: ошибка миграции peer_id / contact_accounts", exc_info=True)
        try:
            self.db.execute("DELETE FROM photo_ocr WHERE text = '' OR text = '(текст на фото не обнаружен)'")
        except Exception:
            pass
        # Ensure FTS5 is populated if migrating an existing archive
        try:
            has_fts = self.db.execute("SELECT 1 FROM messages_fts LIMIT 1").fetchone()
            if not has_fts and self.db.execute("SELECT 1 FROM messages LIMIT 1").fetchone():
                self.db.execute("INSERT INTO messages_fts(messages_fts) VALUES('rebuild')")
        except Exception:
            pass
        try:
            u_ver = (self.db.execute("PRAGMA user_version").fetchone() or [0])[0]
            if u_ver < 2039:
                self.db.execute("UPDATE chats SET cleared=0, cleared_notified=0 WHERE cleared >= 1793280000000")
                self.db.execute("UPDATE chats SET gone_notified=1 WHERE gone > 0")
                self.db.execute("PRAGMA user_version = 2039")
        except Exception:
            pass
        try:
            self.db.execute("PRAGMA analysis_limit = 400")
            self.db.execute("PRAGMA optimize")
        except Exception:
            pass
        with contextlib.suppress(Exception):
            self.db.commit()

    def _heal_dialog_contact_links(self) -> None:
        """Non-destructively self-heal DIALOG `peer_id` (via XOR `chat_id ^ me_id`), missing `contact_accounts`
        rows, and missing `contacts` rows so no archived dialog lead is ever invisible in Archive views."""
        missing = self.db.execute(
            """SELECT ch.pid, ch.chat_id, a.me_id
               FROM chats ch JOIN accounts a ON a.pid = ch.pid
               WHERE ch.type = 'DIALOG' AND ch.chat_id > 0
                 AND (ch.peer_id IS NULL OR ch.peer_id = 0)
                 AND a.me_id IS NOT NULL"""
        ).fetchall()
        if missing:
            for r in missing:
                peer = int(r["chat_id"])
                if peer > 0:
                    self.db.execute(
                        "UPDATE chats SET peer_id=? WHERE pid=? AND chat_id=?",
                        (peer, r["pid"], r["chat_id"]),
                    )
            logger.info("архив: восстановлен peer_id для %d диалогов", len(missing))

        self.db.execute(
            """INSERT INTO contact_accounts (user_id, pid, chat_id, last_time)
               SELECT ch.peer_id,
                      ch.pid,
                      MAX(ch.chat_id),
                      MAX(COALESCE(
                          NULLIF(ch.newest, 0),
                          (SELECT MAX(m.time) FROM messages m WHERE m.pid=ch.pid AND m.chat_id=ch.chat_id AND m.deleted=0),
                          0
                      ))
               FROM chats ch
               LEFT JOIN accounts a ON a.pid = ch.pid
               WHERE ch.type = 'DIALOG'
                 AND ch.chat_id > 0
                 AND ch.peer_id IS NOT NULL
                 AND ch.peer_id > 0
                 AND ch.peer_id != 543835
                 AND (a.me_id IS NULL OR (ch.peer_id != a.me_id AND ch.chat_id != a.me_id))
                 AND (ch.title IS NULL OR ulower(TRIM(ch.title)) NOT IN ('избранное', 'безопасность', 'saved messages'))
                 AND (
                     COALESCE(ch.newest, 0) > 0
                     OR EXISTS (SELECT 1 FROM messages m2 WHERE m2.pid=ch.pid AND m2.chat_id=ch.chat_id)
                     OR EXISTS (SELECT 1 FROM contacts c2 WHERE c2.user_id=ch.peer_id)
                 )
                 AND NOT EXISTS (
                     SELECT 1 FROM contact_accounts ca0 WHERE ca0.user_id=ch.peer_id AND ca0.pid=ch.pid
                 )
               GROUP BY ch.peer_id, ch.pid
               ON CONFLICT(user_id, pid) DO UPDATE SET
                 last_time=MAX(COALESCE(contact_accounts.last_time, 0), COALESCE(excluded.last_time, 0)),
                 chat_id=CASE WHEN COALESCE(contact_accounts.chat_id, 0)=0 THEN excluded.chat_id ELSE contact_accounts.chat_id END"""
        )

        self.db.execute(
            """INSERT OR IGNORE INTO contacts (user_id, name, updated)
               SELECT ca.user_id,
                      COALESCE(
                          (SELECT ch2.title FROM chats ch2
                           WHERE ch2.peer_id=ca.user_id AND ch2.title IS NOT NULL AND TRIM(ch2.title) != ''
                             AND ch2.title NOT LIKE 'чат %'
                           ORDER BY COALESCE(ch2.seen, 0) DESC, COALESCE(ch2.newest, 0) DESC LIMIT 1),
                          'id ' || ca.user_id
                      ),
                      0
               FROM (SELECT DISTINCT user_id FROM contact_accounts WHERE user_id IS NOT NULL AND user_id > 0 AND user_id != 543835) ca
               WHERE NOT EXISTS (SELECT 1 FROM contacts c WHERE c.user_id=ca.user_id)"""
        )
        self._maybe_commit()
        with contextlib.suppress(Exception):
            self._revert_false_structural_vklad_placeholders()
        with contextlib.suppress(Exception):
            self.heal_placeholder_accounts()
        self._last_full_heal_mono = time.monotonic()
        self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1

    def _heal_pids_dialog_contact_links(self, pids: set[int]) -> None:
        """Fast O(batch) variant of `_heal_dialog_contact_links` scoped strictly to `pids` touched in an ingested batch
        (uses primary/composite `(pid, ...)` indexes instead of scanning all 170+ historical accounts)."""
        clean_pids = sorted({int(p) for p in pids if p is not None})
        if not clean_pids:
            return
        for idx in range(0, len(clean_pids), 300):
            chunk = tuple(clean_pids[idx:idx + 300])
            ph = ",".join("?" * len(chunk))
            missing = self.db.execute(
                f"""SELECT ch.pid, ch.chat_id, a.me_id
                    FROM chats ch JOIN accounts a ON a.pid = ch.pid
                    WHERE ch.pid IN ({ph}) AND ch.type = 'DIALOG' AND ch.chat_id > 0
                      AND (ch.peer_id IS NULL OR ch.peer_id = 0)
                      AND a.me_id IS NOT NULL""",
                chunk,
            ).fetchall()
            if missing:
                for r in missing:
                    peer = int(r["chat_id"])
                    if peer > 0:
                        self.db.execute(
                            "UPDATE chats SET peer_id=? WHERE pid=? AND chat_id=?",
                            (peer, r["pid"], r["chat_id"]),
                        )

            self.db.execute(
                f"""INSERT INTO contact_accounts (user_id, pid, chat_id, last_time)
                    SELECT ch.peer_id,
                           ch.pid,
                           MAX(ch.chat_id),
                           MAX(COALESCE(
                               NULLIF(ch.newest, 0),
                               (SELECT MAX(m.time) FROM messages m WHERE m.pid=ch.pid AND m.chat_id=ch.chat_id AND m.deleted=0),
                               0
                           ))
                    FROM chats ch
                    LEFT JOIN accounts a ON a.pid = ch.pid
                    WHERE ch.pid IN ({ph})
                      AND ch.type = 'DIALOG'
                      AND ch.chat_id > 0
                      AND ch.peer_id IS NOT NULL
                      AND ch.peer_id > 0
                      AND ch.peer_id != 543835
                      AND (a.me_id IS NULL OR (ch.peer_id != a.me_id AND ch.chat_id != a.me_id))
                      AND (
                          ch.title IS NULL
                          OR TRIM(ch.title) NOT IN (
                              'Избранное', 'избранное', 'ИЗБРАННОЕ',
                              'Безопасность', 'безопасность', 'БЕЗОПАСНОСТЬ',
                              'Saved Messages', 'saved messages', 'Saved messages'
                          )
                      )
                      AND (
                          COALESCE(ch.newest, 0) > 0
                          OR EXISTS (SELECT 1 FROM messages m2 WHERE m2.pid=ch.pid AND m2.chat_id=ch.chat_id)
                          OR EXISTS (SELECT 1 FROM contacts c2 WHERE c2.user_id=ch.peer_id)
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM contact_accounts ca0 WHERE ca0.user_id=ch.peer_id AND ca0.pid=ch.pid
                      )
                    GROUP BY ch.peer_id, ch.pid
                    ON CONFLICT(user_id, pid) DO UPDATE SET
                      last_time=MAX(COALESCE(contact_accounts.last_time, 0), COALESCE(excluded.last_time, 0)),
                      chat_id=CASE WHEN COALESCE(contact_accounts.chat_id, 0)=0 THEN excluded.chat_id ELSE contact_accounts.chat_id END""",
                chunk,
            )

            self.db.execute(
                f"""INSERT OR IGNORE INTO contacts (user_id, name, updated)
                    SELECT ca.user_id,
                           COALESCE(
                               (SELECT ch2.title FROM chats ch2
                                WHERE ch2.peer_id=ca.user_id AND ch2.title IS NOT NULL AND TRIM(ch2.title) != ''
                                  AND ch2.title NOT LIKE 'чат %'
                                ORDER BY COALESCE(ch2.seen, 0) DESC, COALESCE(ch2.newest, 0) DESC LIMIT 1),
                               'id ' || ca.user_id
                           ),
                           0
                    FROM (
                        SELECT DISTINCT user_id FROM contact_accounts
                        WHERE pid IN ({ph}) AND user_id IS NOT NULL AND user_id > 0 AND user_id != 543835
                    ) ca
                    WHERE NOT EXISTS (SELECT 1 FROM contacts c WHERE c.user_id=ca.user_id)""",
                chunk,
            )
        self._maybe_commit()

    async def run_write(self, fn: Any, /, *args: Any, **kwargs: Any) -> Any:
        """Run a write operation on the dedicated 1-thread writer executor so SQLite `_write_lock` contention
        never occupies Python's shared `asyncio.to_thread` read pool or stalls the main event loop."""
        ex = getattr(self, "_write_executor", None)
        call = functools.partial(fn, *args, **kwargs) if (args or kwargs) else fn
        if ex is None or getattr(ex, "_shutdown", False):
            return await asyncio.to_thread(call)
        return await asyncio.get_running_loop().run_in_executor(ex, call)

    def close(self) -> None:
        ex = getattr(self, "_write_executor", None)
        if ex is not None:
            with contextlib.suppress(Exception):
                ex.shutdown(wait=True)
        with self._ro_lock:
            self._ro_gen += 1
            ro_list = list(self._ro_conns)
            self._ro_conns.clear()
        for r_db in ro_list:
            try:
                r_db.close()
            except Exception:
                pass
        self._tls.db = None
        with self._write_lock:
            if not getattr(self, "_read_only_init", False):
                try:
                    self.db.execute("PRAGMA analysis_limit = 400")
                    self.db.execute("PRAGMA optimize")
                except Exception:
                    pass
            self.db.close()

    def _maybe_commit(self) -> None:
        if getattr(self._tls, "tx_depth", 0) == 0:
            for attempt in range(25):
                try:
                    self.db.commit()
                    return
                except sqlite3.OperationalError as exc:
                    msg = str(exc).lower()
                    if ("locked" in msg or "busy" in msg) and attempt < 24:
                        time.sleep(0.12 * min(attempt + 1, 10))
                        continue
                    raise

    @contextlib.contextmanager
    def transaction(self):
        """Batch multiple operations into a single atomic transaction.
        Nested calls to transaction() are safe (only the outermost commits).
        When inside transaction(), commit calls inside Archive methods are suppressed
        until the context exits. Automatically retries transient cross-process WAL lock contention.
        """
        with self._write_lock:
            depth = getattr(self._tls, "tx_depth", 0)
            self._tls.tx_depth = depth + 1
            if depth == 0:
                if self.db.in_transaction:
                    try:
                        self.db.commit()
                    except sqlite3.OperationalError:
                        with contextlib.suppress(Exception):
                            self.db.rollback()
                for attempt in range(30):
                    try:
                        self.db.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as exc:
                        msg = str(exc).lower()
                        if ("locked" in msg or "busy" in msg) and attempt < 29:
                            with contextlib.suppress(Exception):
                                if self.db.in_transaction:
                                    self.db.rollback()
                            time.sleep(0.15 * min(attempt + 1, 10))
                            continue
                        self._tls.tx_depth = depth
                        raise
            try:
                yield self
                if depth == 0:
                    for attempt in range(25):
                        try:
                            self.db.commit()
                            break
                        except sqlite3.OperationalError as exc:
                            msg = str(exc).lower()
                            if ("locked" in msg or "busy" in msg) and attempt < 24:
                                time.sleep(0.12 * min(attempt + 1, 10))
                                continue
                            raise
            except BaseException:
                if depth == 0:
                    try:
                        self.db.rollback()
                    except Exception:
                        pass
                raise
            finally:
                self._tls.tx_depth = depth

    def checkpoint(self, mode: str = "PASSIVE") -> tuple[int, int, int]:
        """Perform a WAL checkpoint.
        mode can be PASSIVE, FULL, RESTART, or TRUNCATE.
        Returns (busy, log_pages, checkpointed_pages)."""
        try:
            with self._write_lock:
                cur = self.db.execute(f"PRAGMA wal_checkpoint({mode})")
                row = cur.fetchone()
                if row:
                    return (int(row[0]), int(row[1]), int(row[2]))
        except Exception as e:
            logger.warning("[ARCHIVE] WAL checkpoint (%s) failed: %s", mode, e)
        return (-1, -1, -1)

    def _r(self) -> sqlite3.Connection:
        """A per-thread READ-ONLY connection. Reads run on asyncio.to_thread pool threads; giving each its own
        connection lets WAL serve them concurrently and, crucially, WITHOUT waiting on the writer (which holds
        self.db while it ingests messages from every account) — that write-vs-read contention was the archive's
        latency tail. Writers keep using self.db."""
        db = getattr(self._tls, "db", None)
        if db is None or getattr(self._tls, "gen", -1) != self._ro_gen:
            db = sqlite3.connect(self.root / "archive.db", timeout=60.0, check_same_thread=False)
            db.row_factory = sqlite3.Row
            db.create_function("ulower", 1, lambda s: str(s).lower() if s is not None else "")
            db.execute("PRAGMA busy_timeout=60000")
            db.execute("PRAGMA query_only=1")  # guard: this connection can never write
            db.execute("PRAGMA cache_size=-8000")  # 8 MB per reader thread so 20+ pool threads don't bloat RSS to 1.6 GB
            db.execute("PRAGMA mmap_size=33554432")  # 32 MB mmap cap per reader connection
            db.execute("PRAGMA temp_store=MEMORY")
            with self._ro_lock:
                self._ro_conns.add(db)
                self._tls.gen = self._ro_gen
            self._tls.db = db
        return db

    # ------------------------------------------------------------------ writing
    @staticmethod
    def _is_placeholder_account_name(name: Any, pid: Any = None) -> bool:
        s = str(name or "").strip()
        if not s or s.isdigit() or s.lower().startswith("профиль "):
            return True
        return pid is not None and s == str(pid)

    def account(self, pid: int, name: str, me_id: int | None = None, folder: str | None = None) -> None:
        norm_folder = (folder or "").strip() if folder is not None else None
        if norm_folder == "Без папки":
            norm_folder = ""
        is_ph_new = self._is_placeholder_account_name(name, pid)
        with self._write_lock:
            existing = self.db.execute("SELECT name, me_id, folder FROM accounts WHERE pid=?", (pid,)).fetchone()
            if existing:
                ex_name = str(existing["name"] or "").strip()
                ex_folder = (existing["folder"] or "").strip()
                is_ph_ex = self._is_placeholder_account_name(ex_name, pid)
                norm_fl_low = (norm_folder or "").lower()
                is_rework_folder = bool(norm_fl_low and ("переделк" in norm_fl_low or "слет" in norm_fl_low or "слёт" in norm_fl_low))
                ex_has_vklad = "вклад" in ex_name.lower() or "vklad" in ex_name.lower()
                new_has_vklad = "вклад" in str(name or "").lower() or "vklad" in str(name or "").lower()

                if is_ph_new and not is_ph_ex:
                    new_name = existing["name"]
                elif ex_has_vklad and not new_has_vklad and is_rework_folder:
                    new_name = existing["name"]
                else:
                    new_name = name if (name and str(name).strip()) else (existing["name"] or name)

                new_me = me_id if me_id is not None else existing["me_id"]
                ex_is_rework = "переделк" in ex_folder.lower() or "слет" in ex_folder.lower()
                if is_rework_folder and ex_folder and ex_folder != "Без папки" and not ex_is_rework:
                    new_folder = existing["folder"]
                elif norm_folder:
                    new_folder = norm_folder
                elif ex_folder and ex_folder != "Без папки":
                    new_folder = existing["folder"]
                else:
                    new_folder = folder if folder is not None else existing["folder"]
                self.db.execute(
                    "UPDATE accounts SET name=?, me_id=?, folder=? WHERE pid=?",
                    (new_name, new_me, new_folder, pid),
                )
            else:
                ins_folder = norm_folder if norm_folder else (None if folder == "Без папки" else folder)
                self.db.execute(
                    "INSERT INTO accounts (pid, name, me_id, folder) VALUES (?, ?, ?, ?)",
                    (pid, name, me_id, ins_folder),
                )
            self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1
            self._maybe_commit()

    def save_folders(self, pid: int, folders: list[dict], *, allow_empty: bool = False) -> None:
        """Snapshot an account's MAX chat folders while it is alive, so clients stay grouped by folder in the
        archive after the account is blocked. `folders`: [{"id", "title", "include": [chat_id, ...]}], already
        the hand-made («list») folders in display order. An EMPTY list is ignored unless `allow_empty=True`
        (when MAX explicitly confirmed `all.chat.folder` exists and all custom folders were deleted)."""
        folders = [f for f in (folders or []) if f.get("id")]
        if not folders and not allow_empty:
            return
        sig_cache = getattr(self, "_saved_folders_sig", None)
        if sig_cache is None:
            sig_cache = self._saved_folders_sig = {}
        pid_int = int(pid)
        sig = tuple(
            (str(f["id"]), str(f.get("title") or "Папка"), tuple(int(c) for c in (f.get("include") or []) if c is not None))
            for f in folders
        )
        if sig_cache.get(pid_int) == sig:
            return
        now = int(time.time() * 1000)
        with self._write_lock, self.transaction():
            self.db.execute("DELETE FROM max_folders WHERE pid=?", (pid_int,))
            self.db.execute("DELETE FROM max_folder_chats WHERE pid=?", (pid_int,))
            for pos, f in enumerate(folders):
                fid = str(f["id"])
                self.db.execute(
                    "INSERT OR REPLACE INTO max_folders (pid, folder_id, title, position, updated) VALUES (?, ?, ?, ?, ?)",
                    (pid_int, fid, (f.get("title") or "Папка"), pos, now),
                )
                rows = [(pid_int, fid, int(c)) for c in (f.get("include") or []) if c is not None]
                if rows:
                    self.db.executemany(
                        "INSERT OR IGNORE INTO max_folder_chats (pid, folder_id, chat_id) VALUES (?, ?, ?)",
                        rows,
                    )
            sig_cache[pid_int] = sig

    def folders_for(self, pid: int) -> list[dict]:
        """The account's snapshotted MAX folders, each with how many archived clients it holds — for the archive
        drill-down. Plus a synthetic «Без папки» bucket for dialogs that were in no folder."""
        rdb = self._r()
        del_set = self.deleted_folders_set()
        raw_out = [dict(r) for r in rdb.execute(
            "SELECT mf.folder_id AS id, mf.title AS title, mf.position AS position, "
            "(SELECT COUNT(DISTINCT ch.peer_id) FROM max_folder_chats mfc "
            " JOIN chats ch ON ch.pid=mfc.pid AND ch.chat_id=mfc.chat_id "
            " WHERE mfc.pid=mf.pid AND mfc.folder_id=mf.folder_id AND ch.type='DIALOG' AND ch.peer_id IS NOT NULL) AS people "
            "FROM max_folders mf WHERE mf.pid=? ORDER BY mf.position, mf.title", (pid,))]
        out = [
            f for f in raw_out
            if (f.get("title") or "").strip().lower() not in del_set
            and (f.get("title") or "").strip().lower() != "channels"
        ]
        if not out:
            return []
        none_people = (rdb.execute(
            "SELECT COUNT(DISTINCT ch.peer_id) FROM chats ch "
            "WHERE ch.pid=? AND ch.type='DIALOG' AND ch.peer_id IS NOT NULL "
            "AND NOT EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ch.pid AND mfc.chat_id=ch.chat_id)",
            (pid,)).fetchone() or [0])[0]
        if none_people:
            out.append({"id": "__none__", "title": "Без папки", "position": 10_000, "people": none_people})
        return out

    def _matching_folder_titles(self, title: str) -> list[str]:
        target = (title or "").strip().lower()
        if not target:
            return []
        rows = self._r().execute("SELECT DISTINCT title FROM max_folders WHERE title IS NOT NULL").fetchall()
        return [r[0] for r in rows if (r[0] or "").strip().lower() == target]

    def global_max_folders(self, pids: set[int] | None = None, only_lost: bool = False,
                           online_pids: set[int] | None = None) -> list[dict]:
        """Cross-account MAX folders merged case-insensitively by title (e.g. «ВКЛАД», «В работе»),
        each with total unique clients (`people`) and number of accounts (`accounts`)."""
        if pids is not None and not pids:
            return []
        rdb = self._r()
        del_set = self.deleted_folders_set()
        conds = ["ch.type='DIALOG'", "ch.peer_id IS NOT NULL", "mf.title IS NOT NULL"]
        if pids is not None:
            conds.append(f"mf.pid IN ({','.join(str(int(x)) for x in pids)})")
        if only_lost and online_pids is not None:
            conds.append(self._lost_sql("ch.peer_id", online_pids, allowed_pids=pids))
        where = " AND ".join(conds)
        rows = rdb.execute(
            "SELECT mf.title AS title, mf.position AS pos, mf.pid AS pid, ch.peer_id AS peer_id "
            "FROM max_folders mf "
            "JOIN max_folder_chats mfc ON mfc.pid=mf.pid AND mfc.folder_id=mf.folder_id "
            "JOIN chats ch ON ch.pid=mfc.pid AND ch.chat_id=mfc.chat_id "
            f"WHERE {where}"
        ).fetchall()
        buckets: dict[str, dict] = {}
        for r in rows:
            raw_t = (r["title"] or "").strip()
            if not raw_t:
                continue
            key = raw_t.lower()
            if key in del_set or key == "channels":
                continue
            b = buckets.get(key)
            if b is None:
                b = {"id": raw_t, "title": raw_t, "pos": int(r["pos"] or 0), "peers": set(), "pids": set()}
                buckets[key] = b
            else:
                if int(r["pos"] or 0) < b["pos"]:
                    b["pos"] = int(r["pos"] or 0)
            b["peers"].add(int(r["peer_id"]))
            b["pids"].add(int(r["pid"]))
        out = [
            {
                "id": b["id"],
                "title": b["title"],
                "position": b["pos"],
                "people": len(b["peers"]),
                "accounts": len(b["pids"]),
            }
            for b in buckets.values()
            if b["peers"]
        ]
        out.sort(key=lambda x: (-x["people"], x["position"], x["title"].lower()))
        return out

    def deleted_folders_set(self) -> set[str]:
        """Set of lowercase deleted folder titles."""
        try:
            rows = self._r().execute("SELECT folder FROM deleted_folders").fetchall()
            return {str(r[0]).strip().lower() for r in rows if r[0]}
        except Exception:
            return set()

    def is_folder_deleted(self, folder: str | None) -> bool:
        if not folder:
            return False
        return str(folder).strip().lower() in self.deleted_folders_set()

    def delete_folder(
        self,
        folder: str | None = None,
        pid: int | None = None,
        mfolder_id: str | None = None,
    ) -> dict[str, Any]:
        """Визуально удаляет папку из архива и базы данных, сохраняя сами переписки/записи.
        - Если переданы pid и mfolder_id: удаляет снапшот MAX-папки из max_folders и max_folder_chats.
        - Если передан folder: сбрасывает folder у аккаунтов в NULL и заносит папку в deleted_folders,
          чтобы она больше никогда не появлялась в базе и интерфейсе. Все переписки и сообщения остаются целыми.
        """
        import time

        db = sqlite3.connect(self.root / "archive.db")
        try:
            db.execute("PRAGMA busy_timeout=15000")
            db.execute("PRAGMA synchronous=NORMAL")

            # Сценарий 1: Удаление снапшота MAX-папки в профиле
            if mfolder_id and pid is not None:
                fid = str(mfolder_id)
                with db:
                    cnt = (db.execute(
                        "SELECT COUNT(*) FROM max_folder_chats WHERE pid=? AND folder_id=?",
                        (pid, fid)
                    ).fetchone() or [0])[0]
                    db.execute("DELETE FROM max_folder_chats WHERE pid=? AND folder_id=?", (pid, fid))
                    db.execute("DELETE FROM max_folders WHERE pid=? AND folder_id=?", (pid, fid))
                return {
                    "ok": True,
                    "deleted_folders": 1,
                    "deleted_folder_chats": cnt,
                }

            # Сценарий 2: Визуальное удаление папки профилей (с сохранением записей)
            norm_folder = str(folder or "").strip()
            if not norm_folder or norm_folder.lower() in ("без папки", "none", "__none__"):
                norm_folder = ""

            with db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS deleted_folders (folder TEXT PRIMARY KEY, deleted_at INTEGER)"
                )
                if norm_folder:
                    db.execute(
                        "INSERT OR REPLACE INTO deleted_folders (folder, deleted_at) VALUES (?, ?)",
                        (norm_folder.lower(), int(time.time() * 1000))
                    )

                if pid is not None:
                    db.execute("UPDATE accounts SET folder=NULL WHERE pid=?", (pid,))
                    updated_cnt = 1
                elif norm_folder:
                    acc_rows = db.execute("SELECT pid, folder FROM accounts WHERE folder IS NOT NULL").fetchall()
                    matching_pids = [r[0] for r in acc_rows if str(r[1]).strip().lower() == norm_folder.lower()]
                    if matching_pids:
                        db.execute(
                            f"UPDATE accounts SET folder=NULL WHERE pid IN ({','.join('?' for _ in matching_pids)})",
                            matching_pids
                        )
                    updated_cnt = len(matching_pids)
                else:
                    updated_cnt = db.execute(
                        "UPDATE accounts SET folder=NULL WHERE folder IS NOT NULL"
                    ).rowcount

            return {
                "ok": True,
                "folder": norm_folder or "Без папки",
                "updated_accounts": updated_cnt,
            }
        finally:
            db.close()

    def new_people_by_folder(
        self,
        days: int = 7,
        now_ms: int | None = None,
        all_time: bool = False,
        since_ms: int | None = None,
        allowed_pids: set[int] | list[int] | None = None,
        by_pid: bool = False,
        vklad_aware: bool = False,
        folder_overrides: dict[int, str] | None = None,
        name_overrides: dict[int, str] | None = None,
        default_folder: str | None = None,
    ) -> dict:
        """New unique CLIENTS (people whose first message ever recorded is within the window), grouped by the
        account's Dolphin folder (the theme the profile belongs to). Only private DIALOG chats with real people count —
        groups, channels, «Безопасность» / MAX system bots, and «Избранное» (self-chats) are strictly excluded.

        When `vklad_aware=True` (used by Central Bot «📊 Вклады / Написало»):
          1. Deduplication (`t0`) is scoped per Dolphin folder rather than globally across all servers/folders,
             matching WebApp «🆕 Новые клиенты на вкладах» per employee folder.
          2. When «ВКЛАД»/«VKLAD» accounts exist, ONLY «ВКЛАД»/«VKLAD» accounts are eligible (never falling back to
             «МЕН» warming accounts in folders that have no «ВКЛАД» account), matching WebApp «🆕 Новые» 1:1.
        """
        import datetime
        pid_clause = ""
        clean_pids_set: set[int] | None = None
        if allowed_pids is not None:
            clean_pids = sorted({int(p) for p in allowed_pids if p is not None})
            if not clean_pids:
                res_empty: dict = {"folders": [], "total": 0}
                if by_pid:
                    res_empty["by_pid"] = {}
                return res_empty
            clean_pids_set = set(clean_pids)
            pid_clause = f" AND m.pid IN ({','.join(str(p) for p in clean_pids)})"
        rdb = self._r()
        MSK = self.MSK_OFFSET_S
        if since_ms is not None:
            win_start = int(since_ms)
        elif all_time:
            win_start = 0
        else:
            days = max(1, min(int(days or 7), 365))
            if now_ms is None:
                now_ms = int(datetime.datetime.now().timestamp() * 1000)
            today = ((now_ms // 1000 + MSK) // 86400 * 86400 - MSK) * 1000  # start of current MSK day, epoch ms
            win_start = today - (days - 1) * 86_400_000

        norm_default_folder = (str(default_folder or "").strip())
        if norm_default_folder == "Без папки":
            norm_default_folder = ""

        if vklad_aware or folder_overrides or name_overrides or norm_default_folder:
            me_ids: set[int] = set()
            acc_meta: dict[int, dict[str, Any]] = {}
            kp_fb = self._known_account_meta_fallback()
            for r in rdb.execute("SELECT pid, name, me_id, folder FROM accounts"):
                try:
                    p_int = int(r[0])
                except (TypeError, ValueError):
                    continue
                if r[2] is not None:
                    try:
                        me_ids.add(int(r[2]))
                    except (TypeError, ValueError):
                        pass
                db_nm = str(r[1] or "").strip()
                db_fn = str(r[3] or "").strip()
                fb_nm, fb_fn = kp_fb.get(p_int, ("", ""))
                if self._is_placeholder_account_name(db_nm, p_int) and fb_nm:
                    db_nm = fb_nm
                if (not db_fn or db_fn == "Без папки") and fb_fn:
                    db_fn = fb_fn
                acc_meta[p_int] = {
                    "name": db_nm,
                    "me_id": int(r[2]) if r[2] is not None else None,
                    "folder": db_fn,
                }
            if folder_overrides:
                for raw_pid, raw_fn in folder_overrides.items():
                    try:
                        p_int = int(raw_pid)
                    except (TypeError, ValueError):
                        continue
                    fn_str = str(raw_fn or "").strip()
                    ent = acc_meta.setdefault(p_int, {"name": "", "me_id": None, "folder": ""})
                    if fn_str and fn_str != "Без папки":
                        ent["folder"] = fn_str
            if name_overrides:
                for raw_pid, raw_nm in name_overrides.items():
                    try:
                        p_int = int(raw_pid)
                    except (TypeError, ValueError):
                        continue
                    nm_str = str(raw_nm or "").strip()
                    if nm_str and not self._is_placeholder_account_name(nm_str, p_int):
                        ent = acc_meta.setdefault(p_int, {"name": "", "me_id": None, "folder": ""})
                        if self._is_placeholder_account_name(ent["name"], p_int) or "вклад" in nm_str.lower() or "vklad" in nm_str.lower():
                            ent["name"] = nm_str

            # Also discover any PIDs that have messages in `messages` even if `accounts` row wasn't written yet
            for r in rdb.execute("SELECT DISTINCT pid FROM messages WHERE pid IS NOT NULL"):
                try:
                    p_int = int(r[0])
                except (TypeError, ValueError):
                    continue
                fb_nm, fb_fn = kp_fb.get(p_int, ("", ""))
                acc_meta.setdefault(p_int, {"name": fb_nm, "me_id": None, "folder": fb_fn})

            if clean_pids_set is not None:
                acc_meta = {p: m for p, m in acc_meta.items() if p in clean_pids_set}
            if not acc_meta:
                res_empty2: dict = {"folders": [], "total": 0}
                if by_pid:
                    res_empty2["by_pid"] = {}
                return res_empty2

            still_ph_pids = {
                p_i for p_i, m_i in acc_meta.items()
                if self._is_placeholder_account_name(m_i.get("name"), p_i)
            }
            if still_ph_pids:
                for p_vk in self._structural_vklad_placeholder_pids(still_ph_pids):
                    acc_meta[p_vk]["name"] = f"ВКЛАД Профиль {p_vk}"

            def _is_tech_or_rework_fl(fl_s: str) -> bool:
                if not fl_s or fl_s == "без папки":
                    return True
                return "переделк" in fl_s or "слет" in fl_s or "слёт" in fl_s

            folder_canon: dict[str, str] = {}
            pids_by_fl: dict[str, list[int]] = {}
            vklad_pids_by_fl: dict[str, list[int]] = {}
            for p_int, meta in acc_meta.items():
                raw_mf = meta["folder"]
                raw_mf_low = str(raw_mf or "").strip().lower()
                if (not raw_mf or raw_mf == "Без папки" or "переделк" in raw_mf_low or "слет" in raw_mf_low or "слёт" in raw_mf_low) and norm_default_folder:
                    raw_mf = norm_default_folder
                fn = raw_mf if (raw_mf and raw_mf != "Без папки") else "Без папки"
                fl = fn.lower()
                if fl not in folder_canon:
                    folder_canon[fl] = fn
                pids_by_fl.setdefault(fl, []).append(p_int)
                nm_low = (meta["name"] or "").lower()
                if "вклад" in nm_low or "vklad" in nm_low:
                    vklad_pids_by_fl.setdefault(fl, []).append(p_int)

            has_any_vklad = bool(vklad_pids_by_fl)
            eligible_pid_to_fl: dict[int, str] = {}
            for fl, fl_pids in pids_by_fl.items():
                vk_pids = vklad_pids_by_fl.get(fl)
                if vklad_aware and has_any_vklad:
                    chosen = vk_pids or []
                else:
                    chosen = vk_pids if (vklad_aware and vk_pids) else fl_pids
                for p_int in chosen:
                    eligible_pid_to_fl[p_int] = fl

            if not eligible_pid_to_fl:
                res_empty3: dict = {"folders": [], "total": 0}
                if by_pid:
                    res_empty3["by_pid"] = {}
                return res_empty3

            elig_sql = ",".join(str(p) for p in sorted(eligible_pid_to_fl))
            me_sql = ",".join(str(m) for m in sorted(me_ids)) or "-1"
            msg_rows = rdb.execute(
                f"""SELECT m.pid, m.sender, MIN(m.time) AS min_t, ch.peer_id, ch.title, co.name
                    FROM messages m
                    JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                    LEFT JOIN contacts co ON co.user_id = m.sender
                    WHERE m.pid IN ({elig_sql})
                      AND UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'
                      AND m.chat_id > 0
                      AND ch.chat_id > 0
                      AND m.sender IS NOT NULL
                      AND m.sender > 0
                      AND m.sender != 543835
                      AND m.chat_id != 543835
                      AND m.time IS NOT NULL
                      AND m.sender NOT IN ({me_sql})
                      AND m.chat_id NOT IN ({me_sql})
                      AND (ch.peer_id IS NULL OR (ch.peer_id > 0 AND ch.peer_id != 543835 AND ch.peer_id NOT IN ({me_sql})))
                    GROUP BY m.pid, m.sender, ch.peer_id, ch.title, co.name"""
            ).fetchall()

            # Earliest (min_t, pid) per (folder_low, sender) when vklad_aware=True, or globally per sender otherwise.
            # Also track senders who wrote BEFORE win_start on technical/rework/empty-folder ВКЛАД accounts so they
            # are never double-counted as "new" in an employee folder (matching WebApp `new_clients_on_matching_accounts` 1:1).
            first_entry: dict[Any, tuple[int, int, str]] = {}
            tech_prior_senders: set[int] = set()
            for r in msg_rows:
                try:
                    p_int = int(r[0])
                    sender_id = int(r[1])
                    t_val = int(r[2])
                except (TypeError, ValueError):
                    continue
                fl = eligible_pid_to_fl.get(p_int)
                if fl is None:
                    continue
                if is_excluded_lead_dialog_title(r[4]) or is_excluded_lead_dialog_title(r[5]):
                    continue
                raw_peer = r[3]
                acc_me = acc_meta.get(p_int, {}).get("me_id")
                if acc_me is not None and sender_id == acc_me:
                    continue
                if raw_peer is not None:
                    try:
                        peer_int = int(raw_peer)
                        if peer_int <= 0 or peer_int == 543835 or (acc_me is not None and peer_int == acc_me):
                            continue
                    except (TypeError, ValueError):
                        pass
                if vklad_aware and t_val < win_start and _is_tech_or_rework_fl(fl):
                    tech_prior_senders.add(sender_id)
                dedup_key = (fl, sender_id) if vklad_aware else sender_id
                prev = first_entry.get(dedup_key)
                if prev is None or (t_val, p_int) < (prev[0], prev[1]):
                    first_entry[dedup_key] = (t_val, p_int, fl)

            f_totals_v: dict[str, int] = {}
            by_pid_v: dict[int, dict] = {}
            for dedup_k, (t_val, p_int, fl) in first_entry.items():
                if t_val < win_start:
                    continue
                if vklad_aware and isinstance(dedup_k, tuple) and dedup_k[1] in tech_prior_senders:
                    continue
                fn = folder_canon.get(fl, "Без папки")
                f_totals_v[fn] = f_totals_v.get(fn, 0) + 1
                p_ent = by_pid_v.get(p_int)
                if p_ent is None:
                    by_pid_v[p_int] = {"folder": fn, "new": 1}
                else:
                    p_ent["new"] += 1

            folders_v = [
                {"folder": fn, "new": cnt}
                for fn, cnt in sorted(f_totals_v.items(), key=lambda kv: (-kv[1], kv[0]))
            ]
            out_v: dict = {"folders": folders_v, "total": sum(f["new"] for f in folders_v)}
            if by_pid:
                out_v["by_pid"] = by_pid_v
            return out_v

        # our own account ids, inlined as a literal (ints from our own DB) — a client is never one of our accounts
        me_list = ",".join(str(r[0]) for r in rdb.execute(
            "SELECT me_id FROM accounts WHERE me_id IS NOT NULL")) or "-1"
        if by_pid:
            rows_pid = rdb.execute(
                f"""SELECT pid, folder, COUNT(*) AS new FROM (
                      SELECT a.pid AS pid,
                             COALESCE(a.folder, 'Без папки') AS folder,
                             MIN(m.time) OVER (PARTITION BY m.sender) AS t0,
                             ROW_NUMBER() OVER (PARTITION BY m.sender ORDER BY m.time, m.pid) AS rn
                      FROM messages m
                      JOIN accounts a ON a.pid = m.pid
                      JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                      WHERE ch.type = 'DIALOG' AND m.sender IS NOT NULL
                        AND m.sender NOT IN ({me_list})
                        AND (ch.peer_id IS NULL OR ch.peer_id NOT IN ({me_list}))
                        AND (ch.title IS NULL OR ch.title <> 'Безопасность'){pid_clause}
                    ) WHERE rn = 1 AND t0 >= ?
                    GROUP BY pid, folder""", (win_start,)).fetchall()
            f_totals: dict[str, int] = {}
            by_pid_map: dict[int, dict] = {}
            for r in rows_pid:
                p_id = int(r[0])
                fn = r[1] or "Без папки"
                cnt = int(r[2] or 0)
                f_totals[fn] = f_totals.get(fn, 0) + cnt
                by_pid_map[p_id] = {"folder": fn, "new": cnt}
            folders = [
                {"folder": fn, "new": cnt}
                for fn, cnt in sorted(f_totals.items(), key=lambda kv: (-kv[1], kv[0]))
            ]
            return {"folders": folders, "by_pid": by_pid_map, "total": sum(f["new"] for f in folders)}

        rows = rdb.execute(
            f"""SELECT folder, COUNT(*) AS new FROM (
                  SELECT COALESCE(a.folder, 'Без папки') AS folder,
                         MIN(m.time) OVER (PARTITION BY m.sender) AS t0,
                         ROW_NUMBER() OVER (PARTITION BY m.sender ORDER BY m.time, m.pid) AS rn
                  FROM messages m
                  JOIN accounts a ON a.pid = m.pid
                  JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                  WHERE ch.type = 'DIALOG' AND m.sender IS NOT NULL
                    AND m.sender NOT IN ({me_list})
                    AND (ch.peer_id IS NULL OR ch.peer_id NOT IN ({me_list}))
                    AND (ch.title IS NULL OR ch.title <> 'Безопасность'){pid_clause}
                ) WHERE rn = 1 AND t0 >= ?
                GROUP BY folder ORDER BY new DESC, folder""", (win_start,)).fetchall()
        folders = [{"folder": r[0] or "Без папки", "new": r[1]} for r in rows]
        return {"folders": folders, "total": sum(f["new"] for f in folders)}

    def lead_chat_ids_by_pid(
        self,
        extra_me_ids: dict[int, int] | None = None,
        online_pids: set[int] | list[int] | None = None,
    ) -> dict[int, set[int]]:
        """Return {pid: set(chat_id)} of active 1-on-1 lead DIALOG chats per profile.
        Strictly excludes:
          - groups (CHAT) and channels (CHANNEL),
          - «Избранное» / Saved Messages (chat_id == 0, peer_id == me_id, or chat_id == me_id),
          - «Безопасность» and system notification dialogs,
          - deleted/removed chats (gone > 0 or status in REMOVED/LEFT/CLOSED),
          - on online profiles that have completed an ArchiveSync chat-list crawl (`max_seen > 0`),
            old dialogs absent from that crawl (`seen < max_seen - 120s` and `newest < max_seen - 15m`).
        """
        rdb = self._r()
        online_set = {int(x) for x in online_pids if x is not None} if online_pids is not None else set()
        me_by_pid: dict[int, int] = {}
        try:
            for r in rdb.execute("SELECT pid, me_id FROM accounts WHERE me_id IS NOT NULL"):
                try:
                    me_by_pid[int(r[0])] = int(r[1])
                except (TypeError, ValueError):
                    pass
        except Exception:
            pass
        if extra_me_ids:
            for k, v in extra_me_ids.items():
                if v:
                    try:
                        me_by_pid[int(k)] = int(v)
                    except (TypeError, ValueError):
                        pass

        max_seen_by_pid: dict[int, int] = {}
        if online_set:
            try:
                for sr in rdb.execute("SELECT pid, MAX(COALESCE(seen, 0)) FROM chats GROUP BY pid"):
                    if sr[0] is not None and sr[1]:
                        max_seen_by_pid[int(sr[0])] = int(sr[1])
            except Exception:
                pass

        rows = rdb.execute(
            """SELECT ch.pid, ch.chat_id, ch.peer_id, ch.title, c.name,
                      COALESCE(ch.seen, 0), COALESCE(ch.newest, 0)
               FROM chats ch
               LEFT JOIN contacts c ON c.user_id = ch.peer_id
               WHERE ch.type = 'DIALOG'
                 AND ch.chat_id IS NOT NULL
                 AND ch.chat_id > 0
                 AND COALESCE(ch.gone, 0) = 0
                 AND UPPER(COALESCE(ch.status, '')) NOT IN ('REMOVED', 'LEFT', 'CLOSED')
                 AND (COALESCE(ch.newest, 0) > 0
                      OR EXISTS (SELECT 1 FROM messages m WHERE m.pid = ch.pid AND m.chat_id = ch.chat_id AND m.deleted = 0))"""
        ).fetchall()

        out: dict[int, set[int]] = {}
        for r in rows:
            try:
                pid = int(r[0])
                cid = int(r[1])
            except (TypeError, ValueError):
                continue
            if cid <= 0:
                continue
            if pid in online_set:
                max_seen = max_seen_by_pid.get(pid, 0)
                if max_seen > 0:
                    ch_seen = int(r[5] or 0)
                    ch_newest = int(r[6] or 0)
                    if ch_seen < (max_seen - 120_000) and ch_newest < (max_seen - 15 * 60 * 1000):
                        continue
            me_id = me_by_pid.get(pid)
            raw_peer = r[2]
            peer_id: int | None = None
            if raw_peer is not None:
                try:
                    peer_id = int(raw_peer)
                except (TypeError, ValueError):
                    peer_id = None
            if peer_id is None and me_id:
                peer_id = cid
            if peer_id is not None and (peer_id <= 0 or peer_id == 543835):
                continue
            if me_id and (cid == me_id or peer_id == me_id):
                continue
            if is_excluded_lead_dialog_title(r[3]) or is_excluded_lead_dialog_title(r[4]):
                continue
            out.setdefault(pid, set()).add(cid)
        return out

    def lead_chat_counts_by_pid(
        self,
        extra_me_ids: dict[int, int] | None = None,
        live_chat_ids_by_pid: dict[int, set[int]] | None = None,
        excluded_chat_ids_by_pid: dict[int, set[int]] | None = None,
        self_dialog_chat_ids_by_pid: dict[int, set[int]] | None = None,
        authoritative_live_pids: set[int] | list[int] | None = None,
        online_pids: set[int] | list[int] | None = None,
    ) -> dict[int, int]:
        """Return {pid: count} of distinct 1-on-1 lead chats per profile.
        For online profiles whose full live dialog list is already cached (`authoritative_live_pids`),
        uses the live dialog set directly so deleted/historical archived chats never inflate active counts."""
        if self_dialog_chat_ids_by_pid and extra_me_ids:
            heal_rows: list[tuple[int, int, int, int]] = []
            for raw_pid, s_cids in self_dialog_chat_ids_by_pid.items():
                me_val = extra_me_ids.get(int(raw_pid))
                if me_val and s_cids:
                    for sc in s_cids:
                        if sc:
                            heal_rows.append((int(me_val), int(raw_pid), int(sc), int(me_val)))
            if heal_rows:
                try:
                    with self._write_lock:
                        self.db.executemany(
                            "UPDATE chats SET peer_id=? WHERE pid=? AND chat_id=? AND (peer_id IS NULL OR peer_id!=?)",
                            heal_rows,
                        )
                        self._maybe_commit()
                except Exception:
                    pass
        sets_map = self.lead_chat_ids_by_pid(extra_me_ids=extra_me_ids, online_pids=online_pids)
        auth_set = {int(x) for x in authoritative_live_pids if x is not None} if authoritative_live_pids else set()
        for apid in auth_set:
            sets_map[apid] = set()
        if live_chat_ids_by_pid:
            for pid, cids in live_chat_ids_by_pid.items():
                p_i = int(pid)
                if cids:
                    sets_map.setdefault(p_i, set()).update(int(c) for c in cids if c and int(c) > 0)
                elif p_i in auth_set:
                    sets_map[p_i] = set()
        if excluded_chat_ids_by_pid:
            for pid, ex_cids in excluded_chat_ids_by_pid.items():
                p_int = int(pid)
                if ex_cids and p_int in sets_map:
                    sets_map[p_int].difference_update(int(c) for c in ex_cids if c)
        return {pid: len(cids) for pid, cids in sets_map.items()}

    def _structural_vklad_placeholder_pids(self, candidate_pids: set[int]) -> set[int]:
        """Identify placeholder `'Профиль <pid>'` accounts (whose Dolphin entry was deleted after crashing)
        that are provably «ВКЛАД» accounts: `me_id IS NOT NULL` AND `>= 15` distinct incoming DIALOG senders
        in a single MSK day. Never misclassifies slow-accumulating `МЕН` accounts that merely have 30+ lifetime chats."""
        clean = sorted({int(p) for p in (candidate_pids or set()) if p is not None})
        if not clean:
            return set()
        now_vk = time.monotonic()
        vk_cache: dict[int, tuple[float, bool]] = getattr(self, "_vk_ph_cache", None)  # type: ignore[assignment]
        if not isinstance(vk_cache, dict):
            vk_cache = {}
            self._vk_ph_cache = vk_cache
        elif len(vk_cache) > 2048:
            vk_cache.clear()
        out: set[int] = set()
        uncached: list[int] = []
        for p_c in clean:
            hit_vk = vk_cache.get(p_c)
            if hit_vk is not None and (now_vk - hit_vk[0]) < 600.0:
                if hit_vk[1]:
                    out.add(p_c)
            else:
                uncached.append(p_c)
        if not uncached:
            return out
        try:
            rdb = self._r()
            ph = ",".join("?" for _ in uncached)
            valid_me_pids = {
                int(r[0])
                for r in rdb.execute(f"SELECT pid FROM accounts WHERE pid IN ({ph}) AND me_id IS NOT NULL", uncached)
                if r and r[0] is not None
            }
            found_vk: set[int] = set()
            if valid_me_pids:
                rem = sorted(valid_me_pids)
                r_ph = ",".join("?" for _ in rem)
                for r_d in rdb.execute(
                    f"""SELECT m.pid, MAX(uniq_s) FROM (
                            SELECT m2.pid AS pid, (m2.time / 1000 + 10800) / 86400 AS dnum, COUNT(DISTINCT m2.sender) AS uniq_s
                            FROM messages m2
                            JOIN accounts a2 ON a2.pid = m2.pid
                            JOIN chats ch2 ON ch2.pid = m2.pid AND ch2.chat_id = m2.chat_id
                            WHERE m2.pid IN ({r_ph})
                              AND UPPER(COALESCE(ch2.type, 'DIALOG')) = 'DIALOG'
                              AND m2.chat_id > 0
                              AND m2.sender IS NOT NULL AND m2.sender > 0 AND m2.sender != 543835
                              AND (a2.me_id IS NULL OR m2.sender != a2.me_id)
                            GROUP BY m2.pid, dnum
                        ) m GROUP BY m.pid""",
                    rem,
                ):
                    if int(r_d[1] or 0) >= 15:
                        found_vk.add(int(r_d[0]))
            for p_c in uncached:
                is_vk = p_c in found_vk
                vk_cache[p_c] = (now_vk, is_vk)
                if is_vk:
                    out.add(p_c)
        except Exception:
            pass
        return out

    def _revert_false_structural_vklad_placeholders(self) -> int:
        """Revert any synthetic `'ВКЛАД Профиль <pid>'` rows stamped by earlier builds (`COUNT(*) >= 30` lifetime rule)
        that do NOT satisfy the strict `>= 15` single-day incoming DIALOG senders signature."""
        rows = self.db.execute(
            "SELECT pid, name FROM accounts WHERE name LIKE 'ВКЛАД Профиль %'"
        ).fetchall()
        if not rows:
            return 0
        cands = {int(r["pid"]) for r in rows if r and r["pid"] is not None}
        valid_vk = self._structural_vklad_placeholder_pids(cands)
        invalid_pids = cands - valid_vk
        if not invalid_pids:
            return 0
        for pid_i in sorted(invalid_pids):
            self.db.execute(
                "UPDATE accounts SET name = ? WHERE pid = ? AND name LIKE 'ВКЛАД Профиль %'",
                (f"Профиль {pid_i}", int(pid_i)),
            )
        self._maybe_commit()
        root_p = Path(self.root)
        if root_p.name.lower() == "archive":
            st_path = root_p.parent / "profile_status.json"
            if st_path.is_file():
                with contextlib.suppress(Exception):
                    st_data = json.loads(st_path.read_text(encoding="utf-8"))
                    if isinstance(st_data, dict):
                        changed_st = False
                        for pid_i in invalid_pids:
                            ent_s = st_data.get(str(pid_i))
                            if isinstance(ent_s, dict) and str(ent_s.get("name") or "").startswith("ВКЛАД Профиль "):
                                ent_s["name"] = f"Профиль {pid_i}"
                                changed_st = True
                        if changed_st:
                            from maxtg.profiles import _atomic_write_json
                            _atomic_write_json(st_path, st_data)
        return len(invalid_pids)

    def heal_placeholder_accounts(self) -> int:
        """Self-heal `accounts` rows overwritten with `'Профиль <pid>'` / `'<pid>'` after Dolphin deletion:
        1) Restores exact original names from `known_names_history.json`, `profile_status.json`, `known_profiles.json`,
           `_pre_restore_backup.zip`, and `logs/max2tg.log*` (matching `me_id`, unique `DIALOG` `chat_id`, `pid`, or unique Dolphin `port`).
        2) For locally-proven accounts whose logs already rotated out, marks structural «ВКЛАД» accounts as `'ВКЛАД Профиль <pid>'`."""
        import zipfile
        root_p = Path(self.root)
        if root_p.name.lower() != "archive":
            return 0
        base_d = root_p.parent
        with self._write_lock:
            rows = self.db.execute("SELECT pid, name, me_id, folder FROM accounts").fetchall()
        ph_rows = [
            (int(r["pid"]), str(r["name"] or "").strip(), r["me_id"], str(r["folder"] or "").strip())
            for r in rows
            if self._is_placeholder_account_name(r["name"], r["pid"])
        ]
        if not ph_rows:
            return 0

        ph_pids = {p for p, _, _, _ in ph_rows}
        recovered: dict[int, tuple[str, str]] = {}

        # A) JSON metadata files + _pre_restore_backup.zip
        kp_meta = self._known_account_meta_fallback()
        for pid_i in ph_pids:
            nm, fn = kp_meta.get(pid_i, ("", ""))
            if nm and not self._is_placeholder_account_name(nm, pid_i):
                recovered[pid_i] = (nm, fn)

        bkp_zip = base_d / "_pre_restore_backup.zip"
        if bkp_zip.is_file() and len(recovered) < len(ph_pids):
            with contextlib.suppress(Exception):
                with zipfile.ZipFile(bkp_zip, "r") as zf:
                    if "backup_meta.json" in zf.namelist():
                        bmeta = json.loads(zf.read("backup_meta.json").decode("utf-8"))
                        for a_ent in (bmeta.get("accounts_list") or []):
                            if isinstance(a_ent, dict) and a_ent.get("pid") is not None:
                                bpid = int(a_ent["pid"])
                                bnm = str(a_ent.get("name") or "").strip()
                                bfn = str(a_ent.get("folder") or "").strip()
                                if bpid in ph_pids and bpid not in recovered and not self._is_placeholder_account_name(bnm, bpid):
                                    recovered[bpid] = (bnm, "" if bfn == "Без папки" else bfn)

        # B) Parse logs/max2tg.log* for remaining unresolved placeholder PIDs
        unresolved = ph_pids - set(recovered.keys())
        log_dir = base_d / "logs"
        if unresolved and log_dir.is_dir():
            me_to_pid: dict[int, int] = {}
            for p_i, _, me_v, _ in ph_rows:
                if p_i in unresolved and me_v is not None:
                    with contextlib.suppress(TypeError, ValueError):
                        me_to_pid[int(me_v)] = p_i

            cid_to_pid: dict[int, int] = {}
            with contextlib.suppress(Exception):
                u_ph = ",".join("?" for _ in unresolved)
                for rc in self._r().execute(
                    f"""SELECT chat_id, MIN(pid), COUNT(DISTINCT pid)
                        FROM chats
                        WHERE chat_id > 0 AND UPPER(COALESCE(type, 'DIALOG')) = 'DIALOG'
                        GROUP BY chat_id
                        HAVING COUNT(DISTINCT pid) = 1 AND MIN(pid) IN ({u_ph})""",
                    sorted(unresolved),
                ):
                    cid_to_pid[int(rc[0])] = int(rc[1])

            port_to_pid: dict[int, int] = {}
            ports_file = base_d / "ports.json"
            if ports_file.is_file():
                with contextlib.suppress(Exception):
                    raw_ports = json.loads(ports_file.read_text(encoding="utf-8"))
                    if isinstance(raw_ports, dict):
                        port_counts: dict[int, list[int]] = {}
                        for pk, pv in raw_ports.items():
                            if str(pk).lstrip("-").isdigit() and isinstance(pv, list) and pv:
                                port_counts.setdefault(int(pv[0]), []).append(int(pk))
                        for prt, plist in port_counts.items():
                            if len(plist) == 1 and plist[0] in unresolved:
                                port_to_pid[prt] = plist[0]

            re_conn = re.compile(r"\[([^\[\]\n]{2,120})\]\s+подключён к MAX\s+\(аккаунт\s+(\d+)\)")
            re_live = re.compile(r"\[([^\[\]\n]{2,120})\]\s+\[ARCHIVE\]\s+Live сообщение\s+\([^)]*\):\s+chat_id=(\d+)")
            re_newp = re.compile(r"\[DOLPHIN\]\s+Обнаружен новый профиль\s+«([^»]{2,120})»\s+\(id=(\d+)\)")
            re_port = re.compile(r"\[DOLPHIN\]\s+Профиль\s+«([^»]{2,120})»\s+запущен в Dolphin\s+\(порт\s+(\d+)\)")

            def _record_log_name(target_pid: int | None, cand_nm: str) -> None:
                if target_pid is None or target_pid not in unresolved:
                    return
                cn = cand_nm.strip()
                if self._is_placeholder_account_name(cn, target_pid):
                    return
                prev_nm = recovered.get(target_pid, ("", ""))[0]
                if not prev_nm or ("вклад" in cn.lower() or "vklad" in cn.lower()) or ("вклад" not in prev_nm.lower() and "vklad" not in prev_nm.lower()):
                    recovered[target_pid] = (cn, "")

            log_files = sorted(
                [p for p in log_dir.glob("max2tg.log*") if p.is_file()],
                key=lambda p: (0 if p.name == "max2tg.log" else int(p.name.rsplit(".", 1)[-1]) if p.name.rsplit(".", 1)[-1].isdigit() else 99),
                reverse=True,
            )
            for lf in log_files:
                with contextlib.suppress(Exception):
                    txt = lf.read_text(encoding="utf-8", errors="replace")
                    for nm_m, me_s in re_conn.findall(txt):
                        _record_log_name(me_to_pid.get(int(me_s)), nm_m)
                    for nm_m, cid_s in re_live.findall(txt):
                        _record_log_name(cid_to_pid.get(int(cid_s)), nm_m)
                    for nm_m, pid_s in re_newp.findall(txt):
                        _record_log_name(int(pid_s), nm_m)
                    for nm_m, prt_s in re_port.findall(txt):
                        _record_log_name(port_to_pid.get(int(prt_s)), nm_m)

        # C) Structural «ВКЛАД» fallback for locally-proven accounts whose logs already rotated out
        still_unres = ph_pids - set(recovered.keys())
        if still_unres:
            proven_local: set[int] = set()
            for fn_local in ("ports.json", "local_pids_history.json", "profile_status.json", "imported_archive_pids.json"):
                fp_l = base_d / fn_local
                if fp_l.is_file():
                    with contextlib.suppress(Exception):
                        rd = json.loads(fp_l.read_text(encoding="utf-8"))
                        if isinstance(rd, list):
                            proven_local.update(int(x) for x in rd if str(x).lstrip("-").isdigit())
                        elif isinstance(rd, dict):
                            if fn_local == "imported_archive_pids.json":
                                proven_local.update(int(x) for x in (rd.get("pids") or []) if str(x).lstrip("-").isdigit())
                            else:
                                proven_local.update(int(k) for k in rd.keys() if str(k).lstrip("-").isdigit())
            cand_struct = still_unres & proven_local
            if cand_struct:
                for p_vk in self._structural_vklad_placeholder_pids(cand_struct):
                    recovered[p_vk] = (f"ВКЛАД Профиль {p_vk}", "")

        if not recovered:
            return 0

        healed_cnt = 0
        with self._write_lock, self.transaction():
            for pid_i, (new_nm, new_fn) in recovered.items():
                if new_fn:
                    self.db.execute(
                        "UPDATE accounts SET name = ?, folder = COALESCE(NULLIF(TRIM(folder), ''), ?) WHERE pid = ?",
                        (new_nm, new_fn, int(pid_i)),
                    )
                else:
                    self.db.execute("UPDATE accounts SET name = ? WHERE pid = ?", (new_nm, int(pid_i)))
                healed_cnt += 1

        # Also heal profile_status.json and known_names_history.json on disk so UI & status endpoints show real names
        with contextlib.suppress(Exception):
            from maxtg.profiles import _update_known_names_history
            _update_known_names_history(
                {p: (nm, fn or None) for p, (nm, fn) in recovered.items() if not nm.startswith("ВКЛАД Профиль ")},
                base_dir=base_d,
            )
            st_path = base_d / "profile_status.json"
            if st_path.is_file():
                st_data = json.loads(st_path.read_text(encoding="utf-8"))
                if isinstance(st_data, dict):
                    st_changed = False
                    for p, (nm, fn) in recovered.items():
                        ent_s = st_data.get(str(p))
                        if isinstance(ent_s, dict) and self._is_placeholder_account_name(ent_s.get("name"), p):
                            ent_s["name"] = nm
                            if fn and not ent_s.get("folder"):
                                ent_s["folder"] = fn
                            st_changed = True
                    if st_changed:
                        from maxtg.profiles import _atomic_write_json
                        _atomic_write_json(st_path, st_data)

        return healed_cnt

    def _known_account_meta_fallback(self) -> dict[int, tuple[str, str]]:
        """Read `{pid: (name, folder)}` from sibling `known_names_history.json`, `profile_status.json`, and
        `known_profiles.json` when running in `archive/` or `central_archive/`, recovering «ВКЛАД» names & folders."""
        out: dict[int, tuple[str, str]] = {}
        try:
            root_p = Path(self.root)
            if root_p.name.lower() not in ("archive", "central_archive"):
                return out
            base_d = root_p.parent
            hist_file = base_d / "known_names_history.json"
            if hist_file.is_file():
                raw_h = json.loads(hist_file.read_text(encoding="utf-8"))
                if isinstance(raw_h, dict):
                    for k, v in raw_h.items():
                        if isinstance(v, dict) and str(k).lstrip("-").isdigit():
                            pid_i = int(k)
                            nm = str(v.get("name") or "").strip()
                            fn = str(v.get("folder") or "").strip()
                            if nm and not self._is_placeholder_account_name(nm, pid_i):
                                out[pid_i] = (nm, fn)
            st_file = base_d / "profile_status.json"
            if st_file.is_file():
                raw_st = json.loads(st_file.read_text(encoding="utf-8"))
                if isinstance(raw_st, dict):
                    for k, v in raw_st.items():
                        if isinstance(v, dict):
                            try:
                                pid_i = int(v.get("id") if v.get("id") is not None else k)
                                nm = str(v.get("name") or "").strip()
                                fn = str(v.get("folder") or v.get("folder_name") or "").strip()
                                if nm and not self._is_placeholder_account_name(nm, pid_i) and not nm.startswith("ВКЛАД Профиль "):
                                    prev_nm, prev_fn = out.get(pid_i, ("", ""))
                                    eff_nm = prev_nm if (prev_nm and ("вклад" in prev_nm.lower() or "vklad" in prev_nm.lower())) else nm
                                    out[pid_i] = (eff_nm, prev_fn or fn)
                                elif fn and pid_i not in out:
                                    out[pid_i] = ("", fn)
                            except (TypeError, ValueError):
                                pass
            kp_file = base_d / "known_profiles.json"
            if kp_file.is_file():
                raw_kp = json.loads(kp_file.read_text(encoding="utf-8"))
                items = raw_kp.values() if isinstance(raw_kp, dict) else (raw_kp if isinstance(raw_kp, list) else [])
                for item in items:
                    if isinstance(item, dict) and (item.get("id") is not None or item.get("pid") is not None):
                        try:
                            pid_i = int(item.get("id") if item.get("id") is not None else item["pid"])
                            nm = str(item.get("name") or "").strip()
                            fn = str(item.get("folder_name") or item.get("folder") or "").strip()
                            prev_nm, prev_fn = out.get(pid_i, ("", ""))
                            eff_nm = prev_nm if (prev_nm and ("вклад" in prev_nm.lower() or "vklad" in prev_nm.lower())) else (nm or prev_nm)
                            eff_fn = prev_fn or fn
                            if eff_nm or eff_fn:
                                out[pid_i] = (eff_nm, eff_fn)
                        except (TypeError, ValueError):
                            pass
        except Exception:
            pass
        return out

    def new_clients_on_matching_accounts(
        self,
        terms: list[str],
        days: int = 7,
        now_ms: int | None = None,
        all_time: bool = False,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> dict:
        """New unique CLIENTS on Dolphin accounts whose NAME contains any of `terms` (case-insensitive substring,
        anywhere in the name — e.g. «вклад»/«vklad»). «New» = a client whose first message ON A MATCHING account is
        within the window. Grouped by account. Only real people (private DIALOG; no groups, no «Безопасность», no
        «Избранное»). all_time → window from epoch 0. Returns {"accounts": [{"pid","name","new"}], "total"} desc."""
        import datetime
        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if not allowed_set:
                return {"accounts": [], "total": 0}
        else:
            allowed_set = None
        rdb = self._r()
        MSK = self.MSK_OFFSET_S
        if all_time:
            win_start = 0
        else:
            days = max(1, min(int(days or 7), 365))
            if now_ms is None:
                now_ms = int(datetime.datetime.now().timestamp() * 1000)
            today = ((now_ms // 1000 + MSK) // 86400 * 86400 - MSK) * 1000
            win_start = today - (days - 1) * 86_400_000
        terms = [str(t).strip().lower() for t in (terms or []) if str(t).strip()]
        if not terms:
            return {"accounts": [], "total": 0}
        # Match account names in PYTHON: sqlite's LOWER() is ASCII-only and won't fold Cyrillic («Вклад»→«вклад»),
        # so a SQL LOWER(name) LIKE '%вклад%' would miss capitalised Cyrillic. Python str.lower() folds both scripts.
        kp_fb = self._known_account_meta_fallback()
        acc_names_by_pid: dict[int, str] = {}
        for r in rdb.execute("SELECT pid, name FROM accounts"):
            p_i = int(r["pid"])
            nm = str(r["name"] or "").strip()
            if self._is_placeholder_account_name(nm, p_i):
                nm = kp_fb.get(p_i, ("", ""))[0] or nm
            acc_names_by_pid[p_i] = nm
        for r_m in rdb.execute("SELECT DISTINCT pid FROM messages WHERE pid IS NOT NULL"):
            p_i = int(r_m[0])
            if p_i not in acc_names_by_pid and p_i in kp_fb:
                acc_names_by_pid[p_i] = kp_fb[p_i][0]
        if any(t in ("вклад", "vklad") for t in terms):
            ph_cands = {
                p_i for p_i, nm in acc_names_by_pid.items()
                if (allowed_set is None or p_i in allowed_set) and self._is_placeholder_account_name(nm, p_i)
            }
            if ph_cands:
                for p_vk in self._structural_vklad_placeholder_pids(ph_cands):
                    acc_names_by_pid[p_vk] = f"ВКЛАД Профиль {p_vk}"
        pids = [
            p_i
            for p_i, nm in acc_names_by_pid.items()
            if (allowed_set is None or p_i in allowed_set)
            and any(t in (nm or "").lower() for t in terms)
        ]
        if not pids:
            return {"accounts": [], "total": 0}
        pid_list = ",".join(str(int(p)) for p in pids)  # ints from our own DB — safe to inline
        me_list = ",".join(str(r[0]) for r in rdb.execute(
            "SELECT me_id FROM accounts WHERE me_id IS NOT NULL")) or "-1"
        rows = rdb.execute(
            f"""SELECT m.pid, a.name, m.sender, MIN(m.time) AS min_t, ch.title, co.name
                FROM messages m
                LEFT JOIN accounts a ON a.pid = m.pid
                JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                LEFT JOIN contacts co ON co.user_id = m.sender
                WHERE UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'
                  AND m.chat_id > 0
                  AND ch.chat_id > 0
                  AND m.sender IS NOT NULL
                  AND m.sender > 0
                  AND m.sender != 543835
                  AND m.chat_id != 543835
                  AND m.time IS NOT NULL
                  AND m.sender NOT IN ({me_list})
                  AND m.chat_id NOT IN ({me_list})
                  AND (ch.peer_id IS NULL OR (ch.peer_id > 0 AND ch.peer_id != 543835 AND ch.peer_id NOT IN ({me_list})))
                  AND m.pid IN ({pid_list})
                GROUP BY m.pid, a.name, m.sender, ch.title, co.name"""
        ).fetchall()
        first_by_sender: dict[int, tuple[int, int, str]] = {}
        for r in rows:
            if is_excluded_lead_dialog_title(r[4]) or is_excluded_lead_dialog_title(r[5]):
                continue
            p_int = int(r[0])
            a_name = acc_names_by_pid.get(p_int) or r[1] or ("Профиль " + str(p_int))
            s_id = int(r[2])
            t_val = int(r[3])
            prev = first_by_sender.get(s_id)
            if prev is None or (t_val, p_int) < (prev[0], prev[1]):
                first_by_sender[s_id] = (t_val, p_int, a_name)
        by_acc: dict[int, dict[str, Any]] = {}
        for t_val, p_int, a_name in first_by_sender.values():
            if t_val < win_start:
                continue
            ent = by_acc.get(p_int)
            if ent is None:
                by_acc[p_int] = {"pid": p_int, "name": a_name, "new": 1}
            else:
                ent["new"] += 1
        accounts = sorted(by_acc.values(), key=lambda x: (-x["new"], x["name"]))
        return {"accounts": accounts, "total": sum(a["new"] for a in accounts)}

    def new_clients_list(
        self,
        terms: list[str],
        pid: int,
        days: int = 7,
        now_ms: int | None = None,
        all_time: bool = False,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> list[dict]:
        """The individual new CLIENTS counted under one matching («вклад») account — same «new» logic as
        new_clients_on_matching_accounts, scoped to `pid`. Returns [{user_id, name, phone, first_time}] newest first
        (so the UI can list them and open each one's chat via openPerson)."""
        import datetime
        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if int(pid) not in allowed_set:
                return []
        else:
            allowed_set = None
        rdb = self._r()
        MSK = self.MSK_OFFSET_S
        if all_time:
            win_start = 0
        else:
            days = max(1, min(int(days or 7), 365))
            if now_ms is None:
                now_ms = int(datetime.datetime.now().timestamp() * 1000)
            today = ((now_ms // 1000 + MSK) // 86400 * 86400 - MSK) * 1000
            win_start = today - (days - 1) * 86_400_000
        terms = [str(t).strip().lower() for t in (terms or []) if str(t).strip()]
        if not terms:
            return []
        kp_fb2 = self._known_account_meta_fallback()
        acc_names2: dict[int, str] = {}
        for r in rdb.execute("SELECT pid, name FROM accounts"):
            p_i = int(r["pid"])
            nm = str(r["name"] or "").strip()
            if self._is_placeholder_account_name(nm, p_i):
                nm = kp_fb2.get(p_i, ("", ""))[0] or nm
            acc_names2[p_i] = nm
        for r_m in rdb.execute("SELECT DISTINCT pid FROM messages WHERE pid IS NOT NULL"):
            p_i = int(r_m[0])
            if p_i not in acc_names2 and p_i in kp_fb2:
                acc_names2[p_i] = kp_fb2[p_i][0]
        if any(t in ("вклад", "vklad") for t in terms):
            ph_cands2 = {
                p_i for p_i, nm in acc_names2.items()
                if (allowed_set is None or p_i in allowed_set) and self._is_placeholder_account_name(nm, p_i)
            }
            if ph_cands2:
                for p_vk in self._structural_vklad_placeholder_pids(ph_cands2):
                    acc_names2[p_vk] = f"ВКЛАД Профиль {p_vk}"
        match_pids = [
            p_i
            for p_i, nm in acc_names2.items()
            if (allowed_set is None or p_i in allowed_set)
            and any(t in (nm or "").lower() for t in terms)
        ]
        if pid not in match_pids:
            return []
        pid_list = ",".join(str(int(p)) for p in match_pids)
        me_list = ",".join(str(r[0]) for r in rdb.execute(
            "SELECT me_id FROM accounts WHERE me_id IS NOT NULL")) or "-1"
        rows = rdb.execute(
            f"""SELECT a.pid, m.sender, MIN(m.time) AS min_t, ch.title, c.name, c.phone
                FROM messages m
                JOIN accounts a ON a.pid = m.pid
                JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                LEFT JOIN contacts c ON c.user_id = m.sender
                WHERE UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'
                  AND m.chat_id > 0
                  AND ch.chat_id > 0
                  AND m.sender IS NOT NULL
                  AND m.sender > 0
                  AND m.sender != 543835
                  AND m.chat_id != 543835
                  AND m.time IS NOT NULL
                  AND m.sender NOT IN ({me_list})
                  AND m.chat_id NOT IN ({me_list})
                  AND (ch.peer_id IS NULL OR (ch.peer_id > 0 AND ch.peer_id != 543835 AND ch.peer_id NOT IN ({me_list})))
                  AND a.pid IN ({pid_list})
                GROUP BY a.pid, m.sender, ch.title, c.name, c.phone"""
        ).fetchall()
        first_by_sender: dict[int, tuple[int, int, str | None, str | None]] = {}
        for r in rows:
            if is_excluded_lead_dialog_title(r[3]) or is_excluded_lead_dialog_title(r[4]):
                continue
            p_int = int(r[0])
            s_id = int(r[1])
            t_val = int(r[2])
            prev = first_by_sender.get(s_id)
            if prev is None or (t_val, p_int) < (prev[0], prev[1]):
                first_by_sender[s_id] = (t_val, p_int, r[4], r[5])
        out_clients = [
            {
                "user_id": s_id,
                "name": cname or ("ID " + str(s_id)),
                "phone": cphone,
                "first_time": t_val,
            }
            for s_id, (t_val, p_int, cname, cphone) in first_by_sender.items()
            if p_int == pid and t_val >= win_start
        ]
        out_clients.sort(key=lambda x: -x["first_time"])
        return out_clients

    def vklad_reach(self, peer_id: int, terms: list[str],
                    allowed_pids: set[int] | list[int] | None = None) -> int:
        """On how many DIFFERENT accounts whose name matches `terms` («вклад»/«vklad») this person has a dialog —
        shown in the chat header of a вклад account («сколько раз обращался на вклады»). Read from contact_accounts,
        so it stays counted even after the client deletes the chat or writes to another вклад."""
        terms = [str(t).strip().lower() for t in (terms or []) if str(t).strip()]
        if not peer_id or not terms:
            return 0
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        if allowed_set is not None and not allowed_set:
            return 0
        rdb = self._r()
        pids = [
            int(r["pid"]) for r in rdb.execute("SELECT pid, name FROM accounts")
            if (allowed_set is None or int(r["pid"]) in allowed_set)
            and any(t in (r["name"] or "").lower() for t in terms)
        ]  # Python match: sqlite LOWER is ASCII-only
        if not pids:
            return 0
        pl = ",".join(str(int(p)) for p in pids)
        r = rdb.execute(f"SELECT COUNT(DISTINCT pid) FROM contact_accounts WHERE user_id=? AND pid IN ({pl})",
                        (int(peer_id),)).fetchone()
        return (r or [0])[0]

    def restriction_notices(self, since_ms: int) -> list[dict]:
        """Recent archived system messages from MAX «Безопасность» about profile restrictions — BOTH
        «Ваш профиль временно ограничен …» AND «С Вашего профиля сняты ограничения» — ordered chronologically
        (oldest to newest) so `scan_restrictions` applies restrictions and lifts them when «сняты ограничения» arrives."""
        rows = self._r().execute(
            "SELECT pid, text, time AS t FROM messages "
            "WHERE time >= ? AND text IS NOT NULL AND ("
            "  sender = 543835 OR text LIKE '%профил%' OR text LIKE '%Профил%' "
            "  OR text LIKE '%огранич%' OR text LIKE '%Огранич%'"
            ") ORDER BY time ASC, msg_id ASC",
            (since_ms,),
        ).fetchall()
        out: list[dict] = []
        for r in rows:
            txt = r["text"] or ""
            low = " ".join(txt.lower().split())
            if "огранич" not in low:
                continue
            is_restr = "профил" in low and (
                "временно ограничен" in low
                or "только тем" in low
                or "восстановить профиль" in low
                or "восстановление профиля" in low
                or "возможности профиля ограничены" in low
            )
            is_lifted = (not is_restr) and ("будут сняты" not in low) and (
                "сняты ограничения" in low
                or "ограничения сняты" in low
                or "сняли ограничения" in low
                or ("профил" in low and ("снят" in low or "сняли" in low) and "огранич" in low)
            )
            if is_restr or is_lifted:
                out.append({"pid": int(r["pid"]), "text": txt, "time": int(r["t"] or 0), "lifted": bool(is_lifted)})
        return out

    def has_client_reply(self, pid: int, chat_id: int) -> bool:
        """Returns True if the peer/client has ever sent at least one message in this chat."""
        try:
            rdb = self._r()
            row = rdb.execute(
                "SELECT 1 FROM messages m JOIN accounts a ON a.pid = m.pid "
                "WHERE m.pid = ? AND m.chat_id = ? AND m.sender IS NOT NULL AND m.sender <> a.me_id LIMIT 1",
                (pid, chat_id)
            ).fetchone()
            return row is not None
        except Exception:
            return True  # on error, fail open to avoid falsely blocking legitimate chats

    def recent_sent_count(self, pid: int, window_s: int = 3600) -> int:
        """Count messages sent by this account in the rolling window (e.g. 1 hour)."""
        import time as _t
        try:
            rdb = self._r()
            since_ms = int((_t.time() - window_s) * 1000)
            row = rdb.execute(
                "SELECT COUNT(*) AS c FROM messages m JOIN accounts a ON a.pid = m.pid "
                "WHERE m.pid = ? AND m.sender = a.me_id AND m.time >= ?",
                (pid, since_ms)
            ).fetchone()
            return int(row["c"]) if row else 0
        except Exception:
            return 0

    def account_risk(self, now_ms: int | None = None, baseline_days: int = 7) -> list[dict]:
        """Raw per-account signals used to judge how likely MAX is to ban/flag an account as «переактив».
        Everything is read from the archive (no network). The caller (webapp) turns these into a score, since it
        also knows the live block count and the current problem/restriction state. All day/hour math is MSK.

        Per account: out_today/in_today (sent/received in dialogs today), out_base_day (avg sent/day over the
        baseline), uniq_recip_today (distinct people written to today), offhours_out (sent outside 10–22 MSK today),
        out_dialogs_today/out_dialogs_recent (dialogs YOU messaged today / in the baseline window),
        unans_today/unans_recent (of those, how many the client NEVER answered = unanswered outreach), dup_msgs
        (outgoing texts sent to ≥3 different dialogs today — template/mass messaging), age_days (days since this
        account's earliest archived message)."""
        import datetime
        rdb = self._r()
        MSK = self.MSK_OFFSET_S
        if now_ms is None:
            now_ms = int(datetime.datetime.now().timestamp() * 1000)
        today = ((now_ms // 1000 + MSK) // 86400 * 86400 - MSK) * 1000
        base_start = today - max(1, baseline_days) * 86_400_000
        since_1h = now_ms - 3_600_000
        WORK = "CAST(strftime('%H', m.time/1000, 'unixepoch', '+3 hours') AS INTEGER) BETWEEN 10 AND 21"
        acc: dict[int, dict] = {}
        for r in rdb.execute("SELECT pid, name, me_id FROM accounts"):
            acc[r["pid"]] = {"pid": r["pid"], "name": r["name"] or ("Профиль " + str(r["pid"])), "me_id": r["me_id"],
                             "out_today": 0, "in_today": 0, "out_base_day": 0.0, "uniq_recip_today": 0,
                             "offhours_out": 0, "out_dialogs_today": 0, "unans_today": 0,
                             "out_dialogs_recent": 0, "unans_recent": 0, "dup_msgs": 0, "age_days": None,
                             "sent_1h": 0}
        # volume / unique recipients / off-hours / baseline (one grouped pass over dialog messages)
        for r in rdb.execute(
                f"""SELECT m.pid AS pid,
                      SUM(CASE WHEN m.sender=a.me_id AND m.time>=? THEN 1 ELSE 0 END) AS out_today,
                      SUM(CASE WHEN m.sender IS NOT NULL AND m.sender<>a.me_id AND m.time>=? THEN 1 ELSE 0 END) AS in_today,
                      SUM(CASE WHEN m.sender=a.me_id AND m.time>=? AND NOT({WORK}) THEN 1 ELSE 0 END) AS offhours_out,
                      COUNT(DISTINCT CASE WHEN m.sender=a.me_id AND m.time>=? THEN ch.peer_id END) AS uniq_recip,
                      SUM(CASE WHEN m.sender=a.me_id AND m.time>=? AND m.time<? THEN 1 ELSE 0 END) AS out_base,
                      SUM(CASE WHEN m.sender=a.me_id AND m.time>=? THEN 1 ELSE 0 END) AS sent_1h
                    FROM messages m JOIN accounts a ON a.pid=m.pid
                    JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id
                    WHERE ch.type='DIALOG' GROUP BY m.pid""",
                (today, today, today, today, base_start, today, since_1h)):
            d = acc.get(r["pid"])
            if d:
                d["out_today"], d["in_today"] = r["out_today"] or 0, r["in_today"] or 0
                d["offhours_out"], d["uniq_recip_today"] = r["offhours_out"] or 0, r["uniq_recip"] or 0
                d["out_base_day"] = round((r["out_base"] or 0) / max(1, baseline_days), 1)
                d["sent_1h"] = r["sent_1h"] or 0
        # «Who wrote first» is unreliable (the archive may not hold a dialog from its very start), so use the ROBUST
        # outreach signal instead: dialogs YOU messaged where the client NEVER replied = unanswered outreach (the
        # clearest spam/«переактив» marker — you writing to people who don't respond). Plain GROUP BY (only SUM/MAX
        # aggregates → no bare-column ambiguity).
        for r in rdb.execute(
                """SELECT pid,
                     SUM(CASE WHEN my_today>0 THEN 1 ELSE 0 END) AS out_dialogs_today,
                     SUM(CASE WHEN my_today>0 AND got_in=0 THEN 1 ELSE 0 END) AS unans_today,
                     SUM(CASE WHEN my_recent>0 THEN 1 ELSE 0 END) AS out_dialogs_recent,
                     SUM(CASE WHEN my_recent>0 AND got_in=0 THEN 1 ELSE 0 END) AS unans_recent
                   FROM (
                     SELECT m.pid AS pid,
                       SUM(CASE WHEN m.sender=a.me_id AND m.time>=? THEN 1 ELSE 0 END) AS my_today,
                       SUM(CASE WHEN m.sender=a.me_id AND m.time>=? THEN 1 ELSE 0 END) AS my_recent,
                       MAX(CASE WHEN m.sender IS NOT NULL AND m.sender<>a.me_id THEN 1 ELSE 0 END) AS got_in
                     FROM messages m JOIN accounts a ON a.pid=m.pid
                     JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id
                     WHERE ch.type='DIALOG' GROUP BY m.pid, m.chat_id
                   ) GROUP BY pid""", (today, base_start)):
            d = acc.get(r["pid"])
            if d:
                d["out_dialogs_today"] = r["out_dialogs_today"] or 0
                d["unans_today"] = r["unans_today"] or 0
                d["out_dialogs_recent"] = r["out_dialogs_recent"] or 0
                d["unans_recent"] = r["unans_recent"] or 0
        # template/mass messaging: the same outgoing text sent to ≥3 different dialogs today
        for r in rdb.execute(
                """SELECT pid, SUM(c) AS dup FROM (
                     SELECT m.pid AS pid, COUNT(DISTINCT m.chat_id) AS c
                     FROM messages m JOIN accounts a ON a.pid=m.pid
                     WHERE m.sender=a.me_id AND m.time>=? AND m.text IS NOT NULL AND m.text<>''
                     GROUP BY m.pid, m.text HAVING c>=3) GROUP BY pid""", (today,)):
            d = acc.get(r["pid"])
            if d:
                d["dup_msgs"] = r["dup"] or 0
        for r in rdb.execute("SELECT pid, MIN(time) AS t0 FROM messages GROUP BY pid"):
            d = acc.get(r["pid"])
            if d and r["t0"]:
                d["age_days"] = round(max(0, now_ms - r["t0"]) / 86_400_000, 1)
        return list(acc.values())

    def chat(self, pid: int, me_id: int | None, c: dict) -> None:
        ctype = c.get("type") or ""
        peer = None
        if ctype == "DIALOG":
            parts = c.get("participants")
            p_cnt = c.get("participantsCount") if c.get("participantsCount") is not None else c.get("participants_count")
            if p_cnt == 1 and me_id:
                peer = int(me_id)
            elif isinstance(parts, dict) and len(parts) > 0:
                peer = next((int(u) for u in parts if int(u) != me_id), int(me_id) if me_id else None)
            elif isinstance(parts, (list, tuple, set)) and len(parts) > 0:
                peer = next((int(u) for u in parts if int(u) != me_id), int(me_id) if me_id else None)
            if peer is None and c.get("peer") is not None:
                try:
                    peer = int(c["peer"])
                except (ValueError, TypeError):
                    peer = None
            if peer is None and not parts and me_id and c.get("id"):
                try:
                    cid_i = int(c["id"])
                    if cid_i > 0:
                        peer = cid_i
                except (ValueError, TypeError):
                    peer = None
        status = c.get("status")
        now = int(time.time() * 1000)
        gone = now if status in GONE_STATUSES else 0
        avatar_url = (
            c.get("baseIconUrl")
            or c.get("baseRawIconUrl")
            or c.get("iconUrl")
            or c.get("base_icon_url")
            or c.get("base_raw_icon_url")
            or c.get("avatar_url")
            or None
        )
        with self._write_lock:
            self.db.execute(
                "INSERT INTO chats (pid, chat_id, type, title, peer_id, owner, status, seen, gone, avatar_url) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT (pid, chat_id) DO UPDATE SET type=excluded.type, title=COALESCE(excluded.title, title), "
                "peer_id=COALESCE(excluded.peer_id, peer_id), owner=COALESCE(excluded.owner, owner), status=COALESCE(excluded.status, status), "
                "seen=CASE WHEN excluded.seen > 0 THEN excluded.seen ELSE seen END, "
                "gone=CASE WHEN excluded.gone > 0 THEN COALESCE(NULLIF(gone, 0), excluded.gone) "
                "WHEN excluded.seen > 0 THEN 0 ELSE gone END, "
                "avatar_url=COALESCE(excluded.avatar_url, chats.avatar_url)",
                (pid, int(c["id"]), ctype, c.get("title"), peer, c.get("owner"), status,
                 now if c.get("_listed") else 0, gone, str(avatar_url) if avatar_url else None))
            self._maybe_commit()

    def mark_missing(self, pid: int, present: set[int]) -> int:
        """Chats of this account that MAX no longer lists (deleted, or the person deleted the dialog) — called only
        with the account's complete chat list. Returns how many were newly marked."""
        now = int(time.time() * 1000)
        active_cutoff = now - 15 * 60 * 1000
        # Protection against false alarms:
        # - seen > 0: only chats that have completed at least one chat list cycle can be declared missing from it
        # - newest < active_cutoff: chats with activity in the last 15 min are alive and actively conversing
        # - status != 'ACTIVE': active chats are not deleted
        with self._write_lock:
            rows = [r[0] for r in self.db.execute(
                "SELECT chat_id FROM chats "
                "WHERE pid=? AND gone=0 AND type != 'CHANNEL' "
                "  AND seen > 0 "
                "  AND (newest IS NULL OR newest < ?) "
                "  AND (status IS NULL OR status != 'ACTIVE')", (pid, active_cutoff)) if r[0] not in present]
            if rows:
                self.db.executemany("UPDATE chats SET gone=? WHERE pid=? AND chat_id=?", [(now, pid, c) for c in rows])
                self._maybe_commit()
                logger.info("[ARCHIVE] mark_missing pid=%s: помечены как gone=%d (чаты: %s)", pid, len(rows), rows[:10])
            return len(rows)

    def take_gone_notifications(self, pid: int) -> list[dict]:
        """Personal dialogs of this account that JUST became gone (the client deleted/left/closed the dialog) and were
        not announced yet. Marks them announced and returns [{chat_id, peer_id, status, name}] so the bot notifies each
        exactly once. Covers both ways a chat goes: MAX stopped listing it (mark_missing) or its status is REMOVED/
        LEFT/CLOSED (set by chat())."""
        with self._write_lock:
            rows = self.db.execute(
                "SELECT ch.chat_id, ch.peer_id, ch.status, c.name FROM chats ch "
                "LEFT JOIN contacts c ON c.user_id = ch.peer_id "
                "WHERE ch.pid=? AND ch.gone>0 AND ch.gone_notified=0 AND ch.type='DIALOG'", (pid,)).fetchall()
            out = [{"chat_id": r["chat_id"], "peer_id": r["peer_id"], "status": r["status"],
                    "name": r["name"] or (f"id {r['peer_id']}" if r["peer_id"] else "диалог")} for r in rows]
            if out:
                self.db.executemany("UPDATE chats SET gone_notified=1 WHERE pid=? AND chat_id=?",
                                    [(pid, r["chat_id"]) for r in out])
                self._maybe_commit()
            return out

    def mark_cleared(self, pid: int, chat_id: int) -> None:
        """Flag that the client cleared this chat (MAX dropped the old messages we still hold). Set once."""
        with self._write_lock:
            self.db.execute("UPDATE chats SET cleared=? WHERE pid=? AND chat_id=? AND cleared=0",
                            (int(time.time() * 1000), pid, chat_id))
            self._maybe_commit()

    def take_cleared_notifications(self, pid: int) -> list[dict]:
        """Personal dialogs just detected as cleared (cleared>0, not yet announced). Marks them announced and returns
        [{chat_id, name, archived}] (archived = messages we still keep) so the bot notifies each once."""
        with self._write_lock:
            rows = self.db.execute(
                "SELECT ch.chat_id, ch.peer_id, c.name, "
                "(SELECT COUNT(*) FROM messages m WHERE m.pid=ch.pid AND m.chat_id=ch.chat_id AND m.deleted=0) AS archived "
                "FROM chats ch LEFT JOIN contacts c ON c.user_id = ch.peer_id "
                "WHERE ch.pid=? AND ch.cleared>0 AND ch.cleared_notified=0 AND ch.type='DIALOG'", (pid,)).fetchall()
            out = [{"chat_id": r["chat_id"], "peer_id": r["peer_id"], "archived": r["archived"],
                    "name": r["name"] or (f"id {r['peer_id']}" if r["peer_id"] else "диалог")} for r in rows]
            if out:
                self.db.executemany("UPDATE chats SET cleared_notified=1 WHERE pid=? AND chat_id=?",
                                    [(pid, r["chat_id"]) for r in out])
                self._maybe_commit()
            return out

    def message(self, pid: int, me_id: int | None, chat_id: int, m: dict) -> list[tuple[int, dict]]:
        """Save (or update) one raw MAX message. Returns attachments to fetch to disk: [(index, attach), ...]."""
        mid = str(m.get("id"))
        if mid in ("None", ""):
            return []
        link = m.get("link") or {}
        inner = link.get("message") or {}
        text = m.get("text") or ""
        attaches = list(m.get("attaches") or [])
        if link.get("type") == "FORWARD":
            text = text or inner.get("text") or ""
            fwd_chat = link.get("chatId") or link.get("chat_id")
            fwd_msg = inner.get("id")
            for ia in (inner.get("attaches") or []):
                ia_copy = dict(ia)
                if fwd_chat and "_fwd_chat_id" not in ia_copy:
                    ia_copy["_fwd_chat_id"] = fwd_chat
                if fwd_msg and "_fwd_msg_id" not in ia_copy:
                    ia_copy["_fwd_msg_id"] = fwd_msg
                attaches.append(ia_copy)
        status = m.get("status")
        r_info = m.get("reactionInfo")
        r_json = json.dumps(r_info, ensure_ascii=False) if (isinstance(r_info, dict) and r_info.get("counters")) else None
        with self._write_lock:
            row = self.db.execute("SELECT text, orig_text, deleted, reactions FROM messages WHERE pid=? AND msg_id=?", (pid, mid)).fetchone()
            if row is not None:
                now_ms = int(time.time() * 1000)
                if status == "REMOVED" and not row["deleted"]:
                    self.db.execute(
                        "UPDATE messages SET deleted=1, saved=MAX(COALESCE(saved, 0), ?) WHERE pid=? AND msg_id=?",
                        (now_ms, pid, mid),
                    )
                elif text and text != row["text"]:
                    self.db.execute(
                        "UPDATE messages SET text=?, orig_text=COALESCE(orig_text, ?), edited=1, "
                        "reactions=COALESCE(?, reactions), saved=MAX(COALESCE(saved, 0), ?) WHERE pid=? AND msg_id=?",
                        (text, row["text"], r_json, now_ms, pid, mid),
                    )
                elif "reactionInfo" in m and r_json != row["reactions"]:
                    self.db.execute(
                        "UPDATE messages SET reactions=?, saved=MAX(COALESCE(saved, 0), ?) WHERE pid=? AND msg_id=?",
                        (r_json, now_ms, pid, mid),
                    )
                self._maybe_commit()
                return []
            if status == "REMOVED" and not text and not attaches:
                return []  # a deletion stub we never saw when it was alive — nothing to keep
            sender = m.get("sender")
            t = int(m.get("time") or 0)
            slim_link = None
            if link.get("type"):
                slim_link = {
                    "type": link.get("type"),
                    "text": (inner.get("text") or "")[:500],
                    "sender": inner.get("sender"),
                    "chatName": link.get("chatName") or link.get("chat_name"),
                    "chatId": link.get("chatId") or link.get("chat_id"),
                    "id": inner.get("id"),
                }
            self.db.execute(
                "INSERT INTO messages (pid, chat_id, msg_id, time, sender, text, kind, attaches, link, reactions, edited, deleted, saved) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (pid, chat_id, mid, t, sender, text, _kind(attaches), json.dumps([_slim(a) for a in attaches], ensure_ascii=False),
                 json.dumps(slim_link, ensure_ascii=False) if slim_link else None, r_json, int(status == "EDITED"),
                 int(status == "REMOVED"), int(time.time() * 1000)))
            # The presence of a message confirms the chat is active: reset gone and ensure peer_id is set
            self.db.execute("UPDATE chats SET newest=MAX(newest, ?), oldest=CASE WHEN oldest=0 OR oldest>? THEN ? ELSE oldest END, "
                            "gone=0, gone_notified=0 WHERE pid=? AND chat_id=?", (t, t, t, pid, chat_id))
            peer = self.db.execute("SELECT peer_id, type, owner FROM chats WHERE pid=? AND chat_id=?", (pid, chat_id)).fetchone()
            calc_peer = None
            is_own_group = False
            if peer:
                if peer["peer_id"]:
                    calc_peer = int(peer["peer_id"])
                elif peer["type"] == "DIALOG" and me_id:
                    try:
                        calc_peer = int(chat_id)
                        self.db.execute("UPDATE chats SET peer_id=? WHERE pid=? AND chat_id=?", (calc_peer, pid, chat_id))
                    except (ValueError, TypeError):
                        pass
                if peer["type"] in ("CHAT", "CHANNEL") and (me_id is None or peer["owner"] == me_id):
                    is_own_group = True
            elif chat_id < 0:
                is_own_group = True

            people = {int(sender)} if sender and sender != me_id else set()
            if calc_peer and (not me_id or calc_peer != me_id):
                people.add(calc_peer)
            for uid in people:
                self.db.execute("INSERT INTO contact_accounts VALUES (?, ?, ?, ?) ON CONFLICT (user_id, pid) DO UPDATE SET "
                                "last_time=MAX(last_time, excluded.last_time), chat_id=CASE WHEN excluded.last_time>=last_time "
                                "THEN excluded.chat_id ELSE chat_id END", (uid, pid, chat_id, t))
            self._maybe_commit()

        # Files to disk: all FILE attachments; for forwarded messages or own groups/channels, also download PHOTO (checks/receipts)
        is_fwd = bool(link and link.get("type") == "FORWARD")
        to_download = []
        for i, a in enumerate(attaches):
            atype = a.get("_type")
            if atype == "FILE":
                to_download.append((i, a))
            elif atype == "PHOTO" and (is_fwd or is_own_group):
                to_download.append((i, a))
        return to_download

    def deleted(self, pid: int, msg_ids: list[Any]) -> None:
        now_ms = int(time.time() * 1000)
        with self._write_lock:
            self.db.executemany(
                "UPDATE messages SET deleted=1, saved=MAX(COALESCE(saved, 0), ?) WHERE pid=? AND msg_id=?",
                [(now_ms, pid, str(i)) for i in msg_ids if i is not None],
            )
            self._maybe_commit()

    def contacts(self, users: list[Any]) -> None:
        now = int(time.time())
        with self._write_lock:
            for u in users:
                if isinstance(u, dict):
                    if u.get("is_bot") or u.get("bot"):
                        continue
                    uid = u.get("id")
                    if not uid:
                        continue
                    name = display_name(_UserView(u))
                    raw_phone = u.get("phone")
                    phone = (str(raw_phone) if str(raw_phone).startswith("+") else f"+{raw_phone}") if raw_phone else None
                    seen = (u.get("presence") or {}).get("seen") or u.get("seen")
                    un_d = str(u.get("username") or "").strip().lstrip("@")
                    if un_d.lower().endswith("bot"):
                        continue
                    link_val = str(u["link"]) if u.get("link") else (f"@{un_d}" if un_d else None)
                    about = u.get("description")
                    avatar_url = (
                        u.get("baseUrl")
                        or u.get("baseRawUrl")
                        or u.get("base_url")
                        or u.get("base_raw_url")
                        or u.get("photoUrl")
                        or u.get("avatar_url")
                        or None
                    )
                else:
                    if getattr(u, "is_bot", False) or getattr(u, "bot", False):
                        continue
                    uid = getattr(u, "id", None)
                    if not uid:
                        continue
                    name = display_name(u)
                    raw_phone = getattr(u, "phone", None)
                    phone = (str(raw_phone) if str(raw_phone).startswith("+") else f"+{raw_phone}") if raw_phone else None
                    seen = getattr(u, "seen", None)
                    un_u = str(getattr(u, "username", "") or "").strip().lstrip("@")
                    if un_u.lower().endswith("bot"):
                        continue
                    link_val = str(getattr(u, "link", "")) if getattr(u, "link", None) else (f"@{un_u}" if un_u else None)
                    about = getattr(u, "description", None)
                    avatar_url = getattr(u, "base_url", None) or getattr(u, "base_raw_url", None)
                in_contacts = 1 if (phone or seen) else 0
                self.db.execute(
                    "INSERT INTO contacts (user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (user_id) DO UPDATE SET "
                    "name=CASE WHEN excluded.name IS NULL OR excluded.name LIKE 'id %' OR excluded.name='неизвестный' THEN contacts.name "
                    "ELSE excluded.name END, "
                    "phone=COALESCE(excluded.phone, phone), link=COALESCE(excluded.link, link), "
                    "about=COALESCE(excluded.about, about), updated=excluded.updated, "
                    "seen=COALESCE(excluded.seen, seen), "
                    "in_contacts=CASE WHEN excluded.phone IS NOT NULL OR excluded.seen IS NOT NULL THEN 1 ELSE in_contacts END, "
                    "avatar_url=COALESCE(excluded.avatar_url, contacts.avatar_url)",
                    (int(uid), name, phone, link_val, about, now, seen, in_contacts,
                     str(avatar_url) if avatar_url else None))
            self._maybe_commit()

    def save_avatar(self, user_id: int, data: bytes, url: str | None = None) -> str | None:
        """Compress `data` into a low-quality 64×64 JPEG thumbnail, write to `avatars/u_<user_id>.jpg`,
        and record `avatar_path` (relative to `self.root`) in `contacts`."""
        if not user_id or not data:
            return None
        uid = int(user_id)
        compressed = compress_avatar(data, size=64, quality=55)
        if not compressed:
            return None
        self.avatars.mkdir(parents=True, exist_ok=True)
        fname = f"u_{uid}.jpg"
        path = self.avatars / fname
        try:
            path.write_bytes(compressed)
        except Exception:
            logger.debug("архив: не удалось записать аватар u_%s", uid, exc_info=True)
            return None
        rel = f"avatars/{fname}"
        now = int(time.time())
        with self._write_lock:
            self.db.execute(
                "INSERT INTO contacts (user_id, name, updated, avatar_url, avatar_path) VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT (user_id) DO UPDATE SET "
                "avatar_path=excluded.avatar_path, avatar_url=COALESCE(excluded.avatar_url, contacts.avatar_url)",
                (uid, f"id {uid}", now, str(url) if url else None, rel),
            )
            self._maybe_commit()
        return rel

    def save_chat_avatar(self, pid: int, chat_id: int, data: bytes, url: str | None = None) -> str | None:
        """Compress `data` into a low-quality 64×64 JPEG thumbnail, write to `avatars/c_<pid>_<chat_id>.jpg`,
        and record `avatar_path` (relative to `self.root`) in `chats`."""
        if not pid or not chat_id or not data:
            return None
        compressed = compress_avatar(data, size=64, quality=55)
        if not compressed:
            return None
        self.avatars.mkdir(parents=True, exist_ok=True)
        fname = f"c_{int(pid)}_{int(chat_id)}.jpg"
        path = self.avatars / fname
        try:
            path.write_bytes(compressed)
        except Exception:
            logger.debug("архив: не удалось записать аватар чата %s/%s", pid, chat_id, exc_info=True)
            return None
        rel = f"avatars/{fname}"
        with self._write_lock:
            self.db.execute(
                "UPDATE chats SET avatar_path=?, avatar_url=COALESCE(?, avatar_url) WHERE pid=? AND chat_id=?",
                (rel, str(url) if url else None, int(pid), int(chat_id)),
            )
            self._maybe_commit()
        return rel

    def get_avatar_path(self, user_id: int | None = None, pid: int | None = None, chat_id: int | None = None) -> str | None:
        """Return relative path (`avatars/...`) to a cached low-quality avatar if present on disk, else None."""
        rdb = self._r()
        if user_id:
            row = rdb.execute("SELECT avatar_path FROM contacts WHERE user_id=?", (int(user_id),)).fetchone()
            rel = row["avatar_path"] if row else None
            if rel and (self.root / rel).exists():
                return str(rel)
            fallback = f"avatars/u_{int(user_id)}.jpg"
            if (self.root / fallback).exists():
                return fallback
        if pid and chat_id:
            row = rdb.execute("SELECT avatar_path, peer_id FROM chats WHERE pid=? AND chat_id=?",
                              (int(pid), int(chat_id))).fetchone()
            if row:
                rel = row["avatar_path"]
                if rel and (self.root / rel).exists():
                    return str(rel)
                if row["peer_id"]:
                    return self.get_avatar_path(user_id=int(row["peer_id"]))
            fallback = f"avatars/c_{int(pid)}_{int(chat_id)}.jpg"
            if (self.root / fallback).exists():
                return fallback
        return None

    def has_avatar(self, user_id: int) -> bool:
        return self.get_avatar_path(user_id=user_id) is not None

    def has_chat_avatar(self, pid: int, chat_id: int) -> bool:
        return self.get_avatar_path(pid=pid, chat_id=chat_id) is not None

    def set_reaction(self, pid: int, chat_id: int, msg_id: int | str, reaction_info: dict | None) -> None:
        """Persist updated `reactionInfo` JSON on a message so warm startup and «Ждут» never lose reactions."""
        mid = str(msg_id)
        r_json = json.dumps(reaction_info, ensure_ascii=False) if (isinstance(reaction_info, dict) and reaction_info.get("counters")) else None
        now_ms = int(time.time() * 1000)
        with self._write_lock:
            self.db.execute(
                "UPDATE messages SET reactions=?, saved=MAX(COALESCE(saved, 0), ?) WHERE pid=? AND msg_id=?",
                (r_json, now_ms, int(pid), mid),
            )
            self._maybe_commit()

    def ingest_live_snapshot(
        self,
        pid: int,
        account_name: str | None = None,
        me_id: int | None = None,
        folder: str | None = None,
        chats: list[dict] | None = None,
        users: list[Any] | None = None,
        messages_by_chat: dict[int, list[dict]] | None = None,
    ) -> list[tuple[int, str, int, dict]]:
        """Immediately persist live chats, contacts, and messages into the archive in a single transaction."""
        downloads: list[tuple[int, str, int, dict]] = []
        with self._write_lock, self.transaction():
            if account_name or me_id is not None:
                self.account(int(pid), account_name or f"Профиль {pid}", me_id, folder=folder)
            for c in chats or []:
                if not isinstance(c, dict) or c.get("id") is None:
                    continue
                ct_up = str(c.get("type") or "").upper()
                if ct_up in ("BOT", "CHANNEL"):
                    # Keep existing row's type updated so previously-saved dialogs get hidden, don't insert new ones
                    self.db.execute(
                        "UPDATE chats SET type=?, owner=0 WHERE pid=? AND chat_id=?",
                        (ct_up, int(pid), int(c["id"])),
                    )
                    continue
                if (ct_up in ("CHAT", "GROUP", "SUPERGROUP") or int(c["id"]) < 0) and (
                    c.get("owner") is None
                    or me_id is None
                    or int(c.get("owner") or 0) <= 0
                    or int(c.get("owner") or 0) != int(me_id or 0)
                ):
                    self.db.execute(
                        "UPDATE chats SET owner=0 WHERE pid=? AND chat_id=?",
                        (int(pid), int(c["id"])),
                    )
                    continue
                self.chat(int(pid), me_id, c)
                lm_c = c.get("lastMessage")
                if isinstance(lm_c, dict) and lm_c.get("id") is not None:
                    self.message(int(pid), me_id, int(c["id"]), lm_c)
            if users:
                self.contacts(users)
            for cid, msgs in (messages_by_chat or {}).items():
                if not msgs:
                    continue
                c_int = int(cid)
                st_cur = self.chat_state(int(pid), c_int)
                if st_cur is None:
                    if c_int < 0:
                        # Unverified group/channel push (`chat_id < 0` without a known owned `chats` row) — never synthesize
                        continue
                    ctype = "DIALOG"
                    peer = c_int if c_int > 0 else None
                    parts = {}
                    if peer:
                        parts[str(peer)] = 0
                    if me_id:
                        parts[str(me_id)] = 0
                    self.chat(int(pid), me_id, {"id": c_int, "type": ctype, "participants": parts, "peer": peer})
                elif c_int < 0:
                    ch_row = self.db.execute(
                        "SELECT type, owner FROM chats WHERE pid=? AND chat_id=?", (int(pid), c_int)
                    ).fetchone()
                    if not ch_row or ch_row["owner"] is None or me_id is None or int(ch_row["owner"] or 0) <= 0 or int(ch_row["owner"]) != int(me_id):
                        continue
                for m in msgs:
                    if not isinstance(m, dict) or m.get("id") is None:
                        continue
                    mid = str(m.get("id"))
                    for idx, a in self.message(int(pid), me_id, c_int, m):
                        downloads.append((c_int, mid, idx, a))
        return downloads

    def file(self, pid: int, msg_id: str, idx: int, kind: str, name: str, path: Path, size: int) -> None:
        with self._write_lock:
            self.db.execute("INSERT OR REPLACE INTO files VALUES (?, ?, ?, ?, ?, ?, ?)",
                            (pid, msg_id, idx, kind, name, str(path.relative_to(self.root)), size))
            self._maybe_commit()

    def has_file(self, pid: int, msg_id: str, idx: int) -> bool:
        return self._r().execute("SELECT 1 FROM files WHERE pid=? AND msg_id=? AND idx=?", (pid, msg_id, idx)).fetchone() is not None

    def mark_complete(self, pid: int, chat_id: int) -> None:
        with self._write_lock:
            self.db.execute("UPDATE chats SET complete=1 WHERE pid=? AND chat_id=?", (pid, chat_id))
            self._maybe_commit()

    def save_ocr(self, pid: int, chat_id: int, msg_id: str, url: str, text: str, summary: str = "") -> None:
        text = (text or "").strip()
        if not text or text == "(текст на фото не обнаружен)":
            return
        now = int(time.time() * 1000)
        with self._write_lock:
            self.db.execute(
                "INSERT INTO photo_ocr (pid, chat_id, msg_id, url, text, summary, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (pid, msg_id) DO UPDATE SET "
                "text=excluded.text, summary=excluded.summary, url=excluded.url, created_at=excluded.created_at",
                (pid, chat_id, str(msg_id), url or "", text, summary, now))
            self._maybe_commit()

    def get_ocr(self, pid: int, msg_id: str) -> dict | None:
        row = self._r().execute(
            "SELECT text, summary, url, created_at FROM photo_ocr WHERE pid=? AND msg_id=?",
            (pid, str(msg_id))).fetchone()
        if not row:
            return None
        d = dict(row)
        txt = (d.get("text") or "").strip()
        if not txt or txt == "(текст на фото не обнаружен)":
            return None
        return d

    def get_chat_ocr(self, pid: int, chat_id: int) -> dict[str, dict]:
        rows = self._r().execute(
            "SELECT msg_id, text, summary FROM photo_ocr WHERE pid=? AND chat_id=? AND text != '' AND text != '(текст на фото не обнаружен)'",
            (pid, chat_id)).fetchall()
        return {r["msg_id"]: {"text": r["text"], "summary": r["summary"]} for r in rows}

    def photos_without_ocr(self, limit: int = 500) -> list[dict]:
        """Find messages containing photos that do not have an OCR record yet."""
        rows = self._r().execute(
            "SELECT m.pid, m.chat_id, m.msg_id, m.attaches, m.time FROM messages m "
            "WHERE m.kind LIKE '%фото%' AND NOT EXISTS ("
            "  SELECT 1 FROM photo_ocr o WHERE o.pid=m.pid AND o.msg_id=m.msg_id AND o.text != '' AND o.text != '(текст на фото не обнаружен)'"
            ") ORDER BY m.time DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ reading
    def chat_state(self, pid: int, chat_id: int) -> sqlite3.Row | None:
        return self._r().execute("SELECT * FROM chats WHERE pid=? AND chat_id=?", (pid, chat_id)).fetchone()

    def stale_contacts(self, ids: set[int]) -> list[int]:
        if not ids:
            return []
        fresh = {r[0] for r in self._r().execute(
            f"SELECT user_id FROM contacts WHERE updated > ? AND user_id IN ({','.join('?' * len(ids))})",
            (int(time.time()) - CONTACT_REFRESH, *ids))}
        return [i for i in ids if i not in fresh]

    def unknown_people(self, pid: int | None = None) -> list[int]:
        cutoff = int(time.time()) - CONTACT_REFRESH
        if pid is not None:
            return [r[0] for r in self._r().execute(
                "SELECT DISTINCT ca.user_id FROM contact_accounts ca LEFT JOIN contacts c ON c.user_id = ca.user_id "
                "WHERE ca.pid = ? AND (c.user_id IS NULL OR c.updated < ?)", (int(pid), cutoff))]
        return [r[0] for r in self._r().execute(
            "SELECT DISTINCT ca.user_id FROM contact_accounts ca LEFT JOIN contacts c ON c.user_id = ca.user_id "
            "WHERE c.user_id IS NULL OR c.updated < ?", (cutoff,))]

    def stats(self, allowed_pids: set[int] | list[int] | None = None) -> dict:
        rdb = self._r()
        one = lambda q: (rdb.execute(q).fetchone() or [0])[0]  # noqa: E731
        if allowed_pids is not None:
            clean_pids = sorted({int(x) for x in allowed_pids if x is not None})
            if not clean_pids:
                return {
                    "messages": 0,
                    "people": 0,
                    "with_phone": 0,
                    "in_contacts": 0,
                    "chats": 0,
                    "complete": 0,
                    "files": 0,
                }
            p_in = ",".join(str(x) for x in clean_pids)
            c_row = rdb.execute(
                f"SELECT COUNT(*), COUNT(phone), "
                f"COALESCE(SUM(CASE WHEN in_contacts = 1 OR phone IS NOT NULL OR seen IS NOT NULL THEN 1 ELSE 0 END), 0) "
                f"FROM contacts WHERE EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=contacts.user_id AND ca.pid IN ({p_in}))"
            ).fetchone() or (0, 0, 0)
            ch_row = rdb.execute(
                f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN complete=1 THEN 1 ELSE 0 END), 0) "
                f"FROM chats WHERE type != 'CHANNEL' AND pid IN ({p_in})"
            ).fetchone() or (0, 0)
            return {
                "messages": int(one(f"SELECT COUNT(*) FROM messages WHERE pid IN ({p_in})") or 0),
                "people": int(c_row[0] or 0),
                "with_phone": int(c_row[1] or 0),
                "in_contacts": int(c_row[2] or 0),
                "chats": int(ch_row[0] or 0),
                "complete": int(ch_row[1] or 0),
                "files": int(one(f"SELECT COUNT(*) FROM files WHERE pid IN ({p_in})") or 0),
            }
        c_row = rdb.execute(
            "SELECT COUNT(*), COUNT(phone), "
            "COALESCE(SUM(CASE WHEN in_contacts = 1 OR phone IS NOT NULL OR seen IS NOT NULL THEN 1 ELSE 0 END), 0) "
            "FROM contacts"
        ).fetchone() or (0, 0, 0)
        ch_row = rdb.execute(
            "SELECT COUNT(*), COALESCE(SUM(CASE WHEN complete=1 THEN 1 ELSE 0 END), 0) "
            "FROM chats WHERE type != 'CHANNEL'"
        ).fetchone() or (0, 0)
        return {
            "messages": int(one("SELECT COUNT(*) FROM messages") or 0),
            "people": int(c_row[0] or 0),
            "with_phone": int(c_row[1] or 0),
            "in_contacts": int(c_row[2] or 0),
            "chats": int(ch_row[0] or 0),
            "complete": int(ch_row[1] or 0),
            "files": int(one("SELECT COUNT(*) FROM files") or 0),
        }

    # a gap longer than this between an incoming message and my reply is a NEW conversation, not a «reply» — so
    # it is not counted toward response time (keeps the average honest; otherwise a 2-day-late message dominates).
    REPLY_MAX_MS = 24 * 3_600_000
    REPLY_LOOKBACK_MS = 3 * 86_400_000  # how far before the window to look for the incoming a reply answers

    MSK_OFFSET_S = 3 * 3600  # Moscow is a fixed UTC+3 (no DST since 2014) — all day/hour math is in MSK

    def analytics(self, days: int = 7, now_ms: int | None = None,
                  start_ms: int | None = None, end_ms: int | None = None,
                  allowed_pids: set[int] | list[int] | None = None) -> dict:
        """Personal activity analytics from the archive over a window of `days` whole MSK days ending today.
        «Incoming» = a message in a PRIVATE chat (DIALOG) whose sender is NOT any of your own accounts (a second
        account seen as a sender elsewhere, or a dialog between your own accounts, must not count). «Outgoing» =
        a message you sent in a dialog. «New people» = incoming senders whose earliest private message ever recorded
        is within the window. Response time = minutes from a client's first unanswered message to your reply, capped
        at 24 h. «Processed» = dialogs whose last message is yours (nothing waiting) vs all dialogs.

        Working hours: every metric is restricted to messages timestamped 10:00–22:00 MSK, EXCEPT the client-side
        incoming metrics (how many wrote me / how many people / new people — and when-they-write, what-they-send,
        most-active) which count the full 24 h (clients write at any hour, and that total should stay honest)."""
        import datetime
        rdb = self._r()
        one = lambda q, a=(): (rdb.execute(q, a).fetchone() or [0])[0]  # noqa: E731
        MSK = self.MSK_OFFSET_S
        if now_ms is None:
            now_ms = int(datetime.datetime.now().timestamp() * 1000)
        today = ((now_ms // 1000 + MSK) // 86400 * 86400 - MSK) * 1000  # start of the current MSK day, epoch ms
        day = 86_400_000
        if start_ms is not None and end_ms is not None and int(end_ms) > int(start_ms):
            # custom date range → whole MSK days from start..end (capped at today and 92 days)
            s_day = ((int(start_ms) // 1000 + MSK) // 86400 * 86400 - MSK) * 1000
            e_day = min(((int(end_ms) // 1000 + MSK) // 86400 * 86400 - MSK) * 1000, today)
            days = max(1, min(int((e_day - s_day) // day) + 1, 92))
            day_starts = [s_day + i * day for i in range(days)]
            win_end = min(now_ms + 1, day_starts[-1] + day)  # end of the last selected MSK day (never the future)
        else:
            days = max(1, min(int(days or 7), 92))
            day_starts = [today - d * day for d in range(days - 1, -1, -1)]
            win_end = now_ms + 1
        win_start = day_starts[0]  # start of the selected window
        # work-hours filter: the message's MSK hour-of-day in [10, 22) → BETWEEN 10 AND 21
        WORK = " AND CAST(strftime('%H', m.time/1000, 'unixepoch', '+3 hours') AS INTEGER) BETWEEN 10 AND 21"
        # private chats only, and never count any of our own accounts as an incoming person. Fetch our own
        # me_ids ONCE and inline them as a literal (they are ints from our own DB, so safe) instead of a
        # correlated subquery re-run in many queries below. `-1` sentinel = «no own ids» → NOT IN keeps all rows.
        pid_and = ""
        ch_pid_and = ""
        files_pid_where = ""
        contacts_pid_where = ""
        if allowed_pids is not None:
            clean_ap = sorted({int(x) for x in allowed_pids if x is not None})
            if clean_ap:
                ap_in = ",".join(str(x) for x in clean_ap)
                pid_and = f" AND m.pid IN ({ap_in})"
                ch_pid_and = f" AND ch.pid IN ({ap_in})"
                files_pid_where = f" WHERE pid IN ({ap_in})"
                contacts_pid_where = f" WHERE EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=contacts.user_id AND ca.pid IN ({ap_in}))"
            else:
                pid_and = " AND 1=0"
                ch_pid_and = " AND 1=0"
                files_pid_where = " WHERE 1=0"
                contacts_pid_where = " WHERE 1=0"
        me_list = ",".join(str(r[0]) for r in rdb.execute(
            "SELECT me_id FROM accounts WHERE me_id IS NOT NULL")) or "-1"
        inc = ("FROM messages m "
               "JOIN accounts a ON a.pid = m.pid "
               "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
               "WHERE ch.type = 'DIALOG' AND m.sender IS NOT NULL "
               f"AND m.sender NOT IN ({me_list}){pid_and}")
        out = ("FROM messages m "
               "JOIN accounts a ON a.pid = m.pid "
               "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
               f"WHERE ch.type = 'DIALOG' AND m.sender = a.me_id{pid_and}")
        # «active chat» = a client dialog touched (my reply OR a client message) — excludes dialogs between my own
        # accounts (a sender that is another of my accounts is neither my reply here nor a client message).
        act = ("FROM messages m JOIN accounts a ON a.pid = m.pid "
               "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
               f"WHERE ch.type = 'DIALOG' AND (m.sender = a.me_id OR m.sender NOT IN ({me_list})){pid_and}")
        new_sub = f"SELECT m.sender {inc} GROUP BY m.sender HAVING MIN(m.time) >= ?"

        def _mskhour(t: int) -> int:
            return ((t // 1000 + MSK) // 3600) % 24

        def _mskday(t: int) -> int:
            return (t // 1000 + MSK) // 86400

        def _reply_lats(start: int, end: int) -> list[int]:
            """Reply latencies (seconds) whose reply landed in [start, end), 10–22 MSK, capped at 24 h — used for the
            standalone today/yesterday comparison (independent of the selected period)."""
            res: list[int] = []
            ck = pt = pd = None
            for r in rdb.execute(
                    "SELECT m.pid AS pid, m.chat_id AS cid, m.time AS t, m.sender AS s, a.me_id AS me "
                    "FROM messages m JOIN accounts a ON a.pid = m.pid "
                    "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
                    f"WHERE ch.type = 'DIALOG' AND m.time >= ?{pid_and} ORDER BY m.pid, m.chat_id, m.time",
                    (start - self.REPLY_LOOKBACK_MS,)):
                key = (r["pid"], r["cid"])
                if key != ck:
                    ck, pt, pd = key, None, None
                s, me, t = r["s"], r["me"], r["t"]
                if s is None:
                    continue
                dd = _mskday(t)
                if pt is not None and pd != dd:
                    pt, pd = None, None
                if not (10 <= _mskhour(t) < 22):
                    continue
                if me is not None and s == me:
                    if pt is not None:
                        lat = t - pt
                        if 0 <= lat <= self.REPLY_MAX_MS and start <= t < end:
                            res.append(lat // 1000)
                        pt, pd = None, None
                elif pt is None:
                    pt, pd = t, dd
            return res

        # ── response time + per-day reply averages (one ordered scan) — ONLY 10–22 MSK messages take part, and a
        # pending question is dropped when the day rolls over, so an overnight gap is never counted as a reply. ──
        replies_by_day = [[] for _ in day_starts]  # seconds, bucketed into the window's days
        period_lat: list[int] = []                 # reply latencies (seconds) anywhere in the window
        scan_start = win_start - self.REPLY_LOOKBACK_MS
        cur_key = None
        pending_t: int | None = None
        pending_day: int | None = None
        for r in rdb.execute(
                "SELECT m.pid AS pid, m.chat_id AS cid, m.time AS t, m.sender AS s, a.me_id AS me "
                "FROM messages m JOIN accounts a ON a.pid = m.pid "
                "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
                f"WHERE ch.type = 'DIALOG' AND m.time >= ?{pid_and} ORDER BY m.pid, m.chat_id, m.time", (scan_start,)):
            key = (r["pid"], r["cid"])
            if key != cur_key:
                cur_key, pending_t, pending_day = key, None, None
            s, me, t = r["s"], r["me"], r["t"]
            if s is None:
                continue  # service message: neither a reply nor something that needs answering
            d = _mskday(t)
            if pending_t is not None and pending_day != d:
                pending_t, pending_day = None, None  # a new MSK day: the overnight wait is not a reply time
            if not (10 <= _mskhour(t) < 22):
                continue  # only 10–22 MSK messages participate in response time
            if me is not None and s == me:        # my message → closes a pending incoming
                if pending_t is not None:
                    lat = t - pending_t
                    if 0 <= lat <= self.REPLY_MAX_MS and win_start <= t < win_end:
                        period_lat.append(lat // 1000)  # seconds
                        for i in range(len(day_starts) - 1, -1, -1):
                            if t >= day_starts[i]:
                                replies_by_day[i].append(lat // 1000)
                                break
                    pending_t, pending_day = None, None
            elif pending_t is None:                # first unanswered incoming starts the clock
                pending_t, pending_day = t, d

        def _avg_sec(vals: list[int]) -> int | None:
            return round(sum(vals) / len(vals)) if vals else None

        def _median_sec(vals: list[int]) -> int | None:
            if not vals:
                return None
            v = sorted(vals); n = len(v)
            return round(v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2)

        reply_buckets = {"5м": 0, "30м": 0, "1ч": 0, "3ч": 0, "3ч+": 0}
        for lat in period_lat:
            m = lat / 60
            key = "5м" if m <= 5 else "30м" if m <= 30 else "1ч" if m <= 60 else "3ч" if m <= 180 else "3ч+"
            reply_buckets[key] += 1

        first_in_times = [
            int(r[0]) for r in rdb.execute(f"SELECT MIN(m.time) {inc} GROUP BY m.sender")
            if r[0] is not None
        ]

        def _count_new_between(start: int, end: int | None = None) -> int:
            if end is None:
                return sum(1 for t in first_in_times if t >= start)
            return sum(1 for t in first_in_times if start <= t < end)

        yday = today - day
        scan_min = min(win_start, yday)
        own_me_set = {int(x) for x in me_list.split(",") if x and x != "-1"}

        # Single-pass aggregation over all DIALOG messages in [min(win_start, yday), max(win_end, now_ms + 1))
        # replacing 35+ separate SQLite queries and eliminating C strftime() calls!
        acc_names: dict[int, str] = {
            int(r["pid"]): r["name"]
            for r in rdb.execute("SELECT pid, name FROM accounts")
            if r["pid"] is not None
        }

        def _make_win_acc() -> dict:
            return {
                "incoming": 0,
                "outgoing": 0,
                "unique_in": set(),
                "unique_out": set(),
                "active_chats": set(),
            }

        w_period = _make_win_acc()
        w_today_all = _make_win_acc()   # >= today (unbounded upper, for legacy today_stats)
        w_cmp_today = _make_win_acc()   # [today, now_ms + 1)
        w_cmp_yday = _make_win_acc()    # [yday, today)
        answered_today_chats: set[tuple[int, int]] = set()

        accs_map: dict[int, dict] = {}
        accs_people_sets: dict[int, set[int]] = {}
        day_inc_counts = [0] * len(day_starts)
        day_out_counts = [0] * len(day_starts)
        media: dict[str, int] = {}
        sender_win_counts: dict[int, int] = {}

        win_scan_sql = (
            "SELECT m.pid AS pid, m.chat_id AS cid, m.time AS t, m.sender AS s, m.kind AS kind, "
            "a.me_id AS me, ch.peer_id AS peer "
            "FROM messages m "
            "JOIN accounts a ON a.pid = m.pid "
            "JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
            f"WHERE ch.type = 'DIALOG' AND m.sender IS NOT NULL AND m.time >= ?{pid_and}"
        )
        first_day_start = day_starts[0]
        last_day_end = day_starts[-1] + day

        for r in rdb.execute(win_scan_sql, (scan_min,)):
            t = r["t"]
            if t is None:
                continue
            s = r["s"]
            me = r["me"]
            pid_r = r["pid"]
            cid_r = r["cid"]
            peer_r = r["peer"]
            is_mine = me is not None and s == me
            is_client = s not in own_me_set
            if not is_mine and not is_client:
                continue
            is_work = 10 <= _mskhour(t) < 22
            chat_pair = (pid_r, cid_r)

            # 1) Selected period [win_start, win_end)
            if win_start <= t < win_end:
                if is_client:
                    w_period["incoming"] += 1
                    w_period["unique_in"].add(s)
                    if is_work:
                        w_period["active_chats"].add(chat_pair)
                if is_mine and is_work:
                    w_period["outgoing"] += 1
                    if peer_r is not None:
                        w_period["unique_out"].add(peer_r)
                    w_period["active_chats"].add(chat_pair)

            # 2) Per-account, media mix, top_people (all use `m.time >= win_start` as in original SQL)
            if t >= win_start:
                if is_client:
                    ent = accs_map.get(pid_r)
                    if ent is None:
                        ent = {"name": acc_names.get(pid_r), "incoming": 0, "people": 0, "outgoing": 0}
                        accs_map[pid_r] = ent
                        accs_people_sets[pid_r] = set()
                    ent["incoming"] += 1
                    accs_people_sets[pid_r].add(s)
                    sender_win_counts[s] = sender_win_counts.get(s, 0) + 1
                    k_raw = r["kind"]
                    if k_raw:
                        for k in k_raw.split(", "):
                            k = k.strip()
                            if k and k != "служебное":
                                media[k] = media.get(k, 0) + 1
                if is_mine and is_work:
                    ent = accs_map.get(pid_r)
                    if ent is None:
                        ent = {"name": acc_names.get(pid_r), "incoming": 0, "people": 0, "outgoing": 0}
                        accs_map[pid_r] = ent
                        accs_people_sets[pid_r] = set()
                    ent["outgoing"] += 1

            # 3) Daily series buckets [day_starts[i], day_starts[i] + 86_400_000)
            if first_day_start <= t < last_day_end:
                d_idx = int((t - first_day_start) // day)
                if 0 <= d_idx < len(day_starts):
                    if is_client:
                        day_inc_counts[d_idx] += 1
                    if is_mine and is_work:
                        day_out_counts[d_idx] += 1

            # 4) Today (>= today) & cmp["today"] ([today, now_ms + 1)) & cmp["yesterday"] ([yday, today))
            if t >= today:
                if is_client:
                    w_today_all["incoming"] += 1
                    w_today_all["unique_in"].add(s)
                    if is_work:
                        w_today_all["active_chats"].add(chat_pair)
                if is_mine and is_work:
                    w_today_all["outgoing"] += 1
                    w_today_all["active_chats"].add(chat_pair)
                    answered_today_chats.add(chat_pair)
                if t < now_ms + 1:
                    if is_client:
                        w_cmp_today["incoming"] += 1
                        w_cmp_today["unique_in"].add(s)
                        if is_work:
                            w_cmp_today["active_chats"].add(chat_pair)
                    if is_mine and is_work:
                        w_cmp_today["outgoing"] += 1
                        if peer_r is not None:
                            w_cmp_today["unique_out"].add(peer_r)
                        w_cmp_today["active_chats"].add(chat_pair)
            elif yday <= t < today:
                if is_client:
                    w_cmp_yday["incoming"] += 1
                    w_cmp_yday["unique_in"].add(s)
                    if is_work:
                        w_cmp_yday["active_chats"].add(chat_pair)
                if is_mine and is_work:
                    w_cmp_yday["outgoing"] += 1
                    if peer_r is not None:
                        w_cmp_yday["unique_out"].add(peer_r)
                    w_cmp_yday["active_chats"].add(chat_pair)

        for pid_k, pset in accs_people_sets.items():
            accs_map[pid_k]["people"] = len(pset)

        def _finish_win(w: dict, start: int, end: int) -> dict:
            return {
                "incoming": w["incoming"],
                "outgoing": w["outgoing"],
                "unique_in": len(w["unique_in"]),
                "unique_out": len(w["unique_out"]),
                "new_users": _count_new_between(start, end),
                "active_chats": len(w["active_chats"]),
            }

        today_stats = {
            "messages": w_today_all["incoming"],
            "unique": len(w_today_all["unique_in"]),
            "new_users": _count_new_between(today),
            "active_chats": len(w_today_all["active_chats"]),
            "outgoing": w_today_all["outgoing"],
        }
        period = _finish_win(w_period, win_start, win_end)
        period.update({"days": days, "replies": len(period_lat), "work": "10:00–22:00 МСК",
                       "avg_reply_sec": _avg_sec(period_lat), "median_reply_sec": _median_sec(period_lat),
                       "reply_buckets": reply_buckets,
                       "from": day_starts[0], "to": day_starts[-1]})  # the window's first/last MSK day (epoch ms)

        cmp = {
            "today": {**_finish_win(w_cmp_today, today, now_ms + 1), "avg_reply_sec": _avg_sec(_reply_lats(today, now_ms + 1))},
            "yesterday": {**_finish_win(w_cmp_yday, yday, today), "avg_reply_sec": _avg_sec(_reply_lats(yday, today))},
        }

        per_account = sorted(accs_map.values(), key=lambda a: a["incoming"] + a["outgoing"], reverse=True)

        series = []
        for i, start in enumerate(day_starts):
            end = start + 86_400_000
            series.append({
                "date": datetime.datetime.fromtimestamp(start / 1000 + MSK, datetime.timezone.utc).strftime("%d.%m"),
                "messages": day_inc_counts[i],
                "outgoing": day_out_counts[i],
                "new": _count_new_between(start, end),
                "avg_reply_sec": _avg_sec(replies_by_day[i]),
                "replies": len(replies_by_day[i]),
            })

        # «processed» — right-edge B-tree seek per DIALOG via `messages_chat (pid, chat_id, time)` instead of scanning all messages
        answered = waiting = total = 0
        for r in rdb.execute(
                "SELECT a.me_id AS me, "
                "(SELECT CASE WHEN m.sender IS NULL THEN -999999999 ELSE m.sender END "
                " FROM messages m WHERE m.pid = ch.pid AND m.chat_id = ch.chat_id ORDER BY m.time DESC LIMIT 1) AS last_s "
                "FROM chats ch JOIN accounts a ON a.pid = ch.pid "
                f"WHERE ch.type = 'DIALOG'{ch_pid_and}"):
            last_s = r["last_s"]
            if last_s is None:
                continue  # dialog with 0 messages in archive
            total += 1
            last_val = None if last_s == -999999999 else last_s
            if last_val is not None and r["me"] is not None and last_val == r["me"]:
                answered += 1
            elif last_val is not None and last_val not in own_me_set:
                waiting += 1
        processed = {"answered": answered, "waiting": waiting, "total": total,
                     "share": round(answered / total * 100) if total else 0}
        today_stats["answered_today"] = len(answered_today_chats)
        today_stats["avg_reply_sec"] = series[-1]["avg_reply_sec"]  # today's reply average

        # when clients write: pure integer MSK hour/weekday arithmetic inside SQLite (no strftime string formatting!)
        by_hour = [0] * 24
        by_weekday = [0] * 7  # index 0=Пн .. 6=Вс
        for r in rdb.execute(
                "SELECT ((m.time / 1000 + 10800) / 3600) % 24 AS h, "
                "((m.time / 1000 + 10800) / 86400 + 3) % 7 AS w, "
                f"COUNT(*) AS n {inc} AND m.time >= 0 GROUP BY h, w"):
            h, w, n = r["h"], r["w"], r["n"]
            if h is not None and 0 <= h < 24:
                by_hour[h] += n
            if w is not None and 0 <= w < 7:
                by_weekday[w] += n

        media_list = [{"kind": k, "n": n} for k, n in sorted(media.items(), key=lambda kv: kv[1], reverse=True)]

        top_people = []
        top_sorted = sorted(sender_win_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:8]
        if top_sorted:
            ids = [str(s_id) for s_id, _ in top_sorted]
            names = {r["user_id"]: r["name"] for r in rdb.execute(
                f"SELECT user_id, name FROM contacts WHERE user_id IN ({','.join('?' * len(ids))})", ids)}
            top_people = [{"user_id": s_id, "name": names.get(s_id) or str(s_id), "n": cnt} for s_id, cnt in top_sorted]

        ch_counts_row = rdb.execute(
            "SELECT "
            "COALESCE(SUM(CASE WHEN ch.type != 'CHANNEL' THEN 1 ELSE 0 END), 0), "
            "COALESCE(SUM(CASE WHEN ch.type = 'DIALOG' THEN 1 ELSE 0 END), 0), "
            "COALESCE(SUM(CASE WHEN ch.type NOT IN ('DIALOG', 'CHANNEL') THEN 1 ELSE 0 END), 0) "
            f"FROM chats ch WHERE 1=1{ch_pid_and}"
        ).fetchone() or (0, 0, 0)
        base = {"people": one(f"SELECT COUNT(*) FROM contacts{contacts_pid_where}"),
                "messages": one(f"SELECT COUNT(*) FROM messages m WHERE 1=1{pid_and}"),
                "chats": int(ch_counts_row[0] or 0),
                "dialogs": int(ch_counts_row[1] or 0),
                "groups": int(ch_counts_row[2] or 0),
                "files": one(f"SELECT COUNT(*) FROM files{files_pid_where}")}
        return {"today": today_stats, "cmp": cmp, "period": period, "processed": processed,
                "per_account": per_account, "series": series, "base": base, "by_hour": by_hour,
                "by_weekday": by_weekday, "media": media_list, "top_people": top_people}

    def first_seen(self, peer_ids: list[int]) -> dict:
        """Earliest archived incoming DIALOG message time (epoch ms) per sender, across all accounts —
        a «first contact / new to the base» marker. Senders that are our own accounts are excluded."""
        ids = [int(u) for u in peer_ids if u is not None]
        if not ids:
            return {}
        out: dict[int, int] = {}
        for i in range(0, len(ids), 400):
            chunk = ids[i:i + 400]
            qs = ",".join("?" * len(chunk))
            rows = self._r().execute(
                f"SELECT m.sender AS s, MIN(m.time) AS t FROM messages m "
                f"JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
                f"WHERE ch.type = 'DIALOG' AND m.sender IN ({qs}) "
                f"AND m.sender NOT IN (SELECT me_id FROM accounts WHERE me_id IS NOT NULL) "
                f"GROUP BY m.sender", chunk).fetchall()
            for r in rows:
                out[r["s"]] = r["t"]
        return out

    def pdf_files(self, limit: int = 1000, allowed_pids: set[int] | list[int] | None = None) -> list[dict]:
        """PDF files saved in the archive (those downloaded to disk), newest first — for the «PDF search» view.
        Each row carries the on-disk relative path (to build a download link) and the source message coords
        (pid/chat_id/msg_id/time) so it can be forwarded to another MAX chat. Covers both sent and received PDFs."""
        pid_filter = ""
        if allowed_pids is not None:
            clean_ap = sorted({int(x) for x in allowed_pids if x is not None})
            if not clean_ap:
                return []
            pid_filter = f"AND f.pid IN ({','.join(str(x) for x in clean_ap)}) "
        rows = self._r().execute(
            "SELECT f.pid, f.msg_id, f.name, f.size, f.path, m.chat_id, m.time, m.sender, "
            "ch.type AS ctype, ch.title AS ctitle, ch.peer_id, "
            "a.name AS account, a.me_id, pc.name AS peer_name, sc.name AS sender_name "
            "FROM files f "
            "JOIN messages m ON m.pid = f.pid AND m.msg_id = f.msg_id "
            "JOIN chats ch ON ch.pid = f.pid AND ch.chat_id = m.chat_id "
            "JOIN accounts a ON a.pid = f.pid "
            "LEFT JOIN contacts pc ON pc.user_id = ch.peer_id "
            "LEFT JOIN contacts sc ON sc.user_id = m.sender "
            f"WHERE LOWER(f.name) LIKE '%.pdf' AND m.deleted = 0 {pid_filter}"
            "ORDER BY m.time DESC LIMIT ?", (limit,))
        out = []
        for r in rows:
            d = dict(r)
            mine = d["sender"] is not None and d["sender"] == d["me_id"]
            chat = (d["ctitle"] if d["ctype"] != "DIALOG" else
                    (d["peer_name"] or (f"id {d['peer_id']}" if d["peer_id"] else "диалог"))) or "чат"
            frm = "Вы" if mine else (d["sender_name"] or (f"id {d['sender']}" if d["sender"] else "—"))
            out.append({"pid": d["pid"], "chat_id": d["chat_id"], "msg_id": d["msg_id"], "time": d["time"],
                        "name": d["name"], "size": d["size"], "path": d["path"],
                        "account": d["account"], "chat": chat, "from": frm, "mine": mine,
                        "peer": d["peer_id"], "dialog": d["ctype"] == "DIALOG"})
        return out

    def _resolve_vklad_targets(
        self,
        vklad_pids: set[int] | None = None,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> tuple[set[int], list[tuple[int, str]]]:
        """Resolve all «Вклад» account PIDs and `(pid, folder_id)` MAX folder pairs in Python (< 0.1 ms)
        so SQL queries never invoke the Python `ulower` callback inside correlated subqueries."""
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        if allowed_set is not None and not allowed_set:
            return set(), []
        all_vk_pids: set[int] = {
            int(x) for x in (vklad_pids or set())
            if allowed_set is None or int(x) in allowed_set
        }
        vk_folders: list[tuple[int, str]] = []
        rdb = self._r()
        for r in rdb.execute("SELECT pid, name, folder FROM accounts"):
            p_i = int(r["pid"])
            if allowed_set is not None and p_i not in allowed_set:
                continue
            n = (r["name"] or "").lower()
            f = (r["folder"] or "").lower()
            if "вклад" in n or "vklad" in n or "вклад" in f or "vklad" in f:
                all_vk_pids.add(p_i)
        for r in rdb.execute("SELECT pid, folder_id, title FROM max_folders WHERE title IS NOT NULL"):
            p_i = int(r["pid"])
            if allowed_set is not None and p_i not in allowed_set:
                continue
            t = (r["title"] or "").lower()
            if "вклад" in t or "vklad" in t:
                vk_folders.append((p_i, str(r["folder_id"])))
        return all_vk_pids, vk_folders

    def _vklad_sql(
        self,
        user_expr: str,
        vklad_pids: set[int] | None = None,
        allowed_pids: set[int] | list[int] | None = None,
        online_pids: set[int] | None = None,
    ) -> str:
        """SQL condition that evaluates to TRUE when `user_expr` has an active (online, non-deleted) dialog
        on a «Вклад» account or in a «Вклад» MAX folder. (If `online_pids` is None in standalone unit tests,
        checks static membership.)"""
        all_vk_pids, vk_folders = self._resolve_vklad_targets(vklad_pids, allowed_pids=allowed_pids)
        if online_pids is not None:
            online_set = {int(x) for x in online_pids if x is not None}
            if not online_set:
                return "1=0"
            all_vk_pids = {p for p in all_vk_pids if p in online_set}
            vk_folders = [(fpid, fid) for fpid, fid in vk_folders if fpid in online_set]
        parts: list[str] = []
        if all_vk_pids:
            parts.append(f"ca_vk.pid IN ({','.join(str(x) for x in sorted(all_vk_pids))})")
        if vk_folders:
            f_conds = []
            for fpid, fid in vk_folders:
                safe_fid = fid.replace("'", "''")
                f_conds.append(f"(mfc_vk.pid={int(fpid)} AND mfc_vk.folder_id='{safe_fid}')")
            parts.append(
                f"EXISTS (SELECT 1 FROM max_folder_chats mfc_vk "
                f"WHERE mfc_vk.pid=ca_vk.pid AND mfc_vk.chat_id=ca_vk.chat_id AND ({' OR '.join(f_conds)}))"
            )
        if not parts:
            return "1=0"
        allowed_clause = ""
        if allowed_pids is not None:
            clean_ap = sorted({int(x) for x in allowed_pids if x is not None})
            if not clean_ap:
                return "1=0"
            allowed_clause = f" AND ca_vk.pid IN ({','.join(str(x) for x in clean_ap)})"
        if online_pids is not None:
            return (
                f"EXISTS (SELECT 1 FROM contact_accounts ca_vk "
                f"LEFT JOIN chats ch_vk ON ch_vk.pid=ca_vk.pid AND ch_vk.chat_id=ca_vk.chat_id "
                f"WHERE ca_vk.user_id={user_expr}{allowed_clause} AND COALESCE(ch_vk.gone, 0)=0 AND ({' OR '.join(parts)}))"
            )
        return (
            f"EXISTS (SELECT 1 FROM contact_accounts ca_vk "
            f"WHERE ca_vk.user_id={user_expr}{allowed_clause} AND ({' OR '.join(parts)}))"
        )

    def _is_vklad_ca_sql(
        self,
        ca_alias: str,
        vklad_pids: set[int] | None = None,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> str:
        """SQL condition checking whether a specific contact_accounts row `ca_alias` belongs to «Вклад»."""
        all_vk_pids, vk_folders = self._resolve_vklad_targets(vklad_pids, allowed_pids=allowed_pids)
        parts: list[str] = []
        if all_vk_pids:
            parts.append(f"{ca_alias}.pid IN ({','.join(str(x) for x in sorted(all_vk_pids))})")
        if vk_folders:
            f_conds = []
            for fpid, fid in vk_folders:
                safe_fid = fid.replace("'", "''")
                f_conds.append(f"(mfc_vk2.pid={int(fpid)} AND mfc_vk2.folder_id='{safe_fid}')")
            parts.append(
                f"EXISTS (SELECT 1 FROM max_folder_chats mfc_vk2 "
                f"WHERE mfc_vk2.pid={ca_alias}.pid AND mfc_vk2.chat_id={ca_alias}.chat_id AND ({' OR '.join(f_conds)}))"
            )
        if not parts:
            return "1=0"
        return f"({' OR '.join(parts)})"

    def _lost_sql(
        self,
        user_expr: str,
        online_pids: set[int] | None,
        vklad_pids: set[int] | None = None,
        ignore_vklad: bool = False,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> str:
        """SQL condition that evaluates to TRUE when `user_expr` has NO live (non-gone) dialog on any `online_pids`.
        When `ignore_vklad=True`, live dialogs on «Вклад» accounts/folders do NOT count as keeping a client reachable
        if the client has no live non-Vklad dialog and at least one offline/deleted dialog."""
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        eff_online = (
            {int(x) for x in online_pids if allowed_set is None or int(x) in allowed_set}
            if online_pids
            else set()
        )
        if not eff_online:
            return "1=1"
        p_in = ",".join(str(int(x)) for x in sorted(eff_online))
        strict_lost = (
            f"(NOT EXISTS (SELECT 1 FROM contact_accounts ca_l LEFT JOIN chats ch_l ON ch_l.pid=ca_l.pid AND ch_l.chat_id=ca_l.chat_id "
            f"WHERE ca_l.user_id={user_expr} AND ca_l.pid IN ({p_in}) AND COALESCE(ch_l.gone, 0)=0) "
            f"AND NOT EXISTS (SELECT 1 FROM chats ch_l2 WHERE ch_l2.peer_id={user_expr} AND ch_l2.type='DIALOG' "
            f"AND ch_l2.pid IN ({p_in}) AND COALESCE(ch_l2.gone, 0)=0))"
        )
        if not ignore_vklad:
            return strict_lost
        all_vk_pids, _ = self._resolve_vklad_targets(vklad_pids, allowed_pids=allowed_set)
        is_vk_ca = self._is_vklad_ca_sql("ca_l", all_vk_pids, allowed_pids=allowed_set)
        non_vk_online = eff_online - all_vk_pids
        if non_vk_online:
            nv_in = ",".join(str(int(x)) for x in sorted(non_vk_online))
            no_live_non_vklad = (
                f"(NOT EXISTS (SELECT 1 FROM contact_accounts ca_l LEFT JOIN chats ch_l ON ch_l.pid=ca_l.pid AND ch_l.chat_id=ca_l.chat_id "
                f"WHERE ca_l.user_id={user_expr} AND ca_l.pid IN ({nv_in}) AND COALESCE(ch_l.gone, 0)=0 AND NOT {is_vk_ca}))"
            )
        else:
            no_live_non_vklad = "1=1"
        dead_scope = f" AND ca_d.pid IN ({','.join(str(x) for x in sorted(allowed_set))})" if allowed_set else ""
        has_dead_or_gone = (
            f"EXISTS (SELECT 1 FROM contact_accounts ca_d LEFT JOIN chats ch_d ON ch_d.pid=ca_d.pid AND ch_d.chat_id=ca_d.chat_id "
            f"WHERE ca_d.user_id={user_expr}{dead_scope} AND (ca_d.pid NOT IN ({p_in}) OR COALESCE(ch_d.gone, 0)!=0))"
        )
        return f"({strict_lost} OR ({no_live_non_vklad} AND {has_dead_or_gone}))"

    def count_lost_people(self, online_pids: set[int], allowed_pids: set[int] | None = None,
                          vklad_pids: set[int] | None = None, ignore_vklad: bool = False,
                          vklad_mode: str | None = None) -> int:
        """Total count of archived contacts who currently have no live dialog on any online account."""
        if allowed_pids is not None and not allowed_pids:
            return 0
        conds = [self._lost_sql("c.user_id", online_pids, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, allowed_pids=allowed_pids)]
        if allowed_pids is not None:
            conds.append(f"ca.pid IN ({','.join(str(int(x)) for x in allowed_pids)})")
        if vklad_mode == "only":
            conds.append(self._vklad_sql("c.user_id", vklad_pids, allowed_pids=allowed_pids, online_pids=online_pids))
        elif vklad_mode == "exclude":
            conds.append(f"NOT ({self._vklad_sql('c.user_id', vklad_pids, allowed_pids=allowed_pids, online_pids=online_pids)})")
        row = self._r().execute(
            "SELECT COUNT(DISTINCT c.user_id) FROM contacts c "
            "JOIN contact_accounts ca ON ca.user_id=c.user_id "
            "WHERE " + " AND ".join(conds)
        ).fetchone()
        return int((row or [0])[0] or 0)

    def count_lost_people_breakdown(
        self,
        online_pids: set[int],
        allowed_pids: set[int] | None = None,
        vklad_pids: set[int] | None = None,
        ignore_vklad: bool = False,
    ) -> tuple[int, int, int]:
        """Compute `(lost_total, lost_with_vklad_total, lost_without_vklad_total)` in a single SQL pass."""
        if allowed_pids is not None and not allowed_pids:
            return (0, 0, 0)
        lost_cond = self._lost_sql(
            "u.user_id", online_pids, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, allowed_pids=allowed_pids
        )
        vk_cond = self._vklad_sql("u.user_id", vklad_pids, allowed_pids=allowed_pids, online_pids=online_pids)
        ca_where = (
            f" WHERE ca.pid IN ({','.join(str(int(x)) for x in sorted(allowed_pids))})"
            if allowed_pids is not None
            else ""
        )
        row = self._r().execute(
            f"SELECT COUNT(*), "
            f"COALESCE(SUM(CASE WHEN {vk_cond} THEN 1 ELSE 0 END), 0) "
            f"FROM (SELECT DISTINCT c.user_id AS user_id FROM contacts c "
            f"JOIN contact_accounts ca ON ca.user_id=c.user_id{ca_where}) u "
            f"WHERE {lost_cond}"
        ).fetchone() or (0, 0)
        total = int(row[0] or 0)
        with_vk = int(row[1] or 0)
        return (total, with_vk, max(0, total - with_vk))

    def account_list(self, online_pids: set[int] | None = None,
                     vklad_pids: set[int] | None = None, ignore_vklad: bool = False,
                     allowed_pids: set[int] | list[int] | None = None) -> list[dict]:
        """Accounts that appear in the archive, each with how many personal contacts it has, latest activity timestamp
        (`last_time`), and count of currently unreachable contacts (`lost_people`)."""
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        if allowed_set is not None and not allowed_set:
            return []
        del_set = self.deleted_folders_set()
        rdb = self._r()
        ap_csv = ",".join(str(x) for x in sorted(allowed_set)) if allowed_set is not None else ""
        a_where = f" WHERE a.pid IN ({ap_csv})" if allowed_set is not None else ""
        ca_where = f" WHERE ca.pid IN ({ap_csv})" if allowed_set is not None else ""
        ch_where = f" WHERE ch.pid IN ({ap_csv})" if allowed_set is not None else ""

        acc_rows = {
            int(r["pid"]): {
                "pid": int(r["pid"]),
                "name": r["name"],
                "folder": r["folder"],
                "_me_id": int(r["me_id"]) if r["me_id"] is not None else None,
            }
            for r in rdb.execute(f"SELECT a.pid, a.name, a.folder, a.me_id FROM accounts a{a_where}")
        }
        ca_stats: dict[int, tuple[int, int]] = {}
        for r in rdb.execute(
            "SELECT ca.pid AS pid, "
            "COUNT(DISTINCT CASE WHEN ca.user_id != 543835 AND (a.me_id IS NULL OR ca.user_id != a.me_id) THEN ca.user_id END) AS people, "
            "MAX(CASE WHEN ca.user_id != 543835 THEN ca.last_time END) AS max_lt "
            f"FROM contact_accounts ca LEFT JOIN accounts a ON a.pid=ca.pid{ca_where} GROUP BY ca.pid"
        ):
            ca_stats[int(r["pid"])] = (int(r["people"] or 0), int(r["max_lt"] or 0))

        ch_newest: dict[int, int] = {}
        for r in rdb.execute(f"SELECT ch.pid AS pid, MAX(ch.newest) AS max_nw FROM chats ch{ch_where} GROUP BY ch.pid"):
            p_i = int(r["pid"])
            ch_newest[p_i] = int(r["max_nw"] or 0)
            if p_i not in acc_rows:
                acc_rows[p_i] = {
                    "pid": p_i,
                    "name": f"Профиль {p_i}",
                    "folder": None,
                    "_me_id": None,
                }

        lost_by_pid: dict[int, int] = {}
        if online_pids is not None:
            lost_cond = self._lost_sql("ca.user_id", online_pids, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, allowed_pids=allowed_set)
            ca_allow = f" AND ca.pid IN ({ap_csv})" if allowed_set is not None else ""
            for lr in rdb.execute(
                f"SELECT ca.pid, COUNT(DISTINCT ca.user_id) AS cnt FROM contact_accounts ca "
                f"JOIN contacts c ON c.user_id=ca.user_id WHERE {lost_cond}{ca_allow} AND ca.user_id != 543835 GROUP BY ca.pid"
            ):
                lost_by_pid[int(lr["pid"])] = int(lr["cnt"] or 0)

        rows: list[dict] = []
        for p_i, meta in acc_rows.items():
            ppl, max_lt = ca_stats.get(p_i, (0, 0))
            last_t = max_lt if max_lt > 0 else ch_newest.get(p_i, 0)
            f = meta.get("folder")
            if f and f.strip().lower() in del_set:
                f = None
            rows.append({
                "pid": p_i,
                "name": meta["name"],
                "folder": f,
                "people": ppl,
                "last_time": int(last_t or 0),
                "lost_people": lost_by_pid.get(p_i, 0),
            })
        rows.sort(key=lambda r: (-int(r.get("people") or 0), str(r.get("name") or "")))
        return rows

    def _parse_date_to_ms(self, s: str) -> int | None:
        s = s.strip()
        if s.isdigit():
            val = int(s)
            return val if val > 1_000_000_000_000 else val * 1000
        m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})$", s)
        if m:
            try:
                import datetime
                dt = datetime.datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)), tzinfo=datetime.timezone.utc)
                return int(dt.timestamp() * 1000)
            except Exception:
                return None
        return None

    def search(self, q: str, limit: int = 200, pid: int | None = None, only_contacts: bool = False,
               folder: str | None = None, mfolder_title: str | None = None,
               only_lost: bool = False, only_dead: bool = False,
               online_pids: set[int] | None = None, allowed_pids: set[int] | None = None,
               vklad_pids: set[int] | None = None, ignore_vklad: bool = False,
               vklad_mode: str | None = None, dfolder: str | None = None) -> dict:
        if allowed_pids is not None and not allowed_pids:
            return {"people": [], "messages": []}
        q_raw = q.strip()
        raw_parts = q_raw.split()
        text_tokens = []
        kind_filter = None
        from_filter = None
        after_filter = None
        before_filter = None

        for part in raw_parts:
            low = part.lower()
            if low.startswith(("тип:", "type:", "kind:")):
                val = part.split(":", 1)[1].strip().lower()
                kind_map = {
                    "фото": "фото", "photo": "фото", "pic": "фото", "image": "фото",
                    "видео": "видео", "video": "видео",
                    "кружок": "кружок", "round": "кружок",
                    "голос": "голосовое", "voice": "голосовое", "аудио": "голосовое", "audio": "голосовое",
                    "файл": "файл", "file": "файл", "документ": "файл", "doc": "файл", "pdf": "файл",
                }
                kind_filter = kind_map.get(val, val)
            elif low.startswith(("от:", "from:")):
                from_filter = part.split(":", 1)[1].strip()
            elif low.startswith(("после:", "after:", "since:")):
                after_filter = part.split(":", 1)[1].strip()
            elif low.startswith(("до:", "before:", "until:")):
                before_filter = part.split(":", 1)[1].strip()
            else:
                text_tokens.append(part)

        clean_text = " ".join(text_tokens).strip()
        search_term = clean_text if clean_text else q_raw
        like = f"%{search_term}%"
        like_low = f"%{search_term.lower()}%"
        digits = re.sub(r"\D", "", search_term)

        # Extra SQL filters for messages
        extra_conds = []
        extra_args = []
        if kind_filter:
            extra_conds.append("m.kind LIKE ?")
            extra_args.append(f"%{kind_filter}%")
        if from_filter:
            if from_filter.isdigit():
                extra_conds.append("(m.sender = ? OR ch.peer_id = ?)")
                extra_args.extend([int(from_filter), int(from_filter)])
            else:
                extra_conds.append("ulower(ch.title) LIKE ?")
                extra_args.append(f"%{from_filter.lower()}%")
        if after_filter:
            ts = self._parse_date_to_ms(after_filter)
            if ts:
                extra_conds.append("m.time >= ?")
                extra_args.append(ts)
        if before_filter:
            ts = self._parse_date_to_ms(before_filter)
            if ts:
                extra_conds.append("m.time <= ?")
                extra_args.append(ts)

        extra_where = (" AND " + " AND ".join(extra_conds)) if extra_conds else ""

        # Build people filter conditions
        p_conds = []
        p_args: list = []
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        ap_in = ",".join(str(x) for x in sorted(allowed_set)) if allowed_set else ""
        if pid is not None:
            if allowed_set is not None and int(pid) not in allowed_set:
                return {"people": [], "messages": []}
            p_conds.append("EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=c.user_id AND ca.pid=?)")
            p_args.append(pid)
        elif allowed_set is not None:
            p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=c.user_id AND ca.pid IN ({ap_in}))")
        ca_df_scope = f" AND ca_df.pid IN ({ap_in})" if allowed_set is not None else ""
        if dfolder is not None:
            if dfolder == "__none__":
                p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca_df LEFT JOIN accounts a_df ON a_df.pid=ca_df.pid WHERE ca_df.user_id=c.user_id{ca_df_scope} AND (a_df.folder IS NULL OR TRIM(a_df.folder)=''))")
            else:
                p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca_df JOIN accounts a_df ON a_df.pid=ca_df.pid WHERE ca_df.user_id=c.user_id{ca_df_scope} AND ulower(TRIM(a_df.folder))=?)")
                p_args.append(dfolder.strip().lower())
        if only_dead and online_pids is not None and online_pids:
            ca_d_scope = f" AND ca_d.pid IN ({ap_in})" if allowed_set is not None else ""
            p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca_d WHERE ca_d.user_id=c.user_id{ca_d_scope} AND ca_d.pid NOT IN ({','.join(str(int(x)) for x in online_pids)}))")
        if only_lost and online_pids is not None:
            p_conds.append(self._lost_sql("c.user_id", online_pids, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, allowed_pids=allowed_set))
        if vklad_mode == "only":
            p_conds.append(self._vklad_sql("c.user_id", vklad_pids, allowed_pids=allowed_set, online_pids=online_pids))
        elif vklad_mode == "exclude":
            p_conds.append(f"NOT ({self._vklad_sql('c.user_id', vklad_pids, allowed_pids=allowed_set, online_pids=online_pids)})")
        if folder is not None and pid is not None:
            if folder == "__none__":
                p_conds.append("EXISTS (SELECT 1 FROM contact_accounts ca_nf WHERE ca_nf.user_id=c.user_id AND ca_nf.pid=? AND NOT EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ca_nf.pid AND mfc.chat_id=ca_nf.chat_id))")
                p_args.append(pid)
            else:
                p_conds.append("EXISTS (SELECT 1 FROM contact_accounts ca_f JOIN max_folder_chats mfc ON mfc.pid=ca_f.pid AND mfc.chat_id=ca_f.chat_id WHERE ca_f.user_id=c.user_id AND ca_f.pid=? AND mfc.folder_id=?)")
                p_args.extend([pid, folder])
        elif mfolder_title is not None:
            ca_mf_scope = f" AND ca_mf.pid IN ({ap_in})" if allowed_set is not None else ""
            ca_nf_scope = f" AND ca_nf.pid IN ({ap_in})" if allowed_set is not None else ""
            if mfolder_title == "__none__":
                p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca_nf WHERE ca_nf.user_id=c.user_id{ca_nf_scope} AND NOT EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ca_nf.pid AND mfc.chat_id=ca_nf.chat_id))")
            else:
                titles = self._matching_folder_titles(mfolder_title)
                if not titles:
                    p_conds.append("1=0")
                else:
                    ph = ",".join("?" * len(titles))
                    p_conds.append(f"EXISTS (SELECT 1 FROM contact_accounts ca_mf JOIN max_folder_chats mfc ON mfc.pid=ca_mf.pid AND mfc.chat_id=ca_mf.chat_id JOIN max_folders mf ON mf.pid=mfc.pid AND mf.folder_id=mfc.folder_id WHERE ca_mf.user_id=c.user_id{ca_mf_scope} AND mf.title IN ({ph}))")
                    p_args.extend(titles)
        if only_contacts:
            p_conds.append("(c.in_contacts = 1 OR c.phone IS NOT NULL OR c.seen IS NOT NULL)")

        pcond_sql = (" AND " + " AND ".join(p_conds)) if p_conds else ""

        m_conds = []
        m_args: list = []
        if pid is not None:
            m_conds.append("m.pid=?")
            m_args.append(pid)
        elif allowed_set is not None:
            m_conds.append(f"m.pid IN ({ap_in})")
        mcond = (" AND " + " AND ".join(m_conds)) if m_conds else ""

        rdb = self._r()
        if pid is not None:
            last_time_expr = "(SELECT MAX(last_time) FROM contact_accounts WHERE user_id=c.user_id AND pid=?)"
            lt_args: tuple = (pid,)
        elif allowed_set is not None:
            last_time_expr = f"(SELECT MAX(last_time) FROM contact_accounts WHERE user_id=c.user_id AND pid IN ({ap_in}))"
            lt_args = ()
        else:
            last_time_expr = "(SELECT MAX(last_time) FROM contact_accounts WHERE user_id=c.user_id)"
            lt_args = ()
        ca_a_scope = f" AND ca_a.pid IN ({ap_in})" if allowed_set is not None else ""
        ca_m_scope = f" AND ca_m.pid IN ({ap_in})" if allowed_set is not None else ""
        people = rdb.execute(
            f"SELECT c.*, {last_time_expr} AS last_time "
            "FROM contacts c WHERE ("
            "  c.name LIKE ? OR ulower(c.name) LIKE ? "
            "  OR (? != '' AND REPLACE(c.phone, '+', '') LIKE ?) "
            "  OR c.user_id = ? "
            "  OR ulower(c.link) LIKE ? OR ulower(c.about) LIKE ? "
            "  OR EXISTS (SELECT 1 FROM contact_accounts ca_a JOIN accounts a_a ON a_a.pid=ca_a.pid "
            f"             WHERE ca_a.user_id=c.user_id{ca_a_scope} AND (ulower(a_a.name) LIKE ? OR ulower(a_a.folder) LIKE ?)) "
            "  OR EXISTS (SELECT 1 FROM contact_accounts ca_m JOIN max_folder_chats mfc_m ON mfc_m.pid=ca_m.pid AND mfc_m.chat_id=ca_m.chat_id "
            "             JOIN max_folders mf_m ON mf_m.pid=mfc_m.pid AND mf_m.folder_id=mfc_m.folder_id "
            f"             WHERE ca_m.user_id=c.user_id{ca_m_scope} AND ulower(mf_m.title) LIKE ?)"
            ")" + pcond_sql +
            " ORDER BY last_time DESC LIMIT ?",
            (*lt_args, like, like_low, digits, f"%{digits}%" if digits else "", _int(search_term),
             like_low, like_low, like_low, like_low, like_low, *p_args, limit)).fetchall()

        found = []
        own_chat_cond = (
            " AND ((ch.type = 'DIALOG' AND ch.chat_id > 0) "
            "OR (ch.owner IS NOT NULL AND ch.owner > 0 "
            "AND ch.owner = (SELECT a_me.me_id FROM accounts a_me WHERE a_me.pid = ch.pid)))"
        )
        # Try FTS5 fast matching if search text is present
        if clean_text:
            fts_tokens = [re.sub(r'[^\w\dа-яА-ЯёЁa-zA-Z0-9]', '', t) for t in text_tokens]
            fts_tokens = [t for t in fts_tokens if t]
            if fts_tokens:
                fts_expr = " ".join(f'"{t}"*' for t in fts_tokens)
                try:
                    found = rdb.execute(
                        "SELECT m.*, ch.peer_id, ch.title, ch.type, '' AS ocr_text, '' AS ocr_summary "
                        "FROM messages_fts f "
                        "JOIN messages m ON m.rowid = f.rowid "
                        "JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id "
                        "WHERE messages_fts MATCH ?" + mcond + extra_where + own_chat_cond + " ORDER BY m.time DESC LIMIT ?",
                        (fts_expr, *m_args, *extra_args, limit)).fetchall()
                except Exception:
                    found = []

        # Fallback to standard LIKE if FTS5 returned nothing or wasn't applicable
        if not found:
            text_cond = "(m.text LIKE ? OR m.orig_text LIKE ? OR ulower(m.text) LIKE ?)" if clean_text else "1=1"
            text_args = (like, like, like_low) if clean_text else ()
            found = rdb.execute(
                "SELECT m.*, ch.peer_id, ch.title, ch.type, '' AS ocr_text, '' AS ocr_summary "
                "FROM messages m JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id "
                "WHERE " + text_cond + mcond + extra_where + own_chat_cond + " ORDER BY m.time DESC LIMIT ?",
                (*text_args, *m_args, *extra_args, limit)).fetchall()

        return {"people": [dict(r) for r in people], "messages": [dict(r) for r in found]}

    def _build_people_conds(
        self,
        pid: int | None = None,
        only_contacts: bool = False,
        folder: str | None = None,
        mfolder_title: str | None = None,
        only_lost: bool = False,
        only_dead: bool = False,
        online_pids: set[int] | None = None,
        allowed_pids: set[int] | None = None,
        vklad_pids: set[int] | None = None,
        ignore_vklad: bool = False,
        vklad_mode: str | None = None,
        dfolder: str | None = None,
    ) -> tuple[list[str], list] | None:
        if allowed_pids is not None and not allowed_pids:
            return None
        conds: list[str] = []
        wargs: list = []
        if pid is not None:
            if allowed_pids is not None and int(pid) not in {int(x) for x in allowed_pids if x is not None}:
                return None
            conds.append("ca.pid=?")
            wargs.append(pid)
        elif allowed_pids is not None:
            conds.append(f"ca.pid IN ({','.join(str(int(x)) for x in allowed_pids)})")
        if dfolder is not None:
            if dfolder == "__none__":
                conds.append("EXISTS (SELECT 1 FROM accounts a_df WHERE a_df.pid=ca.pid AND (a_df.folder IS NULL OR TRIM(a_df.folder)=''))")
            else:
                conds.append("EXISTS (SELECT 1 FROM accounts a_df WHERE a_df.pid=ca.pid AND ulower(TRIM(a_df.folder))=?)")
                wargs.append(dfolder.strip().lower())
        if only_dead and online_pids is not None and online_pids:
            conds.append(f"ca.pid NOT IN ({','.join(str(int(x)) for x in online_pids)})")
        if only_lost and online_pids is not None:
            conds.append(self._lost_sql("c.user_id", online_pids, vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, allowed_pids=allowed_pids))
        if vklad_mode == "only":
            conds.append(self._vklad_sql("c.user_id", vklad_pids, allowed_pids=allowed_pids, online_pids=online_pids))
        elif vklad_mode == "exclude":
            conds.append(f"NOT ({self._vklad_sql('c.user_id', vklad_pids, allowed_pids=allowed_pids, online_pids=online_pids)})")
        # restrict to one MAX folder (snapshotted while the account was alive)
        if folder is not None and pid is not None:
            if folder == "__none__":
                conds.append("NOT EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ca.pid AND mfc.chat_id=ca.chat_id)")
            else:
                conds.append("EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ca.pid AND mfc.chat_id=ca.chat_id AND mfc.folder_id=?)")
                wargs.append(folder)
        elif mfolder_title is not None:
            if mfolder_title == "__none__":
                conds.append("NOT EXISTS (SELECT 1 FROM max_folder_chats mfc WHERE mfc.pid=ca.pid AND mfc.chat_id=ca.chat_id)")
            else:
                titles = self._matching_folder_titles(mfolder_title)
                if not titles:
                    return None
                ph = ",".join("?" * len(titles))
                conds.append(
                    f"EXISTS (SELECT 1 FROM max_folder_chats mfc JOIN max_folders mf ON mf.pid=mfc.pid AND mf.folder_id=mfc.folder_id "
                    f"WHERE mfc.pid=ca.pid AND mfc.chat_id=ca.chat_id AND mf.title IN ({ph}))"
                )
                wargs.extend(titles)
        if only_contacts:
            conds.append("(c.in_contacts = 1 OR c.phone IS NOT NULL OR c.seen IS NOT NULL)")
        return conds, wargs

    def count_people(self, pid: int | None = None, only_contacts: bool = False,
                     after: int | None = None, before: int | None = None,
                     min_msgs: int | None = None, max_msgs: int | None = None,
                     folder: str | None = None, mfolder_title: str | None = None,
                     only_lost: bool = False, only_dead: bool = False,
                     online_pids: set[int] | None = None, allowed_pids: set[int] | None = None,
                     vklad_pids: set[int] | None = None, ignore_vklad: bool = False,
                     vklad_mode: str | None = None, dfolder: str | None = None) -> int:
        """Total count of archived people matching the given filters (for pagination / header counters)."""
        built = self._build_people_conds(
            pid=pid, only_contacts=only_contacts, folder=folder, mfolder_title=mfolder_title,
            only_lost=only_lost, only_dead=only_dead, online_pids=online_pids, allowed_pids=allowed_pids,
            vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, vklad_mode=vklad_mode, dfolder=dfolder,
        )
        if built is None:
            return 0
        conds, wargs = built
        where_sql = ("WHERE " + " AND ".join(conds) + " ") if conds else ""
        if after is None and before is None and min_msgs is None and max_msgs is None:
            row = self._r().execute(
                "SELECT COUNT(DISTINCT c.user_id) FROM contacts c "
                "JOIN contact_accounts ca ON ca.user_id=c.user_id " + where_sql,
                wargs,
            ).fetchone()
            return int((row or [0])[0] or 0)
        having, hargs = [], []
        if after is not None:  having.append("last_time >= ?"); hargs.append(after)
        if before is not None: having.append("last_time <= ?"); hargs.append(before)
        if min_msgs is None and max_msgs is None:
            hsql = (" HAVING " + " AND ".join(having)) if having else ""
            row = self._r().execute(
                "SELECT COUNT(*) FROM (SELECT c.user_id, MAX(ca.last_time) AS last_time "
                "FROM contacts c JOIN contact_accounts ca ON ca.user_id=c.user_id "
                + where_sql + "GROUP BY c.user_id" + hsql + ")",
                (*wargs, *hargs),
            ).fetchone()
            return int((row or [0])[0] or 0)
        if pid is not None:
            cnt_pid = " AND ch.pid=?"
            cnt_pid_args: tuple = (pid,)
        elif allowed_pids is not None:
            cnt_pid = f" AND ch.pid IN ({','.join(str(int(x)) for x in sorted(allowed_pids))})"
            cnt_pid_args = ()
        else:
            cnt_pid = ""
            cnt_pid_args = ()
        if min_msgs is not None: having.append("msg_count >= ?"); hargs.append(min_msgs)
        if max_msgs is not None: having.append("msg_count <= ?"); hargs.append(max_msgs)
        hsql = (" HAVING " + " AND ".join(having)) if having else ""
        counts_sub = ("SELECT ch.peer_id AS cu, COUNT(*) AS n FROM chats ch "
                      "JOIN messages m ON m.pid=ch.pid AND m.chat_id=ch.chat_id "
                      "WHERE ch.type='DIALOG' AND m.deleted=0" + cnt_pid + " GROUP BY ch.peer_id")
        row = self._r().execute(
            "SELECT COUNT(*) FROM (SELECT c.user_id, MAX(ca.last_time) AS last_time, COALESCE(mc.n, 0) AS msg_count "
            "FROM contacts c JOIN contact_accounts ca ON ca.user_id=c.user_id "
            "LEFT JOIN (" + counts_sub + ") mc ON mc.cu=c.user_id "
            + where_sql + "GROUP BY c.user_id" + hsql + ")",
            (*cnt_pid_args, *wargs, *hargs),
        ).fetchone()
        return int((row or [0])[0] or 0)

    def recent_people(self, limit: int = 150, offset: int = 0, pid: int | None = None, only_contacts: bool = False,
                      after: int | None = None, before: int | None = None,
                      min_msgs: int | None = None, max_msgs: int | None = None,
                      sort: str = "recent", folder: str | None = None,
                      mfolder_title: str | None = None, only_lost: bool = False,
                      only_dead: bool = False, online_pids: set[int] | None = None,
                      allowed_pids: set[int] | None = None, vklad_pids: set[int] | None = None,
                      ignore_vklad: bool = False, vklad_mode: str | None = None,
                      dfolder: str | None = None) -> list[dict]:
        """People in the archive, each with `last_time` (last message, epoch ms) and `msg_count` (total
        non-deleted dialog messages with them). Supports `limit` and `offset` pagination."""
        built = self._build_people_conds(
            pid=pid, only_contacts=only_contacts, folder=folder, mfolder_title=mfolder_title,
            only_lost=only_lost, only_dead=only_dead, online_pids=online_pids, allowed_pids=allowed_pids,
            vklad_pids=vklad_pids, ignore_vklad=ignore_vklad, vklad_mode=vklad_mode, dfolder=dfolder,
        )
        if built is None:
            return []
        conds, wargs = built
        where_sql = ("WHERE " + " AND ".join(conds) + " ") if conds else ""
        if pid is not None:
            cnt_pid = " AND ch.pid=?"  # filter on `ch.pid` so SQLite always drives from `chats_peer` -> `messages_chat_alive`!
            cnt_pid_args: tuple = (pid,)
        elif allowed_pids is not None:
            cnt_pid = f" AND ch.pid IN ({','.join(str(int(x)) for x in sorted(allowed_pids))})"
            cnt_pid_args = ()
        else:
            cnt_pid = ""
            cnt_pid_args = ()
        # the per-person message count — `chats_peer` -> `messages_chat_alive` covering index makes each lookup O(log N)
        count_sql = ("(SELECT COUNT(*) FROM chats ch JOIN messages m ON m.pid=ch.pid AND m.chat_id=ch.chat_id "
                     "WHERE ch.type='DIALOG' AND ch.peer_id={a}.user_id AND m.deleted=0" + cnt_pid + ")")
        date_having, date_args = [], []
        if after is not None:  date_having.append("last_time >= ?"); date_args.append(after)
        if before is not None: date_having.append("last_time <= ?"); date_args.append(before)
        by_count = min_msgs is not None or max_msgs is not None or sort in ("most", "least")
        eff_offset = max(0, int(offset or 0))

        if not by_count:
            # FAST path: pick the page by date first (LIMIT/OFFSET), then count messages only for those ≤limit rows —
            # so a huge archive with thousands of contacts doesn't run the count subquery thousands of times.
            direction = "ASC" if sort == "oldest" else "DESC"
            hsql = (" HAVING " + " AND ".join(date_having)) if date_having else ""
            inner = ("SELECT c.*, MAX(ca.last_time) AS last_time "
                     "FROM contacts c JOIN contact_accounts ca ON ca.user_id=c.user_id "
                     + where_sql + "GROUP BY c.user_id" + hsql + " ORDER BY last_time " + direction + " LIMIT ? OFFSET ?")
            sql = ("SELECT q.*, " + count_sql.format(a="q") + " AS msg_count FROM (" + inner
                   + ") q ORDER BY q.last_time " + direction)
            args = (*cnt_pid_args, *wargs, *date_args, limit, eff_offset)
            return [dict(r) for r in self._r().execute(sql, args)]

        # count-based filter/sort: msg_count must be known for every contact. Compute ALL per-peer counts in
        # ONE grouped pass and LEFT JOIN them, instead of a correlated subquery run once per contact — so a big
        # archive is O(messages) here, not O(contacts × count). Same values, same order as the per-row subquery.
        order = {"most": "msg_count DESC", "least": "msg_count ASC"}.get(sort, "last_time DESC")
        having, hargs = list(date_having), list(date_args)
        if min_msgs is not None: having.append("msg_count >= ?"); hargs.append(min_msgs)
        if max_msgs is not None: having.append("msg_count <= ?"); hargs.append(max_msgs)
        hsql = (" HAVING " + " AND ".join(having)) if having else ""
        counts_sub = ("SELECT ch.peer_id AS cu, COUNT(*) AS n FROM messages m "
                      "JOIN chats ch ON ch.pid=m.pid AND ch.chat_id=m.chat_id "
                      "WHERE ch.type='DIALOG' AND m.deleted=0" + cnt_pid + " GROUP BY ch.peer_id")
        args = (*cnt_pid_args, *wargs, *hargs, limit, eff_offset)
        return [dict(r) for r in self._r().execute(
            "SELECT c.*, MAX(ca.last_time) AS last_time, COALESCE(mc.n, 0) AS msg_count "
            "FROM contacts c JOIN contact_accounts ca ON ca.user_id=c.user_id "
            "LEFT JOIN (" + counts_sub + ") mc ON mc.cu=c.user_id "
            + where_sql + "GROUP BY c.user_id" + hsql + " ORDER BY " + order + ", last_time DESC LIMIT ? OFFSET ?", args)]

    def enrich_people(self, people: list[dict], pid: int | None = None,
                      online_pids: set[int] | None = None,
                      vklad_pids: set[int] | None = None,
                      allowed_pids: set[int] | list[int] | None = None) -> list[dict]:
        """Attach rich context to each person row for the Archive UI:
        - `last_pid`, `last_account`, `last_account_folder`, `last_account_alive`, `other_accounts_count`
        - `on_vklad`, `vklad_alive`, `vklad_account`
        - `max_folders`: list of MAX folder titles the person's dialog was in
        - `last_text`, `last_mine`: snippet and sender direction of their latest message."""
        if not people:
            return people
        uids = [int(p["user_id"]) for p in people if p.get("user_id") is not None]
        if not uids:
            return people
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        ap_in = ",".join(str(x) for x in sorted(allowed_set)) if allowed_set else ""
        rdb = self._r()
        del_set = self.deleted_folders_set()
        ph = ",".join("?" * len(uids))

        # 1. Accounts per user (ordered by last_time DESC)
        if allowed_set is not None and not allowed_set:
            ca_rows = []
        else:
            ca_allow_sql = f" AND ca.pid IN ({ap_in})" if allowed_set is not None else ""
            ca_rows = rdb.execute(
                f"SELECT ca.user_id, ca.pid, ca.chat_id, ca.last_time, COALESCE(ch.gone, 0) AS chat_gone, "
                f"COALESCE(a.name, 'Профиль ' || ca.pid) AS account_name, a.folder AS account_folder, a.me_id AS me_id "
                f"FROM contact_accounts ca LEFT JOIN accounts a ON a.pid=ca.pid "
                f"LEFT JOIN chats ch ON ch.pid=ca.pid AND ch.chat_id=ca.chat_id "
                f"WHERE ca.user_id IN ({ph}){ca_allow_sql} ORDER BY ca.last_time DESC",
                uids,
            ).fetchall()
        by_user_accts: dict[int, list[dict]] = {}
        for r in ca_rows:
            d = dict(r)
            af = d.get("account_folder")
            if af and af.strip().lower() in del_set:
                d["account_folder"] = None
            by_user_accts.setdefault(int(d["user_id"]), []).append(d)

        # 2. MAX folders per user
        if allowed_set is not None and not allowed_set:
            mf_rows = []
        elif pid is not None and allowed_set is not None and int(pid) not in allowed_set:
            mf_rows = []
        else:
            mf_cond = f"ca.user_id IN ({ph})" + (
                " AND ca.pid=?"
                if pid is not None
                else (f" AND ca.pid IN ({ap_in})" if allowed_set is not None else "")
            )
            mf_args = (*uids, pid) if pid is not None else tuple(uids)
            mf_rows = rdb.execute(
                f"SELECT ca.user_id, ca.pid AS mf_pid, COALESCE(ch_mf.gone, 0) AS chat_gone, mf.title, mf.position "
                f"FROM contact_accounts ca "
                f"JOIN max_folder_chats mfc ON mfc.pid=ca.pid AND mfc.chat_id=ca.chat_id "
                f"JOIN max_folders mf ON mf.pid=mfc.pid AND mf.folder_id=mfc.folder_id "
                f"LEFT JOIN chats ch_mf ON ch_mf.pid=ca.pid AND ch_mf.chat_id=ca.chat_id "
                f"WHERE {mf_cond} AND mf.title IS NOT NULL "
                f"ORDER BY mf.position, mf.title",
                mf_args,
            ).fetchall()
        by_user_mfolders: dict[int, list[str]] = {}
        by_user_mfolders_seen: dict[int, set[str]] = {}
        by_user_active_mfolders: dict[int, list[str]] = {}
        online_int_set = {int(x) for x in online_pids if x is not None} if online_pids is not None else None
        for r in mf_rows:
            uid = int(r["user_id"])
            t = (r["title"] or "").strip()
            if not t:
                continue
            low = t.lower()
            if low in del_set or low == "channels":
                continue
            if online_int_set is None or (int(r["mf_pid"]) in online_int_set and not int(r["chat_gone"] or 0)):
                by_user_active_mfolders.setdefault(uid, []).append(t)
            seen = by_user_mfolders_seen.setdefault(uid, set())
            if low not in seen:
                seen.add(low)
                by_user_mfolders.setdefault(uid, []).append(t)

        vk_set = {
            int(x) for x in (vklad_pids or set())
            if allowed_set is None or int(x) in allowed_set
        }

        def _is_acct_vklad(a: dict) -> bool:
            apid = int(a.get("pid") or 0)
            if apid in vk_set:
                return True
            aname = (a.get("account_name") or "").lower()
            afold = (a.get("account_folder") or "").lower()
            return ("вклад" in aname) or ("vklad" in aname) or ("вклад" in afold) or ("vklad" in afold)

        # 3. Enrich each person + fetch last message snippet
        for p in people:
            uid = int(p["user_id"])
            accts = by_user_accts.get(uid, [])
            mfolders = by_user_mfolders.get(uid, [])
            vklad_accts = [a for a in accts if _is_acct_vklad(a)]
            if online_int_set is not None:
                eff_vklad_accts = [
                    a for a in vklad_accts
                    if int(a["pid"]) in online_int_set and not int(a.get("chat_gone") or 0)
                ]
                active_mfolders = by_user_active_mfolders.get(uid, [])
                mfolder_has_vklad = any(("вклад" in mf.lower() or "vklad" in mf.lower()) for mf in active_mfolders)
            else:
                eff_vklad_accts = vklad_accts
                mfolder_has_vklad = any(("вклад" in mf.lower() or "vklad" in mf.lower()) for mf in mfolders)
            p["on_vklad"] = bool(eff_vklad_accts or mfolder_has_vklad)
            p["vklad_account"] = eff_vklad_accts[0]["account_name"] if eff_vklad_accts else None
            p["vklad_alive"] = bool(online_int_set is not None and (eff_vklad_accts or mfolder_has_vklad))

            chosen = None
            if pid is not None:
                for a in accts:
                    if int(a["pid"]) == int(pid):
                        chosen = a
                        break
            if chosen is None and accts:
                # Prefer a non-Vklad account as primary display when available so the manager sees which working/dropped account the client belonged to
                non_vk = [a for a in accts if not _is_acct_vklad(a)]
                chosen = non_vk[0] if non_vk else accts[0]

            if chosen:
                c_pid = int(chosen["pid"])
                c_cid = int(chosen["chat_id"] or 0)
                c_me = chosen.get("me_id")
                p["last_pid"] = c_pid
                p["last_account"] = chosen["account_name"]
                p["last_account_folder"] = chosen.get("account_folder")
                p["last_account_alive"] = bool(online_pids is not None and c_pid in online_pids)
                p["other_accounts_count"] = max(0, len(accts) - 1)
                # Fetch latest non-deleted message for this dialog
                mrow = None
                if c_cid:
                    mrow = rdb.execute(
                        "SELECT text, kind, attaches, sender, time FROM messages "
                        "WHERE pid=? AND chat_id=? AND deleted=0 ORDER BY time DESC LIMIT 1",
                        (c_pid, c_cid),
                    ).fetchone()
                if mrow is None:
                    fb_pid_sql = (
                        "AND ch.pid=? "
                        if pid is not None
                        else (f"AND ch.pid IN ({ap_in}) " if allowed_set is not None else "")
                    )
                    mrow = rdb.execute(
                        "SELECT m.text, m.kind, m.attaches, m.sender, m.time FROM chats ch "
                        "JOIN messages m ON m.pid=ch.pid AND m.chat_id=ch.chat_id "
                        f"WHERE ch.peer_id=? AND ch.type='DIALOG' AND m.deleted=0 {fb_pid_sql}"
                        "ORDER BY m.time DESC LIMIT 1",
                        (uid, pid) if pid is not None else (uid,),
                    ).fetchone()
                if mrow:
                    txt = (mrow["text"] or "").strip().replace("\n", " ")
                    if not txt and (mrow["kind"] or mrow["attaches"]):
                        txt = format_kind_label(mrow["kind"], mrow["attaches"])
                    if len(txt) > 120:
                        txt = txt[:117] + "…"
                    p["last_text"] = txt
                    p["last_mine"] = bool(c_me and mrow["sender"] == c_me)
                else:
                    p["last_text"] = ""
                    p["last_mine"] = False
            else:
                p["last_pid"] = None
                p["last_account"] = None
                p["last_account_folder"] = None
                p["last_account_alive"] = False
                p["other_accounts_count"] = 0
                p["last_text"] = ""
                p["last_mine"] = False

            p["max_folders"] = mfolders
            known_avas = getattr(self, "_known_avatar_rels", None)
            if known_avas is None:
                known_avas = self._known_avatar_rels = set()
            if "avatar_path" not in p:
                p["avatar_path"] = self.get_avatar_path(user_id=uid)
            elif p.get("avatar_path"):
                ava_rel_s = str(p["avatar_path"])
                if ava_rel_s not in known_avas:
                    if (self.root / ava_rel_s).exists():
                        known_avas.add(ava_rel_s)
                    else:
                        p["avatar_path"] = None
            # Self-heal fallback contact name if it's still 'id ...' or 'неизвестный'
            cur_name = (p.get("name") or "").strip()
            if not cur_name or cur_name.startswith("id ") or cur_name == "неизвестный":
                if allowed_set is not None and not allowed_set:
                    trow = None
                else:
                    ch_t_scope = f" AND pid IN ({ap_in})" if allowed_set is not None else ""
                    trow = rdb.execute(
                        f"SELECT title FROM chats WHERE peer_id=?{ch_t_scope} AND title IS NOT NULL AND title != '' "
                        "AND title NOT LIKE 'чат %' AND title NOT LIKE 'id %' AND title != 'неизвестный' "
                        "ORDER BY seen DESC LIMIT 1",
                        (uid,),
                    ).fetchone()
                if trow and trow["title"]:
                    p["name"] = trow["title"]
        return people

    def account_rescue_summary(self, pid: int, online_pids: set[int] | None = None, limit: int = 8) -> dict:
        """Build a summary of a dropped account's clients and MAX folders for Telegram drop notifications."""
        rdb = self._r()
        arow = rdb.execute("SELECT pid, name, folder FROM accounts WHERE pid=?", (pid,)).fetchone()
        name = arow["name"] if arow and arow["name"] else f"Профиль {pid}"
        folder = arow["folder"] if arow else None
        if folder and self.is_folder_deleted(folder):
            folder = None
        total_people = int((rdb.execute(
            "SELECT COUNT(DISTINCT user_id) FROM contact_accounts WHERE pid=?", (pid,)
        ).fetchone() or [0])[0] or 0)
        last_time = int((rdb.execute(
            "SELECT COALESCE(MAX(last_time), 0) FROM contact_accounts WHERE pid=?", (pid,)
        ).fetchone() or [0])[0] or 0)
        eff_online = set(online_pids or set()) - {int(pid)}
        lost_cond = self._lost_sql("ca.user_id", eff_online)
        lost_people = int((rdb.execute(
            f"SELECT COUNT(DISTINCT ca.user_id) FROM contact_accounts ca "
            f"JOIN contacts c ON c.user_id=ca.user_id WHERE ca.pid=? AND {lost_cond}",
            (pid,),
        ).fetchone() or [0])[0] or 0)
        folders = [f for f in self.folders_for(pid) if f.get("id") != "__none__" and f.get("people")]
        recent = self.recent_people(
            limit=limit, pid=pid, only_lost=True, online_pids=eff_online, sort="recent"
        )
        if not recent and total_people:
            recent = self.recent_people(limit=limit, pid=pid, sort="recent")
        self.enrich_people(recent, pid=pid, online_pids=eff_online)
        return {
            "pid": pid,
            "name": name,
            "folder": folder,
            "total_people": total_people,
            "lost_people": lost_people,
            "last_time": last_time,
            "folders": folders,
            "recent_clients": recent,
        }

    def account_chats(self, pid: int, me_id: int | None = None) -> list[dict]:
        """All non-dialog chats (channels and groups) created by/owned by this account.
        Returns [{pid, chat_id, type, title, owner, newest, msg_count, last_text, avatar_url, avatar_path}] sorted by msg_count desc, newest desc."""
        rdb = self._r()
        if me_id is None:
            row = rdb.execute("SELECT me_id FROM accounts WHERE pid=?", (pid,)).fetchone()
            if row and row[0]:
                me_id = row[0]
        if me_id is None:
            return []
        rows = rdb.execute("""
            SELECT ch.pid, ch.chat_id, ch.type, ch.title, ch.owner, ch.newest, ch.avatar_url, ch.avatar_path,
                   (SELECT COUNT(*) FROM messages m WHERE m.pid=ch.pid AND m.chat_id=ch.chat_id AND m.deleted=0) AS msg_count,
                   (SELECT m.text FROM messages m WHERE m.pid=ch.pid AND m.chat_id=ch.chat_id AND m.deleted=0 ORDER BY m.time DESC LIMIT 1) AS last_text
            FROM chats ch
            WHERE ch.pid=? AND ch.type IN ('CHAT', 'CHANNEL')
              AND ch.owner IS NOT NULL AND ch.owner = ?
            ORDER BY msg_count DESC, ch.newest DESC
        """, (pid, me_id)).fetchall()
        out = [dict(r) for r in rows]
        for ch in out:
            if not ch.get("avatar_path") or not (self.root / str(ch["avatar_path"])).exists():
                ch["avatar_path"] = self.get_avatar_path(pid=int(ch["pid"]), chat_id=int(ch["chat_id"]))
        return out

    def contacts_by_ids(self, user_ids: list[int]) -> dict[int, dict]:
        """Fast read-only lookup of contact names/phones/links/avatars by user_id."""
        if not user_ids:
            return {}
        clean = list({int(u) for u in user_ids if u})
        if not clean:
            return {}
        rdb = self._r()
        placeholders = ",".join("?" * len(clean))
        rows = rdb.execute(
            f"SELECT user_id, name, phone, link, seen, avatar_url, avatar_path FROM contacts WHERE user_id IN ({placeholders})",
            clean,
        ).fetchall()
        out: dict[int, dict] = {}
        for r in rows:
            uid = int(r["user_id"])
            ava_path = r["avatar_path"]
            if ava_path and not (self.root / str(ava_path)).exists():
                ava_path = None
            if not ava_path:
                fallback = f"avatars/u_{uid}.jpg"
                if (self.root / fallback).exists():
                    ava_path = fallback
            out[uid] = {
                "name": r["name"],
                "phone": r["phone"],
                "link": r["link"],
                "seen": r["seen"],
                "avatar_url": r["avatar_url"],
                "avatar_path": ava_path,
            }
        return out

    def warm_chats_for_account(self, pid: int, me_id: int | None = None,
                               dialogs_only: bool = True, limit: int = 250) -> list[dict]:
        """Construct MAX-compatible chat dicts from the archive for instant warm startup before live CDP chat_list finishes."""
        rdb = self._r()
        if not me_id or int(me_id) <= 0:
            row = rdb.execute("SELECT me_id FROM accounts WHERE pid=?", (pid,)).fetchone()
            if row and row[0]:
                me_id = int(row[0])
        if dialogs_only or not me_id or int(me_id) <= 0:
            type_cond = "AND ch.type = 'DIALOG' AND ch.chat_id > 0"
            q_args: tuple = (int(pid), int(limit))
        else:
            type_cond = (
                "AND ((ch.type = 'DIALOG' AND ch.chat_id > 0) "
                "OR (ch.type = 'CHAT' AND ch.owner IS NOT NULL AND ch.owner = ?))"
            )
            q_args = (int(pid), int(me_id), int(limit))
        rows = rdb.execute(
            f"""
            SELECT ch.chat_id, ch.type, ch.title, ch.peer_id, ch.owner, ch.status, ch.newest,
                   m.msg_id, m.time AS m_time, m.sender AS m_sender, m.text AS m_text,
                   m.attaches AS m_attaches, m.reactions AS m_reactions
            FROM chats ch
            LEFT JOIN contacts ct ON ct.user_id = ch.peer_id
            LEFT JOIN messages m ON m.pid = ch.pid AND m.chat_id = ch.chat_id AND m.time = ch.newest AND m.deleted = 0
            WHERE ch.pid = ? AND ch.gone = 0 AND ch.newest > 0
              AND (ct.link IS NULL OR LOWER(TRIM(ct.link)) NOT LIKE '%bot')
              AND (ct.about IS NULL OR LOWER(TRIM(ct.about)) NOT LIKE '@%bot')
              {type_cond}
            GROUP BY ch.chat_id
            ORDER BY ch.newest DESC
            LIMIT ?
            """,
            q_args,
        ).fetchall()
        out: list[dict] = []
        for r in rows:
            cid = int(r["chat_id"])
            ctype = r["type"] or ("DIALOG" if cid > 0 else "CHAT")
            peer = int(r["peer_id"]) if r["peer_id"] else (cid if (ctype == "DIALOG" and cid > 0) else None)
            parts: dict[str, int] = {}
            if peer:
                parts[str(peer)] = 0
            if me_id:
                parts[str(me_id)] = 0
            attaches = []
            if r["m_attaches"]:
                try:
                    attaches = json.loads(r["m_attaches"])
                except Exception:
                    attaches = []
            r_info = None
            if r["m_reactions"]:
                try:
                    r_info = json.loads(r["m_reactions"])
                except Exception:
                    r_info = None
            last_msg = None
            if r["m_time"] or r["newest"]:
                last_msg = {
                    "id": r["msg_id"] or str(r["newest"] or 0),
                    "time": int(r["m_time"] or r["newest"] or 0),
                    "sender": r["m_sender"],
                    "text": r["m_text"] or "",
                    "attaches": attaches,
                }
                if isinstance(r_info, dict) and r_info.get("counters"):
                    last_msg["reactionInfo"] = r_info
            out.append({
                "id": cid,
                "type": ctype,
                "title": r["title"],
                "owner": r["owner"],
                "status": r["status"] or "ACTIVE",
                "participants": parts,
                "peer": peer,
                "newMessages": 0,
                "lastMessage": last_msg,
                "_from_archive": True,
            })
        return out

    def person(self, user_id: int, allowed_pids: set[int] | list[int] | None = None) -> dict | None:
        rdb = self._r()
        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if not allowed_set:
                return None
            pid_cond = f" AND ca.pid IN ({','.join(str(x) for x in sorted(allowed_set))})"
        else:
            allowed_set = None
            pid_cond = ""
        c = rdb.execute("SELECT * FROM contacts WHERE user_id=?", (user_id,)).fetchone()
        accounts = [dict(r) for r in rdb.execute(
            "SELECT ca.*, a.name AS account, a.folder AS folder, ch.gone, ch.status, ch.type FROM contact_accounts ca "
            "LEFT JOIN accounts a ON a.pid=ca.pid LEFT JOIN chats ch ON ch.pid=ca.pid AND ch.chat_id=ca.chat_id "
            f"WHERE ca.user_id=?{pid_cond} ORDER BY ca.last_time DESC", (user_id,))]
        if allowed_set is not None and not accounts:
            return None
        if c is None and not accounts:
            return None
        out = dict(c) if c else {"user_id": user_id, "name": f"id {user_id}"}
        if not out.get("avatar_path") or not (self.root / str(out["avatar_path"])).exists():
            out["avatar_path"] = self.get_avatar_path(user_id=user_id)
        cur_name = (out.get("name") or "").strip()
        if not cur_name or cur_name == f"id {user_id}" or cur_name == "неизвестный" or cur_name.startswith("id "):
            ch_pid_cond = (
                f" AND pid IN ({','.join(str(x) for x in sorted(allowed_set))})"
                if allowed_set is not None
                else ""
            )
            row = rdb.execute(
                f"SELECT title FROM chats WHERE peer_id=?{ch_pid_cond} AND title IS NOT NULL AND title != '' "
                "AND title NOT LIKE 'чат %' AND title NOT LIKE 'id %' AND title != 'неизвестный' "
                "ORDER BY seen DESC LIMIT 1", (user_id,)
            ).fetchone()
            if row and row["title"]:
                out["name"] = row["title"]
        return {**out, "accounts": accounts}

    def search_leads_detailed(
        self,
        query: str,
        allowed_pids: set[int] | list[int] | None = None,
        limit: int = 12,
    ) -> list[dict]:
        """Fast read-only lead lookup by MAX `user_id`, `chat_id`, phone number, `@link`, or name.
        Returns up to `limit` matched leads, each with all `(pid, chat_id)` accounts, Dolphin folder,
        MAX in-app folders, message counts (total / incoming / outgoing), and latest message snippet."""
        q_raw = str(query or "").strip()
        if not q_raw:
            return []

        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if not allowed_set:
                return []
            pid_in = ",".join(str(x) for x in sorted(allowed_set))
        else:
            allowed_set = None
            pid_in = ""

        rdb = self._r()
        del_set = self.deleted_folders_set()
        own_me_ids = {
            int(r[0])
            for r in rdb.execute("SELECT me_id FROM accounts WHERE me_id IS NOT NULL")
            if r and r[0]
        }
        excluded_uids = own_me_ids | {543835}

        m_id = re.match(
            r"^(?:id|uid|user|user_id|chat|chat_id|cid|лид|айди)?[\s:=#]*(-?\d{2,20})$",
            q_raw,
            re.IGNORECASE,
        )
        exact_id = int(m_id.group(1)) if m_id else None
        digits = re.sub(r"\D", "", q_raw)
        stripped_prefix = re.sub(
            r"^(?:id|uid|user|user_id|chat|chat_id|cid|лид|айди)\b[\s:=#]*",
            "",
            q_raw,
            flags=re.IGNORECASE,
        ).strip()
        has_letters = bool(re.search(r"[a-zA-Zа-яА-ЯёЁ]", stripped_prefix))

        matched_uids: list[int] = []
        seen_uids: set[int] = set()

        def _add_uid(u: Any) -> None:
            try:
                u_i = int(u)
            except (TypeError, ValueError):
                return
            if u_i <= 0 or u_i in excluded_uids or u_i in seen_uids:
                return
            seen_uids.add(u_i)
            matched_uids.append(u_i)

        ca_scope = f" AND pid IN ({pid_in})" if allowed_set is not None else ""
        ch_scope = f" AND ch.pid IN ({pid_in})" if allowed_set is not None else ""

        # Stage A: Exact MAX user_id / peer_id / chat_id resolution
        if exact_id is not None:
            if exact_id > 0:
                if rdb.execute(
                    f"SELECT 1 FROM contact_accounts WHERE user_id=?{ca_scope} LIMIT 1",
                    (exact_id,),
                ).fetchone():
                    _add_uid(exact_id)
                elif rdb.execute(
                    f"SELECT 1 FROM chats ch WHERE ch.peer_id=?{ch_scope} LIMIT 1",
                    (exact_id,),
                ).fetchone():
                    _add_uid(exact_id)
                elif rdb.execute(
                    f"SELECT 1 FROM messages WHERE sender=?{ca_scope} LIMIT 1",
                    (exact_id,),
                ).fetchone():
                    _add_uid(exact_id)
                elif allowed_set is None and rdb.execute(
                    "SELECT 1 FROM contacts WHERE user_id=? LIMIT 1",
                    (exact_id,),
                ).fetchone():
                    _add_uid(exact_id)
                elif rdb.execute(
                    f"SELECT 1 FROM chats ch JOIN accounts a ON a.pid=ch.pid "
                    f"WHERE ch.type='DIALOG' AND ch.peer_id IS NULL AND a.me_id IS NOT NULL "
                    f"AND ch.chat_id = ((? | a.me_id) - (? & a.me_id)){ch_scope} LIMIT 1",
                    (exact_id, exact_id),
                ).fetchone():
                    _add_uid(exact_id)

            # Also check if exact_id is a chat_id (dialog or group) -> resolve peer/participants
            for crow in rdb.execute(
                f"SELECT ch.peer_id, ch.type, ch.chat_id, a.me_id "
                f"FROM chats ch LEFT JOIN accounts a ON a.pid=ch.pid WHERE ch.chat_id=?{ch_scope}",
                (exact_id,),
            ):
                if crow["peer_id"]:
                    _add_uid(crow["peer_id"])
                elif crow["type"] == "DIALOG" and int(crow["chat_id"] or 0) > 0 and crow["me_id"]:
                    _add_uid(int(crow["chat_id"]))
            for carow in rdb.execute(
                f"SELECT user_id FROM contact_accounts WHERE chat_id=?{ca_scope} ORDER BY last_time DESC LIMIT ?",
                (exact_id, limit),
            ):
                _add_uid(carow["user_id"])

        # Stage B: Phone number lookup (+7..., 89..., 10-15 digits, or fallback >=7 digits)
        is_phone_query = (
            q_raw.startswith("+")
            or (10 <= len(digits) <= 15 and not has_letters)
            or (not matched_uids and len(digits) >= 7 and not has_letters)
        )
        if is_phone_query and digits:
            needles = [digits]
            if len(digits) == 11 and digits[0] in ("7", "8"):
                needles = list(dict.fromkeys([digits, "7" + digits[1:], "8" + digits[1:], digits[1:]]))
            phone_norm_expr = "REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(c.phone, '+', ''), '-', ''), ' ', ''), '(', ''), ')', '')"
            or_clauses = " OR ".join(f"{phone_norm_expr} LIKE ?" for _ in needles)
            scope_exists = (
                f" AND (EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=c.user_id AND ca.pid IN ({pid_in})) "
                f"OR EXISTS (SELECT 1 FROM chats ch WHERE ch.peer_id=c.user_id AND ch.pid IN ({pid_in})))"
                if allowed_set is not None
                else ""
            )
            lt_sub = (
                f"(SELECT COALESCE(MAX(last_time), 0) FROM contact_accounts WHERE user_id=c.user_id AND pid IN ({pid_in}))"
                if allowed_set is not None
                else "(SELECT COALESCE(MAX(last_time), 0) FROM contact_accounts WHERE user_id=c.user_id)"
            )
            for prow in rdb.execute(
                f"SELECT c.user_id FROM contacts c WHERE c.phone IS NOT NULL AND ({or_clauses}){scope_exists} "
                f"ORDER BY {lt_sub} DESC LIMIT ?",
                (*[f"%{nd}%" for nd in needles], max(limit, 20)),
            ):
                _add_uid(prow["user_id"])

        # Stage C: Name / @link / dialog title lookup
        if has_letters or q_raw.startswith("@") or ("max.ru" in q_raw.lower()) or (not matched_uids and exact_id is None and len(q_raw) >= 2):
            clean_handle = stripped_prefix.lstrip("@").strip()
            if clean_handle:
                like_orig = f"%{clean_handle}%"
                like_low = f"%{clean_handle.lower()}%"
                scope_exists = (
                    f" AND (EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id=c.user_id AND ca.pid IN ({pid_in})) "
                    f"OR EXISTS (SELECT 1 FROM chats ch WHERE ch.peer_id=c.user_id AND ch.pid IN ({pid_in})))"
                    if allowed_set is not None
                    else ""
                )
                lt_sub = (
                    f"(SELECT COALESCE(MAX(last_time), 0) FROM contact_accounts WHERE user_id=c.user_id AND pid IN ({pid_in}))"
                    if allowed_set is not None
                    else "(SELECT COALESCE(MAX(last_time), 0) FROM contact_accounts WHERE user_id=c.user_id)"
                )
                for nrow in rdb.execute(
                    f"SELECT c.user_id FROM contacts c "
                    f"WHERE (c.name LIKE ? OR ulower(c.name) LIKE ? OR ulower(c.link) LIKE ?){scope_exists} "
                    f"ORDER BY {lt_sub} DESC LIMIT ?",
                    (like_orig, like_low, like_low, max(limit, 20)),
                ):
                    _add_uid(nrow["user_id"])
                for ch_nrow in rdb.execute(
                    f"SELECT ch.peer_id FROM chats ch "
                    f"WHERE ch.type='DIALOG' AND ch.peer_id IS NOT NULL "
                    f"AND (ch.title LIKE ? OR ulower(ch.title) LIKE ?){ch_scope} "
                    f"ORDER BY ch.newest DESC LIMIT ?",
                    (like_orig, like_low, max(limit, 20)),
                ):
                    _add_uid(ch_nrow["peer_id"])

        if not matched_uids:
            return []

        chats_map = self.chats_with(matched_uids[: max(limit * 2, 20)], allowed_pids=allowed_set)
        results: list[dict] = []

        for uid in matched_uids:
            if len(results) >= limit:
                break
            crow = rdb.execute("SELECT * FROM contacts WHERE user_id=?", (uid,)).fetchone()
            c_dict = dict(crow) if crow else {"user_id": uid, "name": f"id {uid}"}

            # Gather all (pid, chat_id, last_time_hint) pairs for this user
            by_pid_cid: dict[int, tuple[int, int]] = {}
            for ca_r in rdb.execute(
                f"SELECT pid, chat_id, last_time FROM contact_accounts WHERE user_id=?{ca_scope} ORDER BY last_time DESC",
                (uid,),
            ):
                p_i = int(ca_r["pid"])
                c_i = int(ca_r["chat_id"] or 0)
                lt_i = int(ca_r["last_time"] or 0)
                prev = by_pid_cid.get(p_i)
                if prev is None or (prev[0] <= 0 < c_i) or (lt_i > prev[1] and (c_i > 0 or prev[0] <= 0)):
                    by_pid_cid[p_i] = (c_i, lt_i)

            for cw in chats_map.get(uid, []):
                p_i = int(cw["pid"])
                c_i = int(cw.get("chat_id") or 0)
                prev = by_pid_cid.get(p_i)
                if prev is None or (prev[0] <= 0 < c_i):
                    by_pid_cid[p_i] = (c_i, prev[1] if prev else 0)

            if not by_pid_cid:
                for m_r in rdb.execute(
                    f"SELECT pid, chat_id, MAX(time) AS lt FROM messages WHERE sender=?{ca_scope} GROUP BY pid, chat_id ORDER BY lt DESC",
                    (uid,),
                ):
                    p_i = int(m_r["pid"])
                    c_i = int(m_r["chat_id"] or 0)
                    lt_i = int(m_r["lt"] or 0)
                    if p_i not in by_pid_cid or (by_pid_cid[p_i][0] <= 0 < c_i):
                        by_pid_cid[p_i] = (c_i, lt_i)

            pid_entries: list[dict] = []
            best_person_time = 0
            for p_i, (c_i, lt_hint) in by_pid_cid.items():
                if allowed_set is not None and p_i not in allowed_set:
                    continue
                arow = rdb.execute("SELECT pid, name, folder, me_id FROM accounts WHERE pid=?", (p_i,)).fetchone()
                acc_name = (arow["name"] if arow and arow["name"] else None) or f"Профиль {p_i}"
                acc_folder = (arow["folder"] or "").strip() if arow and arow["folder"] else ""
                if acc_folder and acc_folder.lower() in del_set:
                    continue
                me_id = int(arow["me_id"]) if arow and arow["me_id"] else None
                if me_id and uid == me_id:
                    continue

                if c_i == 0 and me_id and uid > 0:
                    xor_cid = uid
                    if rdb.execute("SELECT 1 FROM chats WHERE pid=? AND chat_id=? LIMIT 1", (p_i, xor_cid)).fetchone() or rdb.execute(
                        "SELECT 1 FROM messages WHERE pid=? AND chat_id=? LIMIT 1", (p_i, xor_cid)
                    ).fetchone():
                        c_i = xor_cid

                ch_row = (
                    rdb.execute(
                        "SELECT type, title, gone, cleared, status, newest, oldest FROM chats WHERE pid=? AND chat_id=?",
                        (p_i, c_i),
                    ).fetchone()
                    if c_i
                    else None
                )
                if ch_row and ch_row["title"]:
                    if str(ch_row["title"]).strip().lower() in EXCLUDED_LEAD_DIALOG_TITLES:
                        continue

                msg_count = 0
                in_count = 0
                out_count = 0
                first_time = int(ch_row["oldest"] or 0) if ch_row else 0
                last_time = max(lt_hint, int(ch_row["newest"] or 0) if ch_row else 0)
                last_text = ""
                last_mine = False

                if c_i:
                    st_row = rdb.execute(
                        "SELECT COUNT(*) AS cnt, "
                        "SUM(CASE WHEN ? IS NOT NULL AND sender = ? THEN 1 ELSE 0 END) AS out_c, "
                        "SUM(CASE WHEN sender IS NOT NULL AND (? IS NULL OR sender != ?) THEN 1 ELSE 0 END) AS in_c, "
                        "MIN(time) AS t0, MAX(time) AS t1 "
                        "FROM messages WHERE pid=? AND chat_id=? AND deleted=0",
                        (me_id, me_id, me_id, me_id, p_i, c_i),
                    ).fetchone()
                    if st_row and st_row["cnt"]:
                        msg_count = int(st_row["cnt"] or 0)
                        out_count = int(st_row["out_c"] or 0)
                        in_count = int(st_row["in_c"] or 0)
                        if st_row["t0"]:
                            first_time = int(st_row["t0"])
                        if st_row["t1"]:
                            last_time = max(last_time, int(st_row["t1"]))
                    mrow = rdb.execute(
                        "SELECT text, kind, attaches, sender, time FROM messages "
                        "WHERE pid=? AND chat_id=? AND deleted=0 ORDER BY time DESC LIMIT 1",
                        (p_i, c_i),
                    ).fetchone()
                    if mrow:
                        txt = (mrow["text"] or "").strip().replace("\n", " ")
                        if not txt and (mrow["kind"] or mrow["attaches"]):
                            txt = format_kind_label(mrow["kind"], mrow["attaches"])
                        if len(txt) > 140:
                            txt = txt[:137] + "…"
                        last_text = txt
                        last_mine = bool(me_id and mrow["sender"] == me_id)

                mfolders: list[str] = []
                if c_i:
                    seen_mf: set[str] = set()
                    for mf_r in rdb.execute(
                        "SELECT mf.title FROM max_folder_chats mfc "
                        "JOIN max_folders mf ON mf.pid=mfc.pid AND mf.folder_id=mfc.folder_id "
                        "WHERE mfc.pid=? AND mfc.chat_id=? AND mf.title IS NOT NULL "
                        "ORDER BY mf.position, mf.title",
                        (p_i, c_i),
                    ):
                        t_mf = (mf_r["title"] or "").strip()
                        low_mf = t_mf.lower()
                        if t_mf and low_mf != "channels" and low_mf not in del_set and low_mf not in seen_mf:
                            seen_mf.add(low_mf)
                            mfolders.append(t_mf)

                best_person_time = max(best_person_time, last_time)
                pid_entries.append({
                    "pid": p_i,
                    "account_name": acc_name,
                    "folder": acc_folder or None,
                    "me_id": me_id,
                    "chat_id": c_i,
                    "chat_type": (ch_row["type"] if ch_row else None) or ("DIALOG" if c_i >= 0 else "CHAT"),
                    "gone": int(ch_row["gone"] or 0) if ch_row else 0,
                    "cleared": int(ch_row["cleared"] or 0) if ch_row else 0,
                    "msg_count": msg_count,
                    "in_count": in_count,
                    "out_count": out_count,
                    "first_time": first_time,
                    "last_time": last_time,
                    "last_text": last_text,
                    "last_mine": last_mine,
                    "max_folders": mfolders,
                })

            if not pid_entries and allowed_set is not None:
                continue

            pid_entries.sort(key=lambda x: (int(x.get("last_time") or 0), int(x.get("msg_count") or 0)), reverse=True)

            cur_name = str(c_dict.get("name") or "").strip()
            if not cur_name or cur_name == f"id {uid}" or cur_name == "неизвестный" or cur_name.startswith("id "):
                trow = rdb.execute(
                    f"SELECT title FROM chats ch WHERE ch.peer_id=?{ch_scope} AND ch.title IS NOT NULL AND ch.title != '' "
                    "AND ch.title NOT LIKE 'чат %' AND ch.title NOT LIKE 'id %' AND ch.title != 'неизвестный' "
                    "ORDER BY ch.seen DESC, ch.newest DESC LIMIT 1",
                    (uid,),
                ).fetchone()
                if trow and trow["title"] and str(trow["title"]).strip().lower() not in EXCLUDED_LEAD_DIALOG_TITLES:
                    cur_name = str(trow["title"]).strip()

            results.append({
                "user_id": uid,
                "name": cur_name or f"id {uid}",
                "phone": c_dict.get("phone") or None,
                "link": c_dict.get("link") or None,
                "about": c_dict.get("about") or None,
                "last_time": best_person_time,
                "accounts": pid_entries,
            })

        return results

    def chats_with(
        self,
        user_ids: list[int],
        allowed_pids: set[int] | list[int] | None = None,
    ) -> dict[int, list[dict]]:
        """For each person: in which account(s) there is a personal chat with them and whether it is deleted."""
        if not user_ids:
            return {}
        clean = [int(u) for u in user_ids if u is not None]
        if not clean:
            return {}
        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if not allowed_set:
                return {}
            pid_in = ",".join(str(x) for x in sorted(allowed_set))
            ch_pid_sql = f" AND pid IN ({pid_in})"
            ca_pid_sql = f" AND ca.pid IN ({pid_in})"
            ch2_pid_sql = f" AND ch.pid IN ({pid_in})"
        else:
            ch_pid_sql = ""
            ca_pid_sql = ""
            ch2_pid_sql = ""
        out: dict[int, list[dict]] = {}
        seen_pairs: set[tuple[int, int, int]] = set()
        rdb = self._r()
        ph = ",".join("?" * len(clean))
        for r in rdb.execute(
                f"SELECT peer_id, pid, chat_id, gone FROM chats "
                f"WHERE type='DIALOG' AND peer_id IN ({ph}){ch_pid_sql}",
                clean):
            if r["peer_id"]:
                key = (int(r["peer_id"]), int(r["pid"]), int(r["chat_id"]))
                if key not in seen_pairs:
                    seen_pairs.add(key)
                    out.setdefault(int(r["peer_id"]), []).append({"pid": r["pid"], "chat_id": r["chat_id"], "gone": r["gone"] or 0})
        for r in rdb.execute(
                f"""SELECT ca.user_id AS peer_id, ca.pid, ca.chat_id, COALESCE(ch.gone, 0) AS gone
                    FROM contact_accounts ca
                    LEFT JOIN chats ch ON ch.pid=ca.pid AND ch.chat_id=ca.chat_id
                    WHERE ca.user_id IN ({ph}) AND ca.chat_id > 0 AND (ch.type IS NULL OR ch.type = 'DIALOG'){ca_pid_sql}""",
                clean):
            if r["peer_id"]:
                key = (int(r["peer_id"]), int(r["pid"]), int(r["chat_id"]))
                if key not in seen_pairs:
                    seen_pairs.add(key)
                    out.setdefault(int(r["peer_id"]), []).append({"pid": r["pid"], "chat_id": r["chat_id"], "gone": r["gone"] or 0})
        for r in rdb.execute(
                f"""SELECT ((ch.chat_id | a.me_id) - (ch.chat_id & a.me_id)) AS peer_id, ch.pid, ch.chat_id, ch.gone
                    FROM chats ch
                    JOIN accounts a ON a.pid=ch.pid
                    WHERE ch.type='DIALOG' AND ch.peer_id IS NULL AND ch.chat_id > 0 AND a.me_id IS NOT NULL
                      AND ((ch.chat_id | a.me_id) - (ch.chat_id & a.me_id)) IN ({ph}){ch2_pid_sql}""",
                clean):
            if r["peer_id"]:
                key = (int(r["peer_id"]), int(r["pid"]), int(r["chat_id"]))
                if key not in seen_pairs:
                    seen_pairs.add(key)
                    out.setdefault(int(r["peer_id"]), []).append({"pid": r["pid"], "chat_id": r["chat_id"], "gone": r["gone"] or 0})
        return out

    def count_messages(self, pid: int, chat_id: int) -> int:
        """How many (non-deleted) messages are archived for one chat — used to tell «the client cleared the live
        history but we still have it» apart from «this chat was always empty»."""
        r = self._r().execute("SELECT COUNT(*) FROM messages WHERE pid=? AND chat_id=? AND deleted=0",
                              (pid, chat_id)).fetchone()
        return (r or [0])[0]

    def count_before(self, pid: int, chat_id: int, before_time: int) -> int:
        """Non-deleted archived messages OLDER than `before_time` for one chat. If MAX now shows messages only from
        some point on, this counts the earlier ones we still have — i.e. what the client cleared on MAX's side."""
        r = self._r().execute("SELECT COUNT(*) FROM messages WHERE pid=? AND chat_id=? AND deleted=0 AND time < ?",
                              (pid, chat_id, before_time)).fetchone()
        return (r or [0])[0]

    def _batch_files_for_rows(self, rdb: sqlite3.Connection, pairs: list[tuple[int, str]]) -> dict[tuple[int, str], list[dict]]:
        if not pairs:
            return {}
        uniq = list(dict.fromkeys((int(p), str(m)) for p, m in pairs if p is not None and m))
        out: dict[tuple[int, str], list[dict]] = {}
        for i in range(0, len(uniq), 350):
            chunk = uniq[i:i + 350]
            cond = " OR ".join("(pid=? AND msg_id=?)" for _ in chunk)
            args = [v for pair in chunk for v in pair]
            for f in rdb.execute(f"SELECT pid, msg_id, idx, kind, name, path, size FROM files WHERE {cond} ORDER BY idx", args):
                out.setdefault((int(f["pid"]), str(f["msg_id"])), []).append({
                    "idx": f["idx"], "kind": f["kind"], "name": f["name"], "path": f["path"], "size": f["size"],
                })
        return out

    def dialog(
        self,
        user_id: int,
        before: int | None = None,
        limit: int = 200,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> list[dict]:
        """Every personal message with this person, from allowed accounts, oldest first."""
        if allowed_pids is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None}
            if not allowed_set:
                return []
        else:
            allowed_set = None
        rdb = self._r()
        uid = int(user_id)
        pairs: set[tuple[int, int]] = set()
        for item in self.chats_with([uid], allowed_pids=allowed_set).get(uid, []):
            if item.get("pid") is not None and item.get("chat_id"):
                p_i = int(item["pid"])
                if allowed_set is None or p_i in allowed_set:
                    pairs.add((p_i, int(item["chat_id"])))
        if uid > 0:
            acc_sql = "SELECT pid, me_id FROM accounts WHERE me_id IS NOT NULL"
            if allowed_set is not None:
                acc_sql += f" AND pid IN ({','.join(str(x) for x in sorted(allowed_set))})"
            cand_xors: list[tuple[int, int]] = []
            for a_row in rdb.execute(acc_sql):
                p_id = int(a_row["pid"])
                xor_cid = uid
                if xor_cid > 0 and (p_id, xor_cid) not in pairs:
                    cand_xors.append((p_id, xor_cid))
            for i in range(0, len(cand_xors), 350):
                chunk = cand_xors[i:i + 350]
                c_sql = " OR ".join("(pid=? AND chat_id=?)" for _ in chunk)
                c_args = [v for pr in chunk for v in pr]
                for mr in rdb.execute(f"SELECT DISTINCT pid, chat_id FROM messages WHERE {c_sql}", c_args):
                    pairs.add((int(mr[0]), int(mr[1])))
        if not pairs:
            return []
        sorted_pairs = sorted(pairs)
        pair_cond = " OR ".join("(m.pid=? AND m.chat_id=?)" for _ in sorted_pairs)
        pair_args = [val for pair in sorted_pairs for val in pair]
        rows = rdb.execute(
            f"SELECT m.*, a.name AS account, a.me_id FROM messages m "
            f"LEFT JOIN accounts a ON a.pid=m.pid "
            f"WHERE ({pair_cond}) AND m.time < ? ORDER BY m.time DESC LIMIT ?",
            (*pair_args, before or 1 << 62, limit)).fetchall()
        rev_rows = list(reversed(rows))
        files_map = self._batch_files_for_rows(rdb, [(int(r["pid"]), str(r["msg_id"])) for r in rev_rows])
        out = []
        for r in rev_rows:
            d = dict(r)
            d["attaches"] = json.loads(d["attaches"] or "[]")
            d["link"] = json.loads(d["link"]) if d["link"] else None
            d["files"] = files_map.get((int(d["pid"]), str(d["msg_id"])), [])
            out.append(d)
        return out

    def chat_log(self, pid: int, chat_id: int, before: int | None = None, limit: int = 60,
                 include_deleted: bool = False, me_id: int | None = None) -> list[dict]:
        """Archived messages of ONE chat (pid + chat_id), oldest first — lets the live chat keep paging back
        into history MAX no longer serves. `before` is a time in ms; returns the page just older than it.
        include_deleted → also return deleted messages (both client's and employee's own), so scrolling back surfaces
        all deletions in place (marked 🗑)."""
        rdb = self._r()
        where_del = "" if include_deleted else "AND m.deleted=0 "
        rows = rdb.execute(
            "SELECT m.*, a.name AS account, a.me_id FROM messages m LEFT JOIN accounts a ON a.pid=m.pid "
            f"WHERE m.pid=? AND m.chat_id=? {where_del}AND m.time < ? ORDER BY m.time DESC LIMIT ?",
            (pid, chat_id, before or 1 << 62, limit)).fetchall()
        rev_rows = list(reversed(rows))
        files_map = self._batch_files_for_rows(rdb, [(int(r["pid"]), str(r["msg_id"])) for r in rev_rows])
        out = []
        for r in rev_rows:
            d = dict(r)
            d["attaches"] = json.loads(d["attaches"] or "[]")
            d["link"] = json.loads(d["link"]) if d["link"] else None
            d["files"] = files_map.get((int(d["pid"]), str(d["msg_id"])), [])
            out.append(d)
        return out

    def deleted_log(self, pid: int, chat_id: int, after_time: int = 0, limit: int = 200,
                    me_id: int | None = None) -> list[dict]:
        """DELETED messages of one chat (both counterpart's and employee's own — we keep the text when MAX removes
        them), so they remain visible inline in the open chat (marked 🗑) instead of vanishing. From `after_time` on,
        oldest first."""
        rdb = self._r()
        rows = rdb.execute(
            "SELECT m.*, a.name AS account, a.me_id FROM messages m LEFT JOIN accounts a ON a.pid=m.pid "
            "WHERE m.pid=? AND m.chat_id=? AND m.deleted=1 AND m.time >= ? ORDER BY m.time DESC LIMIT ?",
            (pid, chat_id, after_time, limit)).fetchall()
        rev_rows = list(reversed(rows))
        files_map = self._batch_files_for_rows(rdb, [(int(r["pid"]), str(r["msg_id"])) for r in rev_rows])
        out = []
        for r in rev_rows:
            d = dict(r)
            d["attaches"] = json.loads(d["attaches"] or "[]")
            d["link"] = json.loads(d["link"]) if d["link"] else None
            d["files"] = files_map.get((int(d["pid"]), str(d["msg_id"])), [])
            out.append(d)
        return out

    def client_activity(self, user_id: int | None = None, pid: int | None = None,
                        chat_id: int | None = None,
                        allowed_pids: set[int] | list[int] | None = None) -> dict:
        """Compute 24-hour MSK activity histogram, peak activity window, and client reply latency (seconds)
        for a client across all archived accounts (when `user_id` is given) or for a single `(pid, chat_id)`."""
        rdb = self._r()
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        if user_id is not None:
            if allowed_set is not None and not allowed_set:
                rows = []
            else:
                uid = int(user_id)
                pairs: set[tuple[int, int]] = set()
                ap_ch = f" AND pid IN ({','.join(str(x) for x in sorted(allowed_set))})" if allowed_set is not None else ""
                for ch_row in rdb.execute(f"SELECT pid, chat_id FROM chats WHERE peer_id=?{ap_ch}", (uid,)):
                    pairs.add((int(ch_row["pid"]), int(ch_row["chat_id"])))
                if uid > 0:
                    acc_sql = "SELECT pid, me_id FROM accounts WHERE me_id IS NOT NULL"
                    if allowed_set is not None:
                        acc_sql += f" AND pid IN ({','.join(str(x) for x in sorted(allowed_set))})"
                    cand_xors: list[tuple[int, int]] = []
                    for a_row in rdb.execute(acc_sql):
                        p_id = int(a_row["pid"])
                        xor_cid = uid
                        if xor_cid > 0 and (p_id, xor_cid) not in pairs:
                            cand_xors.append((p_id, xor_cid))
                    for i in range(0, len(cand_xors), 350):
                        chunk = cand_xors[i:i + 350]
                        c_sql = " OR ".join("(pid=? AND chat_id=?)" for _ in chunk)
                        c_args = [v for pr in chunk for v in pr]
                        for cr in rdb.execute(f"SELECT pid, chat_id FROM chats WHERE type='DIALOG' AND ({c_sql})", c_args):
                            pairs.add((int(cr[0]), int(cr[1])))
                if not pairs:
                    rows = []
                else:
                    sorted_pairs = sorted(pairs)
                    pair_cond = " OR ".join("(m.pid=? AND m.chat_id=?)" for _ in sorted_pairs)
                    pair_args = [val for pair in sorted_pairs for val in pair]
                    rows = rdb.execute(
                        "SELECT m.pid, m.chat_id, m.time, m.sender, a.me_id "
                        "FROM messages m LEFT JOIN accounts a ON a.pid=m.pid "
                        f"WHERE ({pair_cond}) AND m.time > 0 ORDER BY m.pid, m.chat_id, m.time ASC",
                        pair_args,
                    ).fetchall()
        elif pid is not None and chat_id is not None:
            if allowed_set is not None and int(pid) not in allowed_set:
                rows = []
            else:
                rows = rdb.execute(
                    "SELECT m.pid, m.chat_id, m.time, m.sender, a.me_id "
                    "FROM messages m LEFT JOIN accounts a ON a.pid=m.pid "
                    "WHERE m.pid=? AND m.chat_id=? AND m.time > 0 ORDER BY m.time ASC",
                    (int(pid), int(chat_id)),
                ).fetchall()
        else:
            rows = []

        hours = [0] * 24
        incoming_total = 0
        outgoing_total = 0
        last_active_ms = 0
        reply_lats_s: list[int] = []
        cur_key = None
        last_out_t: int | None = None
        max_reply_ms = 6 * 3_600_000

        for r in rows:
            key = (r["pid"], r["chat_id"])
            if key != cur_key:
                cur_key = key
                last_out_t = None
            s = r["sender"]
            me = r["me_id"]
            t = int(r["time"] or 0)
            if s is None or t <= 0:
                continue
            mine = (me is not None and int(s) == int(me)) or (user_id is not None and int(s) != int(user_id) and me is None)
            if mine:
                outgoing_total += 1
                if last_out_t is None:
                    last_out_t = t
            else:
                incoming_total += 1
                if t > last_active_ms:
                    last_active_ms = t
                h = ((t // 1000 + self.MSK_OFFSET_S) // 3600) % 24
                hours[h] += 1
                if last_out_t is not None:
                    lat = t - last_out_t
                    if 0 <= lat <= max_reply_ms:
                        reply_lats_s.append(max(1, lat // 1000))
                    last_out_t = None

        peak_hour = None
        peak_window = None
        if incoming_total > 0:
            peak_hour = max(range(24), key=lambda h: hours[h])
            best_start = 0
            best_sum = -1
            best_max = -1
            for st in range(24):
                w_sum = sum(hours[(st + k) % 24] for k in range(4))
                w_max = max(hours[(st + k) % 24] for k in range(4))
                if w_sum > best_sum or (w_sum == best_sum and w_max > best_max):
                    best_sum = w_sum
                    best_max = w_max
                    best_start = st
            idxs = [k for k in range(4) if hours[(best_start + k) % 24] > 0]
            h_from = (best_start + (idxs[0] if idxs else 0)) % 24
            h_to = (best_start + (idxs[-1] if idxs else 0) + 1) % 24
            peak_window = f"{h_from:02d}:00–{h_to:02d}:00"

        reply_median_s = None
        if reply_lats_s:
            s_lats = sorted(reply_lats_s)
            mid = len(s_lats) // 2
            reply_median_s = s_lats[mid] if len(s_lats) % 2 == 1 else (s_lats[mid - 1] + s_lats[mid]) // 2

        return {
            "hours": hours,
            "incoming_total": incoming_total,
            "outgoing_total": outgoing_total,
            "peak_hour": peak_hour,
            "peak_window": peak_window,
            "reply_median_s": reply_median_s,
            "reply_count": len(reply_lats_s),
            "last_active_ms": last_active_ms,
        }

    def write_csv(self, target_path: Path | None = None, db_conn: sqlite3.Connection | None = None,
                  allowed_pids: set[int] | list[int] | None = None) -> Path:
        """contacts.csv: everyone you talked to, with what is needed to write to them again (opens in Excel)."""
        path = target_path or (self.root / "contacts.csv")
        tmp = path.with_suffix(".tmp")
        conn = db_conn or self._r()
        ap_where = ""
        ap_and = ""
        if allowed_pids is not None:
            clean_ap = sorted({int(x) for x in allowed_pids if x is not None})
            if not clean_ap:
                ap_where = " WHERE 1=0"
                ap_and = " AND 1=0"
            else:
                ap_csv = ",".join(str(x) for x in clean_ap)
                ap_where = f" WHERE ca.pid IN ({ap_csv})"
                ap_and = f" AND m.pid IN ({ap_csv})"
        rows = conn.execute(
            "SELECT c.user_id, c.name, c.phone, c.link, c.about, GROUP_CONCAT(a.name, '; ') AS accounts, "
            "MAX(ca.last_time) AS last_time, (SELECT m.text FROM messages m JOIN chats ch ON ch.pid=m.pid AND "
            f"ch.chat_id=m.chat_id WHERE ch.peer_id=c.user_id AND m.text != ''{ap_and} ORDER BY m.time DESC LIMIT 1) AS last_text "
            f"FROM contacts c JOIN contact_accounts ca ON ca.user_id=c.user_id LEFT JOIN accounts a ON a.pid=ca.pid{ap_where} "
            "GROUP BY c.user_id ORDER BY last_time DESC").fetchall()
        with open(tmp, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(["Имя", "Телефон", "ID в MAX", "В контактах", "Ссылка", "О себе", "Переписка с аккаунтов",
                        "Последнее сообщение", "Когда"])
            for r in rows:
                when = time.strftime("%d.%m.%Y %H:%M", time.localtime((r["last_time"] or 0) / 1000)) if r["last_time"] else ""
                in_ct = "Да (телефон)" if r["phone"] else "Нет"
                w.writerow([r["name"], r["phone"] or "", r["user_id"], in_ct, r["link"] or "", r["about"] or "",
                            r["accounts"] or "", (r["last_text"] or "")[:200], when])
        tmp.replace(path)
        return path

    # ------------------------------------------------------------------ Dolphin folder archive export & import
    def _app_data_dir(self) -> Path:
        """Return the application data directory associated with this Archive instance.
        In production `self.root` is `<data_dir>/archive`, so `self.root.parent` is `<data_dir>`.
        In isolated/test instances where `self.root.name != 'archive'`, use `self.root` so tests
        never read or pollute the host user's `%LOCALAPPDATA%/max_tg_bridge` directory."""
        if self.root.name.lower() == "archive":
            return self.root.parent
        return self.root

    def _sync_known_accounts_to_db(self, relay: Any = None) -> dict[int, dict]:
        """Ensure live relay accounts and locally-owned Dolphin profiles are recorded in `accounts` with their folder."""
        raw_known: dict[int, dict] = {}
        try:
            from maxtg import profiles as _prof
            for p in _prof.load_known_profiles(base_dir=self._app_data_dir(), include_archive=False) or []:
                pid = p.get("id") if isinstance(p, dict) else getattr(p, "id", None)
                name = (p.get("name") if isinstance(p, dict) else getattr(p, "name", None)) or f"Профиль {pid}"
                fld = (
                    (p.get("folder_name") or p.get("folder"))
                    if isinstance(p, dict)
                    else (getattr(p, "folder_name", None) or (getattr(p, "folder", None) if isinstance(getattr(p, "folder", None), str) else None))
                )
                if pid is not None:
                    raw_known[int(pid)] = {
                        "pid": int(pid),
                        "name": str(name),
                        "folder": (str(fld).strip() if fld else None) or None,
                    }
        except Exception:
            pass
        try:
            st_file = self._app_data_dir() / "profile_status.json"
            if st_file.is_file():
                st_raw = json.loads(st_file.read_text(encoding="utf-8"))
                if isinstance(st_raw, dict):
                    for sk, sv in st_raw.items():
                        if not str(sk).lstrip("-").isdigit() or not isinstance(sv, dict):
                            continue
                        spid = int(sk)
                        sname = str(sv.get("name") or "").strip()
                        sfld = str(sv.get("folder") or "").strip()
                        if sfld.lower() == "без папки":
                            sfld = ""
                        cur = raw_known.get(spid)
                        if cur is None:
                            raw_known[spid] = {
                                "pid": spid,
                                "name": sname or f"Профиль {spid}",
                                "folder": sfld or None,
                            }
                        else:
                            if (not cur.get("name") or str(cur["name"]).startswith("Профиль ")) and sname:
                                cur["name"] = sname
                            if not cur.get("folder") and sfld:
                                cur["folder"] = sfld
        except Exception:
            pass

        selected_set: set[int] | None = None
        if self.root.name.lower() == "archive":
            try:
                from maxtg import vault as _v
                sel = _v.get_selected_profiles()
                if sel is not None:
                    selected_set = {int(x) for x in sel if x is not None}
            except Exception:
                selected_set = None

        r_names = (getattr(relay, "names", {}) or {}) if relay is not None else {}
        r_folders = (getattr(relay, "folders", {}) or {}) if relay is not None else {}
        r_tabs = (getattr(relay, "tabs", {}) or {}) if relay is not None else {}

        if selected_set is not None:
            active_set = set(selected_set) | {int(k) for k in r_tabs.keys()} | {int(k) for k in r_names.keys()}
            owned_folders_low: set[str] = set()
            for apid in active_set:
                af = r_folders.get(apid) or (raw_known.get(apid) or {}).get("folder")
                af_s = str(af or "").strip()
                if af_s and af_s.lower() != "без папки":
                    owned_folders_low.add(af_s.lower())
            known_map = {
                p_i: info
                for p_i, info in raw_known.items()
                if p_i in active_set
                or (
                    owned_folders_low
                    and info.get("folder")
                    and str(info["folder"]).strip().lower() in owned_folders_low
                )
            }
        else:
            known_map = dict(raw_known)

        if relay is not None:
            for pid, name in list(r_names.items()):
                p_int = int(pid)
                fld = r_folders.get(p_int) or (raw_known.get(p_int) or {}).get("folder")
                tab = r_tabs.get(p_int)
                me_id = getattr(tab, "me_id", None) if tab is not None else None
                known_map[p_int] = {
                    "pid": p_int,
                    "name": str(name or f"Профиль {p_int}"),
                    "folder": (str(fld).strip() if fld else None) or None,
                    "me_id": me_id,
                }
                try:
                    self.account(p_int, str(name or f"Профиль {p_int}"), me_id, folder=fld)
                except Exception:
                    pass

        # Backfill missing human name/folder on existing archived accounts from known_map (`known_profiles.json` + `profile_status.json`)
        try:
            existing_rows = self._r().execute("SELECT pid, name, me_id, folder FROM accounts").fetchall()
            for er in existing_rows:
                epid = int(er["pid"])
                km = known_map.get(epid)
                if not km:
                    continue
                cur_n = str(er["name"] or "").strip()
                cur_f = str(er["folder"] or "").strip()
                want_n = str(km.get("name") or "").strip()
                want_f = str(km.get("folder") or "").strip()
                need_n = (not cur_n or cur_n.startswith("Профиль ")) and want_n and not want_n.startswith("Профиль ")
                want_f_rework = "переделк" in want_f.lower() or "слет" in want_f.lower()
                need_f = (not cur_f) and bool(want_f) and not want_f_rework
                if need_n or need_f:
                    self.account(
                        epid,
                        want_n if need_n else (cur_n or f"Профиль {epid}"),
                        er["me_id"],
                        folder=(want_f if need_f else (cur_f or None)),
                    )
        except Exception:
            pass
        return known_map

    def dolphin_folders_summary(
        self,
        relay: Any = None,
        folder_colors: dict[str, str] | None = None,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> list[dict]:
        """Return a summary of all Dolphin folders present in the archive / server, with profile, client, chat, and message counts."""
        allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
        if allowed_set is not None and not allowed_set:
            return []
        known_map = self._sync_known_accounts_to_db(relay)
        if allowed_set is not None:
            known_map = {k: v for k, v in known_map.items() if int(k) in allowed_set}
        if folder_colors is None:
            try:
                from maxtg import vault
                folder_colors = vault.get_folder_colors()
            except Exception:
                folder_colors = {}
        color_by_low = {str(k).strip().lower(): v for k, v in (folder_colors or {}).items() if k and v}

        rdb = self._r()
        del_set = self.deleted_folders_set()
        acc_rows = {
            int(r["pid"]): dict(r)
            for r in rdb.execute("SELECT pid, name, me_id, folder FROM accounts")
            if allowed_set is None or int(r["pid"]) in allowed_set
        }
        for r in rdb.execute("SELECT DISTINCT pid FROM chats WHERE pid NOT IN (SELECT pid FROM accounts)"):
            p_int = int(r["pid"])
            if allowed_set is None or p_int in allowed_set:
                acc_rows[p_int] = {"pid": p_int, "name": f"Профиль {p_int}", "me_id": None, "folder": None}
        for p_int, kinfo in known_map.items():
            if p_int not in acc_rows:
                acc_rows[p_int] = {
                    "pid": p_int,
                    "name": kinfo.get("name") or f"Профиль {p_int}",
                    "me_id": kinfo.get("me_id"),
                    "folder": kinfo.get("folder"),
                }
            else:
                if not acc_rows[p_int].get("folder") and kinfo.get("folder"):
                    acc_rows[p_int]["folder"] = kinfo["folder"]
                if (not acc_rows[p_int].get("name") or acc_rows[p_int]["name"].startswith("Профиль ")) and kinfo.get("name"):
                    acc_rows[p_int]["name"] = kinfo["name"]

        people_by_pid: dict[int, int] = {}
        last_by_pid: dict[int, int] = {}
        for r in rdb.execute("SELECT pid, COUNT(DISTINCT user_id) AS cnt, MAX(last_time) AS lt FROM contact_accounts GROUP BY pid"):
            people_by_pid[int(r["pid"])] = int(r["cnt"] or 0)
            last_by_pid[int(r["pid"])] = int(r["lt"] or 0)

        chats_by_pid: dict[int, int] = {}
        for r in rdb.execute("SELECT pid, COUNT(*) AS cnt, MAX(newest) AS lt FROM chats WHERE type != 'CHANNEL' GROUP BY pid"):
            p_int = int(r["pid"])
            chats_by_pid[p_int] = int(r["cnt"] or 0)
            if int(r["lt"] or 0) > last_by_pid.get(p_int, 0):
                last_by_pid[p_int] = int(r["lt"] or 0)

        msgs_by_pid: dict[int, int] = {}
        for r in rdb.execute("SELECT pid, COUNT(*) AS cnt FROM messages WHERE deleted=0 GROUP BY pid"):
            msgs_by_pid[int(r["pid"])] = int(r["cnt"] or 0)

        groups: dict[str, dict] = {}
        r_folders = getattr(relay, "folders", {}) if relay is not None else {}
        for p_int, ainfo in acc_rows.items():
            raw_f = (r_folders.get(p_int) if isinstance(r_folders, dict) else None) or ainfo.get("folder") or (known_map.get(p_int) or {}).get("folder")
            f_clean = str(raw_f or "").strip()
            if f_clean and f_clean.lower() in del_set:
                f_clean = ""
            folder_title = f_clean or "Без папки"
            f_key = folder_title.lower()
            g = groups.get(f_key)
            if g is None:
                g = {
                    "folder": folder_title,
                    "is_unassigned": folder_title == "Без папки",
                    "color": color_by_low.get(f_key),
                    "pids": [],
                    "accounts": [],
                    "chats_count": 0,
                    "messages_count": 0,
                    "last_time": 0,
                }
                groups[f_key] = g
            g["pids"].append(p_int)
            p_people = people_by_pid.get(p_int, 0)
            p_chats = chats_by_pid.get(p_int, 0)
            p_msgs = msgs_by_pid.get(p_int, 0)
            p_lt = last_by_pid.get(p_int, 0)
            g["accounts"].append({
                "pid": p_int,
                "name": ainfo.get("name") or f"Профиль {p_int}",
                "people": p_people,
                "chats": p_chats,
                "messages": p_msgs,
                "last_time": p_lt,
            })
            g["chats_count"] += p_chats
            g["messages_count"] += p_msgs
            if p_lt > g["last_time"]:
                g["last_time"] = p_lt

        out: list[dict] = []
        for g in groups.values():
            pids = sorted(set(g["pids"]))
            g["pids"] = pids
            g["accounts_count"] = len(pids)
            g["accounts"].sort(key=lambda x: (-x["people"], -x["messages"], x["name"]))
            if pids:
                ph = ",".join("?" * len(pids))
                row = rdb.execute(
                    f"SELECT COUNT(DISTINCT user_id) FROM contact_accounts WHERE pid IN ({ph})",
                    pids,
                ).fetchone()
                g["people_count"] = int((row or [0])[0] or 0)
            else:
                g["people_count"] = 0
            out.append(g)

        out.sort(key=lambda x: (
            1 if x["is_unassigned"] else 0,
            -x["people_count"],
            -x["messages_count"],
            x["folder"].lower(),
        ))
        return out

    def export_dolphin_folders(
        self,
        folders: list[str] | str | None = None,
        relay: Any = None,
        pids_override: list[int] | None = None,
        allowed_pids: set[int] | list[int] | None = None,
        max_media_bytes: int = 120 * 1024 * 1024,
        include_avatars: bool = True,
    ) -> tuple[bytes, dict]:
        """Export an archive ZIP scoped to one or more Dolphin folders (or specific profile IDs).
        Contains a valid standalone `archive/archive.db`, `archive/contacts.csv`, `archive/avatars/*`,
        `archive/files/*`, scoped CRM/notes/checklists/pins JSONs, and `backup_meta.json`."""
        import io
        import tempfile
        import zipfile
        from maxtg import vault
        from maxtg.paths import data_dir
        from maxtg.version import VERSION

        try:
            with self._write_lock:
                self.db.commit()
            self.checkpoint("PASSIVE")
        except Exception:
            pass

        summary = self.dolphin_folders_summary(relay=relay, allowed_pids=allowed_pids)
        if pids_override is not None:
            allowed_set = {int(x) for x in allowed_pids if x is not None} if allowed_pids is not None else None
            want_pids = {int(x) for x in pids_override if allowed_set is None or int(x) in allowed_set}
            matched_Groups = [g for g in summary if any(p in want_pids for p in g["pids"])]
            target_pids = sorted(want_pids)
            matched_folder_names = [g["folder"] for g in matched_Groups] or ["Выбранные профили"]
        else:
            if folders is None:
                req_list = ["__all__"]
            elif isinstance(folders, str):
                req_list = [f.strip() for f in folders.split(",") if f.strip()] or ["__all__"]
            else:
                req_list = [str(f).strip() for f in folders if str(f).strip()] or ["__all__"]

            req_low = {f.lower() for f in req_list}
            if "__all__" in req_low or "все" in req_low or "all" in req_low or "*" in req_low:
                matched_Groups = list(summary)
            else:
                matched_Groups = [g for g in summary if g["folder"].lower() in req_low]

            if not matched_Groups:
                avail = ", ".join(f"«{g['folder']}»" for g in summary) or "нет папок"
                raise ValueError(f"Папка Dolphin не найдена ({', '.join(req_list)}). Доступные папки: {avail}")

            target_pids = sorted({p for g in matched_Groups for p in g["pids"]})
            matched_folder_names = [g["folder"] for g in matched_Groups]

        if not target_pids:
            raise ValueError("В выбранной папке Dolphin нет профилей для выгрузки")

        folder_by_pid: dict[int, str] = {}
        name_by_pid: dict[int, str] = {}
        for g in summary:
            for a in g["accounts"]:
                folder_by_pid[int(a["pid"])] = g["folder"]
                name_by_pid[int(a["pid"])] = a["name"]

        rdb = self._r()
        ph = ",".join("?" * len(target_pids))

        with tempfile.TemporaryDirectory(prefix="max2tg_fexp_") as tmpdir:
            tmp_path = Path(tmpdir)
            sub_db_path = tmp_path / "archive.db"
            sub_db = sqlite3.connect(sub_db_path)
            try:
                sub_db.executescript(SCHEMA)
                have_ch = {r[1] for r in sub_db.execute("PRAGMA table_info(chats)")}
                for col, decl in (
                    ("status", "TEXT"), ("seen", "INTEGER DEFAULT 0"), ("gone", "INTEGER DEFAULT 0"),
                    ("gone_notified", "INTEGER DEFAULT 0"), ("cleared", "INTEGER DEFAULT 0"),
                    ("cleared_notified", "INTEGER DEFAULT 0"), ("avatar_url", "TEXT"), ("avatar_path", "TEXT"),
                ):
                    if col not in have_ch:
                        sub_db.execute(f"ALTER TABLE chats ADD COLUMN {col} {decl}")
                have_co = {r[1] for r in sub_db.execute("PRAGMA table_info(contacts)")}
                for col, decl in (
                    ("seen", "INTEGER DEFAULT NULL"), ("in_contacts", "INTEGER DEFAULT 0"),
                    ("avatar_url", "TEXT"), ("avatar_path", "TEXT"),
                ):
                    if col not in have_co:
                        sub_db.execute(f"ALTER TABLE contacts ADD COLUMN {col} {decl}")
                have_ac = {r[1] for r in sub_db.execute("PRAGMA table_info(accounts)")}
                if "folder" not in have_ac:
                    sub_db.execute("ALTER TABLE accounts ADD COLUMN folder TEXT")

                with sub_db:
                    # 1. accounts
                    existing_accs = {
                        int(r["pid"]): dict(r)
                        for r in rdb.execute(f"SELECT pid, name, me_id, folder FROM accounts WHERE pid IN ({ph})", target_pids)
                    }
                    for p_int in target_pids:
                        arow = existing_accs.get(p_int) or {}
                        a_name = arow.get("name") or name_by_pid.get(p_int) or f"Профиль {p_int}"
                        a_me = arow.get("me_id")
                        if a_me is None and relay is not None:
                            tab = getattr(relay, "tabs", {}).get(p_int)
                            if tab is not None:
                                a_me = getattr(tab, "me_id", None)
                        a_folder = folder_by_pid.get(p_int) or arow.get("folder")
                        if a_folder == "Без папки":
                            a_folder = arow.get("folder") or None
                        sub_db.execute(
                            "INSERT OR REPLACE INTO accounts (pid, name, me_id, folder) VALUES (?, ?, ?, ?)",
                            (p_int, a_name, a_me, a_folder),
                        )

                    # 2. chats
                    chat_rows = rdb.execute(
                        f"SELECT pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                        f"avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified "
                        f"FROM chats WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO chats (pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                        "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [tuple(r) for r in chat_rows],
                    )

                    # 3. contact_accounts
                    ca_rows = rdb.execute(
                        f"SELECT user_id, pid, chat_id, last_time FROM contact_accounts WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO contact_accounts (user_id, pid, chat_id, last_time) VALUES (?, ?, ?, ?)",
                        [tuple(r) for r in ca_rows],
                    )

                    # 4. messages
                    msg_rows = rdb.execute(
                        f"SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved "
                        f"FROM messages WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO messages (pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [tuple(r) for r in msg_rows],
                    )

                    # 5. files
                    file_rows = rdb.execute(
                        f"SELECT pid, msg_id, idx, kind, name, path, size FROM files WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO files (pid, msg_id, idx, kind, name, path, size) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [tuple(r) for r in file_rows],
                    )

                    # 6. max_folders & max_folder_chats
                    mf_rows = rdb.execute(
                        f"SELECT pid, folder_id, title, position, updated FROM max_folders WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO max_folders (pid, folder_id, title, position, updated) VALUES (?, ?, ?, ?, ?)",
                        [tuple(r) for r in mf_rows],
                    )
                    mfc_rows = rdb.execute(
                        f"SELECT pid, folder_id, chat_id FROM max_folder_chats WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO max_folder_chats (pid, folder_id, chat_id) VALUES (?, ?, ?)",
                        [tuple(r) for r in mfc_rows],
                    )

                    # 7. photo_ocr
                    ocr_rows = rdb.execute(
                        f"SELECT pid, chat_id, msg_id, url, text, summary, created_at FROM photo_ocr WHERE pid IN ({ph})",
                        target_pids,
                    ).fetchall()
                    sub_db.executemany(
                        "INSERT OR REPLACE INTO photo_ocr (pid, chat_id, msg_id, url, text, summary, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        [tuple(r) for r in ocr_rows],
                    )

                    # 8. contacts referenced by contact_accounts, chats, or messages
                    user_ids: set[int] = set()
                    for r in ca_rows:
                        if r["user_id"]:
                            user_ids.add(int(r["user_id"]))
                    for r in chat_rows:
                        if r["peer_id"]:
                            user_ids.add(int(r["peer_id"]))
                    for r in msg_rows:
                        if r["sender"]:
                            user_ids.add(int(r["sender"]))

                    uid_list = sorted(user_ids)
                    contact_rows_total = 0
                    for i in range(0, len(uid_list), 400):
                        chunk = uid_list[i:i + 400]
                        c_ph = ",".join("?" * len(chunk))
                        c_rows = rdb.execute(
                            f"SELECT user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path "
                            f"FROM contacts WHERE user_id IN ({c_ph})",
                            chunk,
                        ).fetchall()
                        sub_db.executemany(
                            "INSERT OR REPLACE INTO contacts (user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            [tuple(r) for r in c_rows],
                        )
                        contact_rows_total += len(c_rows)

                sub_db.row_factory = sqlite3.Row
                csv_path = tmp_path / "contacts.csv"
                try:
                    self.write_csv(target_path=csv_path, db_conn=sub_db)
                except Exception:
                    pass

                with contextlib.suppress(Exception):
                    sub_db.execute("INSERT INTO messages_fts(messages_fts) VALUES('optimize')")
                try:
                    sub_db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    sub_db.execute("PRAGMA journal_mode=DELETE")
                    sub_db.execute("VACUUM")
                except Exception:
                    pass
            finally:
                sub_db.close()

            all_colors = vault.get_folder_colors()
            matched_low = {f.lower() for f in matched_folder_names}
            scoped_colors = {
                k: v for k, v in all_colors.items()
                if k.strip().lower() in matched_low
            }

            primary_label = matched_folder_names[0] if len(matched_folder_names) == 1 else f"Папки ({len(matched_folder_names)})"
            meta = {
                "version": VERSION,
                "created_at": int(time.time()),
                "created_iso": time.strftime("%Y-%m-%d %H:%M:%S"),
                "kind": "folder_archive",
                "folder": primary_label,
                "folders": matched_folder_names,
                "pids": target_pids,
                "accounts_list": [
                    {"pid": p, "name": name_by_pid.get(p, f"Профиль {p}"), "folder": folder_by_pid.get(p, "Без папки")}
                    for p in target_pids
                ],
                "accounts": len(target_pids),
                "accounts_count": len(target_pids),
                "contacts": contact_rows_total,
                "people_count": contact_rows_total,
                "chats": len(chat_rows),
                "chats_count": len(chat_rows),
                "messages": len(msg_rows),
                "messages_count": len(msg_rows),
                "files": len(file_rows),
                "files_count": len(file_rows),
                "folder_colors": scoped_colors,
            }

            buf = io.BytesIO()
            root_dir = self._app_data_dir()
            pid_prefixes = tuple(f"{p}:" for p in target_pids)
            uid_strs = {str(u) for u in uid_list}
            z_level = 9 if int(max_media_bytes) == 0 else 6

            with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=z_level) as zf:
                zf.write(sub_db_path, "archive/archive.db")
                if csv_path.exists():
                    zf.write(csv_path, "archive/contacts.csv")

                # Copy avatars for exported contacts and chats
                if include_avatars:
                    added_avatars: set[str] = set()
                    for uid in uid_list:
                        rel = self.get_avatar_path(user_id=uid)
                        if rel and rel not in added_avatars:
                            full_p = self.root / rel
                            if full_p.is_file():
                                zf.write(full_p, f"archive/{rel}")
                                added_avatars.add(rel)
                    for r in chat_rows:
                        rel = r["avatar_path"]
                        if rel and rel not in added_avatars:
                            full_p = self.root / rel
                            if full_p.is_file():
                                zf.write(full_p, f"archive/{rel}")
                                added_avatars.add(rel)

                # Copy downloaded files for exported pids (up to max_media_bytes budget)
                media_budget = max(0, int(max_media_bytes))
                files_bytes_added = 0
                if media_budget > 0:
                    for r in file_rows:
                        rel = r["path"]
                        if not rel:
                            continue
                        full_p = self.root / rel
                        if full_p.is_file():
                            f_sz = full_p.stat().st_size
                            if files_bytes_added + f_sz <= media_budget:
                                zf.write(full_p, f"archive/{Path(rel).as_posix()}")
                                files_bytes_added += f_sz

                # Scoped JSON stores
                crm_file = root_dir / "crm.json"
                if crm_file.is_file():
                    try:
                        crm_data = json.loads(crm_file.read_text(encoding="utf-8"))
                        if isinstance(crm_data, dict):
                            scoped_crm = {k: v for k, v in crm_data.items() if str(k) in uid_strs}
                            if scoped_crm:
                                zf.writestr("crm.json", json.dumps(scoped_crm, ensure_ascii=False, indent=2))
                    except Exception:
                        pass

                for store_name in ("notes.json", "checklists.json", "pins.json", "chatpins.json", "mutes.json"):
                    st_file = root_dir / store_name
                    if st_file.is_file():
                        try:
                            st_data = json.loads(st_file.read_text(encoding="utf-8"))
                            if isinstance(st_data, dict):
                                scoped_st = {k: v for k, v in st_data.items() if str(k).startswith(pid_prefixes)}
                                if scoped_st:
                                    zf.writestr(store_name, json.dumps(scoped_st, ensure_ascii=False, indent=2))
                        except Exception:
                            pass

                zf.writestr("backup_meta.json", json.dumps(meta, ensure_ascii=False, indent=2))

            return buf.getvalue(), meta

    @staticmethod
    def split_archive_zip_bytes(
        raw_zip: bytes,
        max_bytes: int = 40 * 1024 * 1024,
    ) -> list[tuple[bytes, dict]]:
        """Guarantee that an exported folder `.zip` (even from a single monster account or an older remote worker)
        fits strictly within `max_bytes` (default 40 MiB) by:
          1. Stripping `archive/files/*` + FTS optimize + VACUUM + deflate level 9
          2. Stripping `archive/avatars/*` if still > `max_bytes`
          3. Recursively splitting `archive/archive.db` by `(pid, chat_id)` / message batches into N standalone
             importable `.zip` archives, each `<= max_bytes`."""
        import io
        import tempfile
        import zipfile

        base_meta: dict = {}
        try:
            with zipfile.ZipFile(io.BytesIO(raw_zip), "r") as zf_in:
                if "backup_meta.json" in zf_in.namelist():
                    base_meta = json.loads(zf_in.read("backup_meta.json").decode("utf-8"))
        except Exception:
            base_meta = {}

        if len(raw_zip) <= max_bytes:
            return [(raw_zip, base_meta)]

        with tempfile.TemporaryDirectory(prefix="max2tg_zsplit_") as tmpdir:
            tdir = Path(tmpdir)
            src_db_path = tdir / "src_archive.db"
            extra_entries: dict[str, bytes] = {}
            avatar_entries: dict[str, bytes] = {}

            with zipfile.ZipFile(io.BytesIO(raw_zip), "r") as zf_in:
                names = zf_in.namelist()
                db_name = "archive/archive.db" if "archive/archive.db" in names else ("archive.db" if "archive.db" in names else "")
                if not db_name:
                    return [(raw_zip, base_meta)]
                src_db_path.write_bytes(zf_in.read(db_name))
                for suf in ("-wal", "-shm"):
                    if f"{db_name}{suf}" in names:
                        Path(f"{src_db_path}{suf}").write_bytes(zf_in.read(f"{db_name}{suf}"))
                for nm in names:
                    if nm == db_name or nm.endswith(("-wal", "-shm", "/")) or nm.startswith("archive/files/"):
                        continue
                    if nm.startswith("archive/avatars/"):
                        avatar_entries[nm] = zf_in.read(nm)
                    else:
                        extra_entries[nm] = zf_in.read(nm)

            conn_opt = sqlite3.connect(src_db_path)
            try:
                with contextlib.suppress(Exception):
                    conn_opt.execute("INSERT INTO messages_fts(messages_fts) VALUES('optimize')")
                with contextlib.suppress(Exception):
                    conn_opt.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    conn_opt.execute("PRAGMA journal_mode=DELETE")
                    conn_opt.execute("VACUUM")
            finally:
                conn_opt.close()

            def _pack_db(db_file: Path, meta_obj: dict, *, keep_avatars: bool) -> bytes:
                out_buf = io.BytesIO()
                with zipfile.ZipFile(out_buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as z_out:
                    z_out.write(db_file, "archive/archive.db")
                    for k_nm, k_bytes in extra_entries.items():
                        if k_nm == "backup_meta.json":
                            continue
                        z_out.writestr(k_nm, k_bytes)
                    if keep_avatars:
                        for a_nm, a_bytes in avatar_entries.items():
                            z_out.writestr(a_nm, a_bytes)
                    z_out.writestr("backup_meta.json", json.dumps(meta_obj, ensure_ascii=False, indent=2))
                return out_buf.getvalue()

            # Tier 1: No media files + VACUUM + level 9 (keeping avatars)
            cand_with_ava = _pack_db(src_db_path, base_meta, keep_avatars=True)
            if len(cand_with_ava) <= max_bytes:
                return [(cand_with_ava, base_meta)]

            # Tier 2: Also omit avatars
            cand_no_ava = _pack_db(src_db_path, base_meta, keep_avatars=False)
            if len(cand_no_ava) <= max_bytes:
                return [(cand_no_ava, base_meta)]

            # Tier 3: Partition messages/chats into standalone importable sub-DBs recursively until <= max_bytes
            src_conn = sqlite3.connect(src_db_path)
            src_conn.row_factory = sqlite3.Row
            try:
                msg_rowids = [int(r[0]) for r in src_conn.execute("SELECT rowid FROM messages ORDER BY pid, chat_id, time, rowid")]
                if not msg_rowids:
                    return [(cand_no_ava, base_meta)]

                part_seq = 0

                def _build_slice_db(rids: list[int]) -> tuple[bytes, dict]:
                    nonlocal part_seq
                    part_seq += 1
                    p_db_path = tdir / f"part_{part_seq}.db"
                    p_conn = sqlite3.connect(p_db_path)
                    try:
                        p_conn.executescript(SCHEMA)
                        have_ch = {r[1] for r in p_conn.execute("PRAGMA table_info(chats)")}
                        for col, decl in (
                            ("status", "TEXT"), ("seen", "INTEGER DEFAULT 0"), ("gone", "INTEGER DEFAULT 0"),
                            ("gone_notified", "INTEGER DEFAULT 0"), ("cleared", "INTEGER DEFAULT 0"),
                            ("cleared_notified", "INTEGER DEFAULT 0"), ("avatar_url", "TEXT"), ("avatar_path", "TEXT"),
                        ):
                            if col not in have_ch:
                                p_conn.execute(f"ALTER TABLE chats ADD COLUMN {col} {decl}")
                        have_co = {r[1] for r in p_conn.execute("PRAGMA table_info(contacts)")}
                        for col, decl in (
                            ("seen", "INTEGER DEFAULT NULL"), ("in_contacts", "INTEGER DEFAULT 0"),
                            ("avatar_url", "TEXT"), ("avatar_path", "TEXT"),
                        ):
                            if col not in have_co:
                                p_conn.execute(f"ALTER TABLE contacts ADD COLUMN {col} {decl}")
                        have_ac = {r[1] for r in p_conn.execute("PRAGMA table_info(accounts)")}
                        if "folder" not in have_ac:
                            p_conn.execute("ALTER TABLE accounts ADD COLUMN folder TEXT")

                        s_pids: set[int] = set()
                        s_pairs: set[tuple[int, int]] = set()
                        s_uids: set[int] = set()
                        msg_total = 0

                        with p_conn:
                            for idx_r in range(0, len(rids), 500):
                                sub_r = rids[idx_r:idx_r + 500]
                                r_ph = ",".join("?" * len(sub_r))
                                mrows = src_conn.execute(
                                    f"SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved "
                                    f"FROM messages WHERE rowid IN ({r_ph})",
                                    sub_r,
                                ).fetchall()
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO messages (pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved) "
                                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                    [tuple(x) for x in mrows],
                                )
                                msg_total += len(mrows)
                                for x in mrows:
                                    s_pids.add(int(x["pid"]))
                                    s_pairs.add((int(x["pid"]), int(x["chat_id"])))
                                    if x["sender"]:
                                        s_uids.add(int(x["sender"]))

                            if s_pids:
                                p_ph = ",".join("?" * len(s_pids))
                                pid_tuple = tuple(sorted(s_pids))
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO accounts (pid, name, me_id, folder) VALUES (?, ?, ?, ?)",
                                    [tuple(x) for x in src_conn.execute(f"SELECT pid, name, me_id, folder FROM accounts WHERE pid IN ({p_ph})", pid_tuple)],
                                )
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO max_folders (pid, folder_id, title, position, updated) VALUES (?, ?, ?, ?, ?)",
                                    [tuple(x) for x in src_conn.execute(f"SELECT pid, folder_id, title, position, updated FROM max_folders WHERE pid IN ({p_ph})", pid_tuple)],
                                )

                            pair_list = sorted(s_pairs)
                            chat_cnt = 0
                            for idx_p in range(0, len(pair_list), 200):
                                sub_pairs = pair_list[idx_p:idx_p + 200]
                                cond_p = " OR ".join("(pid=? AND chat_id=?)" for _ in sub_pairs)
                                flat_p = [v for pr in sub_pairs for v in pr]
                                crows = src_conn.execute(
                                    f"SELECT pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                                    f"avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified "
                                    f"FROM chats WHERE {cond_p}",
                                    flat_p,
                                ).fetchall()
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO chats (pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                                    "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified) "
                                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                    [tuple(x) for x in crows],
                                )
                                chat_cnt += len(crows)
                                for x in crows:
                                    if x["peer_id"]:
                                        s_uids.add(int(x["peer_id"]))

                                carows = src_conn.execute(
                                    f"SELECT user_id, pid, chat_id, last_time FROM contact_accounts WHERE {cond_p}",
                                    flat_p,
                                ).fetchall()
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO contact_accounts (user_id, pid, chat_id, last_time) VALUES (?, ?, ?, ?)",
                                    [tuple(x) for x in carows],
                                )
                                for x in carows:
                                    if x["user_id"]:
                                        s_uids.add(int(x["user_id"]))

                                mfcrows = src_conn.execute(
                                    f"SELECT pid, folder_id, chat_id FROM max_folder_chats WHERE {cond_p}",
                                    flat_p,
                                ).fetchall()
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO max_folder_chats (pid, folder_id, chat_id) VALUES (?, ?, ?)",
                                    [tuple(x) for x in mfcrows],
                                )

                            u_sorted = sorted(s_uids)
                            cnt_contacts = 0
                            for idx_u in range(0, len(u_sorted), 400):
                                sub_u = u_sorted[idx_u:idx_u + 400]
                                u_ph = ",".join("?" * len(sub_u))
                                urows = src_conn.execute(
                                    f"SELECT user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path "
                                    f"FROM contacts WHERE user_id IN ({u_ph})",
                                    sub_u,
                                ).fetchall()
                                p_conn.executemany(
                                    "INSERT OR REPLACE INTO contacts (user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path) "
                                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                    [tuple(x) for x in urows],
                                )
                                cnt_contacts += len(urows)

                        with contextlib.suppress(Exception):
                            p_conn.execute("INSERT INTO messages_fts(messages_fts) VALUES('optimize')")
                        with contextlib.suppress(Exception):
                            p_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                            p_conn.execute("PRAGMA journal_mode=DELETE")
                            p_conn.execute("VACUUM")
                    finally:
                        p_conn.close()

                    p_meta = {
                        **base_meta,
                        "pids": sorted(s_pids),
                        "accounts": len(s_pids),
                        "contacts": cnt_contacts,
                        "chats": chat_cnt,
                        "messages": msg_total,
                    }
                    z_bytes = _pack_db(p_db_path, p_meta, keep_avatars=False)
                    p_db_path.unlink(missing_ok=True)
                    return z_bytes, p_meta

                def _split_recursive(rids: list[int]) -> list[tuple[bytes, dict]]:
                    zb, zm = _build_slice_db(rids)
                    if len(zb) <= max_bytes or len(rids) <= 1:
                        return [(zb, zm)]
                    mid = len(rids) // 2
                    return _split_recursive(rids[:mid]) + _split_recursive(rids[mid:])

                import math
                est_parts = max(2, int(math.ceil(len(cand_no_ava) / max(1, int(max_bytes * 0.72)))))
                step = max(1, int(math.ceil(len(msg_rowids) / est_parts)))
                out_parts: list[tuple[bytes, dict]] = []
                for idx_s in range(0, len(msg_rowids), step):
                    out_parts.extend(_split_recursive(msg_rowids[idx_s:idx_s + step]))
                return out_parts
            finally:
                src_conn.close()

    @staticmethod
    def _open_zip_source(zip_source: "bytes | str | Path") -> "zipfile.ZipFile":
        import io
        import zipfile

        if isinstance(zip_source, (str, Path)):
            p = Path(zip_source)
            if not p.is_file() or p.stat().st_size < 64:
                raise ValueError("Файл архива пуст или повреждён")
            try:
                return zipfile.ZipFile(p, "r")
            except Exception as exc:
                raise ValueError(f"Файл не является корректным ZIP-архивом: {exc}") from exc
        if not zip_source or len(zip_source) < 64:
            raise ValueError("Файл архива пуст или повреждён")
        try:
            return zipfile.ZipFile(io.BytesIO(zip_source), "r")
        except Exception as exc:
            raise ValueError(f"Файл не является корректным ZIP-архивом: {exc}") from exc

    @staticmethod
    def _extract_zip_member_stream(zf: "zipfile.ZipFile", member: str, dst_path: Path) -> None:
        import shutil

        dst_path.parent.mkdir(parents=True, exist_ok=True)
        with zf.open(member, "r") as src_f, open(dst_path, "wb") as dst_f:
            shutil.copyfileobj(src_f, dst_f, length=1024 * 1024)

    @staticmethod
    def inspect_archive_zip(raw_bytes: "bytes | str | Path") -> dict:
        """Inspect a `.zip` archive (either a per-folder archive or a full backup, from RAM bytes or a disk Path)
        and return its Dolphin folders and counts without loading large `archive.db` blobs into RAM."""
        import tempfile

        zf = Archive._open_zip_source(raw_bytes)

        with zf:
            names = set(zf.namelist())
            db_entry = "archive/archive.db" if "archive/archive.db" in names else ("archive.db" if "archive.db" in names else None)
            has_config = "config.json" in names
            meta: dict = {}
            if "backup_meta.json" in names:
                try:
                    meta = json.loads(zf.read("backup_meta.json").decode("utf-8"))
                except Exception:
                    meta = {}

            folder_colors: dict[str, str] = dict(meta.get("folder_colors") or {})
            if has_config and not folder_colors:
                try:
                    cfg = json.loads(zf.read("config.json").decode("utf-8"))
                    if isinstance(cfg.get("folder_colors"), dict):
                        folder_colors = cfg["folder_colors"]
                except Exception:
                    pass

            if not db_entry:
                if not has_config:
                    raise ValueError("В архиве не найдена база archive.db")
                return {
                    "ok": True,
                    "kind": meta.get("kind") or "full_backup",
                    "has_config": has_config,
                    "version": meta.get("version"),
                    "created_iso": meta.get("created_iso"),
                    "folders": [],
                    "accounts_count": 0,
                    "people_count": 0,
                    "chats_count": 0,
                    "messages_count": 0,
                    "folder_colors": folder_colors,
                }

            with tempfile.TemporaryDirectory(prefix="max2tg_insp_") as tmpdir:
                tmp_db = Path(tmpdir) / "archive.db"
                Archive._extract_zip_member_stream(zf, db_entry, tmp_db)
                for suf in ("-wal", "-shm"):
                    if f"{db_entry}{suf}" in names:
                        Archive._extract_zip_member_stream(zf, f"{db_entry}{suf}", Path(f"{tmp_db}{suf}"))
                conn = sqlite3.connect(tmp_db)
                conn.row_factory = sqlite3.Row
                try:
                    chk = conn.execute("PRAGMA quick_check").fetchone()
                    if not chk or chk[0] != "ok":
                        raise ValueError(f"База archive.db в архиве повреждена: {chk[0] if chk else 'unknown'}")

                    color_by_low = {str(k).strip().lower(): v for k, v in folder_colors.items() if k and v}
                    have_acc_cols = {r[1] for r in conn.execute("PRAGMA table_info(accounts)")}
                    fld_expr = "folder" if "folder" in have_acc_cols else "NULL AS folder"
                    acc_rows = {
                        int(r["pid"]): dict(r)
                        for r in conn.execute(f"SELECT pid, name, me_id, {fld_expr} FROM accounts WHERE pid IS NOT NULL")
                    }
                    for orphan_tbl in ("chats", "contact_accounts", "messages"):
                        with contextlib.suppress(Exception):
                            for r in conn.execute(f"SELECT DISTINCT pid FROM {orphan_tbl} WHERE pid IS NOT NULL"):
                                p_int = int(r[0])
                                if p_int not in acc_rows:
                                    acc_rows[p_int] = {"pid": p_int, "name": f"Профиль {p_int}", "me_id": None, "folder": None}

                    people_by_pid = {
                        int(r["pid"]): int(r["cnt"] or 0)
                        for r in conn.execute("SELECT pid, COUNT(DISTINCT user_id) AS cnt FROM contact_accounts GROUP BY pid")
                    }
                    chats_by_pid = {
                        int(r["pid"]): int(r["cnt"] or 0)
                        for r in conn.execute("SELECT pid, COUNT(*) AS cnt FROM chats WHERE type != 'CHANNEL' GROUP BY pid")
                    }
                    msgs_by_pid = {
                        int(r["pid"]): int(r["cnt"] or 0)
                        for r in conn.execute("SELECT pid, COUNT(*) AS cnt FROM messages WHERE deleted=0 GROUP BY pid")
                    }

                    groups: dict[str, dict] = {}
                    for p_int, ainfo in acc_rows.items():
                        f_title = (str(ainfo.get("folder") or "").strip()) or "Без папки"
                        f_key = f_title.lower()
                        g = groups.get(f_key)
                        if g is None:
                            g = {
                                "folder": f_title,
                                "color": color_by_low.get(f_key),
                                "pids": [],
                                "accounts": [],
                                "chats_count": 0,
                                "messages_count": 0,
                            }
                            groups[f_key] = g
                        g["pids"].append(p_int)
                        g["accounts"].append({
                            "pid": p_int,
                            "name": ainfo.get("name") or f"Профиль {p_int}",
                            "people": people_by_pid.get(p_int, 0),
                            "messages": msgs_by_pid.get(p_int, 0),
                        })
                        g["chats_count"] += chats_by_pid.get(p_int, 0)
                        g["messages_count"] += msgs_by_pid.get(p_int, 0)

                    folder_list = []
                    for g in groups.values():
                        pids = sorted(set(g["pids"]))
                        g["pids"] = pids
                        g["accounts_count"] = len(pids)
                        if pids:
                            ph = ",".join("?" * len(pids))
                            row = conn.execute(f"SELECT COUNT(DISTINCT user_id) FROM contact_accounts WHERE pid IN ({ph})", pids).fetchone()
                            g["people_count"] = int((row or [0])[0] or 0)
                        else:
                            g["people_count"] = 0
                        folder_list.append(g)

                    folder_list.sort(key=lambda x: (1 if x["folder"] == "Без папки" else 0, -x["people_count"], -x["messages_count"], x["folder"].lower()))
                    tot_people = int((conn.execute("SELECT COUNT(*) FROM contacts").fetchone() or [0])[0] or 0)
                    tot_chats = int((conn.execute("SELECT COUNT(*) FROM chats WHERE type != 'CHANNEL'").fetchone() or [0])[0] or 0)
                    tot_msgs = int((conn.execute("SELECT COUNT(*) FROM messages").fetchone() or [0])[0] or 0)
                finally:
                    conn.close()

            kind = meta.get("kind") or ("full_backup" if has_config else "folder_archive")
            return {
                "ok": True,
                "kind": kind,
                "has_config": has_config,
                "version": meta.get("version"),
                "created_iso": meta.get("created_iso"),
                "folder": meta.get("folder") or (folder_list[0]["folder"] if len(folder_list) == 1 else None),
                "folders": folder_list,
                "accounts_count": len(acc_rows),
                "people_count": tot_people,
                "chats_count": tot_chats,
                "messages_count": tot_msgs,
                "folder_colors": folder_colors,
            }

    def import_dolphin_folders(
        self,
        raw_bytes: "bytes | str | Path",
        relay: Any = None,
        selected_folders: list[str] | None = None,
        webapp: Any = None,
        target_folder: str | None = None,
        progress_cb: Any = None,
    ) -> dict:
        """Non-destructively import (merge) Dolphin folder(s) from a ZIP archive (RAM bytes or disk Path)
        into the current live database using short lock-friendly 10,000-row micro-batches (`executemany`).
        Handles 500 MB+ / 600,000+ message archives with minimal RAM and zero `database is locked` stalls."""
        import tempfile
        from maxtg import vault

        def _report(msg_txt: str, pct_val: int) -> None:
            if callable(progress_cb):
                with contextlib.suppress(Exception):
                    progress_cb(msg_txt, max(0, min(100, int(pct_val))))

        raw_tf = str(target_folder or "").strip()
        has_target_override = bool(raw_tf and raw_tf.lower() != "__keep__")
        override_folder_val: str | None = (None if raw_tf.lower() == "без папки" else raw_tf) if has_target_override else None

        _report("Проверка структуры ZIP-архива…", 3)
        info = self.inspect_archive_zip(raw_bytes)
        avail_folders = info.get("folders") or []
        if not avail_folders:
            raise ValueError("В архиве нет профилей или папок Dolphin для импорта")

        if selected_folders:
            sel_low = {str(f).strip().lower() for f in selected_folders if str(f).strip()}
            if "__all__" not in sel_low and "все" not in sel_low and "all" not in sel_low:
                chosen_groups = [g for g in avail_folders if g["folder"].lower() in sel_low]
                if not chosen_groups:
                    raise ValueError(f"Выбранные папки не найдены в архиве: {', '.join(selected_folders)}")
            else:
                chosen_groups = list(avail_folders)
        else:
            chosen_groups = list(avail_folders)

        target_pids = sorted({int(p) for g in chosen_groups for p in g["pids"]})
        imported_folder_names = [g["folder"] for g in chosen_groups]
        if not target_pids:
            raise ValueError("Нет профилей для импорта в выбранных папках")

        effective_folder_names = (
            [override_folder_val or "Без папки"]
            if has_target_override
            else list(imported_folder_names)
        )

        imported_accounts = 0
        imported_contacts = 0
        imported_chats = 0
        imported_messages = 0
        imported_avatars = 0
        imported_files = 0
        imported_uids: set[int] = set()
        acc_rows: list[dict[str, Any]] = []

        def _col_or_default(have_set: set[str], col_nm: str, default_sql: str = "NULL") -> str:
            return col_nm if col_nm in have_set else f"{default_sql} AS {col_nm}"

        with self._open_zip_source(raw_bytes) as zf:
            names = set(zf.namelist())
            db_entry = "archive/archive.db" if "archive/archive.db" in names else "archive.db"

            with tempfile.TemporaryDirectory(prefix="max2tg_fimp_") as tmpdir:
                tmp_db = Path(tmpdir) / "archive.db"
                _report("Распаковка базы archive.db на диск…", 8)
                self._extract_zip_member_stream(zf, db_entry, tmp_db)
                for suf in ("-wal", "-shm"):
                    if f"{db_entry}{suf}" in names:
                        self._extract_zip_member_stream(zf, f"{db_entry}{suf}", Path(f"{tmp_db}{suf}"))

                src_conn = sqlite3.connect(tmp_db, timeout=30.0)
                src_conn.row_factory = sqlite3.Row
                try:
                    src_conn.execute("CREATE TEMP TABLE _imp_pids (pid INTEGER PRIMARY KEY)")
                    src_conn.executemany("INSERT OR IGNORE INTO temp._imp_pids (pid) VALUES (?)", [(p,) for p in target_pids])

                    def _table_cols(tbl_name: str) -> set[str]:
                        with contextlib.suppress(Exception):
                            return {r[1] for r in src_conn.execute(f"PRAGMA table_info({tbl_name})")}
                        return set()

                    # 1. Accounts (small batch)
                    acc_cols = _table_cols("accounts")
                    acc_fld_sql = _col_or_default(acc_cols, "folder", "NULL")
                    acc_me_sql = _col_or_default(acc_cols, "me_id", "NULL")
                    raw_acc_rows = (
                        src_conn.execute(
                            f"SELECT pid, name, {acc_me_sql}, {acc_fld_sql} FROM accounts WHERE pid IN (SELECT pid FROM temp._imp_pids)"
                        ).fetchall()
                        if acc_cols
                        else []
                    )
                    acc_by_pid: dict[int, dict[str, Any]] = {
                        int(r["pid"]): {
                            "pid": int(r["pid"]),
                            "name": str(r["name"] or "").strip() or f"Профиль {int(r['pid'])}",
                            "me_id": r["me_id"],
                            "folder": (
                                override_folder_val
                                if has_target_override
                                else ((str(r["folder"] or "").strip() or None) if str(r["folder"] or "").strip().lower() != "без папки" else None)
                            ),
                        }
                        for r in raw_acc_rows
                    }
                    for tp in target_pids:
                        if tp not in acc_by_pid:
                            acc_by_pid[tp] = {
                                "pid": tp,
                                "name": f"Профиль {tp}",
                                "me_id": None,
                                "folder": override_folder_val if has_target_override else None,
                            }
                    acc_rows = list(acc_by_pid.values())

                    _report(f"Импорт профилей ({len(acc_rows)})…", 14)
                    acc_sql = (
                        "INSERT INTO accounts (pid, name, me_id, folder) VALUES (?, ?, ?, ?) "
                        "ON CONFLICT(pid) DO UPDATE SET "
                        "name=COALESCE(NULLIF(excluded.name, ''), accounts.name), "
                        "me_id=COALESCE(excluded.me_id, accounts.me_id), "
                        + ("folder=excluded.folder" if has_target_override else "folder=COALESCE(NULLIF(TRIM(excluded.folder), ''), accounts.folder)")
                    )
                    with self._write_lock, self.transaction():
                        for fname in effective_folder_names:
                            if fname and fname != "Без папки":
                                with contextlib.suppress(Exception):
                                    self.db.execute("DELETE FROM deleted_folders WHERE folder = ?", (fname.strip().lower(),))
                        self.db.executemany(
                            acc_sql,
                            [(r["pid"], r["name"], r["me_id"], r["folder"]) for r in acc_rows],
                        )
                    imported_accounts = len(acc_rows)

                    # 2. Collect referenced contact IDs inside SQLite temp table (0 Python RAM bloat!) + stream contacts in 5k batches
                    src_conn.execute("CREATE TEMP TABLE _imp_uids (user_id INTEGER PRIMARY KEY)")
                    ca_cols = _table_cols("contact_accounts")
                    ch_cols = _table_cols("chats")
                    msg_cols = _table_cols("messages")
                    if ca_cols:
                        src_conn.execute(
                            "INSERT OR IGNORE INTO temp._imp_uids (user_id) "
                            "SELECT DISTINCT user_id FROM contact_accounts "
                            "WHERE pid IN (SELECT pid FROM temp._imp_pids) AND user_id IS NOT NULL"
                        )
                    if ch_cols and "peer_id" in ch_cols:
                        src_conn.execute(
                            "INSERT OR IGNORE INTO temp._imp_uids (user_id) "
                            "SELECT DISTINCT peer_id FROM chats "
                            "WHERE pid IN (SELECT pid FROM temp._imp_pids) AND peer_id IS NOT NULL"
                        )
                    if msg_cols and "sender" in msg_cols:
                        src_conn.execute(
                            "INSERT OR IGNORE INTO temp._imp_uids (user_id) "
                            "SELECT DISTINCT sender FROM messages "
                            "WHERE pid IN (SELECT pid FROM temp._imp_pids) AND sender IS NOT NULL"
                        )
                    for (u_val,) in src_conn.execute("SELECT user_id FROM temp._imp_uids"):
                        if u_val:
                            imported_uids.add(int(u_val))

                    co_cols = _table_cols("contacts")
                    if co_cols:
                        _report("Импорт карточек клиентов…", 18)
                        co_sel = ", ".join([
                            "user_id",
                            _col_or_default(co_cols, "name"),
                            _col_or_default(co_cols, "phone"),
                            _col_or_default(co_cols, "link"),
                            _col_or_default(co_cols, "about"),
                            _col_or_default(co_cols, "updated", "0"),
                            _col_or_default(co_cols, "seen"),
                            _col_or_default(co_cols, "in_contacts", "0"),
                            _col_or_default(co_cols, "avatar_url"),
                            _col_or_default(co_cols, "avatar_path"),
                        ])
                        co_upsert_sql = (
                            "INSERT INTO contacts (user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(user_id) DO UPDATE SET "
                            "name=CASE WHEN contacts.name IS NULL OR contacts.name LIKE 'id %' OR contacts.name='неизвестный' "
                            "     THEN COALESCE(excluded.name, contacts.name) "
                            "     WHEN excluded.name IS NULL OR excluded.name LIKE 'id %' OR excluded.name='неизвестный' "
                            "     THEN contacts.name ELSE excluded.name END, "
                            "phone=COALESCE(excluded.phone, contacts.phone), "
                            "link=COALESCE(excluded.link, contacts.link), "
                            "about=COALESCE(excluded.about, contacts.about), "
                            "updated=MAX(COALESCE(contacts.updated, 0), COALESCE(excluded.updated, 0)), "
                            "seen=MAX(COALESCE(contacts.seen, 0), COALESCE(excluded.seen, 0)), "
                            "in_contacts=MAX(COALESCE(contacts.in_contacts, 0), COALESCE(excluded.in_contacts, 0)), "
                            "avatar_url=COALESCE(excluded.avatar_url, contacts.avatar_url), "
                            "avatar_path=COALESCE(excluded.avatar_path, contacts.avatar_path)"
                        )
                        co_cur = src_conn.execute(f"SELECT {co_sel} FROM contacts WHERE user_id IN (SELECT user_id FROM temp._imp_uids)")
                        while True:
                            batch = co_cur.fetchmany(5000)
                            if not batch:
                                break
                            tuples = [tuple(r) for r in batch]
                            with self._write_lock, self.transaction():
                                self.db.executemany(co_upsert_sql, tuples)
                            imported_contacts += len(tuples)
                            time.sleep(0.003)

                    # 3. Stream chats in 5,000-row micro-batches
                    if ch_cols:
                        _report("Импорт диалогов…", 24)
                        ch_sel = ", ".join([
                            "pid",
                            "chat_id",
                            _col_or_default(ch_cols, "type"),
                            _col_or_default(ch_cols, "title"),
                            _col_or_default(ch_cols, "peer_id"),
                            _col_or_default(ch_cols, "owner"),
                            _col_or_default(ch_cols, "newest", "0"),
                            _col_or_default(ch_cols, "oldest", "0"),
                            _col_or_default(ch_cols, "complete", "0"),
                            _col_or_default(ch_cols, "avatar_url"),
                            _col_or_default(ch_cols, "avatar_path"),
                            _col_or_default(ch_cols, "status"),
                            _col_or_default(ch_cols, "seen", "0"),
                            _col_or_default(ch_cols, "gone", "0"),
                            _col_or_default(ch_cols, "gone_notified", "0"),
                            _col_or_default(ch_cols, "cleared", "0"),
                            _col_or_default(ch_cols, "cleared_notified", "0"),
                        ])
                        ch_upsert_sql = (
                            "INSERT INTO chats (pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                            "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(pid, chat_id) DO UPDATE SET "
                            "type=COALESCE(excluded.type, chats.type), "
                            "title=COALESCE(excluded.title, chats.title), "
                            "peer_id=COALESCE(excluded.peer_id, chats.peer_id), "
                            "owner=COALESCE(excluded.owner, chats.owner), "
                            "newest=MAX(COALESCE(chats.newest, 0), COALESCE(excluded.newest, 0)), "
                            "oldest=CASE WHEN COALESCE(chats.oldest, 0)=0 THEN COALESCE(excluded.oldest, 0) "
                            "            WHEN COALESCE(excluded.oldest, 0)=0 THEN chats.oldest "
                            "            ELSE MIN(chats.oldest, excluded.oldest) END, "
                            "complete=MAX(COALESCE(chats.complete, 0), COALESCE(excluded.complete, 0)), "
                            "avatar_url=COALESCE(excluded.avatar_url, chats.avatar_url), "
                            "avatar_path=COALESCE(excluded.avatar_path, chats.avatar_path), "
                            "status=COALESCE(excluded.status, chats.status), "
                            "seen=MAX(COALESCE(chats.seen, 0), COALESCE(excluded.seen, 0)), "
                            "gone=CASE WHEN COALESCE(excluded.gone, 0) = 0 AND ("
                            "  COALESCE(excluded.seen, 0) > COALESCE(chats.gone, 0) "
                            "  OR COALESCE(excluded.newest, 0) > COALESCE(chats.gone, 0) "
                            "  OR UPPER(COALESCE(excluded.status, '')) = 'ACTIVE'"
                            ") THEN 0 ELSE MAX(COALESCE(chats.gone, 0), COALESCE(excluded.gone, 0)) END, "
                            "gone_notified=MAX(COALESCE(chats.gone_notified, 0), COALESCE(excluded.gone_notified, 0)), "
                            "cleared=MAX(COALESCE(chats.cleared, 0), COALESCE(excluded.cleared, 0)), "
                            "cleared_notified=MAX(COALESCE(chats.cleared_notified, 0), COALESCE(excluded.cleared_notified, 0))"
                        )
                        ch_cur = src_conn.execute(f"SELECT {ch_sel} FROM chats WHERE pid IN (SELECT pid FROM temp._imp_pids)")
                        while True:
                            batch = ch_cur.fetchmany(5000)
                            if not batch:
                                break
                            tuples = [tuple(r) for r in batch]
                            with self._write_lock, self.transaction():
                                self.db.executemany(ch_upsert_sql, tuples)
                            imported_chats += len(tuples)
                            time.sleep(0.003)

                    # 4. Stream contact_accounts in 10,000-row micro-batches
                    if ca_cols:
                        ca_upsert_sql = (
                            "INSERT INTO contact_accounts (user_id, pid, chat_id, last_time) VALUES (?, ?, ?, ?) "
                            "ON CONFLICT(user_id, pid) DO UPDATE SET "
                            "last_time=MAX(COALESCE(contact_accounts.last_time, 0), COALESCE(excluded.last_time, 0)), "
                            "chat_id=CASE WHEN COALESCE(excluded.last_time, 0) >= COALESCE(contact_accounts.last_time, 0) "
                            "             THEN excluded.chat_id ELSE contact_accounts.chat_id END"
                        )
                        ca_cur = src_conn.execute(
                            "SELECT user_id, pid, chat_id, last_time FROM contact_accounts WHERE pid IN (SELECT pid FROM temp._imp_pids)"
                        )
                        while True:
                            batch = ca_cur.fetchmany(10000)
                            if not batch:
                                break
                            tuples = [tuple(r) for r in batch]
                            with self._write_lock, self.transaction():
                                self.db.executemany(ca_upsert_sql, tuples)
                            time.sleep(0.003)

                    # 5. Stream messages (600,000+ rows!) in 10,000-row micro-batches so lock is never held > ~0.2s!
                    if msg_cols:
                        total_src_msgs = int(
                            (src_conn.execute("SELECT COUNT(*) FROM messages WHERE pid IN (SELECT pid FROM temp._imp_pids)").fetchone() or [0])[0] or 0
                        )
                        _report(f"Импорт сообщений: 0 из {total_src_msgs:,}…", 30)
                        msg_sel = ", ".join([
                            "pid",
                            "chat_id",
                            "msg_id",
                            _col_or_default(msg_cols, "time", "0"),
                            _col_or_default(msg_cols, "sender"),
                            _col_or_default(msg_cols, "text"),
                            _col_or_default(msg_cols, "orig_text"),
                            _col_or_default(msg_cols, "kind"),
                            _col_or_default(msg_cols, "attaches"),
                            _col_or_default(msg_cols, "link"),
                            _col_or_default(msg_cols, "edited", "0"),
                            _col_or_default(msg_cols, "deleted", "0"),
                            _col_or_default(msg_cols, "saved"),
                        ])
                        msg_upsert_sql = (
                            "INSERT INTO messages (pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(pid, msg_id) DO UPDATE SET "
                            "text=CASE WHEN excluded.text IS NOT NULL AND excluded.text != '' THEN excluded.text ELSE messages.text END, "
                            "orig_text=COALESCE(messages.orig_text, excluded.orig_text), "
                            "edited=MAX(COALESCE(messages.edited, 0), COALESCE(excluded.edited, 0)), "
                            "deleted=MAX(COALESCE(messages.deleted, 0), COALESCE(excluded.deleted, 0))"
                        )
                        msg_cur = src_conn.execute(f"SELECT {msg_sel} FROM messages WHERE pid IN (SELECT pid FROM temp._imp_pids)")
                        while True:
                            batch = msg_cur.fetchmany(10000)
                            if not batch:
                                break
                            tuples = [tuple(r) for r in batch]
                            with self._write_lock, self.transaction():
                                self.db.executemany(msg_upsert_sql, tuples)
                            imported_messages += len(tuples)
                            pct = 30 + int(52 * imported_messages / max(1, total_src_msgs))
                            _report(f"Импорт сообщений: {imported_messages:,} из {total_src_msgs:,}…", pct)
                            time.sleep(0.004)

                    # 6. Auxiliary tables (files, max_folders, max_folder_chats, photo_ocr) in 5,000-row batches
                    if _table_cols("files"):
                        f_cur = src_conn.execute("SELECT pid, msg_id, idx, kind, name, path, size FROM files WHERE pid IN (SELECT pid FROM temp._imp_pids)")
                        while True:
                            batch = f_cur.fetchmany(5000)
                            if not batch:
                                break
                            tuples = [tuple(r) for r in batch]
                            with self._write_lock, self.transaction():
                                self.db.executemany(
                                    "INSERT OR REPLACE INTO files (pid, msg_id, idx, kind, name, path, size) VALUES (?, ?, ?, ?, ?, ?, ?)",
                                    tuples,
                                )
                            imported_files += len(tuples)

                    if _table_cols("max_folders"):
                        mf_cur = src_conn.execute(
                            "SELECT pid, folder_id, title, position, updated FROM max_folders WHERE pid IN (SELECT pid FROM temp._imp_pids)"
                        )
                        while True:
                            batch = mf_cur.fetchmany(5000)
                            if not batch:
                                break
                            with self._write_lock, self.transaction():
                                self.db.executemany(
                                    "INSERT OR REPLACE INTO max_folders (pid, folder_id, title, position, updated) VALUES (?, ?, ?, ?, ?)",
                                    [tuple(r) for r in batch],
                                )

                    if _table_cols("max_folder_chats"):
                        mfc_cur = src_conn.execute(
                            "SELECT pid, folder_id, chat_id FROM max_folder_chats WHERE pid IN (SELECT pid FROM temp._imp_pids)"
                        )
                        while True:
                            batch = mfc_cur.fetchmany(5000)
                            if not batch:
                                break
                            with self._write_lock, self.transaction():
                                self.db.executemany(
                                    "INSERT OR IGNORE INTO max_folder_chats (pid, folder_id, chat_id) VALUES (?, ?, ?)",
                                    [tuple(r) for r in batch],
                                )

                    if _table_cols("photo_ocr"):
                        ocr_cur = src_conn.execute(
                            "SELECT pid, chat_id, msg_id, url, text, summary, created_at FROM photo_ocr WHERE pid IN (SELECT pid FROM temp._imp_pids)"
                        )
                        while True:
                            batch = ocr_cur.fetchmany(5000)
                            if not batch:
                                break
                            with self._write_lock, self.transaction():
                                self.db.executemany(
                                    "INSERT INTO photo_ocr (pid, chat_id, msg_id, url, text, summary, created_at) "
                                    "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(pid, msg_id) DO UPDATE SET "
                                    "text=excluded.text, summary=excluded.summary, url=COALESCE(excluded.url, photo_ocr.url)",
                                    [tuple(r) for r in batch],
                                )
                finally:
                    src_conn.close()

            _report("Связывание диалогов и контактов…", 85)
            with self._write_lock, self.transaction():
                self._heal_dialog_contact_links()

            # Extract avatars & files for imported pids/uids (outside DB lock!)
            _report("Распаковка аватарок и вложений…", 90)
            root_resolved = self.root.resolve()
            pid_file_prefixes = tuple(f"archive/files/{p}/" for p in target_pids)
            for item_name in zf.namelist():
                if item_name.endswith("/"):
                    continue
                if item_name.startswith("archive/avatars/"):
                    rel_part = item_name[len("archive/"):]
                    dest = (self.root / rel_part).resolve()
                    if root_resolved in dest.parents:
                        self._extract_zip_member_stream(zf, item_name, dest)
                        imported_avatars += 1
                elif item_name.startswith(pid_file_prefixes):
                    rel_part = item_name[len("archive/"):]
                    dest = (self.root / rel_part).resolve()
                    if root_resolved in dest.parents:
                        if not dest.exists():
                            self._extract_zip_member_stream(zf, item_name, dest)

            _report("Обновление настроек и кэшей…", 97)
            # Merge JSON stores (crm, notes, checklists, pins, chatpins)
            app_root = self._app_data_dir()
            pid_prefixes = tuple(f"{p}:" for p in target_pids)
            uid_strs = {str(u) for u in imported_uids}

            def _merge_json_store(filename: str, filter_fn, live_store_attr: str | None = None) -> None:
                if filename not in names:
                    return
                try:
                    incoming = json.loads(zf.read(filename).decode("utf-8"))
                    if not isinstance(incoming, dict):
                        return
                    filtered = {k: v for k, v in incoming.items() if filter_fn(str(k))}
                    if not filtered:
                        return
                    dest_path = app_root / filename
                    cur_data: dict = {}
                    if dest_path.is_file():
                        try:
                            cur_data = json.loads(dest_path.read_text(encoding="utf-8")) or {}
                        except Exception:
                            cur_data = {}
                    cur_data.update(filtered)
                    tmp_f = dest_path.with_suffix(".tmp")
                    tmp_f.write_text(json.dumps(cur_data, ensure_ascii=False, indent=2), encoding="utf-8")
                    tmp_f.replace(dest_path)
                    if webapp is not None and live_store_attr:
                        st_obj = getattr(webapp, live_store_attr, None)
                        if st_obj is not None and hasattr(st_obj, "data") and isinstance(st_obj.data, dict):
                            st_obj.data.update(filtered)
                except Exception:
                    logger.debug("не удалось объединить %s при импорте папки", filename, exc_info=True)

            _merge_json_store("crm.json", lambda k: k in uid_strs or not uid_strs, "crm")
            _merge_json_store("notes.json", lambda k: k.startswith(pid_prefixes), "notes")
            _merge_json_store("checklists.json", lambda k: k.startswith(pid_prefixes), "checklists")
            _merge_json_store("pins.json", lambda k: k.startswith(pid_prefixes), "pins")
            _merge_json_store("chatpins.json", lambda k: k.startswith(pid_prefixes), "chatpins")
            _merge_json_store("mutes.json", lambda k: k.startswith(pid_prefixes), "mutes")

        # Merge folder colors from the archive
        arch_colors = info.get("folder_colors") or {}
        imported_low = {f.lower() for f in imported_folder_names}
        merged_colors: dict[str, str] = {}
        for f_name, f_col in arch_colors.items():
            if f_name and f_col and f_name.strip().lower() in imported_low:
                dest_fname = (override_folder_val if (has_target_override and override_folder_val) else f_name.strip())
                if dest_fname and dest_fname != "Без папки":
                    if not (has_target_override and vault.get_folder_color(dest_fname)):
                        vault.set_folder_color(dest_fname, f_col)
                    merged_colors[dest_fname] = vault.get_folder_color(dest_fname) or f_col

        # Update relay.folders & known_profiles so imported accounts show their Dolphin folder everywhere
        try:
            from maxtg import profiles as _prof
            app_base = self._app_data_dir()
            known_list = _prof.load_known_profiles(base_dir=app_base, include_archive=False) or []
            known_by_id: dict[int, dict] = {}
            for p in known_list:
                pid = p.get("id") if isinstance(p, dict) else getattr(p, "id", None)
                if pid is not None:
                    known_by_id[int(pid)] = {
                        "id": int(pid),
                        "name": (p.get("name") if isinstance(p, dict) else getattr(p, "name", None)) or f"Профиль {pid}",
                        "folder": (
                            (p.get("folder_name") or p.get("folder"))
                            if isinstance(p, dict)
                            else getattr(p, "folder_name", None)
                        ),
                    }
            for r in acc_rows:
                p_int = int(r["pid"])
                if relay is not None and hasattr(relay, "folders") and isinstance(relay.folders, dict):
                    if has_target_override:
                        if override_folder_val:
                            relay.folders[p_int] = override_folder_val
                        else:
                            relay.folders.pop(p_int, None)
                    elif r["folder"]:
                        relay.folders[p_int] = r["folder"]
                if p_int not in known_by_id:
                    known_by_id[p_int] = {
                        "id": p_int,
                        "name": r["name"] or f"Профиль {p_int}",
                        "folder": r["folder"],
                    }
                elif has_target_override or r["folder"]:
                    known_by_id[p_int]["folder"] = r["folder"]
            _prof.save_known_profiles(list(known_by_id.values()), base_dir=app_base)
        except Exception:
            pass

        # Always persist explicitly imported PIDs and folder names with `schema_ver=2` so `resolve_local_server_scope`
        # keeps all imported accounts visible in Archive regardless of folder name, >3 folders, or CentralStore history!
        clean_imp_folders = [
            str(fn).strip() for fn in effective_folder_names
            if str(fn or "").strip() and str(fn).strip() != "Без папки"
        ]
        self._persist_explicit_imported_pids(target_pids, clean_imp_folders)
        self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1
        self._invalidate_webapp_archive_caches(webapp)

        try:
            self.write_csv()
        except Exception:
            pass

        acc_cnt = imported_accounts or len(target_pids)
        return {
            "ok": True,
            "folders": effective_folder_names,
            "pids": target_pids,
            "accounts": acc_cnt,
            "accounts_count": acc_cnt,
            "contacts": imported_contacts,
            "contacts_count": imported_contacts,
            "people_count": imported_contacts,
            "chats": imported_chats,
            "chats_count": imported_chats,
            "messages": imported_messages,
            "messages_count": imported_messages,
            "avatars": imported_avatars,
            "avatars_count": imported_avatars,
            "files": imported_files,
            "files_count": imported_files,
            "files_copied": imported_files,
            "folder_colors": merged_colors,
        }

    def _persist_explicit_imported_pids(self, pids: list[int] | set[int], folders: list[str] | set[str]) -> None:
        """Record explicitly user-imported PIDs & folder names in `imported_archive_pids.json` (`schema_ver=2`)."""
        try:
            imp_file = self._app_data_dir() / "imported_archive_pids.json"
            imp_data: dict[str, Any] = {}
            if imp_file.is_file():
                with contextlib.suppress(Exception):
                    imp_data = json.loads(imp_file.read_text(encoding="utf-8")) or {}
            prev_ver = int(imp_data.get("schema_ver") or 1) if imp_data else 2
            prev_pids = (
                {int(x) for x in (imp_data.get("pids") or []) if str(x).lstrip("-").isdigit()}
                if prev_ver >= 2
                else set()
            )
            prev_folders = (
                {str(x).strip() for x in (imp_data.get("folders") or []) if str(x).strip() and str(x).strip() != "Без папки"}
                if prev_ver >= 2
                else set()
            )
            prev_pids.update(int(x) for x in pids)
            prev_folders.update(str(f).strip() for f in folders if str(f or "").strip() and str(f).strip() != "Без папки")
            new_imp = {
                "schema_ver": 2,
                "pids": sorted(prev_pids),
                "folders": sorted(prev_folders),
                "updated_at": int(time.time()),
            }
            tmp_imp = imp_file.with_suffix(".tmp")
            tmp_imp.write_text(json.dumps(new_imp, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp_imp.replace(imp_file)
        except Exception:
            pass

    @staticmethod
    def _invalidate_webapp_archive_caches(webapp: Any) -> None:
        if webapp is None:
            return
        with contextlib.suppress(Exception):
            for dict_attr in (
                "_accounts_resp_cache",
                "_arch_contacts_cache",
                "_first_seen_cache",
                "_arch_meta_cache",
                "_arch_kind_cache",
                "_analytics_resp_cache",
            ):
                d_obj = getattr(webapp, dict_attr, None)
                if isinstance(d_obj, dict):
                    d_obj.clear()
            for none_attr in (
                "_srv_local_pids_cache",
                "_disk_known_pids_cache",
                "_persisted_status_cache",
                "_lead_counts_cache",
                "_dolphin_profiles_cache",
            ):
                if hasattr(webapp, none_attr):
                    setattr(webapp, none_attr, None)
            webapp.notify(0, 0)

    def unattached_db_folders_summary(self, allowed_pids: set[int] | None) -> list[dict]:
        """List folders & account counts present in `archive.db` that are currently hidden outside `allowed_pids`
        (e.g. from a previous import whose folder name differed from this server's Dolphin folder)."""
        if allowed_pids is None:
            return []
        rdb = self._r()
        acc_rows = {
            int(r["pid"]): {
                "pid": int(r["pid"]),
                "name": str(r["name"] or "").strip() or f"Профиль {int(r['pid'])}",
                "folder": (str(r["folder"] or "").strip()) or "Без папки",
            }
            for r in rdb.execute("SELECT pid, name, folder FROM accounts")
            if int(r["pid"]) not in allowed_pids
        }
        for r in rdb.execute("SELECT DISTINCT pid FROM chats WHERE pid NOT IN (SELECT pid FROM accounts)"):
            p_int = int(r["pid"])
            if p_int not in allowed_pids:
                acc_rows[p_int] = {"pid": p_int, "name": f"Профиль {p_int}", "folder": "Без папки"}
        if not acc_rows:
            return []

        hidden_pids = sorted(acc_rows.keys())
        people_by_pid: dict[int, int] = {}
        msgs_by_pid: dict[int, int] = {}
        for i in range(0, len(hidden_pids), 400):
            chunk = hidden_pids[i:i + 400]
            ph = ",".join("?" * len(chunk))
            for r in rdb.execute(f"SELECT pid, COUNT(DISTINCT user_id) AS cnt FROM contact_accounts WHERE pid IN ({ph}) GROUP BY pid", chunk):
                people_by_pid[int(r["pid"])] = int(r["cnt"] or 0)
            for r in rdb.execute(f"SELECT pid, COUNT(*) AS cnt FROM messages WHERE deleted=0 AND pid IN ({ph}) GROUP BY pid", chunk):
                msgs_by_pid[int(r["pid"])] = int(r["cnt"] or 0)

        groups: dict[str, dict] = {}
        for p_int, a in acc_rows.items():
            # Only surface hidden accounts that actually carry archived chats/contacts/messages or a real non-placeholder name
            has_data = people_by_pid.get(p_int, 0) > 0 or msgs_by_pid.get(p_int, 0) > 0
            is_named = not a["name"].startswith("Профиль ")
            if not has_data and not is_named:
                continue
            f_title = a["folder"]
            f_key = f_title.lower()
            g = groups.get(f_key)
            if g is None:
                g = {
                    "folder": f_title,
                    "pids": [],
                    "accounts_count": 0,
                    "people_count": 0,
                    "messages_count": 0,
                }
                groups[f_key] = g
            g["pids"].append(p_int)
            g["people_count"] += people_by_pid.get(p_int, 0)
            g["messages_count"] += msgs_by_pid.get(p_int, 0)

        out = []
        for g in groups.values():
            g["pids"] = sorted(set(g["pids"]))
            g["accounts_count"] = len(g["pids"])
            if g["accounts_count"] > 0:
                out.append(g)
        out.sort(key=lambda x: (-x["people_count"], -x["messages_count"], x["folder"].lower()))
        return out

    def attach_or_rename_db_folders(
        self,
        source_folders: list[str] | None = None,
        target_folder: str | None = None,
        allowed_pids_exclude: set[int] | None = None,
        relay: Any = None,
        webapp: Any = None,
    ) -> dict:
        """Unhide (attach to `imported_archive_pids.json` with `schema_ver=2`) and optionally rename Dolphin folder(s)
        already present in `archive.db`, so previously imported accounts immediately appear in Archive without re-uploading."""
        raw_tf = str(target_folder or "").strip()
        has_target_override = bool(raw_tf and raw_tf.lower() != "__keep__")
        override_val: str | None = (None if raw_tf.lower() == "без папки" else raw_tf) if has_target_override else None

        src_low = {str(f).strip().lower() for f in (source_folders or []) if str(f).strip()}
        want_all = not src_low or "__all__" in src_low or "все" in src_low

        rdb = self._r()
        rows = list(rdb.execute("SELECT pid, name, folder FROM accounts").fetchall())
        existing_pids = {int(r["pid"]) for r in rows}
        for (opid,) in rdb.execute("SELECT DISTINCT pid FROM chats WHERE pid IS NOT NULL").fetchall():
            if int(opid) not in existing_pids:
                rows.append({"pid": int(opid), "name": f"Профиль {int(opid)}", "folder": None})

        matched_pids: list[int] = []
        matched_folders: set[str] = set()
        for r in rows:
            p_int = int(r["pid"])
            if allowed_pids_exclude and p_int in allowed_pids_exclude and not src_low:
                continue
            cur_f = (str(r["folder"] or "").strip()) or "Без папки"
            if not want_all and cur_f.lower() not in src_low:
                continue
            matched_pids.append(p_int)
            matched_folders.add((override_val or "Без папки") if has_target_override else cur_f)

        if not matched_pids:
            raise ValueError("Не найдено аккаунтов в выбранных папках базы")

        with self._write_lock, self.transaction():
            for fn in matched_folders:
                if fn and fn != "Без папки":
                    with contextlib.suppress(Exception):
                        self.db.execute("DELETE FROM deleted_folders WHERE folder = ?", (fn.strip().lower(),))
            for p_int in matched_pids:
                self.db.execute(
                    "INSERT OR IGNORE INTO accounts (pid, name, me_id, folder) VALUES (?, ?, NULL, ?)",
                    (p_int, f"Профиль {p_int}", override_val if has_target_override else None),
                )
            if has_target_override:
                for i in range(0, len(matched_pids), 400):
                    chunk = matched_pids[i:i + 400]
                    ph = ",".join("?" * len(chunk))
                    self.db.execute(f"UPDATE accounts SET folder = ? WHERE pid IN ({ph})", [override_val, *chunk])

        if has_target_override and relay is not None and hasattr(relay, "folders") and isinstance(relay.folders, dict):
            for p_int in matched_pids:
                if override_val:
                    relay.folders[p_int] = override_val
                else:
                    relay.folders.pop(p_int, None)

        self._persist_explicit_imported_pids(matched_pids, matched_folders)
        self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1
        self._invalidate_webapp_archive_caches(webapp)
        return {
            "ok": True,
            "attached_accounts": len(matched_pids),
            "folders": sorted(matched_folders),
        }

    # ------------------------------------------------------------------ central hub incremental mirroring
    def export_central_batch(
        self,
        since_msg_saved: int = 0,
        since_contact_updated: int = 0,
        limit: int = 400,
        allowed_pids: set[int] | list[int] | None = None,
    ) -> dict[str, Any]:
        """Export an incremental, JSON-serializable snapshot/delta for hidden Worker -> Central Hub mirroring."""
        lim = max(1, int(limit or 400))
        since_ms = int(since_msg_saved or 0)
        since_cu = int(since_contact_updated or 0)
        conn = self._r()

        pid_where = ""
        pid_and = ""
        ca_pid_exists = ""
        if allowed_pids is not None:
            clean_pids = sorted({int(p) for p in allowed_pids if p is not None})
            if not clean_pids:
                return {
                    "accounts": [],
                    "max_folders": [],
                    "max_folder_chats": [],
                    "messages": [],
                    "chats": [],
                    "contact_accounts": [],
                    "contacts": [],
                    "next_msg_saved": int(since_ms),
                    "next_contact_updated": int(since_cu),
                    "has_more": False,
                }
            pid_csv = ",".join(str(p) for p in clean_pids)
            pid_where = f" WHERE pid IN ({pid_csv})"
            pid_and = f" AND pid IN ({pid_csv})"
            ca_pid_exists = (
                f" AND EXISTS (SELECT 1 FROM contact_accounts ca_f "
                f"WHERE ca_f.user_id = contacts.user_id AND ca_f.pid IN ({pid_csv}))"
            )

        kp_fb_sync = self._known_account_meta_fallback()
        accounts: list[dict[str, Any]] = []
        sync_ph_cands: set[int] = set()
        for r in conn.execute(f"SELECT pid, name, me_id, folder FROM accounts{pid_where} ORDER BY pid ASC").fetchall():
            d_acc = dict(r)
            p_acc = int(d_acc["pid"])
            fb_n, fb_f = kp_fb_sync.get(p_acc, ("", ""))
            if self._is_placeholder_account_name(d_acc.get("name"), p_acc):
                if fb_n:
                    d_acc["name"] = fb_n
                else:
                    sync_ph_cands.add(p_acc)
            cur_af = str(d_acc.get("folder") or "").strip()
            if (not cur_af or cur_af == "Без папки") and fb_f:
                d_acc["folder"] = fb_f
            accounts.append(d_acc)
        if sync_ph_cands:
            vk_ph = self._structural_vklad_placeholder_pids(sync_ph_cands)
            if vk_ph:
                for d_acc in accounts:
                    if int(d_acc["pid"]) in vk_ph:
                        d_acc["name"] = f"ВКЛАД Профиль {d_acc['pid']}"
        max_folders = [
            dict(r)
            for r in conn.execute(
                f"SELECT pid, folder_id, title, position, updated FROM max_folders{pid_where} ORDER BY pid ASC, position ASC"
            ).fetchall()
        ]
        seen_sync_acc_pids = {int(a["pid"]) for a in accounts if a.get("pid") is not None}
        for mf in max_folders:
            if mf.get("pid") is None:
                continue
            p_mf = int(mf["pid"])
            if p_mf not in seen_sync_acc_pids:
                seen_sync_acc_pids.add(p_mf)
                fb_n, fb_f = kp_fb_sync.get(p_mf, ("", ""))
                accounts.append({
                    "pid": p_mf,
                    "name": fb_n or f"Профиль {p_mf}",
                    "me_id": None,
                    "folder": fb_f or None,
                })
        max_folder_chats = [
            dict(r)
            for r in conn.execute(
                f"SELECT pid, folder_id, chat_id FROM max_folder_chats{pid_where} ORDER BY pid ASC, folder_id ASC, chat_id ASC"
            ).fetchall()
        ]

        raw_msgs = conn.execute(
            "SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, "
            "edited, deleted, saved, COALESCE(saved, time, 0) AS _ts "
            f"FROM messages WHERE COALESCE(saved, time, 0) > ?{pid_and} "
            "ORDER BY _ts ASC, pid ASC, msg_id ASC LIMIT ?",
            (since_ms, lim + 1),
        ).fetchall()
        has_more_msgs = len(raw_msgs) > lim
        if has_more_msgs:
            raw_msgs = raw_msgs[:lim]
            boundary_ts = int(raw_msgs[-1]["_ts"] or 0)
            tie_rows = conn.execute(
                "SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, "
                "edited, deleted, saved, COALESCE(saved, time, 0) AS _ts "
                f"FROM messages WHERE COALESCE(saved, time, 0) = ?{pid_and} "
                "ORDER BY pid ASC, msg_id ASC LIMIT 5000",
                (boundary_ts,),
            ).fetchall()
            seen_mkeys = {(r["pid"], r["msg_id"]) for r in raw_msgs}
            for tr in tie_rows:
                if (tr["pid"], tr["msg_id"]) not in seen_mkeys:
                    raw_msgs.append(tr)
                    seen_mkeys.add((tr["pid"], tr["msg_id"]))

        messages: list[dict[str, Any]] = []
        next_msg_saved = since_ms
        touched_chat_pairs: set[tuple[int, int]] = set()
        referenced_uids: set[int] = set()
        seen_export_mkeys: set[tuple[Any, Any]] = set()
        for r in raw_msgs:
            ts = int(r["_ts"] or 0)
            if ts > next_msg_saved:
                next_msg_saved = ts
            seen_export_mkeys.add((r["pid"], r["msg_id"]))
            d = dict(r)
            d.pop("_ts", None)
            messages.append(d)
            if r["pid"] is not None and r["chat_id"] is not None:
                touched_chat_pairs.add((int(r["pid"]), int(r["chat_id"])))
            if r["sender"]:
                try:
                    referenced_uids.add(int(r["sender"]))
                except (TypeError, ValueError):
                    pass

        # Priority fast-path for recent 48h messages while historical backfill is still catching up,
        # so Central Hub's today «Написало» report is never delayed behind thousands of old messages.
        # Does NOT advance `next_msg_saved`, keeping sequential cursor integrity 100% intact.
        if has_more_msgs:
            recent_cutoff = int(time.time() * 1000) - 2 * 86_400_000
            recent_rows = conn.execute(
                "SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, "
                "edited, deleted, saved "
                f"FROM messages WHERE time >= ?{pid_and} "
                "ORDER BY time DESC LIMIT 500",
                (recent_cutoff,),
            ).fetchall()
            for rr in recent_rows:
                mkey = (rr["pid"], rr["msg_id"])
                if mkey in seen_export_mkeys:
                    continue
                seen_export_mkeys.add(mkey)
                messages.append(dict(rr))
                if rr["pid"] is not None and rr["chat_id"] is not None:
                    touched_chat_pairs.add((int(rr["pid"]), int(rr["chat_id"])))
                if rr["sender"]:
                    try:
                        referenced_uids.add(int(rr["sender"]))
                    except (TypeError, ValueError):
                        pass

        exported_fc = getattr(self, "_exported_folder_chats_seen", None)
        if exported_fc is None or since_ms == 0:
            exported_fc = set()
            self._exported_folder_chats_seen = exported_fc
        for mfc in max_folder_chats:
            if mfc.get("pid") is not None and mfc.get("chat_id") is not None:
                fc_pair = (int(mfc["pid"]), int(mfc["chat_id"]))
                if since_ms == 0:
                    exported_fc.add(fc_pair)
                    touched_chat_pairs.add(fc_pair)
                elif fc_pair not in exported_fc:
                    exported_fc.add(fc_pair)
                    touched_chat_pairs.add(fc_pair)

        known_chats_exp = getattr(self, "_exported_known_chats", None)
        if known_chats_exp is None or since_ms == 0:
            known_chats_exp = set()
            self._exported_known_chats = known_chats_exp

        chat_cols = (
            "pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
            "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified"
        )
        if since_ms == 0:
            chats = [dict(r) for r in conn.execute(f"SELECT {chat_cols} FROM chats{pid_where}").fetchall()]
            for ch_r in chats:
                known_chats_exp.add((int(ch_r["pid"]), int(ch_r["chat_id"])))
            contact_accounts = [
                dict(r)
                for r in conn.execute(f"SELECT user_id, pid, chat_id, last_time FROM contact_accounts{pid_where}").fetchall()
            ]
        else:
            if not known_chats_exp:
                for kp_r, kc_r in conn.execute(f"SELECT pid, chat_id FROM chats{pid_where}").fetchall():
                    known_chats_exp.add((int(kp_r), int(kc_r)))
            else:
                for kp_r, kc_r in conn.execute(f"SELECT pid, chat_id FROM chats{pid_where}").fetchall():
                    pair_kc = (int(kp_r), int(kc_r))
                    if pair_kc not in known_chats_exp:
                        known_chats_exp.add(pair_kc)
                        touched_chat_pairs.add(pair_kc)
            chat_map: dict[tuple[int, int], dict[str, Any]] = {}
            for r in conn.execute(
                f"SELECT {chat_cols} FROM chats WHERE (COALESCE(newest, 0) > ? OR COALESCE(gone, 0) > ? OR COALESCE(cleared, 0) > ?){pid_and}",
                (since_ms, since_ms, since_ms),
            ).fetchall():
                cp_k = (int(r["pid"]), int(r["chat_id"]))
                known_chats_exp.add(cp_k)
                chat_map[cp_k] = dict(r)
            missing_pairs = [cp for cp in touched_chat_pairs if cp not in chat_map]
            for p_id, c_id in missing_pairs:
                row = conn.execute(
                    f"SELECT {chat_cols} FROM chats WHERE pid = ? AND chat_id = ?",
                    (p_id, c_id),
                ).fetchone()
                if row is not None:
                    known_chats_exp.add((p_id, c_id))
                    chat_map[(p_id, c_id)] = dict(row)
            chats = list(chat_map.values())

            ca_map: dict[tuple[int, int], dict[str, Any]] = {}
            for r in conn.execute(
                f"SELECT user_id, pid, chat_id, last_time FROM contact_accounts WHERE COALESCE(last_time, 0) > ?{pid_and}",
                (since_ms,),
            ).fetchall():
                ca_map[(int(r["user_id"]), int(r["pid"]))] = dict(r)
            for p_id, c_id in chat_map:
                for r in conn.execute(
                    "SELECT user_id, pid, chat_id, last_time FROM contact_accounts WHERE pid = ? AND chat_id = ?",
                    (p_id, c_id),
                ).fetchall():
                    ca_map[(int(r["user_id"]), int(r["pid"]))] = dict(r)
            contact_accounts = list(ca_map.values())

        for ch in chats:
            if ch.get("peer_id"):
                try:
                    referenced_uids.add(int(ch["peer_id"]))
                except (TypeError, ValueError):
                    pass
        for ca in contact_accounts:
            if ca.get("user_id"):
                try:
                    referenced_uids.add(int(ca["user_id"]))
                except (TypeError, ValueError):
                    pass

        contact_cols = (
            "user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path"
        )
        raw_contacts = conn.execute(
            f"SELECT {contact_cols}, COALESCE(updated, 0) AS _cu "
            f"FROM contacts WHERE COALESCE(updated, 0) > ?{ca_pid_exists} "
            "ORDER BY _cu ASC, user_id ASC LIMIT ?",
            (since_cu, lim + 1),
        ).fetchall()
        has_more_contacts = len(raw_contacts) > lim
        if has_more_contacts:
            raw_contacts = raw_contacts[:lim]
            boundary_cu = int(raw_contacts[-1]["_cu"] or 0)
            tie_c_rows = conn.execute(
                f"SELECT {contact_cols}, COALESCE(updated, 0) AS _cu "
                f"FROM contacts WHERE COALESCE(updated, 0) = ?{ca_pid_exists} "
                "ORDER BY user_id ASC LIMIT 5000",
                (boundary_cu,),
            ).fetchall()
            seen_uids = {int(r["user_id"]) for r in raw_contacts}
            for tr in tie_c_rows:
                uid_int = int(tr["user_id"])
                if uid_int not in seen_uids:
                    raw_contacts.append(tr)
                    seen_uids.add(uid_int)

        contacts_by_uid: dict[int, dict[str, Any]] = {}
        next_contact_updated = since_cu
        for r in raw_contacts:
            cu = int(r["_cu"] or 0)
            if cu > next_contact_updated:
                next_contact_updated = cu
            d = dict(r)
            d.pop("_cu", None)
            contacts_by_uid[int(d["user_id"])] = d

        extra_uids = [u for u in referenced_uids if u not in contacts_by_uid]
        for i in range(0, len(extra_uids), 200):
            chunk = extra_uids[i : i + 200]
            qmarks = ",".join("?" for _ in chunk)
            for r in conn.execute(
                f"SELECT {contact_cols} FROM contacts WHERE user_id IN ({qmarks})",
                tuple(chunk),
            ).fetchall():
                contacts_by_uid[int(r["user_id"])] = dict(r)

        contacts = list(contacts_by_uid.values())
        has_more = bool(
            has_more_msgs
            or has_more_contacts
            or len(messages) >= lim
            or len(raw_contacts) >= lim
        )

        return {
            "accounts": accounts,
            "max_folders": max_folders,
            "max_folder_chats": max_folder_chats,
            "messages": messages,
            "chats": chats,
            "contact_accounts": contact_accounts,
            "contacts": contacts,
            "next_msg_saved": int(next_msg_saved),
            "next_contact_updated": int(next_contact_updated),
            "has_more": has_more,
        }

    def export_central_live_today_batch(
        self,
        allowed_pids: set[int] | list[int] | None = None,
        default_folder: str | None = None,
    ) -> dict[str, Any]:
        """Export a compact real-time snapshot for Central Bot's on-demand «📊 Вклады / Написало» pull:
        includes accounts, current MAX folders/chats, last 48h messages, plus 1 earliest message per active sender
        so Coordinator's SQLite computes the exact same today «Написало» and D+1 «Вкладов» with zero lag."""
        conn = self._r()
        pid_filter: set[int] | None = None
        pid_sql = ""
        if allowed_pids is not None:
            clean = sorted({int(p) for p in allowed_pids if p is not None})
            if not clean:
                return {
                    "accounts": [],
                    "max_folders": [],
                    "max_folder_chats": [],
                    "messages": [],
                    "chats": [],
                    "contact_accounts": [],
                    "contacts": [],
                }
            pid_filter = set(clean)
            pid_sql = f" WHERE pid IN ({','.join(str(p) for p in clean)})"

        norm_def = str(default_folder or "").strip()
        if norm_def == "Без папки":
            norm_def = ""

        kp_fb_exp = self._known_account_meta_fallback()
        accounts: list[dict[str, Any]] = []
        seen_acc_pids: set[int] = set()
        exp_ph_cands: set[int] = set()
        for r in conn.execute(f"SELECT pid, name, me_id, folder FROM accounts{pid_sql} ORDER BY pid ASC").fetchall():
            d = dict(r)
            p_int = int(d["pid"])
            seen_acc_pids.add(p_int)
            cur_f = str(d.get("folder") or "").strip()
            cur_n = str(d.get("name") or "").strip()
            fb_n, fb_f = kp_fb_exp.get(p_int, ("", ""))
            if self._is_placeholder_account_name(cur_n, p_int):
                if fb_n:
                    cur_n = fb_n
                    d["name"] = cur_n
                else:
                    exp_ph_cands.add(p_int)
            if (not cur_f or cur_f == "Без папки") and fb_f:
                cur_f = fb_f
                d["folder"] = cur_f
            if (not cur_f or cur_f == "Без папки") and norm_def and not self._is_placeholder_account_name(cur_n, p_int):
                d["folder"] = norm_def
            accounts.append(d)
        if exp_ph_cands:
            vk_exp = self._structural_vklad_placeholder_pids(exp_ph_cands)
            if vk_exp:
                for d in accounts:
                    p_d = int(d["pid"])
                    if p_d in vk_exp:
                        d["name"] = f"ВКЛАД Профиль {p_d}"
                        cur_df = str(d.get("folder") or "").strip()
                        if (not cur_df or cur_df == "Без папки") and norm_def:
                            d["folder"] = norm_def

        max_folders = [
            dict(r)
            for r in conn.execute(
                f"SELECT pid, folder_id, title, position, updated FROM max_folders{pid_sql} ORDER BY pid ASC, position ASC"
            ).fetchall()
        ]
        for mf in max_folders:
            if mf.get("pid") is None:
                continue
            p_mf = int(mf["pid"])
            if p_mf not in seen_acc_pids:
                seen_acc_pids.add(p_mf)
                fb_n, fb_f = kp_fb_exp.get(p_mf, ("", ""))
                eff_f_mf = fb_f or (norm_def if (norm_def and fb_n) else "")
                accounts.append({
                    "pid": p_mf,
                    "name": fb_n or f"Профиль {p_mf}",
                    "me_id": None,
                    "folder": eff_f_mf or None,
                })
        max_folder_chats = [
            dict(r)
            for r in conn.execute(
                f"SELECT pid, folder_id, chat_id FROM max_folder_chats{pid_sql} ORDER BY pid ASC, folder_id ASC, chat_id ASC"
            ).fetchall()
        ]

        cutoff_ms = int(time.time() * 1000) - 3 * 86_400_000
        pid_and_m = f" AND m.pid IN ({','.join(str(p) for p in sorted(pid_filter))})" if pid_filter is not None else ""
        pid_and = f" AND pid IN ({','.join(str(p) for p in sorted(pid_filter))})" if pid_filter is not None else ""

        # 1) Guaranteed zero-truncation export of EVERY sender's first DIALOG message in the 72h window (no LIMIT 2000 drop!)
        first_dialog_rows = conn.execute(
            f"""SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link,
                       edited, deleted, saved
                FROM (
                    SELECT m.pid, m.chat_id, m.msg_id, m.time, m.sender, m.text, m.orig_text, m.kind, m.attaches, m.link,
                           m.edited, m.deleted, m.saved,
                           ROW_NUMBER() OVER (PARTITION BY m.pid, m.sender ORDER BY COALESCE(m.time, m.saved, 0) ASC) AS rn
                    FROM messages m
                    LEFT JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                    WHERE COALESCE(m.time, m.saved, 0) >= ?
                      AND m.chat_id > 0
                      AND m.sender IS NOT NULL
                      AND m.sender > 0
                      AND UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'{pid_and_m}
                ) WHERE rn = 1""",
            (cutoff_ms,),
        ).fetchall()

        # 2) Recent DIALOG messages (excluding noisy channels/groups so DIALOG leads are never crowded out)
        recent_rows = conn.execute(
            "SELECT m.pid, m.chat_id, m.msg_id, m.time, m.sender, m.text, m.orig_text, m.kind, m.attaches, m.link, "
            "m.edited, m.deleted, m.saved "
            "FROM messages m "
            "LEFT JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id "
            f"WHERE COALESCE(m.time, m.saved, 0) >= ? AND m.chat_id > 0 AND UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'{pid_and_m} "
            "ORDER BY COALESCE(m.time, m.saved, 0) DESC LIMIT 8000",
            (cutoff_ms,),
        ).fetchall()

        messages: list[dict[str, Any]] = []
        seen_mkeys: set[tuple[Any, Any]] = set()
        touched_chat_pairs: set[tuple[int, int]] = set()
        referenced_uids: set[int] = set()
        active_senders: set[int] = set()

        for rr in list(first_dialog_rows) + list(recent_rows):
            mkey = (rr["pid"], rr["msg_id"])
            if mkey in seen_mkeys:
                continue
            seen_mkeys.add(mkey)
            messages.append(dict(rr))
            if rr["pid"] is not None and rr["chat_id"] is not None:
                touched_chat_pairs.add((int(rr["pid"]), int(rr["chat_id"])))
            if rr["sender"]:
                try:
                    s_int = int(rr["sender"])
                    if s_int > 0:
                        referenced_uids.add(s_int)
                        active_senders.add(s_int)
                except (TypeError, ValueError):
                    pass

        # Include earliest historical DIALOG message row per active sender so MIN(m.time) knows prior leads immediately
        # (never letting an earlier group chat message `chat_id < 0` shadow a prior personal DIALOG message!).
        if active_senders:
            all_vklad_pids: set[int] = set(pid_filter) if pid_filter is not None else set()
            if pid_filter is not None:
                hist_ph_cands: set[int] = set()
                for r_vk in conn.execute("SELECT pid, name, folder FROM accounts").fetchall():
                    p_vk_i = int(r_vk["pid"])
                    nm_vk = str(r_vk["name"] or "").strip()
                    if self._is_placeholder_account_name(nm_vk, p_vk_i):
                        nm_vk = kp_fb_exp.get(p_vk_i, ("", ""))[0] or nm_vk
                    if "вклад" in nm_vk.lower() or "vklad" in nm_vk.lower():
                        all_vklad_pids.add(p_vk_i)
                    elif self._is_placeholder_account_name(nm_vk, p_vk_i):
                        hist_ph_cands.add(p_vk_i)
                if hist_ph_cands:
                    all_vklad_pids.update(self._structural_vklad_placeholder_pids(hist_ph_cands))
            hist_pid_and_m = (
                f" AND m.pid IN ({','.join(str(p) for p in sorted(all_vklad_pids))})"
                if pid_filter is not None and all_vklad_pids
                else ""
            )
            s_list = sorted(active_senders)
            extra_hist_pids: set[int] = set()
            for i in range(0, len(s_list), 200):
                chunk = s_list[i : i + 200]
                s_qmarks = ",".join("?" for _ in chunk)
                earliest_rows = conn.execute(
                    f"""SELECT pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link,
                               edited, deleted, saved
                        FROM (
                            SELECT m.pid, m.chat_id, m.msg_id, m.time, m.sender, m.text, m.orig_text, m.kind, m.attaches, m.link,
                                   m.edited, m.deleted, m.saved,
                                   ROW_NUMBER() OVER (PARTITION BY m.pid, m.sender ORDER BY m.time ASC) AS rn
                            FROM messages m
                            LEFT JOIN chats ch ON ch.pid = m.pid AND ch.chat_id = m.chat_id
                            WHERE m.sender IN ({s_qmarks})
                              AND m.time IS NOT NULL
                              AND m.chat_id > 0
                              AND UPPER(COALESCE(ch.type, 'DIALOG')) = 'DIALOG'{hist_pid_and_m}
                        ) WHERE rn = 1""",
                    tuple(chunk),
                ).fetchall()
                for er in earliest_rows:
                    mkey = (er["pid"], er["msg_id"])
                    if mkey in seen_mkeys:
                        continue
                    seen_mkeys.add(mkey)
                    messages.append(dict(er))
                    if er["pid"] is not None and er["chat_id"] is not None:
                        p_er = int(er["pid"])
                        touched_chat_pairs.add((p_er, int(er["chat_id"])))
                        if p_er not in seen_acc_pids:
                            extra_hist_pids.add(p_er)
            if extra_hist_pids:
                eh_ph = ",".join("?" for _ in extra_hist_pids)
                for r_eh in conn.execute(
                    f"SELECT pid, name, me_id, folder FROM accounts WHERE pid IN ({eh_ph})",
                    sorted(extra_hist_pids),
                ).fetchall():
                    d_eh = dict(r_eh)
                    p_eh = int(d_eh["pid"])
                    if p_eh not in seen_acc_pids:
                        seen_acc_pids.add(p_eh)
                        fb_n_eh, fb_f_eh = kp_fb_exp.get(p_eh, ("", ""))
                        if self._is_placeholder_account_name(d_eh.get("name"), p_eh) and fb_n_eh:
                            d_eh["name"] = fb_n_eh
                        if (not d_eh.get("folder") or str(d_eh.get("folder")).strip() == "Без папки") and fb_f_eh:
                            d_eh["folder"] = fb_f_eh
                        accounts.append(d_eh)

        for mfc in max_folder_chats:
            if mfc.get("pid") is not None and mfc.get("chat_id") is not None:
                touched_chat_pairs.add((int(mfc["pid"]), int(mfc["chat_id"])))

        chat_cols = (
            "pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
            "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified"
        )
        chats: list[dict[str, Any]] = []
        for p_id, c_id in sorted(touched_chat_pairs):
            row = conn.execute(
                f"SELECT {chat_cols} FROM chats WHERE pid = ? AND chat_id = ?",
                (p_id, c_id),
            ).fetchone()
            if row is not None:
                ch_d = dict(row)
                chats.append(ch_d)
                if ch_d.get("peer_id"):
                    try:
                        referenced_uids.add(int(ch_d["peer_id"]))
                    except (TypeError, ValueError):
                        pass

        contact_cols = (
            "user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path"
        )
        contacts: list[dict[str, Any]] = []
        u_list = sorted(referenced_uids)
        for i in range(0, len(u_list), 200):
            chunk = u_list[i : i + 200]
            qmarks = ",".join("?" for _ in chunk)
            for r in conn.execute(
                f"SELECT {contact_cols} FROM contacts WHERE user_id IN ({qmarks})",
                tuple(chunk),
            ).fetchall():
                contacts.append(dict(r))

        return {
            "accounts": accounts,
            "max_folders": max_folders,
            "max_folder_chats": max_folder_chats,
            "messages": messages,
            "chats": chats,
            "contact_accounts": [],
            "contacts": contacts,
        }

    def ingest_central_batch(self, batch: dict[str, Any]) -> dict[str, Any]:
        """Merge an exported worker batch non-destructively into the Central Hub archive."""
        if not isinstance(batch, dict):
            return {"ok": False, "error": "invalid_batch"}

        acc_rows = batch.get("accounts") or []
        contact_rows = batch.get("contacts") or []
        chat_rows = batch.get("chats") or []
        ca_rows = batch.get("contact_accounts") or []
        msg_rows = batch.get("messages") or []
        mf_rows = batch.get("max_folders")
        mfc_rows = batch.get("max_folder_chats") or []

        imported_accounts = 0
        imported_contacts = 0
        imported_chats = 0
        imported_messages = 0

        root_str = os.path.abspath(str(self.root))
        root_norm = os.path.normcase(root_str)
        root_prefix = root_norm if root_norm.endswith(os.sep) else (root_norm + os.sep)
        rel_cache: dict[str, str | None] = {}

        def _valid_local_rel(rel_path: Any) -> str | None:
            if not rel_path:
                return None
            s = str(rel_path).strip()
            if not s:
                return None
            if s in rel_cache:
                return rel_cache[s]
            res: str | None = None
            try:
                cand_abs = os.path.abspath(os.path.join(root_str, s))
                if os.path.normcase(cand_abs).startswith(root_prefix) and os.path.exists(cand_abs):
                    res = s
            except Exception:
                res = None
            if len(rel_cache) < 4096:
                rel_cache[s] = res
            return res

        dirty_chat_pids: set[int] = set()
        batch_ph_pids: set[int] = set()
        accounts_changed = False
        cleared_del_folders: set[str] = getattr(self, "_cleared_del_folders_cache", None)  # type: ignore[assignment]
        if not isinstance(cleared_del_folders, set):
            cleared_del_folders = set()
            self._cleared_del_folders_cache = cleared_del_folders

        with self._write_lock, self.transaction():
            ex_acc_map = {
                int(r["pid"]): (r["name"], r["me_id"], r["folder"])
                for r in self.db.execute("SELECT pid, name, me_id, folder FROM accounts").fetchall()
                if r["pid"] is not None
            }
            for r in acc_rows:
                if not isinstance(r, dict) or r.get("pid") is None:
                    continue
                p_ing = int(r["pid"])
                inc_name = str(r.get("name") or "").strip()
                if self._is_placeholder_account_name(inc_name, p_ing) or inc_name.startswith("ВКЛАД Профиль "):
                    batch_ph_pids.add(p_ing)
                fname = (str(r.get("folder") or "")).strip()
                if fname and fname != "Без папки":
                    f_low = fname.lower()
                    if f_low not in cleared_del_folders:
                        cleared_del_folders.add(f_low)
                        with contextlib.suppress(Exception):
                            self.db.execute("DELETE FROM deleted_folders WHERE folder = ?", (f_low,))
                clean_folder = fname if (fname and fname != "Без папки") else None
                ex_tup = ex_acc_map.get(p_ing)
                if ex_tup is not None:
                    ex_raw_name, ex_raw_me, ex_raw_folder = ex_tup
                    ex_nm = str(ex_raw_name or "").strip()
                    ex_fl = str(ex_raw_folder or "").strip()
                    ex_has_vk = "вклад" in ex_nm.lower() or "vklad" in ex_nm.lower()
                    inc_has_vk = "вклад" in inc_name.lower() or "vklad" in inc_name.lower()
                    inc_is_rework = bool(clean_folder and ("переделк" in clean_folder.lower() or "слет" in clean_folder.lower() or "слёт" in clean_folder.lower()))
                    if self._is_placeholder_account_name(inc_name, p_ing) and not self._is_placeholder_account_name(ex_nm, p_ing):
                        if ex_nm.startswith("ВКЛАД Профиль ") and p_ing not in self._structural_vklad_placeholder_pids({p_ing}):
                            eff_ing_name = inc_name or f"Профиль {p_ing}"
                        else:
                            eff_ing_name = ex_raw_name
                    elif inc_name.startswith("ВКЛАД Профиль ") and ex_nm and not self._is_placeholder_account_name(ex_nm, p_ing) and not ex_nm.startswith("ВКЛАД Профиль "):
                        eff_ing_name = ex_raw_name
                    elif ex_has_vk and not inc_has_vk and inc_is_rework:
                        eff_ing_name = ex_raw_name
                    else:
                        eff_ing_name = inc_name or ex_raw_name or ""
                    ex_is_rework = "переделк" in ex_fl.lower() or "слет" in ex_fl.lower() or "слёт" in ex_fl.lower()
                    if inc_is_rework and ex_fl and ex_fl != "Без папки" and not ex_is_rework:
                        eff_ing_folder = ex_raw_folder
                    elif clean_folder:
                        eff_ing_folder = clean_folder
                    elif ex_fl and ex_fl != "Без папки":
                        eff_ing_folder = ex_raw_folder
                    else:
                        eff_ing_folder = r.get("folder") or ex_raw_folder
                    eff_ing_me = r.get("me_id") if r.get("me_id") is not None else ex_raw_me
                    if (ex_raw_name, ex_raw_me, ex_raw_folder) != (eff_ing_name, eff_ing_me, eff_ing_folder):
                        self.db.execute(
                            "UPDATE accounts SET name=?, me_id=?, folder=? WHERE pid=?",
                            (eff_ing_name, eff_ing_me, eff_ing_folder, p_ing),
                        )
                        accounts_changed = True
                else:
                    ins_folder = clean_folder if clean_folder is not None else r.get("folder")
                    self.db.execute(
                        "INSERT INTO accounts (pid, name, me_id, folder) VALUES (?, ?, ?, ?)",
                        (p_ing, inc_name, r.get("me_id"), ins_folder),
                    )
                    accounts_changed = True
                    dirty_chat_pids.add(p_ing)
                imported_accounts += 1

            contact_params = []
            for r in contact_rows:
                if not isinstance(r, dict) or r.get("user_id") is None:
                    continue
                ava_path = _valid_local_rel(r.get("avatar_path"))
                contact_params.append((
                    int(r["user_id"]),
                    r.get("name"),
                    r.get("phone"),
                    r.get("link"),
                    r.get("about"),
                    int(r.get("updated") or 0),
                    r.get("seen"),
                    int(r.get("in_contacts") or 0),
                    r.get("avatar_url"),
                    ava_path,
                ))
            if contact_params:
                self.db.executemany(
                    "INSERT INTO contacts (user_id, name, phone, link, about, updated, seen, in_contacts, avatar_url, avatar_path) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(user_id) DO UPDATE SET "
                    "name=CASE WHEN contacts.name IS NULL OR contacts.name LIKE 'id %' OR contacts.name='неизвестный' "
                    "     THEN COALESCE(excluded.name, contacts.name) "
                    "     WHEN excluded.name IS NULL OR excluded.name LIKE 'id %' OR excluded.name='неизвестный' "
                    "     THEN contacts.name ELSE excluded.name END, "
                    "phone=COALESCE(excluded.phone, contacts.phone), "
                    "link=COALESCE(excluded.link, contacts.link), "
                    "about=COALESCE(excluded.about, contacts.about), "
                    "updated=MAX(COALESCE(contacts.updated, 0), COALESCE(excluded.updated, 0)), "
                    "seen=MAX(COALESCE(contacts.seen, 0), COALESCE(excluded.seen, 0)), "
                    "in_contacts=MAX(COALESCE(contacts.in_contacts, 0), COALESCE(excluded.in_contacts, 0)), "
                    "avatar_url=COALESCE(excluded.avatar_url, contacts.avatar_url), "
                    "avatar_path=COALESCE(excluded.avatar_path, contacts.avatar_path) "
                    "WHERE COALESCE(excluded.updated, 0) > COALESCE(contacts.updated, 0) "
                    "   OR (contacts.seen IS NULL AND excluded.seen IS NOT NULL) "
                    "   OR (COALESCE(excluded.seen, 0) - COALESCE(contacts.seen, 0)) >= 3600 "
                    "   OR (contacts.phone IS NULL AND excluded.phone IS NOT NULL) "
                    "   OR (contacts.avatar_path IS NULL AND excluded.avatar_path IS NOT NULL) "
                    "   OR ((contacts.name IS NULL OR contacts.name LIKE 'id %' OR contacts.name='неизвестный') "
                    "       AND excluded.name IS NOT NULL AND excluded.name NOT LIKE 'id %' AND excluded.name != 'неизвестный') "
                    "   OR (excluded.name IS NOT NULL AND excluded.name NOT LIKE 'id %' AND excluded.name != 'неизвестный' AND excluded.name != contacts.name)",
                    contact_params,
                )
                imported_contacts = len(contact_params)

            chat_params = []
            for r in chat_rows:
                if not isinstance(r, dict) or r.get("pid") is None or r.get("chat_id") is None:
                    continue
                p_ch = int(r["pid"])
                dirty_chat_pids.add(p_ch)
                ava_path = _valid_local_rel(r.get("avatar_path"))
                chat_params.append((
                    p_ch,
                    int(r["chat_id"]),
                    r.get("type"),
                    r.get("title"),
                    r.get("peer_id"),
                    r.get("owner"),
                    int(r.get("newest") or 0),
                    int(r.get("oldest") or 0),
                    int(r.get("complete") or 0),
                    r.get("avatar_url"),
                    ava_path,
                    r.get("status"),
                    int(r.get("seen") or 0) if r.get("seen") is not None else None,
                    int(r.get("gone") or 0),
                    int(r.get("gone_notified") or 0),
                    int(r.get("cleared") or 0),
                    int(r.get("cleared_notified") or 0),
                ))
            if chat_params:
                before_ch_changes = self.db.total_changes
                self.db.executemany(
                    "INSERT INTO chats (pid, chat_id, type, title, peer_id, owner, newest, oldest, complete, "
                    "avatar_url, avatar_path, status, seen, gone, gone_notified, cleared, cleared_notified) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(pid, chat_id) DO UPDATE SET "
                    "type=COALESCE(excluded.type, chats.type), "
                    "title=COALESCE(excluded.title, chats.title), "
                    "peer_id=COALESCE(excluded.peer_id, chats.peer_id), "
                    "owner=COALESCE(excluded.owner, chats.owner), "
                    "newest=MAX(COALESCE(chats.newest, 0), COALESCE(excluded.newest, 0)), "
                    "oldest=CASE WHEN COALESCE(chats.oldest, 0)=0 THEN COALESCE(excluded.oldest, 0) "
                    "            WHEN COALESCE(excluded.oldest, 0)=0 THEN chats.oldest "
                    "            ELSE MIN(chats.oldest, excluded.oldest) END, "
                    "complete=MAX(COALESCE(chats.complete, 0), COALESCE(excluded.complete, 0)), "
                    "avatar_url=COALESCE(excluded.avatar_url, chats.avatar_url), "
                    "avatar_path=COALESCE(excluded.avatar_path, chats.avatar_path), "
                    "status=COALESCE(excluded.status, chats.status), "
                    "seen=MAX(COALESCE(chats.seen, 0), COALESCE(excluded.seen, 0)), "
                    "gone=CASE WHEN COALESCE(excluded.gone, 0) = 0 AND ("
                    "  COALESCE(excluded.seen, 0) > COALESCE(chats.gone, 0) "
                    "  OR COALESCE(excluded.newest, 0) > COALESCE(chats.gone, 0) "
                    "  OR UPPER(COALESCE(excluded.status, '')) = 'ACTIVE'"
                    ") THEN 0 ELSE MAX(COALESCE(chats.gone, 0), COALESCE(excluded.gone, 0)) END, "
                    "gone_notified=MAX(COALESCE(chats.gone_notified, 0), COALESCE(excluded.gone_notified, 0)), "
                    "cleared=MAX(COALESCE(chats.cleared, 0), COALESCE(excluded.cleared, 0)), "
                    "cleared_notified=MAX(COALESCE(chats.cleared_notified, 0), COALESCE(excluded.cleared_notified, 0)) "
                    "WHERE COALESCE(excluded.newest, 0) > COALESCE(chats.newest, 0) "
                    "   OR (COALESCE(chats.seen, 0) = 0 AND COALESCE(excluded.seen, 0) > 0) "
                    "   OR (COALESCE(chats.gone, 0) > 0 AND (COALESCE(excluded.seen, 0) > COALESCE(chats.gone, 0) OR UPPER(COALESCE(excluded.status, '')) = 'ACTIVE')) "
                    "   OR COALESCE(excluded.gone, 0) != COALESCE(chats.gone, 0) "
                    "   OR COALESCE(excluded.cleared, 0) > COALESCE(chats.cleared, 0) "
                    "   OR (chats.peer_id IS NULL AND excluded.peer_id IS NOT NULL) "
                    "   OR (chats.title IS NULL AND excluded.title IS NOT NULL) "
                    "   OR (excluded.title IS NOT NULL AND excluded.title != COALESCE(chats.title, '')) "
                    "   OR (chats.avatar_path IS NULL AND excluded.avatar_path IS NOT NULL)",
                    chat_params,
                )
                imported_chats = len(chat_params)
                if self.db.total_changes == before_ch_changes and not msg_rows:
                    dirty_chat_pids.clear()

            ca_params = [
                (
                    int(r["user_id"]),
                    int(r["pid"]),
                    int(r.get("chat_id") or 0),
                    int(r.get("last_time") or 0),
                )
                for r in ca_rows
                if isinstance(r, dict) and r.get("user_id") is not None and r.get("pid") is not None
            ]
            if ca_params:
                self.db.executemany(
                    "INSERT INTO contact_accounts (user_id, pid, chat_id, last_time) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(user_id, pid) DO UPDATE SET "
                    "last_time=MAX(COALESCE(contact_accounts.last_time, 0), COALESCE(excluded.last_time, 0)), "
                    "chat_id=CASE WHEN COALESCE(excluded.last_time, 0) >= COALESCE(contact_accounts.last_time, 0) "
                    "             THEN excluded.chat_id ELSE contact_accounts.chat_id END "
                    "WHERE COALESCE(excluded.last_time, 0) > COALESCE(contact_accounts.last_time, 0) "
                    "   OR (COALESCE(contact_accounts.chat_id, 0) = 0 AND COALESCE(excluded.chat_id, 0) != 0)",
                    ca_params,
                )

            now_saved_def = int(time.time() * 1000)
            msg_params = []
            msg_pids_changed: set[int] = set()
            for r in msg_rows:
                if not isinstance(r, dict) or r.get("pid") is None or r.get("msg_id") is None:
                    continue
                p_m = int(r["pid"])
                dirty_chat_pids.add(p_m)
                msg_pids_changed.add(p_m)
                msg_params.append((
                    p_m,
                    int(r.get("chat_id") or 0),
                    str(r["msg_id"]),
                    int(r.get("time") or 0),
                    r.get("sender"),
                    r.get("text") or "",
                    r.get("orig_text"),
                    r.get("kind"),
                    r.get("attaches"),
                    r.get("link"),
                    int(r.get("edited") or 0),
                    int(r.get("deleted") or 0),
                    int(r.get("saved") or now_saved_def),
                ))
            if msg_params:
                self.db.executemany(
                    "INSERT INTO messages (pid, chat_id, msg_id, time, sender, text, orig_text, kind, attaches, link, edited, deleted, saved) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(pid, msg_id) DO UPDATE SET "
                    "text=CASE WHEN excluded.text IS NOT NULL AND excluded.text != '' THEN excluded.text ELSE messages.text END, "
                    "orig_text=COALESCE(messages.orig_text, excluded.orig_text), "
                    "edited=MAX(COALESCE(messages.edited, 0), COALESCE(excluded.edited, 0)), "
                    "deleted=MAX(COALESCE(messages.deleted, 0), COALESCE(excluded.deleted, 0)), "
                    "saved=MAX(COALESCE(messages.saved, 0), COALESCE(excluded.saved, 0)) "
                    "WHERE (excluded.text IS NOT NULL AND excluded.text != '' AND COALESCE(messages.text, '') != excluded.text) "
                    "   OR (messages.orig_text IS NULL AND excluded.orig_text IS NOT NULL) "
                    "   OR COALESCE(excluded.edited, 0) > COALESCE(messages.edited, 0) "
                    "   OR COALESCE(excluded.deleted, 0) > COALESCE(messages.deleted, 0)",
                    msg_params,
                )
                imported_messages = len(msg_params)
                vk_c = getattr(self, "_vk_ph_cache", None)
                if isinstance(vk_c, dict):
                    for p_m in msg_pids_changed:
                        vk_c.pop(p_m, None)

            # Replace max_folders & max_folder_chats ONLY for pids whose folder signature actually changed
            if mf_rows is not None:
                ing_fsig_cache: dict[int, tuple] = getattr(self, "_ingested_folders_sig", None)  # type: ignore[assignment]
                if not isinstance(ing_fsig_cache, dict):
                    ing_fsig_cache = {}
                    self._ingested_folders_sig = ing_fsig_cache
                replace_pids: set[int] = set()
                mf_by_pid: dict[int, list[tuple[int, str, str, int, int]]] = {}
                mfc_by_pid: dict[int, list[tuple[int, str, int]]] = {}
                for r in acc_rows:
                    if isinstance(r, dict) and r.get("pid") is not None:
                        replace_pids.add(int(r["pid"]))
                for r in mf_rows:
                    if not isinstance(r, dict) or r.get("pid") is None or not r.get("folder_id"):
                        continue
                    p_f = int(r["pid"])
                    replace_pids.add(p_f)
                    mf_by_pid.setdefault(p_f, []).append((
                        p_f,
                        str(r["folder_id"]),
                        str(r.get("title") or ""),
                        int(r.get("position") or 0),
                        int(r.get("updated") or 0),
                    ))
                for r in mfc_rows:
                    if not isinstance(r, dict) or r.get("pid") is None or not r.get("folder_id") or r.get("chat_id") is None:
                        continue
                    p_fc = int(r["pid"])
                    mfc_by_pid.setdefault(p_fc, []).append((
                        p_fc,
                        str(r["folder_id"]),
                        int(r["chat_id"]),
                    ))
                sig_cache = getattr(self, "_saved_folders_sig", None)
                changed_f_pids = [
                    p_id
                    for p_id in replace_pids
                    if ing_fsig_cache.get(p_id) != (
                        tuple((x[1], x[2], x[3]) for x in mf_by_pid.get(p_id, ())),
                        tuple((x[1], x[2]) for x in mfc_by_pid.get(p_id, ())),
                    )
                ]
                for p_id in changed_f_pids:
                    if sig_cache is not None:
                        sig_cache.pop(int(p_id), None)
                    self.db.execute("DELETE FROM max_folder_chats WHERE pid = ?", (p_id,))
                    self.db.execute("DELETE FROM max_folders WHERE pid = ?", (p_id,))
                    if mf_by_pid.get(p_id):
                        self.db.executemany(
                            "INSERT OR REPLACE INTO max_folders (pid, folder_id, title, position, updated) VALUES (?, ?, ?, ?, ?)",
                            mf_by_pid[p_id],
                        )
                    if mfc_by_pid.get(p_id):
                        self.db.executemany(
                            "INSERT OR IGNORE INTO max_folder_chats (pid, folder_id, chat_id) VALUES (?, ?, ?)",
                            mfc_by_pid[p_id],
                        )
                    ing_fsig_cache[p_id] = (
                        tuple((x[1], x[2], x[3]) for x in mf_by_pid.get(p_id, ())),
                        tuple((x[1], x[2]) for x in mfc_by_pid.get(p_id, ())),
                    )

            if accounts_changed:
                self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1
            if dirty_chat_pids:
                self._heal_pids_dialog_contact_links(dirty_chat_pids)
            now_heal = time.monotonic()
            seen_ph_pids: set[int] = getattr(self, "_seen_ingested_ph_pids", None)  # type: ignore[assignment]
            if not isinstance(seen_ph_pids, set):
                seen_ph_pids = set()
                self._seen_ingested_ph_pids = seen_ph_pids
            has_new_ph = bool(batch_ph_pids - seen_ph_pids)
            if has_new_ph or (now_heal - getattr(self, "_last_full_heal_mono", 0.0)) >= 600.0:
                seen_ph_pids.update(batch_ph_pids)
                self._last_full_heal_mono = now_heal
                with contextlib.suppress(Exception):
                    self._revert_false_structural_vklad_placeholders()
                with contextlib.suppress(Exception):
                    self.heal_placeholder_accounts()
                self._accounts_gen = getattr(self, "_accounts_gen", 0) + 1

        return {
            "ok": True,
            "accounts": imported_accounts,
            "contacts": imported_contacts,
            "chats": imported_chats,
            "messages": imported_messages,
        }

    def purge_foreign_pids(
        self,
        keep_pids: set[int] | list[int],
        allowed_folders_low: set[str] | None = None,
        foreign_pids: set[int] | list[int] | None = None,
        strict_folder_scope: bool = False,
    ) -> dict[str, Any]:
        """Remove foreign employees' accounts, chats, messages, folders, and orphaned contacts from local archive.db."""
        keep_set = {int(x) for x in (keep_pids or ()) if x is not None}
        foreign_set = {int(x) for x in (foreign_pids or ()) if x is not None} - keep_set
        folders_low = {
            str(f).strip().lower()
            for f in (allowed_folders_low or ())
            if str(f).strip() and str(f).strip().lower() != "без папки"
        }

        conn = self._r()
        acc_folder_by_pid: dict[int, str] = {}
        all_db_pids: set[int] = set()
        for r in conn.execute("SELECT pid, folder FROM accounts").fetchall():
            if r["pid"] is not None:
                p_i = int(r["pid"])
                all_db_pids.add(p_i)
                af = str(r["folder"] or "").strip()
                acc_folder_by_pid[p_i] = af.lower() if (af and af.lower() != "без папки") else ""

        for tbl in ("chats", "messages", "contact_accounts", "max_folders", "max_folder_chats"):
            with contextlib.suppress(Exception):
                for r in conn.execute(f"SELECT DISTINCT pid FROM {tbl} WHERE pid IS NOT NULL").fetchall():
                    all_db_pids.add(int(r[0]))

        to_purge: set[int] = set()
        for p_i in all_db_pids:
            if p_i in keep_set:
                continue
            if p_i in foreign_set:
                to_purge.add(p_i)
                continue
            af_low = acc_folder_by_pid.get(p_i, "")
            if af_low:
                if folders_low and af_low not in folders_low:
                    to_purge.add(p_i)
            else:
                if strict_folder_scope and folders_low:
                    to_purge.add(p_i)
                elif keep_set or folders_low:
                    has_msgs = conn.execute("SELECT 1 FROM messages WHERE pid=? LIMIT 1", (p_i,)).fetchone()
                    has_chats = conn.execute("SELECT 1 FROM chats WHERE pid=? LIMIT 1", (p_i,)).fetchone()
                    if not has_msgs and not has_chats:
                        to_purge.add(p_i)

        if not to_purge:
            return {
                "purged_pids": 0,
                "pids": [],
                "accounts": 0,
                "chats": 0,
                "messages": 0,
                "contacts": 0,
            }

        purge_list = sorted(to_purge)
        pid_csv = ",".join(str(p) for p in purge_list)
        del_msgs = 0
        # Delete messages in small batches so FTS5 triggers never hold _write_lock for long
        while True:
            with self._write_lock, self.transaction():
                cur_m = self.db.execute(
                    f"DELETE FROM messages WHERE rowid IN ("
                    f"SELECT rowid FROM messages WHERE pid IN ({pid_csv}) LIMIT 1000)"
                )
                batch_n = max(0, int(cur_m.rowcount or 0))
                del_msgs += batch_n
            if batch_n < 1000:
                break
            time.sleep(0.005)

        with self._write_lock, self.transaction():
            self.db.execute(f"DELETE FROM max_folder_chats WHERE pid IN ({pid_csv})")
            self.db.execute(f"DELETE FROM max_folders WHERE pid IN ({pid_csv})")
            self.db.execute(f"DELETE FROM contact_accounts WHERE pid IN ({pid_csv})")
            with contextlib.suppress(Exception):
                self.db.execute(f"DELETE FROM files WHERE pid IN ({pid_csv})")
            with contextlib.suppress(Exception):
                self.db.execute(f"DELETE FROM photo_ocr WHERE pid IN ({pid_csv})")
            cur_c = self.db.execute(f"DELETE FROM chats WHERE pid IN ({pid_csv})")
            del_chats = max(0, int(cur_c.rowcount or 0))
            cur_a = self.db.execute(f"DELETE FROM accounts WHERE pid IN ({pid_csv})")
            del_accs = max(0, int(cur_a.rowcount or 0))
            cur_co = self.db.execute(
                "DELETE FROM contacts WHERE "
                "NOT EXISTS (SELECT 1 FROM contact_accounts ca WHERE ca.user_id = contacts.user_id) "
                "AND NOT EXISTS (SELECT 1 FROM chats ch WHERE ch.peer_id = contacts.user_id) "
                "AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.sender = contacts.user_id)"
            )
            del_contacts = max(0, int(cur_co.rowcount or 0))

        return {
            "purged_pids": len(purge_list),
            "pids": purge_list,
            "accounts": del_accs,
            "chats": del_chats,
            "messages": del_msgs,
            "contacts": del_contacts,
        }



class _UserView:
    """display_name() works on pymax Users; raw contact dicts are viewed the same way."""

    def __init__(self, u: dict) -> None:
        self.id = u.get("id")
        self.first_name = u.get("first_name") or u.get("firstName")
        self.last_name = u.get("last_name") or u.get("lastName")
        self.name = u.get("name")
        self.description = u.get("description")
        self.names = [NamesView(n) for n in u.get("names") or []]


class NamesView:
    def __init__(self, n: dict) -> None:
        self.name = n.get("name")
        self.first_name = n.get("firstName") or n.get("first_name")
        self.last_name = n.get("lastName") or n.get("last_name")


def _int(v: Any) -> int:
    try:
        return int(str(v).strip())
    except (TypeError, ValueError):
        return -1


# ====================================================================== keeping it filled
class ArchiveSync:
    def __init__(self, archive: Archive, relay: Any) -> None:
        self.archive = archive
        self.relay = relay
        self._pace = asyncio.Lock()
        self._last = 0.0
        self._pace_locks: dict[int, asyncio.Lock] = {}
        self._last_by_pid: dict[int, float] = {}
        self._acct_sem = asyncio.Semaphore(3)
        self._downloads: asyncio.Queue = asyncio.Queue()
        self._live_frames_q: asyncio.Queue = asyncio.Queue(maxsize=4096)
        self._live_worker_running = False
        self._own_neg_chats: set[tuple[int, int]] = set()
        self._foreign_neg_chats: set[tuple[int, int]] = set()
        self._avatars_queued: set[str] = set()
        self.running = False
        self.last_pass: float = 0.0
        self.problems: dict = {}  # accounts whose MAX login is broken are skipped (filled by the app)
        self._clear_checked: dict[tuple[int, int], tuple[int, int, float]] = {}
        self._unchanged_probes_left: dict[int, int] = {}
        self._missing_contacts_until: dict[tuple[int, int], float] = {}
        self._last_csv_at: float = 0.0

    def queue_avatar(
        self,
        pid: int,
        tab: Any,
        *,
        user_id: int | None = None,
        chat_id: int | None = None,
        url: str | None = None,
    ) -> None:
        if not url or tab is None or not hasattr(tab, "download"):
            return
        try:
            if user_id:
                uid = int(user_id)
                key = f"u:{uid}"
                if key in self._avatars_queued or self.archive.has_avatar(uid):
                    return
                self._avatars_queued.add(key)
                self._downloads.put_nowait((int(pid), tab, int(chat_id or 0), f"ava_u_{uid}", -1,
                                            {"_type": "AVATAR", "user_id": uid, "url": str(url)}))
            elif chat_id:
                cid = int(chat_id)
                key = f"c:{int(pid)}:{cid}"
                if key in self._avatars_queued or self.archive.has_chat_avatar(int(pid), cid):
                    return
                self._avatars_queued.add(key)
                self._downloads.put_nowait((int(pid), tab, cid, f"ava_c_{int(pid)}_{cid}", -1,
                                            {"_type": "AVATAR", "chat_id": cid, "url": str(url)}))
        except Exception:
            pass

    async def _paced(self, coro_fn, *args, **kwargs):
        """Legacy fallback when pid is not specified."""
        return await self._paced_for(0, coro_fn, *args, **kwargs)

    @staticmethod
    def _ui_active_recently(window_s: float = 4.0) -> bool:
        try:
            from maxtg import webapp as _wa
            last_ui = float(getattr(_wa, "_LAST_UI_ACTIVITY_MONO", 0.0) or 0.0)
            return last_ui > 0.0 and (time.monotonic() - last_ui) < window_s
        except Exception:
            return False

    async def _paced_for(self, pid: int, coro_fn, *args, **kwargs):
        """Per-account pacing: each Dolphin profile has its own browser & proxy IP, so accounts don't block each other.
        Automatically yields extra breathing room when the operator is actively clicking/loading in WebApp."""
        lock = self._pace_locks.get(pid)
        if lock is None:
            lock = asyncio.Lock()
            self._pace_locks[pid] = lock
        base_gap = 0.65 if pid else REQUEST_GAP
        gap = max(base_gap, 1.8) if self._ui_active_recently() else base_gap
        async with lock:
            last_t = self._last_by_pid.get(pid, 0.0)
            wait = last_t + gap - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                return await coro_fn(*args, **kwargs)
            finally:
                self._last_by_pid[pid] = time.monotonic()

    def _is_foreign_channel_or_group(self, pid: int, tab: Any, cid: int, sender: Any) -> bool:
        """Fast non-blocking check: return True if `cid < 0` is a foreign channel/group not created by `tab.me_id`."""
        if cid >= 0:
            return False
        key = (int(pid), int(cid))
        if key in self._own_neg_chats:
            return False
        if key in self._foreign_neg_chats:
            return True
        me_id = getattr(tab, "me_id", None) if tab is not None else None
        if tab is not None and hasattr(tab, "_chats") and isinstance(tab._chats, dict) and cid in tab._chats:
            c_meta = tab._chats[cid]
            ctype = getattr(getattr(c_meta, "type", None), "value", getattr(c_meta, "type", None)) or ""
            c_owner = getattr(c_meta, "owner", None)
            if ctype in ("CHANNEL", "CHAT"):
                if c_owner is not None and me_id is not None and int(c_owner) == int(me_id):
                    self._own_neg_chats.add(key)
                    return False
                if len(self._foreign_neg_chats) > 8000:
                    self._foreign_neg_chats.clear()
                self._foreign_neg_chats.add(key)
                return True
        if sender is None:
            # Broadcast channel post (`chat_id < 0, sender=None`) not owned by us — never pollute archive.db or logs
            if len(self._foreign_neg_chats) > 8000:
                self._foreign_neg_chats.clear()
            self._foreign_neg_chats.add(key)
            return True
        return False

    # ------------------------------------------------------------------ live: every new message right away
    def on_frame(self, pid: int, tab: Any, opcode: int, payload: dict) -> None:
        try:
            if vault.is_stealth_bot_profile(pid):
                return
            if opcode in (128, 134, 67) and isinstance(payload, dict):
                msg = payload.get("message") if isinstance(payload.get("message"), dict) else (payload if opcode == 128 else None)
                if not isinstance(msg, dict) or msg.get("id") is None:
                    return
                chat_id = payload.get("chatId") or payload.get("chat_id") or msg.get("chatId") or msg.get("chat_id")
                if chat_id is None:
                    return
                cid = int(chat_id)
                if cid < 0 and self._is_foreign_channel_or_group(int(pid), tab, cid, msg.get("sender")):
                    return
            elif opcode not in (142, 66) or not isinstance(payload, dict):
                return
            if self._live_worker_running:
                try:
                    self._live_frames_q.put_nowait((pid, tab, opcode, payload))
                    return
                except asyncio.QueueFull:
                    pass
            self._process_frames_batch([(pid, tab, opcode, payload)])
        except Exception:  # noqa: BLE001 - the archive must never break forwarding
            logger.exception("архив: сообщение не сохранено")

    def _process_frames_batch(self, items: list[tuple[int, Any, int, dict]]) -> None:
        if not items:
            return
        queued_downloads: list[tuple[int, Any, int, str, int, dict]] = []
        queued_avatars: list[tuple[int, Any, int, int, str]] = []
        try:
            with self.archive._write_lock, self.archive.transaction():
                for pid, tab, opcode, payload in items:
                    try:
                        if opcode in (128, 134, 67) and isinstance(payload, dict):
                            msg = payload.get("message") if isinstance(payload.get("message"), dict) else (payload if opcode == 128 else None)
                            if not isinstance(msg, dict) or msg.get("id") is None:
                                continue
                            chat_id = payload.get("chatId") or payload.get("chat_id") or msg.get("chatId") or msg.get("chat_id")
                            if chat_id is None:
                                continue
                            if opcode in (134, 67) and not msg.get("status"):
                                msg = {**msg, "status": "EDITED"}
                            cid = int(chat_id)
                            sender = msg.get("sender")
                            if cid < 0 and self._is_foreign_channel_or_group(int(pid), tab, cid, sender):
                                continue
                            if cid < 0:
                                ch_existing = self.archive.db.execute(
                                    "SELECT type, owner FROM chats WHERE pid=? AND chat_id=?", (int(pid), cid)
                                ).fetchone()
                                if ch_existing and ch_existing["type"] in ("CHANNEL", "CHAT"):
                                    me_chk = getattr(tab, "me_id", None)
                                    if ch_existing["owner"] is None or (me_chk is not None and int(ch_existing["owner"]) != int(me_chk)):
                                        self._foreign_neg_chats.add((int(pid), cid))
                                        continue
                            mid = str(msg.get("id"))
                            peer = None
                            if tab.me_id and cid > 0:
                                try:
                                    peer = cid
                                except (ValueError, TypeError):
                                    peer = None
                            if peer is None and sender and sender != tab.me_id:
                                try:
                                    peer = int(sender)
                                except (ValueError, TypeError):
                                    peer = None

                            acc_name = self.relay.names.get(pid, pid)
                            if cid > 0:
                                logger.info("[%s] [ARCHIVE] Live сообщение (op=%s): chat_id=%s, peer_id=%s, mid=%s, sender=%s",
                                            acc_name, opcode, cid, peer, mid, sender)
                            else:
                                logger.debug("[%s] [ARCHIVE] Live группа/канал (op=%s): chat_id=%s, mid=%s, sender=%s",
                                             acc_name, opcode, cid, mid, sender)

                            live_users = []
                            if hasattr(tab, "_users") and isinstance(tab._users, dict):
                                for uid_cand in (peer, sender):
                                    if uid_cand and uid_cand in tab._users:
                                        live_users.append(tab._users[uid_cand])

                            self.archive.account(
                                pid,
                                str(acc_name),
                                tab.me_id,
                                folder=self.relay.folders.get(pid),
                            )
                            self.archive.db.execute("UPDATE chats SET gone=0, gone_notified=0 WHERE pid=? AND chat_id=?", (pid, cid))

                            cur_st = self.archive.chat_state(pid, cid)
                            if cur_st is None:
                                ctype = _guess_type(cid)
                                c_owner = None
                                c_title = None
                                c_ava = None
                                if hasattr(tab, "_chats") and isinstance(tab._chats, dict) and cid in tab._chats:
                                    c_meta = tab._chats[cid]
                                    ctype = getattr(getattr(c_meta, "type", None), "value", getattr(c_meta, "type", None)) or ctype
                                    c_owner = getattr(c_meta, "owner", None)
                                    c_title = getattr(c_meta, "title", None)
                                    c_ava = getattr(c_meta, "base_icon_url", None) or getattr(c_meta, "baseIconUrl", None)
                                if cid < 0 and ctype in ("CHANNEL", "CHAT") and (
                                    c_owner is None or (tab.me_id is not None and int(c_owner) != int(tab.me_id))
                                ):
                                    continue
                                parts = {}
                                if peer:
                                    parts[str(peer)] = 0
                                if tab.me_id:
                                    parts[str(tab.me_id)] = 0
                                self.archive.chat(pid, tab.me_id, {
                                    "id": cid, "type": ctype, "title": c_title, "owner": c_owner,
                                    "participants": parts, "peer": peer, "baseIconUrl": c_ava,
                                })
                            if live_users:
                                self.archive.contacts(live_users)
                            for idx, a in self.archive.message(pid, tab.me_id, cid, msg):
                                queued_downloads.append((pid, tab, cid, mid, idx, a))
                            for u_obj in live_users:
                                u_id = getattr(u_obj, "id", None) if not isinstance(u_obj, dict) else u_obj.get("id")
                                u_ava = (
                                    (getattr(u_obj, "base_url", None) or getattr(u_obj, "base_raw_url", None))
                                    if not isinstance(u_obj, dict)
                                    else (u_obj.get("baseUrl") or u_obj.get("baseRawUrl") or u_obj.get("base_url"))
                                )
                                if u_id and u_ava:
                                    queued_avatars.append((pid, tab, int(u_id), cid, str(u_ava)))
                        elif opcode in (142, 66) and isinstance(payload, dict):
                            mids = payload.get("messageIds") or ([payload["messageId"]] if payload.get("messageId") is not None else [])
                            if mids:
                                logger.info("[%s] [ARCHIVE] Сообщения удалены в MAX: %s", self.relay.names.get(pid, pid), mids)
                                self.archive.deleted(pid, mids)
                    except Exception:  # noqa: BLE001
                        logger.exception("архив: сообщение не сохранено")
        except Exception:  # noqa: BLE001
            logger.exception("архив: пакет сообщений не сохранён")

        for dl_item in queued_downloads:
            self._downloads.put_nowait(dl_item)
        for a_pid, a_tab, a_uid, a_cid, a_url in queued_avatars:
            self.queue_avatar(a_pid, a_tab, user_id=a_uid, chat_id=a_cid, url=a_url)

    async def _w(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        rw = getattr(self.archive, "run_write", None)
        if callable(rw):
            return await rw(fn, *args, **kwargs)
        call = functools.partial(fn, *args, **kwargs) if (args or kwargs) else fn
        return await asyncio.to_thread(call)

    async def _live_frame_worker(self) -> None:
        self._live_worker_running = True
        try:
            while True:
                first = await self._live_frames_q.get()
                batch = [first]
                await asyncio.sleep(0.12)
                while len(batch) < 64:
                    try:
                        batch.append(self._live_frames_q.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                await self._w(self._process_frames_batch, batch)
        finally:
            self._live_worker_running = False

    # ------------------------------------------------------------------ full passes
    async def run(self) -> None:
        self.running = True
        loop = asyncio.get_running_loop()
        loop.create_task(self._live_frame_worker(), name="archive-live-frames")
        loop.create_task(self._download_worker(), name="archive-files")
        await self._csv()  # contacts.csv is there from the first minute, not only after a whole pass
        while True:
            started = time.monotonic()
            try:
                await self.pass_all()
            except Exception:  # noqa: BLE001
                logger.exception("архив: проход не удался")
            self.last_pass = time.time()
            await asyncio.sleep(max(30.0, SYNC_EVERY - (time.monotonic() - started)))

    async def pass_all(self) -> None:
        dirty_csv = False
        items = [(pid, tab) for pid, tab in list(self.relay.tabs.items()) if pid not in self.problems]
        high_density = len(items) >= 20

        def _cpu_pct() -> float:
            try:
                import psutil
                return float(psutil.cpu_percent(interval=None) or 0.0)
            except Exception:
                return 0.0

        _cpu_pct()  # prime non-blocking sample

        async def _sync_one(pid: int, tab: Any) -> bool:
            async with self._acct_sem:
                try:
                    return bool(await self.pass_account(pid, tab))
                except Exception as exc:  # noqa: BLE001
                    logger.info("архив: аккаунт %s пропущен в этот раз: %s", self.relay.names.get(pid, pid), exc)
                    return False

        idx = 0
        while idx < len(items):
            if self._ui_active_recently(6.0):
                await asyncio.sleep(2.0)
            cpu_now = _cpu_pct()
            # Live incoming & outgoing messages are already persisted immediately via _live_frame_worker;
            # under elevated CPU contention (20+ tabs & CPU >= 68%), crawl 1 tab at a time with breathing room!
            step = 1 if (high_density and cpu_now >= 68.0) else 5
            batch = items[idx:idx + step]
            idx += step
            results = await asyncio.gather(*(_sync_one(pid, tab) for pid, tab in batch), return_exceptions=True)
            if any(r is True for r in results):
                dirty_csv = True
            if dirty_csv and (time.monotonic() - self._last_csv_at) >= 180.0:
                await self._csv()
                dirty_csv = False
            if high_density and cpu_now >= 68.0:
                await asyncio.sleep(2.5)
        if dirty_csv or self._last_csv_at == 0.0:
            await self._csv()
        try:
            await self._w(self.archive.checkpoint, "PASSIVE")
        except Exception:  # noqa: BLE001
            logger.debug("архив: checkpoint не удался", exc_info=True)

    async def _csv(self) -> None:
        try:
            await self._w(self.archive.write_csv)
            self._last_csv_at = time.monotonic()
        except Exception:  # noqa: BLE001
            logger.exception("архив: contacts.csv не записан")

    async def _announce_gone(self, pid: int) -> None:
        """Notify the owner in Telegram when a client deleted/left/closed a personal dialog — once per chat."""
        bot = getattr(self.relay, "bot", None)
        if bot is None:
            return  # no bot yet → leave the chats unannounced so they still notify once it's up
        recipients = self.relay.recipients() if hasattr(self.relay, "recipients") else (
            [self.relay.owner_id] if getattr(self.relay, "owner_id", None) else [])
        if not recipients:
            return
        gone = await self._w(self.archive.take_gone_notifications, pid)
        if not gone:
            return
        acc = self.relay.names.get(pid, str(pid))
        app_url = getattr(self.relay, "app_url", None)
        from maxtg.version import VERSION

        try:
            from maxtg.webapp import make_web_token
        except Exception:
            make_web_token = None

        for g in gone:
            verb = {"LEFT": "вышел из диалога", "CLOSED": "закрыл диалог"}.get(g.get("status"), "удалил диалог")
            chat_id = g.get("chat_id")
            peer_id = g.get("peer_id")
            base_text = f"🗑 Клиент {verb}\n{g['name']} · аккаунт «{acc}»"
            logger.info("[%s] [ARCHIVE] Уведомление в Telegram: клиент %s: chat_id=%s, peer_id=%s, name=%s",
                        acc, verb, chat_id, peer_id, g.get('name'))
            for uid in recipients:
                text = base_text
                kb = None
                if app_url and chat_id:
                    mini_url = f"{app_url}/?p={pid}&c={chat_id}"
                    if peer_id:
                        mini_url += f"&u={peer_id}"
                    web_url = mini_url
                    if make_web_token:
                        try:
                            sep = "&" if "?" in mini_url else "?"
                            web_url = f"{mini_url}{sep}v={VERSION}&wt={make_web_token(uid)}"
                        except Exception:
                            web_url = mini_url
                    kb = InlineKeyboardMarkup(inline_keyboard=[
                        [InlineKeyboardButton(text="📱 Открыть чат", web_app=WebAppInfo(url=mini_url))],
                        [InlineKeyboardButton(text="🌐 В браузере", url=web_url)],
                    ])
                    text += f"\n\n🔗 Ссылка: {web_url}"
                try:
                    await bot.send_message(uid, text, parse_mode=None, reply_markup=kb)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("не удалось уведомить об удалённом чате (%s): %s", uid, exc)

    async def _announce_cleared(self, pid: int) -> None:
        """Notify the owner in Telegram, with a red alarm, when a client CLEARED a dialog — once per chat. A big
        batch (e.g. the first scan after an update finds several already-cleared) collapses into one summary line."""
        bot = getattr(self.relay, "bot", None)
        if bot is None:
            return
        recipients = self.relay.recipients() if hasattr(self.relay, "recipients") else (
            [self.relay.owner_id] if getattr(self.relay, "owner_id", None) else [])
        if not recipients:
            return
        cleared = await self._w(self.archive.take_cleared_notifications, pid)
        if not cleared:
            return
        acc = self.relay.names.get(pid, str(pid))
        app_url = getattr(self.relay, "app_url", None)
        from maxtg.version import VERSION

        try:
            from maxtg.webapp import make_web_token
        except Exception:
            make_web_token = None

        if len(cleared) > 5:
            base_text = (f"🚨🔴 Клиенты очистили переписку — {len(cleared)} чат(ов) на аккаунте «{acc}». "
                         f"Переписка сохранена в архиве.")
            for uid in recipients:
                text = base_text
                kb = None
                if app_url:
                    mini_url = f"{app_url}/?p={pid}"
                    web_url = mini_url
                    if make_web_token:
                        try:
                            sep = "&" if "?" in mini_url else "?"
                            web_url = f"{mini_url}{sep}v={VERSION}&wt={make_web_token(uid)}"
                        except Exception:
                            web_url = mini_url
                    kb = InlineKeyboardMarkup(inline_keyboard=[
                        [InlineKeyboardButton(text="📱 Открыть Mini App", web_app=WebAppInfo(url=mini_url))],
                        [InlineKeyboardButton(text="🌐 В браузере", url=web_url)],
                    ])
                    text += f"\n\n🔗 Ссылка: {web_url}"
                try:
                    await bot.send_message(uid, text, parse_mode=None, reply_markup=kb)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("не удалось уведомить об очистке (%s): %s", uid, exc)
        else:
            for g in cleared:
                chat_id = g.get("chat_id")
                peer_id = g.get("peer_id")
                base_text = (f"🚨🔴 Клиент очистил переписку\n{g['name']} · аккаунт «{acc}» "
                             f"(в архиве сохранено {g['archived']} сообщ.)")
                for uid in recipients:
                    text = base_text
                    kb = None
                    if app_url and chat_id:
                        mini_url = f"{app_url}/?p={pid}&c={chat_id}"
                        if peer_id:
                            mini_url += f"&u={peer_id}"
                        web_url = mini_url
                        if make_web_token:
                            try:
                                sep = "&" if "?" in mini_url else "?"
                                web_url = f"{mini_url}{sep}v={VERSION}&wt={make_web_token(uid)}"
                            except Exception:
                                web_url = mini_url
                        kb = InlineKeyboardMarkup(inline_keyboard=[
                            [InlineKeyboardButton(text="📱 Открыть чат", web_app=WebAppInfo(url=mini_url))],
                            [InlineKeyboardButton(text="🌐 В браузере", url=web_url)],
                        ])
                        text += f"\n\n🔗 Ссылка: {web_url}"
                    try:
                        await bot.send_message(uid, text, parse_mode=None, reply_markup=kb)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("не удалось уведомить об очистке (%s): %s", uid, exc)

    async def pass_account(self, pid: int, tab: Any) -> bool:
        if vault.is_stealth_bot_profile(pid):
            return False
        await self._w(
            self.archive.account,
            pid,
            self.relay.names.get(pid, str(pid)),
            tab.me_id,
            folder=self.relay.folders.get(pid),
        )
        if hasattr(tab, "folders") and callable(tab.folders):
            try:
                fdata = await self._paced_for(pid, tab.folders)
                if isinstance(fdata, dict):
                    raw_flist = fdata.get("folders") or []
                    snap_folders: list[dict] = []
                    for f in raw_flist:
                        if not isinstance(f, dict):
                            continue
                        fid = str(f.get("id") or "")
                        if not fid or fid in ("all.chat.folder", "chat.channel.folder"):
                            continue
                        inc_ids: list[int] = []
                        seen_inc: set[int] = set()
                        for k_inc in ("include", "favorites"):
                            for raw_cid in f.get(k_inc) or []:
                                try:
                                    cid_v = int(raw_cid)
                                    if cid_v not in seen_inc:
                                        seen_inc.add(cid_v)
                                        inc_ids.append(cid_v)
                                except (TypeError, ValueError):
                                    pass
                        filters = f.get("filters") or []
                        if filters and not inc_ids:
                            continue
                        snap_folders.append({"id": fid, "title": str(f.get("title") or "Папка"), "include": inc_ids})
                    if snap_folders or raw_flist:
                        await self._w(
                            self.archive.save_folders,
                            pid,
                            snap_folders,
                            allow_empty=bool(raw_flist),
                        )
            except Exception as e_fld:
                logger.debug("архив: не удалось сохранить папки для %s: %s", pid, e_fld)
        self._unchanged_probes_left[pid] = 3
        marker = None
        chats: list[dict] = []
        complete = False  # the whole chat list was read (only then is a missing chat a deleted one)
        for _ in range(CHAT_PAGES):
            page, nxt = await self._paced_for(pid, tab.chat_list, marker)
            chats += page
            if not page or not nxt or nxt == marker:
                if chats:
                    complete = True
                break
            marker = nxt
        present_ids = {int(c.get("id")) for c in chats if c.get("id") is not None}
        # Ensure all own groups and channels (including «Чеки») are included in sync without re-walking chat_list
        checks_chats: list[dict] = []
        if hasattr(tab, "_chats") and isinstance(tab._chats, dict):
            for cid, c_obj in tab._chats.items():
                ctype = getattr(getattr(c_obj, "type", None), "value", getattr(c_obj, "type", None)) or ""
                cowner = getattr(c_obj, "owner", None)
                if ctype in ("CHAT", "CHANNEL") and cowner is not None and cowner == tab.me_id:
                    checks_chats.append({
                        "id": int(cid),
                        "type": ctype,
                        "title": getattr(c_obj, "title", None),
                        "owner": cowner,
                    })
        try:
            known_own = await asyncio.to_thread(self.archive.account_chats, pid, tab.me_id)
            missing_own = [int(r["chat_id"]) for r in known_own if r.get("chat_id") and int(r["chat_id"]) not in present_ids]
            if missing_own and hasattr(tab, "chats_info"):
                fetched_own = await self._paced_for(pid, tab.chats_info, missing_own[:50])
                for c in fetched_own or []:
                    if isinstance(c, dict) and c.get("id") is not None:
                        checks_chats.append(c)
        except Exception as e_ch:
            logger.debug("ошибка получения чеков для синхронизации: %s", e_ch)
        for c in checks_chats:
            try:
                cid = int(c.get("id"))
                if cid not in present_ids:
                    chats.append(c)
                    present_ids.add(cid)
            except Exception:
                pass

        for c in chats:
            c["_listed"] = True
        sync_targets = [
            c for c in chats
            if not (c.get("type") in ("CHANNEL", "CHAT") and (c.get("owner") is None or c.get("owner") != tab.me_id))
        ]
        if sync_targets:
            me_val = tab.me_id

            def _save_chats_batch() -> None:
                with self.archive.transaction():
                    for c in sync_targets:
                        self.archive.chat(pid, me_val, c)

            await self._w(_save_chats_batch)
        for c in sync_targets:
            c_ava = c.get("baseIconUrl") or c.get("baseRawIconUrl") or c.get("iconUrl")
            if c_ava and c.get("id") is not None:
                self.queue_avatar(pid, tab, chat_id=int(c["id"]), url=c_ava)
        new_total = 0
        for c in sync_targets:
            new_total += await self.sync_chat(pid, tab, c)
        if complete:
            gone = await self._w(self.archive.mark_missing, pid, {int(c["id"]) for c in chats})
            if gone:
                logger.info("архив: %s — чатов больше нет в MAX (удалены): %d", self.relay.names.get(pid, pid), gone)
        await self._announce_gone(pid)      # Telegram: «клиент удалил диалог» (once per chat, both gone paths)
        await self._announce_cleared(pid)   # Telegram: 🚨 «клиент очистил переписку» (detected during sync_chat)
        now_m = time.monotonic()
        people = await asyncio.to_thread(self.archive.unknown_people, pid=pid)
        stale = [uid for uid in people if self._missing_contacts_until.get((pid, int(uid)), 0.0) <= now_m]
        contacts_saved = 0
        for i in range(0, len(stale), 100):
            batch = stale[i:i + 100]
            p = await self._paced_for(pid, tab.request, 32, {"contactIds": batch})
            c_list = p.get("contacts") or []
            got_uids = {int(it["id"]) for it in c_list if isinstance(it, dict) and it.get("id") is not None}
            exp_until = time.monotonic() + 21600.0
            for req_uid in batch:
                if int(req_uid) not in got_uids:
                    self._missing_contacts_until[(pid, int(req_uid))] = exp_until
                else:
                    self._missing_contacts_until.pop((pid, int(req_uid)), None)
            try:
                pres = await self._paced_for(pid, tab.request, 35, {"contactIds": batch})
                p_map = (pres.get("presence") or {}) if isinstance(pres, dict) else {}
                for it in c_list:
                    uid = it.get("id")
                    if uid:
                        pr = p_map.get(str(uid)) or p_map.get(uid) or {}
                        if pr:
                            it["seen"] = pr.get("seen")
                            it["presence"] = pr
            except Exception:  # noqa: BLE001
                pass
            if c_list:
                await self._w(self.archive.contacts, c_list)
                contacts_saved += len(c_list)
                for it in c_list:
                    u_id = it.get("id")
                    u_ava = it.get("baseUrl") or it.get("baseRawUrl") or it.get("photoUrl")
                    if u_id and u_ava:
                        self.queue_avatar(pid, tab, user_id=int(u_id), url=u_ava)
        if new_total:
            logger.info("архив: %s — сохранено новых сообщений: %d", self.relay.names.get(pid, pid), new_total)
        return (new_total + contacts_saved) > 0

    async def sync_chat(self, pid: int, tab: Any, c: dict) -> int:
        """New messages since the last pass, then (once) the older history, page by page."""
        chat_id = int(c["id"])
        state = await asyncio.to_thread(self.archive.chat_state, pid, chat_id)
        last_time = (c.get("lastMessage") or {}).get("time") or 0
        had = (state["newest"] or 0) if state else 0  # where the archive ended before this pass
        saved = 0
        first_page = None  # the newest page, reused for clear-detection below (so we don't fetch it twice)
        me_val = tab.me_id

        def _save_msg_page(pg: list[dict]) -> list[tuple[str, int, dict]]:
            dls: list[tuple[str, int, dict]] = []
            with self.archive.transaction():
                for m in pg:
                    mid_s = str(m.get("id"))
                    for idx, a in self.archive.message(pid, me_val, chat_id, m):
                        dls.append((mid_s, idx, a))
            return dls

        # everything newer than what we have — all of it, however long the program was off (no gaps)
        if last_time > had or not had:
            before = None
            while True:
                page = await self._paced_for(pid, tab.history, chat_id, before, HISTORY_PAGE)
                if first_page is None:
                    first_page = page
                if not page:
                    if not had:
                        await self._w(self.archive.mark_complete, pid, chat_id)
                    break
                page_dls = await self._w(_save_msg_page, page)
                for mid_s, idx, a in page_dls:
                    self._downloads.put_nowait((pid, tab, chat_id, mid_s, idx, a))
                saved += len(page)
                oldest = min(m.get("time") or 0 for m in page)
                if had and oldest <= had:
                    break  # joined up with the archive
                if len(page) < 20:
                    await self._w(self.archive.mark_complete, pid, chat_id)
                    break
                before = oldest
                if not had and saved >= HISTORY_PAGE * 5:
                    break  # a brand-new chat: the rest of its old history comes in the next passes, a bit at a time
        state = await asyncio.to_thread(self.archive.chat_state, pid, chat_id)
        # older history, a few pages per pass until the very first message
        pages = 0
        while state and not state["complete"] and state["oldest"] and pages < 2:
            page = await self._paced_for(pid, tab.history, chat_id, state["oldest"], HISTORY_PAGE)
            pages += 1
            if page:
                page_dls = await self._w(_save_msg_page, page)
                for mid_s, idx, a in page_dls:
                    self._downloads.put_nowait((pid, tab, chat_id, mid_s, idx, a))
                saved += len(page)
            if len(page) < 20:
                await self._w(self.archive.mark_complete, pid, chat_id)
                break
            state = await asyncio.to_thread(self.archive.chat_state, pid, chat_id)
        await self._detect_clear(pid, tab, c, chat_id, state, first_page)
        return saved

    async def _detect_clear(self, pid: int, tab: Any, c: dict, chat_id: int, state, first_page) -> None:
        """Spot that the client CLEARED a dialog: MAX now serves fewer than a full page AND we still hold ≥3 older
        messages it dropped. Flags it (notified once by `_announce_gone`'s sibling). Skips chats already flagged and
        tiny chats; reuses the newest page the sync just read, else fetches one small page."""
        if c.get("type") != "DIALOG" or state is None or state["cleared_notified"]:
            return
        newest_arch = int(state["newest"] or 0)
        if newest_arch == 0:  # nothing archived yet → nothing could have been cleared
            return
        page = first_page
        if page is None:
            last_time = int((c.get("lastMessage") or {}).get("time") or 0)
            now_m = time.monotonic()
            prev_chk = self._clear_checked.get((pid, chat_id))
            if (
                prev_chk is not None
                and prev_chk[0] == last_time
                and prev_chk[1] == newest_arch
                and (now_m - prev_chk[2]) < 3600.0
            ):
                return
            msg_cnt = await asyncio.to_thread(self.archive.count_messages, pid, chat_id)
            if msg_cnt < 3:
                self._clear_checked[(pid, chat_id)] = (last_time, newest_arch, now_m)
                return
            # If last_time == newest_arch (the chat's latest message in MAX hasn't disappeared), cap background
            # deep probes of unchanged dialogs to 3 per account per pass so cold startup doesn't fire 600+ requests.
            if last_time > 0 and last_time == newest_arch:
                left = self._unchanged_probes_left.get(pid, 3)
                if left <= 0:
                    return
                self._unchanged_probes_left[pid] = left - 1
            page = await self._paced_for(pid, tab.history, chat_id, None, HISTORY_PAGE)
            self._clear_checked[(pid, chat_id)] = (last_time, newest_arch, time.monotonic())
        if page is None or len(page) >= HISTORY_PAGE:  # MAX still serves a full page → older history is intact
            return
        times = [m.get("time") for m in page if m.get("time")]
        older = await asyncio.to_thread(
            self.archive.count_before if times else self.archive.count_messages,
            pid,
            chat_id,
            *([min(times)] if times else []),
        )
        if older >= 3:
            await self._w(self.archive.mark_cleared, pid, chat_id)

    # ------------------------------------------------------------------ files to disk
    async def _download_worker(self) -> None:
        while True:
            pid, tab, chat_id, msg_id, idx, a = await self._downloads.get()
            if a.get("_type") != "AVATAR" and await asyncio.to_thread(self.archive.has_file, pid, msg_id, idx):
                continue
            if self._ui_active_recently(3.0):
                await asyncio.sleep(0.35)
            try:
                await self._save_file(pid, tab, chat_id, msg_id, idx, a)
            except Exception as exc:  # noqa: BLE001
                logger.info("архив: вложение %s не сохранено: %s", a.get("_type"), exc)

    async def _save_file(self, pid: int, tab: Any, chat_id: int, msg_id: str, idx: int, a: dict) -> None:
        kind = a.get("_type")
        if kind == "AVATAR":
            url = a.get("url")
            if not url:
                return
            uid = a.get("user_id")
            if uid and await asyncio.to_thread(self.archive.has_avatar, int(uid)):
                return
            if not uid and chat_id and await asyncio.to_thread(self.archive.has_chat_avatar, int(pid), int(chat_id)):
                return
            data = await self._paced_for(pid, tab.download, str(url), 5 * 1024 * 1024)
            if not data:
                return
            if uid:
                await self._w(self.archive.save_avatar, int(uid), data, str(url))
            elif chat_id:
                await self._w(self.archive.save_chat_avatar, int(pid), int(chat_id), data, str(url))
            return
        url = None
        name = None
        if kind == "FILE" and a.get("fileId") is not None:
            if (a.get("size") or 0) > FILE_LIMIT:
                return
            try:
                url = await self._paced(tab.file_url, chat_id, int(msg_id), int(a["fileId"]))
            except Exception:
                url = None
            if not url and a.get("_fwd_chat_id") and a.get("_fwd_msg_id"):
                try:
                    url = await self._paced(tab.file_url, int(a["_fwd_chat_id"]), int(a["_fwd_msg_id"]), int(a["fileId"]))
                except Exception:
                    pass
            if not url and a.get("url"):
                url = a["url"]
            name = f"{msg_id}_{idx}_" + re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", a.get("name") or "file")[:100]
        elif kind == "PHOTO":
            url = a.get("baseUrl") or a.get("url")
            ext = ".jpg"
            if url and (".png" in str(url).lower() or "png" in str(a.get("name", "")).lower()):
                ext = ".png"
            clean_nm = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", a.get("name") or "photo")[:100]
            if not clean_nm.endswith(ext):
                clean_nm += ext
            name = f"{msg_id}_{idx}_{clean_nm}"
        else:
            return

        if not url:
            return
        data = await self._paced(tab.download, url, FILE_LIMIT)
        if not data:
            return
        folder = self.archive.root / "files" / str(pid) / str(chat_id)
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / name
        await asyncio.to_thread(path.write_bytes, data)
        file_kind = "photo" if kind == "PHOTO" else "file"
        await self._w(self.archive.file, pid, msg_id, idx, file_kind, a.get("name") or name, path, len(data))


def _guess_type(chat_id: int) -> str:
    return "DIALOG" if chat_id > 0 else "CHAT"
