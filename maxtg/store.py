"""
Small local data of the owner: notes about clients and scenarios (📚 chains). One JSON file each in the
per-user app-data folder (never in the project folder); written atomically so a crash cannot corrupt it.
"""

from __future__ import annotations

import json
import logging
import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable

from maxtg.paths import data_dir

logger = logging.getLogger(__name__)

DATA_DIR = data_dir()
_PATH_LOCKS_GUARD = threading.Lock()
_PATH_LOCKS: dict[str, threading.RLock] = {}


def _lock_for_path(path: Path) -> threading.RLock:
    try:
        key = os.path.normcase(str(path.resolve()))
    except Exception:
        key = str(path)
    with _PATH_LOCKS_GUARD:
        lk = _PATH_LOCKS.get(key)
        if lk is None:
            lk = threading.RLock()
            _PATH_LOCKS[key] = lk
        return lk


import atexit
import os

_DIRTY_STORES: set["JsonStore"] = set()


@atexit.register
def _flush_dirty_stores_atexit() -> None:
    for st in list(_DIRTY_STORES):
        try:
            if getattr(st, "_bg_dirty", False):
                st.save()
        except Exception:
            pass


class JsonStore:
    def __init__(self, name: str | Path, default: Any) -> None:
        self.path = Path(name) if isinstance(name, Path) or ("/" in str(name) or "\\" in str(name)) else DATA_DIR / name
        self.default = default
        self.data = self._load()

    def _load(self) -> Any:
        try:
            return json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return json.loads(json.dumps(self.default))
        except (OSError, ValueError):
            logger.warning("%s повреждён — начинаю с пустого (старый сохранён как .bad)", self.path.name)
            try:
                self.path.replace(self.path.with_suffix(".bad"))
            except OSError:
                pass
            return json.loads(json.dumps(self.default))

    def save(self) -> None:
        with _lock_for_path(self.path):
            self._bg_dirty = False
            raw = json.dumps(self.data, ensure_ascii=False, indent=1)
            self.path.parent.mkdir(parents=True, exist_ok=True)
            for attempt in range(5):
                tmp = self.path.with_name(f"{self.path.name}.tmp.{secrets.token_hex(4)}")
                try:
                    tmp.write_text(raw, encoding="utf-8")
                    tmp.replace(self.path)
                    return
                except OSError:
                    try:
                        tmp.unlink(missing_ok=True)
                    except OSError:
                        pass
                    if attempt == 4:
                        raise
                    time.sleep(0.015 * (attempt + 1))

    def save_bg(self, delay: float = 0.25) -> None:
        """Persist `self.data` in a coalesced background worker thread when an asyncio loop is active
        (falling back to synchronous `save()` outside an event loop or under pytest)."""
        import asyncio
        import sys

        if "pytest" in sys.modules:
            self.save()
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self.save()
            return

        self._bg_dirty = True
        _DIRTY_STORES.add(self)
        existing = getattr(self, "_bg_save_handle", None)
        if existing is not None:
            return

        def _kick() -> None:
            self._bg_save_handle = None
            if not getattr(self, "_bg_dirty", False) or getattr(self, "_bg_saving", False):
                return
            self._bg_saving = True

            def _worker() -> None:
                try:
                    while getattr(self, "_bg_dirty", False):
                        self.save()
                except Exception:
                    logger.debug("JsonStore background save failed for %s", self.path, exc_info=True)
                finally:
                    self._bg_saving = False
                    if not getattr(self, "_bg_dirty", False):
                        _DIRTY_STORES.discard(self)

            try:
                loop.run_in_executor(None, _worker)
            except RuntimeError:
                self._bg_saving = False
                self.save()
                _DIRTY_STORES.discard(self)

        self._bg_save_handle = loop.call_later(max(0.05, float(delay)), _kick)


class Crm(JsonStore):
    """A light CRM record per contact (a person, across all accounts): key «user_id».

    Fields: status (one of STATUSES), note, followup (YYYY-MM-DD), amount (free text). A record with everything
    empty is dropped, so the store only holds contacts the user actually tagged."""

    STATUSES = ("new", "waiting", "paid", "done")
    FIELDS = ("status", "note", "followup", "amount")

    def __init__(self) -> None:
        super().__init__("crm.json", {})

    def get(self, user_id: int) -> dict:
        rec = self.data.get(str(user_id)) or {}
        return {k: rec.get(k, "") for k in self.FIELDS} | {"updated": rec.get("updated", 0)}

    def set(self, user_id: int, **fields: Any) -> dict:
        cur = self.get(user_id)
        for k in self.FIELDS:
            if fields.get(k) is None:
                continue
            v = str(fields[k]).strip()
            if k == "note":
                v = v[:2000]
            elif k == "status" and v and v not in self.STATUSES:
                continue  # ignore an unknown status instead of storing garbage
            cur[k] = v
        cur["updated"] = int(time.time() * 1000)
        if any(cur.get(k) for k in self.FIELDS):
            self.data[str(user_id)] = cur
        else:
            self.data.pop(str(user_id), None)
        self.save()
        return self.get(user_id)

    def all(self) -> dict:
        return dict(self.data)


class AutoDelete(JsonStore):
    """Messages scheduled to self-delete (e.g. requisites sent via the button) — a list of {pid, chat, msg, at}.
    Persisted so the 60-minute timer survives app restarts. `at` is an epoch-ms deadline."""

    def __init__(self) -> None:
        super().__init__("autodelete.json", [])

    def add(self, pid: int, chat_id: int, msg_id: Any, at: int) -> None:
        self.data.append({"pid": pid, "chat": chat_id, "msg": str(msg_id), "at": int(at)})
        self.save()

    def due(self, now: int) -> list:
        return [r for r in self.data if int(r.get("at", 0)) <= now]

    def remove(self, items: list) -> None:
        gone = {(r["pid"], r["chat"], r["msg"]) for r in items}
        self.data = [r for r in self.data if (r["pid"], r["chat"], r["msg"]) not in gone]
        self.save()


class Notes(JsonStore):
    """A note per client chat: key «profile:chat»."""

    def __init__(self) -> None:
        super().__init__("notes.json", {})

    def get(self, pid: int, chat_id: int) -> dict:
        return self.data.get(f"{pid}:{chat_id}") or {"text": "", "time": 0}

    def put(self, pid: int, chat_id: int, text: str) -> dict:
        key = f"{pid}:{chat_id}"
        text = text.strip()[:4000]
        if text:
            self.data[key] = {"text": text, "time": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save()
        return self.get(pid, chat_id)


class Scheduled(JsonStore):
    """Messages queued to send later: id -> {id, p, c, text, when(ms), by, title, files}. `files` is a list of
    {path, name, mime} for attached photos/videos/files — the bytes live on disk under MEDIA_DIR/<id>/ so a
    scheduled photo+caption survives an app restart; the dir is deleted when the item is sent or cancelled."""

    MEDIA_DIR = DATA_DIR / "scheduled_media"

    def __init__(self) -> None:
        super().__init__("scheduled.json", {})
        self._sweep_orphan_media()

    def media_dir(self, sid: str) -> Path:
        return self.MEDIA_DIR / sid

    def add(self, pid: int, chat_id: int, text: str, when: int, by: int, title: str = "",
            files: list[dict] | None = None) -> dict:
        import secrets
        sid = secrets.token_hex(5)
        self.data[sid] = {"id": sid, "p": pid, "c": chat_id, "text": (text or "")[:4000],
                          "when": int(when), "by": by, "title": title[:120], "files": files or []}
        self.save_bg()
        return self.data[sid]

    def set_files(self, sid: str, files: list[dict]) -> None:
        """Attach the persisted-file metadata after the bytes have been written to media_dir(sid)."""
        if sid in self.data:
            self.data[sid]["files"] = files
            self.save_bg()

    def save_raw_files(self, sid: str, raw_files: list[tuple]) -> list[dict]:
        """Save a list of (bytes, filename, mime[, duration]) to the media dir for sid and record in store."""
        if not raw_files:
            return []
        import re
        mdir = self.media_dir(sid)
        mdir.mkdir(parents=True, exist_ok=True)
        meta = []
        for i, entry in enumerate(raw_files):
            data, name, mime = entry[0], entry[1], entry[2]
            dur = entry[3] if len(entry) > 3 else None
            safe = re.sub(r"[^\w.\-]", "_", name)[:80] or "file"
            p = mdir / f"{i}_{safe}"
            p.write_bytes(data)
            item_meta: dict[str, Any] = {"path": str(p), "name": name, "mime": mime}
            if dur is not None:
                item_meta["duration"] = dur
            meta.append(item_meta)
        self.set_files(sid, meta)
        return meta

    def remove(self, sid: str) -> None:
        if self.data.pop(sid, None) is not None:
            self.save_bg()
        self._drop_media(sid)

    def _drop_media(self, sid: str) -> None:
        import shutil
        try:
            d = self.media_dir(sid)
            if d.exists():
                shutil.rmtree(d, ignore_errors=True)
        except Exception:  # noqa: BLE001 — cleaning scheduled media must never break scheduling
            pass

    def _sweep_orphan_media(self) -> None:
        """On startup, drop media folders with no matching scheduled item (e.g. after a crash mid-schedule)."""
        try:
            if not self.MEDIA_DIR.exists():
                return
            for d in self.MEDIA_DIR.iterdir():
                if d.is_dir() and d.name not in self.data:
                    self._drop_media(d.name)
        except Exception:  # noqa: BLE001
            pass

    def for_chat(self, pid: int, chat_id: int) -> list[dict]:
        return sorted((v for v in self.data.values() if v["p"] == pid and v["c"] == chat_id), key=lambda x: x["when"])

    def all_items(self) -> list[dict]:
        return sorted(self.data.values(), key=lambda x: x["when"])

    def get(self, sid: str) -> dict | None:
        return self.data.get(sid)

    def update_when(self, sid: str, new_when: int) -> dict | None:
        if sid in self.data:
            self.data[sid]["when"] = int(new_when)
            self.save_bg()
            return self.data[sid]
        return None

    def reorder(self, sid: str, direction: str, pid: int | None = None, chat_id: int | None = None) -> bool:
        if sid not in self.data:
            return False
        cur = self.data[sid]
        if chat_id is not None:
            target_p = pid if pid is not None else cur["p"]
            items = [v for v in self.data.values() if v["p"] == target_p and v["c"] == chat_id]
        else:
            items = list(self.data.values())
        items.sort(key=lambda x: x["when"])
        idx = next((i for i, x in enumerate(items) if x["id"] == sid), None)
        if idx is None:
            return False
        if direction == "up":
            if idx == 0:
                cur["when"] = cur["when"] - 60000
                self.save_bg()
                return True
            prev = items[idx - 1]
            if prev["when"] == cur["when"]:
                cur["when"] = prev["when"] - 60000
            else:
                cur["when"], prev["when"] = prev["when"], cur["when"]
            self.save_bg()
            return True
        elif direction == "down":
            if idx == len(items) - 1:
                cur["when"] = cur["when"] + 60000
                self.save_bg()
                return True
            nxt = items[idx + 1]
            if nxt["when"] == cur["when"]:
                cur["when"] = nxt["when"] + 60000
            else:
                cur["when"], nxt["when"] = nxt["when"], cur["when"]
            self.save_bg()
            return True
        return False

    def due(self, now_ms: int) -> list[dict]:
        return sorted((v for v in self.data.values() if v["when"] <= now_ms), key=lambda x: x["when"])


class ChatPins(JsonStore):
    """Chats pinned to the top of the lists (local to this program): keys «profile:chat»."""

    def __init__(self) -> None:
        super().__init__("chatpins.json", {})

    def is_pinned(self, pid: int, chat_id: int) -> bool:
        return f"{pid}:{chat_id}" in self.data

    def toggle(self, pid: int, chat_id: int, pin: bool) -> bool:
        key = f"{pid}:{chat_id}"
        if pin:
            self.data[key] = int(time.time() * 1000)
        else:
            self.data.pop(key, None)
        self.save_bg()
        return key in self.data


class Snoozes(JsonStore):
    """Chats snoozed with a note («напомнить позже»): key «profile:chat» -> {p, c, when(ms), note, by, title}.
    Persisted so the reminder survives restarts; fires once (DM the owner + resurface the chat), then is removed."""

    def __init__(self) -> None:
        super().__init__("snoozes.json", {})

    def add(self, pid: int, chat_id: int, when: int, note: str, by: int, title: str = "") -> dict:
        key = f"{pid}:{chat_id}"
        self.data[key] = {"p": pid, "c": chat_id, "when": int(when), "note": (note or "")[:300], "by": by, "title": title[:120]}
        self.save()
        return self.data[key]

    def cancel(self, pid: int, chat_id: int) -> None:
        if self.data.pop(f"{pid}:{chat_id}", None) is not None:
            self.save()

    def get(self, pid: int, chat_id: int) -> dict | None:
        return self.data.get(f"{pid}:{chat_id}")

    def due(self, now_ms: int) -> list[dict]:
        return [v for v in self.data.values() if int(v.get("when", 0)) <= now_ms]

    def remove(self, items: list[dict]) -> None:
        changed = False
        for it in items:
            if self.data.pop(f"{it['p']}:{it['c']}", None) is not None:
                changed = True
        if changed:
            self.save()


class OnlineWatches(JsonStore):
    """Online radar/beacons («Поймать в сети»): key «profile:chat» -> {p, c, peer, note, by, title, account, created, was_online, baseline_seen, baseline_mark}.
    Fires once when the watched client transitions to online, updates their seen timestamp, reads our message, or sends a message."""

    def __init__(self, path: str | Path = "online_watches.json") -> None:
        super().__init__(path, {})

    def add(
        self,
        pid: int,
        chat_id: int,
        peer: int | None = None,
        note: str = "",
        by: int = 0,
        title: str = "",
        account: str = "",
        was_online: bool = False,
        baseline_seen: int = 0,
        baseline_mark: int = 0,
    ) -> dict:
        key = f"{int(pid)}:{int(chat_id)}"
        now_ms = int(time.time() * 1000)
        self.data[key] = {
            "p": int(pid),
            "c": int(chat_id),
            "peer": int(peer) if peer else None,
            "note": (note or "").strip()[:300],
            "by": int(by or 0),
            "title": (title or "")[:120],
            "account": (account or "")[:120],
            "created": now_ms,
            "was_online": bool(was_online),
            "baseline_seen": int(baseline_seen or 0),
            "baseline_mark": int(baseline_mark or 0),
        }
        self.save()
        return dict(self.data[key])

    def cancel(self, pid: int, chat_id: int) -> bool:
        removed = self.data.pop(f"{int(pid)}:{int(chat_id)}", None) is not None
        if removed:
            self.save()
        return removed

    def get(self, pid: int, chat_id: int) -> dict | None:
        val = self.data.get(f"{int(pid)}:{int(chat_id)}")
        return dict(val) if isinstance(val, dict) else None

    def get_by_peer(self, peer: int) -> list[dict]:
        if not peer:
            return []
        target = int(peer)
        return [dict(v) for v in self.data.values() if isinstance(v, dict) and v.get("peer") == target]

    def all_items(self) -> list[dict]:
        items = [dict(v) for v in self.data.values() if isinstance(v, dict)]
        items.sort(key=lambda x: int(x.get("created", 0)), reverse=True)
        return items

    def update_state(self, pid: int, chat_id: int, **kwargs) -> None:
        key = f"{int(pid)}:{int(chat_id)}"
        entry = self.data.get(key)
        if not isinstance(entry, dict):
            return
        changed = False
        for k, v in kwargs.items():
            if entry.get(k) != v:
                entry[k] = v
                changed = True
        if changed:
            self.save_bg()

    def remove(self, items: list[dict]) -> None:
        changed = False
        for it in items:
            if not isinstance(it, dict):
                continue
            if self.data.pop(f"{int(it.get('p', 0))}:{int(it.get('c', 0))}", None) is not None:
                changed = True
        if changed:
            self.save_bg()


class ChatUnreads(JsonStore):
    """Chats marked as unread manually: keys «profile:chat» -> timestamp."""

    def __init__(self, path: str | Path = "unreads.json") -> None:
        super().__init__(path, {})

    def is_unread(self, pid: int, chat_id: int) -> bool:
        return f"{pid}:{chat_id}" in self.data

    def toggle(self, pid: int, chat_id: int, unread: bool | None = None) -> bool:
        key = f"{pid}:{chat_id}"
        if unread is None:
            unread = key not in self.data
        if unread:
            self.data[key] = int(time.time() * 1000)
        else:
            self.data.pop(key, None)
        self.save_bg()
        return key in self.data

    def mark_unread(self, pid: int, chat_id: int) -> bool:
        self.data[f"{pid}:{chat_id}"] = int(time.time() * 1000)
        self.save_bg()
        return True

    def mark_read(self, pid: int, chat_id: int) -> bool:
        if self.data.pop(f"{pid}:{chat_id}", None) is not None:
            self.save_bg()
            return True
        return False

    def all_for(self, pid: int) -> list[int]:
        prefix = f"{pid}:"
        out = []
        for k in self.data:
            if k.startswith(prefix) and k[len(prefix):].lstrip("-").isdigit():
                out.append(int(k[len(prefix):]))
        return out


class FolderOrders(JsonStore):
    """User-defined ordering of folder tabs.
    Key «profile_id» -> list of folder IDs (or '__all__').
    Key «all» -> list of folder titles (or '__all__').
    """

    def __init__(self, path: str | Path = "folders_order.json") -> None:
        super().__init__(path, {})

    def get_order(self, pid: int | str) -> list[str]:
        val = self.data.get(str(pid))
        if isinstance(val, list):
            return [str(x) for x in val]
        return []

    def set_order(self, pid: int | str, order: list[str]) -> None:
        self.data[str(pid)] = [str(x) for x in order]
        self.save()


class Pins(JsonStore):
    """A pinned message per client chat (local to this program): key «profile:chat» -> {id, text, time}."""

    def __init__(self) -> None:
        super().__init__("pins.json", {})

    def get(self, pid: int, chat_id: int) -> dict | None:
        return self.data.get(f"{pid}:{chat_id}")

    def put(self, pid: int, chat_id: int, mid, text: str | None) -> dict | None:
        key = f"{pid}:{chat_id}"
        if mid:
            self.data[key] = {"id": str(mid), "text": (text or "")[:200], "time": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save()
        return self.data.get(key)


class Drafts(JsonStore):
    """Unsent draft text per chat (shared — visible to everyone who works that account): key «profile:chat»."""

    def __init__(self) -> None:
        super().__init__("drafts.json", {})

    def get(self, pid: int, chat_id: int) -> str:
        val = self.data.get(f"{pid}:{chat_id}")
        if isinstance(val, dict):
            return str(val.get("text") or "")
        return str(val or "")

    def get_info(self, pid: int, chat_id: int) -> dict:
        val = self.data.get(f"{pid}:{chat_id}")
        if isinstance(val, dict):
            return dict(val)
        if val:
            return {"text": str(val), "uid": None, "time": 0}
        return {}

    def all_for(self, pid: int) -> dict[int, str]:
        """{chat_id: text} of the account — to mark chats with a draft in the list."""
        out = {}
        for key, val in self.data.items():
            p, _, c = key.partition(":")
            if p == str(pid) and c:
                txt = val.get("text") if isinstance(val, dict) else val
                if txt:
                    try:
                        out[int(c)] = str(txt)
                    except ValueError:
                        pass
        return out

    def count(self, ok_func: Callable[[int], bool] | None = None) -> int:
        n = 0
        for key, val in self.data.items():
            p, _, _ = key.partition(":")
            txt = val.get("text") if isinstance(val, dict) else val
            if txt and p.isdigit() and (ok_func is None or ok_func(int(p))):
                n += 1
        return n

    def put(self, pid: int, chat_id: int, text: str, uid: int | None = None) -> str:
        key = f"{pid}:{chat_id}"
        clean_text = (text or "").strip()[:4000]
        if clean_text:
            self.data[key] = {"text": clean_text, "uid": uid, "time": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save_bg()
        return clean_text


class Scenarios(JsonStore):
    """Chains of messages from the owner's Telegram channels, sent one after another into a MAX chat."""

    def __init__(self) -> None:
        super().__init__("scenarios.json", [])

    def all(self) -> list[dict]:
        return self.data

    def find(self, sid: str) -> dict | None:
        return next((x for x in self.data if x.get("id") == sid), None)

    def put(self, title: str, steps: list[dict], sid: str | None = None) -> dict:
        clean = [{"src": int(s["src"]), "m": int(s["m"]), "label": str(s.get("label") or "")[:120]}
                 for s in steps if "src" in s and "m" in s][:50]
        item = self.find(sid) if sid else None
        if item is None:
            item = {"id": secrets.token_hex(6)}
            self.data.append(item)
        item.update(title=(title.strip() or "Сценарий")[:80], steps=clean, time=int(time.time() * 1000))
        self.save()
        return item

    def delete(self, sid: str) -> bool:
        before = len(self.data)
        self.data = [x for x in self.data if x.get("id") != sid]
        self.save()
        return len(self.data) != before


class Templates(JsonStore):
    """Reusable quick-reply snippets (canned responses) the user inserts into the composer with one tap."""

    def __init__(self) -> None:
        super().__init__("templates.json", [])

    def all(self) -> list[dict]:
        return self.data

    def put(self, title: str, text: str, tid: str | None = None) -> dict:
        text = (text or "").strip()[:4000]
        item = next((x for x in self.data if x.get("id") == tid), None) if tid else None
        if item is None:
            item = {"id": secrets.token_hex(6)}
            self.data.append(item)
        item.update(title=(title.strip() or text[:40] or "Шаблон")[:80], text=text, time=int(time.time() * 1000))
        self.save()
        return item

    def delete(self, tid: str) -> bool:
        before = len(self.data)
        self.data = [x for x in self.data if x.get("id") != tid]
        self.save()
        return len(self.data) != before


DEFAULT_REQUISITES_TEMPLATE = (
    "> ‼️ **__ПЕРЕВОДИТЬ СТРОГО НА БАНК: {БАНК_КАПС}__** ‼️\n"
    "\n"
    "⛔️ **ВНИМАНИЕ:** Если вы отправите перевод на другой банк (не **{БАНК}**), оплата **__НЕ БУДЕТ УЧТЕНА__**!\n"
    "⛔️ **__Никаких комментариев__** к платежу не оставляйте!\n"
    "\n"
    "─── 2-е сообщение ───\n"
    "\n"
    "**Реквизиты действуют до {ДО}** ✅\n"
    "\n"
    "Сумма: **{СУММА}**\n"
    "Способ: **{СПОСОБ}**\n"
    "Получатель: **{ПОЛУЧАТЕЛЬ}**\n"
    "\n"
    "‼️ **__ВЫБЕРИТЕ БАНК ПОЛУЧАТЕЛЯ: {БАНК_КАПС}__** ‼️\n"
    "Реквизиты: `{РЕКВИЗИТЫ}`"
)

DEFAULT_MEN_INVITE_TEMPLATE = (
    "Поздравляю вас с вступление в клуб для избранных🎉\n"
    "Вы уже сделали первый шаг к успеху внеся депозит, **завтра вас ожидает успех**💸\n"
    "\n"
    "Для окончательного вступления вам необходимо перейти на мой рабочий профиль, где я сотрудничаю с другими инвесторами и **обязательно добавить его в контакты**📲\n"
    "Перейти на рабочий профиль -> **[ПЕРЕЙТИ]({ССЫЛКА})**"
)


class SpecialTemplates(JsonStore):
    """Configurable server-wide templates for Requisites (`requisites`) and МЕН Invite (`men_invite`),
    falling back to the built-in base templates when unset or reset."""

    DEFAULTS: dict[str, str] = {
        "requisites": DEFAULT_REQUISITES_TEMPLATE,
        "men_invite": DEFAULT_MEN_INVITE_TEMPLATE,
    }

    def __init__(self) -> None:
        super().__init__("special_templates.json", {})
        if not isinstance(self.data, dict):
            self.data = {}

    def get_template(self, kind: str) -> str:
        default_val = self.DEFAULTS.get(kind, "")
        raw = self.data.get(kind) if isinstance(self.data, dict) else None
        clean = str(raw).strip() if isinstance(raw, str) else ""
        return clean if clean else default_val

    def get_all(self) -> dict[str, Any]:
        req_custom = str(self.data.get("requisites") or "").strip() if isinstance(self.data, dict) else ""
        men_custom = str(self.data.get("men_invite") or "").strip() if isinstance(self.data, dict) else ""
        return {
            "requisites": req_custom or DEFAULT_REQUISITES_TEMPLATE,
            "men_invite": men_custom or DEFAULT_MEN_INVITE_TEMPLATE,
            "defaults": {
                "requisites": DEFAULT_REQUISITES_TEMPLATE,
                "men_invite": DEFAULT_MEN_INVITE_TEMPLATE,
            },
            "customized": {
                "requisites": bool(req_custom and req_custom != DEFAULT_REQUISITES_TEMPLATE),
                "men_invite": bool(men_custom and men_custom != DEFAULT_MEN_INVITE_TEMPLATE),
            },
        }

    def set_template(self, kind: str, text: str | None, *, reset: bool = False) -> dict[str, Any]:
        if kind not in self.DEFAULTS:
            raise ValueError(f"Unknown special template kind: {kind}")
        if not isinstance(self.data, dict):
            self.data = {}
        clean = str(text or "").replace("\r\n", "\n").strip()[:6000]
        if reset or not clean or clean == self.DEFAULTS[kind]:
            self.data.pop(kind, None)
        else:
            self.data[kind] = clean
        self.save()
        return self.get_all()


class Transcriptions(JsonStore):
    """Cached speech-to-text transcriptions for voice messages and kruzhki."""

    def __init__(self) -> None:
        super().__init__("transcriptions.json", {})

    def get(self, key: str) -> str | None:
        return self.data.get(str(key))

    def put(self, key: str, text: str) -> None:
        self.data[str(key)] = text
        self.save()


class ChatMutes(JsonStore):
    """Per-chat notification mute store.
    Key: "{profile_id}:{chat_id}" -> True.
    When a chat is muted, it does NOT trigger sound in WebApp and is NOT forwarded to Telegram."""

    def __init__(self) -> None:
        super().__init__("mutes.json", {})

    def is_muted(self, pid: int, chat_id: int) -> bool:
        return bool(self.data.get(f"{pid}:{chat_id}"))

    def set_muted(self, pid: int, chat_id: int, muted: bool) -> bool:
        key = f"{pid}:{chat_id}"
        if muted:
            self.data[key] = True
        else:
            self.data.pop(key, None)
        self.save()
        return bool(muted)

    def toggle(self, pid: int, chat_id: int) -> bool:
        return self.set_muted(pid, chat_id, not self.is_muted(pid, chat_id))

    def all_for(self, pid: int) -> list[int]:
        prefix = f"{pid}:"
        out = []
        for k in self.data:
            if k.startswith(prefix) and k[len(prefix):].lstrip("-").isdigit():
                out.append(int(k[len(prefix):]))
        return out


DEFAULT_CHECKLIST_ITEMS = [
    # Главный блок: Обязательно
    {
        "id": "screens",
        "title": "Скриншоты этапов оплаты",
        "desc": "БРОКЕРСКИЙ / СТРАХОВОЙ / НАЛОГ / ЛИЦЕНЗИЯ (если клиент оплачивает до скринов — скидывать не нужно)",
        "icon": "📸",
        "mandatory": True,
        "group": "mandatory",
    },
    {
        "id": "passport",
        "title": "Паспорт",
        "desc": "Предоставление паспорта клиенту",
        "icon": "🪪",
        "mandatory": True,
        "group": "mandatory",
    },
]
# Второстепенные (необязательные) пункты — не влияют на зелёную точку «обязательный блок выполнен»
DEFAULT_CHECKLIST_ITEMS += [
    {
        "id": "license",
        "title": "Лицензия",
        "desc": "Предоставление лицензии клиенту",
        "icon": "📜",
        "mandatory": False,
        "group": "individual",
    },
]
MANDATORY_CHECKLIST_IDS = [it["id"] for it in DEFAULT_CHECKLIST_ITEMS if it.get("mandatory")]
ALL_CHECKLIST_IDS = [it["id"] for it in DEFAULT_CHECKLIST_ITEMS]


class Checklists(JsonStore):
    """Per-chat checklist of mandatory guarantees and lead control.
    Key: "{profile_id}:{chat_id}" -> dict with 'checked' item IDs.
    """

    def __init__(self) -> None:
        super().__init__("checklists.json", {})

    def get_checked(self, pid: int, chat_id: int) -> list[str]:
        val = self.data.get(f"{pid}:{chat_id}")
        if isinstance(val, dict):
            return list(val.get("checked") or [])
        if isinstance(val, list):
            return list(val)
        return []

    def mandatory_progress(self, pid: int, chat_id: int) -> tuple[int, int]:
        """Return `(mandatory_completed, mandatory_total)` for the mandatory guarantee items (screens, passport)."""
        checked = set(self.get_checked(pid, chat_id))
        done_cnt = sum(1 for item_id in MANDATORY_CHECKLIST_IDS if item_id in checked)
        return done_cnt, len(MANDATORY_CHECKLIST_IDS)

    def mandatory_state(self, pid: int, chat_id: int) -> str:
        """Return `'green'` when 2/2 mandatory items are checked, `'yellow'` when 1/2, and `'red'` when 0/2."""
        done_cnt, total_cnt = self.mandatory_progress(pid, chat_id)
        if total_cnt > 0 and done_cnt >= total_cnt:
            return "green"
        if done_cnt > 0:
            return "yellow"
        return "red"

    def is_done(self, pid: int, chat_id: int) -> bool:
        """True if the mandatory 1st block (screens, passport) is fully completed. License is secondary."""
        done_cnt, total_cnt = self.mandatory_progress(pid, chat_id)
        return bool(total_cnt > 0 and done_cnt >= total_cnt)

    def is_all_done(self, pid: int, chat_id: int) -> bool:
        """True if ALL items (mandatory + individual) are completed."""
        checked = set(self.get_checked(pid, chat_id))
        return bool(checked and all(item_id in checked for item_id in ALL_CHECKLIST_IDS))

    def get_status(self, pid: int, chat_id: int) -> dict:
        checked_set = set(self.get_checked(pid, chat_id))
        items = []
        for it in DEFAULT_CHECKLIST_ITEMS:
            items.append({
                "id": it["id"],
                "title": it["title"],
                "desc": it["desc"],
                "icon": it.get("icon", ""),
                "mandatory": bool(it.get("mandatory", False)),
                "group": it.get("group", "mandatory" if it.get("mandatory") else "individual"),
                "checked": it["id"] in checked_set,
            })
        mandatory_items = [it for it in items if it["mandatory"]]
        mandatory_completed = sum(1 for it in mandatory_items if it["checked"])
        mandatory_total = len(mandatory_items)
        mandatory_done = (mandatory_total > 0 and mandatory_completed == mandatory_total)
        mandatory_state = "green" if mandatory_done else ("yellow" if mandatory_completed > 0 else "red")

        completed = sum(1 for it in items if it["checked"])
        total = len(items)
        return {
            "p": pid,
            "c": chat_id,
            "items": items,
            "mandatory_completed": mandatory_completed,
            "mandatory_total": mandatory_total,
            "mandatory_done": mandatory_done,
            "mandatory_state": mandatory_state,
            "completed": completed,
            "total": total,
            "done": mandatory_done and (completed == total),
        }


    def toggle(self, pid: int, chat_id: int, item_id: str) -> dict:
        key = f"{pid}:{chat_id}"
        checked = set(self.get_checked(pid, chat_id))
        if item_id in checked:
            checked.remove(item_id)
        else:
            if item_id in ALL_CHECKLIST_IDS:
                checked.add(item_id)
        if checked:
            self.data[key] = {"checked": sorted(checked), "updated": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save()
        return self.get_status(pid, chat_id)

    def set_all(self, pid: int, chat_id: int, done: bool = True) -> dict:
        key = f"{pid}:{chat_id}"
        if done:
            self.data[key] = {"checked": list(ALL_CHECKLIST_IDS), "updated": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save()
        return self.get_status(pid, chat_id)

    def set_item(self, pid: int, chat_id: int, item_id: str, state: bool) -> dict:
        key = f"{pid}:{chat_id}"
        checked = set(self.get_checked(pid, chat_id))
        if state:
            if item_id in ALL_CHECKLIST_IDS:
                checked.add(item_id)
        else:
            checked.discard(item_id)
        if checked:
            self.data[key] = {"checked": sorted(checked), "updated": int(time.time() * 1000)}
        else:
            self.data.pop(key, None)
        self.save()
        return self.get_status(pid, chat_id)

    def delete(self, pid: int, chat_id: int) -> None:
        key = f"{pid}:{chat_id}"
        if key in self.data:
            self.data.pop(key, None)
            self.save()


class Blocks(JsonStore):
    """Clients a message could NOT be sent to — the practical «они вас заблокировали» list. Key «pid:uid».

    A send that MAX rejects is the one reliable, protocol-independent block signal we have (you only find out a
    client blocked you when you try to write). Each entry keeps first/last time, a running count and the last
    error text so a one-off network blip (count 1) reads differently from a real block (repeated failures)."""

    def __init__(self) -> None:
        super().__init__("blocks.json", {})

    def record(self, pid: int, uid: int, name: str, account: str, reason: str, chat_id: int = 0,
               kind: str = "blocked") -> None:
        """`kind`: WHY the send failed — «blocked» (client blocked you), «inactive» (client long offline),
        «undelivered» (unknown). Account-wide spam restrictions do NOT belong here (see Restrictions)."""
        key = f"{pid}:{uid}"
        now = int(time.time() * 1000)
        e = self.data.get(key) or {"first": now, "count": 0}
        e.update(pid=pid, uid=uid, chat_id=chat_id or e.get("chat_id", 0), name=name or f"id {uid}",
                 account=account, reason=(reason or "").strip()[:300], kind=kind, last=now,
                 count=int(e.get("count", 0)) + 1)
        self.data[key] = e
        self.save_bg()

    def resolve(self, pid: int, uid: int) -> None:
        if self.data.pop(f"{pid}:{uid}", None) is not None:
            self.save_bg()

    def resolve_chat(self, pid: int, chat_id: int) -> None:
        """A later successful send to this chat means the client is reachable again — clear the flag."""
        gone = [k for k, e in self.data.items() if e.get("pid") == pid and e.get("chat_id") == chat_id]
        for k in gone:
            self.data.pop(k, None)
        if gone:
            self.save_bg()

    def all(self) -> list[dict]:
        return sorted(self.data.values(), key=lambda x: x.get("last", 0), reverse=True)

    def count_recent(self, pid: int, window_ms: int = 86_400_000) -> int:
        """Count genuine client blocks (kind=blocked) within the recent rolling window (default 24h)."""
        cutoff = int(time.time() * 1000) - window_ms
        return sum(1 for e in self.data.values()
                   if e.get("pid") == pid and e.get("last", 0) >= cutoff
                   and e.get("kind", "blocked") == "blocked" and not e.get("lifted_cooldown"))

    def last_block_time(self, pid: int) -> int:
        """Timestamp (epoch ms) of the most recent block on this profile."""
        blocks = [e.get("last", 0) for e in self.data.values()
                  if e.get("pid") == pid and e.get("kind", "blocked") == "blocked" and not e.get("lifted_cooldown")]
        return max(blocks) if blocks else 0

    def has_recent_block(self, pid: int, window_ms: int = 86_400_000) -> bool:
        """True if the profile received at least 1 client block within the recent window (triggers Auto-Cooldown)."""
        return self.count_recent(pid, window_ms) > 0

    def clear_on_lift(self, pid: int, lifted_at_ms: int | None = None) -> None:
        """When MAX sends «С Вашего профиля сняты ограничения», clear pre-lift cooldown/undelivered flags for this profile."""
        cutoff = int(lifted_at_ms) if lifted_at_ms is not None else int(time.time() * 1000)
        changed = False
        to_del: list[str] = []
        for k, e in list(self.data.items()):
            if not isinstance(e, dict) or e.get("pid") != pid:
                continue
            last_t = int(e.get("last") or 0)
            if last_t <= cutoff + 60_000:
                if e.get("kind") in ("undelivered", None):
                    to_del.append(k)
                    changed = True
                elif not e.get("lifted_cooldown"):
                    e["lifted_cooldown"] = True
                    changed = True
        for k in to_del:
            self.data.pop(k, None)
        if changed:
            self.save()


class Restrictions(JsonStore):
    """Accounts whose MAX profile is temporarily SPAM-LIMITED («Ваш профиль временно ограничен» — сейчас вы можете
    писать и звонить только тем, кто добавил вас в контакты). This is an ACCOUNT-level state, NOT a per-client
    block: a send to ANY non-contact then fails with «Возможности профиля ограничены», until it lifts (auto after
    N days, or after «восстановление профиля»). Key = str(pid)."""

    def __init__(self) -> None:
        super().__init__("restrictions.json", {})

    def set(self, pid: int, reason: str = "", until: "int | None" = None, source: str = "send",
            at_ms: "int | None" = None) -> bool:
        now = int(time.time() * 1000)
        ts = int(at_ms) if at_ms is not None else now
        e = self.data.get(str(pid))
        if isinstance(e, dict):
            lifted_at = int(e.get("lifted_at") or 0)
            # Do not re-apply an old restriction that predates «С Вашего профиля сняты ограничения»
            if lifted_at and ts <= lifted_at:
                return False
            eff_reason = (reason or e.get("reason") or "").strip()[:400]
            eff_until = until if until is not None else e.get("until")
            if source == "message" and at_ms is not None and not e.get("cleared"):
                prev_last = int(e.get("last") or 0)
                if prev_last > ts:
                    return False
                if prev_last == ts and e.get("reason") == eff_reason and e.get("until") == eff_until:
                    return False
        else:
            e = {"since": ts, "count": 0}
        if e.get("cleared"):
            e["since"] = ts
            e.pop("cleared", None)
        elif not e.get("since") or (at_ms is not None and ts < int(e.get("since") or ts)):
            e["since"] = ts
        e.update(pid=pid, reason=(reason or e.get("reason") or "").strip()[:400],
                 until=until if until is not None else e.get("until"), source=source,
                 last=max(ts, int(e.get("last") or 0)), count=int(e.get("count", 0)) + 1)
        self.data[str(pid)] = e
        self.save()
        return True

    def clear(self, pid: int, lifted_at: "int | None" = None) -> bool:
        """Clear an account's restriction and repressive flags when restrictions are lifted.
        Returns True if the active/repressive state changed."""
        now = int(time.time() * 1000)
        ts = int(lifted_at) if lifted_at is not None else now
        e = self.data.get(str(pid))
        reps = set(self.data.get("_repressive") or [])
        was_rep = pid in reps or (isinstance(e, dict) and bool(e.get("repressive")))
        if isinstance(e, dict):
            prev_lift = int(e.get("lifted_at") or 0)
            since_t = int(e.get("since") or 0)
            has_active = bool(e.get("until") or e.get("reason")) and not e.get("cleared")
            # If this is an old archive «сняты ограничения» message that predates a NEWER restriction notice,
            # record lifted_at if newer than prev_lift, but do not wipe the newer active restriction.
            if lifted_at is not None and has_active and since_t > ts and e.get("source") == "message":
                if ts > prev_lift:
                    e["lifted_at"] = ts
                    self.save()
                return False
            changed = has_active or was_rep or (ts > prev_lift)
            e.pop("until", None)
            e.pop("reason", None)
            e["cleared"] = True
            e["repressive"] = False
            e["lifted_at"] = max(prev_lift, ts)
            self.data[str(pid)] = e
        else:
            changed = was_rep
            self.data[str(pid)] = {"pid": pid, "cleared": True, "repressive": False, "lifted_at": ts}
        if pid in reps:
            reps.discard(pid)
            self.data["_repressive"] = list(reps)
        if changed:
            self.save()
        return changed

    def lift(self, pid: int, at_ms: "int | None" = None) -> bool:
        return self.clear(pid, lifted_at=at_ms)

    def is_lifted(self, pid: int) -> bool:
        if self.get(pid) is not None:
            return False
        e = self.data.get(str(pid))
        return isinstance(e, dict) and bool(e.get("cleared") or e.get("lifted_at"))

    def lifted_at(self, pid: int) -> int:
        e = self.data.get(str(pid))
        return int(e.get("lifted_at") or 0) if isinstance(e, dict) else 0

    def get(self, pid: int) -> "dict | None":
        e = self.data.get(str(pid))
        if not isinstance(e, dict):
            return None
        if e.get("until") and e["until"] < int(time.time() * 1000):
            return None  # active restriction window has passed
        if e.get("cleared") and not e.get("until"):
            return None
        return e if (e.get("until") or e.get("reason")) else None

    def active(self) -> dict:
        """pid -> entry, excluding ones whose `until` has already passed."""
        now = int(time.time() * 1000)
        out = {}
        for k, v in self.data.items():
            if k == "_repressive" or not isinstance(v, dict):
                continue
            if v.get("cleared") and not v.get("until"):
                continue
            if v.get("until") and v["until"] < now:
                continue
            if v.get("until") or v.get("reason"):
                out[int(v.get("pid", k))] = v
        return out

    all = active

    def is_repressive(self, pid: int) -> bool:
        """True if the account was manually placed in the repressive 10 msg/h cap (never stuck after restrictions lift)."""
        e = self.data.get(str(pid))
        if isinstance(e, dict) and e.get("cleared") and not e.get("manual_repressive"):
            return False
        reps = self.data.get("_repressive") or []
        if pid in reps:
            return True
        if isinstance(e, dict) and e.get("repressive"):
            return True
        return False

    def mark_repressive(self, pid: int, val: bool = True) -> None:
        """Mark or unmark an account in repressive tier."""
        reps = set(self.data.get("_repressive") or [])
        if val:
            reps.add(pid)
        else:
            reps.discard(pid)
        self.data["_repressive"] = list(reps)
        e = self.data.get(str(pid))
        if isinstance(e, dict):
            e["repressive"] = val
            e["manual_repressive"] = bool(val)
        elif val:
            self.data[str(pid)] = {"pid": pid, "repressive": True, "manual_repressive": True}
        self.save()


class AuthorizedIps(JsonStore):
    """IP addresses authorized with the WebApp password.
    Key: IP string -> {"time": ms, "expires": sec_epoch}
    Wiped when the admin updates or resets the password.
    """

    def __init__(self, path: str | Path = "auth_ips.json") -> None:
        super().__init__(path, {})

    def is_authorized(self, ip: str) -> bool:
        if not ip:
            return False
        rec = self.data.get(ip)
        if not isinstance(rec, dict):
            return False
        exp = rec.get("expires") or 0
        if exp < time.time():
            self.data.pop(ip, None)
            self.save()
            return False
        return True

    def authorize(self, ip: str, days: int = 30) -> None:
        if not ip:
            return
        now = time.time()
        self.data[ip] = {
            "time": int(now * 1000),
            "expires": now + days * 86400,
        }
        self.save()

    def deauthorize(self, ip: str) -> bool:
        if self.data.pop(ip, None) is not None:
            self.save()
            return True
        return False

    def clear_all(self) -> None:
        if self.data:
            self.data.clear()
            self.save()

    def all_ips(self) -> list[str]:
        return list(self.data.keys())


class DeletedChats(JsonStore):
    """Persistent tombstones for deleted chats and blocked leads so eventual-consistency MAX chat_list pages
    or high-density incremental list caches never resurrect deleted/blocked dialogs into «Ждут» or «Все чаты».
    An unblocked chat automatically unhides if a genuinely newer message arrives after `deleted_at_ms`."""

    def __init__(self, path: str | Path = "deleted_chats.json") -> None:
        super().__init__(path, {"chats": {}, "blocked": {}})
        if not isinstance(self.data, dict):
            self.data = {"chats": {}, "blocked": {}}
        if not isinstance(self.data.get("chats"), dict):
            self.data["chats"] = {}
        if not isinstance(self.data.get("blocked"), dict):
            self.data["blocked"] = {}

    def _chats_map(self) -> dict[str, int]:
        m = self.data.get("chats")
        if not isinstance(m, dict):
            m = self.data["chats"] = {}
        return m

    def _blocked_map(self) -> dict[str, int]:
        m = self.data.get("blocked")
        if not isinstance(m, dict):
            m = self.data["blocked"] = {}
        return m

    def mark_chat_deleted(self, pid: int, chat_id: int, ts_ms: int | None = None) -> int:
        ts = int(ts_ms if ts_ms is not None else time.time() * 1000)
        chats = self._chats_map()
        chats[f"{int(pid)}:{int(chat_id)}"] = ts
        if len(chats) > 25000:
            oldest = sorted(chats.items(), key=lambda kv: int(kv[1] or 0))[:5000]
            for k, _ in oldest:
                chats.pop(k, None)
        self.save_bg()
        return ts

    def unmark_chat_deleted(self, pid: int, chat_id: int) -> bool:
        if self._chats_map().pop(f"{int(pid)}:{int(chat_id)}", None) is not None:
            self.save_bg()
            return True
        return False

    def chat_deleted_at(self, pid: int, chat_id: int) -> int | None:
        val = self._chats_map().get(f"{int(pid)}:{int(chat_id)}")
        return int(val) if val is not None else None

    def mark_peer_blocked(self, pid: int, user_id: int, ts_ms: int | None = None) -> int:
        ts = int(ts_ms if ts_ms is not None else time.time() * 1000)
        blocked = self._blocked_map()
        blocked[f"{int(pid)}:{int(user_id)}"] = ts
        if len(blocked) > 25000:
            oldest = sorted(blocked.items(), key=lambda kv: int(kv[1] or 0))[:5000]
            for k, _ in oldest:
                blocked.pop(k, None)
        self.save_bg()
        return ts

    def unmark_peer_blocked(self, pid: int, user_id: int) -> bool:
        if self._blocked_map().pop(f"{int(pid)}:{int(user_id)}", None) is not None:
            self.save_bg()
            return True
        return False

    def is_peer_blocked(self, pid: int, user_id: int) -> bool:
        return f"{int(pid)}:{int(user_id)}" in self._blocked_map()




