"""Telethon MTProto live account client implementing the full MaxTab interface for TG-Desktop Bridge."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

from telethon import TelegramClient, events, functions, types, utils
from telethon.network.connection.tcpmtproxy import ConnectionTcpMTProxyRandomizedIntermediate

from maxtg import perf, vault
from maxtg.dolphin import parse_proxy_spec, sessions_dir, telethon_proxy_tuple
from maxtg.paths import data_dir

logger = logging.getLogger(__name__)

RESTRICTION_INPUT = "restriction_input"
_DIAG_ON = False


def diag_on(val: bool | None = None) -> bool:
    global _DIAG_ON
    if val is not None:
        _DIAG_ON = bool(val)
    return _DIAG_ON


class MaxError(RuntimeError):
    def __init__(self, error: str = "tg_error", message: str = "", title: str = "") -> None:
        super().__init__(message or error)
        self.error = error
        self.message = message or error
        self.title = title


class TooBig(MaxError):
    pass


class NoMaxTab(MaxError):
    pass


def shown_in_app(chat_type: Any, owner: Any, me_id: Any, *, chat_id: Any = None) -> bool:
    """Only human personal dialogs and groups where this account can write (`owner == me_id`) are shown.
    All bots (`BOT`) and all broadcast channels (`CHANNEL`) are hidden."""
    ct = str(getattr(chat_type, "value", chat_type) or "").strip().upper()
    if ct in ("BOT", "CHANNEL"):
        return False
    is_group = ct in ("CHAT", "GROUP", "SUPERGROUP")
    if not is_group and chat_id is not None and ct not in ("DIALOG", "PRIVATE"):
        try:
            is_group = int(chat_id) < 0
        except (TypeError, ValueError):
            is_group = False
    if is_group:
        try:
            owner_i, me_i = int(owner or 0), int(me_id or 0)
        except (TypeError, ValueError):
            return False
        return owner_i > 0 and me_i > 0 and owner_i == me_i
    return True


def _meta_file() -> Path:
    return data_dir() / "tg_accounts_meta.json"


def save_tg_account_meta(pid: int, patch: dict[str, Any]) -> None:
    mf = _meta_file()
    mf.parent.mkdir(parents=True, exist_ok=True)
    cur: dict[str, Any] = {}
    if mf.is_file():
        with contextlib.suppress(Exception):
            cur = json.loads(mf.read_text(encoding="utf-8")) or {}
    entry = dict(cur.get(str(int(pid))) or {})
    entry.update({k: v for k, v in patch.items() if v is not None})
    cur[str(int(pid))] = entry
    tmp = mf.with_suffix(".tmp")
    tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(mf)


def load_tg_account_meta(pid: int) -> dict[str, Any]:
    mf = _meta_file()
    if not mf.is_file():
        return {}
    with contextlib.suppress(Exception):
        d = json.loads(mf.read_text(encoding="utf-8")) or {}
        return dict(d.get(str(int(pid))) or {})
    return {}


@dataclass
class UserObj:
    id: int
    name: str
    first_name: str = ""
    last_name: str = ""
    username: str = ""
    phone: str = ""
    description: str = ""
    base_url: str | None = None
    base_raw_url: str | None = None
    is_bot: bool = False
    names: list[dict[str, str]] = field(default_factory=list)


def _is_bot_entity(u: Any) -> bool:
    if bool(getattr(u, "bot", False)) or bool(getattr(u, "is_bot", False)):
        return True
    un = str(getattr(u, "username", "") or "").strip().lstrip("@").lower()
    return bool(un and un.endswith("bot"))


def _is_ban_active(rights: Any, *, is_default: bool = False) -> bool:
    if rights is None:
        return False
    blocked = bool(
        getattr(rights, "view_messages", False)
        or getattr(rights, "send_messages", False)
        or getattr(rights, "send_plain", False)
    )
    if not blocked:
        return False
    if not is_default:
        until_dt = getattr(rights, "until_date", None)
        if until_dt is not None and hasattr(until_dt, "timestamp"):
            try:
                ts = float(until_dt.timestamp())
                # 0 / <=86400 or >=2147483000 means permanent in Telegram MTProto; finite past timestamp means expired
                if 86_400.0 < ts < 2_147_483_000.0 and ts <= time.time():
                    return False
            except Exception:
                pass
    return True


def _can_write_in_group(ent: Any) -> bool:
    """True if `ent` is a Telegram group/supergroup where this account is allowed to send messages."""
    if ent is None or isinstance(ent, (types.ChatEmpty, types.ChatForbidden, types.ChannelForbidden)):
        return False
    if isinstance(ent, types.Channel) and getattr(ent, "broadcast", False):
        return False
    if getattr(ent, "left", False) or getattr(ent, "deactivated", False):
        return False
    if getattr(ent, "migrated_to", None) is not None:
        return False
    is_creator = bool(getattr(ent, "creator", False))
    admin_rights = getattr(ent, "admin_rights", None)
    if is_creator or admin_rights is not None:
        return True
    if getattr(ent, "gigagroup", False):
        return False
    if _is_ban_active(getattr(ent, "banned_rights", None), is_default=False):
        return False
    if _is_ban_active(getattr(ent, "default_banned_rights", None), is_default=True):
        return False
    return True


def _extract_reaction_info(reacts: Any) -> dict[str, Any] | None:
    if not reacts or not getattr(reacts, "results", None):
        return None
    counters: list[dict[str, Any]] = []
    your_r: str | None = None
    for rc in reacts.results:
        r_obj = getattr(rc, "reaction", None)
        em = getattr(r_obj, "emoticon", None)
        if not em and getattr(r_obj, "document_id", None):
            em = "⭐"
        if em:
            cnt = int(getattr(rc, "count", 1) or 1)
            counters.append({"reaction": em, "count": cnt})
            if getattr(rc, "chosen_order", None) is not None:
                your_r = em
    if not counters:
        return None
    return {
        "counters": counters,
        "yourReaction": your_r,
        "totalCount": sum(c["count"] for c in counters),
    }


def _entity_to_user_obj(u: Any) -> UserObj:
    uid = int(getattr(u, "id", 0) or 0)
    fn = str(getattr(u, "first_name", "") or "").strip()
    ln = str(getattr(u, "last_name", "") or "").strip()
    un = str(getattr(u, "username", "") or "").strip()
    ph = str(getattr(u, "phone", "") or "").strip().lstrip("+")
    full = f"{fn} {ln}".strip() or (f"@{un}" if un else f"id {uid}")
    has_photo = getattr(u, "photo", None) is not None and not isinstance(
        getattr(u, "photo", None), types.UserProfilePhotoEmpty
    )
    ava = f"tgavatar://{uid}" if has_photo else None
    return UserObj(
        id=uid,
        name=full,
        first_name=fn,
        last_name=ln,
        username=un,
        phone=ph,
        description=f"@{un}" if un else "",
        base_url=ava,
        base_raw_url=ava,
        is_bot=_is_bot_entity(u),
        names=[{"name": full, "firstName": fn, "lastName": ln, "type": "TG"}],
    )


def _tg_entities_to_elements(entities: list[Any] | None) -> list[dict[str, Any]]:
    if not entities:
        return []
    out: list[dict[str, Any]] = []
    mapping = {
        types.MessageEntityBold: "STRONG",
        types.MessageEntityItalic: "EMPHASIZED",
        types.MessageEntityUnderline: "UNDERLINE",
        types.MessageEntityStrike: "STRIKETHROUGH",
        types.MessageEntityCode: "MONOSPACE",
        types.MessageEntityPre: "MONOSPACE",
        types.MessageEntitySpoiler: "SPOILER",
        types.MessageEntityBlockquote: "QUOTE",
    }
    for e in entities:
        off = int(getattr(e, "offset", 0) or 0)
        ln = int(getattr(e, "length", 0) or 0)
        if ln <= 0:
            continue
        if isinstance(e, types.MessageEntityTextUrl):
            out.append({"type": "LINK", "from": off, "length": ln, "attributes": {"url": str(e.url or "")}})
            continue
        for cls, ename in mapping.items():
            if isinstance(e, cls):
                out.append({"type": ename, "from": off, "length": ln})
                break
    return out


def _elements_to_tg_entities(elements: list[dict[str, Any]] | None) -> list[Any] | None:
    if not elements:
        return None
    out: list[Any] = []
    for el in elements:
        if not isinstance(el, dict):
            continue
        t = str(el.get("type") or "").upper()
        off = int(el.get("from") or el.get("offset") or 0)
        ln = int(el.get("length") or 0)
        if ln <= 0:
            continue
        if t in ("STRONG", "BOLD", "B"):
            out.append(types.MessageEntityBold(offset=off, length=ln))
        elif t in ("EMPHASIZED", "ITALIC", "I"):
            out.append(types.MessageEntityItalic(offset=off, length=ln))
        elif t in ("UNDERLINE", "U"):
            out.append(types.MessageEntityUnderline(offset=off, length=ln))
        elif t in ("STRIKETHROUGH", "STRIKE", "S"):
            out.append(types.MessageEntityStrike(offset=off, length=ln))
        elif t in ("MONOSPACE", "CODE", "PRE"):
            out.append(types.MessageEntityCode(offset=off, length=ln))
        elif t == "SPOILER":
            out.append(types.MessageEntitySpoiler(offset=off, length=ln))
        elif t == "QUOTE":
            out.append(types.MessageEntityBlockquote(offset=off, length=ln))
        elif t == "LINK":
            url = str((el.get("attributes") or {}).get("url") or el.get("url") or "").strip()
            if url:
                out.append(types.MessageEntityTextUrl(offset=off, length=ln, url=url))
    return out or None


def _wrap_domain_message(chat_id: int, msg_dict: dict[str, Any]) -> Any:
    """Lightweight domain message object expected by Relay.on_max_message."""
    atts = []
    for a in msg_dict.get("attaches") or []:
        t_str = str(a.get("_type") or "FILE")
        atts.append(
            SimpleNamespace(
                type=SimpleNamespace(value=t_str),
                base_url=a.get("baseUrl") or a.get("url") or "",
                url=a.get("url") or a.get("baseUrl") or "",
                duration=a.get("duration") or 0,
                video_id=a.get("videoId") if a.get("videoId") is not None else 0,
                video_type=a.get("videoType") or 0,
                file_id=a.get("fileId") if a.get("fileId") is not None else 0,
                size=int(a.get("size") or 0),
                name=str(a.get("name") or "file"),
            )
        )
    lnk = None
    raw_link = msg_dict.get("link")
    if isinstance(raw_link, dict) and raw_link.get("type"):
        im = raw_link.get("message") or {}
        inner_atts = []
        for ia in im.get("attaches") or []:
            inner_atts.append(
                SimpleNamespace(
                    type=SimpleNamespace(value=str(ia.get("_type") or "FILE")),
                    base_url=ia.get("baseUrl") or ia.get("url") or "",
                    url=ia.get("url") or ia.get("baseUrl") or "",
                    duration=ia.get("duration") or 0,
                    video_id=ia.get("videoId") or 0,
                    video_type=ia.get("videoType") or 0,
                    file_id=ia.get("fileId") or 0,
                    size=int(ia.get("size") or 0),
                    name=str(ia.get("name") or "file"),
                )
            )
        lnk = SimpleNamespace(
            type=SimpleNamespace(value=str(raw_link["type"])),
            chat_id=raw_link.get("chatId"),
            chatId=raw_link.get("chatId"),
            message=SimpleNamespace(
                id=im.get("id"),
                sender=im.get("sender"),
                text=im.get("text") or "",
                attaches=inner_atts,
            ),
        )
    return SimpleNamespace(
        chat_id=int(chat_id),
        id=int(msg_dict["id"]),
        sender=msg_dict.get("sender"),
        time=int(msg_dict.get("time") or int(time.time() * 1000)),
        text=msg_dict.get("text") or "",
        status=msg_dict.get("status"),
        type=msg_dict.get("type") or "USER",
        attaches=atts,
        link=lnk,
    )


class _TypingHold:
    def __init__(self, client: TelegramClient, chat_id: int, action: Any, pause_s: float) -> None:
        self._client = client
        self._chat_id = chat_id
        self._action = action
        self._pause_s = min(max(0.0, float(pause_s or 0.0)), 3.5)
        self._t0 = 0.0

    async def __aenter__(self):
        self._t0 = time.monotonic()
        if self._action is not None:
            with contextlib.suppress(Exception):
                await self._client(functions.messages.SetTypingRequest(peer=self._chat_id, action=self._action))

        async def _wait() -> None:
            rem = self._pause_s - (time.monotonic() - self._t0)
            if rem > 0:
                await asyncio.sleep(rem)

        return _wait

    async def __aexit__(self, *_exc) -> None:
        return None


def make_telethon_client(
    session_path: str | Path,
    proxy_raw: str | dict | None = None,
    *,
    api_id: int | str | None = None,
    api_hash: str | None = None,
) -> TelegramClient:
    from maxtg.tdata import TDESKTOP_API_HASH, TDESKTOP_API_ID

    eff_api_id = int(api_id) if api_id else int(TDESKTOP_API_ID)
    eff_api_hash = str(api_hash).strip() if api_hash else str(TDESKTOP_API_HASH)
    pspec = parse_proxy_spec(proxy_raw) if isinstance(proxy_raw, str) else proxy_raw
    ptuple = telethon_proxy_tuple(pspec)
    kwargs: dict[str, Any] = {
        "device_model": "Desktop",
        "system_version": "Windows 10 x64",
        "app_version": "5.12.3 x64",
        "lang_code": "ru",
        "system_lang_code": "ru-RU",
    }
    if pspec and pspec.get("type") == "mtproto" and ptuple:
        kwargs["connection"] = ConnectionTcpMTProxyRandomizedIntermediate
        kwargs["proxy"] = ptuple
    elif ptuple:
        kwargs["proxy"] = ptuple
    return TelegramClient(str(session_path), eff_api_id, eff_api_hash, **kwargs)


class MaxTab:
    """Live Telethon MTProto account tab compatible with Relay, ArchiveSync, and MiniApp."""

    def __init__(
        self,
        profile_id: int | None = None,
        client_or_session: "TelegramClient | Path | str | None" = None,
        proxy_spec: str | None = None,
        *,
        pid: int | None = None,
        session_path: "Path | str | None" = None,
        proxy_str: str = "",
        default_name: str = "",
        folder: str | None = None,
        api_id: int | str | None = None,
        api_hash: str | None = None,
    ) -> None:
        eff_pid = profile_id if profile_id is not None else pid
        if eff_pid is None:
            raise ValueError("profile_id or pid is required")
        self.profile_id = int(eff_pid)
        self.pid = self.profile_id
        eff_proxy = str(proxy_spec if proxy_spec is not None else proxy_str or "")
        self.proxy_str = eff_proxy
        self.proxy_spec = eff_proxy
        if session_path is not None and not hasattr(client_or_session, "connect"):
            client_or_session = session_path
        if isinstance(client_or_session, (str, Path)):
            sp_str = str(client_or_session)
            if sp_str.endswith(".session"):
                sp_str = sp_str[:-8]
            if api_id or api_hash:
                self.client = make_telethon_client(sp_str, eff_proxy, api_id=api_id, api_hash=api_hash)
            else:
                self.client = make_telethon_client(sp_str, eff_proxy)
        else:
            self.client = client_or_session
        self.me_id: int | None = None
        self._me: Any = None
        self._me_phone_str: str = ""
        self.native_name: str = default_name or f"TG {profile_id}"
        self.username: str = ""
        self.folder: str | None = folder
        self._custom_alias: str | None = vault.get_profile_alias(self.profile_id)
        self._chats: dict[int, SimpleNamespace] = {}
        self._raw_chats: dict[int, dict[str, Any]] = {}
        self._users: dict[int, UserObj] = {}
        self._marks: dict[int, int] = {}
        self._read_by_others: dict[int, int] = {}
        self._presences: dict[int, dict[str, Any]] = {}
        self._chat_meta_ver: dict[int, int] = {}
        self._own_neg_cids: set[int] = set()
        self._foreign_neg_cids: set[int] = set()
        self._probed_neg_cids: set[int] = set()
        self._foreign_group_titles: dict[int, str] = {}
        self._reload_lock = asyncio.Lock()
        self._stage = "online"
        self._drop = False
        self.restricted = False
        self.repressive = False
        self.account_status = "ACTIVE"
        self._cached_invite_link: str | None = None
        self._on_message_cbs: list[Callable] = []
        self._on_frame_cbs: list[Callable] = []
        self._avatar_cache: OrderedDict[str, bytes] = OrderedDict()
        self._media_cache: OrderedDict[str, bytes] = OrderedDict()
        self._msg_obj_cache: OrderedDict[tuple[int, int], Any] = OrderedDict()
        self._latencies_ms: list[float] = []

    @property
    def alive(self) -> bool:
        try:
            return bool(self.client and self.client.is_connected() and self.me_id)
        except Exception:
            return False

    @property
    def me_username(self) -> str:
        return self.username

    @property
    def me_phone_cached(self) -> str:
        return f"+{self._me_phone_str}" if self._me_phone_str else ""

    async def me_phone(self) -> str:
        return self.me_phone_cached

    @property
    def name(self) -> str:
        alias = vault.get_profile_alias(self.profile_id)
        if alias:
            return alias
        if self.username and f"@{self.username}" not in self.native_name:
            return f"{self.native_name} (@{self.username})"
        return self.native_name

    @name.setter
    def name(self, val: str) -> None:
        self.native_name = val

    def add_on_message(self, cb: Callable) -> None:
        if cb not in self._on_message_cbs:
            self._on_message_cbs.append(cb)

    def on_message(self, cb: Callable) -> None:
        self.add_on_message(cb)

    def add_on_frame(self, cb: Callable) -> None:
        if cb not in self._on_frame_cbs:
            self._on_frame_cbs.append(cb)

    def on_frame(self, cb: Callable) -> None:
        self.add_on_frame(cb)

    async def start(self) -> None:
        t0 = time.perf_counter()
        if not self.client.is_connected():
            await self.client.connect()
        if not await self.client.is_user_authorized():
            raise MaxError("auth.required", "Сессия Telegram не авторизована — переподключите аккаунт")
        me = await self.client.get_me()
        self._me = me
        self._record_latency((time.perf_counter() - t0) * 1000.0)
        self.me_id = int(me.id)
        fn = str(getattr(me, "first_name", "") or "").strip()
        ln = str(getattr(me, "last_name", "") or "").strip()
        self.username = str(getattr(me, "username", "") or "").strip()
        self._me_phone_str = str(getattr(me, "phone", "") or "").strip().lstrip("+")
        base_native = f"{fn} {ln}".strip() or (f"@{self.username}" if self.username else f"TG {self.me_id}")
        self.native_name = f"{base_native} (@{self.username})" if (self.username and f"@{self.username}" not in base_native) else base_native
        self._users[self.me_id] = _entity_to_user_obj(me)
        save_tg_account_meta(
            self.profile_id,
            {
                "native_name": self.native_name,
                "username": self.username,
                "phone": self.me_phone_cached,
                "proxy": self.proxy_str or vault.get_profile_proxy(self.profile_id) or "",
            },
        )
        self._install_handlers()

    def _record_latency(self, ms: float) -> None:
        self._latencies_ms.append(ms)
        if len(self._latencies_ms) > 60:
            del self._latencies_ms[:-60]

    def tab_metrics(self) -> dict[str, Any]:
        lats = sorted(self._latencies_ms)
        p50 = lats[len(lats) // 2] if lats else 0.0
        p95 = lats[int(len(lats) * 0.95)] if lats else 0.0
        return {"ping_ms": round(p50, 1), "p95_ms": round(p95, 1), "max_ms": round(lats[-1], 1) if lats else 0.0, "heap_mb": 0.0}

    def dialog_id(self, peer_id: int) -> int:
        return int(peer_id)

    def _emit_frame(self, opcode: int, payload: dict[str, Any]) -> None:
        frame = {"opcode": opcode, "payload": payload}
        for cb in list(self._on_frame_cbs):
            try:
                try:
                    res = cb(frame)
                except TypeError:
                    res = cb(opcode, payload)
                if asyncio.iscoroutine(res):
                    asyncio.create_task(res)
            except Exception:
                logger.debug("on_frame callback error", exc_info=True)

    def _install_handlers(self) -> None:
        if getattr(self, "_handlers_installed", False):
            return
        self._handlers_installed = True

        def _is_hidden_cached_chat(cid_chk: int) -> bool:
            c_obj = self._chats.get(cid_chk)
            if c_obj is not None:
                return not shown_in_app(c_obj.type, c_obj.owner, self.me_id, chat_id=cid_chk)
            if cid_chk > 0:
                u_obj = self._users.get(cid_chk)
                if u_obj is not None and u_obj.is_bot:
                    return True
            return False

        async def _on_new(event: events.NewMessage.Event) -> None:
            try:
                m = event.message
                if not m:
                    return
                cid = int(event.chat_id or 0)
                if cid == 0:
                    return
                sender_ent = await event.get_sender()
                if isinstance(sender_ent, types.User) or hasattr(sender_ent, "first_name"):
                    self._users[int(sender_ent.id)] = _entity_to_user_obj(sender_ent)
                chat_ent = await event.get_chat()
                if chat_ent is not None:
                    rc = self._cache_entity_chat(cid, chat_ent, last_msg=m)
                    if not shown_in_app(rc.get("type"), rc.get("owner"), self.me_id, chat_id=cid):
                        return
                elif _is_hidden_cached_chat(cid):
                    return
                raw = self._serialize_tg_message(cid, m)
                self._emit_frame(128, {"chatId": cid, "message": raw})
                if not getattr(m, "out", False):
                    dom_msg = _wrap_domain_message(cid, raw)
                    for cb in list(self._on_message_cbs):
                        res = cb(dom_msg)
                        if asyncio.iscoroutine(res):
                            await res
            except Exception:
                logger.debug("NewMessage handler error", exc_info=True)

        async def _on_edit(event: events.MessageEdited.Event) -> None:
            try:
                m = event.message
                cid = int(event.chat_id or 0)
                if not m or not cid:
                    return
                chat_ent = await event.get_chat()
                if chat_ent is not None:
                    rc = self._cache_entity_chat(cid, chat_ent)
                    if not shown_in_app(rc.get("type"), rc.get("owner"), self.me_id, chat_id=cid):
                        return
                elif _is_hidden_cached_chat(cid):
                    return
                raw = self._serialize_tg_message(cid, m, status="EDITED")
                self._emit_frame(128, {"chatId": cid, "message": raw})
            except Exception:
                logger.debug("MessageEdited handler error", exc_info=True)

        async def _on_del(event: events.MessageDeleted.Event) -> None:
            try:
                cid = int(event.chat_id or 0)
                if cid and _is_hidden_cached_chat(cid):
                    return
                mids = [int(x) for x in (event.deleted_ids or []) if x]
                if mids:
                    for mid in mids:
                        self._msg_obj_cache.pop((cid, mid), None)
                    self._emit_frame(142, {"chatId": cid, "messageIds": mids})
            except Exception:
                logger.debug("MessageDeleted handler error", exc_info=True)

        async def _on_read(event: events.MessageRead.Event) -> None:
            try:
                cid = int(event.chat_id or 0)
                if not cid or _is_hidden_cached_chat(cid):
                    return
                now_ms = int(time.time() * 1000)
                if event.inbox:
                    self._marks[cid] = now_ms
                else:
                    self._read_by_others[cid] = now_ms
                self._emit_frame(130, {"chatId": cid, "mark": now_ms, "maxId": getattr(event, "max_id", 0), "inbox": bool(event.inbox)})
            except Exception:
                pass

        async def _on_user_upd(event: events.UserUpdate.Event) -> None:
            try:
                uid = int(event.user_id or 0)
                if uid <= 0 or _is_hidden_cached_chat(uid):
                    return
                if getattr(event, "typing", False) or getattr(event, "uploading", False) or getattr(event, "recording", False):
                    self._emit_frame(129, {"chatId": uid, "userId": uid})
                st = getattr(event, "status", None)
                if isinstance(st, types.UserStatusOnline):
                    self._presences[uid] = {"seen": int(time.time()), "on": True}
                elif isinstance(st, types.UserStatusOffline) and getattr(st, "was_online", None):
                    self._presences[uid] = {"seen": int(st.was_online.timestamp()), "on": False}
            except Exception:
                pass

        async def _on_raw_reactions(update: Any) -> None:
            try:
                if not isinstance(update, types.UpdateMessageReactions):
                    return
                peer = getattr(update, "peer", None)
                mid = int(getattr(update, "msg_id", 0) or 0)
                if peer is None or mid <= 0:
                    return
                cid = int(utils.get_peer_id(peer))
                if _is_hidden_cached_chat(cid):
                    return
                rinfo = _extract_reaction_info(getattr(update, "reactions", None))
                cached_m = self._msg_obj_cache.get((cid, mid))
                if cached_m is not None:
                    with contextlib.suppress(Exception):
                        cached_m.reactions = getattr(update, "reactions", None)
                rc = self._raw_chats.get(cid)
                if isinstance(rc, dict) and isinstance(rc.get("lastMessage"), dict):
                    if int(rc["lastMessage"].get("id") or 0) == mid:
                        if rinfo:
                            rc["lastMessage"]["reactionInfo"] = rinfo
                        else:
                            rc["lastMessage"].pop("reactionInfo", None)
                self._emit_frame(155, {"chatId": cid, "messageId": mid, "reactionInfo": rinfo})
            except Exception:
                logger.debug("UpdateMessageReactions handler error", exc_info=True)

        self.client.add_event_handler(_on_new, events.NewMessage)
        self.client.add_event_handler(_on_edit, events.MessageEdited)
        self.client.add_event_handler(_on_del, events.MessageDeleted)
        self.client.add_event_handler(_on_read, events.MessageRead)
        self.client.add_event_handler(_on_user_upd, events.UserUpdate)
        with contextlib.suppress(Exception):
            self.client.add_event_handler(_on_raw_reactions, events.Raw(types=[types.UpdateMessageReactions]))

    def _cache_entity_chat(self, cid: int, ent: Any, *, last_msg: Any = None, dialog_obj: Any = None) -> dict[str, Any]:
        me = int(self.me_id or 0)
        can_write = True
        if isinstance(ent, types.User) or hasattr(ent, "first_name"):
            uobj = _entity_to_user_obj(ent)
            self._users[uobj.id] = uobj
            if uobj.is_bot:
                ctype = "BOT"
                owner = 0
                can_write = False
            else:
                ctype = "DIALOG"
                owner = me
            title = uobj.name
            ava = uobj.base_url
            st = getattr(ent, "status", None)
            if isinstance(st, types.UserStatusOnline):
                self._presences[uobj.id] = {"seen": int(time.time()), "on": True}
            elif isinstance(st, types.UserStatusOffline) and getattr(st, "was_online", None):
                self._presences[uobj.id] = {"seen": int(st.was_online.timestamp()), "on": False}
        elif isinstance(ent, types.Channel) and getattr(ent, "broadcast", False):
            ctype = "CHANNEL"
            title = str(getattr(ent, "title", "") or f"Канал {cid}")
            owner = 0
            can_write = False
            ava = f"tgavatar://{cid}" if getattr(ent, "photo", None) and not isinstance(ent.photo, types.ChatPhotoEmpty) else None
        else:
            ctype = "CHAT"
            title = str(getattr(ent, "title", "") or f"Группа {cid}")
            can_write = _can_write_in_group(ent)
            owner = me if can_write else 0
            ava = f"tgavatar://{cid}" if getattr(ent, "photo", None) and not isinstance(ent.photo, types.ChatPhotoEmpty) else None

        prev_raw = self._raw_chats.get(int(cid)) or {}
        prev_last = prev_raw.get("lastMessage") if isinstance(prev_raw, dict) else None
        unread = int(getattr(dialog_obj, "unread_count", 0) or 0) if dialog_obj is not None else int(prev_raw.get("newMessages") or 0)
        if last_msg is not None:
            last_raw = self._serialize_tg_message(cid, last_msg)
            if (
                isinstance(prev_last, dict)
                and prev_last.get("reactionInfo")
                and not last_raw.get("reactionInfo")
                and str(prev_last.get("id")) == str(last_raw.get("id"))
                and getattr(last_msg, "reactions", None) is None
            ):
                # Preserve freshly set in-memory reaction if a partial message object arrived without reactions field
                last_raw["reactionInfo"] = prev_last["reactionInfo"]
        else:
            last_raw = prev_last
        last_t = int((last_raw or {}).get("time") or 0)

        read_out_max = int(getattr(getattr(dialog_obj, "dialog", None), "read_outbox_max_id", 0) or 0)
        last_mid = int((last_raw or {}).get("id") or 0)
        other_read_ms = last_t if (read_out_max and last_mid and read_out_max >= last_mid) else self._read_by_others.get(cid, 0)
        if other_read_ms:
            self._read_by_others[cid] = other_read_ms
        my_read_ms = last_t if unread == 0 and last_t else self._marks.get(cid, 0)
        if my_read_ms:
            self._marks[cid] = my_read_ms

        parts: dict[str, int] = {str(me): my_read_ms}
        if ctype == "DIALOG" and cid > 0:
            parts[str(cid)] = other_read_ms

        raw_chat = {
            "id": int(cid),
            "type": ctype,
            "status": "ACTIVE",
            "title": title,
            "owner": owner,
            "canWrite": can_write,
            "peer": int(cid) if ctype == "DIALOG" else None,
            "participants": parts,
            "newMessages": unread,
            "lastMessage": last_raw,
            "lastEventTime": last_t,
            "modified": last_t,
            "baseIconUrl": ava,
            "pinned": bool(getattr(dialog_obj, "pinned", False)) if dialog_obj is not None else False,
        }
        self._raw_chats[int(cid)] = raw_chat
        self._chats[int(cid)] = SimpleNamespace(
            id=int(cid),
            type=ctype,
            title=title,
            owner=owner,
            can_write=can_write,
            participants=parts,
            base_icon_url=ava,
            base_raw_icon_url=ava,
        )
        return raw_chat

    def _serialize_tg_message(self, chat_id: int, m: Any, *, status: str | None = None) -> dict[str, Any]:
        mid = int(getattr(m, "id", 0) or 0)
        self._msg_obj_cache[(int(chat_id), mid)] = m
        while len(self._msg_obj_cache) > 4000:
            self._msg_obj_cache.popitem(last=False)

        dt_obj = getattr(m, "date", None)
        t_ms = int(dt_obj.timestamp() * 1000) if dt_obj else int(time.time() * 1000)
        if getattr(m, "out", False):
            sender_id = int(self.me_id or 0)
        else:
            sid = getattr(m, "sender_id", None)
            sender_id = int(sid) if sid is not None else (int(chat_id) if int(chat_id) > 0 else 0)

        text = str(getattr(m, "message", "") or "")
        elements = _tg_entities_to_elements(getattr(m, "entities", None))
        attaches: list[dict[str, Any]] = []

        if isinstance(m, types.MessageService):
            act_name = type(getattr(m, "action", None)).__name__
            attaches.append({"_type": "CONTROL", "event": act_name})
        elif getattr(m, "media", None) is not None:
            med = m.media
            idx = 0
            m_url = f"tgmedia://{int(chat_id)}/{mid}/{idx}"
            if isinstance(med, types.MessageMediaPhoto) and getattr(med, "photo", None):
                w, h = 800, 800
                for sz in getattr(med.photo, "sizes", None) or []:
                    if hasattr(sz, "w") and hasattr(sz, "h"):
                        w, h = int(sz.w), int(sz.h)
                attaches.append({"_type": "PHOTO", "photoId": mid, "baseUrl": m_url, "url": m_url, "width": w, "height": h})
            elif isinstance(med, types.MessageMediaDocument) and getattr(med, "document", None):
                doc = med.document
                fsize = int(getattr(doc, "size", 0) or 0)
                mime = str(getattr(doc, "mime_type", "") or "").lower()
                fname = "file"
                is_voice = False
                is_round = False
                is_video = False
                is_sticker = False
                dur_ms = 0
                w, h = 0, 0
                for attr in getattr(doc, "attributes", None) or []:
                    if isinstance(attr, types.DocumentAttributeFilename) and attr.file_name:
                        fname = str(attr.file_name)
                    elif isinstance(attr, types.DocumentAttributeAudio):
                        dur_ms = int(float(getattr(attr, "duration", 0) or 0) * 1000)
                        if getattr(attr, "voice", False):
                            is_voice = True
                    elif isinstance(attr, types.DocumentAttributeVideo):
                        dur_ms = int(float(getattr(attr, "duration", 0) or 0) * 1000)
                        w = int(getattr(attr, "w", 0) or 0)
                        h = int(getattr(attr, "h", 0) or 0)
                        if getattr(attr, "round_message", False):
                            is_round = True
                        else:
                            is_video = True
                    elif isinstance(attr, types.DocumentAttributeSticker):
                        is_sticker = True
                if is_sticker or mime == "image/webp" and "sticker" in fname.lower():
                    attaches.append({"_type": "STICKER", "stickerId": mid, "url": m_url, "width": w or 256, "height": h or 256})
                elif is_voice:
                    attaches.append({"_type": "AUDIO", "audioId": mid, "url": m_url, "duration": dur_ms or 1000})
                elif is_round or is_video or mime.startswith("video/"):
                    th_url = f"tgthumb://{int(chat_id)}/{mid}/{idx}" if getattr(doc, "thumbs", None) else None
                    attaches.append({
                        "_type": "VIDEO",
                        "videoId": idx,
                        "videoType": 1 if is_round else 0,
                        "duration": dur_ms,
                        "width": w or (360 if is_round else 640),
                        "height": h or (360 if is_round else 480),
                        "thumbnail": th_url,
                    })
                else:
                    if fname == "file" and mime:
                        ext = mime.split("/")[-1].split(";")[0][:8]
                        fname = f"file_{mid}.{ext}"
                    attaches.append({"_type": "FILE", "fileId": idx, "name": fname, "size": fsize, "url": m_url})

        rm = getattr(m, "reply_markup", None)
        if isinstance(rm, types.ReplyInlineMarkup) and getattr(rm, "rows", None):
            kb_rows = []
            for r_idx, row in enumerate(rm.rows):
                b_row = []
                for c_idx, btn in enumerate(getattr(row, "buttons", None) or []):
                    b_txt = str(getattr(btn, "text", "") or "")
                    b_url = getattr(btn, "url", None)
                    b_row.append({
                        "text": b_txt,
                        "type": "LINK" if b_url else "CALLBACK",
                        "url": str(b_url) if b_url else None,
                        "payload": f"{r_idx}:{c_idx}",
                    })
                if b_row:
                    kb_rows.append(b_row)
            if kb_rows:
                attaches.append({"_type": "INLINE_KEYBOARD", "callbackId": f"{mid}", "keyboard": {"buttons": kb_rows}})

        link: dict[str, Any] | None = None
        fwd = getattr(m, "fwd_from", None)
        rep = getattr(m, "reply_to", None)
        if fwd is not None:
            fwd_name = str(getattr(fwd, "from_name", "") or "").strip()
            fwd_uid = None
            fp = getattr(fwd, "from_id", None)
            if isinstance(fp, types.PeerUser):
                fwd_uid = int(fp.user_id)
                if not fwd_name and fwd_uid in self._users:
                    fwd_name = self._users[fwd_uid].name
            link = {
                "type": "FORWARD",
                "chatId": fwd_uid,
                "chatName": fwd_name,
                "message": {"id": getattr(fwd, "channel_post", None) or 0, "sender": fwd_uid, "text": "", "attaches": []},
            }
        elif rep is not None and getattr(rep, "reply_to_msg_id", None):
            rmid = int(rep.reply_to_msg_id)
            cached_rep = self._msg_obj_cache.get((int(chat_id), rmid))
            rep_txt = str(getattr(cached_rep, "message", "") or "") if cached_rep is not None else ""
            rep_sender = int(getattr(cached_rep, "sender_id", 0) or 0) if cached_rep is not None else None
            link = {
                "type": "REPLY",
                "chatId": int(chat_id),
                "message": {"id": rmid, "sender": rep_sender, "text": rep_txt, "attaches": []},
            }

        eff_status = status
        if eff_status is None and getattr(m, "edit_date", None):
            eff_status = "EDITED"

        reaction_info = _extract_reaction_info(getattr(m, "reactions", None))

        out = {
            "id": mid,
            "time": t_ms,
            "type": "USER",
            "sender": sender_id,
            "text": text,
            "elements": elements,
            "attaches": attaches,
            "link": link,
        }
        if eff_status:
            out["status"] = eff_status
        if reaction_info:
            out["reactionInfo"] = reaction_info
        return out

    # ------------------------------------------------------------------ Core MaxTab methods
    async def check(self) -> bool:
        if not self.client.is_connected():
            return False
        t0 = time.perf_counter()
        me = await self.client.get_me()
        self._record_latency((time.perf_counter() - t0) * 1000.0)
        return me is not None

    async def reload(self) -> None:
        async with self._reload_lock:
            with contextlib.suppress(Exception):
                await self.client.disconnect()
            await self.start()

    async def soft_reload(self) -> None:
        if not self.client.is_connected():
            await self.reload()

    async def goto_list(self) -> None:
        return None

    async def chat_list(self, marker: int | None = None) -> tuple[list[dict[str, Any]], int | None]:
        if marker is not None:
            return [], None
        t0 = time.perf_counter()
        dialogs = await self.client.get_dialogs(limit=250)
        self._record_latency((time.perf_counter() - t0) * 1000.0)
        out: list[dict[str, Any]] = []
        for d in dialogs:
            ent = d.entity
            if ent is None:
                continue
            cid = int(getattr(d, "id", None) or getattr(ent, "id", 0))
            raw_c = self._cache_entity_chat(cid, ent, last_msg=d.message, dialog_obj=d)
            out.append(raw_c)
        return out, None

    async def history(self, chat_id: int, before: int | None = None, count: int = 40) -> list[dict[str, Any]]:
        t0 = time.perf_counter()
        kwargs: dict[str, Any] = {"limit": max(1, min(int(count or 40), 100))}
        if before:
            import datetime as _dt
            kwargs["offset_date"] = _dt.datetime.fromtimestamp((int(before) - 1) / 1000.0, tz=_dt.timezone.utc)
        msgs = await self.client.get_messages(int(chat_id), **kwargs)
        self._record_latency((time.perf_counter() - t0) * 1000.0)
        for m in msgs:
            s_ent = getattr(m, "sender", None)
            if isinstance(s_ent, types.User):
                self._users[int(s_ent.id)] = _entity_to_user_obj(s_ent)
        ordered = list(reversed(list(msgs)))
        return [self._serialize_tg_message(int(chat_id), m) for m in ordered if m is not None]

    async def chat(self, chat_id: int) -> Any:
        cid = int(chat_id)
        if cid in self._chats:
            return self._chats[cid]
        with contextlib.suppress(Exception):
            ent = await self.client.get_entity(cid)
            self._cache_entity_chat(cid, ent)
            return self._chats.get(cid)
        return None

    async def find_chat(self, chat_id: int) -> Any:
        return await self.chat(chat_id)

    async def chats_info(self, chat_ids: list[int]) -> list[dict[str, Any]]:
        out = []
        for cid in chat_ids:
            ci = self._raw_chats.get(int(cid))
            if ci is None:
                with contextlib.suppress(Exception):
                    ent = await self.client.get_entity(int(cid))
                    ci = self._cache_entity_chat(int(cid), ent)
            if ci is not None:
                out.append(ci)
        return out

    async def user(self, user_id: int) -> UserObj | None:
        uid = int(user_id)
        if uid in self._users:
            return self._users[uid]
        with contextlib.suppress(Exception):
            ent = await self.client.get_entity(uid)
            if isinstance(ent, types.User) or hasattr(ent, "first_name"):
                uobj = _entity_to_user_obj(ent)
                self._users[uid] = uobj
                return uobj
        return None

    async def users(self, ids: list[int]) -> dict[int, UserObj]:
        res: dict[int, UserObj] = {}
        for i in ids:
            u = await self.user(int(i))
            if u is not None:
                res[int(i)] = u
        return res

    # ------------------------------------------------------------------ Media upload / download
    async def upload_photo(self, data: bytes, filename: str = "photo.jpg") -> dict[str, Any]:
        return {"_type": "PHOTO", "_tg_bytes": data, "_tg_name": filename, "_tg_kind": "photo"}

    async def upload_video(self, data: bytes, filename: str = "video.mp4") -> dict[str, Any]:
        return {"_type": "VIDEO", "_tg_bytes": data, "_tg_name": filename, "_tg_kind": "video"}

    async def upload_voice(self, data: bytes, duration_ms: int = 1000, *, wave: bytes | None = None) -> dict[str, Any]:
        return {"_type": "AUDIO", "_tg_bytes": data, "_tg_name": "voice.ogg", "_tg_kind": "voice", "duration": duration_ms}

    async def upload_video_note(self, data: bytes, duration_ms: int = 1000, *, wave: bytes | None = None) -> dict[str, Any]:
        return {"_type": "VIDEO", "_tg_bytes": data, "_tg_name": "round.mp4", "_tg_kind": "video_note", "videoType": 1, "duration": duration_ms}

    async def upload_sticker(self, data: bytes, filename: str = "sticker.webp") -> dict[str, Any]:
        return {"_type": "STICKER", "_tg_bytes": data, "_tg_name": filename, "_tg_kind": "sticker"}

    async def upload_file(self, data: bytes, filename: str = "file") -> dict[str, Any]:
        return {"_type": "FILE", "_tg_bytes": data, "_tg_name": filename, "_tg_kind": "file"}

    async def video_url(self, chat_id: int, msg_id: int, video_id: int = 0) -> str:
        return f"tgmedia://{int(chat_id)}/{int(msg_id)}/{int(video_id)}"

    async def file_url(self, chat_id: int, msg_id: int, file_id: int = 0) -> str:
        return f"tgmedia://{int(chat_id)}/{int(msg_id)}/{int(file_id)}"

    async def download(self, url: str, limit: int = 300 * 1024 * 1024) -> bytes:
        u = str(url or "")
        if u.startswith("tgavatar://"):
            if u in self._avatar_cache:
                return self._avatar_cache[u]
            peer_id = int(u[len("tgavatar://"):].split("/")[0])
            buf = io.BytesIO()
            res = await self.client.download_profile_photo(peer_id, file=buf, download_big=False)
            raw = buf.getvalue() if res else b""
            if raw:
                self._avatar_cache[u] = raw
                while len(self._avatar_cache) > 512:
                    self._avatar_cache.popitem(last=False)
            return raw

        if u.startswith(("tgmedia://", "tgthumb://")):
            is_thumb = u.startswith("tgthumb://")
            if u in self._media_cache:
                return self._media_cache[u]
            body = u.split("://", 1)[1]
            parts = body.split("/")
            cid, mid = int(parts[0]), int(parts[1])
            m = self._msg_obj_cache.get((cid, mid))
            if m is None:
                fetched = await self.client.get_messages(cid, ids=mid)
                m = fetched[0] if isinstance(fetched, list) and fetched else fetched
                if m is not None:
                    self._msg_obj_cache[(cid, mid)] = m
            if m is None or getattr(m, "media", None) is None:
                raise MaxError("media.not_found", "Медиафайл не найден в Telegram")
            buf = io.BytesIO()
            if is_thumb:
                await self.client.download_media(m, file=buf, thumb=-1)
            else:
                doc = getattr(m.media, "document", None)
                if doc and int(getattr(doc, "size", 0) or 0) > limit:
                    raise TooBig("media.too_big", "Файл превышает допустимый размер")
                await self.client.download_media(m, file=buf)
            raw = buf.getvalue()
            if len(raw) <= 4 * 1024 * 1024:
                self._media_cache[u] = raw
                while len(self._media_cache) > 96:
                    self._media_cache.popitem(last=False)
            return raw

        if u.startswith(("http://", "https://")):
            import aiohttp
            async with aiohttp.ClientSession() as sess:
                async with sess.get(u, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    return await resp.read()
        raise MaxError("url.unsupported", f"Неподдерживаемый адрес медиа: {u}")

    async def download_to_file(self, url: str, dst_path: str | Path, limit: int = 2000 * 1024 * 1024) -> int:
        u = str(url or "")
        dst = Path(dst_path)
        if u.startswith("tgmedia://"):
            parts = u.split("://", 1)[1].split("/")
            cid, mid = int(parts[0]), int(parts[1])
            m = self._msg_obj_cache.get((cid, mid))
            if m is None:
                m = await self.client.get_messages(cid, ids=mid)
            if m is None:
                raise MaxError("media.not_found", "Сообщение не найдено")
            await self.client.download_media(m, file=str(dst))
            return dst.stat().st_size if dst.is_file() else 0
        raw = await self.download(u, limit)
        dst.write_bytes(raw)
        return len(raw)

    # ------------------------------------------------------------------ Sending, editing, deleting, reactions
    async def send(
        self,
        chat_id: int,
        text: str | None = None,
        attaches: list[dict[str, Any]] | None = None,
        *,
        reply_to: int | None = None,
        elements: list[dict[str, Any]] | None = None,
        cid: int | None = None,
        notify: bool = True,
    ) -> dict[str, Any]:
        cid_target = int(chat_id)
        ents = _elements_to_tg_entities(elements)
        atts = [a for a in (attaches or []) if isinstance(a, dict) and "_tg_bytes" in a]
        t0 = time.perf_counter()
        try:
            if not atts:
                sent = await self.client.send_message(
                    cid_target,
                    text or "",
                    reply_to=int(reply_to) if reply_to else None,
                    formatting_entities=ents,
                    silent=not notify,
                    link_preview=False,
                )
            elif len(atts) == 1:
                a = atts[0]
                bio = io.BytesIO(a["_tg_bytes"])
                bio.name = str(a.get("_tg_name") or "file")
                kind = a.get("_tg_kind")
                sent = await self.client.send_file(
                    cid_target,
                    file=bio,
                    caption=text or "",
                    formatting_entities=ents,
                    reply_to=int(reply_to) if reply_to else None,
                    voice_note=(kind == "voice"),
                    video_note=(kind == "video_note"),
                    force_document=(kind == "file"),
                    silent=not notify,
                )
            else:
                files = []
                for idx_a, a in enumerate(atts):
                    bio = io.BytesIO(a["_tg_bytes"])
                    bio.name = str(a.get("_tg_name") or f"file_{idx_a}")
                    files.append(bio)
                sent_list = await self.client.send_file(
                    cid_target,
                    file=files,
                    caption=text or "",
                    formatting_entities=ents,
                    reply_to=int(reply_to) if reply_to else None,
                    silent=not notify,
                )
                sent = sent_list[-1] if isinstance(sent_list, list) and sent_list else sent_list
        except Exception as exc:
            raise MaxError("send.failed", str(exc)) from exc

        self._record_latency((time.perf_counter() - t0) * 1000.0)
        raw = self._serialize_tg_message(cid_target, sent)
        if cid is not None:
            raw["cid"] = cid
        self._emit_frame(128, {"chatId": cid_target, "message": raw})
        return {"message": raw, "chatId": cid_target}

    async def _ensure_entity_cached(self, chat_id: int) -> Any:
        """Ensure Telethon's session entity cache knows `chat_id` (especially right after `tdata` conversion)."""
        cid = int(chat_id)
        if hasattr(self.client, "get_input_entity"):
            try:
                return await self.client.get_input_entity(cid)
            except Exception:
                pass
        if not getattr(self, "_dialogs_entity_warmed", False):
            self._dialogs_entity_warmed = True
            with contextlib.suppress(Exception):
                await self.chat_list()
        if hasattr(self.client, "get_input_entity"):
            with contextlib.suppress(Exception):
                return await self.client.get_input_entity(cid)
        return cid

    async def get_message(self, chat_id: int, message_id: int) -> dict[str, Any] | None:
        """O(1) single-message lookup by ID (used by edit/forward/pin/delete without brittle offset_date scans)."""
        cid, mid = int(chat_id), int(message_id)
        cached = self._msg_obj_cache.get((cid, mid))
        if cached is not None:
            return self._serialize_tg_message(cid, cached)
        fetched = None
        try:
            fetched = await self.client.get_messages(cid, ids=mid)
        except ValueError:
            peer = await self._ensure_entity_cached(cid)
            try:
                fetched = await self.client.get_messages(peer, ids=mid)
            except ValueError:
                if cid > 0:
                    fetched = await self.client.get_messages(None, ids=mid)
        m = fetched[0] if isinstance(fetched, list) and fetched else fetched
        if m is None or isinstance(m, types.MessageEmpty):
            return None
        return self._serialize_tg_message(cid, m)

    async def edit_message(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        attaches: list[dict] | None = None,
        elements: list[dict] | None = None,
    ) -> dict[str, Any]:
        ents = _elements_to_tg_entities(elements)
        cid = int(chat_id)
        try:
            try:
                edited = await self.client.edit_message(cid, int(message_id), text or "", formatting_entities=ents)
            except ValueError:
                peer = await self._ensure_entity_cached(cid)
                edited = await self.client.edit_message(peer, int(message_id), text or "", formatting_entities=ents)
            except TypeError:
                edited = await self.client.edit_message(cid, int(message_id), text or "")
        except Exception as exc:
            raise MaxError("edit.failed", str(exc)) from exc
        raw = self._serialize_tg_message(cid, edited, status="EDITED")
        self._emit_frame(128, {"chatId": cid, "message": raw})
        return {"message": raw}

    async def delete_messages(self, chat_id: int, message_ids: list[int], for_all: bool = True) -> dict[str, Any]:
        """Delete messages in Telegram. `for_all=True` revokes for everyone; `for_all=False` deletes only for self."""
        cid = int(chat_id)
        mids = [int(x) for x in message_ids if x]
        if not mids:
            return {"ok": True}
        revoke = bool(for_all)
        try:
            await self.client.delete_messages(cid, mids, revoke=revoke)
        except ValueError:
            # Fresh tdata-converted SQLiteSession may not have peer access_hash cached yet:
            # private dialogs & basic groups (`cid > 0`) don't need entity in messages.DeleteMessagesRequest!
            if cid > 0:
                await self.client.delete_messages(None, mids, revoke=revoke)
            else:
                peer = await self._ensure_entity_cached(cid)
                await self.client.delete_messages(peer, mids, revoke=revoke)
        for mid in mids:
            self._msg_obj_cache.pop((cid, mid), None)
        rc = self._raw_chats.get(cid)
        if isinstance(rc, dict) and isinstance(rc.get("lastMessage"), dict):
            if int(rc["lastMessage"].get("id") or 0) in set(mids):
                rc["lastMessage"] = None
        self._emit_frame(142, {"chatId": cid, "messageIds": mids})
        return {"ok": True}

    async def mark_read(self, chat_id: int, message_id: int | None = None) -> dict[str, Any]:
        cid = int(chat_id)
        kwargs = {"max_id": int(message_id)} if message_id else {}
        try:
            await self.client.send_read_acknowlednowledge(cid, **kwargs)
        except ValueError:
            peer = await self._ensure_entity_cached(cid)
            await self.client.send_read_acknowlednowledge(peer, **kwargs)
        self._marks[cid] = int(time.time() * 1000)
        if cid in self._raw_chats:
            self._raw_chats[cid]["newMessages"] = 0
        return {"ok": True}

    async def react(self, chat_id: int, message_id: int, reaction: str | None) -> dict[str, Any]:
        cid, mid = int(chat_id), int(message_id)
        r_list = [types.ReactionEmoji(emoticon=reaction)] if reaction else []
        try:
            res = await self.client(
                functions.messages.SendReactionRequest(
                    peer=cid,
                    msg_id=mid,
                    reaction=r_list,
                )
            )
        except ValueError:
            peer = await self._ensure_entity_cached(cid)
            res = await self.client(
                functions.messages.SendReactionRequest(
                    peer=peer,
                    msg_id=mid,
                    reaction=r_list,
                )
            )

        # Prefer authoritative reaction counters returned by Telegram in Updates, else synthesize cleanly
        rinfo: dict[str, Any] | None = None
        for upd in getattr(res, "updates", None) or []:
            if isinstance(upd, types.UpdateMessageReactions) and int(getattr(upd, "msg_id", 0) or 0) == mid:
                rinfo = _extract_reaction_info(getattr(upd, "reactions", None))
                cached_m = self._msg_obj_cache.get((cid, mid))
                if cached_m is not None:
                    with contextlib.suppress(Exception):
                        cached_m.reactions = getattr(upd, "reactions", None)
                break
        if rinfo is None:
            if reaction:
                rinfo = {
                    "counters": [{"reaction": reaction, "count": 1}],
                    "yourReaction": reaction,
                    "totalCount": 1,
                }
            else:
                rinfo = {"counters": [], "yourReaction": None, "totalCount": 0}

        rc = self._raw_chats.get(cid)
        if isinstance(rc, dict) and isinstance(rc.get("lastMessage"), dict):
            if int(rc["lastMessage"].get("id") or 0) == mid:
                if rinfo.get("counters"):
                    rc["lastMessage"]["reactionInfo"] = rinfo
                else:
                    rc["lastMessage"].pop("reactionInfo", None)

        self._emit_frame(155, {"chatId": cid, "messageId": mid, "reactionInfo": rinfo if rinfo.get("counters") else None})
        return rinfo

    def typing(self, chat_id: int, activity: str | None = None, pause_s: float = 0.0) -> _TypingHold:
        act_map = {
            "AUDIO": types.SendMessageRecordAudioAction(),
            "VIDEO_MSG": types.SendMessageRecordRoundAction(),
            "PHOTO": types.SendMessageUploadPhotoAction(progress=50),
            "VIDEO": types.SendMessageUploadVideoAction(progress=50),
            "FILE": types.SendMessageUploadDocumentAction(progress=50),
        }
        action = act_map.get(str(activity or "").upper(), types.SendMessageTypingAction())
        return _TypingHold(self.client, int(chat_id), action, pause_s)

    async def block_user(self, user_id: int) -> dict[str, Any]:
        await self.client(functions.contacts.BlockRequest(id=int(user_id)))
        return {"ok": True}

    async def unblock_user(self, user_id: int) -> dict[str, Any]:
        await self.client(functions.contacts.UnblockRequest(id=int(user_id)))
        return {"ok": True}

    async def press_button(self, chat_id: int, message_id: int, callback_id: str, payload: str) -> dict[str, Any]:
        m = self._msg_obj_cache.get((int(chat_id), int(message_id)))
        if m is None:
            m = await self.client.get_messages(int(chat_id), ids=int(message_id))
        if m is not None and ":" in str(payload):
            r_s, c_s = str(payload).split(":", 1)
            res = await m.click(int(r_s), int(c_s))
            return {"message": getattr(res, "message", "") or "Готово"}
        return {"ok": True}

    # ------------------------------------------------------------------ Folders (Telegram Dialog Filters)
    async def folders(self) -> dict[str, Any]:
        res = await self.client(functions.messages.GetDialogFiltersRequest())
        raw_filters = getattr(res, "filters", res) or []
        folders_out: list[dict[str, Any]] = []
        order_out: list[str] = []
        for f in raw_filters:
            if not isinstance(f, types.DialogFilter):
                continue
            fid = str(f.id)
            t_raw = getattr(f, "title", "")
            title = str(getattr(t_raw, "text", t_raw) or f"Папка {fid}")
            inc = []
            for p in getattr(f, "include_peers", None) or []:
                with contextlib.suppress(Exception):
                    inc.append(int(utils.get_peer_id(p)))
            fav = []
            for p in getattr(f, "pinned_peers", None) or []:
                with contextlib.suppress(Exception):
                    fav.append(int(utils.get_peer_id(p)))
            folders_out.append({"id": fid, "title": title, "include": inc, "favorites": fav, "filters": [], "options": []})
            order_out.append(fid)
        return {"folders": folders_out, "foldersOrder": order_out}

    async def create_folder(self, title: str, include: list[int] | None = None) -> dict[str, Any]:
        cur = await self.folders()
        used_ids = {int(f["id"]) for f in cur["folders"] if str(f["id"]).isdigit()}
        new_id = next((i for i in range(2, 255) if i not in used_ids), 2)
        await self.update_folder({"id": str(new_id), "title": title, "include": include or [], "favorites": []})
        return {"_created_id": str(new_id)}

    async def update_folder(self, folder: dict[str, Any]) -> dict[str, Any]:
        fid = int(folder["id"])
        title_str = str(folder.get("title") or "Папка")[:12]
        inc_peers = []
        for cid in folder.get("include") or []:
            with contextlib.suppress(Exception):
                inc_peers.append(await self.client.get_input_entity(int(cid)))
        pin_peers = []
        for cid in folder.get("favorites") or []:
            with contextlib.suppress(Exception):
                pin_peers.append(await self.client.get_input_entity(int(cid)))
        if not inc_peers and not pin_peers:
            # Telegram requires at least 1 peer in a custom DialogFilter
            inc_peers.append(types.InputPeerSelf())
        title_obj = types.TextWithEntities(text=title_str, entities=[])
        try:
            df = types.DialogFilter(
                id=fid,
                title=title_obj,
                pinned_peers=pin_peers,
                include_peers=inc_peers,
                exclude_peers=[],
            )
        except TypeError:
            df = types.DialogFilter(
                id=fid,
                title=title_str,
                pinned_peers=pin_peers,
                include_peers=inc_peers,
                exclude_peers=[],
            )
        await self.client(functions.messages.UpdateDialogFilterRequest(id=fid, filter=df))
        return {"ok": True}

    async def reorder_folders(self, order: list[str]) -> dict[str, Any]:
        ids = [int(x) for x in order if str(x).isdigit()]
        if ids:
            with contextlib.suppress(Exception):
                await self.client(functions.messages.UpdateDialogFiltersOrderRequest(order=ids))
        return {"ok": True}

    # ------------------------------------------------------------------ Search, presence, auxiliary stubs
    async def search(self, query: str) -> list[dict[str, Any]]:
        q = (query or "").strip()
        if not q:
            return []
        res = await self.client(functions.contacts.SearchRequest(q=q, limit=25))
        out: list[dict[str, Any]] = []
        for u in getattr(res, "users", None) or []:
            uobj = _entity_to_user_obj(u)
            self._users[uobj.id] = uobj
            if uobj.is_bot:
                continue
            out.append({"id": uobj.id, "type": "USER", "name": uobj.name, "phone": uobj.phone, "username": uobj.username, "avatar": uobj.base_url})
        for c in getattr(res, "chats", None) or []:
            cid = int(utils.get_peer_id(c))
            rc = self._cache_entity_chat(cid, c)
            if not shown_in_app(rc.get("type"), rc.get("owner"), self.me_id, chat_id=cid):
                continue
            out.append({"id": cid, "type": rc["type"], "name": rc["title"], "avatar": rc.get("baseIconUrl")})
        return out

    async def contacts_by_phone(self, phone: str) -> list[UserObj]:
        ph = "".join(ch for ch in str(phone or "") if ch.isdigit())
        if not ph:
            return []
        imp = await self.client(
            functions.contacts.ImportContactsRequest(
                contacts=[types.InputPhoneContact(client_id=1, phone="+" + ph, first_name="Контакт", last_name="")]
            )
        )
        out = []
        for u in getattr(imp, "users", None) or []:
            uobj = _entity_to_user_obj(u)
            self._users[uobj.id] = uobj
            out.append(uobj)
        return out

    async def chat_media(self, chat_id: int, kinds: list[str], marker: int | None = None, count: int = 40) -> tuple[list[dict], int | None]:
        flt = None
        if "PHOTO" in kinds and "VIDEO" in kinds:
            flt = types.InputMessagesFilterPhotoVideo()
        elif "FILE" in kinds:
            flt = types.InputMessagesFilterDocument()
        elif "AUDIO" in kinds:
            flt = types.InputMessagesFilterRoundVoice()
        msgs = await self.client.get_messages(int(chat_id), limit=count, max_id=int(marker) if marker else 0, filter=flt)
        ser = [self._serialize_tg_message(int(chat_id), m) for m in msgs if m is not None]
        nxt = int(msgs[-1].id) if len(msgs) >= count else None
        return ser, nxt

    def presence(self, user_id: int) -> dict[str, Any] | None:
        return self._presences.get(int(user_id))

    def presences(self, user_ids: list[int]) -> dict[int, dict[str, Any]]:
        return {int(u): self._presences[int(u)] for u in user_ids if int(u) in self._presences}

    async def read_marks(self, chat_id: int | None = None) -> dict[int, int]:
        return dict(self._marks)

    def read_by_others(self, chat_id: int) -> int:
        return self._read_by_others.get(int(chat_id), 0)

    async def invite_link(self, refresh: bool = False) -> dict[str, Any]:
        if self.username:
            return {"ok": True, "link": f"https://t.me/{self.username}"}
        return {"ok": False}

    async def request(self, op: int, payload: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
        if op == 32:  # contacts batch lookup used by ArchiveSync
            contacts_out = []
            for uid in payload.get("contactIds") or []:
                u = await self.user(int(uid))
                if u:
                    contacts_out.append({
                        "id": u.id,
                        "names": u.names,
                        "phone": int(u.phone) if u.phone.isdigit() else None,
                        "description": u.description,
                        "baseUrl": u.base_url,
                    })
            return {"contacts": contacts_out}
        if op == 55:  # leave/delete chat
            cid = int(payload.get("chatId") or 0)
            if cid:
                await self.client.delete_dialog(cid)
            return {"ok": True}
        return {}

    # Unused stub attributes for WebApp safety
    def is_in_call(self) -> bool:
        return False

    def is_busy(self) -> bool:
        return False

    def incoming_call(self) -> None:
        return None

    def call_status_info(self) -> dict[str, Any]:
        return {"active": False}

    async def start_call(self, *_a, **_kw) -> dict[str, Any]:
        raise MaxError("calls.unsupported", "Звонки через веб-мост отключены")

    async def hangup_call(self, *_a, **_kw) -> dict[str, Any]:
        return {"ok": True}

    async def admin_channels(self) -> list[dict[str, Any]]:
        return []

    async def my_stories(self) -> list[dict[str, Any]]:
        return []

    async def publish_story(self, *_a, **_kw) -> dict[str, Any]:
        raise MaxError("stories.unsupported", "Сторис отключены")

    async def delete_stories(self, *_a, **_kw) -> dict[str, Any]:
        return {"ok": True}

    async def edit_story(self, *_a, **_kw) -> dict[str, Any]:
        return {"ok": True}

    async def inspect_page_state(self) -> dict[str, Any]:
        return {"state": "online" if self.client.is_connected() else "offline"}

    async def inspect_storage_health(self) -> dict[str, Any]:
        return {"ok": True}

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self.client.disconnect()
