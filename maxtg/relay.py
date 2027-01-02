"""
Both directions:
  MAX -> Telegram: every incoming message (dialogs, optionally groups; never channels) becomes a card
                   in the owner's chat with the bot, media attached; several photos/videos come as an album.
  Telegram -> MAX: the owner presses «↩️ Ответить» (or swipes a card) and sends text, voice, video note,
                   photo, video or a file; an album goes to MAX as one message with all its attachments.
"""

from __future__ import annotations

import asyncio
import datetime
import io
import logging
import os
import re
import tempfile
import time
from collections import OrderedDict
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from aiogram import Bot
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaPhoto,
    InputMediaVideo,
    Message as TgMessage,
    ReactionTypeEmoji,
    WebAppInfo,
)
MaxMessage = Any

from maxtg import clean, human, perf, vault
from maxtg.card import TG_CAPTION_LIMIT, CardInfo, display_name, parse_footer, render, split_html_safe
from maxtg.maxweb import MaxError, MaxTab, TooBig
from maxtg.maxsend import attach_for_max

logger = logging.getLogger(__name__)

TG_UPLOAD_LIMIT = 50 * 1024 * 1024    # Bot API upload limit (bigger files go through MTProto if configured)
TG_DOWNLOAD_LIMIT = 20 * 1024 * 1024  # Bot API download limit (same)
MTPROTO_LIMIT = 2000 * 1024 * 1024
LINKS_KEPT = 20000
ALBUM_WAIT = 1.5      # Telegram delivers album items as separate updates; collect them for this long
DOWNLOAD_TIMEOUT = float(os.environ.get("TG_DOWNLOAD_TIMEOUT") or 60)  # cap each Telegram file download (anti-hang)
# How many Telegram API sends may be in flight across ALL chats at once. Parallelizes delivery to
# different recipients while capping bursts so one bot token doesn't trip Telegram flood control.
SEND_CONCURRENCY = max(1, int(os.environ.get("TG_SEND_CONCURRENCY") or 8))
# a chat opened in the browser: https://web.max.ru/195498145 (groups/channels have negative ids)
CHAT_URL_RE = re.compile(r"(?:https?://)?web\.max\.ru/(?:[^\s/?#]+/)*?(-?\d{3,})\b")
REPLY_PREFIX = "r:"   # callback data of the "Ответить" button: r:<profile_id>:<chat_id>:<message_id>:<group>


@dataclass(frozen=True)
class Link:
    profile_id: int
    chat_id: int
    message_id: int
    is_group: bool


@dataclass
class Media:
    kind: str  # photo | voice | video_note | video | file
    data: bytes
    filename: str
    duration: int | None = None  # seconds
    path: str | None = None  # big files: bytes are on disk at this temp path (streamed, not held in RAM)
    size: int = 0            # on-disk size when `path` is set


def _extract_uid(obj: Any, default: int) -> int:
    from_user = getattr(obj, "from_user", None)
    if from_user and getattr(from_user, "id", None) is not None:
        return int(from_user.id)
    chat = getattr(obj, "chat", None)
    if chat and getattr(chat, "id", None) is not None:
        return int(chat.id)
    return default


class Relay:
    def __init__(self, bot: Bot | None, owner_id: int, include_groups: bool, big: Any = None) -> None:
        self.bot = bot
        self.owner_id = owner_id
        self.include_groups = include_groups
        self.big = big                          # BigFiles (MTProto) or None
        self.tabs: dict[int, MaxTab] = {}       # profile_id -> attached tab
        self.names: dict[int, str] = {}         # profile_id -> profile name
        self.folders: dict[int, str] = {}       # profile_id -> Dolphin folder name
        self._links: OrderedDict[int, Link] = OrderedDict()  # telegram message id -> MAX target
        # Per recipient chat: one lock each, so a single message's card + its media stay contiguous and in
        # order WITHIN that chat, while messages to DIFFERENT chats deliver in parallel (no global stall).
        self._chat_locks: dict[int, asyncio.Lock] = {}
        self._send_sem = asyncio.Semaphore(SEND_CONCURRENCY)  # cap Telegram sends in flight (flood safety)
        self._titles: dict[tuple[int, int], str] = {}  # (profile_id, chat_id) -> "Иван · МЕН 5"
        self.pending_by_user: dict[int, Link] = {}  # user_id -> target chosen with the "Ответить" button
        self._max_chat_locks: dict[tuple[int, int], asyncio.Lock] = {}  # (pid, chat_id) -> lock for sequential sending
        self._albums: dict[str, list[TgMessage]] = {}
        self._draft: str | None = None          # text that came together with a chat link, sent after the choice
        # set by the webapp: log/clear the «Заблокировали» table when a reply to a client fails/succeeds
        self.on_send_fail = None                 # async (pid, tab, chat_id, exc)
        self.on_send_ok = None                   # (pid, chat_id)
        self.album_wait = ALBUM_WAIT
        self.app_url: str | None = None         # mini app address (changes with every tunnel start)
        self._recipients: list[int] | None = None
        self._blocked_recipients: set[int] = set()  # users who blocked the BOT — stop fanning out to them (no spam)
        self.mini: Any = None
        self.mutes: Any = None
        self.pending_scheduled: dict[int, dict] = {}  # user_id -> {'link': Link, 'when': int | None, 'fmt': str | None}

    @property
    def pending(self) -> Link | None:
        return self.pending_by_user.get(self.owner_id)

    @pending.setter
    def pending(self, val: Link | None) -> None:
        if val is None:
            self.pending_by_user.pop(self.owner_id, None)
        else:
            self.pending_by_user[self.owner_id] = val

    def recipients(self) -> list[int]:
        """All authorized users who should receive forwarded cards and notifications (minus any who blocked the bot)."""
        if self._recipients is not None:
            base = list(self._recipients)
        else:
            uids = set(vault.get_users().keys())
            if self.owner_id:
                uids.add(int(self.owner_id))
            base = sorted(uids) if uids else ([self.owner_id] if self.owner_id else [])
        return [u for u in base if u not in self._blocked_recipients]

    def mark_recipient_reachable(self, uid: int) -> None:
        """They sent the bot a message → they have not blocked it (or just unblocked) → deliver to them again."""
        self._blocked_recipients.discard(int(uid))

    @property
    def upload_limit(self) -> int:
        return MTPROTO_LIMIT if self.big else TG_UPLOAD_LIMIT

    # ================================================================== MAX -> Telegram
    SILENT_POSTER_PEERS = frozenset({
        331908189,  # TelePoster | Автопостинг и Нейропостинг
        192320872,  # Posted | Автопостинг в MAX
    })
    SILENT_POSTER_KEYWORDS = (
        "teleposter",
        "телепостер",
        "нейропостинг",
        "posted | автопостинг",
    )
    _OWNER_UNSET = object()

    def should_forward(self, tab: MaxTab, msg: MaxMessage, chat_type: str | None,
                       profile_id: int | None = None, *, chat_owner: Any = _OWNER_UNSET) -> bool:
        if profile_id is not None and vault.is_stealth_bot_profile(profile_id):
            return False
        if msg.chat_id is None or msg.status is not None:  # edits / deletions
            return False
        if tab.me_id is not None and msg.sender == tab.me_id:
            return False
        ct_norm = str(getattr(chat_type, "value", chat_type) or "").strip().upper()
        if msg.sender is None or msg.type in ("CHANNEL", "BOT") or ct_norm in ("CHANNEL", "BOT"):
            return False
        if int(msg.sender or 0) in self.SILENT_POSTER_PEERS:
            return False
        if tab.me_id is not None and int(msg.chat_id) > 0:
            try:
                peer_id = int(msg.chat_id)
                if peer_id in self.SILENT_POSTER_PEERS:
                    return False
            except (ValueError, TypeError):
                pass
        if ct_norm in ("CHAT", "GROUP", "SUPERGROUP") and not self.include_groups:
            return False
        if chat_owner is not self._OWNER_UNSET:
            if not shown_in_app(ct_norm or chat_type, chat_owner, tab.me_id, chat_id=msg.chat_id):
                return False
        elif int(msg.chat_id) < 0:
            c_cached = (getattr(tab, "_chats", None) or {}).get(int(msg.chat_id))
            if c_cached is not None and not shown_in_app(
                ct_norm or getattr(c_cached, "type", None),
                getattr(c_cached, "owner", None),
                tab.me_id,
                chat_id=msg.chat_id,
            ):
                return False
        if msg.attaches and all(a.type.value == "CONTROL" for a in msg.attaches):
            return False  # service events: joined, left, renamed...
        pid = profile_id or getattr(tab, "profile_id", None) or getattr(getattr(tab, "profile", None), "id", None)
        mutes = self.mutes or getattr(self.mini, "mutes", None)
        if mutes and pid is not None and mutes.is_muted(pid, msg.chat_id):
            return False
        return True

    async def on_max_message(self, tab: MaxTab, profile_id: int, msg: MaxMessage) -> None:
        if self.bot is None:
            return
        chat = await tab.chat(msg.chat_id) if msg.chat_id is not None else None
        chat_type = getattr(getattr(chat, "type", None), "value", getattr(chat, "type", None))
        chat_owner = getattr(chat, "owner", None) if chat is not None else None
        if not self.should_forward(tab, msg, chat_type, profile_id=profile_id, chat_owner=chat_owner):
            return
        sender = await tab.user(msg.sender) if msg.sender else None
        sender_name = display_name(sender) if sender else ""
        chat_title = (getattr(chat, "title", None) or "").strip()
        if any(kw in f"{sender_name} {chat_title}".lower() for kw in self.SILENT_POSTER_KEYWORDS):
            return
        phone = f"+{sender.phone}" if sender and getattr(sender, "phone", None) else None
        is_group = chat_type == "CHAT"
        info = CardInfo(
            account=self.names.get(profile_id, str(profile_id)), profile_id=profile_id,
            chat_id=msg.chat_id, message_id=msg.id, sender=sender_name,
            group_title=(getattr(chat, "title", None) or "") if is_group else None,
            time_ms=msg.time, text=msg.text or "", phone=phone,
        )
        fwd_chat_id = None
        fwd_client_id = None
        if msg.link is not None:
            ltype = getattr(getattr(msg.link, "type", None), "value", getattr(msg.link, "type", None))
            if ltype == "FORWARD":
                fwd_chat_id = getattr(msg.link, "chat_id", None) or getattr(msg.link, "chatId", None)
                inner_msg = getattr(msg.link, "message", None)
                if inner_msg:
                    inner_sender = getattr(inner_msg, "sender", None)
                    if inner_sender and tab.me_id and inner_sender != tab.me_id:
                        fwd_client_id = inner_sender
                    elif fwd_chat_id and tab.me_id:
                        try:
                            c_id = int(fwd_chat_id)
                            if c_id > 0:
                                fwd_client_id = c_id
                        except (ValueError, TypeError):
                            pass

        media = await self._collect_media(tab, msg, info.notes, profile_id=profile_id)
        link = Link(profile_id, msg.chat_id, msg.id, is_group)
        who = info.group_title if is_group else info.sender
        self._titles[(profile_id, msg.chat_id)] = f"{who or 'чат ' + str(msg.chat_id)} · {info.account}"
        has_voice = any(m.kind in ("voice", "video_note") for m in media)
        kb = self.keyboard(
            link,
            shown_in_app(chat_type, chat_owner, tab.me_id, chat_id=msg.chat_id),
            has_voice=has_voice,
            fwd_chat_id=fwd_chat_id,
            fwd_client_id=fwd_client_id,
        )
        try:
            with perf.timer("deliver"):  # per-chat locks inside keep each card+media together
                ids = await self._deliver(render(info), media, link, kb)
            for mid in ids:
                self._remember(mid, link)
            logger.info("[%s] переслано сообщение из чата %s (%d шт. в Telegram)", tab.name, msg.chat_id, len(ids))
        finally:
            for m in media:  # remove any big-file temp copies streamed to disk, once delivery is done
                if m.path:
                    try:
                        os.remove(m.path)
                    except OSError:
                        pass

    async def _collect_media(self, tab: MaxTab, msg: MaxMessage, notes: list[str], profile_id: int | None = None) -> list[Media]:
        if msg.link is not None:
            notes.append("↪️ пересланное сообщение" if msg.link.type.value == "FORWARD" else "↩️ ответ на сообщение")
            if msg.link.type.value == "FORWARD" and not msg.text and msg.link.message.text:
                notes.append(msg.link.message.text[:1000])
        attaches = list(msg.attaches)
        if msg.link is not None and msg.link.type.value == "FORWARD":
            attaches += list(msg.link.message.attaches)
        limit = self.upload_limit

        async def handle(a) -> tuple[list[Media], list[str]]:
            """Download + process ONE attachment → (media items, note lines). Self-contained (its own
            local lists), so attachments of one message can be downloaded in parallel; order is restored
            by gather below. Downloads are reads — they don't touch the per-account anti-ban send pacing."""
            out: list[Media] = []
            ns: list[str] = []
            kind = a.type.value
            try:
                if kind == "PHOTO":
                    data = await tab.download(a.base_url, limit)
                    out.append(Media("photo", _to_jpeg(data), "photo.jpg"))
                elif kind == "AUDIO" and a.url:
                    data = await tab.download(a.url, limit)
                    out.append(Media("voice", data, "voice.ogg", a.duration and a.duration // 1000))
                    try:
                        from maxtg.stt import transcribe as stt_transcribe
                        txt = await asyncio.wait_for(stt_transcribe(data, ".ogg"), timeout=8.0)
                        if txt:
                            ns.append(f"📝 Текст: «{txt}»")
                            if profile_id:
                                mini = getattr(self, "mini", None)
                                if mini and getattr(mini, "transcriptions", None):
                                    mini.transcriptions.put(f"{profile_id}:{msg.chat_id}:{msg.id}", txt)
                    except Exception as exc:
                        logger.debug("STT голосового пропущено: %s", exc)
                elif kind == "VIDEO":
                    url = await tab.video_url(msg.chat_id, msg.id, a.video_id)
                    if not url:
                        ns.append("[видео: ссылка недоступна]")
                        return out, ns
                    data = await tab.download(url, limit)
                    secs = a.duration // 1000 if a.duration else None
                    is_round = (a.video_type == 1)
                    out.append(Media("video_note" if is_round else "video", data, "video.mp4", secs))
                    if is_round:
                        try:
                            from maxtg.stt import transcribe as stt_transcribe
                            txt = await asyncio.wait_for(stt_transcribe(data, ".mp4"), timeout=8.0)
                            if txt:
                                ns.append(f"📝 Текст кружка: «{txt}»")
                                if profile_id:
                                    mini = getattr(self, "mini", None)
                                    if mini and getattr(mini, "transcriptions", None):
                                        mini.transcriptions.put(f"{profile_id}:{msg.chat_id}:{msg.id}", txt)
                        except Exception as exc:
                            logger.debug("STT кружка пропущено: %s", exc)
                elif kind == "FILE":
                    if a.size > limit:
                        ns.append(f"[файл «{a.name}», {a.size // 1048576} МБ — больше лимита Telegram, не переслан]")
                        return out, ns
                    url = await tab.file_url(msg.chat_id, msg.id, a.file_id)
                    if a.size > TG_UPLOAD_LIMIT and self.big:  # big file → stream to disk, never hold it all in RAM
                        fd, tmp = tempfile.mkstemp(suffix="-" + re.sub(r"[^\w.-]", "_", a.name or "file")[:60])
                        os.close(fd)
                        try:
                            size = await tab.download_to_file(url, limit, tmp)
                        except BaseException:
                            try:
                                os.remove(tmp)
                            except OSError:
                                pass
                            raise
                        out.append(Media("file", b"", a.name or "file", path=tmp, size=size))
                    else:
                        data = await tab.download(url, limit)
                        out.append(Media("file", data, a.name or "file"))
                elif kind == "STICKER":
                    sticker_url = getattr(a, "url", None)
                    if sticker_url:
                        try:
                            data = await tab.download(str(sticker_url), limit)
                            data = clean.sticker(data)
                            out.append(Media("sticker", data, "sticker.webp"))
                        except Exception as exc:
                            logger.info("[%s] не удалось скачать стикер: %s", tab.name, exc)
                            ns.append("[стикер]")
                    else:
                        ns.append("[стикер]")
                elif kind == "CONTACT":
                    ns.append(f"[контакт: {a.name or ' '.join(x for x in (a.first_name, a.last_name) if x)}]")
                elif kind == "SHARE":
                    ns.append(f"[ссылка: {a.title or ''} {a.url or ''}]".strip())
                elif kind == "CALL":
                    ns.append(_call_note(a))
                elif kind == "POLL":
                    ns.append("[опрос]")
                elif kind not in ("INLINE_KEYBOARD", "CONTROL"):
                    ns.append(f"[{kind.lower()}]")
            except TooBig as exc:
                ns.append(f"[{_kind_ru(kind)} {exc.size // 1048576} МБ — больше лимита Telegram, не переслан]")
            except Exception as exc:
                logger.warning("[%s] не удалось скачать вложение %s: %s", tab.name, kind, exc)
                ns.append(f"[{_kind_ru(kind)} не удалось скачать]")
            return out, ns

        out: list[Media] = []
        if attaches:
            for media_items, note_items in await asyncio.gather(*(handle(a) for a in attaches)):
                out += media_items
                notes += note_items
        return out

    def keyboard(self, link: Link, openable: bool = True, has_voice: bool = False,
                 fwd_chat_id: int | None = None, fwd_client_id: int | None = None) -> InlineKeyboardMarkup:
        """«Ответить» plus, when the app is up, «Открыть чат» and «📚 Из Telegram» (the chat in the mini app,
        the second one with the Telegram channels panel already open)."""
        rows = [[InlineKeyboardButton(text="↩️ Ответить", callback_data=reply_data(link))]]
        # act on the MAX message without opening anything: mark the chat read / put 👍 on it
        actions = [InlineKeyboardButton(text="✓ Прочитано", callback_data=card_data(READ_PREFIX, link)),
                   InlineKeyboardButton(text="👍", callback_data=card_data(LIKE_PREFIX, link))]
        if openable and self.app_url:
            chat = f"{self.app_url}/?p={link.profile_id}&c={link.chat_id}"
            rows[0].append(InlineKeyboardButton(text="📱 Открыть чат", web_app=WebAppInfo(url=chat)))
            actions.append(InlineKeyboardButton(text="📚 Материал", web_app=WebAppInfo(url=chat + "&tg=1")))
        if self.app_url and (fwd_client_id or fwd_chat_id):
            target = f"{self.app_url}/?client={fwd_client_id}" if fwd_client_id else f"{self.app_url}/?p={link.profile_id}&c={fwd_chat_id}"
            rows.append([InlineKeyboardButton(text="💬 Исходный чат клиента", web_app=WebAppInfo(url=target))])
        rows.append(actions)
        rows.append([InlineKeyboardButton(text="⏰ Отложить", callback_data=sched_data(link))])
        call_row = []
        if has_voice:
            call_row.append(InlineKeyboardButton(text="📝 Текст", callback_data=card_data(STT_PREFIX, link)))
        call_row.append(InlineKeyboardButton(text="📞 Звонок (без микрофона и камеры)", callback_data=card_data(CALL_PREFIX, link)))
        rows.append(call_row)
        return InlineKeyboardMarkup(inline_keyboard=rows)

    async def on_card_action(self, q: CallbackQuery) -> None:
        """«✓ Прочитано» / «👍» / «📞 Звонок» / «🔴 Завершить» under a card."""
        parsed = parse_card_data(q.data)
        if parsed is None:
            await q.answer()
            return
        action, pid, chat_id, msg_id = parsed
        tab = self.tabs.get(pid)
        if tab is None:
            await q.answer("Этот профиль сейчас не подключён", show_alert=True)
            return
        try:
            if action == READ_PREFIX:
                await tab.mark_read(chat_id, msg_id)
                mini = getattr(self, "mini", None)
                if mini and getattr(mini, "unreads", None):
                    mini.unreads.mark_read(pid, chat_id)
                    if hasattr(mini, "_clear_cached_unread"):
                        mini._clear_cached_unread(pid, chat_id)
                    mini.notify(pid, chat_id)
                    mini.notify(pid, 0)
                    if hasattr(mini, "_sync_cache_versions"):
                        mini._sync_cache_versions(pid)
                await q.answer("✓ Отмечено прочитанным")
                msg = getattr(q, "message", None)
                if msg and getattr(msg, "reply_markup", None):
                    try:
                        link = Link(profile_id=pid, chat_id=chat_id, message_id=msg_id, is_group=False)
                        new_rows = []
                        for row in msg.reply_markup.inline_keyboard:
                            new_row = []
                            for btn in row:
                                if btn.callback_data and btn.callback_data.startswith(READ_PREFIX):
                                    new_row.append(InlineKeyboardButton(text="✉️ Не прочитано", callback_data=card_data(UNREAD_PREFIX, link)))
                                else:
                                    new_row.append(btn)
                            new_rows.append(new_row)
                        await msg.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=new_rows))
                    except Exception:
                        pass
            elif action == UNREAD_PREFIX:
                mini = getattr(self, "mini", None)
                if mini and getattr(mini, "unreads", None):
                    mini.unreads.mark_unread(pid, chat_id)
                    mini.notify(pid, chat_id)
                    mini.notify(pid, 0)
                await q.answer("✉️ Чат помечен как непрочитанный")
                msg = getattr(q, "message", None)
                if msg and getattr(msg, "reply_markup", None):
                    try:
                        link = Link(profile_id=pid, chat_id=chat_id, message_id=msg_id, is_group=False)
                        new_rows = []
                        for row in msg.reply_markup.inline_keyboard:
                            new_row = []
                            for btn in row:
                                if btn.callback_data and btn.callback_data.startswith(UNREAD_PREFIX):
                                    new_row.append(InlineKeyboardButton(text="✓ Прочитано", callback_data=card_data(READ_PREFIX, link)))
                                else:
                                    new_row.append(btn)
                            new_rows.append(new_row)
                        await msg.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=new_rows))
                    except Exception:
                        pass
            elif action == LIKE_PREFIX:
                await tab.react(chat_id, msg_id, "👍")
                await q.answer("👍 Реакция поставлена")
            elif action == CALL_PREFIX:
                link = Link(profile_id=pid, chat_id=chat_id, message_id=msg_id, is_group=False)
                res = await tab.start_call(chat_id)
                if res.get("ok"):
                    hup_kb = InlineKeyboardMarkup(inline_keyboard=[[
                        InlineKeyboardButton(text="🔴 Завершить звонок", callback_data=card_data(HANGUP_PREFIX, link))
                    ]])
                    init_info = res.get("call") if isinstance(res.get("call"), dict) else {}
                    st_line = init_info.get("status_text") or "📡 Дозвон: ждём отклика телефона (гудки ещё не идут)…"
                    await q.answer("📞 Вызов отправлен по API!\nМикрофон и камера отключены.", show_alert=False)
                    if q.message:
                        sent_msg = await q.message.reply(
                            f"📞 <b>Звонок по API</b>\n"
                            f"Статус: <b>{st_line}</b>\n"
                            f"<i>Профиль Dolphin не переключается, микрофон и камера не используются.</i>",
                            reply_markup=hup_kb
                        )
                        asyncio.create_task(watch_call_in_tg(tab, sent_msg, hup_kb))
                else:
                    await q.answer(f"Не удалось запустить звонок: {res.get('error', 'ошибка')}", show_alert=True)
            elif action == HANGUP_PREFIX:
                await tab.hangup_call()
                await q.answer("🔴 Звонок завершён")
                if q.message:
                    try:
                        await q.message.edit_text("🔴 <b>Звонок завершён вами</b>")
                    except Exception:
                        pass
            elif action == STT_PREFIX:
                mini = getattr(self, "mini", None)
                cache_key = f"{pid}:{chat_id}:{msg_id}"
                cached = mini.transcriptions.get(cache_key) if mini and getattr(mini, "transcriptions", None) else None
                if cached:
                    await q.answer("Расшифровка готова")
                    if q.message:
                        await q.message.reply(f"📝 <b>Расшифровка:</b>\n«{cached}»")
                    return
                await q.answer("Расшифровываю запись...")
                try:
                    hist = await tab.history(chat_id, msg_id + 1, 1)
                    m_target = next((x for x in (hist or []) if x.get("id") == msg_id), None)
                    text_stt = ""
                    if m_target:
                        for att in m_target.get("attaches") or []:
                            atype = att.get("_type")
                            if atype == "AUDIO" and att.get("url"):
                                audio_bytes = await tab.download(att["url"], self.upload_limit)
                                from maxtg.stt import transcribe as stt_transcribe
                                text_stt = await stt_transcribe(audio_bytes, ".ogg")
                                break
                            elif atype == "VIDEO" and att.get("videoType") == 1:
                                v_url = await tab.video_url(chat_id, msg_id, att.get("videoId"))
                                if v_url:
                                    v_bytes = await tab.download(v_url, self.upload_limit)
                                    from maxtg.stt import transcribe as stt_transcribe
                                    text_stt = await stt_transcribe(v_bytes, ".mp4")
                                    break
                    if text_stt:
                        if mini and getattr(mini, "transcriptions", None):
                            mini.transcriptions.put(cache_key, text_stt)
                        if q.message:
                            await q.message.reply(f"📝 <b>Расшифровка:</b>\n«{text_stt}»")
                    else:
                        if q.message:
                            await q.message.reply("📝 Речь не распознана или звук не найден.")
                except Exception as err:
                    logger.warning("Ошибка расшифровки по кнопке: %s", err)
                    if q.message:
                        await q.message.reply(f"❌ Не удалось расшифровать: {err}")
        except Exception as exc:  # noqa: BLE001
            logger.info("[%s] действие под карточкой не выполнено: %s", tab.name, exc)
            await q.answer(f"Не получилось: {exc}"[:200], show_alert=True)

    async def _deliver(self, card: str, media: list[Media], link: Link,
                       kb: InlineKeyboardMarkup | None = None) -> list[int]:
        """Card + media. Delivered to all recipients. Every message carries «Ответить»; albums hang under the card."""
        kb = kb or reply_button(link)
        album = [m for m in media if m.kind in ("photo", "video") and len(m.data) <= TG_UPLOAD_LIMIT]
        if len(album) < 2:
            album = []
        rest = [m for m in media if m not in album]

        recipients = list(self.recipients())
        if not recipients:
            return []

        # Fan out to every recipient in parallel; each recipient's own chat lock (in _deliver_to_user)
        # keeps that chat's card+media contiguous and ordered, so parallelism can't interleave them.
        results = await asyncio.gather(
            *(self._deliver_to_user(uid, card, album, rest, link, kb) for uid in recipients),
            return_exceptions=True)
        ids: list[int] = []
        for uid, res in zip(recipients, results):
            if isinstance(res, Exception):
                if "block" in str(res).lower():  # they blocked the bot → stop fanning out to them (no more spam)
                    self._blocked_recipients.add(uid)
                    logger.info("Пользователь %s заблокировал бота — больше ему не пишу (до /start от него)", uid)
                else:
                    logger.warning("Не удалось доставить сообщение в Telegram пользователю %s: %s", uid, res)
            else:
                ids.extend(res)
        return ids

    async def _deliver_to_user(self, uid: int, card: str, album: list[Media], rest: list[Media],
                               link: Link, kb: InlineKeyboardMarkup) -> list[int]:
        lock = self._chat_locks.get(uid)
        if lock is None:
            lock = self._chat_locks[uid] = asyncio.Lock()
        async with lock:  # one message's whole card+media stays contiguous and ordered within this chat
            if not album and len(rest) == 1 and rest[0].kind not in ("video_note", "sticker") and len(card) <= TG_CAPTION_LIMIT:
                return [await self._send_media(rest[0], caption=card, reply_to=None, link=link, kb=kb, chat_id=uid)]
            user_ids: list[int] = []
            first: int | None = None
            for part in split_html_safe(card):
                sent = await self._tg(self.bot.send_message, uid, part, reply_markup=kb)
                user_ids.append(sent.message_id)
                first = first or sent.message_id
            for i in range(0, len(album), 10):  # Telegram: up to 10 items per album
                group = [
                    InputMediaPhoto(media=BufferedInputFile(m.data, m.filename)) if m.kind == "photo"
                    else InputMediaVideo(media=BufferedInputFile(m.data, m.filename), duration=m.duration)
                    for m in album[i:i + 10]
                ]
                sent_list = await self._tg(self.bot.send_media_group, chat_id=uid, media=group,
                                           reply_to_message_id=first)
                user_ids.extend(s.message_id for s in sent_list)
            for m in rest:
                user_ids.append(await self._send_media(m, caption=None, reply_to=first, link=link, kb=kb, chat_id=uid))
            return user_ids

    async def _send_media(self, m: Media, caption: str | None, reply_to: int | None, link: Link,
                          kb: InlineKeyboardMarkup | None = None, chat_id: int | None = None) -> int:
        target_chat_id = self.owner_id if chat_id is None else chat_id
        if m.path is not None:  # big file already streamed to disk — send it from the path (never held in RAM)
            if not self.big:
                raise TooBig(m.size)
            return await self.big.send(target_chat_id, m.kind, m.path, m.filename, m.duration, caption,
                                       reply_data(link), reply_to)
        if len(m.data) > TG_UPLOAD_LIMIT:
            if not self.big:
                raise TooBig(len(m.data))
            return await self.big.send(target_chat_id, m.kind, m.data, m.filename, m.duration, caption,
                                       reply_data(link), reply_to)
        file = BufferedInputFile(m.data, m.filename)
        common: dict[str, Any] = {"chat_id": target_chat_id, "reply_markup": kb or reply_button(link)}
        if reply_to:
            common["reply_to_message_id"] = reply_to
        cap = {"caption": caption} if caption else {}
        try:
            if m.kind == "sticker":
                return (await self._tg(self.bot.send_sticker, sticker=file, **common)).message_id
            if m.kind == "photo":
                return (await self._tg(self.bot.send_photo, photo=file, **common, **cap)).message_id
            if m.kind == "voice":
                return (await self._tg(self.bot.send_voice, voice=file, duration=m.duration, **common, **cap)).message_id
            if m.kind == "video_note":
                return (await self._tg(self.bot.send_video_note, video_note=file, duration=m.duration,
                                       **common)).message_id
            if m.kind == "video":
                return (await self._tg(self.bot.send_video, video=file, duration=m.duration, **common, **cap)).message_id
        except TelegramBadRequest as exc:
            logger.info("Telegram не принял %s (%s), отправляю как файл", m.kind, exc.message)
            file = BufferedInputFile(m.data, m.filename)
        return (await self._tg(self.bot.send_document, document=file, **common, **cap)).message_id

    async def _tg(self, fn, *args: Any, **kwargs: Any):
        async with self._send_sem:  # bound concurrent sends across all chats so a burst can't trip flood control
            for _ in range(5):
                try:
                    return await fn(*args, **kwargs)
                except TelegramRetryAfter as exc:
                    await asyncio.sleep(exc.retry_after + 1)
            return await fn(*args, **kwargs)

    def _remember(self, tg_message_id: int, link: Link) -> None:
        self._links[tg_message_id] = link
        while len(self._links) > LINKS_KEPT:
            self._links.popitem(last=False)

    # ================================================================== Telegram -> MAX
    def resolve(self, replied: TgMessage | None) -> Link | None:
        if replied is None:
            return None
        link = self._links.get(replied.message_id)
        if link:
            return link
        parsed = parse_footer(replied.text or replied.caption)
        if parsed:
            pid, chat_id, msg_id = parsed
            # chat ids of groups are negative, dialogs positive
            return Link(pid, chat_id, msg_id or 0, chat_id < 0)
        return None

    def title(self, link: Link) -> str:
        return self._titles.get((link.profile_id, link.chat_id)) or \
            f"чат {link.chat_id} · {self.names.get(link.profile_id, link.profile_id)}"

    async def on_reply_button(self, q: CallbackQuery) -> None:
        """«Ответить» pressed: the user's next message (or album) goes to that MAX chat."""
        link = parse_reply_data(q.data)
        if link is None:
            await q.answer()
            return
        user_id = _extract_uid(q, self.owner_id)
        draft, self._draft = self._draft, None
        if draft:
            await q.answer()
            await self._send_text(link, draft, user_id=user_id)
            return
        self.pending_by_user[user_id] = link
        await q.answer("Пишите ответ")
        await self._tg(self.bot.send_message, user_id,
                       f"✍️ Ответ для: {self.title(link)}\n"
                       "Следующее ваше сообщение (текст, голосовое, кружок, фото/альбом, видео, файл) уйдёт туда. "
                       "/cancel — отмена.", parse_mode=None)

    async def on_sched_button(self, q: CallbackQuery) -> None:
        """«⏰ Отложить» pressed: prompts operator for time or starts scheduled draft."""
        link = parse_sched_data(q.data)
        if link is None:
            await q.answer()
            return
        user_id = _extract_uid(q, self.owner_id)
        self.pending_scheduled[user_id] = {"link": link, "when": None, "fmt": None}
        await q.answer("Запланировать отправку")
        await self._tg(self.bot.send_message, user_id,
                       f"⏰ На какое время отложить сообщение для: {self.title(link)}?\n\n"
                       "Напишите время в ответ, например:\n"
                       "• <code>3м</code> (через 3 минуты)\n"
                       "• <code>18:00</code> (сегодня)\n"
                       "• <code>завтра 10:00</code>\n"
                       "• <code>1h</code> (через 1 час) или <code>30м</code>\n"
                       "• <code>через 2 часа</code>\n\n"
                       "Или отправьте время сразу с сообщением:\n"
                       "<code>3м Привет!</code>\n"
                       "/cancel — отмена.", parse_mode=ParseMode.HTML)

    async def cancel(self, m: TgMessage) -> None:
        user_id = _extract_uid(m, self.owner_id)
        had_rep = self.pending_by_user.pop(user_id, None) is not None
        had_sch = self.pending_scheduled.pop(user_id, None) is not None
        await self._answer(m, "Отменено." if (had_rep or had_sch) else "Нечего отменять.")

    async def on_user_message(self, m: TgMessage) -> None:
        self._draft = None
        user_id = _extract_uid(m, self.owner_id)
        url = CHAT_URL_RE.search(m.text or "") if m.text and m.reply_to_message is None else None
        if url:
            rest = (m.text[:url.start()] + m.text[url.end():]).strip()
            await self.choose_chat(int(url.group(1)), rest or None, user_id=user_id)
            return
        if m.media_group_id:
            batch = self._albums.setdefault(m.media_group_id, [])
            batch.append(m)
            if len(batch) == 1:
                await asyncio.sleep(self.album_wait)  # the other items arrive as separate updates meanwhile
                items = self._albums.pop(m.media_group_id)
                await self._send_to_max(sorted(items, key=lambda x: x.message_id))
            return
        await self._send_to_max([m])

    on_owner_message = on_user_message

    async def choose_chat(self, chat_id: int, text: str | None = None, user_id: int | None = None) -> None:
        """A web.max.ru link: find which connected accounts have that chat and make it the reply target."""
        uid = self.owner_id if user_id is None else user_id
        found: list[tuple[int, Any]] = []
        for pid, tab in list(self.tabs.items()):
            try:
                chat = await tab.find_chat(chat_id)
            except Exception as exc:
                logger.info("[%s] не удалось проверить чат %s: %s", tab.name, chat_id, exc)
                continue
            if chat is not None:
                found.append((pid, chat))
        if not found:
            await self._tg(self.bot.send_message, uid,
                           f"❌ Чат {chat_id} не найден ни в одном подключённом аккаунте MAX (/status — какие подключены).",
                           parse_mode=None)
            return
        links = []
        for pid, chat in found:
            ctype = getattr(chat.type, "value", chat.type)
            if ctype == "CHANNEL" and chat.owner != self.tabs[pid].me_id:
                continue  # someone else's channel: nothing can be posted there
            link = Link(pid, chat_id, 0, ctype == "CHAT")
            self._titles[(pid, chat_id)] = f"{await self._chat_name(self.tabs[pid], chat)} · {self.names.get(pid, pid)}"
            links.append(link)
        if not links:
            await self._tg(self.bot.send_message, uid, "❌ Это чужой канал — писать в него нельзя.",
                           parse_mode=None)
            return
        if len(links) == 1:
            if text:
                await self._send_text(links[0], text, user_id=uid)
                return
            self.pending_by_user[uid] = links[0]
            await self._tg(self.bot.send_message, uid,
                           f"✍️ Чат выбран: {self.title(links[0])}\n"
                           "Следующее ваше сообщение (текст, голосовое, кружок, фото/альбом, видео, файл) уйдёт туда. "
                           "/cancel — отмена.", parse_mode=None)
            return
        self._draft = text
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=self.names.get(lk.profile_id, str(lk.profile_id)), callback_data=reply_data(lk))]
            for lk in links])
        await self._tg(self.bot.send_message, uid,
                       f"Чат {chat_id} есть в нескольких аккаунтах. С какого отправить?", reply_markup=kb,
                       parse_mode=None)

    async def pick_chat(self, profile_id: int, chat_id: int, title: str, is_group: bool,
                        user_id: int | None = None) -> None:
        """Chat chosen in the mini app: the user's next message to the bot goes there."""
        uid = self.owner_id if user_id is None else user_id
        link = Link(profile_id, chat_id, 0, is_group)
        if title:
            self._titles[(profile_id, chat_id)] = f"{title} · {self.names.get(profile_id, profile_id)}"
        self._draft = None
        self.pending_by_user[uid] = link
        await self._tg(self.bot.send_message, uid,
                       f"✍️ Чат выбран: {self.title(link)}\n"
                       "Запишите голосовое или кружок (или отправьте фото, видео, файл, текст) — уйдёт туда. "
                       "/cancel — отмена.", parse_mode=None)

    async def _chat_name(self, tab: MaxTab, chat) -> str:
        ctype = getattr(chat.type, "value", chat.type)
        if ctype != "DIALOG":
            return chat.title or f"чат {chat.id}"
        others = [uid for uid in chat.participants if uid != tab.me_id]
        if not others:
            return "Избранное"
        return display_name(await tab.user(others[0]))

    async def _report_send_fail(self, link: Link, tab: MaxTab, exc: Exception) -> None:
        if self.on_send_fail:
            try:
                await self.on_send_fail(link.profile_id, tab, link.chat_id, exc)
            except Exception:  # noqa: BLE001 — a reporting hook must never break replying
                logger.debug("on_send_fail hook упал", exc_info=True)

    def _report_send_ok(self, link: Link) -> None:
        if self.on_send_ok:
            try:
                self.on_send_ok(link.profile_id, link.chat_id)
            except Exception:  # noqa: BLE001
                pass

    async def _send_text(self, link: Link, text: str, user_id: int | None = None) -> None:
        uid = self.owner_id if user_id is None else user_id
        tab = self.tabs.get(link.profile_id)
        if tab is None:
            await self._tg(self.bot.send_message, uid, "❌ Этот профиль сейчас не подключён.", parse_mode=None)
            return
        try:
            async with tab.typing(link.chat_id, human.TEXT, human.pause(human.TEXT, text)) as hold:
                await hold()
                await tab.send(link.chat_id, text)
            logger.info("[%s] сообщение по ссылке отправлено в чат %s", tab.name, link.chat_id)
            self._report_send_ok(link)
            await self._tg(self.bot.send_message, uid, f"✅ Отправлено: {self.title(link)}", parse_mode=None)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] не удалось отправить в MAX", tab.name)
            await self._report_send_fail(link, tab, exc)
            await self._tg(self.bot.send_message, uid, f"❌ Не отправлено в MAX: {exc}", parse_mode=None)

    def _sched_help_text(self) -> str:
        return (
            "⏰ <b>Как отправлять отложенные сообщения прямо из Telegram:</b>\n\n"
            "<b>Способ 1:</b> Ответьте на сообщение клиента командой с временем:\n"
            "• <code>/отложить 18:00 Текст сообщения</code>\n"
            "• <code>/отложить 30м Текст сообщения</code>\n"
            "• <code>/отложить завтра 10:00 Текст</code>\n"
            "• <code>/отложить через 2 часа Текст</code>\n\n"
            "<b>Способ 2:</b> Прикрепите фото, видео, документ или голосовое с подписью:\n"
            "<code>/отложить 18:00 Вот материалы</code>\n\n"
            "<b>Способ 3:</b> Нажмите кнопку «⏰ Отложить» под сообщением клиента."
        )

    async def _collect_schedule_files(self, msgs: list[TgMessage]) -> list[tuple[bytes, str, str]]:
        raw_files: list[tuple[bytes, str, str]] = []
        for x in msgs:
            obj = x.voice or x.video_note or (x.photo[-1] if x.photo else None) or x.sticker or x.video or x.animation or x.audio or x.document
            if not obj:
                continue
            data = await self._download(x)
            if x.voice:
                raw_files.append((data, "voice.ogg", "audio/ogg"))
            elif x.video_note:
                raw_files.append((data, "video_note.mp4", "video/mp4"))
            elif x.photo:
                raw_files.append((data, "photo.jpg", "image/jpeg"))
            elif x.sticker:
                raw_files.append((data, "sticker.webp", "image/webp"))
            elif x.video:
                raw_files.append((data, x.video.file_name or "video.mp4", x.video.mime_type or "video/mp4"))
            elif x.animation:
                raw_files.append((data, x.animation.file_name or "animation.mp4", "video/mp4"))
            elif x.audio:
                raw_files.append((data, x.audio.file_name or "audio.mp3", x.audio.mime_type or "audio/mpeg"))
            elif x.document:
                fname = (x.document.file_name or "").lower()
                mime = (x.document.mime_type or "").lower()
                if fname.endswith(".webp") or mime == "image/webp":
                    raw_files.append((data, "sticker.webp", "image/webp"))
                else:
                    raw_files.append((data, x.document.file_name or "file", x.document.mime_type or "application/octet-stream"))
        return raw_files

    async def _schedule_message(self, link: Link, user_id: int, text: str, when_ms: int, fmt_time: str,
                                msgs: list[TgMessage]) -> None:
        raw_files: list[tuple[bytes, str, str]] = []
        try:
            raw_files = await self._collect_schedule_files(msgs)
        except TooLargeForBot:
            await self._answer(msgs[0], "❌ Файл больше 20 МБ. Чтобы снять ограничение, выполните "
                                        "python max2tg.py tg-api (нужны api_id и api_hash с my.telegram.org).")
            return
        except Exception as exc:  # noqa: BLE001
            await self._answer(msgs[0], f"❌ Не удалось скачать вложение из Telegram: {exc}")
            return

        if not text and not raw_files:
            await self._answer(msgs[0], "⚠️ Пустое сообщение не может быть запланировано.")
            return

        sched = getattr(self.mini, "scheduled", None)
        if sched is None:
            from maxtg.store import Scheduled
            sched = Scheduled()

        title = self.title(link)
        item = sched.add(link.profile_id, link.chat_id, text, when_ms, user_id, title)
        if raw_files:
            sched.save_raw_files(item["id"], raw_files)

        if self.mini and hasattr(self.mini, "notify"):
            self.mini.notify(link.profile_id, link.chat_id)

        f_desc = f" ({len(raw_files)} вл.)" if raw_files else ""
        for x in msgs:
            try:
                await self.bot.set_message_reaction(x.chat.id, x.message_id, [ReactionTypeEmoji(emoji="👍")])
            except TelegramBadRequest:
                pass
        await self._answer(msgs[0], f"⏰ Сообщение запланировано на {fmt_time} для «{title}»{f_desc}")

    async def _send_to_max(self, msgs: list[TgMessage]) -> None:
        head = msgs[0]
        user_id = _extract_uid(head, self.owner_id)

        # 1) User was in pending_scheduled state
        sched_state = self.pending_scheduled.get(user_id)
        if sched_state is not None:
            link = sched_state["link"]
            when_ms = sched_state.get("when")
            fmt_time = sched_state.get("fmt")
            if when_ms is None:
                t_raw = head.text or head.caption or ""
                p = parse_schedule_time(t_raw)
                if not p or not p.get("target"):
                    await self._answer(head, "⚠️ Не удалось распознать время.\nПримеры: <code>18:00</code>, <code>завтра 10:00</code>, <code>1h</code>, <code>30м</code>, <code>через 2 часа</code>.\n/cancel — отмена.", parse_mode=ParseMode.HTML)
                    return
                when_ms = p["target"]
                fmt_time = p["fmt"]
                rest_text = p.get("rest") or ""
                has_media = any(x.photo or x.video or x.voice or x.video_note or x.document or x.audio or x.sticker for x in msgs)
                if rest_text or has_media:
                    self.pending_scheduled.pop(user_id, None)
                    await self._schedule_message(link, user_id, rest_text, when_ms, fmt_time, msgs)
                    return
                sched_state["when"] = when_ms
                sched_state["fmt"] = fmt_time
                await self._answer(head, f"⏰ Время отправки: <b>{fmt_time}</b> для «{self.title(link)}».\nТеперь отправьте сообщение (текст, фото, видео, голосовое, кружок, файл или альбом) — оно будет запланировано на это время.\n/cancel — отмена.", parse_mode=ParseMode.HTML)
                return
            else:
                self.pending_scheduled.pop(user_id, None)
                text = _caption(msgs) or ""
                await self._schedule_message(link, user_id, text, when_ms, fmt_time, msgs)
                return

        # 2) Command /отложить, /later, /schedule
        t_raw = head.text or head.caption or ""
        p = parse_schedule_time(t_raw)
        if p and p.get("has_cmd"):
            link = next((lk for lk in (self.resolve(x.reply_to_message) for x in msgs) if lk), None)
            from_button = link is None and self.pending_by_user.get(user_id) is not None
            if from_button:
                link = self.pending_by_user.pop(user_id, None)
            if link is None:
                if not p.get("target") and not p.get("rest"):
                    await self._answer(head, self._sched_help_text(), parse_mode=ParseMode.HTML)
                else:
                    await self._answer(head, "Чтобы отложить сообщение, ответьте на сообщение клиента (или нажмите «⏰ Отложить» / «↩️ Ответить» под ним).")
                return

            when_ms = p.get("target")
            fmt_time = p.get("fmt")
            rest_text = p.get("rest") or ""
            if not when_ms:
                self.pending_scheduled[user_id] = {"link": link, "when": None, "fmt": None}
                await self._answer(head, f"⏰ На какое время отложить сообщение для: «{self.title(link)}»?\n\n"
                                         "Напишите время в ответ, например:\n"
                                         "• <code>18:00</code> (сегодня)\n"
                                         "• <code>завтра 10:00</code>\n"
                                         "• <code>1h</code> или <code>30м</code>\n"
                                         "• <code>через 2 часа</code>\n\n"
                                         "Или отправьте время сразу с текстом/файлом:\n"
                                         "<code>18:00 Привет!</code>\n"
                                         "/cancel — отмена.", parse_mode=ParseMode.HTML)
                return

            has_media = any(x.photo or x.video or x.voice or x.video_note or x.document or x.audio or x.sticker for x in msgs)
            if rest_text or has_media:
                await self._schedule_message(link, user_id, rest_text, when_ms, fmt_time, msgs)
                return
            else:
                self.pending_scheduled[user_id] = {"link": link, "when": when_ms, "fmt": fmt_time}
                await self._answer(head, f"⏰ Время отправки: <b>{fmt_time}</b> для «{self.title(link)}».\nТеперь отправьте сообщение (текст, фото, видео, голосовое, кружок, файл или альбом) — оно уйдёт клиенту в это время.\n/cancel — отмена.", parse_mode=ParseMode.HTML)
                return

        # an explicit swipe-reply wins; otherwise use the chat chosen with the button
        link = next((lk for lk in (self.resolve(x.reply_to_message) for x in msgs) if lk), None)
        from_button = link is None and self.pending_by_user.get(user_id) is not None
        if from_button:
            link = self.pending_by_user.pop(user_id, None)  # one message (or one album) per press
        if link is None:
            await self._answer(head, "Нажмите «↩️ Ответить» под сообщением (или смахните его влево) и отправьте ответ.")
            return
        tab = self.tabs.get(link.profile_id)
        if tab is None:
            if from_button:
                self.pending_by_user[user_id] = link
            name = self.names.get(link.profile_id, link.profile_id)
            await self._answer(head, f"❌ Профиль «{name}» сейчас не подключён (закрыт или вкладка MAX не открыта).")
            return
        reply_to = link.message_id if link.is_group and link.message_id else None
        kind, media_s = _activity(msgs)
        lock = self._max_chat_locks.setdefault((link.profile_id, link.chat_id), asyncio.Lock())
        async with lock:
            try:
                # «печатает…» / «записывает голосовое…» in MAX while uploading, then the message
                failed = 0
                async with tab.typing(link.chat_id, kind, human.pause(kind, _caption(msgs), media_s)) as hold:
                    attaches: list[dict] = []
                    text: str | None = None
                    for x in msgs:
                        try:
                            attach, t = await self._outgoing(tab, x)
                        except TooLargeForBot:
                            raise  # handled by the outer except (the «>20 МБ» answer)
                        except Exception as exc:  # noqa: BLE001 — one failed item must not drop the whole album
                            failed += 1
                            logger.warning("[%s] вложение из Telegram не переслано: %s", tab.name, exc)
                            continue
                        if attach is not None:
                            attaches.append(attach)
                        text = text or t
                    if not attaches and not text:
                        if failed:  # everything we had was media and none of it downloaded
                            raise DownloadFailed(failed)
                        raise NothingToSend()
                    await hold()
                    await self._send_with_voice_fallback(tab, link, text, attaches, reply_to, msgs)
                if failed:  # some items went through, some didn't — tell the operator so they can resend the rest
                    await self._answer(head, f"⚠️ Переслано, но {failed} вложение(я) не удалось скачать из Telegram — отправьте их ещё раз.")
                logger.info("[%s] ответ отправлен в чат %s (%s)", tab.name, link.chat_id,
                            ", ".join(_attach_name(a) for a in attaches) or "текст")
                self._report_send_ok(link)
            except NothingToSend:
                await self._answer(head, "Этот тип сообщения в MAX отправить нельзя. Поддерживаются: текст, "
                                         "голосовое, кружок, фото, видео, файл.")
                if from_button:
                    self.pending_by_user[user_id] = link
                return
            except TooLargeForBot:
                if from_button:
                    self.pending_by_user[user_id] = link
                await self._answer(head, "❌ Файл больше 20 МБ. Чтобы снять ограничение, выполните "
                                         "python max2tg.py tg-api (нужны api_id и api_hash с my.telegram.org).")
                return
            except DownloadFailed:
                if from_button:
                    self.pending_by_user[user_id] = link
                await self._answer(head, "❌ Не удалось скачать вложение из Telegram — попробуйте отправить ещё раз.")
                return
            except Exception as exc:  # noqa: BLE001 - report everything to the user
                if from_button:
                    self.pending_by_user[user_id] = link
                logger.exception("[%s] не удалось отправить в MAX", tab.name)
                await self._report_send_fail(link, tab, exc)
                again = "\nВыбор чата сохранён — можно просто отправить ещё раз." if from_button else ""
                await self._answer(head, f"❌ Не отправлено в MAX: {exc}{again}")
                return
        for x in msgs:
            try:
                await self.bot.set_message_reaction(x.chat.id, x.message_id, [ReactionTypeEmoji(emoji="👍")])
            except TelegramBadRequest:
                await self._answer(x, "✅ Отправлено")

    async def _send_with_voice_fallback(self, tab: MaxTab, link: Link, text: str | None, attaches: list[dict],
                                        reply_to: int | None, msgs: list[TgMessage]) -> None:
        try:
            await tab.send(link.chat_id, text, attaches, reply_to=reply_to)
        except MaxError as exc:
            voice_msg = next((x for x in msgs if x.voice), None)
            if "not.ready" not in exc.code or voice_msg is None:
                raise
            # MAX did not accept it as a voice message: deliver the recording as an audio file instead
            logger.warning("[%s] MAX не принял голосовое (%s) — отправляю аудиофайлом", tab.name, exc)
            data = await self._download(voice_msg)
            await tab.send(link.chat_id, text, [await tab.upload_file(data, "голосовое.ogg")], reply_to=reply_to)
            await self._answer(voice_msg, "⚠️ MAX не принял запись как голосовое — отправил её аудиофайлом.")

    async def _answer(self, m: TgMessage, text: str, parse_mode: Any = None) -> None:
        await self._tg(self.bot.send_message, m.chat.id, text, reply_to_message_id=m.message_id, parse_mode=parse_mode)

    async def _outgoing(self, tab: MaxTab, m: TgMessage) -> tuple[dict | None, str | None]:
        text = m.text or m.caption
        if m.voice:
            return await attach_for_max(tab, "voice", await self._download(m), "voice.ogg", m.voice.duration), text
        if m.video_note:
            data = await self._download(m)
            return await attach_for_max(tab, "video_note", data, "video_note.mp4", m.video_note.duration), text
        if m.photo:
            return await attach_for_max(tab, "photo", await self._download(m), "photo.jpg"), text
        if m.sticker:
            data = await self._download(m)
            return await attach_for_max(tab, "sticker", data, "sticker.webp"), text
        if m.video:
            return await attach_for_max(tab, "video", await self._download(m), m.video.file_name or "video.mp4"), text
        if m.animation:
            data = await self._download(m)
            return await attach_for_max(tab, "video", data, m.animation.file_name or "animation.mp4"), text
        if m.audio:
            return await attach_for_max(tab, "file", await self._download(m), m.audio.file_name or "audio.mp3"), text
        if m.document:
            fname = (m.document.file_name or "").lower()
            mime = (m.document.mime_type or "").lower()
            if fname.endswith(".webp") or mime == "image/webp":
                data = await self._download(m)
                return await attach_for_max(tab, "sticker", data, "sticker.webp"), text
            return await attach_for_max(tab, "file", await self._download(m), m.document.file_name or "file"), text
        if m.poll or m.location or m.contact or m.dice:
            return None, None
        return None, text

    async def _download(self, m: TgMessage) -> bytes:
        obj = m.voice or m.video_note or (m.photo[-1] if m.photo else None) or m.sticker or m.video or m.animation \
            or m.audio or m.document
        size = getattr(obj, "file_size", None) or 0
        if size > TG_DOWNLOAD_LIMIT:
            if not self.big:
                with contextlib.suppress(Exception):
                    from maxtg.app import _start_big_files
                    self.big = await _start_big_files(
                        self.owner_id,
                        bot_token_override=str(getattr(self.bot, "token", "") or "").strip() or None,
                    )
            if not self.big:
                raise TooLargeForBot()
            return await self.big.download(m.chat.id, m.message_id)
        # Time-box + retry the Telegram download. Without a timeout a stuck download hangs forever and, as they
        # pile up, exhausts the bot's connection pool — then NOTHING downloads until the bot is restarted.
        last: Exception | None = None
        for attempt in range(3):
            try:
                buf = io.BytesIO()
                await asyncio.wait_for(self.bot.download(obj.file_id, destination=buf), DOWNLOAD_TIMEOUT)
                data = buf.getvalue()
                if data:
                    return data
                last = RuntimeError("Telegram вернул пустой файл")
            except asyncio.TimeoutError as exc:
                last = exc
                logger.warning("загрузка из Telegram — таймаут (попытка %d/3)", attempt + 1)
            except Exception as exc:  # noqa: BLE001 — transient Telegram/network error; retry
                last = exc
                logger.warning("загрузка из Telegram не удалась (попытка %d/3): %s", attempt + 1, exc)
            await asyncio.sleep(0.6 * (attempt + 1))
        raise last or RuntimeError("не удалось скачать файл из Telegram")


def shown_in_app(chat_type: Any, owner: Any, me: Any, *, chat_id: Any = None) -> bool:
    """Allow human personal dialogs and groups where this profile can write (`owner == me`).
    All bots (`BOT`) and broadcast channels (`CHANNEL`) are hidden everywhere."""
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
        if owner is None or me is None:
            return False
        try:
            owner_i, me_i = int(owner), int(me)
        except (TypeError, ValueError):
            return False
        return owner_i > 0 and me_i > 0 and owner_i == me_i
    return True


READ_PREFIX = "rd:"
UNREAD_PREFIX = "un:"
LIKE_PREFIX = "rx:"
CALL_PREFIX = "cl:"
HANGUP_PREFIX = "hu:"
STT_PREFIX = "st:"


def card_data(prefix: str, link: Link) -> str:
    return f"{prefix}{link.profile_id}:{link.chat_id}:{link.message_id}"


def parse_card_data(data: str | None) -> tuple[str, int, int, int] | None:
    if not data or data[:3] not in (READ_PREFIX, UNREAD_PREFIX, LIKE_PREFIX, CALL_PREFIX, HANGUP_PREFIX, STT_PREFIX):
        return None
    try:
        pid, chat_id, msg_id = data[3:].split(":")
        return data[:3], int(pid), int(chat_id), int(msg_id)
    except ValueError:
        return None


def reply_data(link: Link) -> str:
    return f"{REPLY_PREFIX}{link.profile_id}:{link.chat_id}:{link.message_id}:{int(link.is_group)}"


def reply_button(link: Link) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="↩️ Ответить",
                                                                       callback_data=reply_data(link))]])


def parse_reply_data(data: str | None) -> Link | None:
    if not data or not data.startswith(REPLY_PREFIX):
        return None
    try:
        pid, chat_id, msg_id, group = data[len(REPLY_PREFIX):].split(":")
        return Link(int(pid), int(chat_id), int(msg_id), group == "1")
    except ValueError:
        return None


SCHED_PREFIX = "sc:"


def sched_data(link: Link) -> str:
    return f"{SCHED_PREFIX}{link.profile_id}:{link.chat_id}:{link.message_id}:{int(link.is_group)}"


def parse_sched_data(data: str | None) -> Link | None:
    if not data or not data.startswith(SCHED_PREFIX):
        return None
    try:
        pid, chat_id, msg_id, group = data[len(SCHED_PREFIX):].split(":")
        return Link(int(pid), int(chat_id), int(msg_id), group == "1")
    except ValueError:
        return None


def parse_schedule_time(raw: str, now: datetime.datetime | None = None) -> dict | None:
    now = now or datetime.datetime.now()
    text = (raw or "").strip()
    cmd_m = re.match(r"^/(?:отложить|later|schedule|sched|отложка)(?:@\w+)?(?:\s+(.*))?$", text, re.IGNORECASE | re.DOTALL)
    has_cmd = False
    if cmd_m:
        has_cmd = True
        text = (cmd_m.group(1) or "").strip()
        if not text:
            return {"has_cmd": True, "target": None, "rest": "", "fmt": ""}

    dt = None
    rest = text

    # 1) Relative: через / in
    rel_in = re.match(r"^(?:через|in)\s+(\d+(?:[.,]\d+)?)\s*(h|ч|час|часа|часов|hours?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
    if rel_in:
        val = float(rel_in.group(1).replace(",", "."))
        dt = now + datetime.timedelta(hours=val)
        rest = rel_in.group(3).strip()

    if not dt:
        rel_in_m = re.match(r"^(?:через|in)\s+(\d+)\s*(m|м|мин|минут|минуты|minutes?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_in_m:
            dt = now + datetime.timedelta(minutes=int(rel_in_m.group(1)))
            rest = rel_in_m.group(3).strip()

    if not dt:
        rel_in_d = re.match(r"^(?:через|in)\s+(\d+)\s*(d|д|дн|дней|дня|days?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_in_d:
            dt = now + datetime.timedelta(days=int(rel_in_d.group(1)))
            rest = rel_in_d.group(3).strip()

    if not dt:
        rel_in_word = re.match(r"^(?:через|in)\s+(час|hour)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_in_word:
            dt = now + datetime.timedelta(hours=1)
            rest = rel_in_word.group(2).strip()

    if not dt:
        rel_in_word = re.match(r"^(?:через|in)\s+(полчаса|half\s+an?\s+hour)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_in_word:
            dt = now + datetime.timedelta(minutes=30)
            rest = rel_in_word.group(2).strip()

    # 2) Short relative: 1h, 2ч, 30m, 15м
    if not dt:
        rel_h = re.match(r"^(\d+(?:[.,]\d+)?)\s*(h|ч|час|часа|часов|hours?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_h:
            val = float(rel_h.group(1).replace(",", "."))
            dt = now + datetime.timedelta(hours=val)
            rest = rel_h.group(3).strip()

    if not dt:
        rel_m = re.match(r"^(\d+)\s*(m|м|мин|минут|минуты|minutes?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_m:
            dt = now + datetime.timedelta(minutes=int(rel_m.group(1)))
            rest = rel_m.group(3).strip()

    if not dt:
        rel_d = re.match(r"^(\d+)\s*(d|д|дн|дней|дня|days?)\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if rel_d:
            dt = now + datetime.timedelta(days=int(rel_d.group(1)))
            rest = rel_d.group(3).strip()

    # 3) Tomorrow / day after tomorrow / today
    if not dt:
        tm_m = re.match(r"^(завтра|tomorrow)(?:\s+(?:в|at))?(?:\s+(\d{1,2})[:.-](\d{2}))?\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if tm_m:
            d = now.date() + datetime.timedelta(days=1)
            h = int(tm_m.group(2)) if tm_m.group(2) else 9
            mi = int(tm_m.group(3)) if tm_m.group(3) else 0
            dt = datetime.datetime.combine(d, datetime.time(h, mi))
            rest = tm_m.group(4).strip()

    if not dt:
        ptm_m = re.match(r"^(послезавтра)(?:\s+(?:в|at))?(?:\s+(\d{1,2})[:.-](\d{2}))?\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if ptm_m:
            d = now.date() + datetime.timedelta(days=2)
            h = int(ptm_m.group(2)) if ptm_m.group(2) else 9
            mi = int(ptm_m.group(3)) if ptm_m.group(3) else 0
            dt = datetime.datetime.combine(d, datetime.time(h, mi))
            rest = ptm_m.group(4).strip()

    if not dt:
        tod_m = re.match(r"^(сегодня|today)(?:\s+(?:в|at))?\s+(\d{1,2})[:.-](\d{2})\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if tod_m:
            d = now.date()
            h = int(tod_m.group(2))
            mi = int(tod_m.group(3))
            dt = datetime.datetime.combine(d, datetime.time(h, mi))
            rest = tod_m.group(4).strip()

    # 4) Specific date + optional time: 18.10, 18.10.2026, 2026-10-18
    if not dt:
        date_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{1,2})[:.-](\d{2}))?\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if date_iso:
            y, m, d = int(date_iso.group(1)), int(date_iso.group(2)), int(date_iso.group(3))
            h = int(date_iso.group(4)) if date_iso.group(4) else 9
            mi = int(date_iso.group(5)) if date_iso.group(5) else 0
            dt = datetime.datetime(y, m, d, h, mi)
            rest = date_iso.group(6).strip()

    if not dt:
        date_ru = re.match(r"^(\d{1,2})[./](\d{1,2})(?:[./](\d{2,4}))?(?:\s+(?:в\s+)?(\d{1,2})[:.-](\d{2}))?\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if date_ru and (date_ru.group(3) or date_ru.group(4) or int(date_ru.group(2)) > 12 or int(date_ru.group(1)) > 23):
            d, m = int(date_ru.group(1)), int(date_ru.group(2))
            y = int(date_ru.group(3)) if date_ru.group(3) else now.year
            if y < 100: y += 2000
            h = int(date_ru.group(4)) if date_ru.group(4) else 9
            mi = int(date_ru.group(5)) if date_ru.group(5) else 0
            dt = datetime.datetime(y, m, d, h, mi)
            if dt < now and not date_ru.group(3):
                dt = datetime.datetime(y + 1, m, d, h, mi)
            rest = date_ru.group(6).strip()

    # 5) Absolute time of day: 18:00, 09:30, 18.00, 18-00
    if not dt:
        time_m = re.match(r"^(\d{1,2})[:.-](\d{2})\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if time_m:
            h, mi = int(time_m.group(1)), int(time_m.group(2))
            if 0 <= h <= 23 and 0 <= mi <= 59:
                target = datetime.datetime.combine(now.date(), datetime.time(h, mi))
                if target <= now:
                    target += datetime.timedelta(days=1)
                dt = target
                rest = time_m.group(3).strip()

    # 6) Fallback date if only dd.mm without time:
    if not dt:
        date_simple = re.match(r"^(\d{1,2})[./](\d{1,2})\b\s*(.*)$", text, re.IGNORECASE | re.DOTALL)
        if date_simple:
            d, m = int(date_simple.group(1)), int(date_simple.group(2))
            if 1 <= d <= 31 and 1 <= m <= 12:
                y = now.year
                dt = datetime.datetime(y, m, d, 9, 0)
                if dt < now:
                    dt = datetime.datetime(y + 1, m, d, 9, 0)
                rest = date_simple.group(3).strip()

    if not dt:
        if has_cmd:
            return {"has_cmd": True, "target": None, "rest": text, "fmt": ""}
        return None

    now_d = now.date()
    dt_d = dt.date()
    t_str = f"{dt.hour:02d}:{dt.minute:02d}"
    if dt_d == now_d:
        fmt = f"сегодня в {t_str}"
    elif dt_d == now_d + datetime.timedelta(days=1):
        fmt = f"завтра в {t_str}"
    else:
        fmt = f"{dt.day:02d}.{dt.month:02d}.{dt.year} в {t_str}"

    return {"has_cmd": has_cmd, "target": int(dt.timestamp() * 1000), "rest": rest, "fmt": fmt}


class DownloadFailed(Exception):
    """Every attachment in the message failed to download from Telegram (after retries)."""


class TooLargeForBot(Exception):
    pass


class NothingToSend(Exception):
    """Stickers, polls, locations...: MAX gets nothing."""


def _activity(msgs: list[TgMessage]) -> tuple[str, float | None]:
    """What MAX shows while we «prepare» these Telegram messages, and how long the recording is."""
    for m in msgs:
        if getattr(m, "voice", None):
            return human.AUDIO, m.voice.duration
        if getattr(m, "video_note", None):
            return human.VIDEO_MSG, m.video_note.duration
    if any(getattr(m, "video", None) or getattr(m, "animation", None) for m in msgs):
        return human.VIDEO, None
    if any(getattr(m, "photo", None) or getattr(m, "sticker", None) for m in msgs):
        return human.PHOTO, None
    if any(getattr(m, "document", None) or getattr(m, "audio", None) for m in msgs):
        return human.FILE, None
    return human.TEXT, None


def _caption(msgs: list[TgMessage]) -> str | None:
    return next((m.text or m.caption for m in msgs if m.text or m.caption), None)


def _attach_name(a: dict) -> str:
    t = getattr(a.get("_type"), "value", a.get("_type"))
    return "кружок" if t == "VIDEO" and a.get("videoType") == 1 else str(t).lower()


def _to_jpeg(data: bytes) -> bytes:
    """MAX serves photos as WEBP; Telegram shows JPEG most reliably."""
    if data[:3] == b"\xff\xd8\xff":
        return data
    try:
        from PIL import Image

        img = Image.open(io.BytesIO(data))
        if img.mode not in ("RGB", "L"):
            img = img.convert("RGB")
        out = io.BytesIO()
        img.save(out, "JPEG", quality=92)
        return out.getvalue()
    except Exception:
        return data


def _kind_ru(kind: str) -> str:
    return {"PHOTO": "фото", "AUDIO": "голосовое", "VIDEO": "видео", "FILE": "файл"}.get(kind, kind.lower())


def _call_note(a) -> str:
    kind = "видеозвонок" if getattr(getattr(a, "call_type", None), "value", "") == "VIDEO" else "звонок"
    hang = getattr(getattr(a, "hangup_type", None), "value", "")
    status = {"MISSED": "пропущенный", "REJECTED": "отклонённый", "CANCELED": "отменённый"}.get(hang, "")
    return f"📞 {status} {kind}".replace("  ", " ")


async def watch_call_in_tg(tab: Any, status_msg: Any, hup_kb: InlineKeyboardMarkup | None = None) -> None:
    """Poll tab.call_status_info() in the background and update the Telegram call status message on phase changes."""
    if not status_msg or not hasattr(tab, "call_status_info"):
        return
    last_phase = None
    for _ in range(45):
        await asyncio.sleep(1.5)
        try:
            info = await tab.call_status_info()
        except Exception:
            break
        if not isinstance(info, dict):
            break
        phase = info.get("phase")
        in_call = bool(info.get("in_call"))
        if not in_call:
            reason_text = info.get("reason_text") or info.get("status_text") or "🔴 Звонок завершён"
            try:
                await status_msg.edit_text(f"<b>{reason_text}</b>", parse_mode=ParseMode.HTML)
            except Exception:
                pass
            return
        if phase != last_phase:
            last_phase = phase
            st_line = info.get("status_text") or "📞 Идёт вызов…"
            try:
                await status_msg.edit_text(
                    f"📞 <b>Звонок по API</b>\n"
                    f"Статус: <b>{st_line}</b>\n"
                    f"<i>Профиль Dolphin не переключается, микрофон и камера не используются.</i>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=hup_kb,
                )
            except Exception:
                pass
