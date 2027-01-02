"""
MAX message -> any Telegram chat the owner picks (Mini App «Переслать в Telegram»).

Telegram's own chat picker does the choosing: the bot stores a "prepared inline message"
(savePreparedInlineMessage) and the page calls WebApp.shareMessage(id). Media must already be on
Telegram's servers, so each file is uploaded once to the owner's chat with the bot (silently), its
file_id is kept and that helper message is deleted right away.

A MAX message with several attachments becomes several parts (Telegram shares one message at a time);
the text goes with the first part.
"""

from __future__ import annotations

import logging
from typing import Any

from aiogram import Bot
from aiogram.types import (
    BufferedInputFile,
    InlineQueryResultArticle,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedDocument,
    InlineQueryResultCachedPhoto,
    InlineQueryResultCachedVideo,
    InlineQueryResultCachedVoice,
    InputTextMessageContent,
)

from maxtg.maxweb import MaxTab, TooBig
from maxtg.relay import TG_UPLOAD_LIMIT, _to_jpeg

logger = logging.getLogger(__name__)

CAPTION_LIMIT = 1024
TEXT_LIMIT = 4096


class Shareable(Exception):
    """Nothing in the message can be forwarded (reason in the message)."""


async def find_message(tab: MaxTab, chat_id: int, message_id: int, time_ms: int) -> dict | None:
    # Fast O(1) direct message-id lookup in Telethon first, then time-window fallbacks.
    if hasattr(tab, "get_message"):
        try:
            direct = await tab.get_message(int(chat_id), int(message_id))
            if isinstance(direct, dict) and str(direct.get("id")) == str(message_id):
                return direct
        except Exception:  # noqa: BLE001
            pass
    want = str(message_id)
    for before, count in ((time_ms + 5_000, 40), (time_ms + 120_000, 80), (None, 80)):
        try:
            for m in await tab.history(chat_id, before, count):
                if str(m.get("id")) == want:
                    return m
        except Exception:  # noqa: BLE001 — a slow/failed page: try the next window instead of failing outright
            continue
    return None


async def prepare(bot: Bot, owner_id: int, tab: MaxTab, chat_id: int, msg: dict) -> tuple[list[dict], list[str]]:
    """Prepared inline messages ({"id", "label"}) for every part of a MAX message, plus skipped notes."""
    text = msg.get("text") or ""
    attaches = list(msg.get("attaches") or [])
    link = msg.get("link") or {}
    media_chat, media_msg = chat_id, msg.get("id")
    if link.get("type") == "FORWARD":
        inner = link.get("message") or {}
        text = text or inner.get("text") or ""
        if not attaches:  # a forwarded message: its media belongs to the message in the current chat
            attaches = list(inner.get("attaches") or [])
            media_chat, media_msg = chat_id, msg.get("id")

    results: list[tuple[Any, str]] = []
    skipped: list[str] = []
    caption_left = text
    for i, a in enumerate(attaches):
        kind = a.get("_type")
        try:
            got = await _upload(bot, owner_id, tab, media_chat, media_msg, a)
        except TooBig as exc:
            skipped.append(f"{_label(a)}: {exc.size // 1048576} МБ — больше лимита Telegram (50 МБ)")
            continue
        except Exception as exc:  # noqa: BLE001
            logger.warning("[%s] пересылка в Telegram: вложение %s не загрузилось: %s", tab.name, kind, exc)
            skipped.append(f"{_label(a)}: не удалось загрузить")
            continue
        if got is None:
            if kind not in ("CONTROL", "INLINE_KEYBOARD"):
                skipped.append(f"{_label(a)}: такой тип переслать нельзя")
            continue
        method, file_id = got
        # a caption fits only 1024 characters: longer text goes as a separate text part
        cap = caption_left if caption_left and len(caption_left) <= CAPTION_LIMIT else None
        if cap:
            caption_left = ""
        rid = f"{media_msg}-{i}"
        results.append((_cached(method, rid, file_id, cap), _label(a)))
    if caption_left:
        for n, start in enumerate(range(0, len(caption_left), TEXT_LIMIT)):
            chunk = caption_left[start:start + TEXT_LIMIT]
            results.insert(n, (InlineQueryResultArticle(
                id=f"{msg.get('id')}-t{n}", title="Текст", description=chunk[:100],
                input_message_content=InputTextMessageContent(message_text=chunk)), "текст"))
    if not results:
        raise Shareable("; ".join(skipped) or "В сообщении нечего пересылать")

    out = []
    for result, label in results:
        prepared = await bot.save_prepared_inline_message(
            user_id=owner_id, result=result, allow_user_chats=True, allow_bot_chats=True,
            allow_group_chats=True, allow_channel_chats=True)
        out.append({"id": prepared.id, "label": label})
    return out, skipped


async def _upload(bot: Bot, owner_id: int, tab: MaxTab, chat_id: int, msg_id: Any, a: dict) -> tuple[str, str] | None:
    """Put one MAX attachment on Telegram's servers; returns (kind, file_id) or None if not forwardable."""
    kind = a.get("_type")
    if kind == "PHOTO" and a.get("baseUrl"):
        data = _to_jpeg(await tab.download(a["baseUrl"], TG_UPLOAD_LIMIT))
        return await _file_id(bot, owner_id, "photo", data, "photo.jpg")
    if kind == "AUDIO" and a.get("url"):
        data = await tab.download(a["url"], TG_UPLOAD_LIMIT)
        return await _file_id(bot, owner_id, "voice", data, "voice.ogg")
    if kind == "VIDEO" and a.get("videoId") is not None:
        url = await tab.video_url(chat_id, int(msg_id), int(a["videoId"]))
        if not url:
            raise RuntimeError("нет ссылки на видео")
        data = await tab.download(url, TG_UPLOAD_LIMIT)
        # inline messages have no round videos: a MAX video note goes as a regular video
        return await _file_id(bot, owner_id, "video", data, "video.mp4")
    if kind == "FILE" and a.get("fileId") is not None:
        if (a.get("size") or 0) > TG_UPLOAD_LIMIT:
            raise TooBig(int(a["size"]))
        url = await tab.file_url(chat_id, int(msg_id), int(a["fileId"]))
        data = await tab.download(url, TG_UPLOAD_LIMIT)
        return await _file_id(bot, owner_id, "document", data, a.get("name") or "file")
    return None


async def _file_id(bot: Bot, owner_id: int, method: str, data: bytes, filename: str) -> tuple[str, str]:
    """Upload to the owner's chat silently, keep (kind, file id), delete the helper message."""
    file = BufferedInputFile(data, filename)
    send = {"photo": bot.send_photo, "voice": bot.send_voice, "video": bot.send_video,
            "document": bot.send_document}[method]
    sent = await send(owner_id, file, disable_notification=True)
    obj = getattr(sent, method, None)
    if method == "photo":
        file_id = sent.photo[-1].file_id
    elif obj is not None:
        file_id = obj.file_id
    else:  # Telegram turned it into something else (e.g. a voice that is not OGG/Opus -> audio/document)
        other = sent.audio or sent.document or sent.video or sent.animation
        if other is None:
            raise RuntimeError("Telegram не принял файл")
        file_id = other.file_id
        method = "audio" if sent.audio else "document" if sent.document else "video"
    try:
        await bot.delete_message(owner_id, sent.message_id)
    except Exception:  # noqa: BLE001 - a leftover helper message is harmless
        pass
    return method, file_id


def _cached(method: str, rid: str, file_id: str, caption: str | None):
    title = {"photo": "Фото", "voice": "Голосовое", "video": "Видео", "audio": "Аудио", "document": "Файл"}[method]
    common: dict[str, Any] = {"id": rid}
    if caption:
        common["caption"] = caption
        common["parse_mode"] = None
    if method == "photo":
        return InlineQueryResultCachedPhoto(photo_file_id=file_id, **common)
    if method == "voice":
        return InlineQueryResultCachedVoice(voice_file_id=file_id, title=title, **common)
    if method == "video":
        return InlineQueryResultCachedVideo(video_file_id=file_id, title=title, **common)
    if method == "audio":
        return InlineQueryResultCachedAudio(audio_file_id=file_id, **common)
    return InlineQueryResultCachedDocument(document_file_id=file_id, title=title, **common)


def _label(a: dict) -> str:
    kind = a.get("_type")
    if kind == "VIDEO" and a.get("videoType") == 1:
        return "кружок"
    if kind == "FILE":
        return f"файл «{a.get('name') or 'file'}»"
    return {"PHOTO": "фото", "AUDIO": "голосовое", "VIDEO": "видео", "STICKER": "стикер", "CONTACT": "контакт",
            "SHARE": "ссылка", "CALL": "звонок", "POLL": "опрос"}.get(kind or "", str(kind).lower())


async def send_to_chat(
    bot: Bot,
    target_chat_id: int,
    tab: MaxTab,
    chat_id: int,
    msg: dict,
    header: str | None = None,
) -> tuple[int, list[str]]:
    """Directly send all parts of a MAX message into a Telegram chat (e.g. the user's chat with the bot).
    Returns (count of messages sent, skipped notes)."""
    text = msg.get("text") or ""
    attaches = list(msg.get("attaches") or [])
    link = msg.get("link") or {}
    media_chat, media_msg = chat_id, msg.get("id")
    if link.get("type") == "FORWARD":
        inner = link.get("message") or {}
        text = text or inner.get("text") or ""
        if not attaches:
            attaches = list(inner.get("attaches") or [])
            media_chat, media_msg = chat_id, msg.get("id")

    skipped: list[str] = []
    sent_count = 0
    full_text = (f"{header}\n\n{text}" if header and text else (header or text or "")).strip()
    caption_left = full_text

    for a in attaches:
        kind = a.get("_type")
        data = None
        filename = ""
        method = ""
        try:
            if kind == "PHOTO" and a.get("baseUrl"):
                data = _to_jpeg(await tab.download(a["baseUrl"], TG_UPLOAD_LIMIT))
                filename = "photo.jpg"
                method = "photo"
            elif kind == "AUDIO" and a.get("url"):
                data = await tab.download(a["url"], TG_UPLOAD_LIMIT)
                filename = "voice.ogg"
                method = "voice"
            elif kind == "VIDEO" and a.get("videoId") is not None:
                url = await tab.video_url(media_chat, int(media_msg), int(a["videoId"]))
                if url:
                    data = await tab.download(url, TG_UPLOAD_LIMIT)
                    filename = "video.mp4"
                    method = "video"
            elif kind == "FILE" and a.get("fileId") is not None:
                if (a.get("size") or 0) > TG_UPLOAD_LIMIT:
                    skipped.append(f"{_label(a)}: {int(a['size']) // 1048576} МБ — больше лимита Telegram (50 МБ)")
                    continue
                url = await tab.file_url(media_chat, int(media_msg), int(a["fileId"]))
                if url:
                    data = await tab.download(url, TG_UPLOAD_LIMIT)
                    filename = a.get("name") or "file"
                    method = "document"

            if data and method:
                file = BufferedInputFile(data, filename)
                cap = caption_left if caption_left and len(caption_left) <= CAPTION_LIMIT else None
                if cap:
                    caption_left = ""
                send = {
                    "photo": bot.send_photo,
                    "voice": bot.send_voice,
                    "video": bot.send_video,
                    "document": bot.send_document,
                }[method]
                kwargs: dict[str, Any] = {"caption": cap, "parse_mode": None} if cap else {}
                try:
                    await send(target_chat_id, file, **kwargs)
                except Exception:
                    file_fallback = BufferedInputFile(data, filename)
                    await bot.send_document(target_chat_id, file_fallback, **kwargs)
                sent_count += 1
            elif kind not in ("CONTROL", "INLINE_KEYBOARD"):
                skipped.append(f"{_label(a)}: такой тип переслать нельзя")
        except TooBig as exc:
            skipped.append(f"{_label(a)}: {exc.size // 1048576} МБ — больше лимита Telegram (50 МБ)")
        except Exception as exc:  # noqa: BLE001
            logger.warning("[%s] прямая пересылка в Telegram: %s не загрузилось: %s", tab.name, kind, exc)
            skipped.append(f"{_label(a)}: не удалось загрузить")

    if caption_left:
        for start in range(0, len(caption_left), TEXT_LIMIT):
            chunk = caption_left[start:start + TEXT_LIMIT]
            await bot.send_message(target_chat_id, chunk, parse_mode=None)
            sent_count += 1

    if sent_count == 0 and not skipped:
        raise Shareable("В сообщении нет содержимого для пересылки")
    return sent_count, skipped

