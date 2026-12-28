"""One media file -> a MAX attachment of the right kind (shared by the bot replies and the Telegram library)."""

from __future__ import annotations

import hashlib
import logging
from typing import Any

from maxtg.maxweb import MaxError, MaxTab
from maxtg.media import ffmpeg_cache_get, ffmpeg_cache_put, to_max_video_note, to_max_voice, voice_waveform

logger = logging.getLogger(__name__)


COPY_LIMIT = 300 * 1024 * 1024


async def resolve_sender(src: MaxTab, src_chat: int, msg: dict) -> str:
    """Best human name of the original sender for forwarding."""
    from maxtg.card import display_name

    if msg.get("sender_name"):
        return str(msg["sender_name"])

    link = msg.get("link") or {}
    inner = link.get("message") or {}
    if link.get("type") == "FORWARD":
        if link.get("chatName"):
            return str(link["chatName"])
        who = inner.get("sender")
        if who:
            try:
                u = await src.user(int(who)) if hasattr(src, "user") else None
                if u:
                    return display_name(u)
            except Exception:
                pass
            return f"id {who}"

    sender = msg.get("sender")
    if sender:
        if isinstance(sender, str) and not sender.isdigit():
            return sender
        try:
            sender_id = int(sender)
            if sender_id == getattr(src, "me_id", None) and getattr(src, "name", None):
                u = await src.user(sender_id) if hasattr(src, "user") else None
                name = display_name(u) if u else ""
                if name and name != f"id {sender_id}":
                    return name
                return str(src.name)
            u = await src.user(sender_id) if hasattr(src, "user") else None
            if u:
                return display_name(u)
        except Exception:
            pass
        return f"id {sender}"

    try:
        if hasattr(src, "chat"):
            c = await src.chat(src_chat)
            if c and getattr(c, "title", None):
                return str(c.title)
        elif hasattr(src, "find_chat"):
            c = await src.find_chat(src_chat)
            if c and getattr(c, "title", None):
                return str(c.title)
    except Exception:
        pass
    return "неизвестный"


async def copy_message(src: MaxTab, src_chat: int, msg: dict, dst: MaxTab, dst_chat: int,
                       show_sender: bool = False) -> None:
    """A MAX message re-sent from another account (MAX cannot forward between accounts): its text and attachments
    are downloaded through the source profile's browser and uploaded through the target profile's browser."""
    from maxtg import human

    link = msg.get("link") or {}
    inner = link.get("message") or {}
    raw_text = msg.get("text") or (inner.get("text") if link.get("type") == "FORWARD" else "") or None
    own = [(src_chat, msg.get("id"), a) for a in msg.get("attaches") or []]
    if link.get("type") == "FORWARD":
        own += [(src_chat, msg.get("id"), a) for a in inner.get("attaches") or []]
    plan: list[tuple[str, int, Any, dict]] = []
    for chat, mid, a in own:
        kind = a.get("_type")
        if kind == "PHOTO" and a.get("baseUrl"):
            plan.append(("photo", chat, mid, a))
        elif kind == "STICKER" and a.get("url"):
            plan.append(("sticker", chat, mid, a))
        elif kind == "AUDIO" and a.get("url"):
            plan.append(("voice", chat, mid, a))
        elif kind == "VIDEO" and a.get("videoId") is not None:
            plan.append(("video_note" if a.get("videoType") == 1 else "video", chat, mid, a))
        elif kind == "FILE" and a.get("fileId") is not None:
            plan.append(("file", chat, mid, a))
    if not plan and not raw_text:
        raise ValueError("в этом сообщении нечего копировать (стикер, опрос, звонок…)")
    text = raw_text
    if show_sender:
        author = await resolve_sender(src, src_chat, msg)
        header = f"↪️ Переслано от {author}"
        text = f"{header}:\n{text}" if text else header
    first = plan[0][0] if plan else None
    activity = {"voice": human.AUDIO, "video_note": human.VIDEO_MSG, "photo": human.PHOTO, "video": human.VIDEO,
                "sticker": human.PHOTO, "file": human.FILE}.get(first or "", human.TEXT)
    seconds = (plan[0][3].get("duration") or 0) / 1000 if plan else None
    async with dst.typing(dst_chat, activity, human.pause(activity, text, seconds)) as hold:
        attaches = []
        for kind, chat, mid, a in plan:
            if kind == "photo":
                url, name = a["baseUrl"], "photo.jpg"
            elif kind == "sticker":
                url, name = a["url"], "sticker.webp"
            elif kind == "voice":
                url, name = a["url"], "voice.ogg"
            elif kind in ("video", "video_note"):
                url, name = await src.video_url(chat, int(mid), int(a["videoId"])), "video.mp4"
            else:
                url, name = await src.file_url(chat, int(mid), int(a["fileId"])), a.get("name") or "file"
            if not url:
                raise RuntimeError("MAX не дал ссылку на вложение")
            data = await src.download(url, COPY_LIMIT)
            if kind == "photo":
                from maxtg.relay import _to_jpeg
                import asyncio as _aio
                data = await _aio.to_thread(_to_jpeg, data)
            secs = (a.get("duration") or 0) / 1000 or None
            attaches.append(await attach_for_max(dst, kind, data, name, secs))
        await hold()
        await dst.send(dst_chat, text, attaches)


async def attach_for_max(tab: MaxTab, kind: str, data: bytes, filename: str, seconds: float | None = None) -> dict:
    """kind: voice | video_note | photo | video | file."""
    if kind == "voice":
        raw_sha = hashlib.sha256(data).hexdigest()
        bkey = f"voice_bundle_{raw_sha}"
        cached = await ffmpeg_cache_get(bkey)
        if cached is not None:
            ogg_data, meta = cached
            ms = meta.get("ms")
            wave_hex = meta.get("wave")
            wave = bytes.fromhex(wave_hex) if isinstance(wave_hex, str) and wave_hex else None
            return await tab.upload_voice(ogg_data, ms or int((seconds or 1) * 1000), wave=wave)
        voice_ok = False
        try:
            data, ms = await to_max_voice(data)  # MAX rejects Telegram's own OGG files
            voice_ok = True
        except Exception as exc:  # noqa: BLE001
            logger.warning("не удалось перекодировать голосовое (%s), отправляю как есть", exc)
            ms = None
        try:
            wave = await voice_waveform(data)  # the bars under a voice message in MAX
        except Exception as exc:  # noqa: BLE001
            logger.warning("не удалось построить форму волны голосового (%s)", exc)
            wave = None
        eff_ms = ms or int((seconds or 1) * 1000)
        if voice_ok or wave is not None:
            meta_v = {"ms": eff_ms, "wave": wave.hex() if wave else None}
            await ffmpeg_cache_put(bkey, data, meta_v)
            out_sha = hashlib.sha256(data).hexdigest()
            if out_sha != raw_sha:
                await ffmpeg_cache_put(f"voice_bundle_{out_sha}", data, meta_v)
        return await tab.upload_voice(data, eff_ms, wave=wave)
    if kind == "video_note":
        raw_sha = hashlib.sha256(data).hexdigest()
        bkey = f"vnote_bundle_{raw_sha}"
        cached = await ffmpeg_cache_get(bkey)
        if cached is not None:
            prep_data, meta = cached
            cached_ms = meta.get("ms")
            ms = int(seconds * 1000) if seconds else (cached_ms or 1000)
            wave_hex = meta.get("wave")
            wave = bytes.fromhex(wave_hex) if isinstance(wave_hex, str) and wave_hex else None
            is_transcoded = bool(meta.get("transcoded"))
            try:
                return await tab.upload_video_note(prep_data, ms, wave=wave)
            except MaxError as exc:
                if is_transcoded:
                    raise
                logger.info("MAX не принял кружок как есть (%s) — перекодирую", exc)
                trans_data = await to_max_video_note(data)
                await ffmpeg_cache_put(bkey, trans_data, {"ms": ms, "wave": wave_hex, "transcoded": True})
                return await tab.upload_video_note(trans_data, ms, wave=wave)
        ms = int((seconds or 1) * 1000)
        try:
            wave = await voice_waveform(data)  # the bars under a kruzhok, like under a voice message
        except Exception as exc:  # noqa: BLE001 - e.g. a kruzhok without sound
            logger.info("форма волны кружка не построена (%s)", exc)
            wave = None
        wave_hex = wave.hex() if wave else None
        try:
            res = await tab.upload_video_note(data, ms, wave=wave)
            await ffmpeg_cache_put(bkey, data, {"ms": ms, "wave": wave_hex, "transcoded": False})
            return res
        except MaxError as exc:
            logger.info("MAX не принял кружок как есть (%s) — перекодирую", exc)
            trans_data = await to_max_video_note(data)
            await ffmpeg_cache_put(bkey, trans_data, {"ms": ms, "wave": wave_hex, "transcoded": True})
            return await tab.upload_video_note(trans_data, ms, wave=wave)
    if kind == "sticker":
        return await tab.upload_sticker(data, filename or "sticker.webp")
    if kind == "photo":
        return await tab.upload_photo(data, filename or "photo.jpg")
    if kind == "video":
        return await tab.upload_video(data, filename or "video.mp4")
    return await tab.upload_file(data, filename or "file")
