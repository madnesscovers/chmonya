"""
Large files for the same bot through MTProto (Telethon): the Bot API caps bots at 20 MB downloads
and 50 MB uploads, MTProto allows up to 2 GB. Needs api_id/api_hash from my.telegram.org.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
from collections.abc import Callable
from typing import Any

from telethon import Button, TelegramClient
from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyError,
    AuthKeyInvalidError,
    AuthKeyPermEmptyError,
    AuthKeyUnregisteredError,
    SessionExpiredError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)
from telethon.sessions import StringSession
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeFilename, DocumentAttributeVideo

logger = logging.getLogger(__name__)

MTPROTO_LIMIT = 2000 * 1024 * 1024

_BAD_SESSION_ERRORS = (
    AuthKeyDuplicatedError,
    AuthKeyError,
    AuthKeyInvalidError,
    AuthKeyPermEmptyError,
    AuthKeyUnregisteredError,
    SessionExpiredError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)


def _bot_id_from_token(bot_token: str) -> int | None:
    prefix = (bot_token or "").strip().split(":", 1)[0]
    return int(prefix) if prefix.isdigit() else None


class BigFiles:
    def __init__(
        self,
        api_id: int,
        api_hash: str,
        bot_token: str,
        session: str | None,
        *,
        on_session_save: Callable[[str], Any] | None = None,
    ) -> None:
        self._api_id = int(api_id)
        self._api_hash = str(api_hash)
        self._token = str(bot_token)
        self._expected_bot_id = _bot_id_from_token(self._token)
        self._initial_session = str(session or "").strip()
        self._on_session_save = on_session_save
        self._lock = asyncio.Lock()
        self.client = self._make_client(self._initial_session)

    def _make_client(self, session_str: str) -> TelegramClient:
        return TelegramClient(
            StringSession(session_str or ""),
            self._api_id,
            self._api_hash,
            receive_updates=False,
        )

    def _persist_session(self, saved: str) -> None:
        if saved and self._on_session_save is not None:
            try:
                self._on_session_save(saved)
            except Exception:  # noqa: BLE001
                logger.debug("BigFiles session save callback failed", exc_info=True)

    async def _fresh_relogin(self) -> str:
        with contextlib.suppress(Exception):
            await self.client.disconnect()
        self.client = self._make_client("")
        await self.client.start(bot_token=self._token)
        saved = self.client.session.save()
        self._persist_session(saved)
        return saved

    async def start(self) -> str:
        """Log in as the bot; returns the session string to keep (avoids re-login flood limits).
        Automatically discards stale, duplicated, or wrong-bot sessions and re-authenticates cleanly."""
        async with self._lock:
            try:
                await self.client.start(bot_token=self._token)
                if self._expected_bot_id is not None:
                    me = await self.client.get_me()
                    if getattr(me, "id", None) != self._expected_bot_id:
                        logger.warning(
                            "BigFiles: сохранённая MTProto-сессия принадлежит боту %s вместо %s — пересоздаю сессию",
                            getattr(me, "id", None),
                            self._expected_bot_id,
                        )
                        return await self._fresh_relogin()
                saved = self.client.session.save()
                self._persist_session(saved)
                return saved
            except Exception as exc:  # noqa: BLE001
                if not self._initial_session:
                    raise
                logger.warning("BigFiles: старая MTProto-сессия не подошла (%s) — вхожу с чистой сессией", exc)
                self._initial_session = ""
                return await self._fresh_relogin()

    async def _ensure_connected(self) -> None:
        async with self._lock:
            if not self.client.is_connected():
                await self.client.connect()
            if not await self.client.is_user_authorized():
                await self.client.start(bot_token=self._token)
                self._persist_session(self.client.session.save())

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self.client.disconnect()

    async def download(self, chat_id: int, message_id: int, destination: Any = bytes,
                       progress_callback: Any = None) -> Any:
        last_exc: Exception | None = None
        for attempt in range(2):
            try:
                await self._ensure_connected()
                msg = await self.client.get_messages(chat_id, ids=message_id)
                if msg is None or msg.media is None:
                    if attempt == 0:
                        # Might be logged in under a stale bot session — verify bot identity and relogin if mismatched
                        me = await self.client.get_me()
                        if self._expected_bot_id and getattr(me, "id", None) != self._expected_bot_id:
                            async with self._lock:
                                await self._fresh_relogin()
                            continue
                    raise RuntimeError("сообщение с файлом не найдено")
                data = await self.client.download_media(msg, file=destination, progress_callback=progress_callback)
                if not data and destination is bytes:
                    raise RuntimeError("Telegram вернул пустой файл")
                return data
            except _BAD_SESSION_ERRORS as exc:
                last_exc = exc
                if attempt == 0:
                    logger.warning("BigFiles.download: сессия MTProto сброшена (%s) — переподключаюсь", exc)
                    async with self._lock:
                        await self._fresh_relogin()
                    continue
                raise
            except (ConnectionError, OSError, asyncio.TimeoutError) as exc:
                last_exc = exc
                if attempt == 0:
                    logger.warning("BigFiles.download: соединение MTProto прервалось (%s) — переподключаюсь", exc)
                    async with self._lock:
                        with contextlib.suppress(Exception):
                            await self.client.disconnect()
                    continue
                raise
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("Не удалось скачать файл через MTProto")

    async def send(self, chat_id: int, kind: str, data: "bytes | str", filename: str, duration: int | None,
                   caption_html: str | None, button_data: str | None, reply_to: int | None) -> int:
        """``data`` is the file bytes, OR a path on disk (str) — a big file streamed to a temp file, which
        Telethon uploads straight from disk without loading it all into RAM."""
        last_exc: Exception | None = None
        for attempt in range(2):
            attrs: list = []
            kw: dict = {}
            if kind == "voice":
                attrs.append(DocumentAttributeAudio(duration=duration or 0, voice=True))
                kw["voice_note"] = True
            elif kind == "video_note":
                attrs.append(DocumentAttributeVideo(duration=duration or 0, w=384, h=384, round_message=True))
                kw["video_note"] = True
            elif kind == "video":
                attrs.append(DocumentAttributeVideo(duration=duration or 0, w=0, h=0, supports_streaming=True))
            elif kind == "file":
                kw["force_document"] = True
            if isinstance(data, str):   # disk path → stream from disk; keep our filename via an explicit attribute
                file: Any = data
                attrs.append(DocumentAttributeFilename(filename))
            else:
                file = io.BytesIO(data)
                file.name = filename
            try:
                await self._ensure_connected()
                msg = await self.client.send_file(
                    chat_id, file, caption=caption_html or "", parse_mode="html", attributes=attrs or None,
                    buttons=[Button.inline("↩️ Ответить", button_data.encode())] if button_data else None,
                    reply_to=reply_to, **kw,
                )
                return msg.id
            except _BAD_SESSION_ERRORS as exc:
                last_exc = exc
                if attempt == 0:
                    logger.warning("BigFiles.send: сессия MTProto сброшена (%s) — переподключаюсь", exc)
                    async with self._lock:
                        await self._fresh_relogin()
                    continue
                raise
            except (ConnectionError, OSError, asyncio.TimeoutError) as exc:
                last_exc = exc
                if attempt == 0:
                    logger.warning("BigFiles.send: соединение MTProto прервалось (%s) — переподключаюсь", exc)
                    async with self._lock:
                        with contextlib.suppress(Exception):
                            await self.client.disconnect()
                    continue
                raise
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("Не удалось отправить файл через MTProto")
