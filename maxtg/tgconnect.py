"""
Connect a user's own Telegram account through the bot: a short conversation (phone → code → 2FA
password if set). The resulting Telethon session is stored in that user's profile (vault users).

Each user runs /connect in the bot, sends their phone, then the login code Telegram sends them, and —
if they have two-step verification — their password. Nothing is sent from their account; it is only
used to read their chats and forward chosen content into MAX.
"""

from __future__ import annotations

import asyncio
import logging
import html
import io
import re

import segno
from aiogram.enums import ParseMode
from aiogram.types import BufferedInputFile
from telethon import TelegramClient
from telethon.errors import PhoneCodeExpiredError, PhoneCodeInvalidError, SessionPasswordNeededError
from telethon.sessions import StringSession
from telethon.tl.functions.auth import ResendCodeRequest
from telethon.tl.types import User

from maxtg import vault

logger = logging.getLogger(__name__)


def _qr_png(url: str) -> bytes:
    buf = io.BytesIO()
    segno.make(url, error="m").save(buf, kind="png", scale=8, border=3)
    return buf.getvalue()

SPACES = ("Пришлите код сюда <b>цифрами через пробел</b> (например <b>1 2 3 4 5</b>) — "
          "если прислать слитно, Telegram посчитает это кодом в переписке и аннулирует его.")
RESEND_WORDS = {"повтор", "повторить", "повторно", "resend", "снова", "ещё", "еще",
                "ещё раз", "еще раз", "смс", "sms", "звонок"}


def _describe(sent) -> str:
    """Where Telegram sent the login code, from the SentCode type."""
    n = type(getattr(sent, "type", None)).__name__.lower()
    if "app" in n:
        return ("в приложение Telegram — откройте Telegram на телефоне, где этот номер уже залогинен, "
                "там служебный чат «Telegram» со свежим кодом (это НЕ СМС)")
    if "sms" in n:
        return "по СМС на этот номер"
    if "call" in n:
        return "звонком — ответьте на входящий, код продиктуют (или это последние цифры номера звонящего)"
    return "в Telegram"


def _next_hint(sent) -> str:
    nt = type(getattr(sent, "next_type", None)).__name__.lower()
    if "sms" in nt:
        return "\n\nНе пришёл? Отправьте слово «повтор» — вышлю по СМС."
    if "call" in nt:
        return "\n\nНе пришёл? Отправьте слово «повтор» — поступит звонок с кодом."
    return "\n\nНе пришёл? Отправьте слово «повтор»."


class TgConnect:
    """In-memory state of in-progress logins, keyed by Telegram user id."""

    def __init__(self, on_finish=None) -> None:
        self.flows: dict[int, dict] = {}
        self.on_finish = on_finish

    @staticmethod
    def _api() -> tuple[str | None, str | None]:
        return vault.tg_api()  # fixed app credentials; the same pair logs into any account

    def ready(self) -> bool:
        api_id, api_hash = self._api()
        return bool(api_id and api_hash)

    def awaiting(self, uid: int) -> bool:
        return uid in self.flows

    def begin(self, uid: int) -> None:
        self.flows[uid] = {"step": "phone"}

    async def cancel(self, uid: int) -> None:
        flow = self.flows.pop(uid, None)
        if not flow:
            return
        task = flow.get("task")
        if task:
            task.cancel()
        if flow.get("client"):
            try:
                await flow["client"].disconnect()
            except Exception:  # noqa: BLE001
                pass

    async def begin_qr(self, uid: int, bot, chat_id: int) -> tuple[str, str | None]:
        """Start a QR login: a background task sends the QR image, refreshes it, and finishes the login."""
        api_id, api_hash = self._api()
        if not (api_id and api_hash):
            return "error", "Администратор ещё не задал api_id/api_hash (my.telegram.org). Напишите ему."
        await self.cancel(uid)
        client = TelegramClient(StringSession(), int(api_id), api_hash, receive_updates=False)
        await client.connect()
        flow = {"step": "qr", "client": client, "bot": bot, "chat": chat_id, "qrmsg": None}
        self.flows[uid] = flow
        flow["task"] = asyncio.create_task(self._qr_loop(uid))
        return "ok", None

    async def _qr_loop(self, uid: int) -> None:
        flow = self.flows.get(uid)
        if not flow:
            return
        client, bot, chat = flow["client"], flow["bot"], flow["chat"]
        caption = ("📱 <b>Вход по QR-коду</b>\n\nНа телефоне откройте Telegram → <b>Настройки → Устройства → "
                   "Подключить устройство</b> и наведите камеру на этот код. Код обновляется сам. /cancel — отмена.")
        try:
            qr = await client.qr_login()
            while True:
                photo = BufferedInputFile(_qr_png(qr.url), filename="qr.png")
                old = flow.get("qrmsg")
                msg = await bot.send_photo(chat, photo, caption=caption, parse_mode=ParseMode.HTML)
                flow["qrmsg"] = msg.message_id
                if old:
                    try:
                        await bot.delete_message(chat, old)
                    except Exception:  # noqa: BLE001
                        pass
                try:
                    await qr.wait(timeout=30)
                    break  # scanned and approved
                except asyncio.TimeoutError:
                    await qr.recreate()  # token expired — new code, same message slot
        except asyncio.CancelledError:
            raise
        except SessionPasswordNeededError:
            flow["step"] = "password"  # 2FA: the text handler takes the password from here
            await bot.send_message(chat, "У вас включена двухэтапная проверка. Пришлите пароль.")
            return
        except Exception as exc:  # noqa: BLE001
            await self.cancel(uid)
            await bot.send_message(chat, f"Не удалось войти по QR: {exc}. Попробуйте снова: /connect")
            return
        if flow.get("qrmsg"):
            try:
                await bot.delete_message(chat, flow["qrmsg"])
            except Exception:  # noqa: BLE001
                pass
        _status, reply = await self._finish(uid)
        await bot.send_message(chat, reply, parse_mode=ParseMode.HTML)
        if self.on_finish:
            try:
                await self.on_finish(bot, uid)
            except Exception as exc:  # noqa: BLE001
                logger.warning("on_finish callback error: %s", exc)

    async def feed(self, uid: int, text: str) -> tuple[str, str]:
        """Handle the user's next message. Returns (status, reply): status is 'more' | 'ok' | 'error'."""
        flow = self.flows.get(uid)
        if not flow:
            return "error", "Входа нет. Нажмите /connect."
        api_id, api_hash = self._api()
        if not (api_id and api_hash):
            self.flows.pop(uid, None)
            return "error", "Администратор ещё не задал api_id/api_hash (my.telegram.org). Напишите ему."
        try:
            if flow["step"] == "qr":
                return "more", ("Отсканируйте QR-код из сообщения выше (Telegram на телефоне → Настройки → "
                                "Устройства → Подключить устройство). Или /connect — заново для входа по номеру.")
            if flow["step"] == "phone":
                phone = re.sub(r"[^\d+]", "", text)
                digits = re.sub(r"\D", "", phone)
                if not phone.startswith("+"):
                    if len(digits) == 10 and digits.startswith("0"):    # Украина, локальный: 0XXXXXXXXX → +380…
                        phone = "+380" + digits[1:]
                    elif len(digits) == 11 and digits.startswith("8"):  # РФ: 8XXXXXXXXXX → +7…
                        phone = "+7" + digits[1:]
                    else:
                        phone = "+" + digits
                if len(re.sub(r"\D", "", phone)) < 10:
                    return "more", ("Не похоже на номер. Пришлите в <b>международном формате</b> с кодом страны: "
                                    "<b>+380671234567</b>.")
                client = TelegramClient(StringSession(), int(api_id), api_hash, receive_updates=False)
                await client.connect()
                sent = await client.send_code_request(phone)
                flow.update(client=client, phone=phone, hash=sent.phone_code_hash, step="code")
                return "more", (f"Номер: <b>{html.escape(phone)}</b> — если он неверный, /connect заново.\n"
                                f"Код отправлен {_describe(sent)}.\n\n{SPACES}{_next_hint(sent)}")
            if flow["step"] == "code":
                if text.strip().lower() in RESEND_WORDS:  # выслать другим способом (СМС/звонок)
                    try:
                        sent = await flow["client"](ResendCodeRequest(flow["phone"], flow["hash"]))
                    except Exception as exc:  # noqa: BLE001
                        m = str(exc).lower()
                        if "already used" in m or "available options" in m or "all available" in m:
                            return "more", ("Telegram уже выслал код <b>всеми способами</b> (и в приложение, и по СМС) — "
                                            "больше вариантов нет. Не запрашивайте заново, а введите <b>последний</b> "
                                            "пришедший код: ищите его в приложении Telegram (служебный чат «Telegram» "
                                            "на телефоне с этим номером) и в СМС. Цифры через пробел. "
                                            "Если совсем ничего не пришло — Telegram временно ограничил отправку, "
                                            "подождите ~час и /connect один раз.")
                        return "more", (f"Повторно выслать не вышло ({exc}). Подождите минуту и снова «повтор», "
                                        "либо /connect заново.")
                    flow["hash"] = sent.phone_code_hash
                    return "more", f"Выслал код заново {_describe(sent)}.\n\n{SPACES}"
                code = re.sub(r"\D", "", text)
                if not code:
                    return "more", "Не вижу цифр кода. " + SPACES
                try:
                    await flow["client"].sign_in(flow["phone"], code, phone_code_hash=flow["hash"])
                except SessionPasswordNeededError:
                    flow["step"] = "password"
                    return "more", "У вас включена двухэтапная проверка. Пришлите пароль."
                except PhoneCodeInvalidError:
                    return "more", "Неверный код. Пришлите ещё раз — цифры через пробел (1 2 3 4 5)."
                except PhoneCodeExpiredError:
                    sent = await flow["client"].send_code_request(flow["phone"])  # код сгорел — шлём новый
                    flow["hash"] = sent.phone_code_hash
                    return "more", ("Код устарел — отправил новый. Пришлите его <b>цифрами через пробел</b> "
                                    "(1 2 3 4 5), не слитно.")
                return await self._finish(uid)
            if flow["step"] == "password":
                await flow["client"].sign_in(password=text)
                return await self._finish(uid)
        except Exception as exc:  # noqa: BLE001
            await self.cancel(uid)
            return "error", f"Не удалось войти: {exc}. Попробуйте снова: /connect"
        return "error", "Непонятный шаг. /connect"

    async def _finish(self, uid: int) -> tuple[str, str]:
        flow = self.flows.pop(uid)
        client = flow["client"]
        try:
            me = await client.get_me()
            if not isinstance(me, User) or me.bot:
                return "error", "Это не пользовательский аккаунт."
            session = client.session.save()
        finally:
            await client.disconnect()
        name = " ".join(x for x in (me.first_name, me.last_name) if x) or str(me.id)
        phone = ("+" + me.phone) if getattr(me, "phone", None) else (flow.get("phone") or "")
        u = vault.get_user(uid) or {"role": "user", "accounts": []}
        u["tg_session"] = session
        u["tg_name"] = name
        u["tg_phone"] = phone
        vault.save_user(uid, u)
        logger.info("пользователь id %s подключил свой Telegram (%s)", uid, name)
        who = html.escape(name) + (f" ({html.escape(phone)})" if phone else "")
        return "ok", f"✅ Telegram подключён: {who}. Откройте мини-приложение (/app) — там будут ваши Telegram-чаты."
