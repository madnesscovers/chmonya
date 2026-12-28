"""One-time interactive setup. Secrets go straight to the Windows Credential Manager."""

from __future__ import annotations

import asyncio
import getpass

import aiohttp
from aiogram import Bot
from aiogram.exceptions import TelegramUnauthorizedError
from aiogram.utils.token import TokenValidationError

from maxtg import net, vault
from maxtg.dolphin import Dolphin, DolphinError


def _yes(prompt: str, default: bool) -> bool:
    raw = input(f"{prompt} [{'Д/н' if default else 'д/Н'}]: ").strip().lower()
    return default if not raw else raw in {"д", "да", "y", "yes", "1"}


async def _dolphin_step() -> None:
    have = vault.get(vault.DOLPHIN_TOKEN)
    if have and not _yes("API-токен Dolphin уже сохранён. Заменить?", False):
        token = have
    else:
        token = getpass.getpass("API-токен Dolphin Anty (Dolphin → Настройки → API; ввод скрыт): ").strip()
    async with net.session() as http:
        d = Dolphin(token, http)
        await d.login()
        profiles = await d.profiles()
    vault.put(vault.DOLPHIN_TOKEN, token)
    print(f"✅ Dolphin: профилей — {len(profiles)}")


async def _telegram_step() -> None:
    while True:
        token = getpass.getpass("Токен Telegram-бота от @BotFather (ввод скрыт): ").strip()
        try:
            bot = Bot(token)
        except TokenValidationError:
            print("❌ Это не похоже на токен бота, попробуйте ещё раз")
            continue
        try:
            me = await bot.get_me()
            break
        except TelegramUnauthorizedError:
            print("❌ Telegram отклонил токен, попробуйте ещё раз")
            await bot.session.close()
    try:
        print(f"Бот @{me.username}. Откройте его в Telegram и нажмите «Старт» (жду до 3 минут)…")
        updates = await bot.get_updates(offset=-1, timeout=1)
        offset = updates[-1].update_id + 1 if updates else None
        owner = None
        for _ in range(9):
            for u in await bot.get_updates(offset=offset, timeout=20, allowed_updates=["message"]):
                offset = u.update_id + 1
                if u.message and u.message.from_user and not u.message.from_user.is_bot:
                    owner = u.message.from_user
            if owner:
                break
        if owner is None:
            raise SystemExit("Не дождался сообщения боту. Запустите настройку ещё раз.")
        await bot.get_updates(offset=offset, timeout=0)  # confirm, so the bot does not see /start again
        await bot.send_message(owner.id, "✅ Привязано. Сюда будут приходить сообщения из MAX.")
        vault.put(vault.TG_BOT_TOKEN, token)
        vault.put(vault.TG_OWNER_ID, str(owner.id))
        print(f"✅ Владелец: {owner.full_name} (id {owner.id}). Бот отвечает только ему.")
    finally:
        await bot.session.close()


async def run_setup() -> None:
    print("=== Настройка MAX → Telegram ===")
    print(f"Секреты сохраняются в {vault.store_name()}, в файлы не пишутся.\n")
    try:
        await _dolphin_step()
    except DolphinError as exc:
        raise SystemExit(f"❌ {exc}")
    if vault.get(vault.TG_BOT_TOKEN) and vault.get(vault.TG_OWNER_ID) and not _yes(
            "Telegram-бот уже настроен. Перенастроить?", False):
        pass
    else:
        await _telegram_step()
    groups = _yes("Пересылать также сообщения из групповых чатов? (каналы не пересылаются никогда)", True)
    vault.put(vault.INCLUDE_GROUPS, "1" if groups else "0")
    # choose which Dolphin profiles to mirror (grouped by Dolphin folder); «all» by default
    from maxtg.profiles import run_select
    try:
        await run_select()
    except DolphinError as exc:
        print(f"Выбор профилей пропущен ({exc}); пока мирорятся все. Позже: пункт «Выбрать профили».")
    print("\n✅ Готово. Запуск — пункт «Запустить бота» в меню (или max2tg_run.bat).")


def main() -> None:
    asyncio.run(run_setup())
