"""Small interactive helpers shared by the command line (max2tg.py) and the start menu."""

from __future__ import annotations

import getpass

from maxtg import vault


def set_token() -> None:
    token = getpass.getpass("API-токен Dolphin Anty (ввод скрыт): ").strip()
    if not token:
        print("Пусто — ничего не изменено.")
        return
    vault.put(vault.DOLPHIN_TOKEN, token)
    print(f"✅ Токен сохранён в {vault.store_name()}.")


def reset_tg_api() -> None:
    vault.delete(vault.TG_API_ID)
    vault.delete(vault.TG_API_HASH)
    vault.delete(vault.TG_MTPROTO_SESSION)
    print("✅ Telegram API (api_id и api_hash) сброшен.")


def set_tg_api() -> None:
    curr_id = vault.get(vault.TG_API_ID)
    if curr_id:
        print(f"Сейчас настроен api_id: {curr_id}")
        choice = input("1 — Задать новые ключи, 2 — Сбросить (удалить) ключи, Enter — отмена: ").strip()
        if choice == "2":
            reset_tg_api()
            return
        elif choice != "1":
            print("Отменено.")
            return
    print("Откройте https://my.telegram.org → API development tools и создайте приложение (любое название).")
    api_id = input("api_id: ").strip()
    if not api_id.isdigit():
        print("api_id — это число. Ничего не изменено.")
        return
    api_hash = getpass.getpass("api_hash (ввод скрыт): ").strip()
    if len(api_hash) < 16:
        print("Похоже, это не api_hash. Ничего не изменено.")
        return
    vault.put(vault.TG_API_ID, api_id)
    vault.put(vault.TG_API_HASH, api_hash)
    vault.delete(vault.TG_MTPROTO_SESSION)
    print("✅ Сохранено. После перезапуска бот сможет передавать файлы до 2 ГБ.")


def status() -> int:
    for key in vault.ALL_KEYS:
        print(f"{key:18} {'задано' if vault.get(key) else '—'}")
    miss = vault.missing()
    print("Готово к запуску" if not miss else f"Не хватает: {', '.join(miss)}  (python max2tg.py setup)")
    return 0 if not miss else 1
