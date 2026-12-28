"""
Start menu shown when the program is launched without a command (and by the packaged .exe).

A new user just runs it: the first time it walks through настройку (Dolphin API + вход в Telegram +
выбор профилей); after that the menu lets them start the bot or change anything.
"""

from __future__ import annotations

import asyncio

from maxtg import vault


def _status_lines() -> list[str]:
    sel = vault.get_selected_profiles()
    profiles = "все" if sel is None else f"{len(sel)} выбрано"
    return [
        f"  Dolphin API ..... {'✓' if vault.get(vault.DOLPHIN_TOKEN) else '— не задан'}",
        f"  Telegram-бот .... {'✓' if vault.get(vault.TG_BOT_TOKEN) and vault.get(vault.TG_OWNER_ID) else '— не задан'}",
        f"  Профили Dolphin . {profiles}",
        f"  Свой Telegram 📚 . {'✓' if vault.get(vault.TG_USER_SESSION) else '— не входили (необязательно)'}",
        f"  Большие файлы ... {'✓' if vault.get(vault.TG_API_ID) else '— лимит 20/50 МБ (необязательно)'}",
    ]


def _setup() -> None:
    from maxtg.setup_wizard import run_setup
    try:
        asyncio.run(run_setup())
    except SystemExit as exc:
        if exc.code:
            print(exc.code)
    except KeyboardInterrupt:
        print("\nОтменено.")


def _select() -> None:
    from maxtg.profiles import run_select
    try:
        asyncio.run(run_select())
    except KeyboardInterrupt:
        print("\nОтменено.")


def _tg_login() -> None:
    from maxtg.tglibrary import login
    try:
        login()
    except KeyboardInterrupt:
        print("\nОтменено.")


def _tg_api() -> None:
    from maxtg.cli import set_tg_api
    set_tg_api()


def _run() -> None:
    from maxtg.app import main as app_main
    try:
        app_main()
    except KeyboardInterrupt:
        pass
    print("\nБот остановлен. Вы в меню.")


def main() -> None:
    # first run: no bot/token yet — walk the new user straight through setup and profile choice
    if vault.missing():
        print("=== MAX → Telegram: первый запуск ===")
        print("Введите API Dolphin и войдите в Telegram, затем выберите профили.\n")
        _setup()  # setup itself finishes with the profile picker

    actions = {
        "1": ("Запустить бота", _run),
        "2": ("Настроить Dolphin API и Telegram-бота", _setup),
        "3": ("Выбрать профили Dolphin (по папкам)", _select),
        "4": ("Войти в свой Telegram для раздела 📚 (необязательно)", _tg_login),
        "5": ("Снять лимит на большие файлы (необязательно)", _tg_api),
    }
    while True:
        print("\n" + "=" * 44)
        print("  MAX → Telegram")
        print("=" * 44)
        for line in _status_lines():
            print(line)
        print("-" * 44)
        for key, (label, _) in actions.items():
            print(f"  {key}) {label}")
        print("  0) Выход")
        try:
            choice = input("\nВыбор: ").strip()
        except (EOFError, KeyboardInterrupt):
            return
        if choice in {"0", "q", "выход", ""}:
            return
        action = actions.get(choice)
        if action:
            action[1]()
        else:
            print("Нет такого пункта.")
