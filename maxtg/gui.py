"""
TG-Desktop Server & Profile Manager GUI (Tkinter).

Works just like MAX-Telegram — NO need to open or log into Telegram:
- Direct `tdata` auto-discovery & import from portable Telegram folders (no 5-digit codes, no QR, no 2FA,
  automatic proxy extraction from `tdata/settingss`, optional auto-closing of `Telegram.exe` windows)
- Smart 1-click `🪟 Открыть сам Telegram.exe` socket handover (pauses bridge socket while window is open,
  auto-resumes when closed)
- Full standalone operation WITHOUT requiring a Telegram Bot (browser WebApp via Cloudflare Tunnel +
  built-in employee WebApp link generator + 1-click GitHub self-updater)
- Optional Telegram Bot mirroring + fallback Code / QR / `.session` login when needed
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import logging
import os
import queue
import shutil
import tempfile
import threading
import tkinter as tk
import webbrowser
from pathlib import Path
from tkinter import filedialog, messagebox, simpledialog, ttk
from typing import Any

from maxtg import updater, vault
from maxtg.dolphin import (
    DesktopTgInstance,
    discover_running_desktop_telegrams,
    focus_desktop_window,
    format_native_tg_display,
    load_accounts_meta,
    parse_proxy_spec,
    remove_account_meta,
    sanitize_proxy_info,
    save_account_meta,
    session_path_for_pid,
    sessions_dir,
)
from maxtg.maxweb import make_telethon_client
from maxtg.tdata import (
    TDataError,
    TDataPasscodeRequired,
    is_tdata_dir,
    launch_desktop_telegram,
)
from maxtg.version import BUILD_REV, VERSION
from maxtg.webapp import make_web_token

logger = logging.getLogger("maxtg.gui")

BG_MAIN = "#0f172a"
BG_CARD = "#1e293b"
BG_INPUT = "#0b1120"
FG_TEXT = "#f8fafc"
FG_MUTED = "#94a3b8"
ACCENT = "#3b82f6"
ACCENT_GREEN = "#10b981"
ACCENT_RED = "#ef4444"
ACCENT_PURPLE = "#8b5cf6"


class QueueLogHandler(logging.Handler):
    def __init__(self, q: "queue.Queue[str]") -> None:
        super().__init__()
        self.q = q
        self.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S"))

    def emit(self, record: logging.LogRecord) -> None:
        with contextlib.suppress(Exception):
            self.q.put_nowait(self.format(record))


class DedicatedAsyncWorker:
    """Dedicated background asyncio event loop for Telethon interactive login wizards & updater."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, daemon=True, name="tg-auth-loop")
        self._thread.start()

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def submit(self, coro: Any):
        return asyncio.run_coroutine_threadsafe(coro, self.loop)


class TgDesktopGUI:
    def __init__(self, root: tk.Tk, *, autostart: bool = False) -> None:
        self.root = root
        ver_str = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        self.root.title(f"TG-Desktop v{ver_str} — Авто-подхват десктопных ТГ (tdata) & WebApp без входа в ТГ")
        self.root.geometry("1240x840")
        self.root.minsize(1020, 700)
        self.root.configure(bg=BG_MAIN)

        icon_path = Path(__file__).resolve().parent.parent / "app.ico"
        if icon_path.is_file():
            with contextlib.suppress(Exception):
                self.root.iconbitmap(default=str(icon_path))

        self.auth_worker = DedicatedAsyncWorker()
        self._server_thread: threading.Thread | None = None
        self._server_loop: asyncio.AbstractEventLoop | None = None
        self._server_stop_ev: asyncio.Event | None = None
        self._server_running = False

        self._log_queue: queue.Queue[str] = queue.Queue()
        self._desktop_instances: list[DesktopTgInstance] = []
        self._profile_rows: list[dict[str, Any]] = []

        self._setup_styles()
        self._build_ui()
        self._attach_log_handler()
        self._refresh_tdata_summary()
        self._refresh_profiles_table()
        self._poll_ui()
        self.root.after(250, self._silent_startup_tdata_scan)

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        if autostart:
            self.root.after(500, self._start_server)

    def _silent_startup_tdata_scan(self) -> None:
        if not vault.get_tdata_auto_scan():
            return

        def _bg_scan() -> None:
            from maxtg.app import scan_and_import_tdata_sources

            try:
                res = scan_and_import_tdata_sources(include_running=True, close_exe=False)
                if res.get("all_pids") or res.get("new_pids"):
                    self.root.after(0, self._refresh_tdata_summary)
                    self.root.after(0, self._refresh_profiles_table)
                    self.root.after(0, self._notify_live_server_accounts_changed)
            except Exception as exc:
                logger.debug("startup tdata scan warning: %s", exc)

        threading.Thread(target=_bg_scan, daemon=True, name="gui-startup-tdata").start()

    def _setup_styles(self) -> None:
        style = ttk.Style(self.root)
        with contextlib.suppress(Exception):
            style.theme_use("clam")
        style.configure("Treeview", background=BG_INPUT, fieldbackground=BG_INPUT, foreground=FG_TEXT, rowheight=28, borderwidth=0, font=("Segoe UI", 10))
        style.configure("Treeview.Heading", background=BG_CARD, foreground=FG_TEXT, font=("Segoe UI Semibold", 10), borderwidth=1)
        style.map("Treeview", background=[("selected", "#2563eb")], foreground=[("selected", "#ffffff")])

    def _attach_log_handler(self) -> None:
        from maxtg.app import setup_logging
        setup_logging()
        h = QueueLogHandler(self._log_queue)
        logging.getLogger().addHandler(h)

    def _build_ui(self) -> None:
        # 1. Top Settings & Server Control Card
        top = tk.Frame(self.root, bg=BG_CARD, padx=14, pady=12, highlightthickness=1, highlightbackground="#334155")
        top.pack(fill="x", padx=12, pady=(10, 6))

        row1 = tk.Frame(top, bg=BG_CARD)
        row1.pack(fill="x", pady=(0, 8))

        tk.Label(row1, text="🤖 ТГ-бот (опц.):", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI Semibold", 9)).pack(side="left")
        self.var_token = tk.StringVar(value=vault.get(vault.TG_BOT_TOKEN) or "")
        self.ent_token = tk.Entry(row1, textvariable=self.var_token, show="•", width=28, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10))
        self.ent_token.pack(side="left", padx=(5, 3), ipady=4)

        self._tok_shown = False
        btn_eye = tk.Button(row1, text="👁", command=self._toggle_token_eye, bg="#334155", fg=FG_TEXT, relief="flat", padx=6)
        btn_eye.pack(side="left", padx=(0, 12))

        tk.Label(row1, text="👤 TG ID (опц.):", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI Semibold", 9)).pack(side="left")
        self.var_owner = tk.StringVar(value=vault.get(vault.TG_OWNER_ID) or "")
        tk.Entry(row1, textvariable=self.var_owner, width=12, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10)).pack(side="left", padx=(5, 12), ipady=4)

        tk.Label(row1, text="🔑 Пароль WebApp:", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI Semibold", 10)).pack(side="left")
        self.var_pwd = tk.StringVar(value=vault.get_or_create_webapp_password())
        tk.Entry(row1, textvariable=self.var_pwd, width=14, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10)).pack(side="left", padx=(5, 12), ipady=4)

        tk.Label(row1, text="📦 GitHub репо:", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI", 9)).pack(side="left")
        self.var_repo = tk.StringVar(value=vault.get(vault.UPDATE_REPO) or updater.DEFAULT_REPO)
        tk.Entry(row1, textvariable=self.var_repo, width=22, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 9)).pack(side="left", padx=(5, 6), ipady=4)

        tk.Button(row1, text="💾 Сохранить", command=self._save_top_settings, bg="#334155", fg=FG_TEXT, relief="flat", font=("Segoe UI Semibold", 9), padx=10, pady=3, cursor="hand2").pack(side="right")

        row2 = tk.Frame(top, bg=BG_CARD)
        row2.pack(fill="x")

        self.btn_server = tk.Button(
            row2,
            text="▶ Запустить сервер",
            command=self._toggle_server,
            bg=ACCENT_GREEN,
            fg="#ffffff",
            activebackground="#059669",
            activeforeground="#ffffff",
            relief="flat",
            font=("Segoe UI Semibold", 10),
            padx=16,
            pady=5,
            cursor="hand2",
        )
        self.btn_server.pack(side="left", padx=(0, 10))

        self.lbl_status = tk.Label(row2, text="⚪ Сервер остановлен (можно запускать без ТГ-бота)", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI Semibold", 9))
        self.lbl_status.pack(side="left", padx=(0, 12))

        tk.Button(row2, text="🌐 Открыть WebApp", command=self._open_webapp_browser, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=11, pady=5, cursor="hand2").pack(side="left", padx=3)
        tk.Button(row2, text="📋 Ссылка Админа", command=self._copy_webapp_link, bg="#334155", fg=FG_TEXT, relief="flat", font=("Segoe UI", 9), padx=10, pady=5, cursor="hand2").pack(side="left", padx=3)
        tk.Button(row2, text="👥 Ссылки сотрудникам (без ТГ)", command=self._open_employees_dialog, bg=ACCENT_PURPLE, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=11, pady=5, cursor="hand2").pack(side="left", padx=3)
        tk.Button(row2, text="🤖 API ИИ-бота", command=self._copy_ai_api_info, bg="#334155", fg=FG_TEXT, relief="flat", font=("Segoe UI", 9), padx=9, pady=5, cursor="hand2").pack(side="left", padx=3)
        tk.Button(row2, text="🔄 Обновить", command=self._check_and_run_update, bg="#334155", fg=FG_TEXT, relief="flat", font=("Segoe UI", 9), padx=9, pady=5, cursor="hand2").pack(side="left", padx=3)

        self.var_colors_enabled = tk.BooleanVar(value=vault.get_profile_colors_enabled())
        chk_colors = tk.Checkbutton(
            row2,
            text="🎨 Цвета профилей",
            variable=self.var_colors_enabled,
            command=self._on_toggle_profile_colors,
            bg=BG_CARD,
            fg=FG_TEXT,
            selectcolor=BG_INPUT,
            activebackground=BG_CARD,
            activeforeground=FG_TEXT,
            font=("Segoe UI Semibold", 9),
            cursor="hand2",
        )
        chk_colors.pack(side="right", padx=4)

        # 2. Direct tdata Auto-Attach Card (Zero Telegram Login — just like MAX)
        tdata_card = tk.Frame(self.root, bg=BG_CARD, padx=14, pady=10, highlightthickness=1, highlightbackground="#334155")
        tdata_card.pack(fill="x", padx=12, pady=5)

        td_row1 = tk.Frame(tdata_card, bg=BG_CARD)
        td_row1.pack(fill="x", pady=(0, 6))

        tk.Label(
            td_row1,
            text="⚡ Прямой авто-подхват десктопных ТГ по tdata (БЕЗ входа в Telegram, без 5-значных кодов и 2FA)",
            bg=BG_CARD,
            fg="#34d399",
            font=("Segoe UI Semibold", 10),
        ).pack(side="left")

        tk.Button(
            td_row1,
            text="➕ По коду / QR / .session",
            command=self._open_add_account_dialog,
            bg="#334155",
            fg=FG_TEXT,
            relief="flat",
            font=("Segoe UI", 9),
            padx=10,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=(5, 0))

        self.btn_roots_mgr = tk.Button(
            td_row1,
            text="📁 Папки авто-мониторинга",
            command=self._open_tdata_roots_dialog,
            bg="#334155",
            fg=FG_TEXT,
            relief="flat",
            font=("Segoe UI", 9),
            padx=10,
            pady=4,
            cursor="hand2",
        )
        self.btn_roots_mgr.pack(side="right", padx=4)

        tk.Button(
            td_row1,
            text="🪟 Подхватить открытые Telegram.exe",
            command=self._import_running_telegrams_tdata,
            bg=ACCENT,
            fg="#fff",
            relief="flat",
            font=("Segoe UI Semibold", 9),
            padx=11,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=4)

        tk.Button(
            td_row1,
            text="⚡ Добавить папку с ТГ (авто-подхват tdata)",
            command=self._pick_and_import_tdata_folder,
            bg=ACCENT_GREEN,
            fg="#fff",
            relief="flat",
            font=("Segoe UI Semibold", 9),
            padx=13,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=4)

        td_row2 = tk.Frame(tdata_card, bg=BG_CARD)
        td_row2.pack(fill="x")

        self.var_tdata_autoscan = tk.BooleanVar(value=vault.get_tdata_auto_scan())
        tk.Checkbutton(
            td_row2,
            text="🔄 Авто-подхват новых папок ТГ (каждые 15 сек)",
            variable=self.var_tdata_autoscan,
            command=lambda: vault.set_tdata_auto_scan(bool(self.var_tdata_autoscan.get())),
            bg=BG_CARD,
            fg=FG_TEXT,
            selectcolor=BG_INPUT,
            activebackground=BG_CARD,
            activeforeground=FG_TEXT,
            font=("Segoe UI", 9),
            cursor="hand2",
        ).pack(side="left", padx=(0, 14))

        self.var_tdata_autoclose = tk.BooleanVar(value=vault.get_tdata_auto_close_exe())
        tk.Checkbutton(
            td_row2,
            text="🔒 Закрывать окна Telegram.exe при подхвате (по умолчанию ВЫКЛ — открытые ТГ не закрываются)",
            variable=self.var_tdata_autoclose,
            command=lambda: vault.set_tdata_auto_close_exe(bool(self.var_tdata_autoclose.get())),
            bg=BG_CARD,
            fg=FG_TEXT,
            selectcolor=BG_INPUT,
            activebackground=BG_CARD,
            activeforeground=FG_TEXT,
            font=("Segoe UI", 9),
            cursor="hand2",
        ).pack(side="left", padx=(0, 14))

        self.lbl_tdata_info = tk.Label(
            td_row2,
            text="Папок мониторинга: 0",
            bg=BG_CARD,
            fg=FG_MUTED,
            font=("Segoe UI", 9),
        )
        self.lbl_tdata_info.pack(side="right")

        # 3. Connected Profiles Card
        prof_card = tk.Frame(self.root, bg=BG_CARD, padx=14, pady=10, highlightthickness=1, highlightbackground="#334155")
        prof_card.pack(fill="both", expand=True, padx=12, pady=5)

        prof_hdr = tk.Frame(prof_card, bg=BG_CARD)
        prof_hdr.pack(fill="x", pady=(0, 8))
        tk.Label(
            prof_hdr,
            text="📱 Подключённые профили Telegram (работают напрямую без открытых окон ТГ, ники в ТГ НЕ меняются)",
            bg=BG_CARD,
            fg=FG_TEXT,
            font=("Segoe UI Semibold", 10),
        ).pack(side="left")

        tk.Button(
            prof_hdr,
            text="🗑 Удалить из проги",
            command=self._delete_selected_profile,
            bg="#451a1a",
            fg="#fca5a5",
            relief="flat",
            font=("Segoe UI", 9),
            padx=10,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=(6, 0))
        tk.Button(
            prof_hdr,
            text="🔌 Вкл / Выкл",
            command=self._toggle_selected_profile_active,
            bg="#334155",
            fg=FG_TEXT,
            relief="flat",
            font=("Segoe UI", 9),
            padx=10,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=4)
        tk.Button(
            prof_hdr,
            text="🪟 Открыть сам Telegram.exe",
            command=self._open_selected_native_telegram_exe,
            bg="#334155",
            fg="#93c5fd",
            relief="flat",
            font=("Segoe UI Semibold", 9),
            padx=11,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=4)
        tk.Button(
            prof_hdr,
            text="✏️ Подпись / Папка / 🎨 Цвет / 🌐 Прокси",
            command=self._edit_selected_profile,
            bg=ACCENT,
            fg="#fff",
            relief="flat",
            font=("Segoe UI Semibold", 9),
            padx=12,
            pady=4,
            cursor="hand2",
        ).pack(side="right", padx=4)

        cols_p = ("status", "source", "color", "alias", "native", "folder", "proxy", "tg_id")
        tree_wrap = tk.Frame(prof_card, bg=BG_CARD)
        tree_wrap.pack(fill="both", expand=True)
        self.tree_prof = ttk.Treeview(tree_wrap, columns=cols_p, show="headings", height=11)
        self.tree_prof.heading("status", text="Статус")
        self.tree_prof.heading("source", text="Источник")
        self.tree_prof.heading("color", text="🎨 Цвет")
        self.tree_prof.heading("alias", text="Подпись в программе")
        self.tree_prof.heading("native", text="Ник в самом Telegram")
        self.tree_prof.heading("folder", text="Папка")
        self.tree_prof.heading("proxy", text="Прокси (из tdata или вручную)")
        self.tree_prof.heading("tg_id", text="Telegram ID")

        self.tree_prof.column("status", width=140, anchor="w")
        self.tree_prof.column("source", width=85, anchor="center")
        self.tree_prof.column("color", width=100, anchor="center")
        self.tree_prof.column("alias", width=230, anchor="w")
        self.tree_prof.column("native", width=215, anchor="w")
        self.tree_prof.column("folder", width=130, anchor="w")
        self.tree_prof.column("proxy", width=190, anchor="w")
        self.tree_prof.column("tg_id", width=110, anchor="center")

        sb_p = ttk.Scrollbar(tree_wrap, orient="vertical", command=self.tree_prof.yview)
        self.tree_prof.configure(yscrollcommand=sb_p.set)
        self.tree_prof.pack(side="left", fill="both", expand=True)
        sb_p.pack(side="right", fill="y")
        self.tree_prof.bind("<Double-1>", lambda _e: self._edit_selected_profile())

        # 4. Bottom Log Panel
        log_card = tk.Frame(self.root, bg=BG_CARD, padx=12, pady=8, highlightthickness=1, highlightbackground="#334155")
        log_card.pack(fill="x", padx=12, pady=(4, 10))
        self.txt_log = tk.Text(log_card, height=6, bg=BG_INPUT, fg="#cbd5e1", font=("Consolas", 9), relief="flat", state="disabled")
        self.txt_log.pack(fill="x")

    # ------------------------------------------------------------------ top bar actions
    def _toggle_token_eye(self) -> None:
        self._tok_shown = not self._tok_shown
        self.ent_token.configure(show="" if self._tok_shown else "•")

    def _save_top_settings(self, *, silent: bool = False) -> bool:
        tok = self.var_token.get().strip()
        own = self.var_owner.get().strip()
        pwd = self.var_pwd.get().strip()
        rep = self.var_repo.get().strip()
        if tok:
            vault.put(vault.TG_BOT_TOKEN, tok)
        else:
            vault.delete(vault.TG_BOT_TOKEN)
        if own:
            if not own.isdigit():
                messagebox.showerror("Ошибка", "Ваш Telegram ID должен состоять только из цифр (или оставьте поле пустым для работы без ТГ-бота).")
                return False
            vault.put(vault.TG_OWNER_ID, own)
        else:
            vault.delete(vault.TG_OWNER_ID)
        if pwd:
            vault.put(vault.WEBAPP_PASSWORD, pwd)
            vault.set_web_password(pwd)
        if rep:
            vault.put(vault.UPDATE_REPO, rep)
        else:
            vault.delete(vault.UPDATE_REPO)
        if not silent:
            mode_note = "Автономный режим (БЕЗ ТГ-бота — только WebApp)" if not tok else "Режим WebApp + зеркало в ТГ-бота"
            messagebox.showinfo("Сохранено", f"Настройки сохранены.\nРежим: {mode_note}")
        return True

    def _on_toggle_profile_colors(self) -> None:
        enabled = bool(self.var_colors_enabled.get())
        vault.set_profile_colors_enabled(enabled)
        self._notify_live_server_accounts_changed()
        self._refresh_profiles_table()

    def _current_webapp_base_url(self) -> str:
        from maxtg.app import GLOBAL_APP_REF
        from maxtg.tunnel import preferred_port

        if GLOBAL_APP_REF:
            app = GLOBAL_APP_REF[0]
            url = getattr(app, "webapp_url", "") or getattr(app.relay, "app_url", "")
            if url:
                return url
            if getattr(app, "webapp_port", 0):
                return f"http://127.0.0.1:{app.webapp_port}"
        return f"http://127.0.0.1:{preferred_port()}"

    def _build_webapp_link_for_uid(self, uid: int) -> str:
        base = self._current_webapp_base_url()
        sep = "&" if "?" in base else "?"
        return f"{base}{sep}v={VERSION}&wt={make_web_token(int(uid))}"

    def _build_owner_webapp_link(self) -> str:
        own = self.var_owner.get().strip()
        if own.isdigit():
            uid = int(own)
        else:
            uid = vault.effective_owner_id()
        vault.ensure_admin(uid, "Администратор")
        return self._build_webapp_link_for_uid(uid)

    def _open_webapp_browser(self) -> None:
        if not self._server_running:
            messagebox.showwarning("Сервер не запущен", "Сначала нажмите «▶ Запустить сервер».")
            return
        webbrowser.open(self._build_owner_webapp_link())

    def _copy_webapp_link(self) -> None:
        link = self._build_owner_webapp_link()
        pwd = vault.get_or_create_webapp_password()
        self.root.clipboard_clear()
        self.root.clipboard_append(link)
        messagebox.showinfo(
            "Ссылка Администратора скопирована",
            f"Ссылка Админа (все профили) скопирована в буфер обмена:\n\n{link}\n\nПароль входа WebApp: {pwd}",
        )

    def _copy_ai_api_info(self) -> None:
        key = vault.get_or_create_api_key()
        url = self._current_webapp_base_url()
        text = f"URL: {url}\nX-API-Key: {key}"
        self.root.clipboard_clear()
        self.root.clipboard_append(text)
        messagebox.showinfo("API для ИИ-бота", f"Скопировано в буфер обмена:\n\n{text}")

    def _check_and_run_update(self) -> None:
        self._save_top_settings(silent=True)
        cur_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION

        async def _job() -> None:
            rel = await updater.latest_release(force=True)
            if not rel or not rel.get("version"):
                self.root.after(0, lambda: messagebox.showinfo("Обновление", f"Текущая версия: v{cur_ver}.\nРелизы в {updater.repo()} не найдены."))
                return
            if not updater.is_newer(rel["version"]):
                self.root.after(0, lambda: messagebox.showinfo("Обновление", f"✅ У вас уже установлена последняя версия v{cur_ver}."))
                return
            if not updater.is_frozen():
                self.root.after(0, lambda: messagebox.showinfo("Обновление", f"🆕 Доступна версия v{rel['version']} на GitHub ({updater.repo()}).\nСейчас программа запущена из исходников Python (v{cur_ver})."))
                return

            def _confirm() -> None:
                if messagebox.askyesno("Доступно обновление", f"Найдена новая версия v{rel['version']} (сейчас v{cur_ver}).\nСкачать и перезапустить TG-Desktop?"):
                    from maxtg.app import _relaunch_args
                    updater.clear_recently_tried()

                    def _on_prog(cur: int, tot: int) -> None:
                        pct = int(cur * 100 / tot) if tot > 0 else 0
                        mb = cur // 1024 // 1024
                        self.root.after(0, lambda: self.lbl_status.configure(text=f"⬇️ Скачивание обновления v{rel['version']}: {mb} МБ ({pct}%)…", fg="#fbbf24"))

                    def _on_stat(txt: str) -> None:
                        logger.info("[Обновление] %s", txt)
                        self.root.after(0, lambda: self.lbl_status.configure(text=txt, fg="#fbbf24"))

                    async def _do_upd() -> None:
                        try:
                            await updater.download_and_apply(rel, _relaunch_args(), on_progress=_on_prog, on_status=_on_stat)
                        except Exception as exc:
                            err_s = str(exc)
                            self.root.after(0, lambda: messagebox.showerror("Ошибка обновления", err_s))

                    self.auth_worker.submit(_do_upd())

            self.root.after(0, _confirm)

        self.auth_worker.submit(_job())

    # ------------------------------------------------------------------ Direct tdata Auto-Import & Watched Roots
    def _refresh_tdata_summary(self) -> None:
        roots = vault.get_tdata_roots()
        self._desktop_instances = discover_running_desktop_telegrams()
        self.btn_roots_mgr.configure(text=f"📁 Папки авто-мониторинга ({len(roots)})")
        self.lbl_tdata_info.configure(
            text=f"Папок мониторинга: {len(roots)} · Открыто окон Telegram.exe: {len(self._desktop_instances)}"
        )

    def _run_tdata_scan_Interactive(
        self,
        *,
        roots: list[str] | None = None,
        include_running: bool = False,
        parent: tk.Misc | None = None,
    ) -> None:
        from maxtg.app import import_tdata_accounts_to_disk, scan_and_import_tdata_sources

        target_win = parent or self.root
        close_exe = bool(self.var_tdata_autoclose.get())

        def _bg(passcode: str = "") -> None:
            res = scan_and_import_tdata_sources(
                roots=roots,
                include_running=include_running,
                passcode=passcode,
                close_exe=close_exe,
            )

            def _on_done() -> None:
                self._refresh_tdata_summary()
                self._refresh_profiles_table()
                self._notify_live_server_accounts_changed()

                pin_dirs = res.get("passcode_required") or []
                if pin_dirs and not passcode:
                    pin = simpledialog.askstring(
                        "Локальный код-пароль Telegram Desktop",
                        f"На {len(pin_dirs)} папке(ах) tdata установлен локальный ПИН-код Telegram Desktop:\n"
                        f"{pin_dirs[0]}\n\nВведите локальный код-пароль для расшифровки:",
                        show="•",
                        parent=target_win,
                    )
                    if pin:
                        unlocked = 0
                        for td_p in pin_dirs:
                            try:
                                r2 = import_tdata_accounts_to_disk(td_p, passcode=pin, close_exe=close_exe)
                                unlocked += len(r2.get("imported_pids") or [])
                            except Exception as exc:
                                logger.warning("Не удалось расшифровать %s: %s", td_p, exc)
                        self._refresh_profiles_table()
                        self._notify_live_server_accounts_changed()
                        if unlocked:
                            messagebox.showinfo("Готово", f"✅ Расшифровано и подключено аккаунтов по ПИН-коду: {unlocked}", parent=target_win)
                        else:
                            messagebox.showerror("Ошибка ПИН-кода", "Неверный локальный код-пароль для папки tdata.", parent=target_win)
                        return

                all_p = res.get("all_pids") or []
                new_p = res.get("new_pids") or []
                closed_n = res.get("closed_processes") or 0
                errs = res.get("errors") or []
                if all_p:
                    msg = (
                        f"✅ Готово! Подхвачено аккаунтов Telegram из tdata: {len(all_p)} шт. (новых: {len(new_p)}).\n"
                        f"• Вход в Telegram, коды и 2FA НЕ требуются.\n"
                        f"• Прокси и названия папок подтянуты автоматически."
                    )
                    if closed_n:
                        msg += f"\n• Закрыто окон Telegram.exe: {closed_n} шт. (теперь работают в фоне через прогу)."
                    if errs:
                        msg += f"\n\nПропущено неавторизованных папок: {len(errs)}"
                    messagebox.showinfo("Авто-подхват tdata", msg, parent=target_win)
                elif errs:
                    messagebox.showwarning("Папки tdata", "Не найдено авторизованных аккаунтов:\n" + "\n".join(errs[:5]), parent=target_win)
                else:
                    messagebox.showinfo("Поиск tdata", "В выбранном источнике не найдено папок tdata с авторизованными аккаунтами.", parent=target_win)

            self.root.after(0, _on_done)

        threading.Thread(target=_bg, daemon=True, name="tdata-import").start()

    def _pick_and_import_tdata_folder(self) -> None:
        folder = filedialog.askdirectory(
            parent=self.root,
            title="Выберите общую папку со всеми портативными Telegram (или конкретную папку ТГ / tdata)",
        )
        if not folder:
            return
        p = Path(folder).resolve()
        # Add root directory for automatic ongoing monitoring (if user picked `<acc>/tdata`, watch `<acc>`)
        watch_dir = str(p.parent if p.name.lower() == "tdata" else p)
        vault.add_tdata_root(watch_dir)
        self._refresh_tdata_summary()
        self._run_tdata_scan_Interactive(roots=[str(p)], include_running=False)

    def _import_running_telegrams_tdata(self) -> None:
        running = discover_running_desktop_telegrams()
        if not running:
            messagebox.showinfo(
                "Нет открытых Telegram.exe",
                "Сейчас на рабочем столе нет запущенных окон Telegram.exe.\n\n"
                "💡 Совет: открывать Telegram.exe вообще НЕ нужно — нажмите зелёную кнопку «⚡ Добавить папку с ТГ (авто-подхват tdata)» и выберите папку, где лежат ваши портативные Телеграмы!",
            )
            return
        self._run_tdata_scan_Interactive(roots=[], include_running=True)

    def _open_tdata_roots_dialog(self) -> None:
        dlg = tk.Toplevel(self.root)
        dlg.title("📁 Папки авто-мониторинга портативных Telegram (tdata)")
        dlg.geometry("700x420")
        dlg.configure(bg=BG_CARD)
        dlg.transient(self.root)
        dlg.grab_set()

        tk.Label(
            dlg,
            text="Укажите одну или несколько корневых папок на сервере (например D:\\Telegrams).\n"
                 "Программа сама находит все вложенные папки с tdata, распределяет их по подпапкам, вытаскивает прокси и подключает без запуска Telegram.exe!",
            bg="#172554",
            fg="#bfdbfe",
            justify="left",
            font=("Segoe UI", 9),
            padx=12,
            pady=8,
        ).pack(fill="x", padx=14, pady=(12, 8))

        lb = tk.Listbox(dlg, bg=BG_INPUT, fg=FG_TEXT, selectbackground="#2563eb", font=("Consolas", 10), relief="flat", height=10)
        lb.pack(fill="both", expand=True, padx=14, pady=6)

        def _reload_lb() -> None:
            lb.delete(0, "end")
            for r in vault.get_tdata_roots():
                lb.insert("end", r)
            self._refresh_tdata_summary()

        _reload_lb()

        btns = tk.Frame(dlg, bg=BG_CARD)
        btns.pack(fill="x", padx=14, pady=(4, 12))

        def _add() -> None:
            f = filedialog.askdirectory(parent=dlg, title="Выберите корневую папку с портативными Telegram")
            if f:
                p = Path(f).resolve()
                watch_dir = str(p.parent if p.name.lower() == "tdata" else p)
                vault.add_tdata_root(watch_dir)
                _reload_lb()
                self._run_tdata_scan_Interactive(roots=[watch_dir], parent=dlg)

        def _remove() -> None:
            sel = lb.curselection()
            if not sel:
                return
            val = lb.get(sel[0])
            vault.remove_tdata_root(val)
            _reload_lb()

        def _rescan_all() -> None:
            roots = vault.get_tdata_roots()
            if not roots:
                messagebox.showinfo("Список пуст", "Сначала добавьте хотя бы одну папку.", parent=dlg)
                return
            self._run_tdata_scan_Interactive(roots=roots, parent=dlg)

        tk.Button(btns, text="➕ Добавить папку", command=_add, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=12, pady=5).pack(side="left", padx=(0, 6))
        tk.Button(btns, text="🔄 Пересканировать все сейчас", command=_rescan_all, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=12, pady=5).pack(side="left", padx=4)
        tk.Button(btns, text="🗑 Убрать из списка", command=_remove, bg="#451a1a", fg="#fca5a5", relief="flat", font=("Segoe UI", 9), padx=12, pady=5).pack(side="right")

    # ------------------------------------------------------------------ Employees Browser Links Dialog (NO Telegram needed!)
    def _open_employees_dialog(self) -> None:
        dlg = tk.Toplevel(self.root)
        dlg.title("👥 Ссылки сотрудникам в браузерный WebApp (без входа в Telegram)")
        dlg.geometry("860x520")
        dlg.configure(bg=BG_CARD)
        dlg.transient(self.root)
        dlg.grab_set()

        pwd = vault.get_or_create_webapp_password()
        tk.Label(
            dlg,
            text=f"Создавайте персональные браузерные ссылки сотрудникам с доступом ко всем профилям, к конкретной папке или выбранным аккаунтам.\n"
                 f"Заходить в Telegram сотрудникам НЕ нужно — ссылка открывается сразу в любом браузере (общий пароль WebApp: {pwd}).",
            bg="#172554",
            fg="#bfdbfe",
            justify="left",
            font=("Segoe UI", 9),
            padx=12,
            pady=8,
        ).pack(fill="x", padx=14, pady=(12, 8))

        cols = ("name", "scope", "uid")
        tree = ttk.Treeview(dlg, columns=cols, show="headings", height=10)
        tree.heading("name", text="Имя / Подпись сотрудника")
        tree.heading("scope", text="Доступные профили ТГ")
        tree.heading("uid", text="ID доступа")
        tree.column("name", width=230, anchor="w")
        tree.column("scope", width=460, anchor="w")
        tree.column("uid", width=120, anchor="center")
        tree.pack(fill="both", expand=True, padx=14, pady=6)

        def _reload_emps() -> None:
            for it in tree.get_children():
                tree.delete(it)
            own = vault.effective_owner_id()
            labels = vault.get_employee_labels()
            aliases = vault.get_profile_aliases()
            meta = load_accounts_meta()
            for uid, udata in sorted(vault.get_users().items()):
                if uid == own:
                    continue
                nm = labels.get(uid) or str((udata or {}).get("name") or f"Сотрудник {uid}")
                flds = (udata or {}).get("folders") or []
                accs = (udata or {}).get("accounts") or []
                if flds:
                    scope_s = f"📁 Папки: {', '.join(str(x) for x in flds)}"
                elif accs:
                    p_names = [aliases.get(int(p)) or str((meta.get(int(p)) or {}).get("native_name") or p) for p in accs[:5]]
                    more = f" (+{len(accs) - 5})" if len(accs) > 5 else ""
                    scope_s = f"📱 Профили ({len(accs)} шт.): {', '.join(p_names)}{more}"
                else:
                    scope_s = "🌐 Все профили сервера (без прав админа)"
                tree.insert("", "end", iid=str(uid), values=(nm, scope_s, str(uid)))

        _reload_emps()

        def _copy_selected_emp() -> None:
            sel = tree.selection()
            if not sel:
                messagebox.showinfo("Выберите сотрудника", "Выберите сотрудника в таблице.", parent=dlg)
                return
            uid = int(sel[0])
            link = self._build_webapp_link_for_uid(uid)
            self.root.clipboard_clear()
            self.root.clipboard_append(link)
            messagebox.showinfo(
                "Ссылка скопирована",
                f"Личная ссылка сотрудника скопирована в буфер обмена:\n\n{link}\n\nПароль WebApp: {vault.get_or_create_webapp_password()}",
                parent=dlg,
            )

        def _del_selected_emp() -> None:
            sel = tree.selection()
            if not sel:
                return
            uid = int(sel[0])
            vault.remove_user(uid)
            vault.set_employee_label(uid, None)
            _reload_emps()

        def _add_emp_popup() -> None:
            sub = tk.Toplevel(dlg)
            sub.title("➕ Новый доступ сотруднику")
            sub.geometry("520x500")
            sub.configure(bg=BG_CARD)
            sub.transient(dlg)
            sub.grab_set()

            tk.Label(sub, text="Имя сотрудника (например «Менеджер Аня»):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI Semibold", 9)).pack(anchor="w", padx=16, pady=(14, 3))
            v_name = tk.StringVar(value="")
            tk.Entry(sub, textvariable=v_name, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Segoe UI", 10)).pack(fill="x", padx=16, ipady=5)

            tk.Label(sub, text="Какой доступ выдать:", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI Semibold", 9)).pack(anchor="w", padx=16, pady=(12, 4))
            v_mode = tk.StringVar(value="folder")

            for val, txt in (
                ("all", "🌐 Все профили этого сервера"),
                ("folder", "📁 По папке(ам) профилей (авто-подхват новых ТГ в папке)"),
                ("pids", "📱 Конкретные выбранные профили"),
            ):
                tk.Radiobutton(
                    sub,
                    text=txt,
                    variable=v_mode,
                    value=val,
                    command=lambda: _refresh_picker(),
                    bg=BG_CARD,
                    fg=FG_TEXT,
                    selectcolor=BG_INPUT,
                    activebackground=BG_CARD,
                    activeforeground=FG_TEXT,
                    font=("Segoe UI", 9),
                ).pack(anchor="w", padx=16)

            lb_pick = tk.Listbox(sub, selectmode="multiple", bg=BG_INPUT, fg=FG_TEXT, selectbackground="#2563eb", font=("Segoe UI", 9), relief="flat", height=11)
            lb_pick.pack(fill="both", expand=True, padx=16, pady=8)
            picker_items: list[Any] = []

            def _refresh_picker() -> None:
                lb_pick.delete(0, "end")
                picker_items.clear()
                mode = v_mode.get()
                if mode == "all":
                    lb_pick.insert("end", "Сотрудник будет видеть все профили сервера")
                    return
                if mode == "folder":
                    folders_set = sorted({r["folder"] for r in self._profile_rows if r.get("folder")})
                    if not folders_set:
                        lb_pick.insert("end", "(Пока нет папок — задайте папку у профилей или выберите «Все профили»)")
                        return
                    for f in folders_set:
                        cnt = sum(1 for r in self._profile_rows if r.get("folder") == f)
                        lb_pick.insert("end", f"📁 {f}  ({cnt} акк.)")
                        picker_items.append(f)
                else:
                    for r in self._profile_rows:
                        nm = r["alias"] or r["native"] or str(r["pid"])
                        fld = f" [{r['folder']}]" if r.get("folder") else ""
                        lb_pick.insert("end", f"📱 {nm}{fld}  (ID {r['pid']})")
                        picker_items.append(int(r["pid"]))

            _refresh_picker()

            def _create() -> None:
                nm = v_name.get().strip() or "Сотрудник"
                mode = v_mode.get()
                accs: list[int] = []
                flds: list[str] = []
                if mode == "folder":
                    sel_idx = lb_pick.curselection()
                    if not sel_idx or not picker_items:
                        messagebox.showwarning("Выберите папку", "Выделите хотя бы одну папку в списке.", parent=sub)
                        return
                    flds = [str(picker_items[i]) for i in sel_idx if i < len(picker_items)]
                elif mode == "pids":
                    sel_idx = lb_pick.curselection()
                    if not sel_idx or not picker_items:
                        messagebox.showwarning("Выберите профили", "Выделите хотя бы один профиль в списке.", parent=sub)
                        return
                    accs = [int(picker_items[i]) for i in sel_idx if i < len(picker_items)]

                emp_uid = vault.create_standalone_employee(nm, accounts=accs, folders=flds)
                _reload_emps()
                link = self._build_webapp_link_for_uid(emp_uid)
                self.root.clipboard_clear()
                self.root.clipboard_append(link)
                sub.destroy()
                messagebox.showinfo(
                    "Доступ создан и ссылка скопирована!",
                    f"✅ Сотрудник «{nm}» добавлен!\nЕго персональная браузерная ссылка уже скопирована в буфер обмена:\n\n{link}\n\nПароль WebApp: {vault.get_or_create_webapp_password()}",
                    parent=dlg,
                )

            tk.Button(sub, text="✅ Создать и скопировать ссылку", command=_create, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 10), pady=7, cursor="hand2").pack(fill="x", padx=16, pady=(2, 14))

        btns = tk.Frame(dlg, bg=BG_CARD)
        btns.pack(fill="x", padx=14, pady=(4, 12))
        tk.Button(btns, text="➕ Добавить сотрудника", command=_add_emp_popup, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=14, pady=6, cursor="hand2").pack(side="left", padx=(0, 6))
        tk.Button(btns, text="📋 Скопировать ссылку выбранного", command=_copy_selected_emp, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=14, pady=6, cursor="hand2").pack(side="left", padx=4)
        tk.Button(btns, text="🗑 Удалить доступ", command=_del_selected_emp, bg="#451a1a", fg="#fca5a5", relief="flat", font=("Segoe UI", 9), padx=12, pady=6, cursor="hand2").pack(side="right")

    # ------------------------------------------------------------------ server lifecycle
    def _toggle_server(self) -> None:
        if self._server_running:
            self._stop_server()
        else:
            self._start_server()

    def _start_server(self) -> None:
        if self._server_running:
            return
        if not self._save_top_settings(silent=True):
            return

        self._server_running = True
        self.btn_server.configure(text="⏹ Остановить сервер", bg=ACCENT_RED, activebackground="#dc2626")
        self.lbl_status.configure(text="⏳ Запуск сервера, авто-подхват tdata и туннеля…", fg="#fbbf24")

        def _worker() -> None:
            from maxtg.app import run as run_server

            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            stop_ev = asyncio.Event()
            self._server_loop = loop
            self._server_stop_ev = stop_ev
            try:
                loop.run_until_complete(run_server(stop_event=stop_ev))
            except Exception as exc:
                logger.exception("Ошибка сервера TG-Desktop: %s", exc)
            finally:
                self._server_loop = None
                self._server_stop_ev = None
                self._server_running = False
                with contextlib.suppress(Exception):
                    loop.close()

        self._server_thread = threading.Thread(target=_worker, daemon=True, name="tg-desktop-server")
        self._server_thread.start()

    def _stop_server(self) -> None:
        if self._server_loop and self._server_stop_ev:
            self._server_loop.call_soon_threadsafe(self._server_stop_ev.set)
        self._server_running = False
        self.btn_server.configure(text="▶ Запустить сервер", bg=ACCENT_GREEN, activebackground="#059669")
        self.lbl_status.configure(text="⚪ Сервер остановлен (можно запускать без ТГ-бота)", fg=FG_MUTED)

    def _call_live_app_coro(self, coro_factory: Any) -> None:
        from maxtg.app import GLOBAL_APP_REF

        if self._server_running and self._server_loop and GLOBAL_APP_REF:
            app = GLOBAL_APP_REF[0]
            asyncio.run_coroutine_threadsafe(coro_factory(app), self._server_loop)

    def _notify_live_server_accounts_changed(self) -> None:
        from maxtg.app import GLOBAL_APP_REF

        if self._server_running and self._server_loop and GLOBAL_APP_REF:
            app = GLOBAL_APP_REF[0]

            async def _upd(a: Any) -> None:
                await a.refresh_profiles()
                if a.mini is not None:
                    a.mini._accounts_resp_cache.clear()
                    a.mini._list_resp_cache.clear()
                    a.mini._unread_resp_cache.clear()
                    a.mini.notify(0, 0)

            asyncio.run_coroutine_threadsafe(_upd(app), self._server_loop)

    # ------------------------------------------------------------------ Native Telegram.exe Handover
    def _open_selected_native_telegram_exe(self) -> None:
        from maxtg.app import GLOBAL_APP_REF

        pid = self._selected_profile_pid()
        if pid is None:
            return
        meta = load_accounts_meta().get(pid) or {}
        exe_p = vault.get_profile_exe_paths().get(pid) or str(meta.get("exe_path") or "").strip()
        work_d = str(meta.get("work_dir") or "").strip() or (str(Path(exe_p).parent) if exe_p else "")

        if not exe_p or not Path(exe_p).is_file():
            chosen = filedialog.askopenfilename(
                parent=self.root,
                title="Укажите Telegram.exe для этого профиля",
                filetypes=[("Telegram Executable", "*.exe")],
            )
            if not chosen:
                return
            exe_p = chosen
            if not work_d:
                work_d = str(Path(exe_p).parent)
            vault.set_profile_exe_path(pid, exe_p)
            save_account_meta(pid, exe_path=exe_p, work_dir=work_d)

        # If already open on desktop, bring to front
        if focus_desktop_window(0, exe_p):
            return

        if self._server_running and self._server_loop and GLOBAL_APP_REF:
            app = GLOBAL_APP_REF[0]
            fut = asyncio.run_coroutine_threadsafe(app.open_native_desktop_window(pid), self._server_loop)

            def _after_handover() -> None:
                with contextlib.suppress(Exception):
                    res = fut.result(timeout=6)
                    if not res.get("ok"):
                        messagebox.showerror("Ошибка запуска Telegram.exe", str(res.get("error") or "Не удалось запустить"))
                self.root.after(200, self._refresh_profiles_table)

            threading.Thread(target=_after_handover, daemon=True).start()
        else:
            try:
                launch_desktop_telegram(exe_p, work_d)
                self._refresh_tdata_summary()
            except Exception as exc:
                messagebox.showerror("Ошибка запуска Telegram.exe", str(exc))

    # ------------------------------------------------------------------ profiles table
    def _refresh_profiles_table(self) -> None:
        from maxtg.app import GLOBAL_APP_REF

        app = GLOBAL_APP_REF[0] if GLOBAL_APP_REF else None
        meta = load_accounts_meta()
        sdir = sessions_dir()
        pids: set[int] = set()
        for sf in sdir.glob("tg_*.session"):
            raw = sf.stem[3:] if sf.stem.startswith("tg_") else sf.stem
            if raw.isdigit():
                pids.add(int(raw))
        for k in meta.keys():
            if (sdir / f"tg_{k}.session").is_file():
                pids.add(int(k))

        aliases = vault.get_profile_aliases()
        folders = vault.get_profile_folders()
        colors = vault.get_profile_colors()
        colors_on = vault.get_profile_colors_enabled()
        proxies = vault.get_profile_proxies()
        selected = vault.get_selected_profiles()
        palette_names = {hx.lower(): nm for hx, nm in vault.PROFILE_COLOR_PALETTE}

        prev_sel = self.tree_prof.selection()
        prev_pid = prev_sel[0] if prev_sel else None

        for item in self.tree_prof.get_children():
            self.tree_prof.delete(item)

        self._profile_rows.clear()
        for pid in sorted(pids):
            m = meta.get(pid) or {}
            alias = aliases.get(pid) or ""
            native = str(m.get("native_name") or "").strip()
            if app is not None and pid in app.relay.tabs:
                native = getattr(app.relay.tabs[pid], "native_name", "") or native
            display_alias = alias if alias else f"(из ТГ) {native or pid}"
            folder = folders.get(pid) or str(m.get("folder") or "")
            color_hex = colors.get(pid) or ""
            proxy_raw = proxies.get(pid) or str(m.get("proxy") or "")
            px_info = sanitize_proxy_info(parse_proxy_spec(proxy_raw))
            px_text = f"{px_info['type']}://{px_info['host']}:{px_info['port']}" if px_info else "Прямое (без прокси)"
            src_label = "⚡ tdata" if m.get("source") == "tdata" else "🔑 сессия"

            is_enabled = (not selected) or (pid in selected)
            if app is not None:
                tab = app.relay.tabs.get(pid)
                prob = app.problems.get(pid)
                if pid in getattr(app, "_manual_desktop_pids", {}):
                    st_text = "🪟 открыт в ТГ.exe"
                elif prob:
                    st_text = f"🔴 {prob[:22]}"
                elif tab is not None and tab.alive:
                    st_text = "🟢 работает"
                elif not is_enabled:
                    st_text = "⏸ выключен"
                else:
                    st_text = "⚪ ожидание"
            else:
                st_text = "🟢 готов (tdata)" if (is_enabled and m.get("source") == "tdata") else ("🟢 готов" if is_enabled else "⏸ выключен")

            if color_hex:
                cname = palette_names.get(color_hex.lower(), color_hex)
                col_label = f"● {cname}" if colors_on else f"○ {cname} (выкл)"
            else:
                col_label = "—"

            tag_name = f"pcol_{pid}"
            self.tree_prof.insert(
                "",
                "end",
                iid=str(pid),
                values=(st_text, src_label, col_label, display_alias, native or f"ID {pid}", folder or "—", px_text, str(pid)),
                tags=(tag_name,),
            )
            if colors_on and color_hex.startswith("#"):
                with contextlib.suppress(Exception):
                    self.tree_prof.tag_configure(tag_name, foreground=color_hex)

            self._profile_rows.append({"pid": pid, "native": native, "alias": alias, "folder": folder, "color": color_hex, "proxy": proxy_raw})

        if prev_pid and self.tree_prof.exists(prev_pid):
            self.tree_prof.selection_set(prev_pid)

    def _selected_profile_pid(self) -> int | None:
        sel = self.tree_prof.selection()
        if not sel:
            messagebox.showinfo("Выберите профиль", "Выберите профиль Telegram в таблице подключённых профилей.")
            return None
        return int(sel[0]) if sel[0].isdigit() else None

    def _toggle_selected_profile_active(self) -> None:
        pid = self._selected_profile_pid()
        if pid is None:
            return
        all_pids = {r["pid"] for r in self._profile_rows}
        selected = vault.get_selected_profiles()
        currently_on = (not selected) or (pid in selected)
        if currently_on:
            next_sel = (selected if selected else set(all_pids)) - {pid}
            vault.set_selected_profiles(next_sel)
            self._call_live_app_coro(lambda app: app.close_profile(pid, remove_from_selected=True))
        else:
            next_sel = set(selected or set()) | {pid}
            if next_sel >= all_pids:
                vault.set_selected_profiles(None)
            else:
                vault.set_selected_profiles(next_sel)
            self._call_live_app_coro(lambda app: app.open_profile(pid))
        self.root.after(250, self._refresh_profiles_table)

    def _delete_selected_profile(self) -> None:
        pid = self._selected_profile_pid()
        if pid is None:
            return
        if not messagebox.askyesno(
            "Удалить профиль из TG-Desktop",
            f"Отключить профиль ID {pid} и удалить его локальную сессию из программы?\n"
            f"(Папка самого десктопного Telegram / tdata и архив переписок затронуты НЕ будут.)",
        ):
            return

        async def _close_and_delete() -> None:
            from maxtg.app import GLOBAL_APP_REF
            if GLOBAL_APP_REF and self._server_loop:
                fut = asyncio.run_coroutine_threadsafe(GLOBAL_APP_REF[0].close_profile(pid, remove_from_selected=True), self._server_loop)
                with contextlib.suppress(Exception):
                    fut.result(timeout=5)
            sp = session_path_for_pid(pid)
            for ext in ("", "-journal", "-wal", "-shm"):
                with contextlib.suppress(OSError):
                    Path(str(sp) + ext).unlink(missing_ok=True)
            remove_account_meta(pid)

        threading.Thread(target=lambda: (asyncio.run(_close_and_delete()), self.root.after(100, self._refresh_profiles_table)), daemon=True).start()

    # ------------------------------------------------------------------ Edit Profile Dialog (Alias / Folder / Color / Proxy)
    def _edit_selected_profile(self) -> None:
        pid = self._selected_profile_pid()
        if pid is None:
            return
        meta = load_accounts_meta().get(pid) or {}
        native = str(meta.get("native_name") or f"ID {pid}")
        cur_alias = vault.get_profile_alias(pid) or ""
        cur_folder = vault.get_profile_folder(pid) or str(meta.get("folder") or "")
        cur_color = vault.get_profile_color(pid) or ""
        cur_proxy = vault.get_profile_proxy(pid) or str(meta.get("proxy") or "")

        dlg = tk.Toplevel(self.root)
        dlg.title(f"Настройка профиля · {cur_alias or native}")
        dlg.geometry("540x520")
        dlg.configure(bg=BG_CARD)
        dlg.transient(self.root)
        dlg.grab_set()

        pad = {"padx": 16}
        src_note = f" · tdata: {meta.get('work_dir')}" if meta.get("work_dir") else ""
        tk.Label(
            dlg,
            text=f"👤 Ник в самом Telegram (НЕ меняется):  {native}{src_note[:42]}",
            bg="#172554",
            fg="#93c5fd",
            font=("Segoe UI Semibold", 9),
            padx=10,
            pady=7,
            anchor="w",
        ).pack(fill="x", padx=16, pady=(14, 10))

        tk.Label(dlg, text="✏️ Подпись профиля в нашей программе (пусто = ник из ТГ):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w", **pad)
        v_alias = tk.StringVar(value=cur_alias)
        tk.Entry(dlg, textvariable=v_alias, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Segoe UI", 10)).pack(fill="x", padx=16, pady=(3, 10), ipady=5)

        tk.Label(dlg, text="📁 Папка в программе (опционально):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w", **pad)
        v_folder = tk.StringVar(value=cur_folder)
        tk.Entry(dlg, textvariable=v_folder, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Segoe UI", 10)).pack(fill="x", padx=16, pady=(3, 10), ipady=5)

        tk.Label(dlg, text="🌐 Прокси этого аккаунта (socks5://user:pass@ip:port, ip:port:user:pass, http://...):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w", **pad)
        v_proxy = tk.StringVar(value=cur_proxy)
        tk.Entry(dlg, textvariable=v_proxy, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10)).pack(fill="x", padx=16, pady=(3, 12), ipady=5)

        tk.Label(dlg, text="🎨 Индивидуальный цвет подсветки профиля (по желанию):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w", **pad)
        v_color = tk.StringVar(value=cur_color)
        pal_frame = tk.Frame(dlg, bg=BG_CARD)
        pal_frame.pack(fill="x", padx=16, pady=(6, 12))

        swatch_btns: list[tuple[str, tk.Button]] = []

        def _refresh_swatches() -> None:
            cur = v_color.get().lower()
            for hx, b in swatch_btns:
                is_on = hx.lower() == cur
                b.configure(relief="solid" if is_on else "flat", bd=2 if is_on else 0, text=f"✓ {b._lbl}" if is_on else b._lbl)

        for idx, (hx, lbl) in enumerate(vault.PROFILE_COLOR_PALETTE):
            b = tk.Button(
                pal_frame,
                text=lbl,
                bg=hx,
                fg="#ffffff",
                activebackground=hx,
                activeforeground="#ffffff",
                font=("Segoe UI Semibold", 8),
                width=13,
                pady=4,
                cursor="hand2",
                command=lambda _h=hx: (v_color.set(_h), _refresh_swatches()),
            )
            b._lbl = lbl  # type: ignore[attr-defined]
            b.grid(row=idx // 4, column=idx % 4, padx=3, pady=3, sticky="ew")
            swatch_btns.append((hx, b))
        for c_i in range(4):
            pal_frame.grid_columnconfigure(c_i, weight=1)
        _refresh_swatches()

        btn_row = tk.Frame(dlg, bg=BG_CARD)
        btn_row.pack(fill="x", padx=16, pady=(8, 14))

        tk.Button(
            btn_row,
            text="Без цвета",
            command=lambda: (v_color.set(""), _refresh_swatches()),
            bg="#334155",
            fg=FG_TEXT,
            relief="flat",
            padx=12,
            pady=6,
        ).pack(side="left")

        def _save() -> None:
            px_str = v_proxy.get().strip()
            if px_str and parse_proxy_spec(px_str) is None:
                messagebox.showerror("Неверный формат прокси", "Проверьте формат прокси:\nsocks5://user:pass@ip:port\nили ip:port:user:pass\nили mtproto://host:port:secret", parent=dlg)
                return
            vault.set_profile_alias(pid, v_alias.get().strip() or None)
            vault.set_profile_folder(pid, v_folder.get().strip() or None)
            col_chosen = v_color.get().strip()
            vault.set_profile_color(pid, col_chosen or None)
            if col_chosen and not vault.get_profile_colors_enabled():
                vault.set_profile_colors_enabled(True)
                self.var_colors_enabled.set(True)
            vault.set_profile_proxy(pid, px_str or None)
            save_account_meta(pid, folder=v_folder.get().strip(), proxy=px_str)
            self._notify_live_server_accounts_changed()
            self._refresh_profiles_table()
            dlg.destroy()

        tk.Button(
            btn_row,
            text="💾 Сохранить изменения",
            command=_save,
            bg=ACCENT_GREEN,
            fg="#fff",
            relief="flat",
            font=("Segoe UI Semibold", 10),
            padx=18,
            pady=6,
            cursor="hand2",
        ).pack(side="right")

    # ------------------------------------------------------------------ Manual Add Account Dialog (tdata / Code / QR / .session)
    def _open_add_account_dialog(self) -> None:
        dlg = tk.Toplevel(self.root)
        dlg.title("➕ Подключить аккаунт Telegram")
        dlg.geometry("620x660")
        dlg.configure(bg=BG_CARD)
        dlg.transient(self.root)
        dlg.grab_set()

        state: dict[str, Any] = {
            "client": None,
            "tmp_session_base": None,
            "phone": "",
            "phone_code_hash": "",
            "qr_login": None,
            "qr_photo": None,
        }

        def _cleanup_temp_client() -> None:
            cl = state.get("client")
            state["client"] = None
            if cl is not None:
                self.auth_worker.submit(cl.disconnect())

        def _on_dlg_close() -> None:
            _cleanup_temp_client()
            dlg.destroy()

        dlg.protocol("WM_DELETE_WINDOW", _on_dlg_close)

        meta_box = tk.Frame(dlg, bg=BG_CARD)
        meta_box.pack(fill="x", padx=14, pady=(12, 4))

        tk.Label(meta_box, text="🌐 Прокси этого ТГ (оставьте пустым при импорте tdata, если прокси уже вбит в самом ТГ):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI Semibold", 9)).pack(anchor="w")
        v_proxy = tk.StringVar(value="")
        tk.Entry(meta_box, textvariable=v_proxy, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10)).pack(fill="x", pady=(2, 7), ipady=4)

        row_af = tk.Frame(meta_box, bg=BG_CARD)
        row_af.pack(fill="x", pady=(0, 6))
        col1 = tk.Frame(row_af, bg=BG_CARD)
        col1.pack(side="left", fill="x", expand=True, padx=(0, 6))
        tk.Label(col1, text="✏️ Подпись в проге (пусто = авто):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w")
        v_alias = tk.StringVar(value="")
        tk.Entry(col1, textvariable=v_alias, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Segoe UI", 10)).pack(fill="x", pady=2, ipady=4)

        col2 = tk.Frame(row_af, bg=BG_CARD)
        col2.pack(side="left", fill="x", expand=True, padx=(6, 0))
        tk.Label(col2, text="📁 Папка (опционально):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w")
        v_folder = tk.StringVar(value="")
        tk.Entry(col2, textvariable=v_folder, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Segoe UI", 10)).pack(fill="x", pady=2, ipady=4)

        tk.Label(meta_box, text="🎨 Цвет подсветки профиля (по желанию):", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI", 9)).pack(anchor="w")
        v_color = tk.StringVar(value="")
        mini_pal = tk.Frame(meta_box, bg=BG_CARD)
        mini_pal.pack(fill="x", pady=(2, 8))
        sw_list: list[tuple[str, tk.Button]] = []

        def _upd_sw() -> None:
            c = v_color.get().lower()
            for hx, btn in sw_list:
                btn.configure(relief="solid" if hx.lower() == c else "flat", bd=2 if hx.lower() == c else 0)

        btn_none = tk.Button(mini_pal, text="Без", bg="#334155", fg=FG_TEXT, relief="solid", bd=2, font=("Segoe UI", 8), padx=6, command=lambda: (v_color.set(""), _upd_sw()))
        btn_none.pack(side="left", padx=(0, 4))
        sw_list.append(("", btn_none))
        for hx, _lbl in vault.PROFILE_COLOR_PALETTE:
            b = tk.Button(mini_pal, text="  ", bg=hx, activebackground=hx, relief="flat", padx=6, cursor="hand2", command=lambda _h=hx: (v_color.set(_h), _upd_sw()))
            b.pack(side="left", padx=2)
            sw_list.append((hx, b))

        nb = ttk.Notebook(dlg)
        nb.pack(fill="both", expand=True, padx=14, pady=6)

        tab_tdata = tk.Frame(nb, bg=BG_CARD, padx=14, pady=12)
        tab_code = tk.Frame(nb, bg=BG_CARD, padx=14, pady=12)
        tab_qr = tk.Frame(nb, bg=BG_CARD, padx=14, pady=12)
        tab_sess = tk.Frame(nb, bg=BG_CARD, padx=14, pady=12)
        nb.add(tab_tdata, text=" ⚡ Из папки tdata (без входа) ")
        nb.add(tab_code, text=" 📱 По коду ")
        nb.add(tab_qr, text=" 📷 По QR ")
        nb.add(tab_sess, text=" 📂 .session ")

        lbl_feedback = tk.Label(dlg, text="Готов к подключению.", bg=BG_CARD, fg="#93c5fd", font=("Segoe UI Semibold", 9), wraplength=580)
        lbl_feedback.pack(pady=(2, 10))

        def _set_feedback(txt: str, color: str = "#93c5fd") -> None:
            if dlg.winfo_exists():
                lbl_feedback.configure(text=txt, fg=color)

        # --- Tab 0: Direct single/multi tdata import ---
        tk.Label(
            tab_tdata,
            text="Выберите папку портативного Telegram (или саму папку tdata).\n"
                 "• Открывать Telegram.exe, вводить 5-значный код или 2FA НЕ нужно.\n"
                 "• Прокси подтянется из самого tdata автоматически (или из поля выше).",
            bg=BG_CARD,
            fg=FG_TEXT,
            justify="left",
            font=("Segoe UI", 9),
        ).pack(anchor="w", pady=(4, 10))

        tk.Label(tab_tdata, text="Локальный ПИН-код Telegram Desktop (только если установлен на папке):", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI", 9)).pack(anchor="w")
        v_tdata_pin = tk.StringVar(value="")
        tk.Entry(tab_tdata, textvariable=v_tdata_pin, show="•", bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 11)).pack(fill="x", pady=(3, 14), ipady=5)

        def _pick_single_tdata() -> None:
            from maxtg.app import import_tdata_accounts_to_disk

            f = filedialog.askdirectory(parent=dlg, title="Выберите папку портативного Telegram или tdata")
            if not f:
                return
            px_str = v_proxy.get().strip()
            if px_str and parse_proxy_spec(px_str) is None:
                _set_feedback("❌ Неверный формат прокси в поле выше.", "#fca5a5")
                return
            try:
                res = import_tdata_accounts_to_disk(
                    f,
                    passcode=v_tdata_pin.get(),
                    default_proxy=px_str,
                    default_folder=v_folder.get().strip(),
                    default_alias=v_alias.get().strip(),
                    close_exe=bool(self.var_tdata_autoclose.get()),
                    force_session_overwrite=True,
                )
                col_str = v_color.get().strip()
                if col_str:
                    for p_id in res["imported_pids"]:
                        vault.set_profile_color(int(p_id), col_str)
                    if not vault.get_profile_colors_enabled():
                        vault.set_profile_colors_enabled(True)
                        self.var_colors_enabled.set(True)
                self._refresh_profiles_table()
                self._notify_live_server_accounts_changed()
                messagebox.showinfo(
                    "tdata подключён!",
                    f"✅ Импортировано аккаунтов из tdata: {len(res['imported_pids'])} шт.",
                    parent=dlg,
                )
                dlg.destroy()
            except TDataPasscodeRequired as exc:
                _set_feedback(f"🔐 {exc}", "#fbbf24")
            except TDataError as exc:
                _set_feedback(f"❌ {exc}", "#fca5a5")
            except Exception as exc:
                _set_feedback(f"❌ Ошибка чтения tdata: {exc}", "#fca5a5")

        tk.Button(tab_tdata, text="⚡ Выбрать папку ТГ / tdata и подключить мгновенно", command=_pick_single_tdata, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 10), pady=8, cursor="hand2").pack(fill="x")

        async def _finalize_authorized_client(cl: Any, tmp_base: Path) -> None:
            me = await cl.get_me()
            if me is None:
                raise RuntimeError("Не удалось получить профиль аккаунта после входа.")
            pid = int(me.id)
            native = format_native_tg_display(
                getattr(me, "first_name", "") or "",
                getattr(me, "last_name", "") or "",
                getattr(me, "username", "") or "",
                getattr(me, "phone", "") or "",
                pid,
            )
            await cl.disconnect()
            state["client"] = None

            src_sess = Path(str(tmp_base) + ".session")
            dst_sess = session_path_for_pid(pid)
            dst_sess.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_sess, dst_sess)
            with contextlib.suppress(OSError):
                src_sess.unlink(missing_ok=True)

            px_str = v_proxy.get().strip()
            alias_str = v_alias.get().strip()
            folder_str = v_folder.get().strip()
            col_str = v_color.get().strip()

            if alias_str:
                vault.set_profile_alias(pid, alias_str)
            if folder_str:
                vault.set_profile_folder(pid, folder_str)
            if px_str:
                vault.set_profile_proxy(pid, px_str)
            if col_str:
                vault.set_profile_color(pid, col_str)
                if not vault.get_profile_colors_enabled():
                    vault.set_profile_colors_enabled(True)
                    self.root.after(0, lambda: self.var_colors_enabled.set(True))

            save_account_meta(
                pid,
                source="session",
                native_name=native,
                username=str(getattr(me, "username", "") or ""),
                phone=str(getattr(me, "phone", "") or ""),
                first_name=str(getattr(me, "first_name", "") or ""),
                last_name=str(getattr(me, "last_name", "") or ""),
                folder=folder_str,
                proxy=px_str,
            )

            sel = vault.get_selected_profiles()
            if sel:
                sel.add(pid)
                vault.set_selected_profiles(sel)

            self._call_live_app_coro(lambda app: app.open_profile(pid))

            def _done_ui() -> None:
                self._refresh_profiles_table()
                messagebox.showinfo(
                    "Аккаунт подключён!",
                    f"✅ Telegram-аккаунт успешно подключён!\n\nНик в самом ТГ: {native}\nПодпись в проге: {alias_str or native}",
                    parent=dlg,
                )
                dlg.destroy()

            self.root.after(0, _done_ui)

        async def _ensure_temp_client() -> tuple[Any, Path]:
            px_str = v_proxy.get().strip()
            if px_str and parse_proxy_spec(px_str) is None:
                raise ValueError("Неверный формат прокси. Пример: socks5://user:pass@1.2.3.4:1080 или ip:port:user:pass")
            _cleanup_temp_client()
            tmp_dir = Path(tempfile.gettempdir()) / "tg_desktop_login"
            tmp_dir.mkdir(parents=True, exist_ok=True)
            tmp_base = tmp_dir / f"login_{os.urandom(4).hex()}"
            cl = make_telethon_client(tmp_base, px_str)
            await cl.connect()
            state["client"] = cl
            state["tmp_session_base"] = tmp_base
            return cl, tmp_base

        # --- Tab 1: Phone + Code + 2FA ---
        tk.Label(tab_code, text="1. Номер телефона аккаунта (например +79991234567):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w")
        f_ph = tk.Frame(tab_code, bg=BG_CARD)
        f_ph.pack(fill="x", pady=(3, 10))
        v_phone = tk.StringVar()
        tk.Entry(f_ph, textvariable=v_phone, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 11)).pack(side="left", fill="x", expand=True, padx=(0, 8), ipady=5)

        def _send_code() -> None:
            ph = v_phone.get().strip()
            if not ph:
                _set_feedback("Введите номер телефона в международном формате (+7...)", "#fca5a5")
                return
            _set_feedback("⏳ Подключаюсь через прокси и отправляю код…", "#fbbf24")

            async def _job() -> None:
                try:
                    cl, _ = await _ensure_temp_client()
                    sent = await cl.send_code_request(ph)
                    state["phone"] = ph
                    state["phone_code_hash"] = sent.phone_code_hash
                    self.root.after(0, lambda: _set_feedback("✅ Код отправлен в Telegram!", "#34d399"))
                except Exception as exc:
                    err_msg = str(exc)
                    self.root.after(0, lambda: _set_feedback(f"❌ Ошибка отправки кода: {err_msg}", "#fca5a5"))

            self.auth_worker.submit(_job())

        tk.Button(f_ph, text="📨 Получить код", command=_send_code, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), padx=12, pady=5).pack(side="right")

        tk.Label(tab_code, text="2. Пятизначный код из Telegram:", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w")
        v_code = tk.StringVar()
        tk.Entry(tab_code, textvariable=v_code, bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 12)).pack(fill="x", pady=(3, 10), ipady=5)

        tk.Label(tab_code, text="3. Облачный пароль 2FA (если включён):", bg=BG_CARD, fg=FG_TEXT, font=("Segoe UI", 9)).pack(anchor="w")
        v_2fa = tk.StringVar()
        tk.Entry(tab_code, textvariable=v_2fa, show="•", bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 11)).pack(fill="x", pady=(3, 12), ipady=5)

        def _confirm_code() -> None:
            cl = state.get("client")
            tmp_base = state.get("tmp_session_base")
            code = v_code.get().strip().replace("-", "").replace(" ", "")
            pwd_2fa = v_2fa.get()
            if cl is None or not tmp_base or not state.get("phone"):
                _set_feedback("Сначала нажмите «📨 Получить код».", "#fca5a5")
                return
            if not code and not pwd_2fa:
                _set_feedback("Введите код подтверждения из Telegram.", "#fca5a5")
                return
            _set_feedback("⏳ Проверяю код и авторизую сессию…", "#fbbf24")

            async def _job() -> None:
                from telethon.errors import SessionPasswordNeededError

                try:
                    if code:
                        try:
                            await cl.sign_in(phone=state["phone"], code=code, phone_code_hash=state["phone_code_hash"])
                        except SessionPasswordNeededError:
                            if not pwd_2fa:
                                self.root.after(0, lambda: _set_feedback("🔐 Включён пароль 2FA — введите его в поле 3 и нажмите кнопку ещё раз.", "#fbbf24"))
                                return
                            await cl.sign_in(password=pwd_2fa)
                    else:
                        await cl.sign_in(password=pwd_2fa)
                    await _finalize_authorized_client(cl, tmp_base)
                except Exception as exc:
                    err_msg = str(exc)
                    self.root.after(0, lambda: _set_feedback(f"❌ Ошибка входа: {err_msg}", "#fca5a5"))

            self.auth_worker.submit(_job())

        tk.Button(tab_code, text="✅ Подтвердить и подключить профиль", command=_confirm_code, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 10), pady=7, cursor="hand2").pack(fill="x")

        # --- Tab 2: QR Login ---
        lbl_qr_img = tk.Label(tab_qr, text="Нажмите «Сгенерировать QR-код» ниже", bg=BG_INPUT, fg=FG_MUTED, width=34, height=11)
        lbl_qr_img.pack(pady=(2, 8))

        tk.Label(tab_qr, text="Если на аккаунте есть 2FA пароль, укажите его заранее или после сканирования:", bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI", 8)).pack()
        v_qr_2fa = tk.StringVar()
        tk.Entry(tab_qr, textvariable=v_qr_2fa, show="•", bg=BG_INPUT, fg=FG_TEXT, insertbackground=FG_TEXT, relief="flat", font=("Consolas", 10)).pack(fill="x", pady=(3, 8), ipady=4)

        def _start_qr() -> None:
            _set_feedback("⏳ Генерирую QR-код Telegram через выбранный прокси…", "#fbbf24")

            async def _job() -> None:
                import segno
                from PIL import Image, ImageTk
                from telethon.errors import SessionPasswordNeededError

                try:
                    cl, tmp_base = await _ensure_temp_client()
                    qr_login = await cl.qr_login()
                    state["qr_login"] = qr_login
                    buf = io.BytesIO()
                    segno.make(qr_login.url, error="m").save(buf, kind="png", scale=6, border=2)
                    buf.seek(0)
                    pil_img = Image.open(buf).resize((210, 210))

                    def _show_qr() -> None:
                        if not dlg.winfo_exists():
                            return
                        photo = ImageTk.PhotoImage(pil_img)
                        state["qr_photo"] = photo
                        lbl_qr_img.configure(image=photo, text="", width=215, height=215)
                        _set_feedback("📷 Отсканируйте QR-код с телефона (Настройки → Устройства → Подключить устройство)", "#34d399")

                    self.root.after(0, _show_qr)
                    try:
                        await qr_login.wait(timeout=120)
                    except SessionPasswordNeededError:
                        pw = v_qr_2fa.get()
                        if not pw:
                            self.root.after(0, lambda: _set_feedback("🔐 Нужен пароль 2FA! Введите его выше и нажмите «Подтвердить 2FA для QR».", "#fbbf24"))
                            return
                        await cl.sign_in(password=pw)
                    await _finalize_authorized_client(cl, tmp_base)
                except Exception as exc:
                    err_msg = str(exc)
                    self.root.after(0, lambda: _set_feedback(f"❌ QR-вход: {err_msg}", "#fca5a5"))

            self.auth_worker.submit(_job())

        def _confirm_qr_2fa() -> None:
            cl = state.get("client")
            tmp_base = state.get("tmp_session_base")
            pw = v_qr_2fa.get()
            if not cl or not tmp_base or not pw:
                _set_feedback("Введите облачный пароль 2FA выше.", "#fca5a5")
                return

            async def _job() -> None:
                try:
                    await cl.sign_in(password=pw)
                    await _finalize_authorized_client(cl, tmp_base)
                except Exception as exc:
                    err_msg = str(exc)
                    self.root.after(0, lambda: _set_feedback(f"❌ Ошибка 2FA: {err_msg}", "#fca5a5"))

            self.auth_worker.submit(_job())

        qr_btns = tk.Frame(tab_qr, bg=BG_CARD)
        qr_btns.pack(fill="x")
        tk.Button(qr_btns, text="📷 Сгенерировать QR-код", command=_start_qr, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), pady=6).pack(side="left", fill="x", expand=True, padx=(0, 4))
        tk.Button(qr_btns, text="🔐 Подтвердить 2FA для QR", command=_confirm_qr_2fa, bg=ACCENT_GREEN, fg="#fff", relief="flat", font=("Segoe UI Semibold", 9), pady=6).pack(side="right", fill="x", expand=True, padx=(4, 0))

        # --- Tab 3: Import existing .session ---
        tk.Label(
            tab_sess,
            text="Если у вас уже есть готовый файл сессии Telethon (.session), выберите его.\nПрокси, подпись, папка и цвет из полей выше применятся автоматически.",
            bg=BG_CARD,
            fg=FG_MUTED,
            justify="left",
            font=("Segoe UI", 9),
        ).pack(anchor="w", pady=(6, 14))

        def _import_session_file() -> None:
            fpath = filedialog.askopenfilename(
                parent=dlg,
                title="Выберите файл Telethon .session",
                filetypes=[("Telethon Session", "*.session"), ("Все файлы", "*.*")],
            )
            if not fpath:
                return
            _set_feedback("⏳ Проверяю сессию через указанный прокси…", "#fbbf24")

            async def _job() -> None:
                try:
                    px_str = v_proxy.get().strip()
                    if px_str and parse_proxy_spec(px_str) is None:
                        raise ValueError("Неверный формат прокси.")
                    tmp_dir = Path(tempfile.gettempdir()) / "tg_desktop_login"
                    tmp_dir.mkdir(parents=True, exist_ok=True)
                    tmp_base = tmp_dir / f"imp_{os.urandom(4).hex()}"
                    shutil.copy2(fpath, str(tmp_base) + ".session")
                    cl = make_telethon_client(tmp_base, px_str)
                    await cl.connect()
                    state["client"] = cl
                    state["tmp_session_base"] = tmp_base
                    if not await cl.is_user_authorized():
                        await cl.disconnect()
                        raise RuntimeError("Эта .session не авторизована или устарела.")
                    await _finalize_authorized_client(cl, tmp_base)
                except Exception as exc:
                    err_msg = str(exc)
                    self.root.after(0, lambda: _set_feedback(f"❌ Импорт .session: {err_msg}", "#fca5a5"))

            self.auth_worker.submit(_job())

        tk.Button(tab_sess, text="📂 Выбрать файл .session и подключить", command=_import_session_file, bg=ACCENT, fg="#fff", relief="flat", font=("Segoe UI Semibold", 10), pady=8, cursor="hand2").pack(fill="x")

    # ------------------------------------------------------------------ UI Periodic Poller
    def _poll_ui(self) -> None:
        from maxtg.app import GLOBAL_APP_REF

        lines_added = 0
        while lines_added < 40:
            try:
                line = self._log_queue.get_nowait()
            except queue.Empty:
                break
            self.txt_log.configure(state="normal")
            self.txt_log.insert("end", line + "\n")
            lines_added += 1
        if lines_added:
            total_lines = int(self.txt_log.index("end-1c").split(".")[0])
            if total_lines > 500:
                self.txt_log.delete("1.0", f"{total_lines - 400}.0")
            self.txt_log.see("end")
            self.txt_log.configure(state="disabled")

        if self._server_running and GLOBAL_APP_REF:
            app = GLOBAL_APP_REF[0]
            url = getattr(app, "webapp_url", "") or getattr(app.relay, "app_url", "")
            n_on = len(app.relay.tabs)
            mode_s = "без ТГ-бота" if getattr(app.relay, "bot", None) is None else f"@{app.bot_username}"
            if url:
                self.lbl_status.configure(text=f"🟢 Работает ({mode_s}) · профилей: {n_on} · {url}", fg="#34d399")
            else:
                self.lbl_status.configure(text=f"🟢 Запущен ({mode_s}, порт {app.webapp_port}) · профилей: {n_on} · туннель…", fg="#34d399")

        cur_pcol_en = vault.get_profile_colors_enabled()
        if bool(self.var_colors_enabled.get()) != cur_pcol_en:
            self.var_colors_enabled.set(cur_pcol_en)

        if not hasattr(self, "_tick_cnt"):
            self._tick_cnt = 0
        self._tick_cnt += 1
        if self._tick_cnt % 6 == 0:
            self._refresh_profiles_table()
        if self._tick_cnt % 15 == 0:
            self._refresh_tdata_summary()

        self.root.after(600, self._poll_ui)

    def _on_close(self) -> None:
        if self._server_running:
            if not messagebox.askyesno("Выход из TG-Desktop", "Остановить сервер TG-Desktop и закрыть программу?"):
                return
            self._stop_server()
        self.root.destroy()


def launch_gui(*, autostart: bool = False) -> None:
    os.environ["TG2TG_VIA_GUI"] = "1"
    root = tk.Tk()
    TgDesktopGUI(root, autostart=autostart)
    root.mainloop()
