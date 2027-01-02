"""
TG-Desktop Runtime: connect linked Desktop Telegram accounts via Telethon MTProto (with per-profile proxies),
mirror incoming DMs to the Telegram bot, serve the WebApp + compatible HTTP API, and run Cloudflare Tunnel.

Explicitly excludes:
- Poster (OwnPoster / TelePoster)
- Central Bot / Central Hub
- Profile drop / QR crash alerts
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import hashlib
import html
import io
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
import zipfile
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import (
    BotCommand,
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    MenuButtonWebApp,
    Message as TgMessage,
    ReplyKeyboardMarkup,
    WebAppInfo,
)

from maxtg import net, perf, updater, vault
from maxtg.archive import Archive, ArchiveSync
from maxtg.dolphin import (
    Dolphin,
    Profile,
    discover_running_desktop_telegrams,
    load_accounts_meta,
    save_account_meta,
    session_path_for_pid,
    sessions_dir,
)
from maxtg.maxweb import MaxError, MaxTab, NoMaxTab
from maxtg.paths import data_dir
from maxtg.relay import Relay
from maxtg.tdata import (
    TDESKTOP_API_HASH,
    TDESKTOP_API_ID,
    TDataError,
    TDataPasscodeRequired,
    close_desktop_telegram_for_workdir,
    discover_tdata_folders,
    is_bogus_auto_telegram_alias,
    is_synthetic_tdata_uid,
    launch_desktop_telegram,
    read_tdata_accounts,
    synthetic_uid_for_auth_key,
    write_telethon_session_from_tdata,
)
from maxtg.tunnel import Tunnel, preferred_port
from maxtg.webapp import MiniApp, make_web_token, serve

logger = logging.getLogger("maxtg")

LOG_DIR = data_dir() / "logs"
WEB_NOTIFY_FILE = data_dir() / "web_notify.json"

# Shared reference so the Desktop GUI (when running in-process) can inspect live state & hot-reload profiles.
GLOBAL_APP_REF: list["App"] = []


def setup_logging(level: int = logging.INFO) -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_file = LOG_DIR / "tg_desktop.log"
    root = logging.getLogger()
    if not any(isinstance(h, RotatingFileHandler) for h in root.handlers):
        root.setLevel(level)
        fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
        fh = RotatingFileHandler(log_file, maxBytes=8 * 1024 * 1024, backupCount=3, encoding="utf-8")
        fh.setFormatter(fmt)
        root.addHandler(fh)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(sh)
    for noisy in ("telethon.network", "aiohttp.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return log_file


def _web_notify_state() -> dict:
    try:
        return json.loads(WEB_NOTIFY_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _save_web_notify(url: str, ver: str) -> None:
    try:
        WEB_NOTIFY_FILE.parent.mkdir(parents=True, exist_ok=True)
        WEB_NOTIFY_FILE.write_text(json.dumps({"url": url, "ver": ver}), encoding="utf-8")
    except OSError:
        pass


def _web_notify_kind(prev: dict, url: str, ver: str) -> str | None:
    if not url:
        return None
    if prev.get("url") and prev.get("url") != url:
        return "url"
    if not prev.get("url"):
        return "first"
    if prev.get("ver") and prev.get("ver") != ver:
        return "ver"
    return None


def collect_live_lead_chat_ids(
    relay: Any,
    mini: Any = None,
    *,
    include_excluded: bool = False,
    include_authoritative: bool = False,
) -> Any:
    """Collect live 1-on-1 lead DIALOG chat IDs from connected Telegram tabs and SWR caches,
    excluding Saved Messages («Избранное») and service accounts (777000)."""
    from maxtg.archive import is_excluded_lead_dialog_title

    me_ids: dict[int, int] = {}
    live_by_pid: dict[int, set[int]] = {}
    excluded_by_pid: dict[int, set[int]] = {}
    self_dialogs_by_pid: dict[int, set[int]] = {}
    authoritative_pids: set[int] = set()
    tabs = getattr(relay, "tabs", None) or {}
    draft_only_by_pid: dict[int, set[int]] = {}
    has_msg_by_pid: dict[int, set[int]] = {}
    drafts_store = getattr(mini, "drafts", None) if mini is not None else None
    draft_keys: set[tuple[int, int]] = set()
    try:
        for dk, dv in list((getattr(drafts_store, "data", None) or {}).items()):
            ps, _, cs = str(dk).partition(":")
            if ps.lstrip("-").isdigit() and cs.lstrip("-").isdigit():
                d_txt = dv.get("text") if isinstance(dv, dict) else dv
                if str(d_txt or "").strip():
                    draft_keys.add((int(ps), int(cs)))
    except Exception:
        draft_keys = set()

    def _mark_excluded(pid: int, cid: int, *, is_self: bool = False) -> None:
        if cid:
            excluded_by_pid.setdefault(pid, set()).add(cid)
            if is_self:
                self_dialogs_by_pid.setdefault(pid, set()).add(cid)

    def _inspect_chat(
        pid: int,
        cd: dict,
        me_id: int | None,
        users_map: dict,
        marks_map: dict | None = None,
        fallback_cid: Any = None,
    ) -> None:
        if not isinstance(cd, dict):
            return
        if str(cd.get("type") or "").upper() != "DIALOG":
            return
        try:
            raw_cid = cd.get("id") if cd.get("id") is not None else fallback_cid
            cid = int(raw_cid or 0)
        except (TypeError, ValueError):
            return
        if cid <= 0:
            if cid != 0:
                _mark_excluded(pid, cid)
            return
        if cid in (777000, 42777, 543835):
            _mark_excluded(pid, cid)
            return
        if me_id and cid == me_id:
            _mark_excluded(pid, cid, is_self=True)
            return
        st = str(cd.get("status") or "").upper()
        if st in ("REMOVED", "LEFT", "CLOSED"):
            _mark_excluded(pid, cid)
            return
        has_lm_key = ("lastMessage" in cd) or ("last_message" in cd)
        lm_obj = cd.get("lastMessage") if "lastMessage" in cd else cd.get("last_message")
        has_real_msg = isinstance(lm_obj, dict) and bool(
            lm_obj.get("id")
            or int(lm_obj.get("time") or 0) > 0
            or str(lm_obj.get("text") or "").strip()
            or lm_obj.get("attaches")
        )
        if has_real_msg:
            has_msg_by_pid.setdefault(pid, set()).add(cid)
        elif has_lm_key or (pid, cid) in draft_keys:
            draft_only_by_pid.setdefault(pid, set()).add(cid)
            return
        peer_id = int(cd.get("peer") or cid)
        if peer_id in (777000, 42777, 543835) or peer_id <= 0:
            _mark_excluded(pid, cid)
            return
        if me_id and peer_id == me_id:
            _mark_excluded(pid, cid, is_self=True)
            return
        if is_excluded_lead_dialog_title(cd.get("title")):
            is_saved = "избранн" in str(cd.get("title") or "").lower() or "saved" in str(cd.get("title") or "").lower()
            _mark_excluded(pid, cid, is_self=is_saved)
            return
        if isinstance(users_map, dict) and peer_id in users_map:
            uobj = users_map[peer_id]
            uname = uobj.get("name") if isinstance(uobj, dict) else getattr(uobj, "name", None)
            if is_excluded_lead_dialog_title(uname):
                _mark_excluded(pid, cid)
                return
        live_by_pid.setdefault(pid, set()).add(cid)

    for raw_pid, tab in list(tabs.items()):
        try:
            pid = int(raw_pid)
        except (TypeError, ValueError):
            continue
        me_val = getattr(tab, "me_id", None) if tab is not None else None
        me_id = int(me_val) if isinstance(me_val, int) and me_val > 0 else None
        if me_id:
            me_ids[pid] = me_id
        users_map = getattr(tab, "_users", None) if tab is not None else {}
        if not isinstance(users_map, dict):
            users_map = {}
        marks_map = getattr(tab, "_marks", None) if tab is not None else {}
        if not isinstance(marks_map, dict):
            marks_map = {}
        raw_tab_chats = getattr(tab, "_chats", None) if tab is not None else None
        if isinstance(raw_tab_chats, dict):
            for ck, cobj in list(raw_tab_chats.items()):
                if isinstance(cobj, dict):
                    _inspect_chat(pid, cobj, me_id, users_map, marks_map, fallback_cid=ck)
                elif hasattr(cobj, "model_dump"):
                    with contextlib.suppress(Exception):
                        _inspect_chat(pid, cobj.model_dump(by_alias=True), me_id, users_map, marks_map, fallback_cid=ck)

    if mini is not None:
        for attr_name in ("_allchats", "_unread"):
            cache = getattr(mini, attr_name, None)
            if isinstance(cache, dict):
                for raw_pid, hit in list(cache.items()):
                    try:
                        pid = int(raw_pid)
                    except (TypeError, ValueError):
                        continue
                    if isinstance(hit, tuple) and len(hit) >= 3 and isinstance(hit[2], list):
                        if pid in tabs and len(hit[2]) < 220:
                            authoritative_pids.add(pid)
                            live_by_pid.setdefault(pid, set())
                        tab = tabs.get(pid)
                        u_map = getattr(tab, "_users", {}) if tab is not None else {}
                        m_map = getattr(tab, "_marks", {}) if tab is not None else {}
                        for cd in hit[2]:
                            _inspect_chat(pid, cd, me_ids.get(pid), u_map if isinstance(u_map, dict) else {}, m_map if isinstance(m_map, dict) else {})

    for pid, d_cids in draft_only_by_pid.items():
        for ec in (d_cids - has_msg_by_pid.get(pid, set())):
            _mark_excluded(pid, ec)
    for pid, ex_cids in excluded_by_pid.items():
        if pid in live_by_pid:
            live_by_pid[pid].difference_update(ex_cids)

    if include_excluded and include_authoritative:
        return me_ids, live_by_pid, excluded_by_pid, self_dialogs_by_pid, authoritative_pids
    if include_excluded:
        return me_ids, live_by_pid, excluded_by_pid, self_dialogs_by_pid
    return me_ids, live_by_pid


async def _start_big_files(owner_id: int, *, force_fresh: bool = False, bot_token_override: str | None = None):
    api_id, api_hash = vault.tg_api()
    from maxtg.bigfiles import BigFiles

    tok = (bot_token_override or vault.get(vault.TG_BOT_TOKEN) or "").strip()
    if not tok:
        return None
    saved_sess = None if force_fresh else vault.get(vault.TG_MTPROTO_SESSION)
    big = BigFiles(
        int(api_id),
        api_hash,
        tok,
        saved_sess,
        on_session_save=lambda s: vault.put(vault.TG_MTPROTO_SESSION, s),
    )
    try:
        session = await big.start()
        if session:
            vault.put(vault.TG_MTPROTO_SESSION, session)
        logger.info("Большие файлы: включено (до 2 ГБ)")
        return big
    except Exception as exc:
        logger.warning("Большие файлы недоступны (%s) — работают обычные лимиты 20/50 МБ", exc)
        await big.close()
        return None


def _backup_full_bytes(relay: Any = None) -> tuple[bytes, dict]:
    from maxtg.version import VERSION

    buf = io.BytesIO()
    dd = data_dir()
    seen: set[str] = set()
    files = [getattr(vault, "CONFIG_FILE", None)] + sorted(dd.glob("*.json"))
    skip = {"_pre_restore_backup.zip", "_restore.zip", "stale_heal.json", "update_attempt.json", "last_backup.json"}

    meta = {
        "version": VERSION,
        "created_at": int(time.time()),
        "created_iso": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "messages_count": 0,
        "contacts_count": 0,
        "chats_count": 0,
        "files": [],
        "has_archive": False,
    }

    archive_dir = dd / "archive"
    archive_file = archive_dir / "archive.db"
    db_bytes = None
    if archive_file.exists():
        try:
            if relay and getattr(relay, "archive", None):
                with contextlib.suppress(Exception):
                    relay.archive.checkpoint("PASSIVE")
            src = sqlite3.connect(f"file:{archive_file.as_posix()}?mode=ro", uri=True)
            mem = sqlite3.connect(":memory:")
            src.backup(mem)
            src.close()
            for col_key, tbl in (("messages_count", "messages"), ("contacts_count", "contacts"), ("chats_count", "chats")):
                with contextlib.suppress(Exception):
                    meta[col_key] = int(mem.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0])
            with contextlib.suppress(Exception):
                mem.execute("VACUUM")
            if hasattr(mem, "serialize"):
                db_bytes = mem.serialize()
            mem.close()
            meta["has_archive"] = bool(db_bytes)
        except Exception as exc:
            logger.warning("[BACKUP] Ошибка безопасного бэкапа archive.db: %s", exc)

    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        if db_bytes:
            z.writestr("archive.db", db_bytes)
            meta["files"].append("archive.db")
        csv_file = archive_dir / "contacts.csv"
        if csv_file.exists():
            with contextlib.suppress(OSError):
                z.write(csv_file, arcname="contacts.csv")
                meta["files"].append("contacts.csv")
        for p in files:
            try:
                if p and p.exists() and p.name not in seen and p.name not in skip and p.stat().st_size < 10_000_000:
                    z.write(p, arcname=p.name)
                    seen.add(p.name)
                    meta["files"].append(p.name)
            except OSError:
                pass
        z.writestr("backup_meta.json", json.dumps(meta, ensure_ascii=False, indent=2))

    with contextlib.suppress(Exception):
        (dd / "last_backup.json").write_text(
            json.dumps(
                {
                    "timestamp": time.time(),
                    "time_iso": meta["created_iso"],
                    "messages_count": meta.get("messages_count", 0),
                    "contacts_count": meta.get("contacts_count", 0),
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
    return buf.getvalue(), meta


def _backup_bytes(relay: Any = None) -> bytes:
    return _backup_full_bytes(relay)[0]


def _apply_backup_full(zip_bytes: "bytes | str | Path", relay: Any = None) -> tuple[int, dict]:
    import tempfile

    dd = data_dir()
    dd.mkdir(parents=True, exist_ok=True)
    archive_dir = dd / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(Exception):
        old_bkp, _ = _backup_full_bytes(relay)
        (dd / "_pre_restore_backup.zip").write_bytes(old_bkp)

    cfg = getattr(vault, "CONFIG_FILE", None)
    n = 0
    meta: dict[str, Any] = {}
    z_src: Any = Path(zip_bytes) if isinstance(zip_bytes, (str, Path)) else io.BytesIO(zip_bytes)
    with zipfile.ZipFile(z_src, "r") as z:
        names = z.namelist()
        if "backup_meta.json" in names:
            with contextlib.suppress(Exception):
                meta = json.loads(z.read("backup_meta.json").decode("utf-8"))
        if "archive.db" in names or "archive/archive.db" in names:
            arc_name = "archive.db" if "archive.db" in names else "archive/archive.db"
            tf_path = None
            try:
                with tempfile.NamedTemporaryFile(delete=False, suffix=".db") as tf:
                    with z.open(arc_name, "r") as src_f:
                        shutil.copyfileobj(src_f, tf, length=1024 * 1024)
                    tf_path = tf.name
                if relay and getattr(relay, "archive", None):
                    with contextlib.suppress(Exception):
                        relay.archive.close()
                target_db = archive_dir / "archive.db"
                src_conn = sqlite3.connect(tf_path)
                try:
                    dst_conn = sqlite3.connect(str(target_db))
                    try:
                        dst_conn.execute("PRAGMA busy_timeout=30000")
                        src_conn.backup(dst_conn)
                        dst_conn.commit()
                    finally:
                        dst_conn.close()
                finally:
                    src_conn.close()
                if relay is not None:
                    with contextlib.suppress(Exception):
                        new_arch = Archive(archive_dir)
                        relay.archive = new_arch
                        if getattr(relay, "mini", None) is not None:
                            relay.mini.archive = new_arch
                n += 1
                meta["has_archive"] = True
            finally:
                if tf_path and os.path.exists(tf_path):
                    with contextlib.suppress(Exception):
                        os.unlink(tf_path)
        for name in names:
            clean_name = os.path.basename(name)
            if not clean_name.endswith(".json") or clean_name in ("backup_meta.json", "update_attempt.json"):
                continue
            target = cfg if (cfg is not None and clean_name == cfg.name) else (dd / clean_name)
            target.write_bytes(z.read(name))
            n += 1
    return n, meta


def _relaunch_args() -> list[str]:
    if updater.is_frozen() or os.environ.get("TG2TG_VIA_GUI") == "1":
        return ["--autostart"]
    return ["run"]


def _last_backup_age_seconds() -> float | None:
    lb_file = data_dir() / "last_backup.json"
    if not lb_file.exists():
        return None
    try:
        data = json.loads(lb_file.read_text(encoding="utf-8"))
        ts = float(data.get("timestamp", 0))
        if ts > 0:
            return time.time() - ts
    except Exception:
        pass
    return None


def _wipe_database(relay: Any = None) -> int:
    dd = data_dir()
    archive_dir = dd / "archive"
    removed = 0
    if relay and getattr(relay, "archive", None):
        with contextlib.suppress(Exception):
            relay.archive.close()
    for fn in ("archive.db", "archive.db-wal", "archive.db-shm", "contacts.csv"):
        p = archive_dir / fn
        if p.exists():
            with contextlib.suppress(Exception):
                p.unlink(missing_ok=True)
                removed += 1
    cfg = getattr(vault, "CONFIG_FILE", None)
    skip = {"config.json", "_pre_restore_backup.zip", "github_token.txt", "web_notify.json", "update_attempt.json", "tg_accounts_meta.json"}
    if cfg is not None:
        skip.add(cfg.name)
    for p in dd.glob("*.json"):
        if p.name not in skip:
            with contextlib.suppress(Exception):
                p.unlink(missing_ok=True)
                removed += 1
    (dd / "last_backup.json").unlink(missing_ok=True)
    return removed


def clean_bogus_auto_aliases() -> int:
    """Clear old auto-generated generic aliases like `Telegram (#1)` so real Telegram nicknames show up."""
    cleaned = 0
    for pid, al in list(vault.get_profile_aliases().items()):
        if is_bogus_auto_telegram_alias(al):
            vault.set_profile_alias(pid, None)
            cleaned += 1
    return cleaned


def import_tdata_accounts_to_disk(
    path: str | Path,
    *,
    passcode: str = "",
    root_dir: Path | None = None,
    default_proxy: str = "",
    default_folder: str = "",
    default_alias: str = "",
    close_exe: bool | None = None,
    force_session_overwrite: bool = False,
) -> dict[str, Any]:
    """Decrypt a `tdata` folder directly into local Telethon `.session` files (`api_id=2040`) and metadata.
    Never modifies the user's real Telegram profile, requires no 5-digit code/QR/2FA, and optionally closes
    any running `Telegram.exe` for that `work_dir` so two sockets never collide on the same `auth_key`."""
    accounts = read_tdata_accounts(path, passcode=passcode, root_dir=root_dir)
    if close_exe is None:
        close_exe = vault.get_tdata_auto_close_exe()

    closed_cnt = 0
    seen_workdirs: set[str] = set()
    if close_exe:
        for acc in accounts:
            if acc.work_dir:
                norm_wd = os.path.normcase(os.path.abspath(acc.work_dir))
                if norm_wd not in seen_workdirs:
                    seen_workdirs.add(norm_wd)
                    closed_cnt += close_desktop_telegram_for_workdir(acc.work_dir)

    live_app = GLOBAL_APP_REF[0] if GLOBAL_APP_REF else None
    live_tabs = getattr(live_app.relay, "tabs", {}) if live_app is not None else {}
    cur_meta_all = load_accounts_meta()

    imported_pids: list[int] = []
    new_pids: list[int] = []
    acc_summaries: list[dict[str, Any]] = []

    # Reverse index `auth_key_fp -> existing_uid` so an already-migrated account (`synthetic -> real_uid`)
    # reuses its real UID and never creates duplicate sessions, while two distinct `auth_key`s NEVER collide on one UID!
    uid_by_auth_fp: dict[str, int] = {}
    for k_uid, m_entry in cur_meta_all.items():
        fp_prev = str((m_entry or {}).get("auth_key_fp") or "").strip()
        if fp_prev and session_path_for_pid(int(k_uid)).is_file():
            uid_by_auth_fp[fp_prev] = int(k_uid)

    for acc in accounts:
        auth_fp = hashlib.sha256(acc.auth_key).hexdigest()[:20]
        if auth_fp in uid_by_auth_fp:
            uid = uid_by_auth_fp[auth_fp]
        else:
            cand_uid = int(acc.user_id)
            existing_m = cur_meta_all.get(cand_uid)
            existing_sf = session_path_for_pid(cand_uid)
            if existing_sf.is_file() and existing_m:
                prev_fp = str(existing_m.get("auth_key_fp") or "").strip()
                prev_td = os.path.normcase(str(existing_m.get("tdata_dir") or "").strip())
                curr_td = os.path.normcase(str(acc.tdata_dir or "").strip())
                if (prev_fp and prev_fp != auth_fp) or (not prev_fp and prev_td and curr_td and prev_td != curr_td):
                    # Different account shares a template/placeholder user_id — isolate via synthetic UID until get_me()!
                    cand_uid = synthetic_uid_for_auth_key(acc.auth_key)
            uid = cand_uid
            uid_by_auth_fp[auth_fp] = uid

        sess_file = session_path_for_pid(uid)
        existed_before = sess_file.is_file()
        old_meta = cur_meta_all.get(uid) or {}
        is_live_now = uid in live_tabs and getattr(live_tabs[uid], "alive", False)

        prev_fp_for_uid = str(old_meta.get("auth_key_fp") or "").strip()
        should_write_session = (
            force_session_overwrite
            or not existed_before
            or (not is_live_now and prev_fp_for_uid and prev_fp_for_uid != auth_fp)
            or (not is_live_now and int(old_meta.get("api_id") or 0) != TDESKTOP_API_ID)
        )
        if should_write_session:
            write_telethon_session_from_tdata(acc, sess_file)
        if not existed_before:
            new_pids.append(uid)

        # Preserve any user-customized alias/folder/proxy; clear generic `Telegram (#1)` auto-aliases
        cur_alias = vault.get_profile_alias(uid)
        if is_bogus_auto_telegram_alias(cur_alias):
            vault.set_profile_alias(uid, None)
            cur_alias = None
        eff_alias = cur_alias or (
            (default_alias if len(accounts) == 1 else f"{default_alias} (#{acc.index + 1})")
            if default_alias
            else acc.suggested_alias
        )
        if eff_alias and not cur_alias and not is_bogus_auto_telegram_alias(eff_alias):
            vault.set_profile_alias(uid, eff_alias)

        cur_folder = vault.get_profile_folder(uid)
        eff_folder = cur_folder or default_folder or acc.suggested_folder or str(old_meta.get("folder") or "")
        if eff_folder and not cur_folder:
            vault.set_profile_folder(uid, eff_folder)

        cur_proxy = vault.get_profile_proxy(uid)
        eff_proxy = cur_proxy or acc.proxy_url or default_proxy or str(old_meta.get("proxy") or "")
        if eff_proxy and not cur_proxy:
            vault.set_profile_proxy(uid, eff_proxy)

        if acc.exe_path and not vault.get_profile_exe_paths().get(uid):
            vault.set_profile_exe_path(uid, acc.exe_path)

        meta_patch = {
            "source": "tdata",
            "api_id": TDESKTOP_API_ID,
            "api_hash": TDESKTOP_API_HASH,
            "auth_key_fp": auth_fp,
            "tdata_dir": acc.tdata_dir,
            "work_dir": acc.work_dir,
            "exe_path": acc.exe_path or str(old_meta.get("exe_path") or ""),
            "folder": eff_folder,
            "proxy": eff_proxy,
            "main_dc_id": acc.main_dc_id,
        }
        save_account_meta(uid, **meta_patch)
        cur_meta_all[uid] = {**old_meta, **meta_patch}
        imported_pids.append(uid)
        acc_summaries.append({
            "pid": uid,
            "alias": eff_alias,
            "folder": eff_folder,
            "proxy": eff_proxy,
            "tdata_dir": acc.tdata_dir,
            "work_dir": acc.work_dir,
            "exe_path": acc.exe_path,
            "new": not existed_before,
        })

    # If a subset selection filter is active, ensure newly imported profiles are enabled automatically
    sel = vault.get_selected_profiles()
    if sel and imported_pids:
        sel.update(imported_pids)
        vault.set_selected_profiles(sel)

    return {
        "ok": True,
        "imported_pids": imported_pids,
        "new_pids": new_pids,
        "accounts": acc_summaries,
        "closed_processes": closed_cnt,
    }


def scan_and_import_tdata_sources(
    *,
    roots: list[str | Path] | None = None,
    include_running: bool = False,
    passcode: str = "",
    close_exe: bool | None = None,
    skip_workdirs: set[str] | None = None,
) -> dict[str, Any]:
    """Scan configured `tdata_roots` (and optionally open `Telegram.exe` processes) and auto-import all `tdata` accounts."""
    eff_roots = list(roots) if roots is not None else vault.get_tdata_roots()
    running = discover_running_desktop_telegrams() if include_running else []
    folders = discover_tdata_folders(eff_roots, running_instances=running)
    skip_norm = {os.path.normcase(os.path.abspath(w)) for w in (skip_workdirs or set()) if w}

    all_pids: list[int] = []
    new_pids: list[int] = []
    passcode_dirs: list[str] = []
    errors: list[str] = []
    closed_total = 0

    for item in folders:
        norm_wd = os.path.normcase(str(item.work_dir))
        if norm_wd in skip_norm:
            continue
        # Find matching root so group folder is inferred cleanly
        matched_root: Path | None = None
        for r in eff_roots:
            try:
                rp = Path(r).resolve()
                item.work_dir.relative_to(rp)
                matched_root = rp
                break
            except Exception:
                continue
        if matched_root is None:
            matched_root = item.work_dir.parent

        try:
            res = import_tdata_accounts_to_disk(
                item.tdata_dir,
                passcode=passcode,
                root_dir=matched_root,
                close_exe=close_exe,
            )
            for p in res["imported_pids"]:
                if p not in all_pids:
                    all_pids.append(p)
            for np in res["new_pids"]:
                if np not in new_pids:
                    new_pids.append(np)
            closed_total += int(res.get("closed_processes") or 0)
        except TDataPasscodeRequired:
            passcode_dirs.append(str(item.tdata_dir))
        except TDataError as exc:
            errors.append(f"{item.work_dir.name}: {exc}")
        except Exception as exc:
            logger.debug("scan_and_import_tdata_sources skip %s: %s", item.tdata_dir, exc)
            errors.append(f"{item.work_dir.name}: {exc}")

    return {
        "ok": True,
        "discovered": len(folders),
        "all_pids": all_pids,
        "new_pids": new_pids,
        "closed_processes": closed_total,
        "passcode_required": passcode_dirs,
        "errors": errors,
    }


class App:
    """Manages live Telethon MTProto sessions (`MaxTab` instances) for all linked Desktop Telegram accounts."""

    def __init__(
        self,
        http: aiohttp.ClientSession,
        dolphin: Dolphin,
        relay: Relay,
        mini: MiniApp | None = None,
        *,
        local_http: aiohttp.ClientSession | None = None,
    ) -> None:
        self.http = http
        self.local_http = local_http or http
        self.dolphin = dolphin
        self.relay = relay
        self.mini = mini
        if mini is not None:
            mini.controller = self
        self.archive_sync: ArchiveSync | None = None
        self.state: dict[int, str] = {}
        self.problems: dict[int, str] = {}
        self._start_failures: dict[int, int] = {}
        self._start_retry_at: dict[int, float] = {}
        self._last_selected_profiles = vault.get_selected_profiles()
        self._lead_counts_cache: Any = None
        self._lock = asyncio.Lock()
        self.bot_id: int | None = None
        self.bot_name: str = ""
        self.bot_username: str = ""
        self.webapp_port: int = 0
        self.webapp_url: str = ""
        self._stop_ev = asyncio.Event()
        self._manual_desktop_pids: dict[int, str] = {}
        self._manual_desktop_started_at: dict[int, float] = {}
        self._bg_tasks: list[asyncio.Task] = []

    # Compatibility no-ops used by shared MiniApp endpoints
    def _update_dolphin_tags_cache(self, profiles: Any = None) -> None:
        return None

    def _reconcile_live_proxies(self, profiles: Any = None) -> None:
        return None

    async def ingest_new_dolphin_profiles(self, profiles: Any = None, auto_start: bool = True) -> None:
        return None

    def _sync_profile_statuses(self) -> None:
        if self.mini is not None:
            self.mini.problems = dict(self.problems)
            self.mini._accounts_resp_cache.clear()
            self.mini.notify(0, 0)

    def _mark_proxy_recovered(self, pid: int) -> None:
        self.problems.pop(int(pid), None)
        self._sync_profile_statuses()

    def _emit_central_proxy_down(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def open_stealth_profile(self, pid: int, **kwargs: Any) -> dict[str, Any]:
        msg = await self.open_profile(pid)
        return {"ok": True, "message": msg}

    async def close_stealth_profile(self, pid: int, **kwargs: Any) -> dict[str, Any]:
        msg = await self.close_profile(pid)
        return {"ok": True, "message": msg}

    def _discover_available_pids(self) -> list[int]:
        sdir = sessions_dir()
        meta = load_accounts_meta()
        found: set[int] = set()
        for sf in sdir.glob("tg_*.session"):
            stem = sf.stem
            raw_id = stem[3:] if stem.startswith("tg_") else stem
            if raw_id.isdigit():
                found.add(int(raw_id))
        for k in meta.keys():
            if (sdir / f"tg_{k}.session").is_file():
                found.add(int(k))
        return sorted(found)

    async def attach_account(self, pid: int) -> str:
        """Connect a single authorized Telegram account `tg_<pid>.session` with its configured proxy & custom alias."""
        p_int = int(pid)
        if p_int in self._manual_desktop_pids:
            self.state[p_int] = "🪟 открыт в Telegram.exe"
            self._sync_profile_statuses()
            return f"🪟 Профиль {p_int} сейчас открыт в окне Telegram.exe"

        sess_path = session_path_for_pid(p_int)
        if not sess_path.is_file():
            self.state[p_int] = "нет файла сессии"
            self.problems[p_int] = "Сессия не найдена"
            self._sync_profile_statuses()
            return f"Профиль {p_int}: файл сессии не найден"

        existing = self.relay.tabs.get(p_int)
        if existing is not None:
            await existing.close()
            self.relay.tabs.pop(p_int, None)

        meta = load_accounts_meta().get(p_int) or {}
        if meta.get("source") == "tdata" and meta.get("work_dir") and vault.get_tdata_auto_close_exe():
            closed_n = await asyncio.to_thread(close_desktop_telegram_for_workdir, str(meta["work_dir"]))
            if closed_n:
                logger.info("[TG %s] Закрыто окно Telegram.exe (%s), чтобы сессия работала через TG-Desktop без конфликта", p_int, meta["work_dir"])

        alias = vault.get_profile_alias(p_int)
        folder = vault.get_profile_folder(p_int) or str(meta.get("folder") or "").strip() or None
        proxy_spec = vault.get_profile_proxy(p_int) or str(meta.get("proxy") or "").strip()
        default_name = alias or str(meta.get("native_name") or meta.get("name") or f"TG {p_int}")
        acc_api_id = meta.get("api_id")
        acc_api_hash = meta.get("api_hash")

        tab = MaxTab(
            pid=p_int,
            session_path=sess_path,
            proxy_spec=proxy_spec,
            default_name=default_name,
            folder=folder,
            api_id=acc_api_id,
            api_hash=acc_api_hash,
        )
        self.state[p_int] = "подключение…"
        try:
            await tab.start()
        except (NoMaxTab, MaxError, Exception) as exc:
            err_txt = str(exc)
            logger.warning("[TG %s] Не удалось подключить аккаунт (%s): %s", default_name, p_int, err_txt)
            self.state[p_int] = f"ошибка: {err_txt}"
            self.problems[p_int] = err_txt
            self.relay.names.setdefault(p_int, default_name)
            if folder:
                self.relay.folders[p_int] = folder
            self._sync_profile_statuses()
            with contextlib.suppress(Exception):
                await tab.close()
            return f"❌ {default_name}: {err_txt}"

        # If `p_int` was a synthetic placeholder UID or a template userId mismatching real `tab.me_id`, migrate to `tab.me_id`
        if tab.me_id and int(tab.me_id) > 0 and int(tab.me_id) != p_int and (
            is_synthetic_tdata_uid(p_int) or int(tab.me_id) not in self.relay.tabs
        ):
            real_uid = int(tab.me_id)
            logger.info("[TG] Разрешён реальный Telegram ID %s для сессии %s (%s)", real_uid, p_int, tab.native_name)
            with contextlib.suppress(Exception):
                await tab.close()
            real_sess = session_path_for_pid(real_uid)
            real_sess.parent.mkdir(parents=True, exist_ok=True)
            with contextlib.suppress(OSError):
                shutil.copy2(sess_path, real_sess)
            for ext in ("", "-journal", "-wal", "-shm"):
                with contextlib.suppress(OSError):
                    Path(str(sess_path) + ext).unlink(missing_ok=True)
            if alias and not vault.get_profile_alias(real_uid):
                vault.set_profile_alias(real_uid, alias)
            vault.set_profile_alias(p_int, None)
            if folder and not vault.get_profile_folder(real_uid):
                vault.set_profile_folder(real_uid, folder)
            vault.set_profile_folder(p_int, None)
            if proxy_spec and not vault.get_profile_proxy(real_uid):
                vault.set_profile_proxy(real_uid, proxy_spec)
            vault.set_profile_proxy(p_int, None)
            col_old = vault.get_profile_color(p_int)
            if col_old and not vault.get_profile_color(real_uid):
                vault.set_profile_color(real_uid, col_old)
            vault.set_profile_color(p_int, None)
            exe_old = vault.get_profile_exe_paths().get(p_int)
            if exe_old and not vault.get_profile_exe_paths().get(real_uid):
                vault.set_profile_exe_path(real_uid, exe_old)
            vault.set_profile_exe_path(p_int, None)
            from maxtg.dolphin import remove_account_meta
            save_account_meta(real_uid, **meta)
            remove_account_meta(p_int)
            sel_cur = vault.get_selected_profiles()
            if sel_cur and p_int in sel_cur:
                sel_cur.discard(p_int)
                sel_cur.add(real_uid)
                vault.set_selected_profiles(sel_cur)
            self.state.pop(p_int, None)
            self.problems.pop(p_int, None)
            return await self.attach_account(real_uid)

        # Persist fresh native Telegram info WITHOUT altering the user's real Telegram profile!
        save_account_meta(
            p_int,
            native_name=tab.native_name,
            username=tab.me_username,
            phone=tab.me_phone_cached,
            first_name=str(getattr(tab._me, "first_name", "") or ""),
            last_name=str(getattr(tab._me, "last_name", "") or ""),
        )

        eff_name = vault.get_profile_alias(p_int) or tab.name or tab.native_name or str(p_int)
        eff_folder = vault.get_profile_folder(p_int) or folder

        self.relay.tabs[p_int] = tab
        self.relay.names[p_int] = eff_name
        if eff_folder:
            self.relay.folders[p_int] = eff_folder
        else:
            self.relay.folders.pop(p_int, None)
        self.problems.pop(p_int, None)
        self.state[p_int] = "работает"

        if self.mini is not None and self.mini.archive is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self.mini.archive.account, p_int, eff_name, tab.me_id, eff_folder)

        # Wire live incoming message relay -> Telegram Bot (no-op in standalone bot-less mode)
        async def _on_msg(msg: dict, _pid: int = p_int, _tab: MaxTab = tab) -> None:
            try:
                await self.relay.on_max_message(_tab, _pid, msg)
            except Exception:
                logger.exception("[TG %s] Ошибка пересылки сообщения в бота", eff_name)

        tab.on_message(_on_msg)

        # Wire live frame events -> WebApp & ArchiveSync
        async def _on_frame(frame: dict, _pid: int = p_int, _tab: MaxTab = tab) -> None:
            op = int(frame.get("opcode") or 0)
            payload = frame.get("payload") if isinstance(frame.get("payload"), dict) else {}
            if self.mini is not None:
                with contextlib.suppress(Exception):
                    if hasattr(self.mini, "on_frame"):
                        res = self.mini.on_frame(_pid, _tab.me_id, frame)
                        if asyncio.iscoroutine(res):
                            await res
                    else:
                        self.mini.cache_incoming(_pid, _tab.me_id, op, payload)
                        cid = payload.get("chatId") or (payload.get("message") or {}).get("chatId") or 0
                        self.mini.notify(_pid, int(cid or 0))
                        self.mini.notify(_pid, 0)
            if self.archive_sync is not None and hasattr(self.archive_sync, "on_frame"):
                with contextlib.suppress(Exception):
                    res_a = self.archive_sync.on_frame(_pid, _tab, frame)
                    if asyncio.iscoroutine(res_a):
                        await res_a

        tab.on_frame(_on_frame)

        # Kick off initial background archive sync for this account
        if self.archive_sync is not None and hasattr(self.archive_sync, "sync_account"):
            asyncio.create_task(self._safe_initial_sync(p_int, tab), name=f"arch-sync-{p_int}")

        self._sync_profile_statuses()
        logger.info("[TG %s] Подключён (TG ник: %s, ID=%s, прокси=%s)", eff_name, tab.native_name, tab.me_id, "да" if proxy_spec else "нет")
        return f"✅ {eff_name} подключён"

    async def _safe_initial_sync(self, pid: int, tab: MaxTab) -> None:
        try:
            if self.archive_sync is not None and hasattr(self.archive_sync, "sync_account"):
                await self.archive_sync.sync_account(pid, tab)
        except Exception:
            logger.debug("[TG %s] Фоновая синхронизация архива завершилась с предупреждением", pid, exc_info=True)

    def _ensure_background_loops(self) -> None:
        self._bg_tasks = [t for t in self._bg_tasks if not t.done()]
        names = {t.get_name() for t in self._bg_tasks}
        if "tdata-watch" not in names:
            self._bg_tasks.append(asyncio.create_task(self._tdata_watch_loop(), name="tdata-watch"))
        if "desktop-handover" not in names:
            self._bg_tasks.append(asyncio.create_task(self._desktop_handover_loop(), name="desktop-handover"))

    async def _tdata_watch_loop(self) -> None:
        """Periodically scan configured `tdata_roots` and running portable `Telegram.exe` instances for new accounts."""
        while not self._stop_ev.is_set():
            try:
                await asyncio.wait_for(self._stop_ev.wait(), timeout=15.0)
                break
            except asyncio.TimeoutError:
                pass
            if not vault.get_tdata_auto_scan():
                continue
            has_roots = bool(vault.get_tdata_roots())
            inc_run = "pytest" not in sys.modules
            if not has_roots and not inc_run:
                continue
            try:
                res = await asyncio.to_thread(
                    scan_and_import_tdata_sources,
                    include_running=inc_run,
                    skip_workdirs=set(self._manual_desktop_pids.values()),
                )
                sel_watch = vault.get_selected_profiles()
                unattached = [
                    p for p in (res.get("all_pids") or [])
                    if p not in self.relay.tabs
                    and p not in self._manual_desktop_pids
                    and (not sel_watch or p in sel_watch)
                ]
                if res.get("new_pids") or unattached:
                    if res.get("new_pids"):
                        logger.info("[tdata] Авто-подхват новых ТГ: найдено %d новых аккаунтов (%s)", len(res["new_pids"]), res["new_pids"])
                    await self.refresh_profiles()
            except Exception:
                logger.debug("[tdata] Ошибка фонового авто-сканирования папок tdata", exc_info=True)

    async def _desktop_handover_loop(self) -> None:
        """Monitor profiles temporarily handed over to `Telegram.exe` and auto-resume them when the window closes."""
        while not self._stop_ev.is_set():
            try:
                await asyncio.wait_for(self._stop_ev.wait(), timeout=3.0)
                break
            except asyncio.TimeoutError:
                pass
            if not self._manual_desktop_pids:
                continue
            try:
                running = await asyncio.to_thread(discover_running_desktop_telegrams)
                running_dirs = {os.path.normcase(os.path.abspath(r.work_dir)) for r in running if r.work_dir}
                now_m = time.monotonic()
                to_resume: list[int] = []
                for pid, norm_wd in list(self._manual_desktop_pids.items()):
                    started = self._manual_desktop_started_at.get(pid, 0.0)
                    # Give Telegram.exe 5s to spawn before checking if it already exited
                    if (now_m - started) < 5.0:
                        continue
                    if norm_wd not in running_dirs:
                        to_resume.append(pid)
                for pid in to_resume:
                    self._manual_desktop_pids.pop(pid, None)
                    self._manual_desktop_started_at.pop(pid, None)
                    meta = load_accounts_meta().get(pid) or {}
                    tdata_dir = str(meta.get("tdata_dir") or "").strip()
                    if tdata_dir and Path(tdata_dir).is_dir():
                        with contextlib.suppress(Exception):
                            await asyncio.to_thread(
                                import_tdata_accounts_to_disk,
                                tdata_dir,
                                close_exe=False,
                                force_session_overwrite=True,
                            )
                    logger.info("[TG %s] Окно Telegram.exe закрыто — возвращаю профиль обратно в TG-Desktop", pid)
                    async with self._lock:
                        await self.attach_account(pid)
            except Exception:
                logger.debug("[handover] Ошибка мониторинга окон Telegram.exe", exc_info=True)

    async def sync_tdata(self, *, include_running: bool = True, extra_roots: list[str] | None = None) -> dict[str, Any]:
        clean_bogus_auto_aliases()
        roots = list(vault.get_tdata_roots())
        for er in (extra_roots or []):
            if er and er not in roots:
                roots.append(er)
        res = await asyncio.to_thread(
            scan_and_import_tdata_sources,
            roots=roots,
            include_running=include_running,
            skip_workdirs=set(self._manual_desktop_pids.values()),
        )
        await self.refresh_profiles()
        return res

    async def delete_profile(self, pid: int) -> dict[str, Any]:
        """Disconnect `pid` and remove its local `.session` + metadata (without touching native `tdata` or `archive.db`)."""
        from maxtg.dolphin import remove_account_meta

        p_int = int(pid)
        await self.close_profile(p_int, remove_from_selected=True)
        async with self._lock:
            self.relay.names.pop(p_int, None)
            self.relay.folders.pop(p_int, None)
            self.state.pop(p_int, None)
            self.problems.pop(p_int, None)
            self._manual_desktop_pids.pop(p_int, None)
            sp = session_path_for_pid(p_int)
            for ext in ("", "-journal", "-wal", "-shm"):
                with contextlib.suppress(OSError):
                    Path(str(sp) + ext).unlink(missing_ok=True)
            remove_account_meta(p_int)
            vault.set_profile_alias(p_int, None)
            self._sync_profile_statuses()
        return {"ok": True, "p": p_int}

    async def open_native_desktop_window(self, pid: int) -> dict[str, Any]:
        """Pause TG-Desktop's MTProto socket for `pid`, launch `Telegram.exe`, and auto-resume once closed."""
        p_int = int(pid)
        meta = load_accounts_meta().get(p_int) or {}
        exe_path = vault.get_profile_exe_paths().get(p_int) or str(meta.get("exe_path") or "").strip()
        work_dir = str(meta.get("work_dir") or "").strip()
        if not work_dir and exe_path:
            work_dir = str(Path(exe_path).parent)
        if not exe_path or not Path(exe_path).is_file():
            return {"ok": False, "error": "Для этого профиля не найден путь к Telegram.exe (укажите папку портативного ТГ)."}

        async with self._lock:
            tab = self.relay.tabs.pop(p_int, None)
            if tab is not None:
                await tab.close()
            norm_wd = os.path.normcase(os.path.abspath(work_dir))
            self._manual_desktop_pids[p_int] = norm_wd
            self._manual_desktop_started_at[p_int] = time.monotonic()
            self.state[p_int] = "🪟 открыт в Telegram.exe"
            self.problems.pop(p_int, None)
            self._sync_profile_statuses()

        self._ensure_background_loops()
        os_pid = await asyncio.to_thread(launch_desktop_telegram, exe_path, work_dir)
        nm = vault.get_profile_alias(p_int) or self.relay.names.get(p_int) or str(p_int)
        logger.info("[TG %s] Передан в нативное окно Telegram.exe (PID=%s, %s)", nm, os_pid, work_dir)
        return {"ok": True, "os_pid": os_pid, "message": f"🪟 Открыт Telegram.exe для «{nm}» (профиль вернётся в прогу автоматически после закрытия окна)"}

    async def launch_all(self) -> None:
        clean_bogus_auto_aliases()
        inc_run = "pytest" not in sys.modules
        if vault.get_tdata_auto_scan() and (vault.get_tdata_roots() or inc_run):
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    scan_and_import_tdata_sources,
                    include_running=inc_run,
                    skip_workdirs=set(self._manual_desktop_pids.values()),
                )
        async with self._lock:
            all_pids = self._discover_available_pids()
            selected = vault.get_selected_profiles()
            target_pids = [p for p in all_pids if not selected or p in selected]
            for pid in target_pids:
                await self.attach_account(pid)
            if self.mini is not None:
                self.mini.booting = False
                self._sync_profile_statuses()
        self._ensure_background_loops()

    async def open_profile(self, pid: int) -> str:
        p_int = int(pid)
        selected = vault.get_selected_profiles()
        if selected and p_int not in selected:
            selected.add(p_int)
            vault.set_selected_profiles(selected)
        async with self._lock:
            return await self.attach_account(p_int)

    async def close_profile(self, pid: int, *, remove_from_selected: bool = False) -> str:
        p_int = int(pid)
        if remove_from_selected:
            selected = vault.get_selected_profiles()
            if selected:
                selected.discard(p_int)
                vault.set_selected_profiles(selected)
            else:
                remaining = set(self._discover_available_pids()) - {p_int}
                if remaining:
                    vault.set_selected_profiles(remaining)
        async with self._lock:
            tab = self.relay.tabs.pop(p_int, None)
            nm = self.relay.names.get(p_int, str(p_int))
            if tab is not None:
                await tab.close()
            self.state[p_int] = "отключён"
            self.problems.pop(p_int, None)
            self._sync_profile_statuses()
            return f"⏹ Профиль «{nm}» отключён"

    async def refresh_profiles(self) -> dict[str, Any]:
        async with self._lock:
            all_pids = self._discover_available_pids()
            selected = vault.get_selected_profiles()
            target = {p for p in all_pids if not selected or p in selected}
            current = set(self.relay.tabs.keys())
            added: list[int] = []
            removed: list[int] = []
            updated: list[int] = []

            for p in sorted(current - target):
                tab = self.relay.tabs.pop(p, None)
                if tab is not None:
                    await tab.close()
                self.state[p] = "отключён"
                removed.append(p)

            for p in sorted(target):
                if p in self._manual_desktop_pids:
                    continue
                tab = self.relay.tabs.get(p)
                m_p = load_accounts_meta().get(p) or {}
                want_proxy = vault.get_profile_proxy(p) or str(m_p.get("proxy") or "").strip()
                cur_proxy = getattr(tab, "proxy_spec", "") if tab is not None else ""
                if tab is None or not tab.alive or want_proxy != cur_proxy:
                    await self.attach_account(p)
                    if p not in current:
                        added.append(p)
                    else:
                        updated.append(p)
                else:
                    # Refresh alias/folder in memory without reconnecting MTProto
                    eff_alias = vault.get_profile_alias(p)
                    eff_name = eff_alias or tab.name or tab.native_name or str(p)
                    eff_folder = vault.get_profile_folder(p) or None
                    if self.relay.names.get(p) != eff_name or self.relay.folders.get(p) != eff_folder:
                        self.relay.names[p] = eff_name
                        if eff_folder:
                            self.relay.folders[p] = eff_folder
                        else:
                            self.relay.folders.pop(p, None)
                        updated.append(p)

            self._sync_profile_statuses()
            return {"ok": True, "added": added, "removed": removed, "updated": updated}

    def profile_statuses_snapshot(self, *, fast: bool = False) -> list[dict[str, Any]]:
        meta = load_accounts_meta()
        all_pids = set(self._discover_available_pids()) | set(self.relay.names.keys())
        colors = vault.get_profile_colors()
        aliases = vault.get_profile_aliases()
        folders = vault.get_profile_folders()
        proxies = vault.get_profile_proxies()
        out: list[dict[str, Any]] = []
        for pid in sorted(all_pids):
            tab = self.relay.tabs.get(pid)
            m = meta.get(pid) or {}
            native = (getattr(tab, "native_name", "") if tab is not None else "") or str(m.get("native_name") or "")
            alias = aliases.get(pid) or ""
            name = alias or self.relay.names.get(pid) or native or f"TG {pid}"
            folder = folders.get(pid) or self.relay.folders.get(pid) or str(m.get("folder") or "")
            alive = bool(tab is not None and tab.alive and pid not in self.problems)
            out.append({
                "p": pid,
                "id": pid,
                "name": name,
                "alias": alias,
                "native_name": native,
                "username": (getattr(tab, "me_username", "") if tab is not None else "") or str(m.get("username") or ""),
                "phone": (getattr(tab, "me_phone_cached", "") if tab is not None else "") or str(m.get("phone") or ""),
                "folder": folder,
                "color": colors.get(pid) or "",
                "proxy": proxies.get(pid) or str(m.get("proxy") or ""),
                "source": str(m.get("source") or "session"),
                "work_dir": str(m.get("work_dir") or ""),
                "tdata_dir": str(m.get("tdata_dir") or ""),
                "exe_path": vault.get_profile_exe_paths().get(pid) or str(m.get("exe_path") or ""),
                "manual_desktop": pid in self._manual_desktop_pids,
                "alive": alive,
                "state": self.state.get(pid) or ("работает" if alive else "отключён"),
                "problem": self.problems.get(pid) or "",
            })
        return out

    async def shutdown(self) -> None:
        self._stop_ev.set()
        for t in list(self._bg_tasks):
            if not t.done():
                t.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await t
        self._bg_tasks.clear()
        for pid, tab in list(self.relay.tabs.items()):
            with contextlib.suppress(Exception):
                await tab.close()
        self.relay.tabs.clear()


async def _publish_app(
    http: aiohttp.ClientSession,
    bot: Bot,
    relay: Relay,
    url: str,
    *,
    tunnel: Tunnel | None = None,
) -> None:
    from maxtg.version import VERSION

    relay.app_url = url
    mini_ref = getattr(relay, "mini", None)
    ctrl_ref = getattr(mini_ref, "controller", None) if mini_ref else None
    if ctrl_ref is not None:
        ctrl_ref.webapp_url = url

    menu_url = url + ("&" if "?" in url else "?") + "v=" + VERSION
    with contextlib.suppress(Exception):
        await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(text="TG-Desktop", web_app=WebAppInfo(url=menu_url)))
    targets = relay.recipients() if hasattr(relay, "recipients") else ([relay.owner_id] if getattr(relay, "owner_id", None) else [])
    for uid in targets:
        with contextlib.suppress(Exception):
            await bot.set_chat_menu_button(
                chat_id=uid,
                menu_button=MenuButtonWebApp(text="TG-Desktop", web_app=WebAppInfo(url=menu_url)),
            )
    with contextlib.suppress(Exception):
        await bot.set_my_commands([
            BotCommand(command="app", description="📱 Открыть WebApp TG-Desktop"),
            BotCommand(command="start", description="🏠 Главное меню"),
            BotCommand(command="web", description="🌐 Личная ссылка для браузера"),
            BotCommand(command="status", description="🩺 Статус подключённых ТГ-профилей"),
            BotCommand(command="employees", description="👥 Доступы сотрудников по профилям"),
            BotCommand(command="apikey", description="🔑 API-ключ для ИИ-ботов (Qwen/Ollama)"),
            BotCommand(command="password", description="🔑 Пароль WebApp (админ)"),
            BotCommand(command="backup", description="💾 Выгрузить бэкап базы"),
            BotCommand(command="update", description="🔄 Проверить и установить обновление"),
            BotCommand(command="logs", description="📄 Выгрузить логи"),
            BotCommand(command="help", description="ℹ️ Справка"),
        ])

    pending_uids: set[int] = set()
    if tunnel is not None and getattr(tunnel, "pending_notify_uids", None):
        pending_uids = set(tunnel.pending_notify_uids)
        tunnel.pending_notify_uids.clear()

    kind = _web_notify_kind(_web_notify_state(), url, VERSION)
    notify_uids: list[int] = list(targets) if kind else list(pending_uids)
    if kind:
        for pu in pending_uids:
            if pu not in notify_uids:
                notify_uids.append(pu)

    if notify_uids:
        if kind == "url":
            head = "🔄 <b>Адрес веб-версии TG-Desktop изменился</b>\n\nВаша новая ссылка (действует 30 дней):"
        elif kind == "ver":
            head = f"✅ <b>TG-Desktop обновлён до v{VERSION}</b>\n\nАктуальная ссылка для входа:"
        else:
            head = "🌐 <b>TG-Desktop запущен</b>\n\nВаша личная ссылка для входа (действует 30 дней):"
        for uid in notify_uids:
            with contextlib.suppress(Exception):
                sep = "&" if "?" in url else "?"
                link = f"{url}{sep}v={VERSION}&wt={make_web_token(uid)}"
                kb = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="📱 Открыть Mini App", web_app=WebAppInfo(url=link))],
                    [InlineKeyboardButton(text="🌐 Открыть в браузере", url=link)],
                ])
                await bot.send_message(
                    uid,
                    f"{head}\n\n<code>{html.escape(link)}</code>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=kb,
                    disable_web_page_preview=True,
                )
        if kind:
            _save_web_notify(url, VERSION)


BROWSER_BTN = "🌐 Браузерная версия"
STATUS_BTN = "🩺 Профили ТГ"
UPDATE_BTN = "🔄 Обновить"
LOG_BTN = "📄 Логи"


def home_kb(is_admin: bool = True) -> ReplyKeyboardMarkup:
    rows = [[KeyboardButton(text=BROWSER_BTN), KeyboardButton(text=STATUS_BTN)]]
    if is_admin:
        rows.append([KeyboardButton(text=UPDATE_BTN), KeyboardButton(text=LOG_BTN)])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True, is_persistent=True)


def build_router(app_ref: list[App], relay: Relay, tunnel: Tunnel) -> Router:
    from maxtg.version import BUILD_REV, VERSION

    router = Router()

    def is_known(m: TgMessage) -> bool:
        return bool(m.from_user and vault.is_known(m.from_user.id))

    def is_admin(m: TgMessage) -> bool:
        return bool(m.from_user and vault.is_admin(m.from_user.id))

    async def _alert_admins_access_request(bot: Bot, user: Any) -> None:
        uname = f" (@{user.username})" if getattr(user, "username", None) else ""
        full = html.escape(" ".join(x for x in (getattr(user, "first_name", ""), getattr(user, "last_name", "")) if x) or str(user.id))
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [
                InlineKeyboardButton(text="✅ Выдать доступ (все профили)", callback_data=f"emp_allow_all:{user.id}"),
                InlineKeyboardButton(text="❌ Отклонить", callback_data=f"emp_deny:{user.id}"),
            ]
        ])
        for adm_id in vault.admin_ids():
            with contextlib.suppress(Exception):
                await bot.send_message(
                    adm_id,
                    f"🔔 <b>Запрос доступа в TG-Desktop</b>\n"
                    f"Пользователь: <b>{full}</b>{html.escape(uname)}\n"
                    f"ID: <code>{user.id}</code>\n\n"
                    f"Для выдачи отдельных профилей используйте <code>/employees</code>.",
                    parse_mode=ParseMode.HTML,
                    reply_markup=kb,
                )

    async def _send_web_link(m: TgMessage) -> None:
        if not m.from_user:
            return
        uid = m.from_user.id
        url = getattr(relay, "app_url", None) or getattr(tunnel, "url", None)
        if not url:
            if hasattr(tunnel, "pending_notify_uids"):
                tunnel.pending_notify_uids.add(uid)
            await m.answer("⏳ Cloudflare-туннель ещё запускается — пришлю ссылку автоматически через несколько секунд.")
            return
        sep = "&" if "?" in url else "?"
        link = f"{url}{sep}v={VERSION}&wt={make_web_token(uid)}"
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📱 Открыть в Telegram (Mini App)", web_app=WebAppInfo(url=link))],
            [InlineKeyboardButton(text="🌐 Открыть в браузере", url=link)],
        ])
        await m.answer(
            f"🌐 <b>Ваша личная ссылка TG-Desktop</b> (действует 30 дней):\n\n<code>{html.escape(link)}</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
            disable_web_page_preview=True,
        )

    @router.message(Command("start"))
    async def cmd_start(m: TgMessage) -> None:
        if not m.from_user:
            return
        if not vault.is_known(m.from_user.id):
            await _alert_admins_access_request(m.bot, m.from_user)
            await m.answer(
                f"👋 Запрос доступа отправлен администратору.\nВаш Telegram ID: <code>{m.from_user.id}</code>",
                parse_mode=ParseMode.HTML,
            )
            return
        ver_s = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        adm = vault.is_admin(m.from_user.id)
        cnt = len(relay.tabs)
        await m.answer(
            f"🚀 <b>TG-Desktop v{ver_s}</b>\n"
            f"Подключено аккаунтов Telegram: <b>{cnt}</b>\n\n"
            f"• /web — личная ссылка на WebApp и браузер\n"
            f"• /status — список подключённых ТГ-профилей\n"
            + (
                "• /employees — доступы сотрудников по профилям\n"
                "• /apikey — API-ключ для ИИ-бота\n"
                "• /password — пароль входа в WebApp\n"
                "• /backup — скачать полный бэкап\n"
                "• /update — проверить обновление"
                if adm else ""
            ),
            parse_mode=ParseMode.HTML,
            reply_markup=home_kb(adm),
        )
        await _send_web_link(m)

    @router.message(Command("help"), is_known)
    async def cmd_help(m: TgMessage) -> None:
        await cmd_start(m)

    @router.message(Command("app", "web"), is_known)
    @router.message(F.text == BROWSER_BTN, is_known)
    async def cmd_web(m: TgMessage) -> None:
        await _send_web_link(m)

    @router.message(Command("status"), is_known)
    @router.message(F.text == STATUS_BTN, is_known)
    async def cmd_status(m: TgMessage) -> None:
        app = app_ref[0] if app_ref else None
        allowed = vault.user_accounts(m.from_user.id) if m.from_user else set()
        snaps = app.profile_statuses_snapshot() if app else []
        if allowed is not None:
            snaps = [s for s in snaps if s["p"] in allowed]
        running_win = await asyncio.to_thread(discover_running_desktop_telegrams)
        lines = [f"🩺 <b>Профили TG-Desktop</b> (активных: <b>{sum(1 for s in snaps if s['alive'])}/{len(snaps)}</b>)"]
        if vault.is_admin(m.from_user.id if m.from_user else 0):
            lines.append(f"🪟 Открыто окон <code>Telegram.exe</code> на рабочем столе: <b>{len(running_win)}</b>")
        lines.append("")
        if not snaps:
            lines.append("Нет подключённых аккаунтов. Добавьте их в окне TG-Desktop на рабочем столе.")
        for s in snaps:
            dot = "🟢" if s["alive"] else "🔴"
            native_note = f" <i>[{html.escape(s['native_name'])}]</i>" if s["native_name"] and s["native_name"] != s["name"] else ""
            fld_note = f" · 📁 {html.escape(s['folder'])}" if s["folder"] else ""
            px_note = " · 🌐 прокси" if s["proxy"] else ""
            col_note = f" · 🎨 {s['color']}" if s["color"] else ""
            st_note = f" — {html.escape(s['problem'])}" if s["problem"] else ""
            lines.append(f"{dot} <b>{html.escape(s['name'])}</b>{native_note}{fld_note}{px_note}{col_note}{st_note}")
        await m.answer("\n".join(lines), parse_mode=ParseMode.HTML)

    @router.message(Command("apikey"), is_admin)
    async def cmd_apikey(m: TgMessage) -> None:
        key = vault.get_or_create_api_key()
        url = getattr(relay, "app_url", None) or getattr(tunnel, "url", None) or f"http://127.0.0.1:{preferred_port()}"
        await m.answer(
            f"🔑 <b>HTTP API для внешних ботов (Qwen / Ollama)</b>\n\n"
            f"Базовый URL:\n<code>{html.escape(url)}</code>\n\n"
            f"Заголовок <code>X-API-Key</code>:\n<code>{html.escape(key)}</code>",
            parse_mode=ParseMode.HTML,
        )

    @router.message(Command("password"), is_admin)
    async def cmd_password(m: TgMessage) -> None:
        parts = (m.text or "").split(maxsplit=1)
        if len(parts) > 1:
            new_pwd = parts[1].strip()
            if new_pwd.lower() in ("reset", "new", "сброс"):
                pwd = vault.regenerate_webapp_password()
            else:
                vault.put(vault.WEBAPP_PASSWORD, new_pwd)
                vault.set_web_password(new_pwd)
                pwd = new_pwd
            if relay.mini is not None:
                relay.mini._authed_ips.clear()
            await m.answer(f"✅ Новый пароль WebApp установлен:\n<code>{html.escape(pwd)}</code>", parse_mode=ParseMode.HTML)
            return
        pwd = vault.get_or_create_webapp_password()
        await m.answer(
            f"🔑 Текущий пароль WebApp:\n<code>{html.escape(pwd)}</code>\n\n"
            f"Чтобы сменить: <code>/password НОВЫЙ_ПАРОЛЬ</code> или <code>/password reset</code>",
            parse_mode=ParseMode.HTML,
        )

    @router.message(Command("employees"), is_admin)
    async def cmd_employees(m: TgMessage) -> None:
        parts = (m.text or "").split()
        # /employees add <tg_uid> [all | pid1,pid2 | folder:Имя]
        if len(parts) >= 3 and parts[1].lower() in ("add", "set", "+"):
            if not parts[2].isdigit():
                await m.answer("Укажите числовой Telegram ID сотрудника: <code>/employees add 123456789 all</code>", parse_mode=ParseMode.HTML)
                return
            emp_uid = int(parts[2])
            scope_arg = " ".join(parts[3:]).strip() if len(parts) > 3 else "all"
            if scope_arg.lower() in ("all", "*"):
                all_p = set((app_ref[0]._discover_available_pids() if app_ref else []) or relay.names.keys())
                vault.set_user_accounts(emp_uid, all_p)
                await m.answer(f"✅ Сотруднику <code>{emp_uid}</code> открыт доступ ко всем текущим профилям ({len(all_p)} шт.).", parse_mode=ParseMode.HTML)
            elif scope_arg.lower().startswith("folder:"):
                fname = scope_arg[7:].strip().lower()
                matched = {p for p, f in relay.folders.items() if (f or "").strip().lower() == fname}
                vault.set_user_accounts(emp_uid, matched)
                await m.answer(f"✅ Сотруднику <code>{emp_uid}</code> назначены профили папки ({len(matched)} шт.).", parse_mode=ParseMode.HTML)
            else:
                pids = {int(x.strip()) for x in re.split(r"[,;\s]+", scope_arg) if x.strip().isdigit()}
                vault.set_user_accounts(emp_uid, pids)
                await m.answer(f"✅ Сотруднику <code>{emp_uid}</code> назначено профилей: <b>{len(pids)}</b>.", parse_mode=ParseMode.HTML)
            return
        if len(parts) >= 3 and parts[1].lower() in ("del", "remove", "rm", "-"):
            if parts[2].isdigit():
                vault.remove_user(int(parts[2]))
                await m.answer(f"🗑 Доступ сотрудника <code>{parts[2]}</code> удалён.", parse_mode=ParseMode.HTML)
                return

        users = vault.get_users()
        lines = ["👥 <b>Сотрудники и доступы</b>\n"]
        if not users:
            lines.append("Список сотрудников пуст.")
        for uid, udata in sorted(users.items()):
            pids = (udata.get("accounts") or []) if isinstance(udata, dict) else list(udata or [])
            names = [relay.names.get(int(p), str(p)) for p in sorted(int(x) for x in pids if str(x).lstrip("-").isdigit())]
            lines.append(f"• <code>{uid}</code> — профилей: <b>{len(names) or 'все'}</b> ({html.escape(', '.join(names[:6]))}{'…' if len(names) > 6 else ''})")
        lines.append(
            "\n<b>Команды управления:</b>\n"
            "• <code>/employees add ID all</code> — дать все профили\n"
            "• <code>/employees add ID folder:ИмяПапки</code> — дать папку\n"
            "• <code>/employees add ID pid1,pid2</code> — дать выбранные ID профилей\n"
            "• <code>/employees del ID</code> — забрать доступ"
        )
        await m.answer("\n".join(lines), parse_mode=ParseMode.HTML)

    @router.callback_query(F.data.startswith("emp_allow_all:"))
    async def cb_emp_allow_all(cb: CallbackQuery) -> None:
        if not cb.from_user or not vault.is_admin(cb.from_user.id):
            await cb.answer("Только для администратора", show_alert=True)
            return
        emp_uid = int((cb.data or "").split(":", 1)[1])
        all_p = set((app_ref[0]._discover_available_pids() if app_ref else []) or relay.names.keys())
        vault.set_user_accounts(emp_uid, all_p)
        await cb.answer("Доступ выдан!")
        if cb.message:
            await cb.message.edit_text(f"✅ Доступ выдан сотруднику <code>{emp_uid}</code> ({len(all_p)} профилей).", parse_mode=ParseMode.HTML)
        url = getattr(relay, "app_url", None) or getattr(tunnel, "url", None)
        if url:
            sep = "&" if "?" in url else "?"
            link = f"{url}{sep}v={VERSION}&wt={make_web_token(emp_uid)}"
            with contextlib.suppress(Exception):
                await cb.bot.send_message(
                    emp_uid,
                    f"✅ <b>Вам открыт доступ в TG-Desktop!</b>\n\nВаша личная ссылка:\n<code>{html.escape(link)}</code>",
                    parse_mode=ParseMode.HTML,
                )

    @router.callback_query(F.data.startswith("emp_deny:"))
    async def cb_emp_deny(cb: CallbackQuery) -> None:
        if not cb.from_user or not vault.is_admin(cb.from_user.id):
            await cb.answer("Только для администратора", show_alert=True)
            return
        emp_uid = int((cb.data or "").split(":", 1)[1])
        vault.remove_user(emp_uid)
        await cb.answer("Отклонено")
        if cb.message:
            await cb.message.edit_text(f"❌ Запрос от <code>{emp_uid}</code> отклонён.", parse_mode=ParseMode.HTML)

    @router.message(Command("backup"), is_admin)
    async def cmd_backup(m: TgMessage) -> None:
        wait_m = await m.answer("⏳ Собираю полный бэкап базы TG-Desktop…")
        try:
            data, meta = await asyncio.to_thread(_backup_full_bytes, relay)
            ts = datetime.datetime.now().strftime("%Y%m%d_%H%M")
            doc = BufferedInputFile(data, filename=f"tg_desktop_backup_{ts}.zip")
            await m.answer_document(
                doc,
                caption=(
                    f"💾 <b>Бэкап TG-Desktop</b>\n"
                    f"Сообщений: <b>{meta.get('messages_count', 0)}</b> · "
                    f"Чатов: <b>{meta.get('chats_count', 0)}</b> · "
                    f"Контактов: <b>{meta.get('contacts_count', 0)}</b>"
                ),
                parse_mode=ParseMode.HTML,
            )
        finally:
            with contextlib.suppress(Exception):
                await wait_m.delete()

    @router.message(Command("logs"), is_admin)
    @router.message(F.text == LOG_BTN, is_admin)
    async def cmd_logs(m: TgMessage) -> None:
        log_file = LOG_DIR / "tg_desktop.log"
        if not log_file.is_file():
            await m.answer("Лог-файл пока пуст.")
            return
        raw = await asyncio.to_thread(log_file.read_bytes)
        tail = raw[-1_500_000:] if len(raw) > 1_500_000 else raw
        await m.answer_document(BufferedInputFile(tail, filename="tg_desktop.log"), caption="📄 Последние логи TG-Desktop")

    @router.message(Command("update"), is_admin)
    @router.message(F.text == UPDATE_BTN, is_admin)
    async def cmd_update(m: TgMessage) -> None:
        cur_ver = f"{VERSION}-{BUILD_REV}" if BUILD_REV else VERSION
        if not updater.repo():
            await m.answer(
                f"ℹ️ Текущая версия: <b>v{cur_ver}</b>\n"
                f"Репозиторий автообновлений пока не указан (можно задать в окне программы на ПК).",
                parse_mode=ParseMode.HTML,
            )
            return
        rel = await updater.latest_release(force=True)
        if not rel or not rel.get("version"):
            await m.answer(f"ℹ️ Текущая версия: <b>v{cur_ver}</b>. Релизы в <code>{html.escape(updater.repo())}</code> не найдены.", parse_mode=ParseMode.HTML)
            return
        if not updater.is_newer(rel["version"]):
            await m.answer(f"✅ У вас установлена последняя версия <b>v{cur_ver}</b>.", parse_mode=ParseMode.HTML)
            return
        if not updater.is_frozen():
            await m.answer(
                f"🆕 Доступна версия <b>v{html.escape(rel['version'])}</b> (сейчас запущена из исходников Python v{cur_ver}).",
                parse_mode=ParseMode.HTML,
            )
            return
        st_msg = await m.answer(f"⬇️ Скачиваю обновление <b>v{html.escape(rel['version'])}</b>…", parse_mode=ParseMode.HTML)

        async def _on_status(txt: str) -> None:
            with contextlib.suppress(Exception):
                await st_msg.edit_text(txt)

        updater.clear_recently_tried()
        await updater.download_and_apply(rel, _relaunch_args(), on_status=_on_status)

    @router.message(is_known)
    async def on_any_known_message(m: TgMessage) -> None:
        await relay.on_user_message(m)

    @router.message()
    async def on_unknown_message(m: TgMessage) -> None:
        if not m.from_user:
            return
        await _alert_admins_access_request(m.bot, m.from_user)
        await m.answer(
            f"Доступ пока не выдан. Администратор уведомлён.\nВаш Telegram ID: <code>{m.from_user.id}</code>",
            parse_mode=ParseMode.HTML,
        )

    return router


async def _publish_standalone_url(relay: Relay, url: str) -> None:
    """Publish Cloudflare Tunnel URL when running without a Telegram Bot (pure standalone WebApp mode)."""
    from maxtg.version import VERSION

    relay.app_url = url
    mini_ref = getattr(relay, "mini", None)
    ctrl_ref = getattr(mini_ref, "controller", None) if mini_ref else None
    if ctrl_ref is not None:
        ctrl_ref.webapp_url = url
    _save_web_notify(url, VERSION)
    owner_uid = vault.effective_owner_id()
    sep = "&" if "?" in url else "?"
    link = f"{url}{sep}v={VERSION}&wt={make_web_token(owner_uid)}"
    logger.info("🌐 WebApp TG-Desktop доступен по ссылке (без ТГ-бота): %s", link)


async def run(*, stop_event: asyncio.Event | None = None) -> int:
    setup_logging()
    vault.get_or_create_webapp_password()
    owner_id = vault.effective_owner_id()
    vault.ensure_admin(owner_id, "Администратор")
    bot_token = (vault.get(vault.TG_BOT_TOKEN) or "").strip()
    include_groups = vault.get(vault.INCLUDE_GROUPS) != "0"

    async with net.session() as http, net.local_session() as local_http:
        dolphin = Dolphin("", http, local_session=local_http)
        bot: Bot | None = (
            Bot(bot_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
            if bot_token
            else None
        )
        big = await _start_big_files(owner_id, bot_token_override=bot_token) if bot is not None else None
        relay = Relay(bot, owner_id, include_groups, big)
        mini = MiniApp(relay, bot_token, owner_id)
        relay.mini = mini
        archive = Archive()
        archive_sync = ArchiveSync(archive, relay)
        mini.archive = archive
        mini.booting = True
        relay.archive = archive

        runner = await serve(mini, preferred_port())
        port = runner.addresses[0][1]
        tunnel_holder: list[Tunnel] = []

        def _on_tunnel_url(url: str) -> Any:
            if bot is not None:
                return _publish_app(http, bot, relay, url, tunnel=tunnel_holder[0] if tunnel_holder else None)
            return _publish_standalone_url(relay, url)

        tunnel = Tunnel(
            port,
            _on_tunnel_url,
            http,
            local_http=local_http,
        )
        tunnel_holder.append(tunnel)
        tunnel_task = asyncio.create_task(tunnel.run(), name="tunnel")

        app_ref: list[App] = []
        dp: Dispatcher | None = None
        if bot is not None:
            dp = Dispatcher()
            dp.include_router(build_router(app_ref, relay, tunnel))
        polling: asyncio.Task | None = None
        app: App | None = None
        try:
            bot_uname = "без-ТГ-бота (WebApp)"
            bot_first = "TG-Desktop"
            bot_uid: int | None = None
            if bot is not None:
                try:
                    me = await bot.get_me()
                    bot_uid = getattr(me, "id", None)
                    bot_first = me.first_name or me.username or "TG-Desktop"
                    bot_uname = f"@{me.username}" if getattr(me, "username", None) else bot_first
                except Exception as exc:
                    logger.warning("Не удалось подключиться к ТГ-боту (%s) — продолжаю работу автономно через WebApp без бота!", exc)
                    with contextlib.suppress(Exception):
                        await bot.session.close()
                    bot = None
                    relay.bot = None
                    dp = None

            mini.bot_name = bot_first
            app = App(http, dolphin, relay, mini, local_http=local_http)
            app.bot_id = bot_uid
            relay.bot_id = bot_uid
            app.bot_name = bot_first
            app.bot_username = bot_uname.lstrip("@")
            app.webapp_port = port
            app.archive_sync = archive_sync
            app_ref.append(app)
            GLOBAL_APP_REF.clear()
            GLOBAL_APP_REF.append(app)

            if bot is not None and dp is not None:
                polling = asyncio.create_task(
                    dp.start_polling(bot, handle_signals=False, allowed_updates=["message", "callback_query"]),
                    name="tg-polling",
                )
            await app.launch_all()
            logger.info(
                "TG-Desktop сервер запущен: порт=%s, аккаунтов=%d, режим=%s",
                port,
                len(relay.tabs),
                bot_uname,
            )

            eff_stop = stop_event if stop_event is not None else asyncio.Event()
            if polling is not None:
                done_waiters = [asyncio.create_task(eff_stop.wait()), polling]
                await asyncio.wait(done_waiters, return_when=asyncio.FIRST_COMPLETED)
            else:
                await eff_stop.wait()
            return 0
        finally:
            GLOBAL_APP_REF.clear()
            if polling is not None and not polling.done():
                polling.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await polling
            tunnel_task.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await tunnel_task
            if app is not None:
                await app.shutdown()
            if big is not None:
                with contextlib.suppress(Exception):
                    await big.close()
            with contextlib.suppress(Exception):
                await runner.cleanup()
            with contextlib.suppress(Exception):
                archive.close()
            if bot is not None:
                with contextlib.suppress(Exception):
                    await bot.session.close()


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    cmd = args[0].lower() if args else ""
    if cmd == "publish":
        from maxtg import publish
        return publish.main(args[1:])
    if cmd == "update-repo" and len(args) >= 2:
        vault.put(vault.UPDATE_REPO, args[1].strip())
        print(f"UPDATE_REPO = {args[1].strip()}")
        return 0
    if cmd == "run":
        return asyncio.run(run())
    from maxtg.gui import launch_gui
    autostart = "--autostart" in args or os.environ.get("TG2TG_UPDATED") == "1"
    launch_gui(autostart=autostart)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
