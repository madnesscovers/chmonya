"""
Choose which Dolphin profiles to mirror, grouped by Dolphin folder.

The choice is stored in the Windows Credential Manager (``vault.SELECTED_PROFILES``) and used by
``app.launch_all``. «all» clears the choice, so profiles you add in Dolphin later are mirrored too.
"""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import string
import threading
import time
from collections import OrderedDict
from pathlib import Path

import aiohttp

from maxtg import net, vault
from maxtg.dolphin import Dolphin, DolphinError, Profile, sanitize_proxy_info
from maxtg.paths import data_dir

NO_FOLDER = "Без папки"
_ATOMIC_LOCKS_GUARD = threading.Lock()
_ATOMIC_LOCKS: dict[str, threading.RLock] = {}


def _atomic_lock_for(path) -> threading.RLock:
    try:
        key = os.path.normcase(str(Path(path).resolve()))
    except Exception:
        key = str(path)
    with _ATOMIC_LOCKS_GUARD:
        lk = _ATOMIC_LOCKS.get(key)
        if lk is None:
            lk = threading.RLock()
            _ATOMIC_LOCKS[key] = lk
        return lk


def _atomic_write_json(path, payload) -> None:
    """Write JSON atomically with per-path thread lock, unique temp file, and bounded Windows PermissionError retry."""
    p = Path(path)
    with _atomic_lock_for(p):
        raw = json.dumps(payload, ensure_ascii=False, indent=1)
        p.parent.mkdir(parents=True, exist_ok=True)
        for attempt in range(5):
            tmp = p.with_name(f"{p.name}.tmp.{secrets.token_hex(4)}")
            try:
                tmp.write_text(raw, encoding="utf-8")
                tmp.replace(p)
                return
            except OSError:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
                if attempt < 4:
                    time.sleep(0.015 * (attempt + 1))
                else:
                    raise


def _is_placeholder_prof_name(name: object, pid: object = None) -> bool:
    s = str(name or "").strip()
    if not s or s.isdigit() or s.lower().startswith("профиль "):
        return True
    return pid is not None and s == str(pid)


def _known_names_history_file(base_dir=None):
    from pathlib import Path
    root = Path(base_dir) if base_dir is not None else data_dir()
    return root / "known_names_history.json"


def load_known_names_history(base_dir=None) -> dict[int, dict[str, str]]:
    """Return append-only historical `{pid: {'name': ..., 'folder': ...}}` map preserved even after Dolphin deletion."""
    path = _known_names_history_file(base_dir=base_dir)
    out: dict[int, dict[str, str]] = {}
    try:
        if path.is_file():
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for k, v in raw.items():
                    if isinstance(v, dict) and str(k).lstrip("-").isdigit():
                        pid_i = int(k)
                        nm = str(v.get("name") or "").strip()
                        fn = str(v.get("folder") or "").strip()
                        if nm and not _is_placeholder_prof_name(nm, pid_i):
                            out[pid_i] = {"name": nm, "folder": fn}
    except Exception:
        pass
    return out


def _update_known_names_history(updates: dict[int, tuple[str, str | None]], base_dir=None) -> None:
    if not updates:
        return
    path = _known_names_history_file(base_dir=base_dir)
    with _atomic_lock_for(path):
        cur = load_known_names_history(base_dir=base_dir)
        changed = False
        for pid_i, (nm_raw, fn_raw) in updates.items():
            nm = str(nm_raw or "").strip()
            if _is_placeholder_prof_name(nm, pid_i):
                continue
            fn = str(fn_raw or "").strip()
            if fn.lower() == "без папки":
                fn = ""
            prev = cur.get(pid_i)
            if prev:
                prev_nm = prev.get("name") or ""
                prev_fn = prev.get("folder") or ""
                prev_vk = "вклад" in prev_nm.lower() or "vklad" in prev_nm.lower()
                new_vk = "вклад" in nm.lower() or "vklad" in nm.lower()
                is_rework = bool(fn and ("переделк" in fn.lower() or "слет" in fn.lower()))
                eff_nm = prev_nm if (prev_vk and not new_vk and is_rework) else nm
                eff_fn = prev_fn if (is_rework and prev_fn and prev_vk) else (fn or prev_fn)
                if eff_nm != prev_nm or eff_fn != prev_fn:
                    cur[pid_i] = {"name": eff_nm, "folder": eff_fn}
                    changed = True
            else:
                cur[pid_i] = {"name": nm, "folder": fn}
                changed = True
        if changed:
            try:
                _atomic_write_json(path, {str(k): v for k, v in sorted(cur.items())})
            except Exception:
                pass


def _known_profiles_file(base_dir=None):
    from pathlib import Path
    root = Path(base_dir) if base_dir is not None else data_dir()
    return root / "known_profiles.json"


def save_known_profiles(profiles: list[Profile | dict], base_dir=None) -> None:
    """Persist known Dolphin profiles (id, name, folder_name, tags, sanitized proxy) so GUI and archive export work even offline."""
    path_prev = _known_profiles_file(base_dir=base_dir)
    with _atomic_lock_for(path_prev):
        prev_tags_by_id: dict[int, list[str]] = {}
        prev_proxy_by_id: dict[int, dict] = {}
        prev_name_by_id: dict[int, str] = {}
        try:
            if path_prev.exists():
                raw_prev = json.loads(path_prev.read_text(encoding="utf-8"))
                if isinstance(raw_prev, list):
                    for entry in raw_prev:
                        if isinstance(entry, dict) and entry.get("id") is not None:
                            epid = int(entry["id"])
                            enm = str(entry.get("name") or "").strip()
                            if enm and not _is_placeholder_prof_name(enm, epid):
                                prev_name_by_id[epid] = enm
                            if isinstance(entry.get("tags"), list):
                                prev_tags_by_id[epid] = [str(t).strip() for t in entry["tags"] if str(t).strip()]
                            sp = sanitize_proxy_info(entry.get("proxy"))
                            if sp:
                                prev_proxy_by_id[epid] = sp
        except Exception:
            pass

        items = []
        hist_updates: dict[int, tuple[str, str | None]] = {}
        for p in profiles or []:
            if isinstance(p, dict):
                pid = p.get("id") if p.get("id") is not None else p.get("pid")
                name = p.get("name") or f"Профиль {pid}"
                folder_name = p.get("folder_name") if p.get("folder_name") is not None else p.get("folder")
                folder_id = p.get("folder_id") if isinstance(p.get("folder_id"), int) else None
                has_tags_key = "tags" in p
                raw_tags = p.get("tags")
                has_proxy_key = "proxy" in p
                raw_proxy = p.get("proxy")
            else:
                pid = getattr(p, "id", None)
                name = getattr(p, "name", None) or f"Профиль {pid}"
                folder_name = getattr(p, "folder_name", None)
                if folder_name is None and isinstance(getattr(p, "folder", None), str):
                    folder_name = getattr(p, "folder", None)
                folder_id = getattr(p, "folder", None) if isinstance(getattr(p, "folder", None), int) else None
                raw_tags = getattr(p, "tags", None)
                has_tags_key = raw_tags is not None
                raw_proxy = getattr(p, "proxy", None)
                has_proxy_key = raw_proxy is not None
            if pid is None:
                continue
            pid_int = int(pid)
            if _is_placeholder_prof_name(name, pid_int) and pid_int in prev_name_by_id:
                name = prev_name_by_id[pid_int]
            clean_fn = str(folder_name).strip() if folder_name else None
            if not _is_placeholder_prof_name(name, pid_int):
                hist_updates[pid_int] = (str(name), clean_fn)
            if isinstance(raw_tags, (list, tuple)):
                clean_tags = [str(t.get("name") if isinstance(t, dict) else t).strip() for t in raw_tags if str(t.get("name") if isinstance(t, dict) else t).strip()]
            elif not has_tags_key and pid_int in prev_tags_by_id:
                clean_tags = prev_tags_by_id[pid_int]
            else:
                clean_tags = []
            clean_proxy = sanitize_proxy_info(raw_proxy)
            if clean_proxy is None and not has_proxy_key and pid_int in prev_proxy_by_id:
                clean_proxy = prev_proxy_by_id[pid_int]
            entry_out = {
                "id": pid_int,
                "name": str(name),
                "folder": folder_id,
                "folder_name": clean_fn,
                "tags": clean_tags,
            }
            if clean_proxy is not None:
                entry_out["proxy"] = clean_proxy
            items.append(entry_out)
        try:
            _atomic_write_json(path_prev, items)
        except Exception:
            pass
    if base_dir is None and items:
        try:
            from maxtg import vault
            vault.purge_own_profiles_from_stealth(entry["id"] for entry in items if isinstance(entry, dict) and entry.get("id") is not None)
        except Exception:
            pass
    if hist_updates:
        _update_known_names_history(hist_updates, base_dir=base_dir)


def load_known_profiles(base_dir=None, *, include_archive: bool = True) -> list[Profile]:
    """Load cached Dolphin profiles from known_profiles.json (or fallback to archive.db accounts table)."""
    from pathlib import Path
    out: list[Profile] = []
    seen: set[int] = set()
    try:
        path = _known_profiles_file(base_dir=base_dir)
        if path.exists():
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                for item in raw:
                    if not isinstance(item, dict):
                        continue
                    pid = item.get("id") if item.get("id") is not None else item.get("pid")
                    if pid is None:
                        continue
                    pid_int = int(pid)
                    if pid_int in seen:
                        continue
                    seen.add(pid_int)
                    fname = item.get("folder_name")
                    if fname is None and isinstance(item.get("folder"), str):
                        fname = item.get("folder")
                    fid = item.get("folder") if isinstance(item.get("folder"), int) else None
                    raw_tags = item.get("tags")
                    t_list = [str(t).strip() for t in raw_tags if str(t).strip()] if isinstance(raw_tags, list) else []
                    out.append(Profile(
                        id=pid_int,
                        name=str(item.get("name") or f"Профиль {pid_int}"),
                        folder=fid,
                        folder_name=str(fname).strip() if fname else None,
                        tags=t_list,
                        proxy=sanitize_proxy_info(item.get("proxy")),
                    ))
    except Exception:
        pass
    if not include_archive or out:
        return out
    try:
        import sqlite3
        root_base = Path(base_dir) if base_dir is not None else data_dir()
        db_path = root_base / "archive" / "archive.db"
        if not db_path.exists():
            db_path = root_base / "archive.db"
        if db_path.exists():
            conn = sqlite3.connect(db_path)
            try:
                rows = conn.execute("SELECT pid, name, folder FROM accounts ORDER BY pid").fetchall()
                for pid, name, folder in rows:
                    pid_int = int(pid)
                    nm_s = str(name or "").strip()
                    if pid_int not in seen:
                        seen.add(pid_int)
                        out.append(Profile(
                            id=pid_int,
                            name=nm_s or f"Профиль {pid_int}",
                            folder=None,
                            folder_name=str(folder).strip() if folder else None,
                        ))
            finally:
                conn.close()
    except Exception:
        pass
    return out


def get_known_profile_tags(pid: int | str, base_dir=None) -> list[str]:
    """Return cached Dolphin tags list for `pid` from known_profiles.json."""
    pid_int = int(pid)
    for kp in load_known_profiles(base_dir=base_dir, include_archive=False):
        if kp.id == pid_int:
            return list(kp.tags or [])
    return []


def resolve_profile_all_tags(
    pid: int | str | None,
    *,
    dolphin_tags: list | tuple | None = None,
    base_dir=None,
) -> list[str]:
    """Resolve all active tags of a profile (canonical preset tags like `Жиры`, `Возврат базы`, `Новые`
    + any custom Dolphin Anty tags), honoring unpushed local WebApp edits (`PROFILE_TAGS_DIRTY`)."""
    pid_int: int | None = None
    if pid is not None and str(pid).lstrip("-").isdigit():
        pid_int = int(pid)

    if dolphin_tags is not None:
        raw_d_tags = list(dolphin_tags)
    elif pid_int is not None:
        raw_d_tags = get_known_profile_tags(pid_int, base_dir=base_dir)
    else:
        raw_d_tags = []

    custom_tags: list[str] = []
    seen_custom_low: set[str] = set()
    for raw in raw_d_tags:
        if isinstance(raw, dict):
            raw = raw.get("name") or raw.get("title") or ""
        s = str(raw or "").strip()
        if not s or s.lower() in {"none", "clear", "без тега", "без тегов", "-"}:
            continue
        if vault.try_normalize_profile_tag(s) is not None:
            continue
        low = s.lower()
        if low not in seen_custom_low:
            seen_custom_low.add(low)
            custom_tags.append(s)

    vault_presets = vault.get_profile_tag_list(pid_int) if pid_int is not None else []
    dolphin_presets = vault.extract_preset_tags_from_dolphin(raw_d_tags)
    if pid_int is not None and pid_int in vault.get_dirty_profile_tags():
        preset_tags = vault_presets
    elif dolphin_presets:
        preset_tags = dolphin_presets
    else:
        preset_tags = vault_presets

    combined: list[str] = []
    seen_all_low: set[str] = set()
    for t in (*preset_tags, *custom_tags):
        ts = str(t or "").strip()
        if ts and ts.lower() not in seen_all_low:
            seen_all_low.add(ts.lower())
            combined.append(ts)
    return combined


def update_known_profile_tags(pid: int | str, new_tags: list[str], base_dir=None) -> list[str]:
    """Update cached `tags` for `pid` in known_profiles.json without losing other profiles."""
    pid_int = int(pid)
    clean_tags = [str(t).strip() for t in (new_tags or []) if str(t).strip()]
    path = _known_profiles_file(base_dir=base_dir)
    with _atomic_lock_for(path):
        try:
            if not path.exists():
                return clean_tags
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, list):
                return clean_tags
            updated = False
            for item in raw:
                if isinstance(item, dict) and str(item.get("id", "")).lstrip("-").isdigit() and int(item["id"]) == pid_int:
                    item["tags"] = clean_tags
                    updated = True
            if updated:
                _atomic_write_json(path, raw)
        except Exception:
            pass
    return clean_tags


async def apply_profile_tag_and_sync_dolphin(
    pid: int | str,
    tag: str | list[str] | tuple[str, ...] | None,
    *,
    dolphin: Dolphin | None = None,
    dolphin_token: str | None = None,
    http=None,
    existing_tags: list[str] | None = None,
    base_dir=None,
) -> dict:
    """Validate and save up to 2 preset tags locally (`vault` + `known_profiles.json`),
    and immediately sync them to Dolphin Anty via `PATCH /browser_profiles/{pid}` (preserving custom tags).
    If Dolphin Cloud is temporarily offline, marks the profile dirty for automatic background retry."""
    pid_int = int(pid)
    canons = vault.normalize_profile_tags(tag)
    cur_tags = list(existing_tags) if existing_tags is not None else get_known_profile_tags(pid_int, base_dir=base_dir)
    if not cur_tags and existing_tags is None and dolphin is not None and hasattr(dolphin, "profiles_by_folder"):
        try:
            for dp in await dolphin.profiles_by_folder():
                if int(dp.id) == pid_int:
                    cur_tags = list(dp.tags or [])
                    break
        except Exception:
            pass
    merged_tags = vault.merge_dolphin_tags_with_preset(cur_tags, canons)

    vault.set_profile_tags(pid_int, canons, mark_dirty=True)
    update_known_profile_tags(pid_int, merged_tags, base_dir=base_dir)

    dolphin_synced = False
    dolphin_error = ""
    if dolphin is not None and hasattr(dolphin, "update_profile_tags"):
        try:
            await dolphin.update_profile_tags(pid_int, merged_tags)
            vault.mark_profile_tag_synced(pid_int)
            dolphin_synced = True
        except Exception as exc:  # noqa: BLE001
            dolphin_error = str(exc)
    else:
        tok = (dolphin_token or vault.get(vault.DOLPHIN_TOKEN) or "").strip()
        if tok and dolphin is None:
            try:
                if http is not None:
                    await Dolphin(tok, http).update_profile_tags(pid_int, merged_tags)
                else:
                    async with net.session() as sess:
                        await Dolphin(tok, sess).update_profile_tags(pid_int, merged_tags)
                vault.mark_profile_tag_synced(pid_int)
                dolphin_synced = True
            except Exception as exc:  # noqa: BLE001
                dolphin_error = str(exc)

    return {
        "ok": True,
        "p": pid_int,
        **vault.format_profile_tag_summary(canons),
        "tags": merged_tags,
        "dolphin_synced": dolphin_synced,
        "dolphin_error": dolphin_error,
    }


_DROP_KEYWORDS = (
    "слетел",
    "не выполнен вход",
    "вход не выполнен",
    "вход в аккаунт не выполнен",
    "вход в max",
    "необходим вход",
    "необходимо войти",
    "сессия сброшена",
    "выход из аккаунта",
    "заблокирован",
    "удален",
    "спам-блок",
    "заморозка",
    "blocked",
    "removed",
    "proto.state",
    "qr",
    "qr-код",
    "qr code",
    "qr_login",
    "сканируйте",
)

_INFRA_NON_DROP_KEYWORDS = (
    "не запустился",
    "нет связи",
    "нет вкладки",
    "не загрузилась",
    "не догрузилась",
    "бесконечная загрузка",
    "ожидание сети",
    "ожидание прокси",
    "ошибка прокси",
    "отлетел прокси",
    "проблема с прокси",
    "прокси",
    "proxy",
    "socks",
    "tunnel",
    "407",
    "таймаут",
    "timeout",
    "econnrefused",
    "etimedout",
    "соединени",
    "ошибка проверки прокси",
    "ошибка облачной синхронизации",
    "не отвечает",
    "профиль закрыт",
    "архив сохранён",
    "отвалилась",
    "переподключаюсь",
)

_HEALTHY_STATES = frozenset({
    "",
    "✅ подключён",
    "подключён",
    "работает",
    "в работе",
    "закрыт",
    "офлайн",
    "offline",
    "online",
    "🔄 обновляется…",
})


def _has_real_drop(text_lower: str) -> bool:
    return bool(text_lower) and any(k in text_lower for k in _DROP_KEYWORDS)


def _is_infra_non_drop(text_lower: str) -> bool:
    return bool(text_lower) and any(k in text_lower for k in _INFRA_NON_DROP_KEYWORDS) and not _has_real_drop(text_lower)


def is_profile_dropped(
    state: str | None = None,
    problem: str | None = None,
    logged_out: bool = False,
) -> tuple[bool, str]:
    """Return (is_dropped, human_reason) for a profile based on its runtime state and problem text.
    Only genuine MAX auth loss / account ban counts as dropped; browser launch, proxy, network,
    or tab-loading errors are infrastructural and must NOT mark the account as «слетел»."""
    prob_str = str(problem or "").strip()
    state_str = str(state or "").strip()
    prob_l = prob_str.lower()
    sl = state_str.lower()

    if prob_str:
        if _has_real_drop(prob_l):
            return True, prob_str
        if _is_infra_non_drop(prob_l) or _is_infra_non_drop(sl):
            if _has_real_drop(sl):
                return True, state_str
            return False, ""
        return True, prob_str

    if _has_real_drop(sl):
        clean_reason = state_str
        if clean_reason.startswith("не подключён (") and clean_reason.endswith(")"):
            inner = clean_reason[len("не подключён ("):-1].strip()
            if _has_real_drop(inner.lower()):
                clean_reason = inner
            else:
                return False, ""
        return True, clean_reason

    if _is_infra_non_drop(sl):
        return False, ""

    if logged_out:
        state_is_neutral = (sl in _HEALTHY_STATES) or ("профиль закрыт" in sl) or ("архив сохранён" in sl)
        reason = ("" if state_is_neutral else state_str) or "вход в MAX слетел"
        return True, reason

    return False, ""


_CONFIRMED_PROXY_ERROR_KEYWORDS = (
    "ошибка прокси",
    "отлетел прокси",
    "ошибка проверки прокси",
    "проблема с прокси",
    "таймаут прокси",
    "таймаут подключения к прокси",
    "таймаут ответа прокси",
    "таймаут соединения с прокси",
    "авторизации прокси",
    "ssh-прокси",
    "e_proxy_check_error",
    "err_proxy",
    "err_tunnel",
    "err_socks",
    "no_supported_proxies",
    "proxy_connection",
    "tunnel_connection",
    "socks5",
    "http 407",
    "407 proxy",
    "407 неверный",
    "proxy authentication",
)


def is_profile_proxy_error(
    state: str | None = None,
    problem: str | None = None,
) -> tuple[bool, str]:
    """Return `(is_proxy_error, reason)` when a profile has a confirmed proxy failure (and is NOT account-dropped)."""
    dropped, _ = is_profile_dropped(state=state, problem=problem, logged_out=False)
    if dropped:
        return False, ""
    prob_str = str(problem or "").strip()
    state_str = str(state or "").strip()
    combined_low = f"{state_str} {prob_str}".lower()
    if any(k in combined_low for k in _CONFIRMED_PROXY_ERROR_KEYWORDS):
        return True, (prob_str or state_str)
    return False, ""


def format_sanitized_proxy_label(proxy_raw: object) -> str:
    """Format sanitized proxy (`type://host:port`) with credentials strictly stripped."""
    clean = sanitize_proxy_info(proxy_raw) if isinstance(proxy_raw, dict) else None
    if not clean:
        return ""
    host = str(clean.get("host") or "").strip()
    port = clean.get("port")
    ptype = str(clean.get("type") or "http").strip().lower()
    if not host or not port:
        return ""
    host_fmt = f"[{host}]" if ":" in host and not host.startswith("[") else host
    return f"{ptype}://{host_fmt}:{int(port)}"


def get_known_profile_proxy_label(pid: int | str | None, base_dir=None) -> str:
    """Lookup sanitized `type://host:port` label for `pid` from `known_profiles.json` or `proxy_status.json`."""
    if pid is None or not str(pid).lstrip("-").isdigit():
        return ""
    pid_int = int(pid)
    try:
        for kp in load_known_profiles(base_dir=base_dir, include_archive=False):
            if kp.id == pid_int and kp.proxy:
                lbl = format_sanitized_proxy_label(kp.proxy)
                if lbl:
                    return lbl
    except Exception:
        pass
    try:
        checks = load_proxy_checks(base_dir=base_dir)
        rec = checks.get(pid_int)
        if isinstance(rec, dict) and rec.get("proxy"):
            lbl = format_sanitized_proxy_label(rec.get("proxy"))
            if lbl:
                return lbl
    except Exception:
        pass
    return ""


def _proxy_status_file(base_dir=None):
    from pathlib import Path
    root = Path(base_dir) if base_dir is not None else data_dir()
    return root / "proxy_status.json"


def save_proxy_checks(
    checks: dict[int | str, dict],
    base_dir=None,
    merge: bool = True,
) -> None:
    """Persist per-profile proxy check results (sanitized, without credentials) to proxy_status.json."""
    now_ts = int(time.time())
    path = _proxy_status_file(base_dir=base_dir)
    with _atomic_lock_for(path):
        existing: dict[int, dict] = {}
        if merge and path.exists():
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if str(k).lstrip("-").isdigit() and isinstance(v, dict):
                            existing[int(k)] = dict(v)
            except Exception:
                pass

        for k, item in (checks or {}).items():
            if not isinstance(item, dict):
                continue
            raw_id = item.get("id") if item.get("id") is not None else (item.get("pid") if item.get("pid") is not None else k)
            if raw_id is None or not str(raw_id).lstrip("-").isdigit():
                continue
            pid = int(raw_id)
            ok_val = item.get("ok")
            ok_bool: bool | None = bool(ok_val) if isinstance(ok_val, bool) else None
            clean_proxy = sanitize_proxy_info(item.get("proxy"))
            existing[pid] = {
                "id": pid,
                "has_proxy": bool(item.get("has_proxy", clean_proxy is not None)),
                "ok": ok_bool,
                "error": str(item.get("error") or "").strip(),
                "ping_ms": int(item["ping_ms"]) if isinstance(item.get("ping_ms"), (int, float)) else None,
                "ip": str(item.get("ip") or "").strip(),
                "country": str(item.get("country") or "").strip().upper(),
                "city": str(item.get("city") or "").strip(),
                "max_reachable": item.get("max_reachable") if isinstance(item.get("max_reachable"), bool) else None,
                "checked_at": int(item.get("checked_at") or now_ts),
                "proxy": clean_proxy,
            }

        try:
            serializable = {str(pid): data for pid, data in sorted(existing.items())}
            _atomic_write_json(path, serializable)
        except Exception:
            pass


def load_proxy_checks(base_dir=None) -> dict[int, dict]:
    """Load persisted proxy check results {pid: check_dict} from proxy_status.json."""
    out: dict[int, dict] = {}
    path = _proxy_status_file(base_dir=base_dir)
    if not path.exists():
        return out
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            for k, item in raw.items():
                if not str(k).lstrip("-").isdigit() or not isinstance(item, dict):
                    continue
                pid = int(k)
                ok_val = item.get("ok")
                out[pid] = {
                    "id": pid,
                    "has_proxy": bool(item.get("has_proxy", item.get("proxy") is not None)),
                    "ok": bool(ok_val) if isinstance(ok_val, bool) else None,
                    "error": str(item.get("error") or "").strip(),
                    "ping_ms": int(item["ping_ms"]) if isinstance(item.get("ping_ms"), (int, float)) else None,
                    "ip": str(item.get("ip") or "").strip(),
                    "country": str(item.get("country") or "").strip().upper(),
                    "city": str(item.get("city") or "").strip(),
                    "max_reachable": item.get("max_reachable") if isinstance(item.get("max_reachable"), bool) else None,
                    "checked_at": int(item.get("checked_at") or 0),
                    "proxy": sanitize_proxy_info(item.get("proxy")),
                }
    except Exception:
        pass
    return out


def proxies_match(p1: object, p2: object) -> bool:
    """Return True if two proxy metadata dicts describe the same proxy endpoint & credentials."""
    s1 = sanitize_proxy_info(p1) if isinstance(p1, dict) else None
    s2 = sanitize_proxy_info(p2) if isinstance(p2, dict) else None
    if s1 is None and s2 is None:
        return True
    if (s1 is None) != (s2 is None):
        return False
    assert s1 is not None and s2 is not None
    if (
        str(s1.get("type") or "http").strip().lower() != str(s2.get("type") or "http").strip().lower()
        or str(s1.get("host") or "").strip().lower() != str(s2.get("host") or "").strip().lower()
        or int(s1.get("port") or 0) != int(s2.get("port") or 0)
    ):
        return False
    id1, id2 = s1.get("id"), s2.get("id")
    if id1 is not None and id2 is not None and str(id1) != str(id2):
        return False
    sig1 = str(s1.get("cfg_sig") or "").strip()
    sig2 = str(s2.get("cfg_sig") or "").strip()
    if sig1 and sig2 and sig1 != sig2:
        return False
    return True


def clear_proxy_error_records(
    pids: object,
    *,
    clear_failed_check: bool = True,
    drop_check_completely: bool = False,
    base_dir=None,
) -> list[int]:
    """Purge stale proxy error statuses in `profile_status.json` (and failed/stale entries in `proxy_status.json`)
    when a profile's proxy is replaced, passes `⇄` check, or connects live to MAX."""
    target_set: set[int] = set()
    for raw_p in (pids or []):  # type: ignore[union-attr]
        if raw_p is not None and str(raw_p).lstrip("-").isdigit():
            target_set.add(int(raw_p))
    if not target_set:
        return []

    cleared: set[int] = set()
    if clear_failed_check or drop_check_completely:
        chk_path = _proxy_status_file(base_dir=base_dir)
        if chk_path.exists():
            with _atomic_lock_for(chk_path):
                try:
                    raw_c = json.loads(chk_path.read_text(encoding="utf-8"))
                    if isinstance(raw_c, dict):
                        dirty_c = False
                        for pid_i in target_set:
                            rec = raw_c.get(str(pid_i))
                            if isinstance(rec, dict) and (drop_check_completely or rec.get("ok") is False):
                                raw_c.pop(str(pid_i), None)
                                dirty_c = True
                                cleared.add(pid_i)
                        if dirty_c:
                            _atomic_write_json(chk_path, raw_c)
                except Exception:
                    pass

    st_path = _profile_status_file(base_dir=base_dir)
    if st_path.exists():
        with _atomic_lock_for(st_path):
            try:
                raw_s = json.loads(st_path.read_text(encoding="utf-8"))
                if isinstance(raw_s, dict):
                    dirty_s = False
                    for pid_i in target_set:
                        rec_s = raw_s.get(str(pid_i))
                        if not isinstance(rec_s, dict) or rec_s.get("dropped"):
                            continue
                        st_v = str(rec_s.get("state") or "")
                        pr_v = str(rec_s.get("problem") or rec_s.get("reason") or "")
                        has_prx_err = bool(rec_s.get("proxy_error")) or is_profile_proxy_error(st_v, pr_v)[0]
                        if has_prx_err:
                            rec_s["proxy_error"] = False
                            rec_s["proxy_reason"] = ""
                            rec_s["problem"] = None
                            rec_s["reason"] = ""
                            if not rec_s.get("alive"):
                                rec_s["state"] = "закрыт"
                            dirty_s = True
                            cleared.add(pid_i)
                    if dirty_s:
                        _atomic_write_json(st_path, raw_s)
            except Exception:
                pass
    return sorted(cleared)


def reconcile_changed_dolphin_proxies(
    profiles_list: object,
    *,
    base_dir=None,
) -> set[int]:
    """Detect profiles whose proxy in Dolphin changed relative to `proxy_status.json` or `known_profiles.json`,
    purging stale proxy check & proxy error records immediately."""
    if not profiles_list:
        return set()
    changed: set[int] = set()
    checks_map = load_proxy_checks(base_dir=base_dir)
    known_map: dict[int, dict | None] = {}
    try:
        for kp in load_known_profiles(base_dir=base_dir, include_archive=False):
            known_map[int(kp.id)] = sanitize_proxy_info(getattr(kp, "proxy", None))
    except Exception:
        pass

    for p in profiles_list:  # type: ignore[union-attr]
        raw_id = getattr(p, "id", None) if not isinstance(p, dict) else p.get("id")
        if raw_id is None or not str(raw_id).lstrip("-").isdigit():
            continue
        pid = int(raw_id)
        raw_prx = getattr(p, "proxy", None) if not isinstance(p, dict) else p.get("proxy")
        cur_prx = sanitize_proxy_info(raw_prx)

        chk_rec = checks_map.get(pid)
        if isinstance(chk_rec, dict):
            chk_prx = sanitize_proxy_info(chk_rec.get("proxy"))
            if not proxies_match(cur_prx, chk_prx):
                changed.add(pid)

        if pid in known_map:
            if not proxies_match(cur_prx, known_map[pid]):
                changed.add(pid)

    if changed:
        clear_proxy_error_records(changed, drop_check_completely=True, base_dir=base_dir)
    return changed


def _profile_status_file(base_dir=None):
    from pathlib import Path
    root = Path(base_dir) if base_dir is not None else data_dir()
    return root / "profile_status.json"


def save_profile_statuses(
    statuses: dict[int | str, dict],
    base_dir=None,
    merge: bool = True,
) -> None:
    """Persist per-profile runtime status (alive, dropped, reason, state, problem, restricted) to profile_status.json."""
    import time as _time
    now_ts = int(_time.time())
    path = _profile_status_file(base_dir=base_dir)
    with _atomic_lock_for(path):
        existing: dict[int, dict] = {}
        if merge and path.exists():
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    for k, v in raw.items():
                        if str(k).lstrip("-").isdigit() and isinstance(v, dict):
                            existing[int(k)] = dict(v)
                elif isinstance(raw, list):
                    for v in raw:
                        if isinstance(v, dict) and v.get("id") is not None:
                            existing[int(v["id"])] = dict(v)
            except Exception:
                pass

        hist_names_map = load_known_names_history(base_dir=base_dir)
        status_hist_updates: dict[int, tuple[str, str | None]] = {}
        for k, item in (statuses or {}).items():
            if not isinstance(item, dict):
                continue
            raw_id = item.get("id") if item.get("id") is not None else (item.get("p") if item.get("p") is not None else k)
            if raw_id is None or not str(raw_id).lstrip("-").isdigit():
                continue
            pid = int(raw_id)
            prev = existing.get(pid, {})
            in_nm = str(item.get("name") or "").strip()
            pr_nm = str(prev.get("name") or "").strip()
            hi_nm = str((hist_names_map.get(pid) or {}).get("name") or "").strip()
            if not _is_placeholder_prof_name(in_nm, pid):
                name = in_nm
            elif not _is_placeholder_prof_name(pr_nm, pid):
                name = pr_nm
            elif hi_nm:
                name = hi_nm
            else:
                name = in_nm or pr_nm or f"Профиль {pid}"
            folder = item.get("folder") if item.get("folder") is not None else item.get("folder_name")
            if folder is None or not str(folder).strip():
                folder = prev.get("folder") or (hist_names_map.get(pid) or {}).get("folder")
            if not _is_placeholder_prof_name(name, pid):
                status_hist_updates[pid] = (name, str(folder).strip() if folder else None)
            state = str(item.get("state") if item.get("state") is not None else "").strip()
            prob = item.get("problem")
            prob_str = str(prob).strip() if prob else None
            logged_out = bool(item.get("logged_out") or item.get("dropped"))
            alive = bool(item.get("alive") or item.get("online"))
            restricted = bool(item.get("restricted", prev.get("restricted", False)))

            dropped_from_fields, reason_from_fields = is_profile_dropped(state=state, problem=prob_str, logged_out=logged_out)
            # If profile is healthy/online, clear any previous dropped status
            if alive and not dropped_from_fields:
                dropped = False
                reason = ""
                if not state:
                    state = "✅ подключён"
            else:
                dropped, reason = dropped_from_fields, reason_from_fields
                if dropped and not reason and item.get("reason"):
                    reason = str(item.get("reason")).strip()
                # Preserve prior genuine dropped state if the current update is just an uninitialized/closed placeholder
                prev_was_dropped, prev_drop_reason = is_profile_dropped(
                    state=prev.get("state"),
                    problem=prev.get("problem"),
                    logged_out=bool(prev.get("dropped")),
                )
                prev_state_str = str(prev.get("state") or "").strip()
                prev_prob_str = str(prev.get("problem") or "").strip()
                prev_had_proxy_err = any(
                    w in f"{prev_state_str} {prev_prob_str}".lower()
                    for w in ("ошибка прокси", "проблема с прокси", "ошибка проверки прокси", "e_proxy_check_error", "прокси недоступен", "прокси отверг", "407")
                )
                if (
                    merge
                    and not dropped
                    and not alive
                    and state in ("", "закрыт")
                    and prob_str is None
                    and prev_was_dropped
                    and not item.get("clear_dropped")
                ):
                    dropped = True
                    reason = str(prev.get("reason") or prev_drop_reason or "вход в MAX слетел")
                    prob_str = str(prev.get("problem") or reason)
                    if not state:
                        state = str(prev.get("state") or "MAX: не выполнен вход")
                elif (
                    merge
                    and not dropped
                    and not alive
                    and state in ("", "закрыт")
                    and prob_str is None
                    and prev_had_proxy_err
                    and not item.get("clear_proxy_error")
                ):
                    state = prev_state_str or "ошибка прокси (Dolphin)"
                    prob_str = prev_prob_str or "ошибка проверки прокси в Dolphin"

            raw_lead = item.get("lead_chats")
            lead_chats = int(raw_lead) if isinstance(raw_lead, (int, float)) else int(prev.get("lead_chats") or 0)
            tag_canon = vault.try_normalize_profile_tag(item.get("tag")) or vault.get_profile_tag(pid)
            persisted_prob = (prob_str or reason) if dropped else (prob_str if (not alive and prob_str) else None)
            existing[pid] = {
                "id": pid,
                "name": name,
                "folder": str(folder).strip() if folder else None,
                "alive": alive and not dropped,
                "dropped": dropped,
                "reason": reason if dropped else "",
                "state": state or ("✅ подключён" if (alive and not dropped) else ("MAX: не выполнен вход" if dropped else "офлайн")),
                "problem": persisted_prob,
                "restricted": restricted,
                "lead_chats": max(0, lead_chats),
                "tag": tag_canon or "",
                "tag_code": vault.profile_tag_short(tag_canon),
                "tag_color": vault.profile_tag_color(tag_canon),
                "updated_at": int(item.get("updated_at") or now_ts),
            }

        try:
            serializable = {str(pid): data for pid, data in sorted(existing.items())}
            _atomic_write_json(path, serializable)
        except Exception:
            pass
    if status_hist_updates:
        _update_known_names_history(status_hist_updates, base_dir=base_dir)


def scan_log_statuses(log_path=None, base_dir=None) -> dict[str, dict]:
    """Parse recent max2tg.log lines to infer per-profile (by name) dropped/connected status."""
    import re
    from pathlib import Path
    if log_path is None:
        root = Path(base_dir) if base_dir is not None else data_dir()
        log_path = root / "logs" / "max2tg.log"
    else:
        log_path = Path(log_path)
    if not log_path.exists():
        return {}
    try:
        size = log_path.stat().st_size
        with open(log_path, "rb") as fp:
            if size > 262_144:
                fp.seek(size - 262_144)
            raw_text = fp.read().decode("utf-8", errors="replace")
    except Exception:
        return {}

    by_name: dict[str, dict] = {}
    re_bracket = re.compile(
        r"\[(?!(?:INFO|WARNING|WARN|ERROR|DEBUG|CRITICAL|DOLPHIN|PROBE|REPRESSIVE|RESTORE|AUTOSTART|REBOOT|STATUS|CALLDOM)\])([^\[\]\n]{1,80})\]\s+(.+)",
        re.IGNORECASE,
    )
    re_warn = re.compile(r"⚠️\s*«([^»]{1,80})»:\s*(.+)")
    re_ok = re.compile(r"✅\s*«([^»]{1,80})»:?[\s]*(подключён|снова работает|снова на связи|в работе)", re.IGNORECASE)
    re_dolphin_fail = re.compile(r"Профиль\s+«([^»]{1,80})»\s+не\s+(?:запустился|удалось перезапустить)(?::\s*(.+))?", re.IGNORECASE)

    for line in raw_text.splitlines():
        m_ok = re_ok.search(line)
        if m_ok:
            pname = m_ok.group(1).strip()
            by_name[pname] = {
                "name": pname,
                "alive": True,
                "dropped": False,
                "reason": "",
                "state": "✅ подключён",
                "problem": None,
            }
            continue

        m_warn = re_warn.search(line)
        if m_warn:
            pname = m_warn.group(1).strip()
            reason = m_warn.group(2).strip().rstrip(".")
            if "переподключаюсь" not in reason.lower():
                is_drop, drop_reason = is_profile_dropped(problem=reason)
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": is_drop,
                    "reason": drop_reason if is_drop else "",
                    "state": "MAX: не выполнен вход" if is_drop else reason,
                    "problem": drop_reason if is_drop else None,
                }
            continue

        m_df = re_dolphin_fail.search(line)
        if m_df:
            pname = m_df.group(1).strip()
            err_tail = (m_df.group(2) or "").strip()
            err_l = err_tail.lower()
            if any(w in err_l for w in ("e_proxy_check_error", "proxy", "прокси", "socks", "407")):
                st_label = f"ошибка прокси ({err_tail[:60]})" if err_tail else "ошибка прокси (Dolphin)"
                prob_label = "ошибка проверки прокси в Dolphin"
            else:
                st_label = f"не запустился ({err_tail[:60]})" if err_tail else "не запустился"
                prob_label = None
            by_name[pname] = {
                "name": pname,
                "alive": False,
                "dropped": False,
                "reason": "",
                "state": st_label,
                "problem": prob_label,
            }
            continue

        m_br = re_bracket.search(line)
        if m_br:
            pname = m_br.group(1).strip()
            if pname in ("DOLPHIN", "PROBE", "REPRESSIVE", "INFO", "WARNING", "ERROR"):
                continue
            msg = m_br.group(2).strip()
            ml = msg.lower()
            if any(w in ml for w in ("подключён к max", "подключён ✓", "снова работает", "снова на связи")):
                by_name[pname] = {
                    "name": pname,
                    "alive": True,
                    "dropped": False,
                    "reason": "",
                    "state": "✅ подключён",
                    "problem": None,
                }
            elif "профиль закрыт" in ml:
                prev_entry = by_name.get(pname)
                if prev_entry and prev_entry.get("dropped"):
                    prev_entry["alive"] = False
                else:
                    by_name[pname] = {
                        "name": pname,
                        "alive": False,
                        "dropped": False,
                        "reason": "",
                        "state": "закрыт",
                        "problem": None,
                    }
            elif "мгновенно обнаружен вылет из max:" in ml:
                reason = msg.split(":", 1)[-1].strip() or "вход в MAX слетел"
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": True,
                    "reason": reason,
                    "state": "MAX: не выполнен вход",
                    "problem": reason,
                }
            elif "вход в аккаунт не выполнен" in ml:
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": True,
                    "reason": "не выполнен вход в MAX",
                    "state": "MAX: не выполнен вход",
                    "problem": "не выполнен вход в MAX",
                }
            elif "вкладка max не догрузилась" in ml or "ожидание сети" in ml or "ошибка прокси" in ml:
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": False,
                    "reason": "",
                    "state": "MAX: ожидание сети / прокси" if ("прокси" in ml or "сети" in ml) else "MAX: страница не загрузилась",
                    "problem": None,
                }
            elif "это бан/удаление сервером max" in ml:
                st_kind = "blocked" if "blocked" in ml else "removed"
                reason = f"заблокирован сервером MAX ({st_kind})"
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": True,
                    "reason": reason,
                    "state": f"🔴 {st_kind}",
                    "problem": reason,
                }
            elif "не удалось подключиться к браузеру" in ml:
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": False,
                    "reason": "",
                    "state": "нет связи с браузером",
                    "problem": None,
                }
            elif "нет вкладки web.max.ru" in ml:
                by_name[pname] = {
                    "name": pname,
                    "alive": False,
                    "dropped": False,
                    "reason": "",
                    "state": "нет вкладки MAX",
                    "problem": None,
                }
            else:
                dropped, reason = is_profile_dropped(state=msg)
                if dropped:
                    by_name[pname] = {
                        "name": pname,
                        "alive": False,
                        "dropped": True,
                        "reason": reason,
                        "state": msg,
                        "problem": reason,
                    }
    return by_name


def load_profile_statuses(base_dir=None, log_path=None) -> dict[int, dict]:
    """Load per-profile status map {pid: info} from profile_status.json and fallback to max2tg.log."""
    out: dict[int, dict] = {}
    path = _profile_status_file(base_dir=base_dir)
    if path.exists():
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            pairs = raw.items() if isinstance(raw, dict) else [(None, x) for x in (raw if isinstance(raw, list) else [])]
            for k, item in pairs:
                if not isinstance(item, dict):
                    continue
                raw_id = item.get("id") if item.get("id") is not None else (item.get("p") if item.get("p") is not None else k)
                if raw_id is None or not str(raw_id).lstrip("-").isdigit():
                    continue
                pid = int(raw_id)
                state = str(item.get("state") or "")
                prob = item.get("problem")
                dropped, reason = is_profile_dropped(
                    state=state,
                    problem=str(prob) if prob else None,
                    logged_out=bool(item.get("dropped") or item.get("logged_out")),
                )
                if dropped and item.get("reason") and not prob:
                    reason = str(item.get("reason"))
                alive = bool(item.get("alive") or item.get("online")) and not dropped
                tag_canon = vault.get_profile_tag(pid) or vault.try_normalize_profile_tag(item.get("tag"))
                raw_lead = item.get("lead_chats")
                out[pid] = {
                    "id": pid,
                    "name": str(item.get("name") or f"Профиль {pid}"),
                    "folder": item.get("folder"),
                    "alive": alive,
                    "dropped": dropped,
                    "reason": reason if dropped else "",
                    "state": state or ("✅ подключён" if alive else ("MAX: не выполнен вход" if dropped else "офлайн")),
                    "problem": (str(prob) if prob else reason) if dropped else (str(prob) if (not alive and prob) else None),
                    "restricted": bool(item.get("restricted", False)),
                    "lead_chats": max(0, int(raw_lead)) if isinstance(raw_lead, (int, float)) else 0,
                    "tag": tag_canon or "",
                    "tag_code": vault.profile_tag_short(tag_canon),
                    "tag_color": vault.profile_tag_color(tag_canon),
                    "updated_at": int(item.get("updated_at") or 0),
                }
        except Exception:
            pass

    # Enrich/fallback from max2tg.log for known profiles not yet in profile_status.json
    try:
        log_by_name = scan_log_statuses(log_path=log_path, base_dir=base_dir)
        if log_by_name:
            for kp in load_known_profiles(base_dir=base_dir, include_archive=False):
                if kp.id not in out and kp.name in log_by_name:
                    l_info = log_by_name[kp.name]
                    out[kp.id] = {
                        "id": kp.id,
                        "name": kp.name,
                        "folder": kp.folder_name,
                        "alive": bool(l_info.get("alive")),
                        "dropped": bool(l_info.get("dropped")),
                        "reason": str(l_info.get("reason") or ""),
                        "state": str(l_info.get("state") or "офлайн"),
                        "problem": l_info.get("problem"),
                        "restricted": False,
                        "updated_at": 0,
                    }
    except Exception:
        pass
    return out


async def _load() -> list[Profile]:
    token = vault.get(vault.DOLPHIN_TOKEN)
    if not token:
        raise DolphinError("API-токен Dolphin не задан. Сначала «Настроить Dolphin API».")
    async with net.session() as http:
        return await Dolphin(token, http).profiles_by_folder()


def _grouped(profiles: list[Profile]) -> "OrderedDict[str, list[Profile]]":
    groups: OrderedDict[str, list[Profile]] = OrderedDict()
    for p in profiles:
        groups.setdefault(p.folder_name or NO_FOLDER, []).append(p)
    return groups


def _parse(answer: str, numbered: list[Profile], by_letter: dict[str, list[Profile]]) -> set[int] | None:
    """Turn «A, 1-5, 8» into a set of profile ids. «all» → None (meaning every profile). Raises ValueError."""
    answer = answer.strip().lower()
    if answer in {"all", "все", "*"}:
        return None
    chosen: set[int] = set()
    for tok in (t.strip() for t in answer.replace(";", ",").split(",")):
        if not tok:
            continue
        if tok.upper() in by_letter:  # a whole folder, e.g. «B»
            chosen.update(p.id for p in by_letter[tok.upper()])
        elif "-" in tok:  # a range, e.g. «1-5»
            a, b = tok.split("-", 1)
            lo, hi = int(a), int(b)
            if not (1 <= lo <= hi <= len(numbered)):
                raise ValueError(f"диапазон «{tok}» вне списка 1–{len(numbered)}")
            chosen.update(numbered[i - 1].id for i in range(lo, hi + 1))
        else:  # a single number
            n = int(tok)
            if not 1 <= n <= len(numbered):
                raise ValueError(f"номер «{tok}» вне списка 1–{len(numbered)}")
            chosen.add(numbered[n - 1].id)
    return chosen


def _print(groups: "OrderedDict[str, list[Profile]]", current: set[int] | None) -> tuple[list[Profile], dict[str, list[Profile]]]:
    numbered: list[Profile] = []
    by_letter: dict[str, list[Profile]] = {}
    n = 0
    print("\nПрофили Dolphin по папкам (отмечены ✓ — те, что мирорятся сейчас):\n")
    for i, (folder, ps) in enumerate(groups.items()):
        letter = string.ascii_uppercase[i] if i < 26 else f"#{i}"
        by_letter[letter] = ps
        picked = sum(1 for p in ps if current is None or p.id in current)
        print(f"[{letter}] {folder}  — {picked}/{len(ps)}")
        for p in ps:
            n += 1
            numbered.append(p)
            mark = "✓" if current is None or p.id in current else " "
            print(f"   {n:>2}. [{mark}] {p.name}")
        print()
    return numbered, by_letter


async def run_select() -> None:
    try:
        profiles = await _load()
    except DolphinError as exc:
        print(f"❌ {exc}")
        return
    if not profiles:
        print("В Dolphin нет профилей.")
        return
    groups = _grouped(profiles)
    current = vault.get_selected_profiles()
    numbered, by_letter = _print(groups, current)
    print("Что мирорить? Примеры: «A» — вся папка, «1-5,8» — номера, «A,9» — вместе, «all» — все,")
    answer = input("Enter — оставить как есть: ").strip()
    if not answer:
        print("Без изменений.")
        return
    try:
        chosen = _parse(answer, numbered, by_letter)
    except ValueError as exc:
        print(f"❌ Не понял выбор: {exc}. Ничего не изменено.")
        return
    if chosen is not None and not chosen:
        print("Ничего не выбрано. Ничего не изменено.")
        return
    if chosen is None:
        vault.set_selected_profiles([])  # «all» → clear, so new Dolphin profiles are included automatically
        print(f"✅ Выбраны все профили ({len(profiles)}); новые в Dolphin тоже будут мирориться.")
    else:
        vault.set_selected_profiles(chosen)
        names = ", ".join(p.name for p in profiles if p.id in chosen)
        print(f"✅ Выбрано профилей: {len(chosen)} — {names}")


def select_cli() -> None:
    asyncio.run(run_select())
