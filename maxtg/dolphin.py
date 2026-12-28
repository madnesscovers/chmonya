"""Discovery of running Desktop Telegram instances on Windows + proxy formatting helpers."""

from __future__ import annotations

import ctypes
import logging
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from maxtg import vault
from maxtg.paths import data_dir

logger = logging.getLogger(__name__)


@dataclass
class DesktopTgProcess:
    os_pid: int
    exe_path: str
    work_dir: str
    folder_label: str
    window_title: str = ""
    hwnd: int = 0

    @property
    def process_id(self) -> int:
        return self.os_pid

    @property
    def install_dir(self) -> str:
        return self.work_dir


DesktopTgInstance = DesktopTgProcess


@dataclass
class Profile:
    id: int
    name: str
    native_name: str = ""
    username: str = ""
    phone: str = ""
    folder: str | None = None
    proxy: dict[str, Any] | None = None
    proxy_str: str = ""
    color: str | None = None
    exe_path: str = ""
    work_dir: str = ""
    tdata_dir: str = ""
    source: str = ""
    desktop_running: bool = False
    tags: list[str] = field(default_factory=list)


def sessions_dir() -> Path:
    p = data_dir() / "sessions"
    p.mkdir(parents=True, exist_ok=True)
    return p


def session_path_for_pid(pid: int) -> Path:
    return sessions_dir() / f"tg_{int(pid)}.session"


def format_native_tg_display(first_name: str, last_name: str = "", username: str = "", phone: str = "", uid: int = 0) -> str:
    full = " ".join(x.strip() for x in (first_name or "", last_name or "") if x and x.strip()).strip()
    uname = (username or "").strip().lstrip("@")
    base = full or (f"+{phone.lstrip('+')}" if phone else (f"@{uname}" if uname else f"TG {uid}"))
    if uname and f"@{uname}" not in base:
        return f"{base} (@{uname})"
    return base


def _accounts_meta_file() -> Path:
    return data_dir() / "tg_accounts_meta.json"


def load_accounts_meta() -> dict[int, dict[str, Any]]:
    import json

    mf = _accounts_meta_file()
    if not mf.is_file():
        return {}
    try:
        raw = json.loads(mf.read_text(encoding="utf-8")) or {}
        out: dict[int, dict[str, Any]] = {}
        if isinstance(raw, dict):
            for k, v in raw.items():
                if str(k).lstrip("-").isdigit() and isinstance(v, dict):
                    out[int(k)] = dict(v)
        return out
    except Exception:
        return {}


def save_account_meta(pid: int, **fields: Any) -> None:
    import json

    cur = load_accounts_meta()
    entry = dict(cur.get(int(pid)) or {})
    for k, v in fields.items():
        if v is not None:
            entry[k] = v
    cur[int(pid)] = entry
    mf = _accounts_meta_file()
    mf.parent.mkdir(parents=True, exist_ok=True)
    mf.write_text(json.dumps({str(k): v for k, v in cur.items()}, ensure_ascii=False, indent=2), encoding="utf-8")


def remove_account_meta(pid: int) -> None:
    import json

    cur = load_accounts_meta()
    cur.pop(int(pid), None)
    mf = _accounts_meta_file()
    if mf.is_file():
        mf.write_text(json.dumps({str(k): v for k, v in cur.items()}, ensure_ascii=False, indent=2), encoding="utf-8")


def parse_proxy_spec(raw: str | None) -> dict[str, Any] | None:
    """Parse proxy string into a normalized dict:
    Supports:
      • socks5://user:pass@host:port  or  http://user:pass@host:port
      • host:port:user:pass  (defaults to socks5)
      • socks5:host:port:user:pass  or  http:host:port:user:pass
      • mtproto://secret@host:port  or  mtproto:host:port:secret
    """
    if not raw or not str(raw).strip():
        return None
    s = str(raw).strip()
    low = s.lower()

    if "://" in s:
        if low.startswith("mtproto://") and "@" not in s:
            rest = s[len("mtproto://"):].strip("/")
            mp = rest.split(":", 2)
            if len(mp) == 3 and mp[1].isdigit():
                return {"type": "mtproto", "scheme": "mtproto", "host": mp[0], "port": int(mp[1]), "secret": mp[2]}
        u = urlparse(s)
        scheme = (u.scheme or "socks5").lower()
        if scheme in ("socks5h", "socks"):
            scheme = "socks5"
        elif scheme == "https":
            scheme = "http"
        try:
            host = (u.hostname or "").strip()
            port = int(u.port or 0)
        except ValueError:
            return None
        if not host or port <= 0:
            return None
        user = unquote(u.username or "")
        pwd = unquote(u.password or "")
        if scheme == "mtproto":
            secret = user or pwd or (u.path.lstrip("/") if u.path else "")
            return {"type": "mtproto", "scheme": "mtproto", "host": host, "port": port, "secret": secret}
        return {"type": scheme, "scheme": scheme, "host": host, "port": port, "user": user, "username": user, "password": pwd}

    parts = s.split(":")
    if len(parts) == 5 and parts[0].lower() in ("socks5", "socks", "http", "https"):
        scheme = "http" if parts[0].lower().startswith("http") else "socks5"
        if parts[2].isdigit():
            return {"type": scheme, "scheme": scheme, "host": parts[1], "port": int(parts[2]), "user": parts[3], "username": parts[3], "password": parts[4]}
    if len(parts) == 4 and parts[0].lower() == "mtproto" and parts[2].isdigit():
        return {"type": "mtproto", "scheme": "mtproto", "host": parts[1], "port": int(parts[2]), "secret": parts[3]}
    if len(parts) == 4 and parts[1].isdigit():
        return {"type": "socks5", "scheme": "socks5", "host": parts[0], "port": int(parts[1]), "user": parts[2], "username": parts[2], "password": parts[3]}
    if len(parts) == 3 and parts[0].lower() in ("socks5", "http") and parts[2].isdigit():
        sc = parts[0].lower()
        return {"type": sc, "scheme": sc, "host": parts[1], "port": int(parts[2]), "user": "", "username": "", "password": ""}
    if len(parts) == 3 and parts[1].isdigit() and len(parts[2]) >= 16:
        return {"type": "mtproto", "scheme": "mtproto", "host": parts[0], "port": int(parts[1]), "secret": parts[2]}
    if len(parts) == 2 and parts[1].isdigit():
        return {"type": "socks5", "scheme": "socks5", "host": parts[0], "port": int(parts[1]), "user": "", "username": "", "password": ""}
    return None


def telethon_proxy_tuple(spec: dict[str, Any] | str | None) -> Any:
    """Convert normalized proxy dict (or raw string) to Telethon's `proxy=` argument."""
    d = parse_proxy_spec(spec) if isinstance(spec, str) else spec
    if not isinstance(d, dict) or not d.get("host") or not d.get("port"):
        return None
    ptype = str(d.get("type") or "socks5").lower()
    if ptype == "mtproto":
        return (str(d["host"]), int(d["port"]), str(d.get("secret") or ""))
    try:
        from python_socks import ProxyType
        pt = ProxyType.HTTP if ptype == "http" else ProxyType.SOCKS5
    except Exception:
        pt = 3 if ptype == "http" else 2
    user = str(d.get("user") or "") or None
    pwd = str(d.get("password") or "") or None
    return (pt, str(d["host"]), int(d["port"]), True, user, pwd)


def sanitize_proxy_info(proxy: dict[str, Any] | str | None) -> dict[str, Any] | None:
    """Return normalized proxy metadata dict without leaking password/secret."""
    d = parse_proxy_spec(proxy) if isinstance(proxy, str) else proxy
    if not isinstance(d, dict) or not d.get("host"):
        return None
    ptype = str(d.get("type") or d.get("scheme") or "socks5").lower()
    host = str(d["host"]).strip()
    port = int(d.get("port") or 0)
    has_auth = bool(d.get("user") or d.get("username") or d.get("password") or d.get("secret"))
    return {
        "type": ptype,
        "host": host,
        "port": port,
        "has_auth": has_auth,
        "name": str(d.get("name") or f"{ptype}://{host}:{port}"),
    }


def _enum_window_titles_by_pid() -> dict[int, str]:
    """Map Windows OS process ID -> main visible window title."""
    if sys.platform != "win32":
        return {}
    titles: dict[int, str] = {}
    try:
        user32 = ctypes.windll.user32
        WNDENUMPROC = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_void_p, ctypes.c_void_p)

        def _cb(hwnd, _lparam):
            if not user32.IsWindowVisible(hwnd):
                return True
            length = user32.GetWindowTextLengthW(hwnd)
            if length <= 0:
                return True
            buf = ctypes.create_unicode_buffer(length + 1)
            user32.GetWindowTextW(hwnd, buf, length + 1)
            title = buf.value.strip()
            if not title:
                return True
            pid_val = ctypes.c_ulong(0)
            user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid_val))
            if pid_val.value and pid_val.value not in titles:
                titles[int(pid_val.value)] = title
            return True

        user32.EnumWindows(WNDENUMPROC(_cb), 0)
    except Exception:
        pass
    return titles


def focus_desktop_window(os_pid: int = 0, exe_path: str = "") -> bool:
    """Bring a running Desktop Telegram window to the foreground on Windows."""
    if sys.platform != "win32":
        return False
    target_pids: set[int] = {int(os_pid)} if os_pid > 0 else set()
    if exe_path:
        norm_exe = os.path.normcase(os.path.abspath(exe_path))
        for proc in discover_running_desktop_telegrams():
            if os.path.normcase(os.path.abspath(proc.exe_path)) == norm_exe:
                target_pids.add(proc.os_pid)
    if not target_pids:
        return False
    found = False
    try:
        user32 = ctypes.windll.user32
        WNDENUMPROC = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_void_p, ctypes.c_void_p)

        def _cb(hwnd, _lparam):
            nonlocal found
            if not user32.IsWindowVisible(hwnd):
                return True
            pid_val = ctypes.c_ulong(0)
            user32.GetWindowThreadProcessId(hwnd, ctypes.byref(pid_val))
            if int(pid_val.value) in target_pids:
                SW_RESTORE = 9
                if user32.IsIconic(hwnd):
                    user32.ShowWindow(hwnd, SW_RESTORE)
                user32.SetForegroundWindow(hwnd)
                found = True
                return False
            return True

        user32.EnumWindows(WNDENUMPROC(_cb), 0)
    except Exception:
        return False
    return found


def discover_running_desktop_telegrams() -> list[DesktopTgProcess]:
    """Find all currently open Desktop Telegram processes on Windows (portable or installed)."""
    out: list[DesktopTgProcess] = []
    seen_dirs: set[str] = set()
    titles = _enum_window_titles_by_pid()

    if sys.platform == "win32":
        try:
            ps_cmd = (
                "Get-CimInstance Win32_Process | "
                "Where-Object { $_.ExecutablePath -and ($_.Name -match '^(?i)(telegram|ayugram|64gram|kotatogram|unigram).*\\.exe$' "
                "-or (Test-Path (Join-Path (Split-Path $_.ExecutablePath -Parent) 'tdata'))) } | "
                "ForEach-Object { \"$($_.ProcessId)|$($_.ExecutablePath)|$($_.CommandLine)\" }"
            )
            creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
            res = subprocess.run(
                ["powershell.exe", "-NoProfile", "-Command", ps_cmd],
                capture_output=True,
                text=True,
                timeout=8,
                creationflags=creationflags,
            )
            for line in (res.stdout or "").splitlines():
                parts = line.strip().split("|", 2)
                if len(parts) < 2 or not parts[0].isdigit():
                    continue
                os_pid = int(parts[0])
                exe_p = parts[1].strip()
                cmdline = parts[2].strip() if len(parts) > 2 else ""
                exe_dir = str(Path(exe_p).parent)
                work_dir = exe_dir
                m_wd = re.search(r'-workdir\s+(?:"([^"]+)"|(\S+))', cmdline, re.IGNORECASE)
                if m_wd:
                    wd_cand = (m_wd.group(1) or m_wd.group(2) or "").strip()
                    if wd_cand:
                        work_dir = wd_cand
                norm_wd = os.path.normcase(os.path.abspath(work_dir))
                if norm_wd in seen_dirs:
                    continue
                seen_dirs.add(norm_wd)
                folder_label = Path(work_dir).name or Path(exe_dir).name or Path(exe_p).stem
                out.append(
                    DesktopTgProcess(
                        os_pid=os_pid,
                        exe_path=exe_p,
                        work_dir=work_dir,
                        folder_label=folder_label,
                        window_title=titles.get(os_pid, ""),
                    )
                )
        except Exception as exc:
            logger.debug("discover_running_desktop_telegrams error: %s", exc)
    return out


def is_dolphin_port_open(*_a, **_kw) -> bool:
    return True


def is_dolphin_process_running(*_a, **_kw) -> bool:
    return True


class DolphinError(RuntimeError):
    pass


def ensure_autostart_registered(*_a, **_kw) -> bool:
    return False


def enable_arso_if_admin(*_a, **_kw) -> bool:
    return False


def get_windows_autologon_status(*_a, **_kw) -> dict[str, Any]:
    return {"enabled": False, "username": ""}


def configure_windows_autologon(*_a, **_kw) -> dict[str, Any]:
    return {"ok": False, "error": "disabled"}


def disable_windows_autologon(*_a, **_kw) -> dict[str, Any]:
    return {"ok": True}


class Dolphin:
    """Adapter listing linked & running Desktop Telegram profiles for compatibility with profiles/webapp."""

    def __init__(self, _token: str = "", session: Any = None, *, local_session: Any = None) -> None:
        self.token = _token
        self.session = session
        self.local_session = local_session

    async def login(self) -> None:
        return None

    async def __aenter__(self) -> "Dolphin":
        return self

    async def __aexit__(self, *_exc) -> None:
        return None

    async def list_profiles(self) -> list[Profile]:
        aliases = vault.get_profile_aliases()
        folders = vault.get_profile_folders()
        proxies = vault.get_profile_proxies()
        colors = vault.get_profile_colors()
        exe_paths = vault.get_profile_exe_paths()
        running = discover_running_desktop_telegrams()
        running_exes = {os.path.normcase(os.path.abspath(r.exe_path)) for r in running if r.exe_path}
        running_dirs = {os.path.normcase(os.path.abspath(r.work_dir)) for r in running if r.work_dir}

        meta_file = data_dir() / "tg_accounts_meta.json"
        meta_map: dict[str, dict] = {}
        if meta_file.is_file():
            try:
                import json
                meta_map = json.loads(meta_file.read_text(encoding="utf-8")) or {}
            except Exception:
                meta_map = {}

        out: list[Profile] = []
        seen_pids: set[int] = set()
        for sess_file in sorted(sessions_dir().glob("tg_*.session")):
            m = re.fullmatch(r"tg_(\d+)\.session", sess_file.name)
            if not m:
                continue
            pid = int(m.group(1))
            seen_pids.add(pid)
            m_info = meta_map.get(str(pid)) or {}
            native_nm = str(m_info.get("native_name") or f"TG {pid}").strip()
            uname = str(m_info.get("username") or "").strip()
            phone = str(m_info.get("phone") or "").strip()
            disp_native = f"{native_nm} (@{uname})" if uname and f"@{uname}" not in native_nm else native_nm
            alias = aliases.get(pid)
            eff_name = alias if alias else disp_native
            p_raw = proxies.get(pid) or str(m_info.get("proxy") or "")
            p_spec = parse_proxy_spec(p_raw)
            exe_p = exe_paths.get(pid) or str(m_info.get("exe_path") or "")
            work_d = str(m_info.get("work_dir") or "").strip()
            tdata_d = str(m_info.get("tdata_dir") or "").strip()
            src_kind = str(m_info.get("source") or "session").strip()
            is_run = False
            if work_d:
                is_run = os.path.normcase(os.path.abspath(work_d)) in running_dirs
            if not is_run and exe_p:
                norm_e = os.path.normcase(os.path.abspath(exe_p))
                norm_d = os.path.normcase(os.path.abspath(str(Path(exe_p).parent)))
                is_run = (norm_e in running_exes) or (norm_d in running_dirs)
            out.append(
                Profile(
                    id=pid,
                    name=eff_name,
                    native_name=disp_native,
                    username=uname,
                    phone=phone,
                    folder=folders.get(pid) or m_info.get("folder") or None,
                    proxy=p_spec,
                    proxy_str=p_raw,
                    color=colors.get(pid),
                    exe_path=exe_p,
                    work_dir=work_d,
                    tdata_dir=tdata_d,
                    source=src_kind,
                    desktop_running=is_run,
                    tags=vault.get_profile_tags(pid),
                )
            )
        return out
