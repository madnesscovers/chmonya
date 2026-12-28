"""
Self-update from GitHub Releases.

The built ``MAX-Telegram.exe`` compares its baked-in version (maxtg/version.py) with the latest release of
the configured public repo (vault UPDATE_REPO, e.g. «myname/max-tg-releases»). If a newer one exists it
downloads the new exe next to the current one, then a tiny .bat closes every running copy (GUI + bot),
swaps the file and relaunches the bot. Publishing new releases is done on the dev machine with
``python max2tg.py publish`` (see maxtg/publish.py). The repo is public, so the server downloads the asset
with a plain HTTPS GET — no token on the server.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import aiohttp

from maxtg import net, vault
from maxtg.version import VERSION

logger = logging.getLogger(__name__)

ASSET_NAME = "TG-Desktop.zip"   # onedir build, zipped (exe + _internal); updates extract next to the exe
PATCH_ASSET_NAME = "TG-Desktop-Patch.zip"  # fast differential patch for existing installs
_TIMEOUT = aiohttp.ClientTimeout(total=12)
_PROBE_TIMEOUT = aiohttp.ClientTimeout(total=8)
_DL_TIMEOUT = aiohttp.ClientTimeout(total=900, connect=20, sock_read=45)

_RAW_RELEASE_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_RAW_RELEASE_CACHE_TTL = 20.0

# Configure your dedicated public releases repo via GUI / `python tg2tg.py update-repo owner/repo` (stored in vault UPDATE_REPO).
DEFAULT_REPO = "madnesscovers/chmonya"


def repo() -> str:
    return (vault.get(vault.UPDATE_REPO) or os.environ.get("GITHUB_REPO") or DEFAULT_REPO or "").strip().strip("/")


def is_frozen() -> bool:
    return bool(getattr(sys, "frozen", False))


def exe_path() -> Path:
    return Path(sys.executable)


def is_patch_eligible() -> bool:
    """True if this installation already has its onedir _internal runtime so it can use the fast patch."""
    if not is_frozen():
        return False
    try:
        internal = exe_path().parent / "_internal"
        return (
            ((internal / "imageio_ffmpeg").is_dir() and (internal / "speech_recognition").is_dir())
            or (internal / "torch").is_dir()
            or (internal / "base_library.zip").is_file()
        )
    except Exception:
        return False


def _ver(v: str) -> tuple[int, ...]:
    return tuple(int(x) for x in re.findall(r"\d+", v or "0")[:3]) or (0,)


def is_newer(latest: str, current: str | None = None) -> bool:
    if current is None:
        from maxtg import version as _ver_mod
        rev = getattr(_ver_mod, "BUILD_REV", 0) or 0
        current = f"{_ver_mod.VERSION}.{rev}" if rev else _ver_mod.VERSION
    a, b = _ver(latest), _ver(current)
    a += (0,) * (3 - len(a))
    b += (0,) * (3 - len(b))
    return a > b


def format_notes_html(notes: str) -> str:
    """Convert release notes markdown (bold, code, headers, italic) into safe Telegram HTML."""
    if not notes:
        return ""
    import html
    s = html.escape(notes)

    # Protect code blocks and inline code with placeholders so nested tags don't collide
    code_blocks: list[str] = []
    def _save_pre(m):
        code_blocks.append(f"<pre>{m.group(1)}</pre>")
        return f"\x00PRE{len(code_blocks)-1}\x00"

    s = re.sub(r"```(?:[a-zA-Z0-9_-]+)?\n?(.*?)```", _save_pre, s, flags=re.DOTALL)

    inline_codes: list[str] = []
    def _save_code(m):
        inline_codes.append(f"<code>{m.group(1)}</code>")
        return f"\x00CODE{len(inline_codes)-1}\x00"

    s = re.sub(r"`([^`\n]+)`", _save_code, s)
    s = re.sub(r"\*\*([^\*\n]+?)\*\*", r"<b>\1</b>", s)
    s = re.sub(r"^#{1,6}\s*(.+)$", r"<b>\1</b>", s, flags=re.MULTILINE)
    s = re.sub(r"(?<![*\w])\*([^*\n]+?)\*(?![*\w])", r"<i>\1</i>", s)
    s = re.sub(r"(?<![_\w])_([^_\n]+?)_(?![_\w])", r"<i>\1</i>", s)

    for i, c in enumerate(inline_codes):
        s = s.replace(f"\x00CODE{i}\x00", c)
    for i, b in enumerate(code_blocks):
        s = s.replace(f"\x00PRE{i}\x00", b)

    return s


async def _probe_release_asset(session: Any, dl_url: str) -> bool:
    try:
        async with session.get(
            dl_url,
            headers={"User-Agent": "max2tg-updater", "Range": "bytes=0-0"},
            allow_redirects=False,
            timeout=_PROBE_TIMEOUT,
        ) as resp:
            return int(getattr(resp, "status", 0) or 0) in (200, 206, 301, 302, 303, 307, 308)
    except Exception:
        return False


async def _fetch_latest_release_via_redirect(session: Any, r: str) -> dict[str, Any] | None:
    """Rate-limit-proof fallback when api.github.com returns 403/429 or times out:
    resolves `https://github.com/{repo}/releases/latest` -> `/releases/tag/vX.Y-Z` and probes public asset URLs."""
    latest_web = f"https://github.com/{r}/releases/latest"
    tag = ""
    try:
        async with session.get(
            latest_web,
            headers={"User-Agent": "max2tg-updater"},
            allow_redirects=False,
            timeout=_PROBE_TIMEOUT,
        ) as resp:
            hdrs = getattr(resp, "headers", None) or {}
            loc = str(hdrs.get("Location") or hdrs.get("location") or getattr(resp, "url", "") or "")
            m = re.search(r"/releases/tag/([^/?#]+)", loc)
            if m:
                tag = urllib.parse.unquote(m.group(1)).strip()
    except Exception as exc:
        logger.debug("проверка обновления через github.com redirect не удалась: %s", exc)
        return None

    if not tag:
        return None

    cand_names = [PATCH_ASSET_NAME, ASSET_NAME]
    cand_urls = [f"https://github.com/{r}/releases/download/{tag}/{nm}" for nm in cand_names]
    checks = await asyncio.gather(*(_probe_release_asset(session, u) for u in cand_urls), return_exceptions=True)
    assets_list: list[dict[str, Any]] = []
    for nm, u, ok in zip(cand_names, cand_urls, checks):
        if ok is True:
            assets_list.append({"name": nm, "browser_download_url": u, "url": "", "size": 0})
    if not assets_list:
        return None
    return {"tag_name": tag, "body": "", "assets": assets_list}


def invalidate_release_cache() -> None:
    _RAW_RELEASE_CACHE.clear()


async def latest_release(*, force: bool = False) -> dict | None:
    """{'version', 'url', 'notes', 'is_patch'} of the newest release, or None (not configured / offline / no asset)."""
    r = repo()
    if not r:
        return None
    use_cache = not force and ("pytest" not in sys.modules)
    now_mono = time.monotonic()
    data: dict[str, Any] | None = None
    if use_cache:
        cached = _RAW_RELEASE_CACHE.get(r)
        if cached and (now_mono - cached[0]) < _RAW_RELEASE_CACHE_TTL:
            data = cached[1]

    if data is None:
        url = f"https://api.github.com/repos/{r}/releases/latest"
        session = net.session()
        try:
            try:
                async with session.get(
                    url,
                    headers={"Accept": "application/vnd.github+json", "User-Agent": "max2tg-updater"},
                    timeout=_TIMEOUT,
                ) as resp:
                    if resp.status == 200:
                        cand = await resp.json()
                        if isinstance(cand, dict):
                            data = cand
                    else:
                        logger.debug("api.github.com/releases/latest status=%s, пробуем redirect fallback", resp.status)
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                logger.debug("проверка обновления через API не удалась (%s), пробуем redirect fallback", exc)

            if data is None:
                data = await _fetch_latest_release_via_redirect(session, r)
        finally:
            await session.close()

        if not isinstance(data, dict):
            return None
        if use_cache and data.get("tag_name"):
            _RAW_RELEASE_CACHE[r] = (time.monotonic(), data)

    assets = {a.get("name"): a for a in data.get("assets", []) if isinstance(a, dict) and a.get("name")}
    chosen_asset = None
    is_patch = False
    if is_patch_eligible() and PATCH_ASSET_NAME in assets:
        chosen_asset = assets[PATCH_ASSET_NAME]
        is_patch = True
    elif ASSET_NAME in assets:
        chosen_asset = assets[ASSET_NAME]

    if not chosen_asset:
        return None
    out: dict[str, Any] = {
        "version": (data.get("tag_name") or "").lstrip("vV"),
        "url": chosen_asset["browser_download_url"],
        "api_url": chosen_asset.get("url") or "",
        "notes": (data.get("body") or "").strip(),
        "is_patch": is_patch,
        "asset_name": chosen_asset.get("name") or ASSET_NAME,
        "size": chosen_asset.get("size") or 0,
    }
    if PATCH_ASSET_NAME in assets and assets[PATCH_ASSET_NAME].get("browser_download_url"):
        out["patch_url"] = assets[PATCH_ASSET_NAME]["browser_download_url"]
    if ASSET_NAME in assets and assets[ASSET_NAME].get("browser_download_url"):
        out["full_url"] = assets[ASSET_NAME]["browser_download_url"]
    return out


async def check() -> dict | None:
    """The release info if a NEWER version is available (and we are a built exe), else None."""
    if not is_frozen():
        return None
    rel = await latest_release()
    if rel and rel.get("version") and is_newer(rel["version"]):
        return rel
    return None


def _download_urllib_sync(url: str) -> bytes:
    import urllib.request
    req = urllib.request.Request(url, headers={"User-Agent": "max2tg-updater", "Accept": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=900) as resp:  # noqa: S310
        return resp.read()


async def _download(url: str, on_progress: Any = None, api_url: str = "") -> bytes:
    import asyncio
    session = net.session(max_line_size=65536, max_field_size=65536)
    try:
        async with session.get(url, timeout=_DL_TIMEOUT, headers={"User-Agent": "max2tg-updater"}) as resp:
            resp.raise_for_status()
            total = resp.content_length or 0
            chunks = []
            downloaded = 0
            async for chunk in resp.content.iter_chunked(2 * 1024 * 1024):
                chunks.append(chunk)
                downloaded += len(chunk)
                if on_progress:
                    try:
                        res = on_progress(downloaded, total)
                        if asyncio.iscoroutine(res):
                            await res
                    except Exception:
                        pass
            return b"".join(chunks)
    except aiohttp.ClientError as exc:
        logger.warning("aiohttp download failed (%s), falling back to urllib/api_url", exc)
        fallback_url = api_url or url
        return await asyncio.to_thread(_download_urllib_sync, fallback_url)
    finally:
        await session.close()


def _collect_same_install_pids(exe: Path) -> list[int]:
    """Return [os.getpid(), ...] plus any co-located processes (e.g. parent GUI + worker) running the exact same
    executable in the same user session. Never includes sister installations in other folders, other Windows RDP
    sessions, or cloudflared.exe."""
    curr_pid = os.getpid()
    pids: list[int] = [curr_pid]
    if "python" in exe.name.lower():
        return pids
    try:
        import psutil
    except ImportError:
        return pids

    try:
        target_exe = str(exe.resolve()).lower()
    except Exception:
        target_exe = str(exe).lower()

    my_user = ""
    try:
        me = psutil.Process(curr_pid)
        if callable(getattr(me, "username", None)):
            my_user = (me.username() or "").lower()
    except Exception:
        my_user = ""

    target_name = exe.name.lower()
    try:
        for p in psutil.process_iter(["pid", "name", "cmdline"]):
            try:
                cand_pid = int(p.pid)
                if cand_pid <= 4 or cand_pid in pids:
                    continue
                pname = str((p.info or {}).get("name") or "").lower()
                if pname and pname != target_name:
                    continue
                if my_user and callable(getattr(p, "username", None)):
                    try:
                        p_user = (p.username() or "").lower()
                    except Exception:
                        p_user = ""
                    if p_user and p_user != my_user:
                        continue
                p_exe = ""
                if callable(getattr(p, "exe", None)):
                    try:
                        p_exe = str(Path(p.exe()).resolve()).lower()
                    except Exception:
                        p_exe = ""
                if not p_exe:
                    cmdline = (p.info or {}).get("cmdline") or []
                    if cmdline and ("\\" in str(cmdline[0]) or "/" in str(cmdline[0])):
                        try:
                            p_exe = str(Path(cmdline[0]).resolve()).lower()
                        except Exception:
                            p_exe = ""
                if p_exe and p_exe == target_exe:
                    pids.append(cand_pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
    except Exception:
        pass
    return pids


def _write_dir_relauncher(staging: Path, relaunch: list[str]) -> Path:
    """onedir update: kill co-located PIDs of this exact installation (worker + GUI), then mirror the freshly-extracted
    files over the install folder next to the exe (robocopy /E on _internal + retry copy on exe), then relaunch.
    Full paths throughout — a detached cmd's working directory is not guaranteed. Sister workers in other folders or
    other RDP sessions and detached cloudflared.exe processes are never touched."""
    from maxtg.paths import data_dir
    exe = exe_path()
    install, exe_full, stg = str(exe.parent), str(exe), str(staging)
    args = " ".join(f'"{a}"' for a in relaunch)
    bat = data_dir() / "tg2tg_update.bat"  # kept OUTSIDE the install dir so the copy can't disturb the running script
    pids = _collect_same_install_pids(exe)
    kill_block = "\r\n".join(f"taskkill /F /PID {p} >nul 2>&1" for p in pids)
    bat.write_text(
        "@echo off\r\n"
        f'cd /d "{install}"\r\n'
        f"{kill_block}\r\n"
        "ping -n 4 127.0.0.1 >nul\r\n"
        f"{kill_block}\r\n"
        f'robocopy "{stg}\\_internal" "{install}\\_internal" /E /NFL /NDL /NJH /NJS /NP /R:10 /W:1 >nul\r\n'
        f'robocopy "{stg}" "{install}" "{exe.name}" /NFL /NDL /NJH /NJS /NP /R:10 /W:1 >nul\r\n'
        'set "_tries=0"\r\n'
        ":copy_exe\r\n"
        f'copy /y "{stg}\\{exe.name}" "{exe_full}" >nul 2>&1\r\n'
        "if errorlevel 1 if %_tries% LSS 8 (\r\n"
        "  set /a _tries+=1\r\n"
        "  ping -n 2 127.0.0.1 >nul\r\n"
        "  goto copy_exe\r\n"
        ")\r\n"
        "set TG2TG_UPDATED=1\r\n"
        f'start "" "{exe_full}" {args}\r\n'
        f'rmdir /s /q "{stg}" >nul 2>&1\r\n'
        'del "%~f0"\r\n',
        encoding="ascii", errors="ignore")
    return bat


def _spawn_detached_bat(bat: Path) -> None:
    # CREATE_NO_WINDOW hides the cmd window; CREATE_NEW_PROCESS_GROUP detaches it so it survives when we are killed.
    # (DETACHED_PROCESS must NOT be combined with CREATE_NO_WINDOW — together Windows ignores them and a visible
    # console pops up, which is what showed the ping output.)
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    startupinfo = None
    if hasattr(subprocess, "STARTUPINFO"):
        startupinfo = subprocess.STARTUPINFO()
        startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW  # SW_HIDE — belt and suspenders
    subprocess.Popen(["cmd", "/c", str(bat)], cwd=str(exe_path().parent), close_fds=True,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     creationflags=flags, startupinfo=startupinfo)


def _extract_zip_sync(data: bytes, staging: Path) -> None:
    import io
    import zipfile
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        z.extractall(staging)


def apply_update(data: bytes, relaunch: list[str], on_status: Any = None) -> None:
    """Extract the onedir zip to a staging folder, then launch the detached mirror-and-relaunch script."""
    import shutil
    from maxtg.paths import data_dir
    staging = data_dir() / "update_staging"
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True, exist_ok=True)
    _extract_zip_sync(data, staging)
    exe_name = exe_path().name
    if not (staging / exe_name).is_file():  # tolerate a single top-level folder inside the zip
        subs = [d for d in staging.iterdir() if d.is_dir()]
        if len(subs) == 1 and (subs[0] / exe_name).is_file():
            staging = subs[0]
        elif exe_name.lower().replace("_", "-").startswith("max-joiner") and (staging / "MAX-Joiner.exe").is_file():
            (staging / "MAX-Joiner.exe").replace(staging / exe_name)
        else:
            raise RuntimeError(f"в обновлении нет {exe_name}")
    if not (staging / "_internal").is_dir():
        raise RuntimeError("в обновлении нет папки _internal")
    if on_status:
        try:
            res = on_status("🔄 Перезапуск приложения и замена файлов…")
            if asyncio.iscoroutine(res):
                # if inside event loop, schedule it
                try:
                    asyncio.create_task(res)
                except RuntimeError:
                    pass
        except Exception:
            pass
    _spawn_detached_bat(_write_dir_relauncher(staging, relaunch))


async def apply_update_async(data: bytes, relaunch: list[str], on_status: Any = None) -> None:
    """Async variant: extract zip in worker thread to prevent event loop stalls."""
    import shutil
    from maxtg.paths import data_dir
    staging = data_dir() / "update_staging"
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(_extract_zip_sync, data, staging)
    exe_name = exe_path().name
    if not (staging / exe_name).is_file():
        subs = [d for d in staging.iterdir() if d.is_dir()]
        if len(subs) == 1 and (subs[0] / exe_name).is_file():
            staging = subs[0]
        elif exe_name.lower().replace("_", "-").startswith("max-joiner") and (staging / "MAX-Joiner.exe").is_file():
            (staging / "MAX-Joiner.exe").replace(staging / exe_name)
        else:
            raise RuntimeError(f"в обновлении нет {exe_name}")
    if not (staging / "_internal").is_dir():
        raise RuntimeError("в обновлении нет папки _internal")
    if on_status:
        try:
            res = on_status("🔄 Перезапуск приложения и замена файлов…")
            if asyncio.iscoroutine(res):
                await res
        except Exception:
            pass
    _spawn_detached_bat(_write_dir_relauncher(staging, relaunch))


def _write_restarter(relaunch: list[str]) -> Path:
    """Kill co-located processes of THIS installation and relaunch the SAME exe (no swap, no temp deletion).
    Used to restart after a restore so the stores reload without disturbing sister workers on the same host."""
    from maxtg.paths import data_dir
    exe = exe_path()
    bat = data_dir() / "tg2tg_restart.bat"
    args = " ".join(f'"{a}"' for a in relaunch)
    pids = _collect_same_install_pids(exe)
    kill_block = "\r\n".join(f"taskkill /F /PID {p} >nul 2>&1" for p in pids)
    bat.write_text(
        "@echo off\r\n"
        f'cd /d "{exe.parent}"\r\n'
        f"{kill_block}\r\n"
        "ping -n 4 127.0.0.1 >nul\r\n"
        f"{kill_block}\r\n"
        "set TG2TG_UPDATED=1\r\n"
        f'start "" "{exe}" {args}\r\n'
        'del "%~f0"\r\n',
        encoding="ascii", errors="ignore")
    return bat


def restart_clean(relaunch: list[str]) -> None:
    """Kill every copy and relaunch the SAME exe. This process is killed by the script."""
    _spawn_detached_bat(_write_restarter(relaunch))


class UpdateState:
    running: bool = False
    version: str = ""
    stage: str = "idle"  # idle | downloading | applying | restarting | error
    downloaded: int = 0
    total: int = 0
    percent: int = 0
    error: str = ""
    is_patch: bool = False

_STATUS = UpdateState()


def get_status() -> dict:
    return {
        "running": _STATUS.running,
        "version": _STATUS.version,
        "stage": _STATUS.stage,
        "downloaded": _STATUS.downloaded,
        "total": _STATUS.total,
        "percent": _STATUS.percent,
        "error": _STATUS.error,
        "is_patch": _STATUS.is_patch,
    }


def clear_recently_tried() -> None:
    """Reset the cooldown marker so a user-initiated update always proceeds immediately."""
    from maxtg.paths import data_dir
    try:
        marker = data_dir() / "update_attempt.json"
        if marker.exists():
            marker.unlink()
    except Exception:
        pass


def _recently_tried(version: str) -> bool:
    """True if we already launched an update to this version in the last 1 min — guards against a respawn loop
    (a swap that doesn't «stick» would otherwise make every relaunch try to update again, forever)."""
    import json
    import time
    from maxtg.paths import data_dir
    marker = data_dir() / "update_attempt.json"
    try:
        prev = json.loads(marker.read_text(encoding="utf-8")) if marker.exists() else {}
    except Exception:  # noqa: BLE001
        prev = {}
    if prev.get("version") == version and 0 <= time.time() - prev.get("t", 0) < 60:
        return True
    try:
        marker.write_text(json.dumps({"version": version, "t": time.time()}), encoding="utf-8")
    except Exception:  # noqa: BLE001
        pass
    return False


async def download_and_apply(rel: dict, relaunch: list[str],
                             on_progress: Any = None,
                             on_status: Any = None) -> None:
    """Download the release's exe and trigger the swap+relaunch (this process is killed by the script)."""
    global _STATUS
    if _STATUS.running:
        logger.info("[Updater] Обновление уже выполняется в фоне (%s)", _STATUS.version)
        return

    ver = str(rel.get("version") or "")
    if _recently_tried(ver):
        logger.warning("обновление до %s уже запускалось недавно — пропускаю, чтобы не зациклиться", ver)
        raise RuntimeError(f"Обновление до {ver} уже запускалось недавно. Подождите минуту.")

    _STATUS.running = True
    _STATUS.version = ver
    _STATUS.stage = "downloading"
    _STATUS.downloaded = 0
    _STATUS.total = int(rel.get("size") or 0)
    _STATUS.percent = 0
    _STATUS.error = ""
    _STATUS.is_patch = bool(rel.get("is_patch"))

    async def _progress_cb(cur: int, tot: int) -> None:
        _STATUS.downloaded = cur
        if tot > 0:
            _STATUS.total = tot
            _STATUS.percent = min(100, int(cur * 100 / tot))
        if on_progress:
            try:
                res = on_progress(cur, tot)
                if asyncio.iscoroutine(res):
                    await res
            except Exception:
                pass

    try:
        if on_status:
            try:
                res = on_status("⬇️ Скачивание архива обновления…")
                if asyncio.iscoroutine(res):
                    await res
            except Exception:
                pass
        logger.info("[Updater] Скачивание обновления %s (%s)...", ver, rel.get("asset_name"))
        dl_url = str(rel["url"])
        alt_full_url = str(rel.get("full_url") or "")
        try:
            try:
                data = await _download(dl_url, on_progress=_progress_cb, api_url=str(rel.get("api_url") or ""))
            except TypeError:
                data = await _download(dl_url)
        except Exception as dl_exc:
            if alt_full_url and alt_full_url != dl_url:
                logger.warning("[Updater] Скачивание %s не удалось (%s), пробуем полный архив %s", dl_url, dl_exc, alt_full_url)
                _STATUS.is_patch = False
                try:
                    data = await _download(alt_full_url, on_progress=_progress_cb)
                except TypeError:
                    data = await _download(alt_full_url)
            else:
                raise
        if len(data) < 1_000_000 or data[:2] != b"PK":  # sanity: the onedir asset is a .zip (starts with 'PK')
            raise RuntimeError("скачанный файл не похож на обновление (не zip)")
        _STATUS.stage = "applying"
        if on_status:
            try:
                mb = len(data) // 1024 // 1024
                res = on_status(f"📦 Распаковка обновления ({mb} МБ)…")
                if asyncio.iscoroutine(res):
                    await res
            except Exception:
                pass
        _STATUS.stage = "restarting"
        logger.info("[Updater] Применение обновления %s...", ver)
        await apply_update_async(data, relaunch, on_status=on_status)
    except Exception as exc:
        _STATUS.running = False
        _STATUS.stage = "error"
        _STATUS.error = str(exc)
        logger.exception("[Updater] Ошибка обновления: %s", exc)
        raise
