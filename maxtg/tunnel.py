"""
Public HTTPS address for the mini app: a Cloudflare quick tunnel (no account needed) to the local server.

cloudflared runs detached from this program and its address is remembered, so a restart of the
program (max2tg_run.bat restarts it often) keeps the same https://<words>.trycloudflare.com address —
buttons already sent in Telegram keep working. A new address appears only when the tunnel itself is
gone (PC reboot, cloudflared crash); ``on_url`` is then called so the bot's menu button is updated.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import platform
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tarfile
import time
from collections.abc import Awaitable, Callable
from pathlib import Path

import aiohttp

from maxtg import net
from maxtg.paths import data_dir

logger = logging.getLogger(__name__)

IS_WIN = sys.platform == "win32"
URL_RE = re.compile(rb"https://[a-z0-9-]+\.trycloudflare\.com")
METRICS_RE = re.compile(rb"metrics server on ([0-9a-fA-F:.\[\]]+:\d+)")
STATE_DIR = data_dir()
STATE_FILE = STATE_DIR / "tunnel.json"
LOG_FILE = STATE_DIR / "cloudflared.log"
BIN_FILE = STATE_DIR / ("cloudflared.exe" if IS_WIN else "cloudflared")  # auto-downloaded here if not installed
DEFAULT_PORT = 47841
START_TIMEOUT = 60.0
CHECK_EVERY = 60.0
FAILS_BEFORE_RESTART = 3

# the instance id our server answers on /api/ping (handy for checking the tunnel by hand)
INSTANCE = secrets.token_hex(8)


def cloudflared_exe() -> str | None:
    found = shutil.which("cloudflared")
    if found:
        return found
    if BIN_FILE.is_file():  # downloaded by us on a previous run
        return str(BIN_FILE)
    if IS_WIN:
        for base in (os.environ.get("ProgramFiles(x86)"), os.environ.get("ProgramFiles")):
            if base and (Path(base) / "cloudflared" / "cloudflared.exe").is_file():
                return str(Path(base) / "cloudflared" / "cloudflared.exe")
    else:  # Homebrew (Intel and Apple Silicon) and common package locations
        for p in ("/opt/homebrew/bin/cloudflared", "/usr/local/bin/cloudflared", "/usr/bin/cloudflared"):
            if Path(p).is_file():
                return p
    return None


def _download_asset() -> tuple[str, bool]:
    """(url, is_tgz) of the cloudflared release asset for this OS and CPU. macOS ships a .tgz; the
    others ship a plain binary."""
    base = "https://github.com/cloudflare/cloudflared/releases/latest/download/"
    arm = platform.machine().lower() in ("arm64", "aarch64")
    if IS_WIN:
        return base + "cloudflared-windows-amd64.exe", False
    if sys.platform == "darwin":
        return base + f"cloudflared-darwin-{'arm64' if arm else 'amd64'}.tgz", True
    return base + f"cloudflared-linux-{'arm64' if arm else 'amd64'}", False


async def ensure_cloudflared(http: aiohttp.ClientSession) -> str | None:
    """Find cloudflared, or download it once (the server deploys itself — no manual install needed)."""
    exe = cloudflared_exe()
    if exe:
        return exe
    url, is_tgz = _download_asset()
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    logger.info("cloudflared не найден — скачиваю (один раз, ~30 МБ)…")
    tmp = BIN_FILE.with_suffix(".part")
    try:
        async with http.get(url, timeout=aiohttp.ClientTimeout(total=300)) as r:
            if r.status != 200:
                raise RuntimeError(f"HTTP {r.status}")
            data = await r.read()
        if is_tgz:  # the macOS asset is a tarball that holds the «cloudflared» binary
            with tarfile.open(fileobj=io.BytesIO(data)) as tar:
                member = next(m for m in tar.getmembers() if m.isfile() and Path(m.name).name == "cloudflared")
                data = tar.extractfile(member).read()  # type: ignore[union-attr]
        tmp.write_bytes(data)
        if not IS_WIN:
            tmp.chmod(0o755)
        tmp.replace(BIN_FILE)
        logger.info("cloudflared установлен: %s", BIN_FILE)
        return str(BIN_FILE)
    except Exception as exc:  # noqa: BLE001
        hint = "winget install Cloudflare.cloudflared" if IS_WIN else "brew install cloudflared"
        logger.warning("не удалось скачать cloudflared (%s). Можно поставить вручную: %s", exc, hint)
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        return None


def load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def save_state(state: dict) -> None:
    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
    except OSError:
        logger.debug("cannot save tunnel state", exc_info=True)


def preferred_port() -> int:
    """The local port the remembered tunnel points at (so it can be reused after a restart).
    Derives a deterministic per-datadir port when tunnel.json has none so co-hosted RDP workers do not collide."""
    saved = load_state().get("port")
    if saved:
        return int(saved)
    try:
        import hashlib
        key = os.path.normcase(str(STATE_DIR.resolve())).encode("utf-8")
        offset = int.from_bytes(hashlib.sha256(key).digest()[:2], "big") % 10000
        return 47000 + offset
    except Exception:
        return DEFAULT_PORT


class Tunnel:
    def __init__(self, port: int, on_url: Callable[[str], Awaitable[None]],
                 http: aiohttp.ClientSession | None = None,
                 local_http: aiohttp.ClientSession | None = None) -> None:
        self.port = port
        self.on_url = on_url
        self.http = http
        self.local_http = local_http
        self.url: str | None = None
        self.ready_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self.pending_notify_uids: set[int] = set()
        self.last_error: str = ""

    def wake(self) -> None:
        """Interrupt any retry backoff sleep immediately (e.g. when a user taps '🌐 Браузерная версия')."""
        self._wake_event.set()

    async def _sleep_or_wake(self, seconds: float) -> None:
        self._wake_event.clear()
        try:
            await asyncio.wait_for(self._wake_event.wait(), timeout=max(0.1, seconds))
        except asyncio.TimeoutError:
            pass
        finally:
            self._wake_event.clear()

    async def _safe_on_url(self, url: str | None) -> None:
        if not url:
            return
        self.ready_event.set()
        try:
            await self.on_url(url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Ошибка публикации адреса мини-приложения (%s): %s", url, exc)

    async def run(self) -> None:
        own_http = self.http is None
        own_local = self.local_http is None
        if own_http:
            self.http = net.session()
        if own_local:
            self.local_http = net.local_session()
        try:
            exe: str | None = None
            attempt_dl = 0
            while not exe:
                exe = await ensure_cloudflared(self.http)  # type: ignore[arg-type]
                if exe:
                    break
                attempt_dl += 1
                self.last_error = "cloudflared недоступен"
                logger.warning("cloudflared недоступен — повторная попытка через %d с", min(30, 5 * attempt_dl))
                await self._sleep_or_wake(min(30.0, 5.0 * attempt_dl))
            await self._loop(exe)
        finally:
            if own_http and self.http:
                await self.http.close()
            if own_local and self.local_http:
                await self.local_http.close()

    async def _loop(self, exe: str) -> None:
        state = load_state()
        if not state.get("metrics"):  # a tunnel started before the metrics address was remembered
            state["metrics"] = _metrics_from_log()
        if state.get("url") and state.get("port") == self.port and await self._alive(state, tries=5):
            save_state(state)
            self.url = state["url"]
            self.last_error = ""
            logger.info("Мини-приложение: прежний адрес снова работает — %s", self.url)
        else:
            attempt = 0
            while True:
                proto = "auto" if (attempt > 0 and attempt % 3 == 2) else "http2"
                try:
                    state = await self._start(exe, protocol=proto)
                    self.last_error = ""
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    attempt += 1
                    self.last_error = str(exc)
                    delay = min(15.0, 2.0 * min(attempt, 6))
                    logger.warning(
                        "Не удалось запустить туннель мини-приложения (попытка %d, proto=%s): %s — повтор через %.0f с",
                        attempt, proto, exc, delay,
                    )
                    await self._sleep_or_wake(delay)
        await self._safe_on_url(self.url)
        fails = 0
        while True:
            await self._sleep_or_wake(CHECK_EVERY)
            if await self._alive(state):
                fails = 0
                continue
            fails += 1
            if fails < FAILS_BEFORE_RESTART:
                continue
            logger.warning("Туннель мини-приложения не отвечает — запускаю новый (адрес сменится)")
            try:
                proto = "auto" if (fails > FAILS_BEFORE_RESTART and fails % 2 == 1) else "http2"
                state = await self._start(exe, protocol=proto)
                self.last_error = ""
                await self._safe_on_url(self.url)
                fails = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self.last_error = str(exc)
                logger.warning("Туннель мини-приложения: %s", exc)

    async def _alive(self, state: dict, tries: int = 1) -> bool:
        """Asks cloudflared itself (local /ready) — not the public name on startup: this PC's DNS may lag behind
        a fresh trycloudflare address for minutes while phones already open it.
        Once warmed up (>=120s), also detects stale Cloudflare quick-tunnel 502/530 edge errors or port collisions."""
        pid = state.get("pid")
        if not await asyncio.to_thread(_is_cloudflared, pid):
            return False
        lhttp = self.local_http or self.http
        metrics_addr = state.get("metrics")
        if metrics_addr:
            ready_ok = False
            for i in range(tries):
                try:
                    async with lhttp.get(f"http://{metrics_addr}/ready",  # type: ignore[union-attr]
                                         timeout=aiohttp.ClientTimeout(total=4)) as r:
                        if r.status == 200 and (await r.json(content_type=None)).get("readyConnections", 0) > 0:
                            ready_ok = True
                            break
                except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                    pass
                if i + 1 < tries:
                    await asyncio.sleep(1.5)
            if not ready_ok:
                return False

        pub_url = str(state.get("url") or "").rstrip("/")
        started_at = float(state.get("started_at") or 0.0)
        if tries == 1 and pub_url.startswith("https://") and (started_at <= 0.0 or (time.time() - started_at) >= 120.0):
            # Only judge public edge if our own local HTTP server is healthy on 127.0.0.1:self.port
            local_ok = False
            try:
                async with lhttp.get(  # type: ignore[union-attr]
                    f"http://127.0.0.1:{self.port}/api/ping",
                    timeout=aiohttp.ClientTimeout(total=3),
                ) as lr:
                    if lr.status == 200:
                        ltxt = (await lr.text()).strip()
                        local_ok = ltxt.startswith(INSTANCE)
            except Exception:
                local_ok = False

            if local_ok:
                try:
                    async with self.http.get(  # type: ignore[union-attr]
                        f"{pub_url}/api/ping",
                        timeout=aiohttp.ClientTimeout(total=6),
                    ) as pr:
                        if pr.status in (404, 502, 503, 504, 521, 522, 524, 530):
                            logger.warning("Публичный адрес туннеля %s отвечает HTTP %s при живом локальном сервере", pub_url, pr.status)
                            return False
                        if pr.status == 200:
                            ptxt = (await pr.text()).strip()
                            if ptxt and not ptxt.startswith(INSTANCE):
                                logger.warning("Публичный туннель %s ведёт на чужой экземпляр (%s != %s)", pub_url, ptxt[:16], INSTANCE)
                                return False
                except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
                    # Local DNS/ISP may not resolve trycloudflare.com — trust cloudflared /ready
                    pass
        return True

    async def _start(self, exe: str, protocol: str = "http2") -> dict:
        old_pid = load_state().get("pid")
        if old_pid:
            await asyncio.to_thread(_kill, old_pid)
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        # Clean up any old fallback cloudflared_*.log files lazily
        for old_lf in STATE_DIR.glob("cloudflared_*.log"):
            try:
                if (time.time() - old_lf.stat().st_mtime) > 3600:
                    old_lf.unlink(missing_ok=True)
            except OSError:
                pass
        # detach so cloudflared survives this program — a restart keeps the same public address
        extra: dict = {}
        if IS_WIN:
            extra["creationflags"] = (subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
                                      | subprocess.CREATE_NO_WINDOW)
        else:
            extra["start_new_session"] = True  # own session (setsid), not killed when the parent exits

        cmd = [exe, "tunnel", "--no-autoupdate", "--metrics", "127.0.0.1:0"]
        if protocol and protocol != "auto":
            cmd.extend(["--protocol", protocol])
        cmd.extend(["--url", f"http://127.0.0.1:{self.port}"])

        log_path = LOG_FILE
        try:
            log_fh = open(log_path, "wb")
        except OSError:
            log_path = STATE_DIR / f"cloudflared_{os.getpid()}_{int(time.time())}.log"
            log_fh = open(log_path, "wb")
        with log_fh as log:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log, close_fds=True, **extra)
        url = await self._wait_url(proc, log_path)
        state = {
            "pid": proc.pid,
            "port": self.port,
            "url": url,
            "metrics": _metrics_from_log(log_path),
            "protocol": protocol,
            "started_at": time.time(),
        }
        save_state(state)
        self.url = url
        self.ready_event.set()
        logger.info("Мини-приложение доступно: %s", url)
        return state  # published right away; the minute check below notices a tunnel that never connects

    @staticmethod
    async def _wait_url(proc: subprocess.Popen, log_path: Path | None = None) -> str:
        target_log = log_path or LOG_FILE
        loop = asyncio.get_running_loop()
        deadline = loop.time() + START_TIMEOUT
        url_seen_at: float | None = None
        while loop.time() < deadline:
            if proc.poll() is not None:
                tail = ""
                try:
                    tail = target_log.read_bytes()[-400:].decode("utf-8", errors="replace").strip()
                except OSError:
                    pass
                raise RuntimeError(f"cloudflared завершился (код {proc.returncode}): {tail or target_log}")
            try:
                log = target_log.read_bytes()
            except OSError:
                log = b""
            url = next((m.group(0) for m in URL_RE.finditer(log) if b"api.trycloudflare.com" not in m.group(0)), None)
            if url:
                if METRICS_RE.search(log):
                    return url.decode()
                if url_seen_at is None:
                    url_seen_at = loop.time()
                elif (loop.time() - url_seen_at) >= 3.0:
                    # Tunnel URL is already live even if cloudflared changed its metrics log line
                    return url.decode()
            await asyncio.sleep(0.4)
        await asyncio.to_thread(_kill, proc.pid)
        raise RuntimeError("cloudflared не выдал адрес за минуту")


def _metrics_from_log(log_path: Path | None = None) -> str | None:
    try:
        m = METRICS_RE.search((log_path or LOG_FILE).read_bytes())
    except OSError:
        return None
    val = m.group(1).decode() if m else None
    if val and val.startswith("[::1]:"):
        val = "127.0.0.1:" + val.split("]:", 1)[1]
    return val


def _is_cloudflared(pid: int | None) -> bool:
    """The remembered pid is still our cloudflared (pids get reused)."""
    if not pid:
        return False
    try:
        pid_int = int(pid)
    except (TypeError, ValueError):
        return False
    try:
        import psutil
        p = psutil.Process(pid_int)
        return p.is_running() and "cloudflared" in (p.name() or "").lower()
    except ImportError:
        pass
    except Exception:
        return False
    try:
        if IS_WIN:
            raw = subprocess.run(["tasklist", "/FI", f"PID eq {pid_int}", "/FO", "CSV", "/NH"],
                                 capture_output=True, timeout=8).stdout
        else:
            raw = subprocess.run(["ps", "-p", str(pid_int), "-o", "comm="],
                                 capture_output=True, timeout=8).stdout
    except (OSError, subprocess.SubprocessError):
        return False
    return b"cloudflared" in (raw or b"").lower()


def _kill(pid: int | None) -> None:
    """Stop a cloudflared we started earlier (checked by image name: the pid may have been reused)."""
    if not pid or not _is_cloudflared(pid):
        return
    try:
        if IS_WIN:
            subprocess.run(["taskkill", "/PID", str(int(pid)), "/F"], capture_output=True, timeout=10)
        else:
            os.kill(int(pid), signal.SIGTERM)
    except (OSError, subprocess.SubprocessError, ValueError, ProcessLookupError):
        pass
