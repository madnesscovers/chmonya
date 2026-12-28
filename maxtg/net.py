"""
aiohttp sessions with robust TLS, so HTTPS works on the widest range of machines:

* `truststore` (preferred) verifies against the **operating system** trust store — this covers
  corporate/antivirus roots that do SSL inspection on Windows, and works on a fresh macOS Python too;
* `certifi` is the fallback when truststore is unavailable;
* `trust_env=True` lets a system HTTP(S)_PROXY be used.

This fixes «Cannot connect to host …:443 ssl:…» on machines where Python's own certificate store is
empty (fresh macOS) or where an antivirus/proxy replaces the server certificate (corporate Windows).
"""

from __future__ import annotations

import logging
import os
import socket
import ssl
import urllib.parse
import urllib.request

import aiohttp

logger = logging.getLogger(__name__)

_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")


def _ensure_loopback_no_proxy() -> None:
    """Ensure aiohttp/urllib never route 127.0.0.1 / localhost (Dolphin API & CDP) through an HTTP proxy."""
    for env_key in ("NO_PROXY", "no_proxy"):
        existing = os.environ.get(env_key, "")
        parts = [p.strip() for p in existing.split(",") if p.strip()]
        changed = False
        for host in _LOOPBACK_HOSTS:
            if host not in parts:
                parts.append(host)
                changed = True
        if changed:
            os.environ[env_key] = ",".join(parts)


_ensure_loopback_no_proxy()


def _system_proxy_usable() -> bool:
    """Return False if OS/env HTTP(S) proxy points to a local port (e.g. v2rayN/Hiddify/Nekoray/Clash)
    that is currently closed after a server reboot — preventing ClientProxyConnectionError blackholes."""
    try:
        proxies = urllib.request.getproxies()
    except Exception:  # noqa: BLE001
        return True
    if not proxies:
        return True
    for scheme in ("https", "http", "all"):
        raw = (proxies.get(scheme) or "").strip()
        if not raw:
            continue
        url = raw if "://" in raw else f"http://{raw}"
        try:
            parsed = urllib.parse.urlparse(url)
            host = (parsed.hostname or "").strip().lower()
            port = parsed.port
        except Exception:  # noqa: BLE001
            continue
        if host in ("127.0.0.1", "localhost", "::1") and port:
            probe_host = "::1" if host == "::1" else "127.0.0.1"
            try:
                with socket.create_connection((probe_host, int(port)), timeout=0.25):
                    return True
            except OSError:
                logger.warning(
                    "[NET] Системный прокси %s:%s сейчас не отвечает (VPN выключен после перезагрузки) — работаю напрямую без прокси",
                    host,
                    port,
                )
                return False
    return True

_orig_create_default_context = ssl.create_default_context


def _safe_create_default_context(
    purpose: ssl.Purpose = ssl.Purpose.SERVER_AUTH,
    *,
    cafile: str | None = None,
    capath: str | None = None,
    cadata: str | bytes | None = None,
) -> ssl.SSLContext:
    if cafile and not os.path.exists(cafile):
        cafile = None
    try:
        return _orig_create_default_context(purpose, cafile=cafile, capath=capath, cadata=cadata)
    except FileNotFoundError:
        try:
            import truststore
            return truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        except Exception:  # noqa: BLE001
            return _orig_create_default_context(purpose)


ssl.create_default_context = _safe_create_default_context  # type: ignore[assignment]


def ssl_context() -> ssl.SSLContext | None:
    try:
        import truststore
        return truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # uses the OS trust store
    except Exception:  # noqa: BLE001
        pass
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:  # noqa: BLE001 — fall back to Python's default store
        return None


def session(**kwargs) -> aiohttp.ClientSession:
    """Like aiohttp.ClientSession(), but with OS/certifi TLS and smart system proxy support. Call inside a loop."""
    _ensure_loopback_no_proxy()
    if "trust_env" not in kwargs:
        kwargs["trust_env"] = _system_proxy_usable()
    kwargs.setdefault("max_line_size", 65536)
    kwargs.setdefault("max_field_size", 65536)
    ctx = ssl_context()
    if ctx is not None and "connector" not in kwargs:
        kwargs["connector"] = aiohttp.TCPConnector(ssl=ctx)
    return aiohttp.ClientSession(**kwargs)


def local_session(**kwargs) -> aiohttp.ClientSession:
    """Loopback-only aiohttp session (trust_env=False) for Dolphin Local API and Chrome CDP on 127.0.0.1."""
    kwargs["trust_env"] = False
    kwargs.setdefault("max_line_size", 65536)
    kwargs.setdefault("max_field_size", 65536)
    return aiohttp.ClientSession(**kwargs)
