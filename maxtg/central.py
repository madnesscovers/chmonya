"""No-op Central Hub stub for TG-Desktop (Central Bot & crash alerts disabled by design)."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlparse


class CentralStore:
    def __init__(self, *_a, **_kw) -> None:
        pass

    def list_workers(self) -> list[dict[str, Any]]:
        return []


def extract_base_origin(url: str | None) -> str:
    if not url:
        return ""
    p = urlparse(str(url))
    return f"{p.scheme}://{p.netloc}" if p.scheme and p.netloc else ""


def discover_central_hub_url(*_a, **_kw) -> str:
    return ""


def resolve_local_server_scope(*_a, **_kw) -> tuple[str, list[str]]:
    return ("TG-Desktop", [])


def _refresh_stale_max_folders(*_a, **_kw) -> None:
    return None


def build_worker_snapshot(*_a, **_kw) -> dict[str, Any]:
    return {}


async def sync_local_hub_worker(*_a, **_kw) -> None:
    return None


def get_or_open_central_archive(*_a, **_kw) -> Any:
    return None


def release_central_coordinator_sync(*_a, **_kw) -> None:
    return None


async def send_telegram_direct(*_a, **_kw) -> bool:
    return False


def format_crash_alert(*_a, **_kw) -> str:
    return ""


def format_proxy_alert(*_a, **_kw) -> str:
    return ""


def should_suppress_duplicate_crash(*_a, **_kw) -> bool:
    return True


def should_suppress_duplicate_proxy_alert(*_a, **_kw) -> bool:
    return True


def format_poster_link_target_html(*_a, **_kw) -> str:
    return ""


def resolve_poster_actor_label(*_a, **_kw) -> str:
    return ""


async def notify_central_poster_links(*_a, **_kw) -> None:
    return None
