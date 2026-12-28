"""No-op OwnPoster stub for TG-Desktop (Poster disabled by design)."""

from __future__ import annotations

import datetime as _dt
from typing import Any

MSK_TZ = _dt.timezone(_dt.timedelta(hours=3))


def now_msk() -> _dt.datetime:
    return _dt.datetime.now(MSK_TZ)


def is_bot_profile_name(_name: str | None) -> bool:
    return False


def get_poster_instance_id() -> str:
    return "tg-desktop"


def get_active_poster_engine() -> None:
    return None


def encode_bytes_tree(obj: Any) -> Any:
    return obj


def decode_bytes_tree(obj: Any) -> Any:
    return obj


async def upload_unique_media_to_tab(*_a, **_kw) -> list[dict]:
    return []


class OwnPosterStore:
    def __init__(self, *_a, **_kw) -> None:
        pass


class OwnPosterEngine:
    def __init__(self, *_a, **_kw) -> None:
        pass
