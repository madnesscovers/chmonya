"""
Sending like a person does: MAX shows «печатает…» / «записывает голосовое…» / «записывает видео…»
for a few seconds before the message appears, instead of it popping up instantly.

The indicator is the web client's own request (opcode 65, {"chatId", "type"}), repeated while the pause
lasts. The pause runs in parallel with the upload, so a slow upload does not add to it.
"""

from __future__ import annotations

import random

# MAX's own activity types (taken from web.max.ru)
TEXT = "TEXT"
AUDIO = "AUDIO"          # «записывает голосовое»
VIDEO_MSG = "VIDEO_MSG"  # «записывает видео» (кружок)
VIDEO = "VIDEO"
PHOTO = "PHOTO"
FILE = "FILE"

PACE = 1.0  # multiplier for every pause (tests set 0)


def pause(kind: str, text: str | None = None, media_seconds: float | None = None) -> float:
    """How long the indicator is shown before the message goes out, in seconds. Kept short so sending feels
    snappy — just enough to look like a person, not a bot that answers in the same instant."""
    if kind in (AUDIO, VIDEO_MSG):
        # a recording shows for a bit; capped low so a reply is not held up
        base = min(max(media_seconds or 1.5, 1.0), 3.5)
    elif kind in (PHOTO, VIDEO, FILE):
        base = random.uniform(0.5, 1.2)
    else:
        base = 0.0
    if text:
        # a brief «печатает…», at most ~2 s; a caption adds only half of it to the media pause
        base += min(max(len(text) / 25.0, 0.4), 2.0) * (0.5 if kind != TEXT else 1.0)
    return base * random.uniform(0.85, 1.15) * PACE


def kind_of_files(mimes: list[str]) -> str:
    """Activity type for files picked in the mini app."""
    for m in mimes:
        if m.startswith("video/"):
            return VIDEO
    for m in mimes:
        if m.startswith("image/"):
            return PHOTO
    return FILE if mimes else TEXT
