"""Telegram card text for an incoming MAX message (pure functions, HTML parse mode)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from html import escape

TG_TEXT_LIMIT = 4096
TG_CAPTION_LIMIT = 1024

# The footer makes a card self-describing, so replies keep working after a restart.
FOOTER_RE = re.compile(r"🔗 (\d+):(-?\d+)(?::(\d+))?")


@dataclass
class CardInfo:
    account: str
    profile_id: int
    chat_id: int
    message_id: int
    sender: str
    group_title: str | None
    time_ms: int
    text: str
    phone: str | None = None
    notes: list[str] = field(default_factory=list)


def render(info: CardInfo) -> str:
    when = datetime.fromtimestamp(info.time_ms / 1000).strftime("%d.%m %H:%M") if info.time_ms else ""
    head = f"📨 <b>{escape(info.account)}</b>\n"
    icon = "🟢" if info.phone else "👤"
    if info.group_title is not None:
        head += f"👥 <b>{escape(info.group_title or 'группа')}</b> · {icon} <b>{escape(info.sender)}</b>\n"
    else:
        head += f"{icon} <b>{escape(info.sender)}</b>\n"
    body = escape(info.text) if info.text else ""
    notes = "\n".join(f"<i>{escape(n)}</i>" for n in info.notes)
    foot = f"<i>{when}</i> · <code>🔗 {info.profile_id}:{info.chat_id}:{info.message_id}</code>"
    return "\n".join(part for part in (head.rstrip("\n"), body, notes, foot) if part)


def parse_footer(text: str | None) -> tuple[int, int, int | None] | None:
    if not text:
        return None
    m = FOOTER_RE.search(text)
    if not m:
        return None
    return int(m.group(1)), int(m.group(2)), int(m.group(3)) if m.group(3) else None


def split_html_safe(text: str, limit: int = TG_TEXT_LIMIT) -> list[str]:
    """Split a long card on line boundaries (tags in our cards never span lines)."""
    if len(text) <= limit:
        return [text]
    parts: list[str] = []
    cur = ""
    for line in text.split("\n"):
        while len(line) > limit:  # a single huge line of plain escaped text
            cut = line[:limit]
            amp = cut.rfind("&")
            if amp > limit - 10 and ";" not in cut[amp:]:
                cut = cut[:amp]  # do not split an HTML entity
            if cur:
                parts.append(cur)
                cur = ""
            parts.append(cut)
            line = line[len(cut):]
        if len(cur) + len(line) + 1 > limit:
            parts.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        parts.append(cur)
    return parts


def _name_parts(item) -> tuple[str, str, str]:
    if item is None:
        return "", "", ""
    if isinstance(item, dict):
        first = str(item.get("first_name") or item.get("firstName") or "").strip()
        last = str(item.get("last_name") or item.get("lastName") or "").strip()
        full = str(item.get("name") or "").strip()
    else:
        first = str(getattr(item, "first_name", None) or getattr(item, "firstName", None) or "").strip()
        last = str(getattr(item, "last_name", None) or getattr(item, "lastName", None) or "").strip()
        full = str(getattr(item, "name", None) or "").strip()
    return first, last, full


def display_name(user) -> str:
    """Best human name for a pymax User (or a fallback id). Prefers the FULL «Имя Фамилия» — MAX often puts only
    the first name in `name` even when first/last are both set, so when both are present we join them."""
    if user is None:
        return "неизвестный"

    names_list = user.get("names") if isinstance(user, dict) else (getattr(user, "names", None) or [])

    # 1. Any entry in `names` with both first and last name
    for n in names_list or []:
        first, last, _ = _name_parts(n)
        if first and last:
            return f"{first} {last}"

    # 2. Any entry in `names` whose full name contains spaces (e.g. «Иван Иванов»)
    for n in names_list or []:
        _, _, full = _name_parts(n)
        if " " in full:
            return full

    # 3. Direct attributes on user itself (both first + last or full with space)
    u_first, u_last, u_full = _name_parts(user)
    if u_first and u_last:
        return f"{u_first} {u_last}"
    if " " in u_full:
        return u_full

    # 4. Any single name from `names`
    for n in names_list or []:
        first, last, full = _name_parts(n)
        candidate = full or (f"{first} {last}".strip() if (first or last) else "")
        if candidate:
            return candidate

    # 5. Single name or description on user
    if u_full or u_first or u_last:
        return u_full or (f"{u_first} {u_last}".strip())

    desc = (user.get("description") if isinstance(user, dict) else getattr(user, "description", None)) or ""
    if desc:
        return str(desc).strip()

    uid = user.get("id") if isinstance(user, dict) else getattr(user, "id", None)
    return f"id {uid}" if uid is not None else "неизвестный"
