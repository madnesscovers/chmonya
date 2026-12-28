"""
Chat export: the whole history of a MAX chat as a ZIP — chat.html (opens in any browser) + the attachments.
Everything is downloaded through the profile's browser, like the rest of MAX traffic.
"""

from __future__ import annotations

import io
import logging
import re
import zipfile
from collections.abc import Awaitable, Callable
from datetime import datetime
from html import escape
from typing import Any

from maxtg.card import display_name
from maxtg.maxweb import MaxTab, TooBig

logger = logging.getLogger(__name__)

MAX_MESSAGES = 20000
PAGE = 100

Progress = Callable[[str], Awaitable[None]]


def _safe(name: str) -> str:
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", name).strip(" .") or "file"
    return name[:120]


async def build(tab: MaxTab, chat_id: int, title: str, account: str, media_limit: int,
                progress: Progress | None = None) -> tuple[bytes, dict]:
    """ZIP bytes and stats {"messages", "files", "skipped"}; media stops being added once media_limit is reached."""
    msgs: list[dict] = []
    before = None
    while len(msgs) < MAX_MESSAGES:
        page = await tab.history(chat_id, before, PAGE)
        page = [m for m in page if not any(m.get("id") == x.get("id") for x in msgs[:PAGE])]
        if not page:
            break
        msgs = page + msgs
        before = page[0].get("time")
        if progress and len(msgs) % 1000 < PAGE:
            await progress(f"прочитано {len(msgs)} сообщений…")
        if len(page) < PAGE // 2:
            break
    msgs = sorted((m for m in msgs if m.get("status") != "REMOVED"), key=lambda m: m.get("time") or 0)
    senders = {int(m["sender"]) for m in msgs if m.get("sender")}
    users = await tab.users(list(senders)) if senders else {}

    buf = io.BytesIO()
    used = 0
    files = skipped = 0
    rows: list[str] = []
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        last_day = None
        for i, m in enumerate(msgs):
            t = datetime.fromtimestamp((m.get("time") or 0) / 1000)
            day = t.strftime("%d.%m.%Y")
            if day != last_day:
                rows.append(f'<div class="day">{day}</div>')
                last_day = day
            mine = m.get("sender") == tab.me_id
            who = "Вы" if mine else display_name(users.get(int(m["sender"]))) if m.get("sender") else ""
            parts = []
            link = m.get("link") or {}
            if link.get("type") == "FORWARD":
                parts.append('<div class="fwd">↪ пересланное сообщение</div>')
            elif link.get("type") == "REPLY":
                inner = (link.get("message") or {}).get("text") or ""
                parts.append(f'<div class="quote">{escape(inner[:200])}</div>')
            text = m.get("text") or (link.get("message") or {}).get("text") or ""
            if text:
                parts.append(f'<div class="text">{escape(text)}</div>')
            attaches = list(m.get("attaches") or []) + list((link.get("message") or {}).get("attaches") or [])
            for n, a in enumerate(attaches):
                kind = a.get("_type")
                name, url = None, None
                try:
                    if kind == "PHOTO" and a.get("baseUrl"):
                        name, url = f"{i:05d}_{n}_photo.jpg", a["baseUrl"]
                    elif kind == "AUDIO" and a.get("url"):
                        name, url = f"{i:05d}_{n}_voice.ogg", a["url"]
                    elif kind == "VIDEO" and a.get("videoId") is not None:
                        name = f"{i:05d}_{n}_{'kruzhok' if a.get('videoType') == 1 else 'video'}.mp4"
                        url = await tab.video_url(chat_id, int(m["id"]), int(a["videoId"]))
                    elif kind == "FILE" and a.get("fileId") is not None:
                        name = f"{i:05d}_{n}_{_safe(a.get('name') or 'file')}"
                        url = await tab.file_url(chat_id, int(m["id"]), int(a["fileId"]))
                except Exception as exc:  # noqa: BLE001
                    logger.info("[%s] выгрузка: ссылка на вложение не получена: %s", tab.name, exc)
                if not name:
                    label = {"STICKER": "стикер", "CONTACT": "контакт", "CALL": "звонок", "POLL": "опрос",
                             "SHARE": "ссылка"}.get(kind or "", "")
                    if label:
                        parts.append(f'<div class="note">[{label}]</div>')
                    continue
                data = None
                if url and used < media_limit:
                    try:
                        data = await tab.download(url, media_limit - used)
                    except TooBig:
                        data = None
                    except Exception as exc:  # noqa: BLE001
                        logger.info("[%s] выгрузка: вложение не скачалось: %s", tab.name, exc)
                if data:
                    z.writestr("files/" + name, data)
                    used += len(data)
                    files += 1
                    href = "files/" + escape(name)
                    if kind == "PHOTO":
                        parts.append(f'<a href="{href}"><img src="{href}" loading="lazy"></a>')
                    elif kind == "AUDIO":
                        parts.append(f'<audio controls preload="none" src="{href}"></audio>')
                    elif kind == "VIDEO":
                        parts.append(f'<video controls preload="none" src="{href}"></video>')
                    else:
                        parts.append(f'<a class="file" href="{href}">📎 {escape(a.get("name") or name)}</a>')
                else:
                    skipped += 1
                    parts.append(f'<div class="note">[вложение не сохранено: {escape(name)}]</div>')
            if not parts:
                continue
            rows.append(f'<div class="m{" mine" if mine else ""}"><div class="b"><div class="who">{escape(who)}</div>'
                        f'{"".join(parts)}<div class="t">{t:%H:%M}</div></div></div>')
            if progress and files and files % 50 == 0:
                await progress(f"сохранено файлов: {files}…")
        z.writestr("chat.html", _page(title, account, len(msgs), "".join(rows)))
    return buf.getvalue(), {"messages": len(msgs), "files": files, "skipped": skipped}


def _page(title: str, account: str, count: int, body: str) -> str:
    made = datetime.now().strftime("%d.%m.%Y %H:%M")
    return f"""<!doctype html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{escape(title)}</title>
<style>
body{{margin:0;background:#eef1f5;font:15px/1.4 -apple-system,system-ui,"Segoe UI",Roboto,sans-serif;color:#111}}
header{{position:sticky;top:0;background:#fff;padding:12px 16px;border-bottom:1px solid #dde1e6}}
header b{{font-size:17px}} header span{{display:block;color:#7a8089;font-size:13px}}
main{{max-width:760px;margin:0 auto;padding:12px}}
.day{{text-align:center;margin:14px 0;color:#7a8089;font-size:13px}}
.m{{display:flex;margin:4px 0}} .m.mine{{justify-content:flex-end}}
.b{{max-width:78%;background:#fff;border-radius:14px;padding:7px 10px;box-shadow:0 1px 1px #0001;overflow-wrap:anywhere}}
.mine .b{{background:#dcebfd}} .who{{font-size:12px;font-weight:600;color:#2a7de1}}
.text{{white-space:pre-wrap}} .t{{text-align:right;font-size:11px;color:#8a8f98}}
.quote{{border-left:3px solid #2a7de1;padding-left:7px;color:#666;font-size:13px;margin-bottom:4px}}
.fwd,.note{{color:#7a8089;font-size:13px;font-style:italic}}
img,video{{max-width:100%;border-radius:10px;display:block;margin:4px 0}} audio{{width:260px;max-width:100%}}
.file{{display:block;margin:4px 0}}
</style></head><body><header><b>{escape(title)}</b><span>{escape(account)} · {count} сообщений · выгружено {made}</span></header>
<main>{body}</main></body></html>"""
