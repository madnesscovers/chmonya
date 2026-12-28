from __future__ import annotations

import asyncio
import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from aiohttp.test_utils import TestClient, TestServer
from telethon.tl import types as tl_types


@pytest.fixture()
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Redirect TG-Desktop storage and config into a clean temp folder for each test."""
    import maxtg.app as app_mod
    import maxtg.dolphin as dolphin_mod
    import maxtg.paths as paths_mod
    import maxtg.tunnel as tunnel_mod
    import maxtg.vault as vault_mod
    import maxtg.webapp as webapp_mod

    dd = tmp_path / "tg_desktop_bridge_test"
    dd.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(paths_mod, "data_dir", lambda: dd)
    monkeypatch.setattr(dolphin_mod, "data_dir", lambda: dd)
    monkeypatch.setattr(app_mod, "data_dir", lambda: dd)
    monkeypatch.setattr(webapp_mod, "data_dir", lambda: dd)
    monkeypatch.setattr(webapp_mod, "MEDIA_DISK_CACHE_DIR", dd / "cache" / "media")
    monkeypatch.setattr(vault_mod, "CONFIG_FILE", dd / "config.json")
    vault_mod._cache = None
    vault_mod._cache_sig = None
    vault_mod.put(vault_mod.TG_BOT_TOKEN, "123456789:AAFakeBotTokenForTestingOnly123456")
    vault_mod.put(vault_mod.TG_OWNER_ID, "999000111")
    vault_mod.put(vault_mod.WEBAPP_PASSWORD, "testpass")
    vault_mod.set_web_password("testpass")
    assert tunnel_mod.DEFAULT_PORT == 47841
    return dd


class FakeTelethonUser:
    def __init__(
        self,
        uid: int,
        first_name: str,
        last_name: str = "",
        username: str = "",
        phone: str = "",
        photo: Any = True,
    ) -> None:
        self.id = uid
        self.first_name = first_name
        self.last_name = last_name
        self.username = username
        self.phone = phone
        self.bot = False
        self.deleted = False
        self.photo = SimpleNamespace(photo_id=uid * 10) if photo else None
        self.status = tl_types.UserStatusOnline(expires=datetime.datetime.now(datetime.timezone.utc))


class FakeTelethonMessage:
    def __init__(
        self,
        mid: int,
        chat_id: int,
        sender_id: int,
        text: str,
        *,
        out: bool = False,
        sender: Any = None,
        media: Any = None,
        file: Any = None,
        voice: Any = None,
        video_note: Any = None,
        video: Any = None,
        photo: Any = None,
        document: Any = None,
        reply_to_msg_id: int | None = None,
    ) -> None:
        self.id = mid
        self.chat_id = chat_id
        self.sender_id = sender_id
        self.sender = sender
        self.message = text
        self.raw_text = text
        self.out = out
        self.date = datetime.datetime(2026, 12, 13, 18, 0, mid % 59, tzinfo=datetime.timezone.utc)
        self.edit_date = None
        self.media = media
        self.file = file
        self.voice = voice
        self.video_note = video_note
        self.video = video
        self.photo = photo
        self.document = document
        self.sticker = None
        self.gif = None
        self.audio = None
        self.action = None
        self.entities = []
        self.reactions = None
        self.buttons = None
        self.fwd_from = None
        self.reply_to = SimpleNamespace(reply_to_msg_id=reply_to_msg_id) if reply_to_msg_id else None


class FakeTelethonClient:
    """In-memory mock of Telethon TelegramClient verifying zero profile-mutation RPCs are ever called."""

    def __init__(self, me: FakeTelethonUser, peers: dict[int, FakeTelethonUser], messages: dict[int, list[FakeTelethonMessage]]) -> None:
        self._me = me
        self._peers = dict(peers)
        self._messages = {cid: list(ms) for cid, ms in messages.items()}
        self._connected = False
        self._handlers: list[Any] = []
        self.sent_calls: list[dict[str, Any]] = []
        self.rpc_requests: list[Any] = []
        self._next_mid = 5000

    async def connect(self) -> None:
        self._connected = True

    async def disconnect(self) -> None:
        self._connected = False

    def is_connected(self) -> bool:
        return self._connected

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> FakeTelethonUser:
        return self._me

    def add_event_handler(self, cb: Any, ev: Any = None) -> None:
        self._handlers.append((cb, ev))

    async def get_dialogs(self, limit: int = 120):
        out = []
        for cid, msgs in self._messages.items():
            peer = self._peers.get(cid)
            if peer is None:
                continue
            last_m = msgs[-1] if msgs else None
            dlg_raw = SimpleNamespace(read_outbox_max_id=999999, read_inbox_max_id=0, notify_settings=None)
            out.append(
                SimpleNamespace(
                    id=cid,
                    entity=peer,
                    is_user=True,
                    is_group=False,
                    is_channel=False,
                    name=f"{peer.first_name} {peer.last_name}".strip(),
                    message=last_m,
                    unread_count=1 if (last_m and not last_m.out) else 0,
                    pinned=False,
                    archived=False,
                    dialog=dlg_raw,
                )
            )
        return out

    async def get_entity(self, entity_id: int):
        if int(entity_id) == self._me.id:
            return self._me
        if int(entity_id) in self._peers:
            return self._peers[int(entity_id)]
        raise ValueError(f"Unknown entity {entity_id}")

    async def get_messages(self, entity: Any, limit: int = 50, ids: Any = None, max_id: int = 0):
        cid = int(entity.id if hasattr(entity, "id") else entity)
        msgs = list(self._messages.get(cid, []))
        if ids is not None:
            if isinstance(ids, list):
                return [next((m for m in msgs if m.id == i), None) for i in ids]
            return next((m for m in msgs if m.id == int(ids)), None)
        if max_id:
            msgs = [m for m in msgs if m.id < max_id]
        return list(reversed(msgs[-limit:]))

    async def send_message(self, entity: Any, text: str, reply_to: int | None = None, link_preview: bool = True, formatting_entities: Any = None, **kwargs: Any):
        cid = int(entity.id if hasattr(entity, "id") else entity)
        self._next_mid += 1
        msg = FakeTelethonMessage(self._next_mid, cid, self._me.id, text, out=True, sender=self._me, reply_to_msg_id=reply_to)
        self._messages.setdefault(cid, []).append(msg)
        self.sent_calls.append({"kind": "text", "cid": cid, "text": text, "reply_to": reply_to})
        return msg

    async def send_file(self, entity: Any, file: Any, caption: str = "", reply_to: int | None = None, voice_note: bool = False, video_note: bool = False, force_document: bool = False, formatting_entities: Any = None, **kwargs: Any):
        cid = int(entity.id if hasattr(entity, "id") else entity)
        self._next_mid += 1
        msg = FakeTelethonMessage(
            self._next_mid,
            cid,
            self._me.id,
            caption or "",
            out=True,
            sender=self._me,
            media=True,
            voice=True if voice_note else None,
            video_note=True if video_note else None,
            file=SimpleNamespace(name="upload.bin", size=128, mime_type="application/octet-stream", duration=3, width=320, height=320),
        )
        self._messages.setdefault(cid, []).append(msg)
        self.sent_calls.append({"kind": "file", "cid": cid, "voice": voice_note, "video_note": video_note})
        return msg

    async def download_media(self, msg: Any, file: Any = bytes, thumb: Any = None):
        payload = b"\x89PNG\r\n\x1a\nFAKE_MEDIA_BYTES"
        if hasattr(file, "write"):
            file.write(payload)
            return file
        return payload

    async def download_profile_photo(self, entity: Any, file: Any = bytes, download_big: bool = False):
        payload = b"\xff\xd8\xff\xe0FAKE_AVATAR_JPEG"
        if hasattr(file, "write"):
            file.write(payload)
            return file
        return payload

    async def send_read_acknowlednowledge(self, entity: Any, max_id: int | None = None):
        return True

    async def edit_message(self, entity: Any, message: int, text: str):
        cid = int(entity.id if hasattr(entity, "id") else entity)
        for m in self._messages.get(cid, []):
            if m.id == int(message):
                m.message = text
                m.raw_text = text
                m.edit_date = datetime.datetime.now(datetime.timezone.utc)
                return m
        raise ValueError("msg not found")

    async def delete_messages(self, entity: Any, message_ids: list[int], revoke: bool = True):
        cid = int(entity.id if hasattr(entity, "id") else entity)
        self._messages[cid] = [m for m in self._messages.get(cid, []) if m.id not in set(message_ids)]

    async def __call__(self, req: Any):
        req_name = type(req).__name__
        assert "UpdateProfile" not in req_name, "MUST NEVER mutate user profile inside Telegram!"
        assert "UpdateUsername" not in req_name, "MUST NEVER mutate username inside Telegram!"
        self.rpc_requests.append(req)
        if req_name == "GetDialogFiltersRequest":
            return SimpleNamespace(filters=[])
        return True


def test_proxy_parser_and_desktop_discovery(isolated_env: Path) -> None:
    from maxtg.dolphin import (
        discover_running_desktop_telegrams,
        parse_proxy_spec,
        sanitize_proxy_info,
        telethon_proxy_tuple,
    )

    p1 = parse_proxy_spec("socks5://user1:pass1@45.82.153.4:50100")
    assert p1 is not None and p1["scheme"] == "socks5" and p1["host"] == "45.82.153.4" and p1["port"] == 50100
    assert p1["username"] == "user1" and p1["password"] == "pass1"
    tup = telethon_proxy_tuple(p1)
    assert isinstance(tup, tuple) and tup[1] == "45.82.153.4" and tup[2] == 50100

    p2 = parse_proxy_spec("72.56.154.11:51523:mylogin:mypass")
    assert p2 is not None and p2["scheme"] == "socks5" and p2["username"] == "mylogin" and p2["port"] == 51523
    san = sanitize_proxy_info(p2)
    assert san is not None and "password" not in san and san["has_auth"] is True

    p3 = parse_proxy_spec("http://proxyuser:proxypass@194.242.124.229:8080")
    assert p3 is not None and p3["scheme"] == "http" and p3["port"] == 8080

    p4 = parse_proxy_spec("mtproto://1.2.3.4:443:ee00112233445566778899aabbccddeeff")
    assert p4 is not None and p4["scheme"] == "mtproto" and p4["secret"].startswith("ee00")

    # Standard OS process discovery should return a list without raising
    win_list = discover_running_desktop_telegrams()
    assert isinstance(win_list, list)


def test_end_to_end_webapp_colors_aliases_archive_and_ai_api(isolated_env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Full integration test:
    - 2 Telegram profiles with proxies & real TG nicknames
    - Custom local aliases (never modifying real TG profile)
    - Optional per-profile color highlighting (toggle on/off + palette colors)
    - Direct Telegram DIALOG IDs (chat_id == peer_id, no XOR)
    - Live chats, waiting, history, sending, media proxy (/m with tgmedia://)
    - Archive ingestion, /api/archive/person, /api/lead, /api/lead/timeline with X-API-Key
    - Employee per-profile access control
    """
    import maxtg.maxweb as maxweb_mod
    from maxtg import vault
    from maxtg.archive import Archive
    from maxtg.maxweb import MaxTab
    from maxtg.relay import Relay
    from maxtg.webapp import MiniApp, make_web_token

    async def _scenario() -> None:
        pid1 = 7001001
        pid2 = 7002002
        lead_id = 555888999

        me1 = FakeTelethonUser(pid1, "Алексей", "Смирнов", username="alex_real_tg", phone="79990001122")
        me2 = FakeTelethonUser(pid2, "Мария", "Иванова", username="maria_real_tg", phone="79990003344")
        lead_user = FakeTelethonUser(lead_id, "Наталья", "Жукова", username="natasha_lead", phone="79956315920")

        fake_photo_tl = tl_types.Photo(
            id=777,
            access_hash=888,
            file_reference=b"ref",
            date=datetime.datetime(2026, 12, 13, 18, 0, tzinfo=datetime.timezone.utc),
            sizes=[tl_types.PhotoSize(type="x", w=800, h=1200, size=42000)],
            dc_id=2,
        )
        photo_msg = FakeTelethonMessage(
            101,
            lead_id,
            lead_id,
            "Отправляю чек 15 000 рублей",
            out=False,
            sender=lead_user,
            media=tl_types.MessageMediaPhoto(photo=fake_photo_tl),
            photo=fake_photo_tl,
            file=SimpleNamespace(name="receipt.jpg", size=42000, mime_type="image/jpeg", width=800, height=1200, duration=0),
        )
        reply_msg = FakeTelethonMessage(
            102,
            lead_id,
            pid1,
            "Пришло 15 000 рублей, ожидайте!",
            out=True,
            sender=me1,
            reply_to_msg_id=101,
        )
        waiting_msg = FakeTelethonMessage(
            103,
            lead_id,
            lead_id,
            "Хорошо, жду следующий этап!",
            out=False,
            sender=lead_user,
        )

        fake_cl1 = FakeTelethonClient(me1, {lead_id: lead_user}, {lead_id: [photo_msg, reply_msg, waiting_msg]})
        fake_cl2 = FakeTelethonClient(me2, {}, {})

        clients_by_pid = {pid1: fake_cl1, pid2: fake_cl2}

        def _fake_make_client(session_path: Path, proxy_spec: str | None = None):
            stem = Path(str(session_path)).stem
            p = int(stem.replace("tg_", ""))
            return clients_by_pid[p]

        monkeypatch.setattr(maxweb_mod, "make_telethon_client", _fake_make_client)

        # Configure custom alias on pid1, leave pid2 on native TG nickname
        vault.set_profile_alias(pid1, "МЕН 1 Светлый жест")
        vault.set_profile_folder(pid1, "Основные")
        vault.set_profile_proxy(pid1, "socks5://u:p@45.82.153.4:50100")
        vault.set_profile_color(pid1, "#10b981")

        sdir = isolated_env / "sessions"
        sdir.mkdir(parents=True, exist_ok=True)
        s1 = sdir / f"tg_{pid1}.session"
        s2 = sdir / f"tg_{pid2}.session"
        s1.write_bytes(b"sqlite")
        s2.write_bytes(b"sqlite")

        tab1 = MaxTab(pid1, s1, proxy_spec=vault.get_profile_proxy(pid1), folder="Основные")
        tab2 = MaxTab(pid2, s2, proxy_spec="")
        await tab1.start()
        await tab2.start()

        # Verify native TG name was read and custom alias works WITHOUT touching Telegram profile
        assert "Алексей Смирнов" in tab1.native_name and "@alex_real_tg" in tab1.native_name
        assert tab1.name == "МЕН 1 Светлый жест"
        assert "Мария Иванова" in tab2.name

        dummy_bot = SimpleNamespace(
            send_message=lambda *a, **kw: asyncio.sleep(0),
        )
        owner_id = 999000111
        relay = Relay(dummy_bot, owner_id, include_groups=True, big=None)
        relay.tabs[pid1] = tab1
        relay.tabs[pid2] = tab2
        relay.names[pid1] = tab1.name
        relay.names[pid2] = tab2.name
        relay.folders[pid1] = "Основные"

        archive = Archive(isolated_env / "archive")
        mini = MiniApp(relay, vault.get(vault.TG_BOT_TOKEN) or "", owner_id)
        mini.archive = archive
        mini.booting = False
        relay.mini = mini
        relay.archive = archive

        # Seed archive snapshot with direct Telegram DIALOG IDs
        cl_chats1, _ = await tab1.chat_list()
        hist1, _ = await tab1.history(lead_id, count=20) if isinstance(await tab1.history(lead_id, count=20), tuple) else (await tab1.history(lead_id, count=20), None)
        archive.ingest_live_snapshot(
            pid1,
            tab1.name,
            tab1.me_id,
            "Основные",
            chats=cl_chats1,
            users=list(tab1._users.values()),
            messages_by_chat={lead_id: hist1},
        )

        owner_wt = make_web_token(owner_id)
        emp_uid = 888777666
        vault.set_user_accounts(emp_uid, {pid1})
        emp_wt = make_web_token(emp_uid)
        api_key = vault.get_or_create_api_key()

        async with TestClient(TestServer(mini.app)) as client:
            # Authenticate WebApp session via wt token + password
            r_idx = await client.get(f"/?wt={owner_wt}", headers={"X-WebApp-Password": "testpass"})
            assert r_idx.status == 200
            html_page = await r_idx.text()
            assert "<title>TG-Desktop</title>" in html_page
            assert "Подсветка профилей по цветам" in html_page
            # Extract page session token `S_TOK` from rendered HTML or use X-API-Key / wt header
            import re as _re
            m_tok = _re.search(r'const\s+SESSION\s*=\s*"([^"]+)"', html_page) or _re.search(r'SESSION_TOKEN\s*=\s*"([^"]+)"', html_page)
            sess_hdrs = {"X-API-Key": api_key}
            if m_tok:
                sess_hdrs = {"X-Session": m_tok.group(1)}

            # 1. Verify /api/accounts returns custom alias, native_name, and profile colors
            r_acc = await client.get("/api/accounts", headers={"X-API-Key": api_key})
            assert r_acc.status == 200
            d_acc = await r_acc.json()
            assert d_acc["profile_colors_enabled"] is True
            assert d_acc["profile_colors"][str(pid1)] == "#10b981"
            acc1 = next(a for a in d_acc["accounts"] if a["p"] == pid1)
            assert acc1["name"] == "МЕН 1 Светлый жест"
            assert "Алексей Смирнов" in acc1["native_name"]
            assert acc1["color"] == "#10b981"

            # 2. Customize pid2 alias, folder, and color via POST /api/profile/customize
            r_cust = await client.post(
                "/api/profile/customize",
                headers={"X-API-Key": api_key},
                json={"p": pid2, "alias": "1 ВКЛАД Мария", "folder": "Вклады", "color": "#a855f7"},
            )
            assert r_cust.status == 200
            d_cust = await r_cust.json()
            assert d_cust["ok"] is True
            assert d_cust["name"] == "1 ВКЛАД Мария"
            assert relay.names[pid2] == "1 ВКЛАД Мария"
            assert "Мария Иванова" in tab2.native_name  # real TG name untouched!

            # Toggle profile colors off and back on ("по желанию")
            r_col_off = await client.post("/api/profile_colors", headers={"X-API-Key": api_key}, json={"enabled": False})
            assert (await r_col_off.json())["enabled"] is False
            r_col_on = await client.post("/api/profile_colors", headers={"X-API-Key": api_key}, json={"enabled": True})
            assert (await r_col_on.json())["enabled"] is True

            # 3. Verify /api/allchats & /api/waiting use direct Telegram peer_id == chat_id (NO XOR!)
            r_all = await client.get("/api/allchats", headers={"X-API-Key": api_key})
            assert r_all.status == 200
            chats_all = (await r_all.json())["chats"]
            lead_row = next(c for c in chats_all if c["id"] == lead_id)
            assert lead_row["peer"] == lead_id
            assert "Наталья Жукова" in lead_row["title"]

            r_wait = await client.get("/api/waiting", headers={"X-API-Key": api_key})
            assert r_wait.status == 200
            wait_chats = (await r_wait.json())["chats"]
            assert any(c["id"] == lead_id and c["peer"] == lead_id for c in wait_chats)

            # 4. Verify /api/history + signed media download (/m with tgmedia://) + POST /api/send
            r_hist = await client.get(f"/api/history?p={pid1}&c={lead_id}", headers={"X-API-Key": api_key})
            assert r_hist.status == 200
            msgs_h = (await r_hist.json())["messages"]
            assert len(msgs_h) == 3
            photo_attach = msgs_h[0]["attaches"][0]
            assert photo_attach["k"] == "photo"
            r_media = await client.get("/" + photo_attach["src"].lstrip("/"), headers={"X-API-Key": api_key})
            assert r_media.status == 200
            media_bytes = await r_media.read()
            assert media_bytes.startswith(b"\x89PNG")

            r_send = await client.post(
                "/api/send",
                headers={"X-API-Key": api_key},
                data={"p": str(pid1), "c": str(lead_id), "text": "Отлично, проверяю чек!"},
            )
            assert r_send.status == 200
            assert (await r_send.json())["ok"] is True
            for _ in range(25):
                if fake_cl1.sent_calls:
                    break
                await asyncio.sleep(0.04)
            assert fake_cl1.sent_calls[-1]["text"] == "Отлично, проверяю чек!"
            assert fake_cl1.sent_calls[-1]["cid"] == lead_id

            # 5. Verify Archive & AI Bot (/api/archive/person, /api/lead, /api/lead/timeline)
            r_ap = await client.get(f"/api/archive/person?u={lead_id}&limit=500", headers={"X-API-Key": api_key})
            assert r_ap.status == 200
            ap_data = await r_ap.json()
            assert (ap_data["person"].get("user_id") or ap_data["person"].get("id")) == lead_id
            assert len(ap_data["messages"]) >= 3

            r_lead = await client.get(f"/api/lead?id={lead_id}", headers={"X-API-Key": api_key})
            assert r_lead.status == 200
            lead_info = await r_lead.json()
            assert lead_info.get("ok") is True or lead_info.get("lead") or lead_info.get("user_id") == lead_id

            r_tl = await client.get(f"/api/lead/timeline?id={lead_id}", headers={"X-API-Key": api_key})
            assert r_tl.status == 200
            tl_data = await r_tl.json()
            assert len(tl_data.get("messages") or []) >= 3

            # 6. Verify Employee restricted ACL: employee only sees pid1, NOT pid2!
            r_emp_auth = await client.post("/api/auth", json={"webToken": emp_wt, "password": "testpass"})
            assert r_emp_auth.status == 200
            emp_auth_data = await r_emp_auth.json()
            assert emp_auth_data["admin"] is False
            emp_tok = emp_auth_data["token"]

            r_emp_acc = await client.get("/api/accounts", headers={"X-S": emp_tok})
            assert r_emp_acc.status == 200
            emp_accs = (await r_emp_acc.json())["accounts"]
            assert [a["p"] for a in emp_accs] == [pid1]

            # Employee should also be blocked from customizing profiles (admin only)
            r_emp_cust = await client.post("/api/profile/customize", headers={"X-S": emp_tok}, json={"p": pid1, "alias": "HACK"})
            assert r_emp_cust.status == 403

        await tab1.close()
        await tab2.close()
        archive.close()

    asyncio.run(_scenario())
