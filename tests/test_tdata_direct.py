from __future__ import annotations

import asyncio
import hashlib
import os
import struct
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp.test_utils import TestClient, TestServer
from cryptography.hazmat.primitives.kdf.argon2 import Argon2id
from telethon.crypto import AES
from telethon.sessions import SQLiteSession

from tests.test_tg_desktop import FakeTelethonClient, FakeTelethonMessage, FakeTelethonUser, isolated_env  # noqa: F401


def _qba(raw: bytes | None) -> bytes:
    if raw is None:
        return struct.pack(">I", 0xFFFFFFFF)
    return struct.pack(">I", len(raw)) + raw


def _qstr(s: str) -> bytes:
    if not s:
        return struct.pack(">I", 0xFFFFFFFF)
    enc = s.encode("utf-16-be")
    return struct.pack(">I", len(enc)) + enc


def _encrypt_local(plain: bytes, key256: bytes) -> bytes:
    from maxtg.tdata import _prepare_aes_oldmtp

    body = struct.pack("<I", len(plain)) + plain
    rem = len(body) % 16
    if rem:
        body += os.urandom(16 - rem)
    msg_key = hashlib.sha1(body).digest()[:16]
    aes_key, aes_iv = _prepare_aes_oldmtp(key256, msg_key, send=False)
    return msg_key + AES.encrypt_ige(body, aes_key, aes_iv)


def _write_tdf(base_path: Path, payload: bytes, version: int = 7005004) -> Path:
    md5_dig = hashlib.md5(payload + struct.pack("<ii", len(payload), version) + b"TDF$").digest()
    raw = b"TDF$" + struct.pack("<i", version) + payload + md5_dig
    out_file = Path(str(base_path) + "s")
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_bytes(raw)
    return out_file


def _build_synthetic_tdata(
    tdata_dir: Path,
    accounts: list[tuple[int, int, bytes]],
    *,
    passcode_kd2: str = "",
    proxy_cfg: tuple[int, str, int, str, str] | None = None,
) -> None:
    """Create a realistic encrypted Telegram Desktop `tdata` directory on disk.
    `accounts`: list of `(user_id_64, main_dc_id, auth_key_256)`
    `proxy_cfg`: `(ptype_id, host, port, user, password)` where `1=socks5, 2=http, 3=mtproto`
    """
    from maxtg.tdata import (
        _DBI_APPLICATION_SETTINGS,
        _DBI_MTP_AUTHORIZATION,
        _KDF_ARGON2ID,
        _KEY_DATA_MAGIC,
        _create_local_key,
        to_file_part,
    )

    tdata_dir.mkdir(parents=True, exist_ok=True)
    local_key = os.urandom(256)
    open_salt = os.urandom(32)

    # infoEncrypted: count + indices + active_index
    info_plain = struct.pack(">i", len(accounts))
    for idx in range(len(accounts)):
        info_plain += struct.pack(">i", idx)
    info_plain += struct.pack(">i", 0)
    info_enc = _encrypt_local(info_plain, local_key)

    if not passcode_kd2:
        wrap_key = _create_local_key(b"", open_salt)
        open_key_enc = _encrypt_local(local_key, wrap_key)
        kd_payload = _qba(open_salt) + _qba(open_key_enc) + _qba(info_enc)
    else:
        w_salt = os.urandom(32)
        mem_kib = 1024
        t_cost = 2
        par = 1
        wrap_key = Argon2id(
            salt=w_salt,
            length=256,
            iterations=t_cost,
            lanes=par,
            memory_cost=mem_kib,
        ).derive(passcode_kd2.encode("utf-8"))
        w_key_enc = _encrypt_local(local_key, wrap_key)
        trailer = (
            struct.pack(">IIII", _KEY_DATA_MAGIC, 1, 1, 1)
            + struct.pack(">IIIII", _KDF_ARGON2ID, 1, mem_kib, t_cost, par)
            + _qba(w_salt)
            + _qba(w_key_enc)
        )
        kd_payload = _qba(open_salt) + _qba(None) + _qba(info_enc) + _qba(trailer)

    _write_tdf(tdata_dir / "key_data", kd_payload)

    for idx, (uid, dc_id, akey) in enumerate(accounts):
        key_name = "data" if idx == 0 else f"data#{idx + 1}"
        part = to_file_part(key_name)
        mtp_blob = (
            struct.pack(">iiqi", -1, -1, int(uid), int(dc_id))
            + struct.pack(">i", 1)
            + struct.pack(">i", int(dc_id))
            + akey
        )
        map_plain = struct.pack(">I", _DBI_MTP_AUTHORIZATION) + _qba(mtp_blob)
        map_enc = _encrypt_local(map_plain, local_key)
        _write_tdf(tdata_dir / part, _qba(map_enc))

    if proxy_cfg is not None:
        ptype_id, host, port, user, pwd = proxy_cfg
        s_salt = os.urandom(32)
        s_key = _create_local_key(b"", s_salt)
        px_item = struct.pack(">i", ptype_id) + _qstr(host) + struct.pack(">i", port) + _qstr(user) + _qstr(pwd)
        proxy_settings_blob = (
            struct.pack(">iii", 0, 0, 1)  # tryIPv6=0, useProxyForCalls=0, settings=1 (Enabled)
            + _qba(px_item)
            + struct.pack(">i", 1)
            + _qba(px_item)
            + struct.pack(">iii", 1, 0, 15)
            + struct.pack(">i", 0)
        )
        # Embed Core::SettingsProxy inside dbiApplicationSettings surrounded by other fake setting tags
        app_ser = b"\x00\x00\x00\x11\x00\x00\x00\x01" + _qba(proxy_settings_blob) + b"\x00\x00\x00\x22\x00\x00\x00\x00"
        settings_plain = struct.pack(">I", _DBI_APPLICATION_SETTINGS) + _qba(app_ser)
        settings_enc = _encrypt_local(settings_plain, s_key)
        _write_tdf(tdata_dir / "settings", _qba(s_salt) + _qba(settings_enc))


def test_direct_tdata_multiaccount_proxy_and_sqlite_session(isolated_env: Path, tmp_path: Path) -> None:
    from maxtg import vault
    from maxtg.app import scan_and_import_tdata_sources
    from maxtg.dolphin import load_accounts_meta, session_path_for_pid
    from maxtg.tdata import TDESKTOP_API_HASH, TDESKTOP_API_ID

    root_dir = tmp_path / "ServerTelegrams"
    work_dir = root_dir / "Папка МЕНЫ" / "МЕН 1 Светлый"
    (work_dir / "Telegram.exe").parent.mkdir(parents=True, exist_ok=True)
    (work_dir / "Telegram.exe").write_bytes(b"MZ_FAKE_EXE")

    uid1, dc1, key1 = 6123456789, 2, bytes([0x41]) * 256
    uid2, dc2, key2 = 7987654321, 4, bytes([0x7B]) * 256

    _build_synthetic_tdata(
        work_dir / "tdata",
        [(uid1, dc1, key1), (uid2, dc2, key2)],
        proxy_cfg=(1, "45.82.153.4", 50100, "pxuser", "pxpass"),
    )

    res = scan_and_import_tdata_sources(roots=[root_dir], close_exe=False)
    assert res["ok"] is True
    assert set(res["all_pids"]) == {uid1, uid2}
    assert set(res["new_pids"]) == {uid1, uid2}

    # Verify generated Telethon SQLite .session files match exact DC + 256-byte auth_key
    for uid, want_dc, want_key, want_idx in ((uid1, dc1, key1, 1), (uid2, dc2, key2, 2)):
        sf = session_path_for_pid(uid)
        assert sf.is_file()
        loaded = SQLiteSession(str(sf)[:-8])
        try:
            assert loaded.dc_id == want_dc
            assert loaded.auth_key is not None
            assert loaded.auth_key.key == want_key
        finally:
            loaded.close()

        meta = load_accounts_meta()[uid]
        assert meta["source"] == "tdata"
        assert meta["api_id"] == TDESKTOP_API_ID
        assert meta["api_hash"] == TDESKTOP_API_HASH
        assert meta["exe_path"].endswith("Telegram.exe")
        assert vault.get_profile_folder(uid) == "Папка МЕНЫ"
        assert vault.get_profile_alias(uid) == f"МЕН 1 Светлый (#{want_idx})"
        assert vault.get_profile_proxy(uid) == "socks5://pxuser:pxpass@45.82.153.4:50100"


def test_tdata_kd2_argon2id_local_passcode(tmp_path: Path) -> None:
    from maxtg.tdata import TDataPasscodeRequired, read_tdata_accounts

    td_dir = tmp_path / "PinnedTG" / "tdata"
    uid = 5111222333
    akey = bytes((i % 256 for i in range(256)))
    _build_synthetic_tdata(td_dir, [(uid, 2, akey)], passcode_kd2="7788")

    with pytest.raises(TDataPasscodeRequired):
        read_tdata_accounts(td_dir)

    with pytest.raises(TDataPasscodeRequired):
        read_tdata_accounts(td_dir, passcode="0000")

    accs = read_tdata_accounts(td_dir, passcode="7788")
    assert len(accs) == 1
    assert accs[0].user_id == uid
    assert accs[0].main_dc_id == 2
    assert accs[0].auth_key == akey


def test_standalone_botless_mode_employee_links_and_exe_handover(
    isolated_env: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import maxtg.app as app_mod
    import maxtg.maxweb as maxweb_mod
    from maxtg import vault
    from maxtg.app import App, import_tdata_accounts_to_disk
    from maxtg.archive import Archive
    from maxtg.dolphin import Dolphin
    from maxtg.relay import Relay
    from maxtg.tdata import TDESKTOP_API_HASH, TDESKTOP_API_ID
    from maxtg.webapp import MiniApp, make_web_token

    # Remove TG_BOT_TOKEN and TG_OWNER_ID completely — pure standalone mode without entering Telegram!
    vault.delete(vault.TG_BOT_TOKEN)
    vault.delete(vault.TG_OWNER_ID)
    assert vault.missing() == []
    owner_id = vault.effective_owner_id()
    assert owner_id == vault.STANDALONE_OWNER_ID

    work_dir = tmp_path / "TGs" / "Отдел Аня" / "Аня Профиль 1"
    (work_dir / "Telegram.exe").parent.mkdir(parents=True, exist_ok=True)
    (work_dir / "Telegram.exe").write_bytes(b"MZ_FAKE_EXE")
    pid1 = 6555444333
    lead_id = 444999111
    _build_synthetic_tdata(work_dir / "tdata", [(pid1, 2, bytes([0x33]) * 256)])

    imp = import_tdata_accounts_to_disk(work_dir / "tdata", root_dir=tmp_path / "TGs", close_exe=False)
    assert imp["imported_pids"] == [pid1]
    assert vault.get_profile_folder(pid1) == "Отдел Аня"

    # Create 2 standalone employees WITHOUT Telegram IDs:
    emp_anya = vault.create_standalone_employee("Менеджер Аня", folders=["Отдел Аня"])
    emp_boris = vault.create_standalone_employee("Менеджер Борис", folders=["Чужой отдел"])
    assert vault.user_accounts(emp_anya) == {pid1}
    assert vault.user_accounts(emp_boris) == set()

    captured_api_creds: dict[str, Any] = {}
    me_user = FakeTelethonUser(pid1, "Елена", "Волкова", username="elena_real", phone="79995554433")
    lead_user = FakeTelethonUser(lead_id, "Сергей", "Клиент", username="sergey_lead")
    in_msg = FakeTelethonMessage(201, lead_id, lead_id, "Здравствуйте, хочу узнать детали!", out=False, sender=lead_user)
    fake_cl = FakeTelethonClient(me_user, {lead_id: lead_user}, {lead_id: [in_msg]})

    def _fake_make_client(session_path: Any, proxy_raw: Any = None, *, api_id: Any = None, api_hash: Any = None):
        captured_api_creds["api_id"] = api_id
        captured_api_creds["api_hash"] = api_hash
        return fake_cl

    monkeypatch.setattr(maxweb_mod, "make_telethon_client", _fake_make_client)
    monkeypatch.setattr(app_mod, "close_desktop_telegram_for_workdir", lambda *a, **kw: 0)
    launched_exes: list[tuple[str, str]] = []
    monkeypatch.setattr(app_mod, "launch_desktop_telegram", lambda ep, wd=None: (launched_exes.append((str(ep), str(wd))), 4242)[1])

    async def _scenario() -> None:
        async with aiohttp.ClientSession() as http:
            relay = Relay(None, owner_id, include_groups=True, big=None)
            mini = MiniApp(relay, "", owner_id)
            archive = Archive(isolated_env / "archive")
            mini.archive = archive
            relay.mini = mini
            relay.archive = archive
            dolphin = Dolphin("", http)
            app = App(http, dolphin, relay, mini)

            await app.launch_all()
            assert pid1 in relay.tabs
            assert captured_api_creds["api_id"] == TDESKTOP_API_ID
            assert captured_api_creds["api_hash"] == TDESKTOP_API_HASH

            # Incoming message when Relay.bot is None must cleanly no-op without raising
            await relay.on_max_message(relay.tabs[pid1], pid1, in_msg)

            owner_wt = make_web_token(owner_id)
            anya_wt = make_web_token(emp_anya)
            boris_wt = make_web_token(emp_boris)

            async with TestClient(TestServer(mini.app)) as client:
                # 1. Owner logs in without any TG Bot
                r_own = await client.post("/api/auth", json={"webToken": owner_wt, "password": "testpass"})
                assert r_own.status == 200
                own_d = await r_own.json()
                assert own_d["admin"] is True

                # 2. Employee Anya (assigned to folder "Отдел Аня") sees pid1 and its chats
                r_anya = await client.post("/api/auth", json={"webToken": anya_wt, "password": "testpass"})
                assert r_anya.status == 200
                anya_d = await r_anya.json()
                assert anya_d["admin"] is False
                r_anya_accs = await client.get("/api/accounts", headers={"X-S": anya_d["token"]})
                assert [a["p"] for a in (await r_anya_accs.json())["accounts"]] == [pid1]

                # 3. Employee Boris (assigned to folder "Чужой отдел") sees 0 accounts
                r_boris = await client.post("/api/auth", json={"webToken": boris_wt, "password": "testpass"})
                assert r_boris.status == 200
                boris_d = await r_boris.json()
                r_boris_accs = await client.get("/api/accounts", headers={"X-S": boris_d["token"]})
                assert (await r_boris_accs.json())["accounts"] == []

            # 4. Smart Telegram.exe socket handover pauses live MTProto tab and spawns Telegram.exe
            ho = await app.open_native_desktop_window(pid1)
            assert ho["ok"] is True and ho["os_pid"] == 4242
            assert pid1 not in relay.tabs
            assert pid1 in app._manual_desktop_pids
            assert "Telegram.exe" in app.state[pid1]
            assert len(launched_exes) == 1

            await app.shutdown()
            archive.close()

    asyncio.run(_scenario())


def test_shop_tdata_preblocks_zero_userid_cyrillic_telegram_subfolder_and_batch_sign(
    isolated_env: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression test for real-world server layout (`Desktop/т4/Telegram/tdata`):
    1. `D877F783D5D3EF8Cs` has pre-authorization blocks (`dbiDcOptionsOld=0x37`, `dbiChatSizeMaxOld=0x03`)
       before `dbiMtpAuthorization=0x4B`, AND `user_id == 0` in `dbiMtpAuthorization` (resolved on `get_me()`).
    2. Generic subfolder `Telegram` under `т4` sets `folder='т4'` and NEVER stamps `Telegram (#1)`.
    3. Batch profile signing (`/api/profiles/customize_batch`), `/api/tdata/scan`, `/api/profiles/status`,
       and `/api/dolphin/profiles` all return 200 OK.
    """
    import aiohttp
    import maxtg.app as app_mod
    import maxtg.maxweb as maxweb_mod
    from maxtg import vault
    from maxtg.app import App, clean_bogus_auto_aliases, scan_and_import_tdata_sources
    from maxtg.archive import Archive
    from maxtg.dolphin import Dolphin
    from maxtg.relay import Relay
    from maxtg.tdata import (
        _DBI_MTP_AUTHORIZATION,
        _create_local_key,
        is_synthetic_tdata_uid,
        to_file_part,
    )
    from maxtg.webapp import MiniApp

    desk = tmp_path / "Администратор" / "Desktop"
    td4 = desk / "т4" / "Telegram" / "tdata"
    td4.mkdir(parents=True, exist_ok=True)
    (desk / "т4" / "Telegram" / "Telegram.exe").write_bytes(b"MZ_FAKE")

    local_key = os.urandom(256)
    open_salt = os.urandom(32)
    wrap_key = _create_local_key(b"", open_salt)
    info_plain = struct.pack(">iii", 1, 0, 0)
    kd_payload = _qba(open_salt) + _qba(_encrypt_local(local_key, wrap_key)) + _qba(_encrypt_local(info_plain, local_key))
    _write_tdf(td4 / "key_data", kd_payload)

    # Write pre-authorization blocks (dbiDcOptionsOld=0x37 + dbiChatSizeMaxOld=0x03) BEFORE dbiMtpAuthorization=0x4B,
    # AND set userId = 0 inside dbiMtpAuthorization (exact opentele / shop TData edge case!)
    akey4 = bytes([0x5A]) * 256
    mtp_blob = (
        struct.pack(">iiQi", -1, -1, 0, 2)  # wide tag + userId=0 + dc=2
        + struct.pack(">i", 1)
        + struct.pack(">i", 2)
        + akey4
        + struct.pack(">i", 0)  # keysToDestroy=0
    )
    pre_blocks = (
        struct.pack(">I", 0x37) + _qba(b"FAKE_DC_OPTIONS_SERIALIZED_BLOB")
        + struct.pack(">Ii", 0x03, 200)
    )
    map_plain = pre_blocks + struct.pack(">I", _DBI_MTP_AUTHORIZATION) + _qba(mtp_blob)
    _write_tdf(td4 / to_file_part("data"), _qba(_encrypt_local(map_plain, local_key)))

    # Seed a bogus old `Telegram (#1)` alias to verify `clean_bogus_auto_aliases` wipes it
    real_uid4 = 5888777666
    vault.set_profile_alias(real_uid4, "Telegram (#1)")
    assert clean_bogus_auto_aliases() == 1
    assert vault.get_profile_alias(real_uid4) is None

    scan = scan_and_import_tdata_sources(roots=[desk], close_exe=False)
    assert len(scan["all_pids"]) == 1
    synth_pid = scan["all_pids"][0]
    assert is_synthetic_tdata_uid(synth_pid)
    assert vault.get_profile_folder(synth_pid) == "т4"
    assert vault.get_profile_alias(synth_pid) is None  # NEVER "Telegram (#1)"!

    me4 = FakeTelethonUser(real_uid4, "Дмитрий", "Соколов", username="dmitry_t4")
    fake_cl4 = FakeTelethonClient(me4, {}, {})
    monkeypatch.setattr(maxweb_mod, "make_telethon_client", lambda *a, **kw: fake_cl4)
    monkeypatch.setattr(app_mod, "close_desktop_telegram_for_workdir", lambda *a, **kw: 0)

    async def _run_check() -> None:
        owner_id = vault.effective_owner_id()
        api_key = vault.get_or_create_api_key()
        async with aiohttp.ClientSession() as http:
            relay = Relay(None, owner_id, include_groups=True, big=None)
            mini = MiniApp(relay, "", owner_id)
            archive = Archive(isolated_env / "archive")
            mini.archive = archive
            relay.mini = mini
            relay.archive = archive
            dolphin = Dolphin("", http)
            app = App(http, dolphin, relay, mini)

            await app.launch_all()
            # Synthetic UID must have automatically migrated to `real_uid4` upon `get_me()`!
            assert synth_pid not in relay.tabs
            assert real_uid4 in relay.tabs
            assert vault.get_profile_folder(real_uid4) == "т4"
            assert "Дмитрий Соколов" in relay.names[real_uid4]

            async with TestClient(TestServer(mini.app)) as client:
                hdrs = {"X-API-Key": api_key}
                # /api/profiles/status and /api/dolphin/profiles must return 200 OK
                r_ps = await client.get("/api/profiles/status", headers=hdrs)
                assert r_ps.status == 200
                d_ps = await r_ps.json()
                assert d_ps["ok"] is True and str(real_uid4) in d_ps["profiles"]

                r_dp = await client.get("/api/dolphin/profiles", headers=hdrs)
                assert r_dp.status == 200
                d_dp = await r_dp.json()
                assert any(p["id"] == real_uid4 and p["folder"] == "т4" for p in d_dp["profiles"])

                # Batch sign inside WebApp
                r_batch = await client.post(
                    "/api/profiles/customize_batch",
                    headers=hdrs,
                    json={"items": [{"p": real_uid4, "alias": "МЕН 4 Дмитрий", "folder": "т4", "color": "#3b82f6"}]},
                )
                assert r_batch.status == 200
                assert (await r_batch.json())["ok"] is True
                assert relay.names[real_uid4] == "МЕН 4 Дмитрий"

                # /api/tdata/running & /api/tdata/scan
                r_run = await client.get("/api/tdata/running", headers=hdrs)
                assert r_run.status == 200 and (await r_run.json())["ok"] is True

            await app.shutdown()
            archive.close()

    asyncio.run(_run_check())


def test_no_autoclose_by_default_widgethelper_safe_subdir_tdata_and_anti_mixup(
    isolated_env: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify:
    1) `vault.get_tdata_auto_close_exe()` is `False` by default (windows stay open, no Updater.exe popups).
    2) `TelegramWidgetHelper.exe` in `modules\\x64` never crashes or aborts `discover_running_desktop_telegrams()`,
       and `Updater.exe` next to `tdata` still resolves `work_dir` to that portable Telegram folder.
    3) Subdirectory `tdata/<part>/<FileKey>s` (`lskUserSettings` without root `<part>s`) + legacy `0x24` proxy
       preceded by `0x06` block decrypts both `auth_key` and proxy cleanly.
    4) Two `tdata` folders (`т1` and `т2`) carrying the exact same template `user_id` but different `auth_key`s
       NEVER overwrite or mix up each other's `.session` or proxy (`auth_key_fp` isolation + `me.id` resolution).
    """
    import aiohttp
    import maxtg.dolphin as dolphin_mod
    import maxtg.maxweb as maxweb_mod
    from types import SimpleNamespace
    from maxtg import vault
    from maxtg.app import App, scan_and_import_tdata_sources
    from maxtg.archive import Archive
    from maxtg.dolphin import Dolphin, discover_running_desktop_telegrams, load_accounts_meta, session_path_for_pid
    from maxtg.relay import Relay
    from maxtg.tdata import (
        _DBI_CONNECTION_TYPE,
        _DBI_MTP_AUTHORIZATION,
        _create_local_key,
        _file_key_to_part,
        to_file_part,
    )
    from maxtg.webapp import MiniApp

    # 1. Default auto-close MUST be False
    assert vault.get_tdata_auto_close_exe() is False

    desk = tmp_path / "Администратор" / "Desktop"
    t1_tg = desk / "т1" / "Telegram"
    t2_tg = desk / "т2" / "Telegram"
    t3_tg = desk / "т3" / "Telegram"
    for d in (t1_tg, t2_tg, t3_tg):
        (d / "tdata").mkdir(parents=True, exist_ok=True)
        (d / "Telegram.exe").write_bytes(b"MZ_FAKE")
    (t2_tg / "Updater.exe").write_bytes(b"MZ_UPD")
    (t1_tg / "modules" / "x64").mkdir(parents=True, exist_ok=True)
    helper_exe = t1_tg / "modules" / "x64" / "TelegramWidgetHelper.exe"
    helper_exe.write_bytes(b"MZ_HELPER")

    # 2. Mock psutil.process_iter with TelegramWidgetHelper.exe BEFORE t2 Updater.exe and t3 Telegram.exe
    fake_procs = [
        SimpleNamespace(
            info={"pid": 1001, "name": "Telegram.exe", "exe": str(t1_tg / "Telegram.exe"), "cmdline": [str(t1_tg / "Telegram.exe")], "cwd": str(t1_tg)},
            open_files=lambda: [],
        ),
        SimpleNamespace(
            info={"pid": 1002, "name": "TelegramWidgetHelper.exe", "exe": str(helper_exe), "cmdline": [str(helper_exe)], "cwd": str(t1_tg / "modules" / "x64")},
            open_files=lambda: [],
        ),
        SimpleNamespace(
            info={"pid": 1003, "name": "Updater.exe", "exe": str(t2_tg / "Updater.exe"), "cmdline": [str(t2_tg / "Updater.exe")], "cwd": str(t2_tg)},
            open_files=lambda: [],
        ),
        SimpleNamespace(
            info={"pid": 1004, "name": "Telegram.exe", "exe": str(t3_tg / "Telegram.exe"), "cmdline": [str(t3_tg / "Telegram.exe")], "cwd": str(t3_tg)},
            open_files=lambda: [],
        ),
    ]
    import psutil
    monkeypatch.setattr(psutil, "process_iter", lambda *_a, **_kw: fake_procs)
    monkeypatch.setattr(dolphin_mod, "_enum_window_titles_by_pid", lambda: {})

    discovered = discover_running_desktop_telegrams()
    disc_dirs = {Path(p.work_dir).resolve() for p in discovered}
    assert disc_dirs == {t1_tg.resolve(), t2_tg.resolve(), t3_tg.resolve()}

    # 3. Build t1 & t2 with the EXACT SAME template user_id=777000111 but distinct auth_keys & proxies,
    #    and build t3 using subdirectory `tdata/D877F783D5D3EF8C/<FileKey>s` + legacy 0x24 proxy after 0x06 block!
    shared_template_uid = 777000111
    key_t1 = bytes([0x11]) * 256
    key_t2 = bytes([0x22]) * 256
    key_t3 = bytes([0x33]) * 256

    _build_synthetic_tdata(t1_tg / "tdata", [(shared_template_uid, 2, key_t1)], proxy_cfg=(1, "10.0.0.1", 1080, "u1", "p1"))
    _build_synthetic_tdata(t2_tg / "tdata", [(shared_template_uid, 2, key_t2)], proxy_cfg=(1, "10.0.0.2", 1080, "u2", "p2"))

    # t3: subdirectory `tdata/<part>/<settingsKey>s` without root `<part>s` + legacy `0x24` proxy after `0x06`
    lk3 = os.urandom(256)
    os3 = os.urandom(32)
    wk3 = _create_local_key(b"", os3)
    kd3 = _qba(os3) + _qba(_encrypt_local(lk3, wk3)) + _qba(_encrypt_local(struct.pack(">iii", 1, 0, 0), lk3))
    _write_tdf(t3_tg / "tdata" / "key_data", kd3)

    part0 = to_file_part("data")
    fkey_u64 = 0x123456789ABCDEF0
    map_inner = struct.pack(">IQ", 0x07, fkey_u64)  # lskUserSettings -> FileKey
    _write_tdf(t3_tg / "tdata" / part0 / "map", _qba(b"") + _qba(b"") + _qba(_encrypt_local(map_inner, lk3)))

    mtp3 = struct.pack(">iiQi", -1, -1, 6003003003, 2) + struct.pack(">ii", 1, 2) + key_t3 + b"\x99\x88"  # trailing extra bytes
    uset3 = struct.pack(">I", _DBI_MTP_AUTHORIZATION) + _qba(mtp3)
    _write_tdf(t3_tg / "tdata" / part0 / _file_key_to_part(fkey_u64), _qba(_encrypt_local(uset3, lk3)))

    s_salt3 = os.urandom(32)
    s_key3 = _create_local_key(b"", s_salt3)
    legacy_px_plain = (
        struct.pack(">Ii", 0x06, 1)  # dbiAutoStart=1 pre-block BEFORE dbiConnectionType!
        + struct.pack(">Ii", _DBI_CONNECTION_TYPE, 3)  # conn_type=3 (proxy enabled)
        + struct.pack(">i", 3) + _qstr("10.0.0.3") + struct.pack(">i", 5050) + _qstr("u3") + _qstr("p3")
    )
    _write_tdf(t3_tg / "tdata" / "settings", _qba(s_salt3) + _qba(_encrypt_local(legacy_px_plain, s_key3)))

    scan_res = scan_and_import_tdata_sources(roots=[], include_running=True)
    assert scan_res["closed_processes"] == 0
    assert len(scan_res["all_pids"]) == 3, f"Expected all 3 open TGs imported without collision, got {scan_res}"

    # Verify all 3 proxies and folders stayed completely isolated (zero mix-up!)
    real_uid1, real_uid2, real_uid3 = 6001001001, 6002002002, 6003003003
    clients_by_session_key: dict[bytes, FakeTelethonClient] = {
        key_t1: FakeTelethonClient(FakeTelethonUser(real_uid1, "Аккаунт", "Первый", username="acc_t1"), {}, {}),
        key_t2: FakeTelethonClient(FakeTelethonUser(real_uid2, "Аккаунт", "Второй", username="acc_t2"), {}, {}),
        key_t3: FakeTelethonClient(FakeTelethonUser(real_uid3, "Аккаунт", "Третий", username="acc_t3"), {}, {}),
    }

    def _make_cl(sp: Any, proxy_raw: Any = None, **_kw: Any):
        s_str = str(sp)
        if s_str.endswith(".session"):
            s_str = s_str[:-8]
        sq = SQLiteSession(s_str)
        try:
            ak = sq.auth_key.key
        finally:
            sq.close()
        return clients_by_session_key[ak]

    monkeypatch.setattr(maxweb_mod, "make_telethon_client", _make_cl)

    async def _verify_live() -> None:
        owner_id = vault.effective_owner_id()
        async with aiohttp.ClientSession() as http:
            relay = Relay(None, owner_id, include_groups=True, big=None)
            mini = MiniApp(relay, "", owner_id)
            archive = Archive(isolated_env / "archive")
            mini.archive = archive
            relay.mini = mini
            relay.archive = archive
            app = App(http, Dolphin("", http), relay, mini)

            await app.launch_all()
            assert set(relay.tabs.keys()) == {real_uid1, real_uid2, real_uid3}
            assert vault.get_profile_proxy(real_uid1) == "socks5://u1:p1@10.0.0.1:1080"
            assert vault.get_profile_proxy(real_uid2) == "socks5://u2:p2@10.0.0.2:1080"
            assert vault.get_profile_proxy(real_uid3) == "socks5://u3:p3@10.0.0.3:5050"
            assert vault.get_profile_folder(real_uid1) == "т1"
            assert vault.get_profile_folder(real_uid2) == "т2"
            assert vault.get_profile_folder(real_uid3) == "т3"
            assert session_path_for_pid(real_uid1).is_file()
            assert session_path_for_pid(real_uid2).is_file()
            assert session_path_for_pid(real_uid3).is_file()
            assert len(load_accounts_meta()) == 3

            await app.shutdown()
            archive.close()

    asyncio.run(_verify_live())


