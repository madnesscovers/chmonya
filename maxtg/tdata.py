"""
Direct reader & importer for Telegram Desktop `tdata` folders (no 5-digit code, no QR, no 2FA,
and no need to launch or keep `Telegram.exe` open on the server).

Supports:
- Modern Telegram Desktop 4.x / 5.x / 6.x / 7.x `key_datas` (SHA-512 + PBKDF2-HMAC-SHA512)
- Modern `KD2\\0` local-passcode wraps (Argon2id, Scrypt, PBKDF2)
- Legacy `key_data` (PBKDF2-HMAC-SHA1)
- Single-account (`D877F783D5D3EF8Cs`) and multi-account (`data#2`, `data#3`, ...) `tdata` directories
- Automatic extraction of SOCKS5 / HTTP / MTProto proxy settings from `tdata/settingss`
- Native Telethon `.session` generation bound to official Telegram Desktop credentials (`api_id=2040`)
"""

from __future__ import annotations

import contextlib
import ctypes
import hashlib
import logging
import os
import re
import struct
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
from telethon.crypto import AES, AuthKey
from telethon.sessions import SQLiteSession

logger = logging.getLogger(__name__)

# Official Telegram Desktop API credentials (matches the session's original app_id in Telegram's backend)
TDESKTOP_API_ID = 2040
TDESKTOP_API_HASH = "b18441a1ff607e10a989891a5462e627"

DC_ADDRESSES: dict[int, tuple[str, int]] = {
    1: ("149.154.175.53", 443),
    2: ("149.154.167.51", 443),
    3: ("149.154.175.100", 443),
    4: ("149.154.167.91", 443),
    5: ("91.108.56.130", 443),
}

_KEY_DATA_MAGIC = 0x4B443200  # "KD2\0"
_KDF_PBKDF2 = 0
_KDF_ARGON2ID = 1
_KDF_SCRYPT = 2

_DBI_KEY = 0x01
_DBI_USER = 0x02
_DBI_CONNECTION_TYPE_OLD_OLD = 0x04
_DBI_CONNECTION_TYPE_OLD = 0x12
_DBI_CONNECTION_TYPE = 0x24
_DBI_MTP_AUTHORIZATION = 0x4B
_DBI_APPLICATION_SETTINGS = 0x56

_SKIP_SCAN_DIRS = frozenset({
    "user_data",
    "user_data#2",
    "user_data#3",
    "user_data#4",
    "user_data#5",
    "emoji",
    "temp",
    "dumps",
    "dictionaries",
    "countries",
    "webview",
    "__pycache__",
    "_internal",
    "node_modules",
    ".git",
    "archive",
    "sessions",
    "cache",
})


class TDataError(RuntimeError):
    """Base error when reading or decrypting a Telegram Desktop `tdata` directory."""


class TDataPasscodeRequired(TDataError):
    """Raised when `tdata` is protected by a local Telegram Desktop passcode and none/wrong was given."""


@dataclass
class TDataAccount:
    index: int
    user_id: int
    main_dc_id: int
    auth_key: bytes
    dc_keys: dict[int, bytes] = field(default_factory=dict)
    is_active: bool = False
    tdata_dir: str = ""
    work_dir: str = ""
    exe_path: str = ""
    suggested_alias: str = ""
    suggested_folder: str = ""
    proxy_url: str = ""


@dataclass
class DiscoveredTDataFolder:
    tdata_dir: Path
    work_dir: Path
    exe_path: str = ""
    suggested_alias: str = ""
    suggested_folder: str = ""
    running_pids: list[int] = field(default_factory=list)


def to_file_part(key_name: bytes | str) -> str:
    """Convert a Telegram Desktop storage key name (e.g. `b'data'`, `b'data#2'`) into its 16-hex-char filename."""
    raw = key_name.encode("utf-8") if isinstance(key_name, str) else key_name
    digest = hashlib.md5(raw).digest()
    alphabet = "0123456789ABCDEF"
    out: list[str] = []
    for b in digest[:8]:
        out.append(alphabet[b & 0x0F])
        out.append(alphabet[(b >> 4) & 0x0F])
    return "".join(out)


def read_tdf_file(base_path: Path) -> tuple[int, bytes] | None:
    """Read and MD5-verify a Telegram Desktop `TDF$` file (`<base>s`, `<base>0`, `<base>1`, or `<base>`)."""
    base_str = str(base_path)
    candidates: list[Path] = []
    if base_path.is_file():
        candidates.append(base_path)
    for suffix in ("s", "0", "1", ""):
        cand = Path(base_str + suffix)
        if cand not in candidates and cand.is_file():
            candidates.append(cand)

    for p in candidates:
        try:
            raw = p.read_bytes()
        except OSError:
            continue
        if len(raw) < 24 or raw[:4] != b"TDF$":
            continue
        version = struct.unpack("<i", raw[4:8])[0]
        payload = raw[8:-16]
        md5_have = raw[-16:]
        md5_want = hashlib.md5(payload + struct.pack("<ii", len(payload), version) + b"TDF$").digest()
        if md5_have == md5_want:
            return version, payload
    return None


class QStream:
    """Minimal Qt `QDataStream` (Qt_5_1 Big-Endian) reader."""

    def __init__(self, data: bytes) -> None:
        self.buf = data
        self.pos = 0

    def remaining(self) -> int:
        return max(0, len(self.buf) - self.pos)

    def at_end(self) -> bool:
        return self.pos >= len(self.buf)

    def read_raw(self, n: int) -> bytes:
        if n < 0 or self.pos + n > len(self.buf):
            raise EOFError("Unexpected end of QDataStream")
        out = self.buf[self.pos : self.pos + n]
        self.pos += n
        return out

    def i32(self) -> int:
        return struct.unpack(">i", self.read_raw(4))[0]

    def u32(self) -> int:
        return struct.unpack(">I", self.read_raw(4))[0]

    def i64(self) -> int:
        return struct.unpack(">q", self.read_raw(8))[0]

    def u64(self) -> int:
        return struct.unpack(">Q", self.read_raw(8))[0]

    def bytearray(self) -> bytes:
        ln = self.u32()
        if ln == 0xFFFFFFFF:
            return b""
        return self.read_raw(ln)

    def qstring(self) -> str:
        ln = self.u32()
        if ln == 0xFFFFFFFF or ln == 0:
            return ""
        if ln % 2 != 0:
            raise ValueError("Invalid UTF-16BE QString byte length")
        return self.read_raw(ln).decode("utf-16-be", errors="replace")


def _prepare_aes_oldmtp(auth_key: bytes, msg_key: bytes, *, send: bool = False) -> tuple[bytes, bytes]:
    x = 0 if send else 8
    sha1_a = hashlib.sha1(msg_key + auth_key[x : x + 32]).digest()
    sha1_b = hashlib.sha1(auth_key[x + 32 : x + 48] + msg_key + auth_key[x + 48 : x + 64]).digest()
    sha1_c = hashlib.sha1(auth_key[x + 64 : x + 96] + msg_key).digest()
    sha1_d = hashlib.sha1(msg_key + auth_key[x + 96 : x + 128]).digest()
    aes_key = sha1_a[:8] + sha1_b[8:20] + sha1_c[4:16]
    aes_iv = sha1_a[8:20] + sha1_b[:8] + sha1_c[16:20] + sha1_d[:8]
    return aes_key, aes_iv


def decrypt_local(encrypted: bytes, key256: bytes) -> bytes:
    """Decrypt a Telegram Desktop `PrepareEncrypted` local storage blob using 256-byte `key256`."""
    if len(key256) != 256:
        raise ValueError(f"Expected 256-byte local key, got {len(key256)}")
    if len(encrypted) <= 16 or (len(encrypted) - 16) % 16 != 0:
        raise ValueError("Invalid encrypted local blob size")
    msg_key = encrypted[:16]
    aes_key, aes_iv = _prepare_aes_oldmtp(key256, msg_key, send=False)
    decrypted = AES.decrypt_ige(encrypted[16:], aes_key, aes_iv)
    if hashlib.sha1(decrypted).digest()[:16] != msg_key:
        raise ValueError("Local block checksum mismatch (wrong passcode or corrupted data)")
    data_len = struct.unpack("<I", decrypted[:4])[0]
    if data_len > len(decrypted) - 4:
        raise ValueError("Invalid decrypted payload length")
    return decrypted[4 : 4 + data_len]


def _create_local_key(passcode: bytes, salt: bytes) -> bytes:
    h = hashlib.sha512(salt + passcode + salt).digest()
    iters = 1 if not passcode else 100_000
    return PBKDF2HMAC(algorithm=hashes.SHA512(), length=256, salt=salt, iterations=iters).derive(h)


def _create_legacy_local_key(passcode: bytes, salt: bytes) -> bytes:
    iters = 4 if not passcode else 4000
    return PBKDF2HMAC(algorithm=hashes.SHA1(), length=256, salt=salt, iterations=iters).derive(passcode)


def _derive_kd2_wrap_key(passcode: bytes, salt: bytes, kind: int, memory: int, time_cost: int, parallel: int) -> bytes:
    if kind == _KDF_PBKDF2:
        return _create_local_key(passcode, salt)
    if not passcode:
        raise TDataPasscodeRequired("Требуется локальный код-пароль Telegram Desktop для расшифровки tdata.")
    if kind == _KDF_ARGON2ID:
        from cryptography.hazmat.primitives.kdf.argon2 import Argon2id

        return Argon2id(
            salt=salt,
            length=256,
            iterations=int(time_cost),
            lanes=int(parallel),
            memory_cost=int(memory),
        ).derive(passcode)
    if kind == _KDF_SCRYPT:
        return hashlib.scrypt(
            passcode,
            salt=salt,
            n=int(memory),
            r=int(time_cost),
            p=int(parallel),
            maxmem=512 * 1024 * 1024,
            dklen=256,
        )
    raise TDataError(f"Неизвестный тип KDF в tdata: {kind}")


def _unlock_key_data(tdata_dir: Path, passcode: str = "") -> tuple[bytes, list[int], int]:
    """Read `key_datas` (or legacy `key_data`) and return `(local_key_256, account_indices, active_index)`."""
    tdf = read_tdf_file(tdata_dir / "key_data")
    if tdf is None:
        raise TDataError(f"В папке {tdata_dir} не найден файл key_datas (аккаунт не авторизован).")
    _ver, kd_raw = tdf
    qs = QStream(kd_raw)
    open_salt = qs.bytearray()
    open_key_encrypted = qs.bytearray()
    info_encrypted = qs.bytearray()
    if len(open_salt) != 32:
        raise TDataError(f"Некорректный размер соли в key_datas ({len(open_salt)} байт).")

    wraps: list[dict[str, Any]] = []
    if not qs.at_end():
        trailer = qs.bytearray()
        if trailer:
            tqs = QStream(trailer)
            magic = tqs.u32()
            fmt_ver = tqs.u32()
            _committed = tqs.u32()
            wrap_count = tqs.u32()
            if magic == _KEY_DATA_MAGIC and fmt_ver <= 4 and wrap_count <= 8:
                for _ in range(wrap_count):
                    kdf_kind = tqs.u32()
                    gen = tqs.u32()
                    mem = tqs.u32()
                    tm = tqs.u32()
                    par = tqs.u32()
                    w_salt = tqs.bytearray()
                    w_key_enc = tqs.bytearray()
                    wraps.append({
                        "kind": kdf_kind,
                        "generation": gen,
                        "memory": mem,
                        "time": tm,
                        "parallel": par,
                        "salt": w_salt,
                        "key_enc": w_key_enc,
                    })

    pass_bytes = (passcode or "").encode("utf-8")
    local_key: bytes | None = None

    # 1. Try openKeyEncrypted (passcode-less modern/legacy or legacy passcode)
    if open_key_encrypted:
        for pass_try in ([pass_bytes, b""] if pass_bytes else [b""]):
            for kdf_fn in (_create_local_key, _create_legacy_local_key):
                try:
                    wrap_key = kdf_fn(pass_try, open_salt)
                    dec = decrypt_local(open_key_encrypted, wrap_key)
                    if len(dec) >= 256:
                        local_key = dec[:256]
                        break
                except Exception:
                    continue
            if local_key is not None:
                break

    # 2. Try KD2 passcodeWraps (Telegram Desktop 6.x/7.x with local passcode enabled)
    if local_key is None and wraps:
        if not pass_bytes:
            raise TDataPasscodeRequired(
                "На этой папке tdata установлен локальный код-пароль (ПИН) Telegram Desktop — укажите его для импорта."
            )
        for w in wraps:
            try:
                wrap_key = _derive_kd2_wrap_key(
                    pass_bytes,
                    w["salt"],
                    w["kind"],
                    w["memory"],
                    w["time"],
                    w["parallel"],
                )
                dec = decrypt_local(w["key_enc"], wrap_key)
                if len(dec) >= 256:
                    local_key = dec[:256]
                    break
            except TDataPasscodeRequired:
                raise
            except Exception:
                continue

    if local_key is None:
        if pass_bytes:
            raise TDataPasscodeRequired("Неверный локальный код-пароль Telegram Desktop для этой папки tdata.")
        raise TDataPasscodeRequired(
            "Папка tdata защищена локальным кодом-паролем Telegram Desktop — введите код-пароль для расшифровки."
        )

    info_raw = decrypt_local(info_encrypted, local_key)
    iqs = QStream(info_raw)
    acc_count = iqs.i32()
    if acc_count <= 0 or acc_count > 32:
        raise TDataError(f"В папке tdata нет активных аккаунтов (count={acc_count}).")
    indices = [iqs.i32() for _ in range(acc_count)]
    active_idx = iqs.i32() if not iqs.at_end() else indices[0]
    return local_key, indices, active_idx


def _parse_account_data_file(tdata_dir: Path, local_key: bytes, account_index: int) -> TDataAccount | None:
    key_name = "data" if account_index == 0 else f"data#{account_index + 1}"
    part = to_file_part(key_name)
    tdf = read_tdf_file(tdata_dir / part)
    if tdf is None:
        # Also check nested subfolder `<part>` if map only exists inside
        return None
    _ver, raw = tdf
    enc_map = QStream(raw).bytearray()
    if not enc_map:
        return None
    dec_map = decrypt_local(enc_map, local_key)
    mqs = QStream(dec_map)

    user_id = 0
    main_dc_id = 0
    dc_keys: dict[int, bytes] = {}

    while not mqs.at_end():
        block_id = mqs.u32()
        if block_id == _DBI_MTP_AUTHORIZATION:
            ser = mqs.bytearray()
            sqs = QStream(ser)
            legacy_uid = sqs.i32()
            legacy_dc = sqs.i32()
            if legacy_uid == -1 and legacy_dc == -1:
                user_id = sqs.i64()
                main_dc_id = sqs.i32()
            else:
                user_id = legacy_uid
                main_dc_id = legacy_dc
            keys_cnt = sqs.i32()
            for _ in range(max(0, min(32, keys_cnt))):
                k_dc = sqs.i32()
                k_data = sqs.read_raw(256)
                dc_keys[int(k_dc)] = k_data
            break
        elif block_id == _DBI_USER:
            user_id = mqs.i32()
            main_dc_id = mqs.u32()
        elif block_id == _DBI_KEY:
            k_dc = mqs.i32()
            k_data = mqs.read_raw(256)
            dc_keys[int(k_dc)] = k_data
        else:
            # Unknown pre-authorization block: cannot reliably skip arbitrary variable-length block, stop
            break

    auth_key = dc_keys.get(int(main_dc_id))
    if not auth_key and dc_keys:
        # Fallback if main_dc_id has shift flags (e.g. 10002 -> 2)
        base_dc = int(main_dc_id) % 1000
        auth_key = dc_keys.get(base_dc)
        if auth_key:
            main_dc_id = base_dc
    if not user_id or not auth_key or len(auth_key) != 256:
        return None
    return TDataAccount(
        index=account_index,
        user_id=int(user_id),
        main_dc_id=int(main_dc_id),
        auth_key=auth_key,
        dc_keys=dc_keys,
    )


def _format_proxy_url(ptype: str, host: str, port: int, user: str = "", password: str = "") -> str:
    host = (host or "").strip()
    if not host or not (1 <= int(port or 0) <= 65535):
        return ""
    pt = ptype.lower()
    if pt == "mtproto":
        secret = (password or user or "").strip()
        if not secret:
            return ""
        return f"mtproto://{host}:{int(port)}:{secret}"
    scheme = "http" if pt == "http" else "socks5"
    if user or password:
        return f"{scheme}://{quote(user, safe='')}:{quote(password, safe='')}@{host}:{int(port)}"
    return f"{scheme}://{host}:{int(port)}"


def _try_parse_proxy_item(blob: bytes) -> dict[str, Any] | None:
    try:
        s = QStream(blob)
        ptype_id = s.i32()
        host = s.qstring().strip()
        port = s.i32()
        user = s.qstring()
        pwd = s.qstring()
        if not s.at_end() or ptype_id not in (0, 1, 2, 3, 4):
            return None
        if ptype_id == 0:
            return {"type": "none", "host": "", "port": 0, "user": "", "password": ""}
        if not host or not (1 <= port <= 65535) or len(host) > 255:
            return None
        t_map = {1: "socks5", 2: "http", 3: "mtproto", 4: "http"}
        return {"type": t_map[ptype_id], "host": host, "port": port, "user": user, "password": pwd}
    except Exception:
        return None


def _try_parse_modern_settings_proxy_blob(blob: bytes) -> str:
    """Test if `blob` is a serialized `Core::SettingsProxy` block and return active proxy URL if enabled."""
    if len(blob) < 20 or len(blob) > 65536:
        return ""
    try:
        s = QStream(blob)
        try_ipv6 = s.i32()
        use_calls = s.i32()
        settings_mode = s.i32()  # 0=System, 1=Enabled, 2=Disabled
        if try_ipv6 not in (0, 1) or use_calls not in (0, 1) or settings_mode not in (0, 1, 2):
            return ""
        sel_raw = s.bytearray()
        sel_proxy = _try_parse_proxy_item(sel_raw) if sel_raw else {"type": "none"}
        if sel_proxy is None:
            return ""
        list_cnt = s.i32()
        if list_cnt < 0 or list_cnt > 200:
            return ""
        parsed_list: list[dict[str, Any]] = []
        for _ in range(list_cnt):
            item_raw = s.bytearray()
            p_item = _try_parse_proxy_item(item_raw)
            if p_item is None:
                return ""
            if p_item["type"] != "none":
                parsed_list.append(p_item)
        # Optional trailing fields (checkIpWarning, rotationEnabled, rotationTimeout, preferredIndices)
        if not s.at_end():
            chk_ip = s.i32()
            if chk_ip not in (0, 1):
                return ""
        if not s.at_end():
            rot_en = s.i32()
            if rot_en not in (0, 1):
                return ""
        if not s.at_end():
            _rot_to = s.i32()
        if not s.at_end():
            pref_cnt = s.i32()
            if pref_cnt < 0 or pref_cnt > 200:
                return ""
            for _ in range(pref_cnt):
                _ = s.i32()
        if not s.at_end():
            return ""

        # Successfully matched Core::SettingsProxy!
        if settings_mode == 1 and sel_proxy.get("type") not in (None, "none"):
            return _format_proxy_url(
                sel_proxy["type"],
                sel_proxy["host"],
                sel_proxy["port"],
                sel_proxy.get("user", ""),
                sel_proxy.get("password", ""),
            )
        return ""
    except Exception:
        return ""


def extract_tdata_proxy(tdata_dir: Path) -> str:
    """Extract the active SOCKS5/HTTP/MTProto proxy configured inside `tdata/settingss`, or `""` if none/disabled."""
    tdf = read_tdf_file(tdata_dir / "settings")
    if tdf is None:
        return ""
    try:
        _ver, raw = tdf
        qs = QStream(raw)
        salt = qs.bytearray()
        enc = qs.bytearray()
        if len(salt) != 32 or not enc:
            return ""
        dec = None
        for kdf_fn in (_create_local_key, _create_legacy_local_key):
            with contextlib.suppress(Exception):
                key = kdf_fn(b"", salt)
                dec = decrypt_local(enc, key)
                break
        if not dec:
            return ""

        # Scan top-level blocks where easy, plus scan any embedded QByteArray inside dbiApplicationSettings
        sqs = QStream(dec)
        while not sqs.at_end():
            pos_before = sqs.pos
            try:
                bid = sqs.u32()
            except EOFError:
                break
            if bid == _DBI_APPLICATION_SETTINGS:
                try:
                    app_ser = sqs.bytearray()
                except Exception:
                    break
                # Scan every candidate 4-byte BE length prefix inside app_ser for Core::SettingsProxy
                n = len(app_ser)
                for off in range(0, max(0, n - 20)):
                    blen = struct.unpack(">I", app_ser[off : off + 4])[0]
                    if 20 <= blen <= n - off - 4:
                        got = _try_parse_modern_settings_proxy_blob(app_ser[off + 4 : off + 4 + blen])
                        if got:
                            return got
                break
            elif bid == _DBI_CONNECTION_TYPE:
                try:
                    conn_type = sqs.i32()
                    def _read_legacy_px() -> dict[str, Any] | None:
                        pt = sqs.i32()
                        host = sqs.qstring().strip()
                        port = sqs.i32()
                        user = sqs.qstring()
                        pwd = sqs.qstring()
                        t_s = {3: "socks5", 2: "http", 1025: "socks5", 1026: "http", 1027: "mtproto"}.get(pt)
                        return {"type": t_s, "host": host, "port": port, "user": user, "password": pwd} if t_s else None

                    if conn_type in (4, 5):
                        cnt = sqs.i32()
                        idx = sqs.i32()
                        settings_mode = 1
                        if conn_type == 5:
                            settings_mode = sqs.i32()
                            _calls = sqs.i32()
                        else:
                            settings_mode = 1 if (idx > 0) else 0
                            idx = abs(idx)
                        items = []
                        for _ in range(max(0, min(200, cnt))):
                            px = _read_legacy_px()
                            if px:
                                items.append(px)
                        if settings_mode == 1 and 1 <= idx <= len(items):
                            sel = items[idx - 1]
                            return _format_proxy_url(sel["type"], sel["host"], sel["port"], sel["user"], sel["password"])
                    else:
                        px = _read_legacy_px()
                        if px and conn_type in (2, 3):
                            return _format_proxy_url(px["type"], px["host"], px["port"], px["user"], px["password"])
                except Exception:
                    pass
                break
            else:
                sqs.pos = pos_before + 4
                # If dbiApplicationSettings wasn't the first block, scan raw `dec` for SettingsProxy directly
                n_dec = len(dec)
                for off in range(0, max(0, n_dec - 20)):
                    blen = struct.unpack(">I", dec[off : off + 4])[0]
                    if 20 <= blen <= n_dec - off - 4:
                        got = _try_parse_modern_settings_proxy_blob(dec[off + 4 : off + 4 + blen])
                        if got:
                            return got
                break
    except Exception as exc:
        logger.debug("extract_tdata_proxy(%s) warning: %s", tdata_dir, exc)
    return ""


def find_exe_near_tdata(tdata_dir: Path) -> str:
    """Locate `Telegram.exe` (or fork executable) in `tdata_dir.parent` if present."""
    work_dir = tdata_dir.parent
    if not work_dir.is_dir():
        return ""
    preferred = ("Telegram.exe", "AyuGram.exe", "64Gram.exe", "Kotatogram.exe")
    for nm in preferred:
        cand = work_dir / nm
        if cand.is_file():
            return str(cand)
    for f in sorted(work_dir.glob("*.exe")):
        low = f.name.lower()
        if not any(skip in low for skip in ("unins", "updater", "crash")):
            return str(f)
    return ""


def infer_alias_and_folder(tdata_dir: Path, root_dir: Path | None = None) -> tuple[str, str]:
    """Infer a sensible default alias & group folder from a portable TG directory path.
    Example:
      root = D:\\TGs, tdata = D:\\TGs\\Папка МЕНЫ\\МЕН 1 Иван\\tdata
      -> alias = 'МЕН 1 Иван', folder = 'Папка МЕНЫ'
    """
    work_dir = tdata_dir.parent.resolve()
    alias = work_dir.name
    if alias.lower() in ("telegram desktop", "telegram", "tdata", ""):
        alias = ""
    folder = ""
    if root_dir is not None:
        try:
            rel = work_dir.relative_to(root_dir.resolve())
            if len(rel.parts) >= 2:
                folder = rel.parts[0]
                alias = rel.parts[-1]
        except ValueError:
            pass
    return alias, folder


def read_tdata_accounts(
    path: str | Path,
    *,
    passcode: str = "",
    root_dir: Path | None = None,
) -> list[TDataAccount]:
    """Read all authorized Telegram accounts + proxy from a `tdata` folder (or its parent portable TG folder)."""
    p = Path(path).resolve()
    tdata_dir = p if p.name.lower() == "tdata" or read_tdf_file(p / "key_data") is not None else (p / "tdata")
    if not tdata_dir.is_dir():
        raise TDataError(f"Папка tdata не найдена по пути: {p}")

    local_key, indices, active_idx = _unlock_key_data(tdata_dir, passcode=passcode)
    proxy_url = extract_tdata_proxy(tdata_dir)
    exe_path = find_exe_near_tdata(tdata_dir)
    alias_base, folder_base = infer_alias_and_folder(tdata_dir, root_dir=root_dir)
    work_dir = str(tdata_dir.parent)

    accounts: list[TDataAccount] = []
    for idx in indices:
        acc = _parse_account_data_file(tdata_dir, local_key, idx)
        if acc is None:
            continue
        acc.is_active = (idx == active_idx)
        acc.tdata_dir = str(tdata_dir)
        acc.work_dir = work_dir
        acc.exe_path = exe_path
        acc.proxy_url = proxy_url
        acc.suggested_folder = folder_base
        if alias_base:
            acc.suggested_alias = alias_base if len(indices) == 1 else f"{alias_base} (#{idx + 1})"
        accounts.append(acc)

    if not accounts:
        raise TDataError(f"В папке {tdata_dir} не найдено авторизованных сессий (аккаунт разлогинен).")
    return accounts


def write_telethon_session_from_tdata(acc: TDataAccount, session_file: Path) -> Path:
    """Write a native Telethon `.session` SQLite file directly from `TDataAccount` (`dc_id` + 256-byte `auth_key`)."""
    session_file.parent.mkdir(parents=True, exist_ok=True)
    dc_id = int(acc.main_dc_id)
    ip, port = DC_ADDRESSES.get(dc_id, DC_ADDRESSES[2])
    base_str = str(session_file)
    if base_str.endswith(".session"):
        base_str = base_str[:-8]
    # Remove any old session file first so stale auth keys or sequence states never mix
    for ext in ("", ".session", ".session-journal", ".session-wal", ".session-shm"):
        cand = Path(base_str + ext) if ext else session_file
        if cand.is_file():
            with contextlib.suppress(OSError):
                cand.unlink()
    sess = SQLiteSession(base_str)
    try:
        sess.set_dc(dc_id, ip, port)
        sess.auth_key = AuthKey(data=acc.auth_key)
        sess.save()
    finally:
        sess.close()
    return Path(base_str + ".session")


def is_tdata_dir(p: Path) -> bool:
    try:
        return p.is_dir() and read_tdf_file(p / "key_data") is not None
    except OSError:
        return False


def discover_tdata_folders(
    roots: list[str | Path],
    *,
    running_instances: list[Any] | None = None,
    max_depth: int = 4,
) -> list[DiscoveredTDataFolder]:
    """Scan one or more root directories (plus optional running `Telegram.exe` processes) for `tdata` folders."""
    found_by_norm: dict[str, DiscoveredTDataFolder] = {}

    running_by_workdir: dict[str, list[int]] = {}
    running_exe_by_workdir: dict[str, str] = {}
    for inst in (running_instances or []):
        wd = str(getattr(inst, "work_dir", "") or "").strip()
        if not wd:
            continue
        norm_wd = os.path.normcase(os.path.abspath(wd))
        os_pid = int(getattr(inst, "os_pid", 0) or 0)
        if os_pid > 0:
            running_by_workdir.setdefault(norm_wd, []).append(os_pid)
        ep = str(getattr(inst, "exe_path", "") or "").strip()
        if ep:
            running_exe_by_workdir.setdefault(norm_wd, ep)

    def _register(td_path: Path, root_ref: Path | None) -> None:
        norm_td = os.path.normcase(str(td_path.resolve()))
        if norm_td in found_by_norm:
            return
        work_dir = td_path.parent.resolve()
        norm_wd = os.path.normcase(str(work_dir))
        alias, folder = infer_alias_and_folder(td_path, root_dir=root_ref)
        exe_p = running_exe_by_workdir.get(norm_wd) or find_exe_near_tdata(td_path)
        found_by_norm[norm_td] = DiscoveredTDataFolder(
            tdata_dir=td_path.resolve(),
            work_dir=work_dir,
            exe_path=exe_p,
            suggested_alias=alias,
            suggested_folder=folder,
            running_pids=list(running_by_workdir.get(norm_wd) or []),
        )

    def _walk(cur: Path, root_ref: Path, depth: int) -> None:
        if is_tdata_dir(cur):
            _register(cur, root_ref)
            return
        td_child = cur / "tdata"
        if is_tdata_dir(td_child):
            _register(td_child, root_ref)
            return
        if depth >= max_depth:
            return
        try:
            entries = sorted(cur.iterdir(), key=lambda x: x.name.lower())
        except OSError:
            return
        for entry in entries:
            try:
                if not entry.is_dir() or entry.is_symlink():
                    continue
            except OSError:
                continue
            if entry.name.lower() in _SKIP_SCAN_DIRS or entry.name.startswith("."):
                continue
            _walk(entry, root_ref, depth + 1)

    for raw_r in (roots or []):
        s = str(raw_r or "").strip()
        if not s:
            continue
        rp = Path(s)
        if not rp.exists():
            continue
        if rp.is_file():
            rp = rp.parent
        # If user selected `<acc>/tdata` or `<acc>` directly, use its parent so alias is `<acc>`
        eff_root = rp.parent if is_tdata_dir(rp) else (rp.parent if is_tdata_dir(rp / "tdata") else rp)
        _walk(rp, eff_root, 0)

    # Also register any currently open Telegram.exe whose work_dir has tdata
    for inst in (running_instances or []):
        wd = str(getattr(inst, "work_dir", "") or "").strip()
        if not wd:
            continue
        td_cand = Path(wd) / "tdata"
        if is_tdata_dir(td_cand):
            _register(td_cand, Path(wd).parent)

    return list(found_by_norm.values())


def close_desktop_telegram_for_workdir(work_dir: str | Path, *, running_instances: list[Any] | None = None, wait_s: float = 2.5) -> int:
    """Gracefully close any running `Telegram.exe` using `work_dir` so its `tdata` auth_key isn't shared across two sockets."""
    if sys.platform != "win32" or not work_dir:
        return 0
    from maxtg.dolphin import discover_running_desktop_telegrams

    norm_target = os.path.normcase(os.path.abspath(str(work_dir)))
    procs = running_instances if running_instances is not None else discover_running_desktop_telegrams()
    pids = [
        int(p.os_pid)
        for p in procs
        if getattr(p, "work_dir", "")
        and os.path.normcase(os.path.abspath(str(p.work_dir))) == norm_target
        and int(getattr(p, "os_pid", 0) or 0) > 0
    ]
    if not pids:
        return 0

    # 1. Send WM_CLOSE to top-level windows of those PIDs so Telegram flushes smoothly
    WM_CLOSE = 0x0010
    try:
        user32 = ctypes.windll.user32
        WNDENUMPROC = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_void_p, ctypes.c_void_p)
        pid_set = set(pids)

        def _cb(hwnd, _lp):
            p_val = ctypes.c_ulong(0)
            user32.GetWindowThreadProcessId(hwnd, ctypes.byref(p_val))
            if int(p_val.value) in pid_set:
                user32.PostMessageW(hwnd, WM_CLOSE, 0, 0)
            return True

        user32.EnumWindows(WNDENUMPROC(_cb), 0)
    except Exception:
        pass

    # 2. Wait briefly; if still alive (e.g. minimized to tray ignoring WM_CLOSE), terminate cleanly
    deadline = time.monotonic() + max(0.3, wait_s)
    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
    while time.monotonic() < deadline:
        still = [
            p
            for p in discover_running_desktop_telegrams()
            if os.path.normcase(os.path.abspath(str(p.work_dir))) == norm_target
        ]
        if not still:
            return len(pids)
        time.sleep(0.25)

    for pid in pids:
        with contextlib.suppress(Exception):
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                timeout=5,
                creationflags=creationflags,
            )
    return len(pids)


def launch_desktop_telegram(exe_path: str | Path, work_dir: str | Path | None = None) -> int:
    """Launch `Telegram.exe -workdir <work_dir>` detached on Windows and return its new OS PID."""
    ep = Path(exe_path)
    if not ep.is_file():
        raise FileNotFoundError(f"Файл Telegram.exe не найден: {ep}")
    wd = Path(work_dir).resolve() if work_dir else ep.parent.resolve()
    cmd = [str(ep)]
    if wd != ep.parent.resolve():
        cmd += ["-workdir", str(wd)]
    DETACHED_PROCESS = 0x00000008
    CREATE_NEW_PROCESS_GROUP = 0x00000200
    flags = (DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP) if sys.platform == "win32" else 0
    proc = subprocess.Popen(cmd, cwd=str(wd), close_fds=True, creationflags=flags)
    return int(proc.pid or 0)
