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
    """Read and MD5-verify a Telegram Desktop `TDF$` file (`<base>s`, `<base>1`, `<base>0`, or `<base>`)."""
    base_str = str(base_path)
    raw_cands: list[tuple[int, int, Path]] = []
    for suffix in ("s", "1", "0", ""):
        cand = Path(base_str + suffix) if suffix else base_path
        with contextlib.suppress(OSError):
            if cand.is_file():
                st = cand.stat()
                raw_cands.append((int(st.st_mtime_ns), 1 if suffix == "s" else 0, cand))
    # Sort newest-first so active writes while Telegram.exe is open always pick the latest valid commit
    raw_cands.sort(key=lambda item: (item[0], item[1]), reverse=True)
    candidates: list[Path] = [item[2] for item in raw_cands]

    # Case-insensitive fallback if a converter wrote lowercase hex filenames
    if not candidates and base_path.parent.is_dir():
        want_prefixes = {
            (base_path.name + sfx).lower()
            for sfx in ("s", "1", "0", "")
        }
        with contextlib.suppress(OSError):
            for f in base_path.parent.iterdir():
                if f.is_file() and f.name.lower() in want_prefixes:
                    candidates.append(f)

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


def _unlock_legacy_map_key(tdata_dir: Path, passcode: str = "") -> tuple[bytes, list[int], int] | None:
    """Fallback for older/shop single-account `tdata` folders that have `<part>/map0` or `map0` without `key_datas`."""
    part0 = to_file_part("data")
    for map_base in (tdata_dir / part0 / "map", tdata_dir / "map"):
        tdf = read_tdf_file(map_base)
        if tdf is None:
            continue
        with contextlib.suppress(Exception):
            _ver, raw = tdf
            qs = QStream(raw)
            salt = qs.bytearray()
            key_enc = qs.bytearray()
            if len(salt) != 32 or not key_enc:
                continue
            pass_bytes = (passcode or "").encode("utf-8")
            for pass_try in ([pass_bytes, b""] if pass_bytes else [b""]):
                for kdf_fn in (_create_legacy_local_key, _create_local_key):
                    with contextlib.suppress(Exception):
                        w_key = kdf_fn(pass_try, salt)
                        dec = decrypt_local(key_enc, w_key)
                        if len(dec) >= 256:
                            return dec[:256], [0], 0
    return None


def _unlock_key_data(tdata_dir: Path, passcode: str = "") -> tuple[bytes, list[int], int]:
    """Read `key_datas` (or legacy `key_data` / `map0`) and return `(local_key_256, account_indices, active_index)`."""
    tdf = read_tdf_file(tdata_dir / "key_data")
    if tdf is None:
        legacy_res = _unlock_legacy_map_key(tdata_dir, passcode=passcode)
        if legacy_res is not None:
            return legacy_res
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
        with contextlib.suppress(Exception):
            trailer = qs.bytearray()
            if trailer and len(trailer) >= 16:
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


def _extract_user_id_from_account_map(tdata_dir: Path, local_key: bytes, part: str) -> int:
    """Try extracting `UserId` from `lskSelfSerialized` (`0x02`) inside `tdata/<part>/maps` when `mtpAuthorization` has `userId == 0`."""
    tdf = read_tdf_file(tdata_dir / part / "map")
    if tdf is None:
        return 0
    with contextlib.suppress(Exception):
        _ver, raw = tdf
        qs = QStream(raw)
        _legacy_salt = qs.bytearray()
        _legacy_key = qs.bytearray()
        map_enc = qs.bytearray()
        if not map_enc:
            return 0
        dec = decrypt_local(map_enc, local_key)
        ms = QStream(dec)
        while not ms.at_end():
            ktype = ms.u32()
            if ktype in (0x01, 0x03, 0x1A):  # lskDraft, lskDraftPosition, lskBotStorages
                cnt = ms.u32()
                ms.read_raw(int(cnt) * 16)
            elif ktype == 0x02:  # lskSelfSerialized
                self_ser = ms.bytearray()
                if len(self_ser) >= 8:
                    peer_u64 = struct.unpack(">Q", self_ser[:8])[0]
                    uid_cand = peer_u64 & 0xFFFFFFFFFFFF
                    if (peer_u64 >> 48) == 0 and 10_000 <= uid_cand <= 99_999_999_999:
                        return int(uid_cand)
                    uid32 = struct.unpack(">I", self_ser[:4])[0]
                    if 10_000 <= uid32 <= 4_294_967_290:
                        return int(uid32)
                break
            elif ktype in (0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0E, 0x0F, 0x10, 0x12, 0x13, 0x14, 0x15, 0x18, 0x19, 0x1B, 0x1C, 0x1D):
                ms.u64()
            elif ktype == 0x0D:  # lskBackgroundOld
                ms.u64()
                ms.u64()
            elif ktype == 0x11:  # lskStickersKeys (4 * u64)
                ms.read_raw(32)
            elif ktype in (0x16, 0x17):  # lskMasksKeys, lskCustomEmojiKeys (3 * u64)
                ms.read_raw(24)
            else:
                break
    return 0


def _try_parse_mtp_auth_blob(ser: bytes) -> tuple[int, int, dict[int, bytes]] | None:
    """Parse `Account::setMtpAuthorization(serialized)` (`main_account.cpp:380`)."""
    if len(ser) < 16:
        return None
    try:
        sqs = QStream(ser)
        legacy_uid = sqs.i32()
        legacy_dc = sqs.i32()
        wide_check = (((legacy_uid & 0xFFFFFFFF) << 32) | (legacy_dc & 0xFFFFFFFF))
        if wide_check == 0xFFFFFFFFFFFFFFFF or (legacy_uid == -1 and legacy_dc == -1):
            user_id = sqs.u64()
            main_dc_id = sqs.i32()
        else:
            user_id = legacy_uid if legacy_uid >= 0 else (legacy_uid & 0xFFFFFFFF)
            main_dc_id = legacy_dc
        if not (1 <= (abs(int(main_dc_id)) % 1000) <= 10):
            return None
        keys_cnt = sqs.i32()
        if keys_cnt <= 0 or keys_cnt > 16 or sqs.remaining() < keys_cnt * 260:
            return None
        dc_keys: dict[int, bytes] = {}
        for _ in range(keys_cnt):
            k_dc = sqs.i32()
            k_data = sqs.read_raw(256)
            if not (1 <= (abs(int(k_dc)) % 1000) <= 10):
                return None
            if any(b != 0 for b in k_data):
                dc_keys[int(k_dc)] = k_data
        if not dc_keys:
            return None
        return int(user_id), int(main_dc_id), dc_keys
    except Exception:
        return None


def _extract_mtp_from_decrypted_stream(dec_map: bytes) -> tuple[int, int, dict[int, bytes]]:
    """Extract `(user_id, main_dc_id, dc_keys)` from decrypted `data` stream even when arbitrary `ReadSetting`
    blocks (`dbiDcOptionsOld`, `dbiDcOptionOld`, `dbiApplicationSettings`, etc.) precede `dbiMtpAuthorization`."""
    user_id = 0
    main_dc_id = 0
    dc_keys: dict[int, bytes] = {}

    # 1. Structured walk over known Storage::details::ReadSetting pre-blocks
    mqs = QStream(dec_map)
    while not mqs.at_end():
        try:
            block_id = mqs.u32()
            if block_id == _DBI_MTP_AUTHORIZATION:
                ser = mqs.bytearray()
                parsed = _try_parse_mtp_auth_blob(ser)
                if parsed is not None:
                    return parsed
            elif block_id == _DBI_USER:
                raw_u = mqs.i32()
                user_id = raw_u if raw_u >= 0 else (raw_u & 0xFFFFFFFF)
                main_dc_id = mqs.u32()
            elif block_id == _DBI_KEY:
                k_dc = mqs.i32()
                k_data = mqs.read_raw(256)
                dc_keys[int(k_dc)] = k_data
            elif block_id == 0x00:  # dbiDcOptionOldOld
                mqs.u32()
                mqs.qstring()
                mqs.qstring()
                mqs.u32()
            elif block_id == 0x16:  # dbiDcOptionOld
                mqs.u32()
                mqs.i32()
                mqs.qstring()
                mqs.u32()
            elif block_id in (0x37, _DBI_APPLICATION_SETTINGS):  # dbiDcOptionsOld, dbiApplicationSettings
                mqs.bytearray()
            elif block_id in (0x03, 0x0E, 0x13, 0x14, 0x15, 0x1E, 0x21, 0x29, 0x32, 0x4E):  # single qint32 settings
                mqs.i32()
            elif block_id == 0x2B:  # dbiCacheSettingsOld (i64 + i32)
                mqs.i64()
                mqs.i32()
            elif block_id == 0x42:  # dbiCacheSettings (i64 + i32 + i64 + i32)
                mqs.i64()
                mqs.i32()
                mqs.i64()
                mqs.i32()
            else:
                break
        except Exception:
            break

    if dc_keys:
        return user_id, main_dc_id, dc_keys

    # 2. Universal binary scan for `_DBI_MTP_AUTHORIZATION` (`0x0000004B`) anywhere inside `dec_map`
    tag_4b = struct.pack(">I", _DBI_MTP_AUTHORIZATION)
    start = 0
    n = len(dec_map)
    while True:
        idx = dec_map.find(tag_4b, start)
        if idx < 0 or idx + 8 > n:
            break
        blen = struct.unpack(">I", dec_map[idx + 4 : idx + 8])[0]
        if 16 <= blen <= n - (idx + 8):
            parsed = _try_parse_mtp_auth_blob(dec_map[idx + 8 : idx + 8 + blen])
            if parsed is not None:
                return parsed
        start = idx + 1

    # 3. Binary scan fallback for legacy `_DBI_KEY` (`0x00000001`) + `_DBI_USER` (`0x00000002`)
    tag_key = struct.pack(">I", _DBI_KEY)
    pos = 0
    while True:
        idx = dec_map.find(tag_key, pos)
        if idx < 0 or idx + 8 + 256 > n:
            break
        k_dc = struct.unpack(">i", dec_map[idx + 4 : idx + 8])[0]
        if 1 <= (abs(k_dc) % 1000) <= 10:
            dc_keys[int(k_dc)] = dec_map[idx + 8 : idx + 8 + 256]
        pos = idx + 4
    if dc_keys:
        tag_usr = struct.pack(">I", _DBI_USER)
        u_idx = dec_map.find(tag_usr)
        if 0 <= u_idx <= n - 12:
            raw_u, raw_dc = struct.unpack(">iI", dec_map[u_idx + 4 : u_idx + 12])
            if 1 <= (raw_dc % 1000) <= 10:
                user_id = raw_u if raw_u >= 0 else (raw_u & 0xFFFFFFFF)
                main_dc_id = int(raw_dc)

    return user_id, main_dc_id, dc_keys


def synthetic_uid_for_auth_key(auth_key: bytes) -> int:
    """Deterministic placeholder UID (`9000xxxxxxxx`) when `tdata` holds a valid `auth_key` with `userId == 0`
    (resolved to the real Telegram `me.id` automatically upon first `get_me()`)."""
    h = int.from_bytes(hashlib.sha256(auth_key).digest()[:5], "big")
    return 900_000_000_000 + (h % 89_999_999_999)


def is_synthetic_tdata_uid(uid: int) -> bool:
    return 900_000_000_000 <= int(uid) < 990_000_000_000


def _file_key_to_part(fkey: int) -> str:
    """Convert a 64-bit Telegram Desktop `FileKey` (`lskUserSettings`) into its 16-hex-char filename inside `tdata/<part>/`."""
    alphabet = "0123456789ABCDEF"
    out: list[str] = []
    val = int(fkey) & 0xFFFFFFFFFFFFFFFF
    for _ in range(16):
        out.append(alphabet[val & 0x0F])
        val >>= 4
    return "".join(out)


def _iter_decrypted_subdir_tdfs(sub_dir: Path, local_key: bytes) -> list[bytes]:
    """Read and decrypt small `TDF$` config files inside `tdata/<part>/` (e.g. `lskUserSettings` in older portable TGs)."""
    out: list[bytes] = []
    if not sub_dir.is_dir():
        return out
    seen_bases: set[str] = set()
    # Check `lskUserSettings` (`0x07`) from `map` first if present
    map_tdf = read_tdf_file(sub_dir / "map")
    if map_tdf is not None:
        with contextlib.suppress(Exception):
            qs = QStream(map_tdf[1])
            _lsalt = qs.bytearray()
            _lkey = qs.bytearray()
            m_enc = qs.bytearray()
            if m_enc:
                ms = QStream(decrypt_local(m_enc, local_key))
                while not ms.at_end():
                    kt = ms.u32()
                    if kt in (0x01, 0x03, 0x1A):
                        cnt = ms.u32()
                        ms.read_raw(int(cnt) * 16)
                    elif kt == 0x02:
                        ms.bytearray()
                    elif kt == 0x07:  # lskUserSettings
                        fk = ms.u64()
                        if fk:
                            part_fk = _file_key_to_part(fk)
                            seen_bases.add(part_fk.lower())
                            fk_tdf = read_tdf_file(sub_dir / part_fk)
                            if fk_tdf is not None:
                                enc_b = QStream(fk_tdf[1]).bytearray()
                                if enc_b:
                                    out.append(decrypt_local(enc_b, local_key))
                        break
                    elif kt in (0x08, 0x09, 0x0A, 0x0B, 0x0E, 0x0F, 0x10, 0x12, 0x13, 0x14, 0x15, 0x18, 0x19, 0x1B, 0x1C, 0x1D):
                        ms.u64()
                    elif kt == 0x0D:
                        ms.u64()
                        ms.u64()
                    elif kt == 0x11:
                        ms.read_raw(32)
                    elif kt in (0x16, 0x17):
                        ms.read_raw(24)
                    else:
                        break

    with contextlib.suppress(OSError):
        for entry in sorted(sub_dir.iterdir(), key=lambda x: x.name.lower()):
            if not entry.is_file():
                continue
            with contextlib.suppress(OSError):
                sz = entry.stat().st_size
                if sz < 24 or sz > 2 * 1024 * 1024:
                    continue
            nm = entry.name
            base_nm = nm[:-1] if (len(nm) == 17 and nm[-1] in ("s", "0", "1")) else nm
            if base_nm.lower() in seen_bases or base_nm.lower() == "map":
                continue
            seen_bases.add(base_nm.lower())
            tdf_c = read_tdf_file(sub_dir / base_nm)
            if tdf_c is not None:
                with contextlib.suppress(Exception):
                    enc_c = QStream(tdf_c[1]).bytearray()
                    if enc_c:
                        out.append(decrypt_local(enc_c, local_key))
    return out


def _parse_account_data_file(
    tdata_dir: Path,
    local_key: bytes,
    account_index: int,
    *,
    data_name: str = "data",
) -> TDataAccount | None:
    clean_dn = (data_name or "data").replace("#", "")
    key_name = clean_dn if account_index == 0 else f"{clean_dn}#{account_index + 1}"
    part = to_file_part(key_name)

    dec_candidates: list[bytes] = []
    tdf = read_tdf_file(tdata_dir / part)
    if tdf is not None:
        with contextlib.suppress(Exception):
            enc_map = QStream(tdf[1]).bytearray()
            if enc_map:
                dec_candidates.append(decrypt_local(enc_map, local_key))

    # Fallback 1: check `tdata/<part>/` subdirectory (`lskUserSettings` / older portable Telegram Desktop builds)
    if not dec_candidates or not _extract_mtp_from_decrypted_stream(dec_candidates[0])[2]:
        dec_candidates.extend(_iter_decrypted_subdir_tdfs(tdata_dir / part, local_key))

    # Fallback 2: legacy single-account `tdata/config` or `tdata/mtp` if `<part>` didn't carry MTP keys
    if account_index == 0:
        for legacy_name in ("config", "mtp", "data_config"):
            ltdf = read_tdf_file(tdata_dir / legacy_name)
            if ltdf is not None:
                with contextlib.suppress(Exception):
                    l_enc = QStream(ltdf[1]).bytearray()
                    if l_enc:
                        dec_candidates.append(decrypt_local(l_enc, local_key))

    user_id = 0
    main_dc_id = 0
    dc_keys: dict[int, bytes] = {}
    for dec_map in dec_candidates:
        user_id, main_dc_id, dc_keys = _extract_mtp_from_decrypted_stream(dec_map)
        if dc_keys:
            break

    if not dc_keys:
        return None

    auth_key = dc_keys.get(int(main_dc_id))
    if not auth_key:
        base_dc = abs(int(main_dc_id)) % 1000 if main_dc_id else 0
        if base_dc and base_dc in dc_keys:
            auth_key = dc_keys[base_dc]
            main_dc_id = base_dc
        else:
            # Pick first valid production DC key (1..5)
            for cand_dc, cand_key in dc_keys.items():
                norm_dc = abs(int(cand_dc)) % 1000
                if 1 <= norm_dc <= 5 and len(cand_key) == 256:
                    auth_key = cand_key
                    main_dc_id = norm_dc
                    break
            if not auth_key:
                first_dc, first_key = next(iter(dc_keys.items()))
                auth_key = first_key
                main_dc_id = abs(int(first_dc)) % 1000 or 2

    if not auth_key or len(auth_key) != 256:
        return None
    if main_dc_id > 1000 or main_dc_id <= 0:
        main_dc_id = (abs(int(main_dc_id)) % 1000) or 2

    if not user_id or user_id <= 0:
        user_id = _extract_user_id_from_account_map(tdata_dir, local_key, part)
    if not user_id or user_id <= 0:
        user_id = synthetic_uid_for_auth_key(auth_key)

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


def _try_parse_legacy_connection_type_at(dec: bytes, offset: int) -> str:
    """Parse `_DBI_CONNECTION_TYPE` (`0x24`) starting right after the 4-byte tag at `offset`."""
    try:
        sqs = QStream(dec)
        sqs.pos = offset
        conn_type = sqs.i32()

        def _read_legacy_px() -> dict[str, Any] | None:
            pt = sqs.i32()
            host = sqs.qstring().strip()
            port = sqs.i32()
            user = sqs.qstring()
            pwd = sqs.qstring()
            t_s = {3: "socks5", 2: "http", 1025: "socks5", 1026: "http", 1027: "mtproto"}.get(pt)
            if not t_s or not host or not (1 <= port <= 65535) or len(host) > 255:
                return None
            return {"type": t_s, "host": host, "port": port, "user": user, "password": pwd}

        if conn_type in (4, 5):
            cnt = sqs.i32()
            if not (0 <= cnt <= 200):
                return ""
            idx = sqs.i32()
            if conn_type == 5:
                settings_mode = sqs.i32()
                _calls = sqs.i32()
            else:
                settings_mode = 1 if (idx > 0) else 0
                idx = abs(idx)
            items = []
            for _ in range(cnt):
                px = _read_legacy_px()
                if px is None:
                    return ""
                items.append(px)
            if settings_mode == 1 and 1 <= idx <= len(items):
                sel = items[idx - 1]
                return _format_proxy_url(sel["type"], sel["host"], sel["port"], sel["user"], sel["password"])
        elif conn_type in (2, 3):
            px = _read_legacy_px()
            if px:
                return _format_proxy_url(px["type"], px["host"], px["port"], px["user"], px["password"])
    except Exception:
        pass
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

        # 1. Scan entire decrypted settings stream for modern Core::SettingsProxy (immune to preceding blocks like 0x06)
        n_dec = len(dec)
        for off in range(0, max(0, n_dec - 20)):
            blen = struct.unpack(">I", dec[off : off + 4])[0]
            if 20 <= blen <= n_dec - off - 4:
                got = _try_parse_modern_settings_proxy_blob(dec[off + 4 : off + 4 + blen])
                if got:
                    return got

        # 2. Scan entire decrypted settings stream for `_DBI_CONNECTION_TYPE` (0x00000024) used in older TDesktop builds
        tag_conn = struct.pack(">I", _DBI_CONNECTION_TYPE)
        pos = 0
        while True:
            idx = dec.find(tag_conn, pos)
            if idx < 0 or idx + 20 > n_dec:
                break
            got_legacy = _try_parse_legacy_connection_type_at(dec, idx + 4)
            if got_legacy:
                return got_legacy
            pos = idx + 1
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


_GENERIC_TG_DIRS = frozenset({
    "telegram",
    "telegram desktop",
    "ayugram",
    "ayugram desktop",
    "64gram",
    "64gram desktop",
    "kotatogram",
    "kotatogram desktop",
    "unigram",
    "tdata",
    "portable",
    "app",
    "bin",
    "",
})

_OS_CONTAINER_DIRS = frozenset({
    "desktop",
    "рабочий стол",
    "downloads",
    "загрузки",
    "documents",
    "документы",
    "roaming",
    "local",
    "appdata",
    "users",
    "program files",
    "program files (x86)",
})


def is_bogus_auto_telegram_alias(alias: str | None) -> bool:
    """Return True if `alias` was an unhelpful auto-generated generic name like `Telegram (#1)`."""
    if not alias:
        return False
    return bool(re.fullmatch(r"(?i)(?:telegram(?:\s+desktop)?|ayugram|64gram|kotatogram)(?:\s*\(#\d+\))?", alias.strip()))


def infer_alias_and_folder(tdata_dir: Path, root_dir: Path | None = None) -> tuple[str, str]:
    """Infer a sensible default alias & group folder from a portable TG directory path.
    - `D:\\TGs\\Папка МЕНЫ\\МЕН 1 Иван\\tdata` -> alias='МЕН 1 Иван', folder='Папка МЕНЫ'
    - `C:\\Users\\Admin\\Desktop\\т4\\Telegram\\tdata` -> alias='' (uses real TG nickname!), folder='т4'
    """
    work_dir = tdata_dir.parent.resolve()
    raw_name = work_dir.name.strip()
    is_generic = raw_name.lower() in _GENERIC_TG_DIRS
    alias = "" if is_generic else raw_name
    folder = ""

    if root_dir is not None:
        try:
            rel = work_dir.relative_to(root_dir.resolve())
            parts = [p for p in rel.parts if p]
            if len(parts) >= 2:
                folder = parts[0]
                last_p = parts[-1]
                alias = "" if last_p.lower() in _GENERIC_TG_DIRS else last_p
            elif len(parts) == 1 and is_generic:
                parent_nm = work_dir.parent.name.strip()
                if parent_nm and parent_nm.lower() not in (_GENERIC_TG_DIRS | _OS_CONTAINER_DIRS):
                    folder = parent_nm
        except ValueError:
            pass

    if not folder and is_generic:
        parent_nm = work_dir.parent.name.strip()
        if parent_nm and parent_nm.lower() not in (_GENERIC_TG_DIRS | _OS_CONTAINER_DIRS):
            folder = parent_nm

    return alias, folder


def _discover_key_data_names(tdata_dir: Path) -> list[str]:
    """Return all `dataName` prefixes (`key_<dataName>s`) present in `tdata_dir`, with `'data'` first."""
    names: list[str] = []
    if read_tdf_file(tdata_dir / "key_data") is not None:
        names.append("data")
    with contextlib.suppress(OSError):
        for f in sorted(tdata_dir.iterdir(), key=lambda x: x.name.lower()):
            if not f.is_file():
                continue
            low = f.name.lower()
            if not low.startswith("key_") or low.endswith(".corrupt"):
                continue
            raw_stem = f.name[4:]
            if raw_stem and raw_stem[-1] in ("s", "0", "1") and read_tdf_file(tdata_dir / ("key_" + raw_stem[:-1])) is not None:
                dn = raw_stem[:-1]
            elif raw_stem and read_tdf_file(tdata_dir / ("key_" + raw_stem)) is not None:
                dn = raw_stem
            else:
                continue
            if dn and dn not in names:
                names.append(dn)
    if not names:
        names.append("data")
    return names


def read_tdata_accounts(
    path: str | Path,
    *,
    passcode: str = "",
    root_dir: Path | None = None,
) -> list[TDataAccount]:
    """Read all authorized Telegram accounts + proxy from a `tdata` folder (or its parent portable TG folder)."""
    p = Path(path).resolve()
    tdata_dir = p if p.name.lower() == "tdata" or is_tdata_dir(p) else (p / "tdata")
    if not tdata_dir.is_dir():
        raise TDataError(f"Папка tdata не найдена по пути: {p}")

    proxy_url = extract_tdata_proxy(tdata_dir)
    exe_path = find_exe_near_tdata(tdata_dir)
    alias_base, folder_base = infer_alias_and_folder(tdata_dir, root_dir=root_dir)
    work_dir = str(tdata_dir.parent)

    accounts: list[TDataAccount] = []
    seen_auth_hashes: set[bytes] = set()
    last_err: Exception | None = None

    for dn in _discover_key_data_names(tdata_dir):
        try:
            if dn == "data":
                local_key, indices, active_idx = _unlock_key_data(tdata_dir, passcode=passcode)
            else:
                # Temporarily unlock `key_<dn>` using the same KeyData layout
                tdf_custom = read_tdf_file(tdata_dir / f"key_{dn}")
                if tdf_custom is None:
                    continue
                qs = QStream(tdf_custom[1])
                o_salt, o_enc, i_enc = qs.bytearray(), qs.bytearray(), qs.bytearray()
                if len(o_salt) != 32 or not o_enc:
                    continue
                local_key = None
                pb = (passcode or "").encode("utf-8")
                for pt in ([pb, b""] if pb else [b""]):
                    for kdf_fn in (_create_local_key, _create_legacy_local_key):
                        with contextlib.suppress(Exception):
                            dec_k = decrypt_local(o_enc, kdf_fn(pt, o_salt))
                            if len(dec_k) >= 256:
                                local_key = dec_k[:256]
                                break
                    if local_key is not None:
                        break
                if local_key is None:
                    continue
                iqs = QStream(decrypt_local(i_enc, local_key))
                cnt = iqs.i32()
                if cnt <= 0 or cnt > 32:
                    continue
                indices = [iqs.i32() for _ in range(cnt)]
                active_idx = iqs.i32() if not iqs.at_end() else indices[0]
        except TDataPasscodeRequired as exc:
            last_err = exc
            continue
        except Exception as exc:
            last_err = exc
            continue

        for idx in indices:
            acc = _parse_account_data_file(tdata_dir, local_key, idx, data_name=dn)
            if acc is None:
                continue
            ah = hashlib.sha256(acc.auth_key).digest()
            if ah in seen_auth_hashes:
                continue
            seen_auth_hashes.add(ah)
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
        if isinstance(last_err, TDataPasscodeRequired):
            raise last_err
        if last_err is not None and isinstance(last_err, TDataError):
            raise last_err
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
        if not p.is_dir():
            return False
        if read_tdf_file(p / "key_data") is not None:
            return True
        part0 = to_file_part("data")
        if read_tdf_file(p / part0 / "map") is not None or read_tdf_file(p / "map") is not None:
            return True
        for f in p.iterdir():
            if f.is_file() and f.name.lower().startswith("key_") and not f.name.lower().endswith(".corrupt"):
                if f.stat().st_size >= 24 and f.read_bytes()[:4] == b"TDF$":
                    return True
        return False
    except OSError:
        return False


def discover_tdata_folders(
    roots: list[str | Path],
    *,
    running_instances: list[Any] | None = None,
    max_depth: int = 6,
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
            # Do NOT early-return here: `cur` might be a parent folder that has both a stray `tdata`
            # and nested portable Telegram subfolders (`т1`, `т2`, `т4`, ...)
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
            low_nm = entry.name.lower()
            if low_nm == "tdata" or low_nm in _SKIP_SCAN_DIRS or entry.name.startswith("."):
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
        wd_p = Path(wd)
        td_cand = wd_p if is_tdata_dir(wd_p) else (wd_p / "tdata")
        if is_tdata_dir(td_cand):
            # If work_dir is `...\Desktop\т4\Telegram`, use `...\Desktop` as root_ref so folder='т4'
            parent_p = wd_p.parent
            root_hint = parent_p.parent if (wd_p.name.lower() in _GENERIC_TG_DIRS and parent_p.parent != parent_p) else parent_p
            _register(td_cand, root_hint)

    return list(found_by_norm.values())


def close_desktop_telegram_for_workdir(work_dir: str | Path, *, running_instances: list[Any] | None = None, wait_s: float = 2.5) -> int:
    """Gracefully close any running `Telegram.exe` using `work_dir` so its `tdata` auth_key isn't shared across two sockets."""
    if sys.platform != "win32" or not work_dir:
        return 0
    from maxtg.dolphin import discover_running_desktop_telegrams

    norm_target = os.path.normcase(os.path.abspath(str(work_dir)))
    procs = running_instances if running_instances is not None else discover_running_desktop_telegrams()
    pids: list[int] = []
    for p in procs:
        if getattr(p, "work_dir", "") and os.path.normcase(os.path.abspath(str(p.work_dir))) == norm_target:
            extra = getattr(p, "all_pids", None) or [getattr(p, "os_pid", 0)]
            for ep in extra:
                if int(ep or 0) > 0 and int(ep) not in pids:
                    pids.append(int(ep))
    if not pids:
        return 0

    # Gentle WM_CLOSE only (skip if `tupdates` staged update exists so portable Telegram never launches broken Updater.exe)
    if (Path(work_dir) / "tupdates").is_dir():
        return 0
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

    deadline = time.monotonic() + max(0.3, wait_s)
    while time.monotonic() < deadline:
        still = [
            p
            for p in discover_running_desktop_telegrams()
            if os.path.normcase(os.path.abspath(str(p.work_dir))) == norm_target
        ]
        if not still:
            return len(pids)
        time.sleep(0.25)
    return 0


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
