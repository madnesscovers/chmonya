"""
Re-encoding with ffmpeg for MAX: its upload server rejects Telegram's own OGG voice files
(AUDIO_VALIDATION_FAILED) but accepts the same audio re-encoded by ffmpeg.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import struct
import time
from typing import Any

logger = logging.getLogger(__name__)

_FFMPEG_EXE: str | None = None
_FFMPEG_CHECKED: bool = False
_FFMPEG_SEM = asyncio.Semaphore(4)

FFMPEG_CACHE_DIR: Path | None = None
FFMPEG_DISK_CACHE_MAX_BYTES = 256 * 1024 * 1024  # 256 MB LRU disk cache for ffmpeg outputs
FFMPEG_RAM_CACHE_MAX_BYTES = 64 * 1024 * 1024    # 64 MB in-memory LRU cache

_FFMPEG_RAM_CACHE: OrderedDict[str, tuple[bytes, dict[str, Any]]] = OrderedDict()
_FFMPEG_RAM_BYTES: int = 0
_FFMPEG_RAM_DIR: Path | None = None


def _get_ffmpeg_cache_dir() -> Path:
    if FFMPEG_CACHE_DIR is not None:
        return Path(FFMPEG_CACHE_DIR)
    try:
        from maxtg import webapp
        return Path(webapp.MEDIA_DISK_CACHE_DIR) / "ffmpeg"
    except Exception:
        from maxtg.paths import data_dir
        return data_dir() / "cache" / "media" / "ffmpeg"


def _sync_ffmpeg_ram_dir() -> Path:
    global _FFMPEG_RAM_DIR, _FFMPEG_RAM_BYTES
    cur = _get_ffmpeg_cache_dir()
    if _FFMPEG_RAM_DIR != cur:
        _FFMPEG_RAM_CACHE.clear()
        _FFMPEG_RAM_BYTES = 0
        _FFMPEG_RAM_DIR = cur
    return cur


def _store_ffmpeg_ram(key: str, data: bytes, meta: dict[str, Any] | None = None) -> None:
    global _FFMPEG_RAM_BYTES
    if not data or len(data) > FFMPEG_RAM_CACHE_MAX_BYTES:
        return
    old = _FFMPEG_RAM_CACHE.pop(key, None)
    if old is not None:
        _FFMPEG_RAM_BYTES -= len(old[0])
    _FFMPEG_RAM_CACHE[key] = (data, dict(meta or {}))
    _FFMPEG_RAM_BYTES += len(data)
    while _FFMPEG_RAM_BYTES > FFMPEG_RAM_CACHE_MAX_BYTES and len(_FFMPEG_RAM_CACHE) > 1:
        _, (v_old, _) = _FFMPEG_RAM_CACHE.popitem(last=False)
        _FFMPEG_RAM_BYTES -= len(v_old)


def _prune_ffmpeg_disk_cache(cache_dir: Path, max_bytes: int | None = None) -> None:
    limit = FFMPEG_DISK_CACHE_MAX_BYTES if max_bytes is None else int(max_bytes)
    if not cache_dir.is_dir():
        return
    entries: list[tuple[int, str, Path, int]] = []
    total = 0
    try:
        with os.scandir(cache_dir) as it:
            for e in it:
                if not e.is_file() or not e.name.endswith(".bin"):
                    continue
                try:
                    st = e.stat()
                    total += st.st_size
                    entries.append((st.st_mtime_ns, e.name, Path(e.path), st.st_size))
                except OSError:
                    continue
    except OSError:
        return
    if total <= limit:
        return
    entries.sort(key=lambda x: (x[0], x[1]))
    for _, _, p_bin, sz in entries:
        if total <= limit:
            break
        try:
            p_bin.unlink(missing_ok=True)
            total -= sz
        except OSError:
            pass
        try:
            p_bin.with_suffix(".json").unlink(missing_ok=True)
        except OSError:
            pass


async def ffmpeg_cache_get(key: str) -> tuple[bytes, dict[str, Any]] | None:
    """Return cached ffmpeg output (bytes, meta_dict) from RAM or disk in 0 ms, or None."""
    cache_dir = _sync_ffmpeg_ram_dir()
    hit = _FFMPEG_RAM_CACHE.get(key)
    if hit is not None:
        _FFMPEG_RAM_CACHE.move_to_end(key)
        bin_path = cache_dir / f"{key}.bin"
        if bin_path.is_file():
            try:
                os.utime(bin_path, None)
            except OSError:
                pass
        return hit[0], dict(hit[1])
    bin_path = cache_dir / f"{key}.bin"
    meta_path = cache_dir / f"{key}.json"
    if not bin_path.is_file():
        return None

    def _read_disk() -> tuple[bytes | None, dict[str, Any]]:
        try:
            raw = bin_path.read_bytes()
            try:
                os.utime(bin_path, None)
            except OSError:
                pass
            meta_obj: dict[str, Any] = {}
            if meta_path.is_file():
                try:
                    loaded = json.loads(meta_path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        meta_obj = loaded
                except Exception:
                    pass
            return raw, meta_obj
        except OSError:
            return None, {}

    data, meta = await asyncio.to_thread(_read_disk)
    if data is not None and len(data) > 0:
        _store_ffmpeg_ram(key, data, meta)
        return data, meta
    return None


async def ffmpeg_cache_put(key: str, data: bytes, meta: dict[str, Any] | None = None) -> None:
    """Persist ffmpeg output (bytes, meta_dict) in RAM and LRU disk cache."""
    if not data:
        return
    cache_dir = _sync_ffmpeg_ram_dir()
    _store_ffmpeg_ram(key, data, meta)
    if len(data) > FFMPEG_DISK_CACHE_MAX_BYTES:
        return
    bin_path = cache_dir / f"{key}.bin"
    meta_path = cache_dir / f"{key}.json"

    def _write_disk() -> None:
        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            tmp_bin = bin_path.with_suffix(f".{os.getpid()}_{time.monotonic_ns()}.tmp")
            tmp_bin.write_bytes(data)
            os.replace(tmp_bin, bin_path)
            if meta:
                tmp_meta = meta_path.with_suffix(f".{os.getpid()}_{time.monotonic_ns()}.tmp")
                tmp_meta.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
                os.replace(tmp_meta, meta_path)
            _prune_ffmpeg_disk_cache(cache_dir)
        except OSError:
            pass

    await asyncio.to_thread(_write_disk)


def ffmpeg_exe() -> str | None:
    global _FFMPEG_EXE, _FFMPEG_CHECKED
    if _FFMPEG_CHECKED and _FFMPEG_EXE:
        return _FFMPEG_EXE
    import sys

    # 1. Check bundled PyInstaller _internal/imageio_ffmpeg/binaries directly first
    candidates: list[Path] = []
    meipass = getattr(sys, "_MEIPASS", None)
    if meipass:
        candidates.append(Path(meipass) / "imageio_ffmpeg" / "binaries")
    if getattr(sys, "frozen", False):
        exe_dir = Path(sys.executable).resolve().parent
        candidates.append(exe_dir / "_internal" / "imageio_ffmpeg" / "binaries")
        candidates.append(exe_dir / "imageio_ffmpeg" / "binaries")
    try:
        from maxtg.paths import data_dir

        candidates.append(data_dir() / "bin")
    except Exception:
        pass
    for bin_dir in candidates:
        try:
            if bin_dir.is_dir():
                for f in sorted(bin_dir.glob("ffmpeg*"), reverse=True):
                    if f.is_file() and f.suffix.lower() in (".exe", ""):
                        _FFMPEG_EXE = str(f)
                        _FFMPEG_CHECKED = True
                        return _FFMPEG_EXE
        except Exception:
            pass

    # 2. Try imageio_ffmpeg package
    try:
        import imageio_ffmpeg

        found = imageio_ffmpeg.get_ffmpeg_exe()
        if found and os.path.isfile(found):
            _FFMPEG_EXE = found
            _FFMPEG_CHECKED = True
            return _FFMPEG_EXE
    except Exception:
        pass

    # 3. Fallback to system PATH
    found_sys = shutil.which("ffmpeg")
    if found_sys:
        _FFMPEG_EXE = found_sys
        _FFMPEG_CHECKED = True
    return _FFMPEG_EXE


async def _ffmpeg(args: list[str], data: bytes, timeout: float = 600) -> bytes:
    exe = ffmpeg_exe()
    if not exe:
        raise RuntimeError("ffmpeg не найден (pip install imageio-ffmpeg)")
    async with _FFMPEG_SEM:
        proc = await asyncio.create_subprocess_exec(
            exe, "-hide_banner", "-loglevel", "error", "-i", "pipe:0", *args, "pipe:1",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await asyncio.wait_for(proc.communicate(data), timeout)
    if proc.returncode != 0 or not out:
        raise RuntimeError(f"ffmpeg: {err.decode(errors='replace')[-300:]}")
    return out


def ogg_opus_duration_ms(data: bytes) -> int | None:
    """Exact length of an OGG/Opus stream: last page granule position minus pre-skip, at 48 kHz."""
    head = data.find(b"OpusHead")
    last = data.rfind(b"OggS")
    if head < 0 or last < 0 or len(data) < last + 14 or len(data) < head + 12:
        return None
    pre_skip = struct.unpack_from("<H", data, head + 10)[0]
    granule = struct.unpack_from("<q", data, last + 6)[0]
    if granule <= 0:
        return None
    return max(1, round((granule - pre_skip) / 48))


async def to_max_voice(data: bytes) -> tuple[bytes, int | None]:
    """Any audio -> mono 48 kHz OGG/Opus that MAX accepts as a voice message, plus its duration in ms."""
    sha = hashlib.sha256(data).hexdigest()
    key = f"voice_ogg_{sha}"
    cached = await ffmpeg_cache_get(key)
    if cached is not None:
        out_bytes, meta = cached
        ms = meta.get("ms") if meta.get("ms") is not None else ogg_opus_duration_ms(out_bytes)
        return out_bytes, ms
    out = await _ffmpeg(["-vn", "-map_metadata", "-1", "-ac", "1", "-ar", "48000", "-c:a", "libopus", "-b:a", "32k",
                         "-application", "voip", "-f", "ogg"], data)
    ms = ogg_opus_duration_ms(out)
    await ffmpeg_cache_put(key, out, {"ms": ms})
    out_sha = hashlib.sha256(out).hexdigest()
    if out_sha != sha:
        await ffmpeg_cache_put(f"voice_ogg_{out_sha}", out, {"ms": ms})
    return out, ms


async def to_max_video_note(data: bytes) -> bytes:
    """Any video -> square H.264/AAC MP4 with the index up front (written to a temp file: MP4 needs seeking)."""
    import tempfile

    sha = hashlib.sha256(data).hexdigest()
    key = f"vnote_mp4_{sha}"
    cached = await ffmpeg_cache_get(key)
    if cached is not None:
        return cached[0]

    fd, path = tempfile.mkstemp(suffix=".mp4")
    os.close(fd)
    try:
        exe = ffmpeg_exe()
        if not exe:
            raise RuntimeError("ffmpeg не найден (pip install imageio-ffmpeg)")
        async with _FFMPEG_SEM:
            proc = await asyncio.create_subprocess_exec(
                exe, "-hide_banner", "-loglevel", "error", "-y", "-i", "pipe:0",
                "-vf", "crop='min(iw,ih)':'min(iw,ih)',scale=480:480", "-c:v", "libx264", "-preset", "veryfast",
                "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", path,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
            _, err = await asyncio.wait_for(proc.communicate(data), 600)
        if proc.returncode != 0:
            raise RuntimeError(f"ffmpeg: {err.decode(errors='replace')[-300:]}")
        def _read_out() -> bytes:
            with open(path, "rb") as f:
                return f.read()
        out = await asyncio.to_thread(_read_out)
        if out:
            await ffmpeg_cache_put(key, out)
            out_sha = hashlib.sha256(out).hexdigest()
            if out_sha != sha:
                await ffmpeg_cache_put(f"vnote_mp4_{out_sha}", out)
        return out
    finally:
        try:
            os.remove(path)
        except OSError:
            pass


WAVE_BARS = 80     # MAX stores a voice waveform as 80 bytes, 0..127 (seen in voices recorded by MAX apps)
WAVE_RANGE_DB = 40.0


async def voice_waveform(data: bytes) -> bytes:
    """Loudness per bar on a dB scale (quiet = 0, loudest bar = 127), like MAX's own clients draw it."""
    import math
    from array import array

    sha = hashlib.sha256(data).hexdigest()
    key = f"wave_{sha}"
    cached = await ffmpeg_cache_get(key)
    if cached is not None:
        return cached[0]

    pcm = await _ffmpeg(["-vn", "-ac", "1", "-ar", "8000", "-f", "s16le"], data)
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) // 2 * 2])
    n = len(samples)
    if n == 0:
        res = b"\x00" * WAVE_BARS
        await ffmpeg_cache_put(key, res)
        return res
    rms: list[float] = []
    for i in range(WAVE_BARS):
        chunk = samples[i * n // WAVE_BARS:(i + 1) * n // WAVE_BARS] or samples[min(i * n // WAVE_BARS, n - 1):][:1]
        rms.append(math.sqrt(sum(s * s for s in chunk) / len(chunk)))
    top = max(rms)
    if top <= 0:
        res = b"\x00" * WAVE_BARS
        await ffmpeg_cache_put(key, res)
        return res
    out = bytearray()
    for r in rms:
        db = 20 * math.log10(r / top) if r > 0 else -WAVE_RANGE_DB
        out.append(round(max(0.0, db + WAVE_RANGE_DB) / WAVE_RANGE_DB * 127))
    res = bytes(out)
    await ffmpeg_cache_put(key, res)
    return res

