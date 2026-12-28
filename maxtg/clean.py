"""
Hidden data out of every file before it goes to MAX — the recipient gets the picture / video / document, nothing
about where, on what and by whom it was made:

  photos     EXIF (GPS position, phone model, date, software), XMP, comments — gone; the picture keeps its rotation
  video/audio container metadata (location, device, encoder, title, date) — gone, without re-encoding
  documents  PDF: author, creator program, title/subject/keywords, XMP; Word/Excel/PowerPoint: author,
             «last modified by», company, manager, template
  names      photos and videos go out as photo.jpg / video.mp4 (camera names like IMG_20251005_1432 tell a date)

If a file cannot be read it is sent as it is (MAX would not take a broken file anyway), and the log says so.
"""

from __future__ import annotations

import asyncio
import io
import logging
import os
import re
import secrets
import string
import tempfile
import zipfile

logger = logging.getLogger(__name__)

OOXML = (".docx", ".docm", ".xlsx", ".xlsm", ".pptx", ".pptm", ".dotx", ".xltx", ".potx")


# ---------------------------------------------------------------------- photos
def photo(data: bytes) -> bytes:
    from PIL import Image, ImageOps

    try:
        img = Image.open(io.BytesIO(data))
        fmt = (img.format or "JPEG").upper()
        img = ImageOps.exif_transpose(img)  # keep how the photo looks, then drop the EXIF that rotated it
        out = io.BytesIO()
        if fmt in ("PNG", "WEBP") or img.mode in ("RGBA", "LA", "P"):
            if img.mode not in ("RGBA", "RGB", "L"):
                img = img.convert("RGBA")
            img.save(out, "PNG")  # keep transparency (stickers / PNG), drop metadata
        else:
            if img.mode not in ("RGB", "L"):
                img = img.convert("RGB")
            img.save(out, "JPEG", quality=93, optimize=True)  # only pixels: no EXIF / XMP / ICC comments
        return out.getvalue()
    except Exception as exc:  # noqa: BLE001
        logger.warning("фото не очищено от метаданных (%s) — отправляю как есть", exc)
        return data


def sticker(data: bytes, max_dim: int = 512) -> bytes:
    from PIL import Image, ImageOps

    try:
        img = Image.open(io.BytesIO(data))
        img = ImageOps.exif_transpose(img)
        if img.mode not in ("RGBA", "RGB", "L"):
            img = img.convert("RGBA")
        w, h = img.size
        if max_dim and (w > max_dim or h > max_dim):
            scale = max_dim / max(w, h)
            new_w = max(1, int(w * scale))
            new_h = max(1, int(h * scale))
            img = img.resize((new_w, new_h), Image.Resampling.LANCZOS)
        out = io.BytesIO()
        img.save(out, "WEBP", lossless=True, quality=100)
        return out.getvalue()
    except Exception as exc:  # noqa: BLE001
        logger.warning("стикер не очищен от метаданных (%s) — отправляю как есть", exc)
        return data


# ---------------------------------------------------------------------- video & audio
async def media(data: bytes, ext: str = ".mp4") -> bytes:
    """Container metadata off, streams copied as they are (fast, no quality loss)."""
    import hashlib
    from maxtg.media import _FFMPEG_SEM, ffmpeg_cache_get, ffmpeg_cache_put, ffmpeg_exe

    cache_key = ""
    if data:
        sha = hashlib.sha256(data).hexdigest()
        safe_ext = re.sub(r"[^a-zA-Z0-9]+", "", ext or "mp4") or "mp4"
        cache_key = f"clean_{sha}_{safe_ext}"
        hit = await ffmpeg_cache_get(cache_key)
        if hit is not None and hit[0]:
            return hit[0]

    exe = ffmpeg_exe()
    if not exe:
        logger.warning("ffmpeg не найден — метаданные видео не убраны")
        return data
    fd_in, src = tempfile.mkstemp(suffix=ext)
    fd_out, dst = tempfile.mkstemp(suffix=ext)
    os.close(fd_in)
    os.close(fd_out)
    try:
        def _write_src() -> None:
            with open(src, "wb") as f:
                f.write(data)
        await asyncio.to_thread(_write_src)
        args = [exe, "-hide_banner", "-loglevel", "error", "-y", "-i", src, "-map", "0", "-map_metadata", "-1",
                "-map_chapters", "-1", "-c", "copy"]
        if ext in (".mp4", ".mov", ".m4a", ".m4v"):
            args += ["-movflags", "+faststart"]
            args += ["-metadata:s", "handler_name=", "-metadata:s", "vendor_id="]
        async with _FFMPEG_SEM:
            proc = await asyncio.create_subprocess_exec(*args, dst, stdout=asyncio.subprocess.DEVNULL,
                                                        stderr=asyncio.subprocess.PIPE)
            _, err = await asyncio.wait_for(proc.communicate(), 600)
        if proc.returncode != 0:
            raise RuntimeError(err.decode(errors="replace")[-200:])
        def _read_dst() -> bytes:
            with open(dst, "rb") as f:
                return f.read()
        out = await asyncio.to_thread(_read_dst)
        if out and cache_key:
            await ffmpeg_cache_put(cache_key, out)
        return out or data
    except Exception as exc:  # noqa: BLE001
        logger.warning("метаданные видео/аудио не убраны (%s) — отправляю как есть", exc)
        return data
    finally:
        for p in (src, dst):
            try:
                os.remove(p)
            except OSError:
                pass



# ---------------------------------------------------------------------- documents
def document(data: bytes, filename: str) -> bytes:
    low = filename.lower()
    try:
        if low.endswith(".pdf"):
            return _pdf(data)
        if low.endswith(OOXML):
            return _ooxml(data)
    except Exception as exc:  # noqa: BLE001
        logger.warning("документ «%s» не очищен от метаданных (%s) — отправляю как есть", filename, exc)
    return data


def _pdf(data: bytes) -> bytes:
    import pymupdf

    doc = pymupdf.open(stream=data, filetype="pdf")
    try:
        if doc.needs_pass:
            return data  # a protected PDF cannot be rewritten
        doc.set_metadata({})
        doc.del_xml_metadata()
        return doc.tobytes(garbage=3, deflate=True)
    finally:
        doc.close()


_CORE_EMPTY = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
               '<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" '
               'xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" '
               'xmlns:dcmitype="http://purl.org/dc/dcmitype/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
               '</cp:coreProperties>')
_APP_TAGS = ("Company", "Manager", "Template", "HyperlinkBase", "Application", "AppVersion", "DocSecurity")


def _ooxml(data: bytes) -> bytes:
    """Word/Excel/PowerPoint: empty core properties (author, last modified by, dates, title) and no company/manager."""
    src = zipfile.ZipFile(io.BytesIO(data))
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for item in src.infolist():
            body = src.read(item.filename)
            if item.filename == "docProps/core.xml":
                body = _CORE_EMPTY.encode()
            elif item.filename == "docProps/app.xml":
                text = body.decode("utf-8", errors="replace")
                for tag in _APP_TAGS:
                    text = re.sub(rf"<{tag}>.*?</{tag}>|<{tag}\s*/>", "", text, flags=re.S)
                body = text.encode()
            elif item.filename == "docProps/custom.xml":
                continue  # custom properties can hold anything (client names, ids)
            dst.writestr(item, body)
    return out.getvalue()


# ---------------------------------------------------------------------- names
_RAND_FIRST = string.ascii_lowercase
_RAND_REST = string.ascii_lowercase + string.digits


def random_base(n: int = 8) -> str:
    """A short, clean, unpredictable base name — a letter then letters/digits (NOT a long hex hash)."""
    return secrets.choice(_RAND_FIRST) + "".join(secrets.choice(_RAND_REST) for _ in range(max(0, n - 1)))


def neutral_name(kind: str, name: str) -> str:
    """Give the file a name that is unique per send (so MAX never appends its own dedup digit to repeats).
    PDFs KEEP their real name and just get 4 random digits before «.pdf» (e.g. «Договор.pdf» → «Договор4821.pdf»),
    as the user asked — the name stays readable. Other documents get a short random name. Photos/videos go out with
    a plain fixed name (they attach by token, the name is not shown)."""
    if kind == "sticker":
        return "sticker.webp"
    if kind == "photo":
        return "photo.png" if name.lower().endswith(".png") else "photo.jpg"
    if kind in ("video", "video_note"):
        return "video.mp4"
    base, ext = os.path.splitext(name or "")
    ext = ext.lower()
    if ext == ".pdf":
        base = base.strip() or "файл"  # keep the real name, add 4 random digits before .pdf
        return f"{base}{secrets.randbelow(10000):04d}.pdf"
    return random_base() + ext


def _clean_story_button_text(button_text: str) -> str:
    """Strip supplementary-plane emojis and variation selectors that standard system fonts render as □ (tofu)."""
    raw = (button_text or "").strip()
    if not raw:
        return ""
    cleaned_chars: list[str] = []
    for ch in raw:
        cp = ord(ch)
        # Skip supplementary plane (emojis like 🔗 U+1F517), variation selectors, joiners, dingbats/misc symbols
        if cp > 0xFFFF or (0xFE00 <= cp <= 0xFE0F) or cp in (0x200D, 0x20E3) or (0x2600 <= cp <= 0x27BF):
            continue
        cleaned_chars.append(ch)
    text = re.sub(r"\s+", " ", "".join(cleaned_chars)).strip()
    return text or "Написать мне"


def parse_story_link_pos(pos: str | None) -> tuple[float, float, bool]:
    """Parse story button / clickable layer position into normalized (cx, cy, is_full_layer).
    Supports legacy presets ('bottom', 'center', 'top', 'full') as well as free 2D coordinates
    ('0.350,0.720' or 'full:0.350,0.720')."""
    import math

    raw = (pos or "bottom").strip().lower()
    is_full = False
    if raw == "full":
        return (0.50, 0.82, True)
    if raw.startswith("full:"):
        is_full = True
        raw = raw[5:].strip()
    if raw == "top":
        return (0.50, 0.20, is_full)
    if raw == "center":
        return (0.50, 0.50, is_full)
    if raw in ("bottom", ""):
        return (0.50, 0.82, is_full)
    if "," in raw:
        parts = raw.split(",", 1)
        try:
            fx = float(parts[0].strip())
            fy = float(parts[1].strip())
            if math.isfinite(fx) and math.isfinite(fy):
                cx = max(0.04, min(0.96, fx))
                cy = max(0.04, min(0.96, fy))
                return (cx, cy, is_full)
        except (ValueError, TypeError):
            pass
    return (0.50, 0.82, is_full)


def _render_story_pill_rgba(w: int, h: int, button_text: str, pos: str = "bottom"):
    """Render a transparent (w, h) RGBA layer with a crisp 2x-supersampled link button pill and vector link icon."""
    text = _clean_story_button_text(button_text)
    if not text or w < 64 or h < 64:
        return None
    from PIL import Image, ImageDraw, ImageFont

    cx_norm, cy_norm, _ = parse_story_link_pos(pos)

    # Render pill at 2x resolution for crisp anti-aliased vector icon, border, and typography
    scale = 2
    font_size = max(18, int(min(w, h) * 0.044)) * scale
    font = None
    for font_cand in (
        r"C:\Windows\Fonts\segoeuib.ttf",
        r"C:\Windows\Fonts\arialbd.ttf",
        r"C:\Windows\Fonts\segoeui.ttf",
        r"C:\Windows\Fonts\arial.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    ):
        if os.path.exists(font_cand):
            try:
                font = ImageFont.truetype(font_cand, font_size)
                break
            except Exception:
                pass
    if font is None:
        font = ImageFont.load_default()

    dummy = Image.new("RGBA", (16, 16), (0, 0, 0, 0))
    ddraw = ImageDraw.Draw(dummy)
    bbox = ddraw.textbbox((0, 0), text, font=font)
    tw = max(1, bbox[2] - bbox[0])
    th = max(1, bbox[3] - bbox[1])

    icon_d = int(font_size * 0.92)
    icon_gap = int(font_size * 0.38)
    content_w = icon_d + icon_gap + tw

    pad_x = max(24 * scale, int(font_size * 0.95))
    pad_y = max(14 * scale, int(font_size * 0.58))
    box_w = min(int(w * scale * 0.88), content_w + pad_x * 2)
    box_h = max(icon_d, th) + pad_y * 2
    margin = 12 * scale

    patch_w = box_w + margin * 2
    patch_h = box_h + margin * 2
    patch = Image.new("RGBA", (patch_w, patch_h), (0, 0, 0, 0))
    draw = ImageDraw.Draw(patch)

    x0, y0 = margin, margin
    x1, y1 = x0 + box_w, y0 + box_h
    radius = max(12 * scale, (y1 - y0) // 2)
    shadow_off = 4 * scale

    # Drop shadow + frosted white pill + accent blue border
    draw.rounded_rectangle([x0, y0 + shadow_off, x1, y1 + shadow_off], radius=radius, fill=(0, 0, 0, 105))
    border_w = max(2 * scale, font_size // 12)
    draw.rounded_rectangle(
        [x0, y0, x1, y1],
        radius=radius,
        fill=(255, 255, 255, 242),
        outline=(59, 130, 246, 255),
        width=border_w,
    )

    start_x = x0 + ((x1 - x0) - content_w) // 2
    center_y = (y0 + y1) // 2

    # Crisp vector icon: blue circle badge with clean diagonal external-link / message arrow (↗)
    ic_x0 = start_x
    ic_y0 = center_y - icon_d // 2
    ic_x1 = ic_x0 + icon_d
    ic_y1 = ic_y0 + icon_d
    draw.ellipse([ic_x0, ic_y0, ic_x1, ic_y1], fill=(37, 99, 235, 255))

    stroke = max(2 * scale, int(icon_d * 0.11))
    ax0 = ic_x0 + int(icon_d * 0.31)
    ay0 = ic_y0 + int(icon_d * 0.69)
    ax1 = ic_x0 + int(icon_d * 0.69)
    ay1 = ic_y0 + int(icon_d * 0.31)
    # Diagonal shaft
    draw.line([(ax0, ay0), (ax1, ay1)], fill=(255, 255, 255, 255), width=stroke)
    # Top-right arrowhead
    head_len = int(icon_d * 0.28)
    draw.line([(ax1 - head_len, ay1), (ax1, ay1)], fill=(255, 255, 255, 255), width=stroke)
    draw.line([(ax1, ay1), (ax1, ay1 + head_len)], fill=(255, 255, 255, 255), width=stroke)

    tx = start_x + icon_d + icon_gap - bbox[0]
    ty = center_y - th // 2 - bbox[1]
    draw.text((tx, ty), text, font=font, fill=(29, 78, 216, 255))

    # Downsample 2x patch onto (w, h) overlay canvas
    dst_pw = max(1, patch_w // scale)
    dst_ph = max(1, patch_h // scale)
    patch_small = patch.resize((dst_pw, dst_ph), Image.Resampling.LANCZOS)

    overlay = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    cx = int(round(w * cx_norm))
    cy = int(round(h * cy_norm))
    paste_x = max(0, min(w - dst_pw, cx - dst_pw // 2))
    paste_y = max(0, min(h - dst_ph, cy - dst_ph // 2))
    overlay.paste(patch_small, (paste_x, paste_y), patch_small)
    return overlay


def render_story_overlay(data: bytes, button_text: str, pos: str = "bottom") -> bytes:
    """Optionally draw a sleek rounded link-button pill onto a photo story at the normalized link layer coordinates."""
    if not (button_text or "").strip():
        return data
    from PIL import Image, ImageOps

    try:
        img = Image.open(io.BytesIO(data))
        img = ImageOps.exif_transpose(img).convert("RGBA")
        w, h = img.size
        overlay = _render_story_pill_rgba(w, h, button_text, pos)
        if overlay is None:
            return data
        combined = Image.alpha_composite(img, overlay).convert("RGB")
        out = io.BytesIO()
        combined.save(out, "JPEG", quality=93, optimize=True)
        return out.getvalue()
    except Exception as exc:  # noqa: BLE001
        logger.warning("не удалось нарисовать кнопку на сторис (%s) — отправляю без плашки", exc)
        return data


MAX_STORY_VIDEO_SEC = 50.0


async def story_video_parts(
    data: bytes,
    ext: str = ".mp4",
    button_text: str | None = None,
    pos: str = "bottom",
    max_part_sec: float = MAX_STORY_VIDEO_SEC,
    force_full_probe: bool = False,
    strict_canvas: bool = False,
) -> list[tuple[bytes, int, int, int]]:
    """Transcode a story video to universal H.264/AAC MP4 (yuv420p, CFR, faststart, capped bitrate) with optional button overlay.
    If the video is longer than max_part_sec (50s), automatically splits it into N equal parts (each <= max_part_sec).
    When strict_canvas=True, pads any aspect ratio onto an exact 720x1280 (9:16) vertical canvas at Main@L3.1.
    Returns a list of (mp4_bytes, width, height, duration_ms) for each part in chronological order."""
    import math
    from maxtg.media import _FFMPEG_SEM, ffmpeg_exe

    exe = ffmpeg_exe()
    if not exe:
        logger.warning("ffmpeg не найден — видео сторис отправляется без перекодирования")
        return [(data, 720, 1280, 5000)]

    in_ext = ext if ext in (".mp4", ".mov", ".webm", ".mkv", ".m4v", ".avi", ".3gp") else ".mp4"
    fd_in, src = tempfile.mkstemp(suffix=in_ext)
    os.close(fd_in)
    ov_path: str | None = None
    part_paths: list[str] = []
    limit_sec = max(5.0, min(55.0, float(max_part_sec or MAX_STORY_VIDEO_SEC)))

    async def _probe_encoded_mp4(mp4_path: str, fallback_w: int, fallback_h: int, fallback_ms: int) -> tuple[int, int, int]:
        try:
            async with _FFMPEG_SEM:
                p_out = await asyncio.create_subprocess_exec(
                    exe,
                    "-hide_banner",
                    "-i",
                    mp4_path,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                _, p_err = await asyncio.wait_for(p_out.communicate(), 30)
            txt = p_err.decode("utf-8", errors="replace")
            pw, ph, pms = fallback_w, fallback_h, fallback_ms
            m_wh = re.search(r"Stream #0:\d+.*?: Video:.*?\s(\d{2,5})x(\d{2,5})\b", txt)
            if m_wh:
                pw = max(2, int(m_wh.group(1)) & ~1)
                ph = max(2, int(m_wh.group(2)) & ~1)
            m_du = re.search(r"Duration\s*:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", txt)
            if m_du:
                d_sec = int(m_du.group(1)) * 3600.0 + int(m_du.group(2)) * 60.0 + float(m_du.group(3))
                if d_sec > 0.2:
                    pms = max(1000, int(round(d_sec * 1000)))
            return pw, ph, pms
        except Exception:
            return fallback_w, fallback_h, fallback_ms

    try:
        def _write_src() -> None:
            with open(src, "wb") as f:
                f.write(data)

        await asyncio.to_thread(_write_src)

        if strict_canvas:
            scale_vf = (
                "scale=720:1280:force_original_aspect_ratio=decrease,"
                "pad=720:1280:(ow-iw)/2:(oh-ih)/2:black,setsar=1"
            )
        else:
            scale_vf = "scale=min(720\\,iw):min(1280\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"

        # 1. Fast 1-frame probe to get post-rotation, post-scale dimensions, duration, and audio presence
        async with _FFMPEG_SEM:
            probe_proc = await asyncio.create_subprocess_exec(
                exe,
                "-hide_banner",
                "-i",
                src,
                "-map",
                "0:V:0",
                "-frames:v",
                "1",
                "-vf",
                scale_vf,
                "-f",
                "null",
                "-",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            _, probe_err = await asyncio.wait_for(probe_proc.communicate(), 120)
        probe_txt = probe_err.decode("utf-8", errors="replace")

        width, height = 720, 1280
        if not strict_canvas:
            out_idx_dim = probe_txt.find("Output #0")
            search_sec = probe_txt[out_idx_dim:] if out_idx_dim >= 0 else probe_txt
            m_dim = re.search(r"Stream #0:\d+.*?: Video:.*?\s(\d{2,5})x(\d{2,5})\b", search_sec)
            if not m_dim and out_idx_dim >= 0:
                m_dim = re.search(r"Stream #0:\d+.*?: Video:.*?\s(\d{2,5})x(\d{2,5})\b", probe_txt)
            if m_dim:
                width = max(2, int(m_dim.group(1)) & ~1)
                height = max(2, int(m_dim.group(2)) & ~1)

        out_idx = probe_txt.find("Output #0")
        in_sec = probe_txt[:out_idx] if out_idx > 0 else probe_txt
        detected_durs: list[float] = []
        for m_d in re.finditer(r"(?:Duration|DURATION)\s*:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", in_sec):
            dh = int(m_d.group(1))
            dm = int(m_d.group(2))
            ds = float(m_d.group(3))
            detected_durs.append(dh * 3600.0 + dm * 60.0 + ds)

        total_dur_sec = max(detected_durs) if detected_durs else 0.0

        # Fallback packet-copy duration scan if header duration is missing, suspiciously short for a large file, or forced
        if force_full_probe or total_dur_sec <= 0.5 or (total_dur_sec <= 5.5 and len(data) > 1_500_000):
            async with _FFMPEG_SEM:
                dur_proc = await asyncio.create_subprocess_exec(
                    exe,
                    "-hide_banner",
                    "-i",
                    src,
                    "-map",
                    "0:V:0",
                    "-c",
                    "copy",
                    "-f",
                    "null",
                    "-",
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                _, dur_err = await asyncio.wait_for(dur_proc.communicate(), 120)
            dur_txt = dur_err.decode("utf-8", errors="replace")
            m_times = list(re.finditer(r"time=\s*(\d+):(\d+):(\d+(?:\.\d+)?)", dur_txt))
            if m_times:
                mt = m_times[-1]
                scan_dur = int(mt.group(1)) * 3600.0 + int(mt.group(2)) * 60.0 + float(mt.group(3))
                total_dur_sec = max(total_dur_sec, scan_dur)

        if total_dur_sec <= 0.5:
            total_dur_sec = 5.0

        has_audio = bool(re.search(r"Stream #0:\d+.*?: Audio:", in_sec))

        # 2. Optional button pill overlay PNG
        if button_text and button_text.strip():
            overlay_img = await asyncio.to_thread(_render_story_pill_rgba, width, height, button_text.strip(), pos)
            if overlay_img is not None:
                fd_ov, ov_path = tempfile.mkstemp(suffix=".png")
                os.close(fd_ov)
                await asyncio.to_thread(overlay_img.save, ov_path, "PNG")

        # 3. Determine equal split parts if video is longer than limit_sec
        if total_dur_sec > limit_sec:
            num_parts = max(2, int(math.ceil(total_dur_sec / limit_sec)))
            part_dur_sec = total_dur_sec / num_parts
            logger.info(
                "видео для сторис (%.1f сек > %.0f сек) будет разбито на %d равных частей по %.1f сек",
                total_dur_sec,
                limit_sec,
                num_parts,
                part_dur_sec,
            )
        else:
            num_parts = 1
            part_dur_sec = total_dur_sec

        crf_val = "24" if strict_canvas else "23"
        maxrate_val = "2200k" if strict_canvas else "3500k"
        bufsize_val = "4400k" if strict_canvas else "7000k"
        level_val = "3.1" if strict_canvas else "4.0"

        def _build_encode_args(
            dst_part: str, start_sec: float, seg_dur_sec: float, use_audio: bool, use_ov: str | None
        ) -> list[str]:
            a: list[str] = [exe, "-hide_banner", "-loglevel", "error", "-y", "-fflags", "+genpts"]
            if start_sec > 0.001:
                a += ["-ss", f"{start_sec:.3f}"]
            a += ["-i", src]
            if use_ov:
                a += ["-i", use_ov]
                if not use_audio:
                    a += ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=44100"]
                fc = f"[0:V:0]{scale_vf}[v0];[v0][1:v]overlay=0:0:format=auto,format=yuv420p[vout]"
                a += ["-filter_complex", fc, "-map", "[vout]"]
                if use_audio:
                    a += ["-map", "0:a:0?"]
                else:
                    a += ["-map", "2:a:0", "-shortest"]
            else:
                if not use_audio:
                    a += ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=44100"]
                a += ["-map", "0:V:0", "-vf", f"{scale_vf},format=yuv420p"]
                if use_audio:
                    a += ["-map", "0:a:0?"]
                else:
                    a += ["-map", "1:a:0", "-shortest"]

            a += [
                "-t",
                f"{seg_dur_sec:.3f}",
                "-avoid_negative_ts",
                "make_zero",
                "-map_metadata",
                "-1",
                "-map_chapters",
                "-1",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                crf_val,
                "-maxrate",
                maxrate_val,
                "-bufsize",
                bufsize_val,
                "-pix_fmt",
                "yuv420p",
                "-profile:v",
                "main",
                "-level",
                level_val,
                "-r",
                "30",
                "-g",
                "60",
                "-fps_mode",
                "cfr",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                "-ar",
                "44100",
                "-ac",
                "2",
                "-movflags",
                "+faststart",
                dst_part,
            ]
            return a

        results: list[tuple[bytes, int, int, int]] = []
        for idx in range(num_parts):
            start_sec = idx * part_dur_sec
            # Cap each encoded segment at limit_sec so container + audio frame rounding never exceeds MAX's limit
            seg_dur_sec = min(part_dur_sec, limit_sec)
            seg_dur_ms = max(1000, int(round(seg_dur_sec * 1000)))

            fd_part, dst_part = tempfile.mkstemp(suffix=".mp4")
            os.close(fd_part)
            part_paths.append(dst_part)

            args = _build_encode_args(dst_part, start_sec, seg_dur_sec, has_audio, ov_path)
            async with _FFMPEG_SEM:
                proc = await asyncio.create_subprocess_exec(
                    *args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
                )
                _, err = await asyncio.wait_for(proc.communicate(), 600)

            # If audio decoding or overlay failed, retry with synthetic silent audio so splitting still succeeds
            if proc.returncode != 0 and has_audio:
                logger.warning(
                    "story_video_parts: ошибка аудио в части %d/%d, повтор с тихой дорожкой",
                    idx + 1,
                    num_parts,
                )
                args_retry = _build_encode_args(dst_part, start_sec, seg_dur_sec, False, ov_path)
                async with _FFMPEG_SEM:
                    proc = await asyncio.create_subprocess_exec(
                        *args_retry, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
                    )
                    _, err = await asyncio.wait_for(proc.communicate(), 600)

            if proc.returncode != 0 and ov_path:
                args_retry2 = _build_encode_args(dst_part, start_sec, seg_dur_sec, False, None)
                async with _FFMPEG_SEM:
                    proc = await asyncio.create_subprocess_exec(
                        *args_retry2, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
                    )
                    _, err = await asyncio.wait_for(proc.communicate(), 600)

            if proc.returncode != 0:
                raise RuntimeError(err.decode("utf-8", errors="replace")[-300:])

            def _read_part(p: str = dst_part) -> bytes:
                with open(p, "rb") as f:
                    return f.read()

            out_bytes = await asyncio.to_thread(_read_part)
            if not out_bytes:
                raise RuntimeError(f"empty ffmpeg output for story part {idx + 1}/{num_parts}")
            actual_w, actual_h, actual_dur_ms = await _probe_encoded_mp4(dst_part, width, height, seg_dur_ms)
            results.append((out_bytes, actual_w, actual_h, actual_dur_ms))

        return results
    except Exception as exc:  # noqa: BLE001
        logger.warning("перекодирование видео для сторис не удалось (%s) — использую резервную обрезку до %.0fс", exc, limit_sec)
        try:
            fd_fb, dst_fb = tempfile.mkstemp(suffix=".mp4")
            os.close(fd_fb)
            part_paths.append(dst_fb)
            fb_args = [
                exe,
                "-hide_banner",
                "-loglevel",
                "error",
                "-y",
                "-i",
                src,
                "-f",
                "lavfi",
                "-i",
                "anullsrc=channel_layout=stereo:sample_rate=44100",
                "-t",
                f"{limit_sec:.1f}",
                "-map",
                "0:V:0",
                "-map",
                "1:a:0",
                "-shortest",
                "-vf",
                "scale=720:1280:force_original_aspect_ratio=decrease,pad=720:1280:(ow-iw)/2:(oh-ih)/2:black,setsar=1,format=yuv420p",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "24",
                "-maxrate",
                "2200k",
                "-bufsize",
                "4400k",
                "-profile:v",
                "main",
                "-level",
                "3.1",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                "-ar",
                "44100",
                "-ac",
                "2",
                "-movflags",
                "+faststart",
                dst_fb,
            ]
            async with _FFMPEG_SEM:
                p_fb = await asyncio.create_subprocess_exec(
                    *fb_args, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
                )
                await asyncio.wait_for(p_fb.communicate(), 300)
            if p_fb.returncode == 0 and os.path.exists(dst_fb) and os.path.getsize(dst_fb) > 0:
                fb_bytes = await asyncio.to_thread(lambda: open(dst_fb, "rb").read())
                fb_w, fb_h, fb_ms = await _probe_encoded_mp4(dst_fb, 720, 1280, int(round(limit_sec * 1000)))
                return [(fb_bytes, fb_w, fb_h, fb_ms)]
        except Exception:
            pass
        fallback = await media(data, in_ext)
        return [(fallback, 720, 1280, 5000)]
    finally:
        for p in (src, ov_path, *part_paths):
            if p:
                try:
                    os.remove(p)
                except OSError:
                    pass


async def story_video(
    data: bytes,
    ext: str = ".mp4",
    button_text: str | None = None,
    pos: str = "bottom",
) -> tuple[bytes, int, int, int]:
    """Transcode a single story video (or return the first part if split).
    Prefer story_video_parts() when publishing stories so videos >60s are posted as multiple stories."""
    parts = await story_video_parts(data, ext=ext, button_text=button_text, pos=pos)
    return parts[0]


