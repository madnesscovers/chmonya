"""
Speech-to-text recognition for voice messages (голосовые) and round video notes (кружки).
Uses ffmpeg to convert any audio/video container to 16kHz mono WAV,
then uses SpeechRecognition (Google STT) for transcription.
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import tempfile
import time

logger = logging.getLogger(__name__)


def transcribe_sync(data: bytes, ext: str = ".ogg") -> str:
    """Extract audio from bytes and transcribe speech to text."""
    if not data:
        return ""
    from maxtg.media import ffmpeg_exe
    import speech_recognition as sr

    exe = ffmpeg_exe()
    if not exe:
        logger.warning("ffmpeg не найден — расшифровка аудио невозможна")
        return ""

    fd_in, src = tempfile.mkstemp(suffix=ext)
    fd_out, dst = tempfile.mkstemp(suffix=".wav")
    try:
        with os.fdopen(fd_in, "wb") as f:
            f.write(data)
        os.close(fd_out)

        # Convert to 16kHz mono 16-bit PCM WAV
        cmd = [
            exe, "-y", "-i", src,
            "-vn", "-ac", "1", "-ar", "16000",
            "-c:a", "pcm_s16le", "-f", "wav", dst
        ]
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=45)
        if res.returncode != 0:
            err = res.stderr.decode("utf-8", "replace")[-200:]
            logger.warning("ffmpeg ошибка при подготовке аудио: %s", err)
            return ""

        r = sr.Recognizer()
        def recognize(audio) -> str:
            # Google's free endpoint rate-limits / drops connections under load; retry transient errors once
            # before giving up, but return "" at once for genuine «no speech» (UnknownValueError).
            for attempt in range(2):
                try:
                    return (r.recognize_google(audio, language="ru-RU") or "").strip()
                except sr.UnknownValueError:
                    return ""
                except sr.RequestError as exc:
                    logger.warning("Google STT недоступен (попытка %d/2): %s", attempt + 1, exc)
                    time.sleep(1.0)
                except Exception as exc:
                    logger.warning("Google STT ошибка: %s", exc)
                    return ""
            return ""

        with sr.AudioFile(dst) as source:
            dur = getattr(source, "DURATION", 0.0)
            if dur <= 60.0:
                return recognize(r.record(source))
            else:
                chunks: list[str] = []
                offset = 0.0
                while offset < dur:
                    chunk_dur = min(50.0, dur - offset)
                    with sr.AudioFile(dst) as chunk_src:
                        audio = r.record(chunk_src, offset=offset, duration=chunk_dur)
                    part = recognize(audio)
                    if part:
                        chunks.append(part)
                    offset += chunk_dur
                return " ".join(chunks).strip()
    except Exception as exc:
        logger.warning("Ошибка расшифровки аудио: %s", exc)
        return ""
    finally:
        for p in (src, dst):
            try:
                if os.path.exists(p):
                    os.remove(p)
            except OSError:
                pass


async def transcribe(data: bytes, ext: str = ".ogg") -> str:
    """Asynchronous wrapper for transcribe_sync."""
    return await asyncio.to_thread(transcribe_sync, data, ext)
