"""
Publish a new version (dev machine only): bump the version, build MAX-Telegram.exe, create a GitHub
release and upload the exe as its asset. Servers then self-update from it (see maxtg/updater.py).

    set GITHUB_TOKEN=ghp_...            (a token with «repo» scope — only needed here, never on servers)
    python max2tg.py publish --notes-file notes.md           (bumps the patch version)
    python max2tg.py publish 1.4.0 --notes "- что изменилось"  (explicit version)

The notes (required) become the GitHub release body AND are prepended to the «История изменений» section of README.md.

The target repo is vault UPDATE_REPO (or the GITHUB_REPO env var), e.g. «myname/max-tg-releases». Make it
PUBLIC so servers download the asset without a token.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

from maxtg import updater, vault
from maxtg.paths import data_dir

API = "https://api.github.com"
TOKEN_FILE = data_dir() / "github_token.txt"  # alternative to the GITHUB_TOKEN env var (one line, plaintext)


def _token() -> str | None:
    t = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if t:
        return t.strip()
    candidates = [TOKEN_FILE]
    local_app = os.environ.get("LOCALAPPDATA")
    if local_app:
        candidates.append(Path(local_app) / "max_tg_bridge" / "github_token.txt")
    for tf in candidates:
        try:
            if tf.is_file():
                val = tf.read_text(encoding="utf-8").strip()
                if val:
                    return val
        except OSError:
            continue
    return None
ASSET_NAME = "TG-Desktop.zip"          # onedir build, zipped (exe + _internal at the zip root)
PATCH_ASSET_NAME = "TG-Desktop-Patch.zip"  # fast differential patch (exe + web + base_library.zip + root dlls)
ROOT = Path(__file__).resolve().parent.parent
VERSION_FILE = ROOT / "maxtg" / "version.py"
DIST_DIR = ROOT / "dist" / "TG-Desktop"   # PyInstaller onedir output folder
ZIP_PATH = ROOT / "dist" / ASSET_NAME
PATCH_ZIP_PATH = ROOT / "dist" / PATCH_ASSET_NAME


def _cur_version() -> str:
    m = re.search(r'VERSION\s*=\s*"([^"]+)"', VERSION_FILE.read_text(encoding="utf-8"))
    return m.group(1) if m else "0.0.0"


def _bump(v: str) -> str:
    parts = [int(x) for x in re.findall(r"\d+", v)[:3]] + [0, 0, 0]
    return f"{parts[0]}.{parts[1]}.{parts[2] + 1}"


def _cur_build_rev() -> int:
    try:
        m = re.search(r"BUILD_REV\s*=\s*(\d+)", VERSION_FILE.read_text(encoding="utf-8"))
        return int(m.group(1)) if m else 0
    except OSError:
        return 0


def _write_version(v: str, build_rev: int = 0) -> None:
    import base64
    import hashlib
    import zlib
    try:  # fingerprint and embed the page so the exe can self-heal if disk/extracted index.html is ever stale
        raw_web = (ROOT / "maxtg" / "web" / "index.html").read_bytes()
        sha = hashlib.sha256(raw_web).hexdigest()[:16]
        gz_b64 = base64.b64encode(zlib.compress(raw_web, level=9)).decode("ascii")
    except OSError:
        sha = ""
        gz_b64 = ""
    VERSION_FILE.write_text(
        '"""The program version. Bumped automatically by ``python max2tg.py publish``; the running .exe compares\n'
        'this to the latest GitHub release to decide whether to self-update."""\n\n'
        f'VERSION = "{v}"\n'
        f'BUILD_REV = {build_rev}\n'
        f'WEB_SHA = "{sha}"  # sha256[:16] of maxtg/web/index.html at build time — lets the exe detect a stale extracted page\n'
        f'WEB_GZ_B64 = "{gz_b64}"\n',
        encoding="utf-8",
    )


def _update_readme(version: str, notes: str) -> None:
    """Prepend «### vX.Y.Z — date + notes» to the «## История изменений» section of README.md (created if absent)."""
    import datetime
    readme = ROOT / "README.md"
    text = readme.read_text(encoding="utf-8") if readme.is_file() else "# TG-Desktop\n"
    entry = f"### v{version} — {datetime.date.today():%d.%m.%Y}\n\n{notes.replace(chr(13), '')}\n\n"
    head = "## История изменений"
    if head in text:
        i = text.index(head) + len(head)
        text = text[:i] + "\n\n" + entry + text[i:].lstrip("\n")
    else:
        text = text.rstrip() + "\n\n" + head + "\n\n" + entry
    readme.write_text(text, encoding="utf-8")


def _api(url: str, token: str, data: dict | None = None, raw: bytes | None = None,
         ctype: str = "application/json") -> dict:
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
               "User-Agent": "max2tg-publish", "X-GitHub-Api-Version": "2022-11-28"}
    body = raw if raw is not None else (json.dumps(data).encode() if data is not None else None)
    if body is not None:
        headers["Content-Type"] = ctype
    req = urllib.request.Request(url, data=body, headers=headers, method="POST" if body is not None else "GET")
    with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310 (fixed https GitHub host)
        return json.loads(resp.read().decode())


def main(argv: list[str]) -> int:
    try:  # the Windows console is often cp1251 and chokes on → … ✅ — print UTF-8 instead
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        pass
    notes = ""
    silent = False
    upload_only = False
    argv = list(argv)
    if "--silent" in argv:
        argv.remove("--silent")
        silent = True
    if "--upload-only" in argv:
        argv.remove("--upload-only")
        upload_only = True
    for flag in ("--notes", "--notes-file"):
        if flag in argv:
            i = argv.index(flag)
            val = argv[i + 1] if i + 1 < len(argv) else ""
            del argv[i:i + 2]
            notes = Path(val).read_text(encoding="utf-8").strip() if flag == "--notes-file" else val.strip()
    if not notes and not silent:
        print("Не заданы заметки релиза. Укажите, что изменилось: --notes \"- пункт 1\\n- пункт 2\" или --notes-file файл.md"); return 1
    notes = notes.replace("\\n", "\n")
    token = _token()
    repo = (argv[1] if len(argv) > 1 and "/" in argv[1] else None) \
        or vault.get(vault.UPDATE_REPO) or os.environ.get("GITHUB_REPO") or updater.DEFAULT_REPO
    if not token:
        print(f"Нет токена. Задайте GITHUB_TOKEN или впишите токен в файл {TOKEN_FILE}."); return 1
    if not repo:
        print("Не задан репозиторий. Задайте его: python tg2tg.py update-repo <owner/repo>  (или env GITHUB_REPO)."); return 1
    ver_arg = next((a for a in argv[1:] if re.fullmatch(r"\d+\.\d+(?:\.\d+)?", a)), None)
    cur_v = _cur_version()
    cur_rev = _cur_build_rev()
    if ver_arg is None and cur_rev > 0:
        new_version = cur_v
        build_rev = cur_rev + 1
    elif ver_arg and ver_arg == cur_v:
        new_version = ver_arg
        build_rev = cur_rev + 1
    else:
        new_version = ver_arg or _bump(cur_v)
        build_rev = 0
    tag_version = f"{new_version}-{build_rev}" if build_rev else new_version

    if upload_only and ZIP_PATH.is_file() and PATCH_ZIP_PATH.is_file():
        new_version = _cur_version()
        build_rev = _cur_build_rev()
        tag_version = f"{new_version}-{build_rev}" if build_rev else new_version
        data = ZIP_PATH.read_bytes()
        patch_data = PATCH_ZIP_PATH.read_bytes()
        print(f"Использую готовую сборку v{tag_version}: полный {len(data) // 1024 // 1024} МБ, патч {len(patch_data) // 1024 // 1024} МБ")
    else:
        print(f"Версия: {cur_v} → {new_version}" + (f" (ревизия {build_rev}, тег v{tag_version})" if build_rev else ""))
        _write_version(new_version, build_rev=build_rev)
        if notes and not silent:
            _update_readme(tag_version, notes)

        print("Сборка (onedir)…")
        import shutil
        import time
        dist_root = ROOT / "dist"
        out_dir = DIST_DIR
        if DIST_DIR.exists():
            for _attempt in range(3):
                try:
                    shutil.rmtree(DIST_DIR)
                    break
                except OSError:
                    time.sleep(0.25)
            if DIST_DIR.exists():
                dist_root = ROOT / "build" / "dist_out"
                if dist_root.exists():
                    shutil.rmtree(dist_root, ignore_errors=True)
                out_dir = dist_root / "TG-Desktop"
        subprocess.run([sys.executable, "-m", "PyInstaller", "--noconfirm", "--clean",
                        "--distpath", str(dist_root), "--workpath", "build/pyi", "tg2tg.spec"], cwd=str(ROOT), check=True)
        if not (out_dir / "TG-Desktop.exe").is_file():
            print(f"Сборка не дала {out_dir}/TG-Desktop.exe"); return 1
        print("Упаковка в zip (полный релиз)…")
        import zipfile
        if ZIP_PATH.exists():
            ZIP_PATH.unlink()
        shutil.make_archive(str(ZIP_PATH.with_suffix("")), "zip", root_dir=str(out_dir))
        data = ZIP_PATH.read_bytes()

        print("Упаковка быстрого патча (TG-Desktop-Patch.zip)…")
        if PATCH_ZIP_PATH.exists():
            PATCH_ZIP_PATH.unlink()
        skip_patch_dirs = {"speech_recognition", "imageio_ffmpeg"}
        with zipfile.ZipFile(PATCH_ZIP_PATH, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as pz:
            pz.write(out_dir / "TG-Desktop.exe", "TG-Desktop.exe")
            internal_dir = out_dir / "_internal"
            if internal_dir.is_dir():
                for f in internal_dir.rglob("*"):
                    if f.is_file():
                        rel_parts = f.relative_to(internal_dir).parts
                        if rel_parts and rel_parts[0] in skip_patch_dirs:
                            continue
                        rel_p = f.relative_to(internal_dir).as_posix()
                        pz.write(f, f"_internal/{rel_p}")
        patch_data = PATCH_ZIP_PATH.read_bytes()
        print(f"Размеры: полный {len(data) // 1024 // 1024} МБ, быстрый патч {len(patch_data) // 1024 // 1024} МБ")

    print(f"Создаю релиз v{tag_version} (отображается как v{tag_version}) в {repo}…")
    rel = None
    try:
        rel = _api(f"{API}/repos/{repo}/releases", token,
                   {"tag_name": f"v{tag_version}", "name": f"v{tag_version}",
                    "body": notes, "make_latest": "true"})
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode(errors="ignore")[:300]
        if exc.code >= 500 or exc.code == 422:
            import time as _t
            _t.sleep(1.5)
            try:
                rel = _api(f"{API}/repos/{repo}/releases/tags/v{tag_version}", token)
                print(f"Релиз v{tag_version} уже создан на GitHub (id={rel.get('id')}), продолжаю загрузку файлов…")
            except Exception:
                rel = None
        if rel is None:
            print(f"Не удалось создать релиз: {exc} — {err_body}"); return 1

    base_upload = rel["upload_url"].split("{")[0]

    # Upload Fast Patch asset first
    upload_patch = f"{base_upload}?name={PATCH_ASSET_NAME}"
    print(f"Загружаю {PATCH_ASSET_NAME} ({len(patch_data) // 1024 // 1024} МБ)…")
    _api(upload_patch, token, raw=patch_data, ctype="application/octet-stream")

    # Upload Full Asset
    upload_full = f"{base_upload}?name={ASSET_NAME}"
    print(f"Загружаю {ASSET_NAME} ({len(data) // 1024 // 1024} МБ)…")
    _api(upload_full, token, raw=data, ctype="application/octet-stream")

    print(f"✅ Опубликовано: https://github.com/{repo}/releases/tag/v{tag_version}")
    print("Серверы обновятся командой /update в боте (существующие клиенты скачают быстрый патч).")
    return 0
