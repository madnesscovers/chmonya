# PyInstaller spec — builds TG-Desktop onedir executable (dist/TG-Desktop/TG-Desktop.exe).
import sys
from PyInstaller.utils.hooks import collect_data_files, collect_dynamic_libs, collect_submodules

datas = [("maxtg/web/index.html", "maxtg/web"), ("app.ico", ".")]
datas += collect_data_files("certifi")
for opt_pkg in ("imageio_ffmpeg", "speech_recognition"):
    try:
        datas += collect_data_files(opt_pkg)
    except Exception:
        pass

binaries = []
for pkg in ("pymupdf", "cryptg"):
    try:
        binaries += collect_dynamic_libs(pkg)
    except Exception:
        pass

if sys.platform == "win32":
    import os
    from pathlib import Path
    sys32 = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32"
    for dll_name in (
        "vcruntime140_threads.dll",
        "vcruntime140.dll",
        "vcruntime140_1.dll",
        "msvcp140.dll",
        "msvcp140_1.dll",
        "msvcp140_2.dll",
        "msvcp140_atomic_wait.dll",
        "msvcp140_codecvt_ids.dll",
    ):
        dll_file = sys32 / dll_name
        if dll_file.is_file():
            binaries.append((str(dll_file), "."))

if sys.platform == "win32":
    hiddenimports = [
        "keyring.backends.Windows",
        "win32ctypes.pywin32",
        "cryptography.hazmat.primitives.kdf.argon2",
        "cryptography.hazmat.primitives.kdf.pbkdf2",
    ]
elif sys.platform == "darwin":
    hiddenimports = ["keyring.backends.macOS", "cryptography.hazmat.primitives.kdf.argon2"]
else:
    hiddenimports = ["keyring.backends.SecretService", "keyring.backends.kwallet", "cryptography.hazmat.primitives.kdf.argon2"]

for mod_name in ("aiogram", "telethon", "python_socks", "segno", "PIL", "maxtg"):
    try:
        hiddenimports += collect_submodules(mod_name)
    except Exception:
        pass
try:
    hiddenimports += collect_submodules("speech_recognition")
except Exception:
    pass

a = Analysis(
    ["start.py"],
    pathex=["."],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    runtime_hooks=[],
    excludes=["pytest", "PyInstaller", "torch", "torchvision", "torchaudio", "easyocr"],
    noarchive=False,
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name="TG-Desktop",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon="app.ico",
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=False,
    name="TG-Desktop",
)
