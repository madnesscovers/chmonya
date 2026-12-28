"""Where the program keeps its local data (logs, sessions, archive, settings) per operating system."""

from __future__ import annotations

import os
import sys
from pathlib import Path

APP = "tg_desktop_bridge"


def data_dir() -> Path:
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or (Path.home() / "AppData" / "Local")
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Application Support"
    else:
        base = os.environ.get("XDG_DATA_HOME") or (Path.home() / ".local" / "share")
    return Path(base) / APP
