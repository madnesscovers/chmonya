"""
Entry point for TG-Desktop (packaged exe and source launcher).

  (no argument)  -> opens the Desktop GUI window
  --autostart    -> opens the Desktop GUI window and starts the server automatically
  run            -> headless server mode
  publish        -> builds TG-Desktop.exe + GitHub Release assets
"""

from __future__ import annotations

import multiprocessing
import sys


def _utf8_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            if stream is not None:
                stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


if __name__ == "__main__":
    multiprocessing.freeze_support()
    _utf8_console()
    from maxtg.app import main as app_main

    raise SystemExit(app_main(sys.argv[1:]))
