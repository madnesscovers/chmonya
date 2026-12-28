"""CLI & GUI launcher for TG-Desktop."""

from __future__ import annotations

import multiprocessing
import sys

if __name__ == "__main__":
    multiprocessing.freeze_support()
    from maxtg.app import main

    raise SystemExit(main(sys.argv[1:]))
