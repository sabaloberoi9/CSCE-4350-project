"""Entry point for the persistent Key-Value Store CLI."""

from __future__ import annotations

import os
import sys

# Ensure src/ is importable when running `python3 main.py` directly.
ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
SRC_DIR = os.path.join(ROOT_DIR, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from kvstore.cli import run_cli  # noqa: E402

if __name__ == "__main__":
    run_cli()
