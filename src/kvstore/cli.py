"""Command-line interface loop reading commands from STDIN and writing to STDOUT."""

from __future__ import annotations

import sys

from kvstore.engine import KVEngine
from kvstore.protocol import execute_line


def run_cli(db_path: str = "data.db") -> None:
    """Start the interactive/piped STDIN-STDOUT loop for the key-value store.

    Args:
        db_path: Path to the append-only database log file on disk.
    """
    engine = KVEngine(db_path=db_path)

    for raw_line in sys.stdin:
        response_text, should_exit = execute_line(engine, raw_line)
        if response_text is not None:
            sys.stdout.write(response_text + "\n")
            sys.stdout.flush()
        if should_exit:
            break
