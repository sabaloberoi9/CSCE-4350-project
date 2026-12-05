"""Append-only file persistence for data.db."""

from __future__ import annotations

import json
import os
from typing import Any


class AppendOnlyLog:
    """Append-only write-ahead log backed by a single file on disk."""

    def __init__(self, filepath: str = "data.db") -> None:
        self.filepath = filepath
        # Ensure data.db exists immediately in the working directory.
        with open(self.filepath, "a", encoding="utf-8"):
            pass

    def append(self, record: list[Any]) -> None:
        """Serialize a command record as a single line and fsync to disk."""
        line = json.dumps(record, separators=(",", ":")) + "\n"
        with open(self.filepath, "a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def load_records(self) -> list[list[Any]]:
        """Replay all valid records from disk, skipping partial/corrupt tail lines."""
        records: list[list[Any]] = []
        if not os.path.exists(self.filepath):
            return records

        with open(self.filepath, encoding="utf-8") as handle:
            for raw_line in handle:
                stripped = raw_line.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError:
                    # Ignore a truncated line if the process crashed mid-write.
                    continue
                if isinstance(parsed, list) and parsed:
                    records.append(parsed)
        return records
