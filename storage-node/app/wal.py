from __future__ import annotations

import json
import os
import threading
import zlib
from pathlib import Path
from typing import Callable, Iterable, Optional

from app.models import StoredEntry


class WriteAheadLog:
    """Append-only Write-Ahead Log with CRC32 integrity verification and atomic compaction."""

    def __init__(self, wal_path: str | Path, fsync_enabled: bool = True) -> None:
        self.wal_path = Path(wal_path)
        self.wal_path.parent.mkdir(parents=True, exist_ok=True)
        self.fsync_enabled = fsync_enabled
        self._lock = threading.Lock()
        self._entry_count = 0
        if not self.wal_path.exists():
            self.wal_path.touch()

    @staticmethod
    def _compute_crc(payload_json: str) -> int:
        return zlib.crc32(payload_json.encode("utf-8")) & 0xFFFFFFFF

    def _serialize_record(self, entry: StoredEntry) -> str:
        payload = entry.model_dump()
        payload_json = json.dumps(payload, separators=(",", ":"), sort_keys=True)
        record = {
            "crc": self._compute_crc(payload_json),
            "payload": payload,
        }
        return json.dumps(record, separators=(",", ":")) + "\n"

    def append(self, entry: StoredEntry) -> int:
        """Append a mutation record to the WAL and return current WAL entry count."""
        line = self._serialize_record(entry)
        with self._lock:
            with self.wal_path.open("a", encoding="utf-8") as fh:
                fh.write(line)
                fh.flush()
                if self.fsync_enabled:
                    os.fsync(fh.fileno())
            self._entry_count += 1
            return self._entry_count

    def replay(self, on_entry: Callable[[StoredEntry], None]) -> int:
        """Replay all valid WAL records from disk on startup. Returns replayed count."""
        replayed = 0
        with self._lock:
            if not self.wal_path.exists():
                return 0
            with self.wal_path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    stripped = line.strip()
                    if not stripped:
                        continue
                    try:
                        wrapper = json.loads(stripped)
                        crc = wrapper.get("crc")
                        payload = wrapper.get("payload")
                        if not isinstance(payload, dict):
                            continue
                        payload_json = json.dumps(payload, separators=(",", ":"), sort_keys=True)
                        if self._compute_crc(payload_json) != crc:
                            # Skip corrupted tail record from an incomplete crash write
                            continue
                        entry = StoredEntry(**payload)
                        on_entry(entry)
                        replayed += 1
                    except (json.JSONDecodeError, ValueError, TypeError):
                        continue
            self._entry_count = replayed
        return replayed

    def compact(self, entries: Iterable[StoredEntry]) -> int:
        """Atomically rewrite the WAL with the latest deduplicated state."""
        tmp_path = self.wal_path.with_suffix(".log.tmp")
        written = 0
        with self._lock:
            with tmp_path.open("w", encoding="utf-8") as fh:
                for entry in entries:
                    fh.write(self._serialize_record(entry))
                    written += 1
                fh.flush()
                if self.fsync_enabled:
                    os.fsync(fh.fileno())
            os.replace(tmp_path, self.wal_path)
            self._entry_count = written
        return written

    @property
    def entry_count(self) -> int:
        with self._lock:
            return self._entry_count

    @property
    def size_bytes(self) -> int:
        with self._lock:
            return self.wal_path.stat().st_size if self.wal_path.exists() else 0
