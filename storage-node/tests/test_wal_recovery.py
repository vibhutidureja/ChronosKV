from __future__ import annotations

import json
from pathlib import Path

from app.index import StorageEngine
from app.models import InternalPutRequest
from app.predictor import HotKeyPredictor
from app.wal import WriteAheadLog


def test_wal_append_and_crash_recovery(tmp_path: Path) -> None:
    wal_file = tmp_path / "wal.log"
    wal1 = WriteAheadLog(wal_file, fsync_enabled=False)
    engine1 = StorageEngine("node-1", wal1, HotKeyPredictor())

    engine1.put(
        InternalPutRequest(
            key="user:101",
            value='{"name":"Alice"}',
            tags=["vip", "us-east"],
            vector_clock={"coordinator": 1},
            timestamp_ms=1000,
        )
    )
    engine1.put(
        InternalPutRequest(
            key="user:102",
            value='{"name":"Bob"}',
            tags=["standard"],
            vector_clock={"coordinator": 2},
            timestamp_ms=1001,
        )
    )
    engine1.put(
        InternalPutRequest(
            key="user:101",
            value='{"name":"Alice-Updated"}',
            tags=["vip", "eu-west"],
            vector_clock={"coordinator": 3},
            timestamp_ms=1002,
        )
    )
    # Delete user:102 via tombstone
    engine1.put(
        InternalPutRequest(
            key="user:102",
            value=None,
            tags=[],
            vector_clock={"coordinator": 4},
            timestamp_ms=1003,
            deleted=True,
        )
    )

    # Simulate crash & restart by creating brand new WAL and StorageEngine from same file
    wal2 = WriteAheadLog(wal_file, fsync_enabled=False)
    engine2 = StorageEngine("node-1", wal2, HotKeyPredictor())

    assert engine2.recovered_entries == 4
    res_101 = engine2.get("user:101")
    assert res_101.found is True
    assert res_101.entry is not None
    assert res_101.entry.value == '{"name":"Alice-Updated"}'
    assert res_101.entry.tags == ["vip", "eu-west"]

    res_102 = engine2.get("user:102")
    assert res_102.found is True
    assert res_102.entry is not None
    assert res_102.entry.deleted is True

    # Secondary index restored cleanly (old tag us-east should be gone)
    assert engine2.query_by_tag("us-east") == []
    vip_entries = engine2.query_by_tag("vip")
    assert len(vip_entries) == 1
    assert vip_entries[0].key == "user:101"


def test_wal_skips_corrupted_tail_line(tmp_path: Path) -> None:
    wal_file = tmp_path / "wal.log"
    wal = WriteAheadLog(wal_file, fsync_enabled=False)
    engine = StorageEngine("node-1", wal, HotKeyPredictor())

    engine.put(
        InternalPutRequest(
            key="k1",
            value="v1",
            tags=["t1"],
            vector_clock={"coordinator": 1},
            timestamp_ms=500,
        )
    )

    # Append a corrupted/truncated record simulating mid-write crash
    with wal_file.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"crc": 123456, "payload": {"key": "k2", "value": "tampered"}}) + "\n")
        fh.write('{"crc": 999, "payload": \n')

    wal_restarted = WriteAheadLog(wal_file, fsync_enabled=False)
    engine_restarted = StorageEngine("node-1", wal_restarted, HotKeyPredictor())

    assert engine_restarted.recovered_entries == 1
    assert engine_restarted.get("k1").entry.value == "v1"
    assert engine_restarted.get("k2").found is False


def test_wal_compaction_reduces_duplicates(tmp_path: Path) -> None:
    wal_file = tmp_path / "wal.log"
    wal = WriteAheadLog(wal_file, fsync_enabled=False)
    engine = StorageEngine("node-1", wal, HotKeyPredictor())

    for i in range(1, 21):
        engine.put(
            InternalPutRequest(
                key="counter",
                value=str(i),
                tags=["metrics"],
                vector_clock={"coordinator": i},
                timestamp_ms=1000 + i,
            )
        )

    assert wal.entry_count == 20
    written, _ = engine.compact()
    assert written == 1
    assert wal.entry_count == 1

    # Restart after compaction
    engine_after = StorageEngine("node-1", WriteAheadLog(wal_file, fsync_enabled=False), HotKeyPredictor())
    assert engine_after.recovered_entries == 1
    assert engine_after.get("counter").entry.value == "20"
