from __future__ import annotations

import time
from pathlib import Path

from app.index import StorageEngine
from app.models import InternalPutRequest
from app.predictor import HotKeyPredictor
from app.wal import WriteAheadLog


def test_sorted_range_query_and_tag_index(tmp_path: Path) -> None:
    engine = StorageEngine(
        "node-1",
        WriteAheadLog(tmp_path / "wal.log", fsync_enabled=False),
        HotKeyPredictor(),
    )

    for idx in range(1, 11):
        engine.put(
            InternalPutRequest(
                key=f"item:{idx:02d}",
                value=f"val-{idx}",
                tags=["even" if idx % 2 == 0 else "odd", "catalog"],
                vector_clock={"coordinator": idx},
                timestamp_ms=2000 + idx,
            )
        )

    ranged = engine.range_query("item:03", "item:07")
    assert [e.key for e in ranged] == ["item:03", "item:04", "item:05", "item:06", "item:07"]

    evens = engine.query_by_tag("even")
    assert [e.key for e in evens] == ["item:02", "item:04", "item:06", "item:08", "item:10"]


def test_hot_key_predictor_and_lru_promotion(tmp_path: Path) -> None:
    predictor = HotKeyPredictor(window_seconds=2.0, num_buckets=6, hot_threshold=4.0)
    engine = StorageEngine(
        "node-1",
        WriteAheadLog(tmp_path / "wal.log", fsync_enabled=False),
        predictor,
        cache_capacity=4,
    )

    engine.put(
        InternalPutRequest(
            key="promo:black-friday",
            value="99.99",
            tags=["hot"],
            vector_clock={"coordinator": 1},
            timestamp_ms=100,
        )
    )
    engine.put(
        InternalPutRequest(
            key="cold:archive",
            value="1.00",
            tags=["cold"],
            vector_clock={"coordinator": 2},
            timestamp_ms=101,
        )
    )

    # Simulate rising traffic spike across consecutive buckets ending now
    base_ts = time.time() - 6.0
    for bucket in range(4):
        hits = (bucket + 1) * 3  # 3, 6, 9, 12 hits
        for _ in range(hits):
            predictor.record_access("promo:black-friday", now_ts=base_ts + bucket * 2.0)

    predictions = predictor.evaluate_hot_keys(cache_keys=set(), now_ts=base_ts + 6.0)
    assert len(predictions) >= 1
    top = predictions[0]
    assert top.key == "promo:black-friday"
    assert top.trend_slope > 0
    assert top.predicted_next_hits >= 4.0
    assert top.replication_hint in {"CACHE_HOT", "REPLICATE_AND_CACHE"}

    # Calling get() and metrics() should promote the predicted hot key into LRU fast-cache
    metrics = engine.metrics()
    assert any(p.key == "promo:black-friday" and p.in_hot_cache for p in metrics.hot_keys)

    get_resp = engine.get("promo:black-friday")
    assert get_resp.cache_hit is True
    assert get_resp.hot_key is True
