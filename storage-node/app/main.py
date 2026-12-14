from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Query

from app.index import StorageEngine
from app.models import (
    InternalGetResponse,
    InternalPutRequest,
    InternalPutResponse,
    InternalQueryResponse,
    NodeMetricsResponse,
)
from app.predictor import HotKeyPredictor
from app.wal import WriteAheadLog

NODE_ID = os.getenv("NODE_ID", "node-1")
WAL_PATH = Path(os.getenv("WAL_PATH", "/app/data/wal.log"))
WAL_FSYNC = os.getenv("CHRONOS_WAL_FSYNC", "true").lower() == "true"
CACHE_CAPACITY = int(os.getenv("CACHE_CAPACITY", "512"))
HOT_THRESHOLD = float(os.getenv("HOT_KEY_THRESHOLD", "4.0"))

app = FastAPI(title=f"ChronosKV Storage Engine ({NODE_ID})", version="1.0.0")

wal = WriteAheadLog(WAL_PATH, fsync_enabled=WAL_FSYNC)
predictor = HotKeyPredictor(hot_threshold=HOT_THRESHOLD)
engine = StorageEngine(
    node_id=NODE_ID,
    wal=wal,
    predictor=predictor,
    cache_capacity=CACHE_CAPACITY,
)

# Chaos flag to simulate node crash/network partition without killing container
_simulated_down = False


def _ensure_alive() -> None:
    if _simulated_down:
        raise HTTPException(status_code=503, detail=f"Node {NODE_ID} is in simulated failure state")


@app.post("/internal/put", response_model=InternalPutResponse)
def internal_put(req: InternalPutRequest) -> InternalPutResponse:
    _ensure_alive()
    return engine.put(req)


@app.get("/internal/get/{key}", response_model=InternalGetResponse)
def internal_get(key: str) -> InternalGetResponse:
    _ensure_alive()
    return engine.get(key)


@app.delete("/internal/delete/{key}", response_model=InternalPutResponse)
def internal_delete(key: str, req: InternalPutRequest) -> InternalPutResponse:
    _ensure_alive()
    tombstone = InternalPutRequest(
        key=key,
        value=None,
        tags=[],
        vector_clock=req.vector_clock,
        timestamp_ms=req.timestamp_ms,
        deleted=True,
    )
    return engine.put(tombstone)


@app.get("/internal/query", response_model=InternalQueryResponse)
def internal_query(
    tag: Optional[str] = Query(default=None),
    start_key: Optional[str] = Query(default=None),
    end_key: Optional[str] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
) -> InternalQueryResponse:
    _ensure_alive()
    if tag is not None:
        entries = engine.query_by_tag(tag)
        return InternalQueryResponse(node_id=NODE_ID, tag=tag, entries=entries)
    if start_key is not None and end_key is not None:
        entries = engine.range_query(start_key, end_key, limit=limit)
        return InternalQueryResponse(node_id=NODE_ID, entries=entries)
    raise HTTPException(status_code=400, detail="Provide either 'tag' or 'start_key' and 'end_key'")


@app.get("/internal/health")
def internal_health() -> dict:
    _ensure_alive()
    return {
        "node_id": NODE_ID,
        "status": "ALIVE",
        "recovered_entries": engine.recovered_entries,
        "wal_entries": wal.entry_count,
    }


@app.get("/internal/metrics", response_model=NodeMetricsResponse)
def internal_metrics() -> NodeMetricsResponse:
    status = "DEAD" if _simulated_down else "ALIVE"
    return engine.metrics(status=status)


@app.post("/internal/compact")
def internal_compact() -> dict:
    _ensure_alive()
    written, size_bytes = engine.compact()
    return {"node_id": NODE_ID, "compacted_entries": written, "wal_bytes": size_bytes}


@app.post("/internal/chaos/fail")
def chaos_fail() -> dict:
    global _simulated_down
    _simulated_down = True
    return {"node_id": NODE_ID, "status": "DEAD", "simulated": True}


@app.post("/internal/chaos/recover")
def chaos_recover() -> dict:
    global _simulated_down
    _simulated_down = False
    return {"node_id": NODE_ID, "status": "ALIVE", "simulated": False}
