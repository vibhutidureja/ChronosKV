from __future__ import annotations

from typing import Dict, List, Optional
from pydantic import BaseModel, Field


class InternalPutRequest(BaseModel):
    key: str = Field(..., min_length=1)
    value: Optional[str] = None
    tags: List[str] = Field(default_factory=list)
    vector_clock: Dict[str, int] = Field(default_factory=dict)
    timestamp_ms: int
    deleted: bool = False


class StoredEntry(BaseModel):
    key: str
    value: Optional[str] = None
    tags: List[str] = Field(default_factory=list)
    vector_clock: Dict[str, int] = Field(default_factory=dict)
    timestamp_ms: int
    deleted: bool = False


class InternalGetResponse(BaseModel):
    found: bool
    key: str
    entry: Optional[StoredEntry] = None
    cache_hit: bool = False
    hot_key: bool = False
    predicted_rps: float = 0.0
    node_id: str


class InternalPutResponse(BaseModel):
    status: str
    key: str
    node_id: str
    wal_offset: int
    timestamp_ms: int


class InternalQueryResponse(BaseModel):
    node_id: str
    tag: Optional[str] = None
    entries: List[StoredEntry]


class HotKeyPrediction(BaseModel):
    key: str
    current_window_hits: int
    ema_rate: float
    predicted_next_hits: float
    trend_slope: float
    in_hot_cache: bool
    replication_hint: str


class NodeMetricsResponse(BaseModel):
    node_id: str
    status: str
    total_keys: int
    active_keys: int
    tombstone_keys: int
    tag_count: int
    wal_entries: int
    wal_bytes: int
    cache_size: int
    cache_capacity: int
    cache_hits: int
    cache_misses: int
    cache_hit_ratio: float
    total_reads: int
    total_writes: int
    hot_keys: List[HotKeyPrediction]
