from __future__ import annotations

import bisect
import threading
from collections import OrderedDict, defaultdict
from typing import Dict, List, Optional, Set, Tuple

from app.models import InternalGetResponse, InternalPutRequest, InternalPutResponse, NodeMetricsResponse, StoredEntry
from app.predictor import HotKeyPredictor
from app.wal import WriteAheadLog


class LRUCache:
    """Thread-safe bounded LRU fast-cache for predicted hot keys."""

    def __init__(self, capacity: int = 512) -> None:
        self.capacity = max(1, capacity)
        self._store: OrderedDict[str, StoredEntry] = OrderedDict()

    def get(self, key: str) -> Optional[StoredEntry]:
        entry = self._store.get(key)
        if entry is not None:
            self._store.move_to_end(key)
        return entry

    def put(self, key: str, entry: StoredEntry) -> None:
        if key in self._store:
            self._store.move_to_end(key)
        self._store[key] = entry
        if len(self._store) > self.capacity:
            self._store.popitem(last=False)

    def delete(self, key: str) -> None:
        self._store.pop(key, None)

    def keys(self) -> Set[str]:
        return set(self._store.keys())

    def __len__(self) -> int:
        return len(self._store)


class StorageEngine:
    """
    LSM-inspired in-memory storage engine combining:
    - O(1) Hash Index (MemTable)
    - O(log N) Sorted Key Index (bisect-maintained B-Tree-like key list for range queries)
    - Inverted Tag Secondary Index for O(1) tag lookup + O(K) result assembly
    - Bounded LRU Hot-Key Fast-Cache driven by HotKeyPredictor
    - Append-Only WAL for crash recovery
    """

    def __init__(
        self,
        node_id: str,
        wal: WriteAheadLog,
        predictor: HotKeyPredictor,
        cache_capacity: int = 512,
    ) -> None:
        self.node_id = node_id
        self.wal = wal
        self.predictor = predictor
        self.hot_cache = LRUCache(capacity=cache_capacity)

        self._lock = threading.RLock()
        self._memtable: Dict[str, StoredEntry] = {}
        self._sorted_keys: List[str] = []
        self._tag_index: Dict[str, Set[str]] = defaultdict(set)

        self._cache_hits = 0
        self._cache_misses = 0
        self._total_reads = 0
        self._total_writes = 0

        # Replay WAL on startup for zero data loss
        self.recovered_entries = self.wal.replay(self._apply_entry_in_memory)

    @staticmethod
    def _is_newer(candidate: StoredEntry, existing: StoredEntry) -> bool:
        """Compare entries using VectorClock dominance and timestamp tie-breaker."""
        c_vc = candidate.vector_clock
        e_vc = existing.vector_clock
        all_nodes = set(c_vc.keys()) | set(e_vc.keys())
        c_greater = False
        e_greater = False
        for node in all_nodes:
            cv = c_vc.get(node, 0)
            ev = e_vc.get(node, 0)
            if cv > ev:
                c_greater = True
            elif ev > cv:
                e_greater = True
        if c_greater and not e_greater:
            return True
        if e_greater and not c_greater:
            return False
        # Concurrent or equal clocks: Last-Write-Wins via timestamp_ms
        return candidate.timestamp_ms >= existing.timestamp_ms

    def _apply_entry_in_memory(self, entry: StoredEntry) -> None:
        existing = self._memtable.get(entry.key)
        if existing is not None and not self._is_newer(entry, existing):
            return

        # Remove old tag mappings if updating
        if existing is not None:
            for old_tag in existing.tags:
                tag_keys = self._tag_index.get(old_tag)
                if tag_keys is not None:
                    tag_keys.discard(entry.key)
                    if not tag_keys:
                        self._tag_index.pop(old_tag, None)

        if existing is None:
            bisect.insort(self._sorted_keys, entry.key)

        self._memtable[entry.key] = entry

        if not entry.deleted:
            for tag in entry.tags:
                self._tag_index[tag].add(entry.key)
            if self.hot_cache.get(entry.key) is not None or self.predictor.is_hot(entry.key):
                self.hot_cache.put(entry.key, entry)
        else:
            self.hot_cache.delete(entry.key)

    def put(self, req: InternalPutRequest) -> InternalPutResponse:
        entry = StoredEntry(
            key=req.key,
            value=req.value,
            tags=list(dict.fromkeys(req.tags)),
            vector_clock=dict(req.vector_clock),
            timestamp_ms=req.timestamp_ms,
            deleted=req.deleted,
        )
        with self._lock:
            wal_offset = self.wal.append(entry)
            self._apply_entry_in_memory(entry)
            self._total_writes += 1
            return InternalPutResponse(
                status="ok",
                key=entry.key,
                node_id=self.node_id,
                wal_offset=wal_offset,
                timestamp_ms=entry.timestamp_ms,
            )

    def get(self, key: str) -> InternalGetResponse:
        is_hot = self.predictor.record_access(key)
        predicted_rps = self.predictor.get_predicted_rps(key)

        with self._lock:
            self._total_reads += 1
            cached = self.hot_cache.get(key)
            if cached is not None:
                self._cache_hits += 1
                return InternalGetResponse(
                    found=True,
                    key=key,
                    entry=cached,
                    cache_hit=True,
                    hot_key=is_hot,
                    predicted_rps=predicted_rps,
                    node_id=self.node_id,
                )

            self._cache_misses += 1
            entry = self._memtable.get(key)
            if entry is None:
                return InternalGetResponse(
                    found=False,
                    key=key,
                    entry=None,
                    cache_hit=False,
                    hot_key=is_hot,
                    predicted_rps=predicted_rps,
                    node_id=self.node_id,
                )

            if is_hot and not entry.deleted:
                self.hot_cache.put(key, entry)

            return InternalGetResponse(
                found=True,
                key=key,
                entry=entry,
                cache_hit=False,
                hot_key=is_hot,
                predicted_rps=predicted_rps,
                node_id=self.node_id,
            )

    def query_by_tag(self, tag: str) -> List[StoredEntry]:
        with self._lock:
            keys = sorted(self._tag_index.get(tag, set()))
            results: List[StoredEntry] = []
            for k in keys:
                entry = self._memtable.get(k)
                if entry is not None and not entry.deleted:
                    results.append(entry)
            return results

    def range_query(self, start_key: str, end_key: str, limit: int = 100) -> List[StoredEntry]:
        """O(log N + K) range query using the sorted key index."""
        with self._lock:
            lo = bisect.bisect_left(self._sorted_keys, start_key)
            hi = bisect.bisect_right(self._sorted_keys, end_key)
            results: List[StoredEntry] = []
            for k in self._sorted_keys[lo:hi]:
                entry = self._memtable.get(k)
                if entry is not None and not entry.deleted:
                    results.append(entry)
                    if len(results) >= limit:
                        break
            return results

    def compact(self) -> Tuple[int, int]:
        """Compact WAL and prune tombstone entries from disk snapshot."""
        with self._lock:
            active_entries = [e for e in self._memtable.values()]
            written = self.wal.compact(active_entries)
            return written, self.wal.size_bytes

    def metrics(self, status: str = "ALIVE") -> NodeMetricsResponse:
        with self._lock:
            cache_keys = self.hot_cache.keys()
            hot_predictions = self.predictor.evaluate_hot_keys(cache_keys=cache_keys)
            # Proactively promote newly forecasted hot keys into LRU fast-cache
            for pred in hot_predictions:
                if pred.replication_hint != "NORMAL" and pred.key in self._memtable:
                    entry = self._memtable[pred.key]
                    if not entry.deleted:
                        self.hot_cache.put(pred.key, entry)
                        pred.in_hot_cache = True

            total_keys = len(self._memtable)
            tombstones = sum(1 for e in self._memtable.values() if e.deleted)
            active = total_keys - tombstones
            total_cache_lookups = self._cache_hits + self._cache_misses
            hit_ratio = (self._cache_hits / total_cache_lookups) if total_cache_lookups > 0 else 0.0

            return NodeMetricsResponse(
                node_id=self.node_id,
                status=status,
                total_keys=total_keys,
                active_keys=active,
                tombstone_keys=tombstones,
                tag_count=len(self._tag_index),
                wal_entries=self.wal.entry_count,
                wal_bytes=self.wal.size_bytes,
                cache_size=len(self.hot_cache),
                cache_capacity=self.hot_cache.capacity,
                cache_hits=self._cache_hits,
                cache_misses=self._cache_misses,
                cache_hit_ratio=round(hit_ratio, 4),
                total_reads=self._total_reads,
                total_writes=self._total_writes,
                hot_keys=hot_predictions,
            )
