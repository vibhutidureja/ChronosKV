from __future__ import annotations

import threading
import time
from collections import defaultdict, deque
from typing import Deque, Dict, List

import numpy as np
from sklearn.linear_model import LinearRegression

from app.models import HotKeyPrediction


class HotKeyPredictor:
    """
    Time-series hot-key forecaster combining Exponential Moving Average (EMA)
    with Scikit-learn LinearRegression over sliding request-count windows.
    """

    def __init__(
        self,
        window_seconds: float = 2.0,
        num_buckets: int = 10,
        ema_alpha: float = 0.4,
        hot_threshold: float = 4.0,
        max_tracked_keys: int = 5000,
    ) -> None:
        self.window_seconds = window_seconds
        self.num_buckets = num_buckets
        self.ema_alpha = ema_alpha
        self.hot_threshold = hot_threshold
        self.max_tracked_keys = max_tracked_keys

        self._lock = threading.Lock()
        self._current_bucket_id = int(time.time() // self.window_seconds)
        # key -> deque of (bucket_id, count)
        self._key_history: Dict[str, Deque[tuple[int, int]]] = defaultdict(
            lambda: deque(maxlen=self.num_buckets)
        )
        self._ema_scores: Dict[str, float] = {}
        self._hot_keys: set[str] = set()
        self._last_predictions: Dict[str, HotKeyPrediction] = {}

    def _advance_bucket_locked(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        return int(now // self.window_seconds)

    def record_access(self, key: str, now_ts: float | None = None) -> bool:
        """
        Record an access to `key` and return True if the key is currently predicted hot.
        """
        with self._lock:
            bucket_id = self._advance_bucket_locked(now_ts)
            self._current_bucket_id = max(self._current_bucket_id, bucket_id)

            if key not in self._key_history and len(self._key_history) >= self.max_tracked_keys:
                # Evict oldest cold key to bound memory
                victim = next(iter(self._key_history))
                self._key_history.pop(victim, None)
                self._ema_scores.pop(victim, None)
                self._hot_keys.discard(victim)
                self._last_predictions.pop(victim, None)

            history = self._key_history[key]
            if history and history[-1][0] == bucket_id:
                history[-1] = (bucket_id, history[-1][1] + 1)
            else:
                history.append((bucket_id, 1))

            # Update EMA incrementally when hit arrives
            prev_ema = self._ema_scores.get(key, 0.0)
            curr_hits = history[-1][1]
            self._ema_scores[key] = self.ema_alpha * curr_hits + (1.0 - self.ema_alpha) * prev_ema

            pred = self._compute_prediction_locked(key, bucket_id)
            self._last_predictions[key] = pred
            if pred.predicted_next_hits >= self.hot_threshold:
                self._hot_keys.add(key)
            elif pred.predicted_next_hits < self.hot_threshold * 0.5:
                self._hot_keys.discard(key)
            return key in self._hot_keys

    def _series_for_key_locked(self, key: str, latest_bucket: int) -> List[int]:
        raw = dict(self._key_history.get(key, ()))
        start_bucket = latest_bucket - self.num_buckets + 1
        return [raw.get(b, 0) for b in range(start_bucket, latest_bucket + 1)]

    def _compute_prediction_locked(self, key: str, latest_bucket: int, in_cache: bool = False) -> HotKeyPrediction:
        series = self._series_for_key_locked(key, latest_bucket)
        current_hits = series[-1]

        # Compute EMA across aligned time series
        ema = 0.0
        for val in series:
            ema = self.ema_alpha * val + (1.0 - self.ema_alpha) * ema
        self._ema_scores[key] = ema

        # Fit LinearRegression over the sliding window to detect rising spikes
        x = np.arange(len(series), dtype=np.float64).reshape(-1, 1)
        y = np.array(series, dtype=np.float64)
        if np.any(y):
            model = LinearRegression()
            model.fit(x, y)
            slope = float(model.coef_[0])
            lr_next = float(model.predict(np.array([[len(series)]], dtype=np.float64))[0])
        else:
            slope = 0.0
            lr_next = 0.0

        forecast = max(0.0, 0.55 * ema + 0.45 * max(0.0, lr_next))
        hint = "REPLICATE_AND_CACHE" if forecast >= self.hot_threshold * 1.5 else (
            "CACHE_HOT" if forecast >= self.hot_threshold else "NORMAL"
        )
        return HotKeyPrediction(
            key=key,
            current_window_hits=current_hits,
            ema_rate=round(ema, 3),
            predicted_next_hits=round(forecast, 3),
            trend_slope=round(slope, 3),
            in_hot_cache=in_cache,
            replication_hint=hint,
        )

    def is_hot(self, key: str) -> bool:
        with self._lock:
            return key in self._hot_keys

    def get_predicted_rps(self, key: str) -> float:
        with self._lock:
            pred = self._last_predictions.get(key)
            if not pred:
                return 0.0
            return round(pred.predicted_next_hits / self.window_seconds, 3)

    def evaluate_hot_keys(self, cache_keys: set[str], top_k: int = 10, now_ts: float | None = None) -> List[HotKeyPrediction]:
        """Re-evaluate all tracked keys and return top predicted hot keys."""
        with self._lock:
            latest_bucket = self._advance_bucket_locked(now_ts)
            predictions: List[HotKeyPrediction] = []
            stale_keys: List[str] = []

            for key in list(self._key_history.keys()):
                history = self._key_history[key]
                if not history or (latest_bucket - history[-1][0]) > self.num_buckets * 2:
                    stale_keys.append(key)
                    continue
                pred = self._compute_prediction_locked(key, latest_bucket, in_cache=(key in cache_keys))
                self._last_predictions[key] = pred
                if pred.predicted_next_hits >= self.hot_threshold:
                    self._hot_keys.add(key)
                    predictions.append(pred)
                else:
                    self._hot_keys.discard(key)
                    if pred.predicted_next_hits >= 1.0:
                        predictions.append(pred)

            for sk in stale_keys:
                self._key_history.pop(sk, None)
                self._ema_scores.pop(sk, None)
                self._hot_keys.discard(sk)
                self._last_predictions.pop(sk, None)

            predictions.sort(key=lambda p: p.predicted_next_hits, reverse=True)
            return predictions[:top_k]
