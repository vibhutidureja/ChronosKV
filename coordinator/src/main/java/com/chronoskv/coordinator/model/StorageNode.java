package com.chronoskv.coordinator.model;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class StorageNode {

    public enum Status {
        ALIVE,
        DEAD
    }

    private final String id;
    private final String url;
    private final AtomicReference<Status> status = new AtomicReference<>(Status.ALIVE);
    private final AtomicLong lastHeartbeatMs = new AtomicLong(System.currentTimeMillis());
    private final AtomicLong lastLatencyMs = new AtomicLong(0);
    private final AtomicInteger consecutiveFailures = new AtomicInteger(0);
    private final AtomicReference<NodeMetricsSnapshot> metrics = new AtomicReference<>();

    public StorageNode(String id, String url) {
        this.id = id;
        this.url = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    public String getId() {
        return id;
    }

    public String getUrl() {
        return url;
    }

    public Status getStatus() {
        return status.get();
    }

    public boolean isAlive() {
        return status.get() == Status.ALIVE;
    }

    public void markAlive(long latencyMs) {
        status.set(Status.ALIVE);
        consecutiveFailures.set(0);
        lastHeartbeatMs.set(System.currentTimeMillis());
        lastLatencyMs.set(latencyMs);
    }

    public void markDead() {
        consecutiveFailures.incrementAndGet();
        status.set(Status.DEAD);
    }

    public long getLastHeartbeatMs() {
        return lastHeartbeatMs.get();
    }

    public long getLastLatencyMs() {
        return lastLatencyMs.get();
    }

    public int getConsecutiveFailures() {
        return consecutiveFailures.get();
    }

    public NodeMetricsSnapshot getMetrics() {
        return metrics.get();
    }

    public void setMetrics(NodeMetricsSnapshot snapshot) {
        metrics.set(snapshot);
    }

    public record HotKeyInfo(
            String key,
            int current_window_hits,
            double ema_rate,
            double predicted_next_hits,
            double trend_slope,
            boolean in_hot_cache,
            String replication_hint) {}

    public record NodeMetricsSnapshot(
            String node_id,
            String status,
            int total_keys,
            int active_keys,
            int tombstone_keys,
            int tag_count,
            int wal_entries,
            long wal_bytes,
            int cache_size,
            int cache_capacity,
            long cache_hits,
            long cache_misses,
            double cache_hit_ratio,
            long total_reads,
            long total_writes,
            List<HotKeyInfo> hot_keys) {

        public List<HotKeyInfo> safeHotKeys() {
            return hot_keys != null ? hot_keys : Collections.emptyList();
        }
    }
}
