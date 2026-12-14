package com.chronoskv.coordinator.model;

import com.chronoskv.coordinator.hash.ConsistentHashRing.RingSlot;
import com.chronoskv.coordinator.model.StorageNode.HotKeyInfo;
import java.util.List;
import java.util.Map;

public record ClusterStatusResponse(
        String status,
        QuorumConfig quorum,
        int totalVirtualNodes,
        int healthyNodeCount,
        int totalNodeCount,
        List<NodeStatusView> nodes,
        ClusterMetricsView metrics,
        List<HotKeyPredictionView> hotKeys,
        List<RingSlot> ringSample) {

    public record QuorumConfig(int N, int W, int R, int virtualNodesPerPhysical) {}

    public record NodeStatusView(
            String id,
            String url,
            String status,
            long latencyMs,
            long lastHeartbeatMs,
            int consecutiveFailures,
            int virtualNodeCount,
            int activeKeys,
            int totalKeys,
            int walEntries,
            long walBytes,
            int cacheSize,
            int cacheCapacity,
            double cacheHitRatio) {}

    public record ClusterMetricsView(
            long totalRequests,
            long totalReads,
            long totalWrites,
            long totalDeletes,
            long totalQueries,
            long readRepairsTriggered,
            double p50LatencyMs,
            double p95LatencyMs,
            double p99LatencyMs,
            double cacheHitRatio,
            int estimatedUniqueKeys) {}

    public record HotKeyPredictionView(
            String key,
            String nodeId,
            int currentWindowHits,
            double emaRate,
            double predictedNextHits,
            double trendSlope,
            boolean inHotCache,
            String replicationHint) {

        public static HotKeyPredictionView from(String nodeId, HotKeyInfo info) {
            return new HotKeyPredictionView(
                    info.key(),
                    nodeId,
                    info.current_window_hits(),
                    info.ema_rate(),
                    info.predicted_next_hits(),
                    info.trend_slope(),
                    info.in_hot_cache(),
                    info.replication_hint());
        }

        public Map<String, Object> asSummary() {
            return Map.of(
                    "key", key,
                    "nodeId", nodeId,
                    "predictedNextHits", predictedNextHits,
                    "replicationHint", replicationHint);
        }
    }
}
