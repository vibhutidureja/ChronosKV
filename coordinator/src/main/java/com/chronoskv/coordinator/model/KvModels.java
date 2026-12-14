package com.chronoskv.coordinator.model;

import jakarta.validation.constraints.NotNull;
import java.util.List;
import java.util.Map;

public final class KvModels {

    private KvModels() {}

    public record PutRequest(
            @NotNull(message = "value must not be null") String value,
            List<String> tags) {}

    public record KvResponse(
            String key,
            String value,
            List<String> tags,
            Map<String, Long> vectorClock,
            long timestampMs,
            String primaryNode,
            List<String> replicaNodes,
            int acks,
            boolean readRepaired,
            boolean cacheHit,
            boolean hotKey,
            long latencyMs) {}

    public record DeleteResponse(
            String status,
            String key,
            Map<String, Long> vectorClock,
            List<String> replicaNodes,
            int acks,
            long latencyMs) {}

    public record QueryResultItem(
            String key,
            String value,
            List<String> tags,
            Map<String, Long> vectorClock,
            long timestampMs) {}

    public record QueryResponse(
            String tag,
            int count,
            List<String> queriedNodes,
            long latencyMs,
            List<QueryResultItem> results) {}

    public record InternalStoredEntry(
            String key,
            String value,
            List<String> tags,
            Map<String, Long> vector_clock,
            long timestamp_ms,
            boolean deleted) {}

    public record InternalPutPayload(
            String key,
            String value,
            List<String> tags,
            Map<String, Long> vector_clock,
            long timestamp_ms,
            boolean deleted) {}

    public record InternalPutResponse(
            String status,
            String key,
            String node_id,
            int wal_offset,
            long timestamp_ms) {}

    public record InternalGetResponse(
            boolean found,
            String key,
            InternalStoredEntry entry,
            boolean cache_hit,
            boolean hot_key,
            double predicted_rps,
            String node_id) {}

    public record InternalQueryResponse(
            String node_id,
            String tag,
            List<InternalStoredEntry> entries) {}
}
