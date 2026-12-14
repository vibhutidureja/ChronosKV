package com.chronoskv.coordinator.service;

import com.chronoskv.coordinator.config.ClusterProperties;
import com.chronoskv.coordinator.model.ClusterStatusResponse;
import com.chronoskv.coordinator.model.ClusterStatusResponse.ClusterMetricsView;
import com.chronoskv.coordinator.model.ClusterStatusResponse.HotKeyPredictionView;
import com.chronoskv.coordinator.model.ClusterStatusResponse.NodeStatusView;
import com.chronoskv.coordinator.model.ClusterStatusResponse.QuorumConfig;
import com.chronoskv.coordinator.model.KvModels.DeleteResponse;
import com.chronoskv.coordinator.model.KvModels.InternalGetResponse;
import com.chronoskv.coordinator.model.KvModels.InternalPutPayload;
import com.chronoskv.coordinator.model.KvModels.InternalPutResponse;
import com.chronoskv.coordinator.model.KvModels.InternalQueryResponse;
import com.chronoskv.coordinator.model.KvModels.InternalStoredEntry;
import com.chronoskv.coordinator.model.KvModels.KvResponse;
import com.chronoskv.coordinator.model.KvModels.PutRequest;
import com.chronoskv.coordinator.model.KvModels.QueryResponse;
import com.chronoskv.coordinator.model.KvModels.QueryResultItem;
import com.chronoskv.coordinator.model.StorageNode;
import com.chronoskv.coordinator.model.StorageNode.HotKeyInfo;
import com.chronoskv.coordinator.model.StorageNode.NodeMetricsSnapshot;
import com.chronoskv.coordinator.model.VectorClock;
import com.chronoskv.coordinator.model.VectorClock.Comparison;
import com.chronoskv.coordinator.service.LatencyTracker.LatencyPercentiles;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.ResponseStatus;

@Service
public class QuorumCoordinatorService {

    private static final Logger log = LoggerFactory.getLogger(QuorumCoordinatorService.class);

    private final ClusterProperties properties;
    private final ClusterRegistryService registry;
    private final NodeClient nodeClient;
    private final LatencyTracker latencyTracker;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    private final AtomicLong monotonicClock = new AtomicLong(0);
    private final ConcurrentHashMap<String, VectorClock> keyClocks = new ConcurrentHashMap<>();

    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong totalReads = new AtomicLong(0);
    private final AtomicLong totalWrites = new AtomicLong(0);
    private final AtomicLong totalDeletes = new AtomicLong(0);
    private final AtomicLong totalQueries = new AtomicLong(0);
    private final AtomicLong readRepairsTriggered = new AtomicLong(0);

    public QuorumCoordinatorService(
            ClusterProperties properties,
            ClusterRegistryService registry,
            NodeClient nodeClient,
            LatencyTracker latencyTracker) {
        this.properties = properties;
        this.registry = registry;
        this.nodeClient = nodeClient;
        this.latencyTracker = latencyTracker;
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdown();
    }

    private VectorClock nextClockForKey(String key) {
        long seq = monotonicClock.incrementAndGet();
        if (keyClocks.size() > 50_000) {
            keyClocks.clear();
        }
        VectorClock vc = keyClocks.compute(key, (k, existing) -> {
            VectorClock next = existing != null ? existing.copy() : new VectorClock();
            next.increment("coordinator");
            return next;
        });
        // Embed strictly monotonic coordinator sequence as well so restarts never regress
        VectorClock stamped = vc.copy();
        stamped.merge(new VectorClock(Map.of("seq", seq)));
        return stamped;
    }

    public KvResponse put(String key, PutRequest request) {
        long startNs = System.nanoTime();
        totalRequests.incrementAndGet();
        totalWrites.incrementAndGet();

        int n = properties.getReplicationFactor();
        int w = properties.getWriteQuorum();
        List<StorageNode> replicas = registry.getPreferenceNodes(key, n);
        if (replicas.size() < w) {
            throw new QuorumUnavailableException(
                    "Write quorum W=" + w + " cannot be satisfied; healthy replicas=" + replicas.size());
        }

        List<String> tags = request.tags() != null ? request.tags() : List.of();
        VectorClock clock = nextClockForKey(key);
        long nowMs = System.currentTimeMillis();
        InternalPutPayload payload = new InternalPutPayload(
                key, request.value(), tags, clock.toMap(), nowMs, false);

        List<String> ackedNodes = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch quorumLatch = new CountDownLatch(w);
        CountDownLatch allDoneLatch = new CountDownLatch(replicas.size());

        for (StorageNode node : replicas) {
            executor.submit(() -> {
                try {
                    InternalPutResponse resp = nodeClient.put(node, payload);
                    if (resp != null && "ok".equalsIgnoreCase(resp.status())) {
                        ackedNodes.add(node.getId());
                        quorumLatch.countDown();
                    }
                } catch (Exception ex) {
                    log.debug("PUT replica {} failed for key {}: {}", node.getId(), key, ex.getMessage());
                } finally {
                    allDoneLatch.countDown();
                }
            });
        }

        awaitQuorumOrCompletion(quorumLatch, allDoneLatch);

        if (ackedNodes.size() < w) {
            throw new QuorumUnavailableException(
                    "Write quorum failed for key '" + key + "': acks=" + ackedNodes.size() + ", required W=" + w);
        }

        long latencyMs = recordLatency(startNs);
        return new KvResponse(
                key,
                request.value(),
                tags,
                clock.toMap(),
                nowMs,
                registry.getPrimaryNodeId(key),
                List.copyOf(ackedNodes),
                ackedNodes.size(),
                false,
                false,
                false,
                latencyMs);
    }

    public KvResponse get(String key) {
        long startNs = System.nanoTime();
        totalRequests.incrementAndGet();
        totalReads.incrementAndGet();

        int n = properties.getReplicationFactor();
        int r = properties.getReadQuorum();
        List<StorageNode> replicas = registry.getPreferenceNodes(key, n);
        if (replicas.size() < r) {
            throw new QuorumUnavailableException(
                    "Read quorum R=" + r + " cannot be satisfied; healthy replicas=" + replicas.size());
        }

        List<ReplicaReadResult> responses = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch quorumLatch = new CountDownLatch(r);
        CountDownLatch allDoneLatch = new CountDownLatch(replicas.size());
        List<CompletableFuture<Void>> futures = new ArrayList<>(replicas.size());

        for (StorageNode node : replicas) {
            CompletableFuture<Void> f = CompletableFuture.runAsync(() -> {
                try {
                    InternalGetResponse resp = nodeClient.get(node, key);
                    responses.add(new ReplicaReadResult(node, resp));
                    quorumLatch.countDown();
                } catch (Exception ex) {
                    log.debug("GET replica {} failed for key {}: {}", node.getId(), key, ex.getMessage());
                } finally {
                    allDoneLatch.countDown();
                }
            }, executor);
            futures.add(f);
        }

        awaitQuorumOrCompletion(quorumLatch, allDoneLatch);

        List<ReplicaReadResult> snapshot;
        synchronized (responses) {
            snapshot = new ArrayList<>(responses);
        }

        if (snapshot.size() < r) {
            throw new QuorumUnavailableException(
                    "Read quorum failed for key '" + key + "': responses=" + snapshot.size() + ", required R=" + r);
        }

        // Reconcile the winner across received quorum responses
        ReconciledRead reconciled = reconcileReads(snapshot);

        // Trigger Read-Repair asynchronously once all N replica calls finish
        AtomicBoolean repairedNow = new AtomicBoolean(reconciled.needsRepair());
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).thenRunAsync(() -> {
            List<ReplicaReadResult> fullSnapshot;
            synchronized (responses) {
                fullSnapshot = new ArrayList<>(responses);
            }
            ReconciledRead fullReconciled = reconcileReads(fullSnapshot);
            if (fullReconciled.winnerEntry() != null && fullReconciled.needsRepair()) {
                triggerReadRepair(key, fullReconciled.winnerEntry(), fullReconciled.staleNodes());
            }
        }, executor);

        if (reconciled.winnerEntry() == null || reconciled.winnerEntry().deleted()) {
            recordLatency(startNs);
            throw new KeyNotFoundException("Key not found: " + key);
        }

        InternalStoredEntry winner = reconciled.winnerEntry();
        // Update coordinator clock awareness
        keyClocks.put(key, new VectorClock(winner.vector_clock()));

        boolean cacheHit = snapshot.stream().anyMatch(rr -> rr.response().cache_hit());
        boolean hotKey = snapshot.stream().anyMatch(rr -> rr.response().hot_key());
        List<String> respondingNodes = snapshot.stream().map(rr -> rr.node().getId()).toList();
        long latencyMs = recordLatency(startNs);

        return new KvResponse(
                winner.key(),
                winner.value(),
                winner.tags() != null ? winner.tags() : List.of(),
                winner.vector_clock(),
                winner.timestamp_ms(),
                registry.getPrimaryNodeId(key),
                respondingNodes,
                snapshot.size(),
                repairedNow.get(),
                cacheHit,
                hotKey,
                latencyMs);
    }

    public DeleteResponse delete(String key) {
        long startNs = System.nanoTime();
        totalRequests.incrementAndGet();
        totalDeletes.incrementAndGet();

        int n = properties.getReplicationFactor();
        int w = properties.getWriteQuorum();
        List<StorageNode> replicas = registry.getPreferenceNodes(key, n);
        if (replicas.size() < w) {
            throw new QuorumUnavailableException(
                    "Delete quorum W=" + w + " cannot be satisfied; healthy replicas=" + replicas.size());
        }

        VectorClock clock = nextClockForKey(key);
        long nowMs = System.currentTimeMillis();
        InternalPutPayload tombstone = new InternalPutPayload(
                key, null, List.of(), clock.toMap(), nowMs, true);

        List<String> ackedNodes = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch quorumLatch = new CountDownLatch(w);
        CountDownLatch allDoneLatch = new CountDownLatch(replicas.size());

        for (StorageNode node : replicas) {
            executor.submit(() -> {
                try {
                    InternalPutResponse resp = nodeClient.put(node, tombstone);
                    if (resp != null && "ok".equalsIgnoreCase(resp.status())) {
                        ackedNodes.add(node.getId());
                        quorumLatch.countDown();
                    }
                } catch (Exception ex) {
                    log.debug("DELETE replica {} failed for key {}: {}", node.getId(), key, ex.getMessage());
                } finally {
                    allDoneLatch.countDown();
                }
            });
        }

        awaitQuorumOrCompletion(quorumLatch, allDoneLatch);

        if (ackedNodes.size() < w) {
            throw new QuorumUnavailableException(
                    "Delete quorum failed for key '" + key + "': acks=" + ackedNodes.size() + ", required W=" + w);
        }

        long latencyMs = recordLatency(startNs);
        return new DeleteResponse(
                "deleted",
                key,
                clock.toMap(),
                List.copyOf(ackedNodes),
                ackedNodes.size(),
                latencyMs);
    }

    public QueryResponse queryByTag(String tag) {
        long startNs = System.nanoTime();
        totalRequests.incrementAndGet();
        totalQueries.incrementAndGet();

        List<StorageNode> healthy = registry.getHealthyNodes();
        if (healthy.isEmpty()) {
            throw new QuorumUnavailableException("No healthy storage nodes available for query");
        }

        Map<String, InternalStoredEntry> mergedByKey = new ConcurrentHashMap<>();
        List<String> queriedNodes = Collections.synchronizedList(new ArrayList<>());
        List<CompletableFuture<Void>> futures = new ArrayList<>(healthy.size());

        for (StorageNode node : healthy) {
            futures.add(CompletableFuture.runAsync(() -> {
                try {
                    InternalQueryResponse resp = nodeClient.queryByTag(node, tag);
                    queriedNodes.add(node.getId());
                    if (resp != null && resp.entries() != null) {
                        for (InternalStoredEntry entry : resp.entries()) {
                            mergedByKey.merge(entry.key(), entry, QuorumCoordinatorService::pickNewerEntry);
                        }
                    }
                } catch (Exception ex) {
                    log.debug("Tag query failed on {}: {}", node.getId(), ex.getMessage());
                }
            }, executor));
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        List<QueryResultItem> items = mergedByKey.values().stream()
                .filter(e -> !e.deleted())
                .sorted(Comparator.comparing(InternalStoredEntry::key))
                .map(e -> new QueryResultItem(
                        e.key(),
                        e.value(),
                        e.tags() != null ? e.tags() : List.of(),
                        e.vector_clock(),
                        e.timestamp_ms()))
                .toList();

        long latencyMs = recordLatency(startNs);
        return new QueryResponse(tag, items.size(), List.copyOf(queriedNodes), latencyMs, items);
    }

    public ClusterStatusResponse getClusterStatus() {
        Map<String, Integer> vnodeCounts = registry.getRing().getVnodeCountsPerNode();
        List<NodeStatusView> nodeViews = new ArrayList<>();
        List<HotKeyPredictionView> hotKeys = new ArrayList<>();

        int healthyCount = 0;
        long sumCacheHits = 0;
        long sumCacheMisses = 0;
        int maxActiveKeys = 0;

        for (StorageNode node : registry.getAllNodes()) {
            if (node.isAlive()) {
                healthyCount++;
            }
            NodeMetricsSnapshot snap = node.getMetrics();
            int activeKeys = snap != null ? snap.active_keys() : 0;
            int totalKeys = snap != null ? snap.total_keys() : 0;
            int walEntries = snap != null ? snap.wal_entries() : 0;
            long walBytes = snap != null ? snap.wal_bytes() : 0L;
            int cacheSize = snap != null ? snap.cache_size() : 0;
            int cacheCapacity = snap != null ? snap.cache_capacity() : 0;
            double cacheHitRatio = snap != null ? snap.cache_hit_ratio() : 0.0;

            if (snap != null) {
                sumCacheHits += snap.cache_hits();
                sumCacheMisses += snap.cache_misses();
                maxActiveKeys = Math.max(maxActiveKeys, activeKeys);
                for (HotKeyInfo hk : snap.safeHotKeys()) {
                    hotKeys.add(HotKeyPredictionView.from(node.getId(), hk));
                }
            }

            nodeViews.add(new NodeStatusView(
                    node.getId(),
                    node.getUrl(),
                    node.getStatus().name(),
                    node.getLastLatencyMs(),
                    node.getLastHeartbeatMs(),
                    node.getConsecutiveFailures(),
                    vnodeCounts.getOrDefault(node.getId(), 0),
                    activeKeys,
                    totalKeys,
                    walEntries,
                    walBytes,
                    cacheSize,
                    cacheCapacity,
                    cacheHitRatio));
        }

        // Deduplicate hot keys across replicas by keeping the highest predicted traffic
        Map<String, HotKeyPredictionView> dedupHotKeys = new LinkedHashMap<>();
        hotKeys.stream()
                .sorted(Comparator.comparingDouble(HotKeyPredictionView::predictedNextHits).reversed())
                .forEach(hk -> dedupHotKeys.putIfAbsent(hk.key(), hk));

        double aggregateHitRatio = (sumCacheHits + sumCacheMisses) > 0
                ? Math.round(((double) sumCacheHits / (sumCacheHits + sumCacheMisses)) * 10000.0) / 10000.0
                : 0.0;

        LatencyPercentiles lat = latencyTracker.snapshot();
        ClusterMetricsView metricsView = new ClusterMetricsView(
                totalRequests.get(),
                totalReads.get(),
                totalWrites.get(),
                totalDeletes.get(),
                totalQueries.get(),
                readRepairsTriggered.get(),
                lat.p50Ms(),
                lat.p95Ms(),
                lat.p99Ms(),
                aggregateHitRatio,
                maxActiveKeys);

        String clusterHealth = healthyCount >= properties.getWriteQuorum() ? "HEALTHY" : "DEGRADED";

        return new ClusterStatusResponse(
                clusterHealth,
                new QuorumConfig(
                        properties.getReplicationFactor(),
                        properties.getWriteQuorum(),
                        properties.getReadQuorum(),
                        properties.getVirtualNodes()),
                registry.getRing().getTotalVirtualNodes(),
                healthyCount,
                nodeViews.size(),
                nodeViews,
                metricsView,
                dedupHotKeys.values().stream().limit(10).toList(),
                registry.getRing().getRingSample(60));
    }

    private void awaitQuorumOrCompletion(CountDownLatch quorumLatch, CountDownLatch allDoneLatch) {
        long timeoutMs = Math.max(500L, properties.getNodeTimeoutMs() + 250L);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (quorumLatch.getCount() == 0 || allDoneLatch.getCount() == 0) {
                return;
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private ReconciledRead reconcileReads(List<ReplicaReadResult> results) {
        InternalStoredEntry winner = null;
        for (ReplicaReadResult rr : results) {
            if (rr.response().found() && rr.response().entry() != null) {
                winner = winner == null
                        ? rr.response().entry()
                        : pickNewerEntry(winner, rr.response().entry());
            }
        }
        if (winner == null) {
            return new ReconciledRead(null, List.of(), false);
        }

        List<StorageNode> staleNodes = new ArrayList<>();
        for (ReplicaReadResult rr : results) {
            if (!rr.response().found() || rr.response().entry() == null) {
                staleNodes.add(rr.node());
            } else if (!entriesEqualVersion(winner, rr.response().entry())) {
                staleNodes.add(rr.node());
            }
        }
        return new ReconciledRead(winner, staleNodes, !staleNodes.isEmpty());
    }

    private void triggerReadRepair(String key, InternalStoredEntry winner, List<StorageNode> staleNodes) {
        if (staleNodes.isEmpty()) {
            return;
        }
        readRepairsTriggered.incrementAndGet();
        InternalPutPayload repairPayload = new InternalPutPayload(
                winner.key(),
                winner.value(),
                winner.tags() != null ? winner.tags() : List.of(),
                winner.vector_clock(),
                winner.timestamp_ms(),
                winner.deleted());
        for (StorageNode stale : staleNodes) {
            executor.submit(() -> {
                try {
                    nodeClient.put(stale, repairPayload);
                    log.debug("Read-Repair applied for key '{}' on {}", key, stale.getId());
                } catch (Exception ex) {
                    log.debug("Read-Repair failed for key '{}' on {}: {}", key, stale.getId(), ex.getMessage());
                }
            });
        }
    }

    private static InternalStoredEntry pickNewerEntry(InternalStoredEntry a, InternalStoredEntry b) {
        VectorClock vcA = new VectorClock(a.vector_clock());
        VectorClock vcB = new VectorClock(b.vector_clock());
        Comparison cmp = vcA.compare(vcB);
        if (cmp == Comparison.AFTER) {
            return a;
        }
        if (cmp == Comparison.BEFORE) {
            return b;
        }
        return a.timestamp_ms() >= b.timestamp_ms() ? a : b;
    }

    private static boolean entriesEqualVersion(InternalStoredEntry a, InternalStoredEntry b) {
        VectorClock vcA = new VectorClock(a.vector_clock());
        VectorClock vcB = new VectorClock(b.vector_clock());
        return vcA.compare(vcB) == Comparison.EQUAL && a.timestamp_ms() == b.timestamp_ms();
    }

    private long recordLatency(long startNs) {
        double elapsedMs = (System.nanoTime() - startNs) / 1_000_000.0;
        latencyTracker.recordMs(elapsedMs);
        return Math.max(0L, Math.round(elapsedMs));
    }

    private record ReplicaReadResult(StorageNode node, InternalGetResponse response) {}

    private record ReconciledRead(
            InternalStoredEntry winnerEntry,
            List<StorageNode> staleNodes,
            boolean needsRepair) {}

    @ResponseStatus(HttpStatus.NOT_FOUND)
    public static class KeyNotFoundException extends RuntimeException {
        public KeyNotFoundException(String message) {
            super(message);
        }
    }

    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    public static class QuorumUnavailableException extends RuntimeException {
        public QuorumUnavailableException(String message) {
            super(message);
        }
    }
}
