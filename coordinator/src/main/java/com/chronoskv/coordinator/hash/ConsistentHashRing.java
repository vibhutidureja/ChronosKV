package com.chronoskv.coordinator.hash;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;

/**
 * Consistent Hashing Ring backed by a TreeMap with configurable virtual nodes (V).
 * Lookup complexity is O(log(P * V)) where P is the number of physical nodes.
 */
public class ConsistentHashRing {

    private final int virtualNodes;
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new LinkedHashSet<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    public ConsistentHashRing(int virtualNodes) {
        if (virtualNodes <= 0) {
            throw new IllegalArgumentException("virtualNodes must be positive");
        }
        this.virtualNodes = virtualNodes;
    }

    public static long hash64(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            long h = 0;
            for (int i = 0; i < 8; i++) {
                h = (h << 8) | (digest[i] & 0xFFL);
            }
            return h;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    public void addNode(String nodeId) {
        lock.writeLock().lock();
        try {
            if (!physicalNodes.add(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodes; i++) {
                long vnodeHash = hash64(nodeId + "#" + i);
                ring.put(vnodeHash, nodeId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void removeNode(String nodeId) {
        lock.writeLock().lock();
        try {
            if (!physicalNodes.remove(nodeId)) {
                return;
            }
            for (int i = 0; i < virtualNodes; i++) {
                long vnodeHash = hash64(nodeId + "#" + i);
                ring.remove(vnodeHash);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Returns the primary node responsible for `key` (ignoring health).
     */
    public String getPrimaryNode(String key) {
        List<String> prefs = getPreferenceList(key, 1, n -> true);
        return prefs.isEmpty() ? null : prefs.get(0);
    }

    /**
     * Walks clockwise on the hash ring starting at hash64(key), collecting up to
     * `replicationFactor` distinct physical nodes matching `healthFilter`.
     */
    public List<String> getPreferenceList(String key, int replicationFactor, Predicate<String> healthFilter) {
        lock.readLock().lock();
        try {
            if (ring.isEmpty() || replicationFactor <= 0) {
                return Collections.emptyList();
            }
            long hash = hash64(key);
            LinkedHashSet<String> selected = new LinkedHashSet<>();

            Map.Entry<Long, String> start = ring.ceilingEntry(hash);
            if (start == null) {
                start = ring.firstEntry();
            }

            // Walk from ceilingEntry to end of ring
            for (String nodeId : ring.tailMap(start.getKey(), true).values()) {
                if (healthFilter.test(nodeId)) {
                    selected.add(nodeId);
                    if (selected.size() >= replicationFactor) {
                        return new ArrayList<>(selected);
                    }
                }
            }

            // Wrap around from ring beginning up to start
            for (String nodeId : ring.headMap(start.getKey(), false).values()) {
                if (healthFilter.test(nodeId)) {
                    selected.add(nodeId);
                    if (selected.size() >= replicationFactor) {
                        return new ArrayList<>(selected);
                    }
                }
            }

            return new ArrayList<>(selected);
        } finally {
            lock.readLock().unlock();
        }
    }

    public int getVirtualNodesPerPhysical() {
        return virtualNodes;
    }

    public int getTotalVirtualNodes() {
        lock.readLock().lock();
        try {
            return ring.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    public Map<String, Integer> getVnodeCountsPerNode() {
        lock.readLock().lock();
        try {
            Map<String, Integer> counts = new HashMap<>();
            for (String node : ring.values()) {
                counts.merge(node, 1, Integer::sum);
            }
            return counts;
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<RingSlot> getRingSample(int maxSlots) {
        lock.readLock().lock();
        try {
            if (ring.isEmpty()) {
                return Collections.emptyList();
            }
            List<RingSlot> slots = new ArrayList<>();
            int step = Math.max(1, ring.size() / Math.max(1, maxSlots));
            int idx = 0;
            for (Map.Entry<Long, String> entry : ring.entrySet()) {
                if (idx % step == 0) {
                    // Normalize signed 64-bit hash to [0, 360) degrees for dashboard visualization
                    double angle = normalizeAngle(entry.getKey());
                    slots.add(new RingSlot(entry.getKey(), entry.getValue(), Math.round(angle * 100.0) / 100.0));
                }
                idx++;
            }
            return slots;
        } finally {
            lock.readLock().unlock();
        }
    }

    private static double normalizeAngle(long hash) {
        // Unsigned fraction in [0, 1)
        double upper = ((hash >>> 1) / (double) Long.MAX_VALUE) * 0.5;
        return Math.min(359.99, (hash < 0 ? 0.5 + upper : upper) * 360.0);
    }

    public record RingSlot(long token, String nodeId, double angleDegrees) {}
}
