package com.chronoskv.coordinator.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Logical Vector Clock used to establish causal ordering and detect concurrent
 * updates across replicas for Read-Repair reconciliation.
 */
public class VectorClock {

    public enum Comparison {
        BEFORE,
        AFTER,
        EQUAL,
        CONCURRENT
    }

    private final Map<String, Long> versions;

    public VectorClock() {
        this.versions = new HashMap<>();
    }

    public VectorClock(Map<String, Long> initial) {
        this.versions = initial != null ? new HashMap<>(initial) : new HashMap<>();
    }

    public synchronized void increment(String nodeId) {
        versions.merge(nodeId, 1L, Long::sum);
    }

    public synchronized void merge(VectorClock other) {
        if (other == null) {
            return;
        }
        for (Map.Entry<String, Long> entry : other.versions.entrySet()) {
            versions.merge(entry.getKey(), entry.getValue(), Math::max);
        }
    }

    public synchronized VectorClock copy() {
        return new VectorClock(this.versions);
    }

    public synchronized Map<String, Long> toMap() {
        return Collections.unmodifiableMap(new HashMap<>(versions));
    }

    public Comparison compare(VectorClock other) {
        Map<String, Long> a = this.toMap();
        Map<String, Long> b = other != null ? other.toMap() : Map.of();

        Set<String> allKeys = new HashSet<>(a.keySet());
        allKeys.addAll(b.keySet());

        boolean aGreater = false;
        boolean bGreater = false;

        for (String key : allKeys) {
            long av = a.getOrDefault(key, 0L);
            long bv = b.getOrDefault(key, 0L);
            if (av > bv) {
                aGreater = true;
            } else if (bv > av) {
                bGreater = true;
            }
        }

        if (!aGreater && !bGreater) {
            return Comparison.EQUAL;
        }
        if (aGreater && !bGreater) {
            return Comparison.AFTER;
        }
        if (bGreater && !aGreater) {
            return Comparison.BEFORE;
        }
        return Comparison.CONCURRENT;
    }
}
