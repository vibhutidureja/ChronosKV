package com.chronoskv.coordinator.service;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * Lock-free-ish circular buffer tracking recent request latencies (in milliseconds)
 * to compute p50, p95, and p99 percentiles.
 */
@Component
public class LatencyTracker {

    private static final int WINDOW_SIZE = 2048;

    private final double[] samples = new double[WINDOW_SIZE];
    private final AtomicInteger writeIndex = new AtomicInteger(0);
    private final AtomicLong totalCount = new AtomicLong(0);

    public synchronized void recordMs(double latencyMs) {
        int idx = writeIndex.getAndIncrement() % WINDOW_SIZE;
        samples[idx] = Math.max(0.0, latencyMs);
        totalCount.incrementAndGet();
    }

    public synchronized LatencyPercentiles snapshot() {
        long count = totalCount.get();
        if (count == 0) {
            return new LatencyPercentiles(0.0, 0.0, 0.0);
        }
        int len = (int) Math.min(count, WINDOW_SIZE);
        double[] copy = Arrays.copyOf(samples, len);
        Arrays.sort(copy);
        return new LatencyPercentiles(
                round2(percentile(copy, 0.50)),
                round2(percentile(copy, 0.95)),
                round2(percentile(copy, 0.99)));
    }

    private static double percentile(double[] sorted, double p) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int idx = (int) Math.ceil(p * sorted.length) - 1;
        int clamped = Math.max(0, Math.min(sorted.length - 1, idx));
        return sorted[clamped];
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    public record LatencyPercentiles(double p50Ms, double p95Ms, double p99Ms) {}
}
