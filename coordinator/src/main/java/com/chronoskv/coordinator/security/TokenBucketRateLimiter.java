package com.chronoskv.coordinator.security;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe per-client Token Bucket Rate Limiter.
 */
public class TokenBucketRateLimiter {

    private final long capacity;
    private final double refillPerNano;
    private final ConcurrentMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(long capacity, long refillPerSecond) {
        if (capacity <= 0 || refillPerSecond <= 0) {
            throw new IllegalArgumentException("capacity and refillPerSecond must be positive");
        }
        this.capacity = capacity;
        this.refillPerNano = refillPerSecond / 1_000_000_000.0;
    }

    public ConsumeResult tryConsume(String clientId) {
        return tryConsume(clientId, System.nanoTime());
    }

    public ConsumeResult tryConsume(String clientId, long nowNanos) {
        Bucket bucket = buckets.computeIfAbsent(clientId, k -> new Bucket(capacity, nowNanos));
        return bucket.tryConsume(capacity, refillPerNano, nowNanos);
    }

    public long getCapacity() {
        return capacity;
    }

    public record ConsumeResult(boolean allowed, long remainingTokens, long retryAfterSeconds) {}

    private static final class Bucket {
        private double tokens;
        private long lastRefillNanos;

        Bucket(long initialTokens, long nowNanos) {
            this.tokens = initialTokens;
            this.lastRefillNanos = nowNanos;
        }

        synchronized ConsumeResult tryConsume(long maxCapacity, double refillPerNano, long nowNanos) {
            long elapsed = Math.max(0L, nowNanos - lastRefillNanos);
            if (elapsed > 0) {
                tokens = Math.min(maxCapacity, tokens + elapsed * refillPerNano);
                lastRefillNanos = nowNanos;
            }
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return new ConsumeResult(true, (long) Math.floor(tokens), 0L);
            }
            double deficit = 1.0 - tokens;
            long waitSec = Math.max(1L, (long) Math.ceil((deficit / refillPerNano) / 1_000_000_000.0));
            return new ConsumeResult(false, 0L, waitSec);
        }
    }
}
