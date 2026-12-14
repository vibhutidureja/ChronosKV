package com.chronoskv.coordinator.security;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TokenBucketRateLimiterTest {

    @Test
    void enforcesCapacityAndRefillsOverTime() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(3, 10);
        long t0 = 1_000_000_000L;

        assertTrue(limiter.tryConsume("client-a", t0).allowed());
        assertTrue(limiter.tryConsume("client-a", t0).allowed());
        assertTrue(limiter.tryConsume("client-a", t0).allowed());
        assertFalse(limiter.tryConsume("client-a", t0).allowed());

        // Different client has independent bucket
        assertTrue(limiter.tryConsume("client-b", t0).allowed());

        // Advance 200ms -> refills 2 tokens at 10 tokens/sec
        long t1 = t0 + 200_000_000L;
        assertTrue(limiter.tryConsume("client-a", t1).allowed());
        assertTrue(limiter.tryConsume("client-a", t1).allowed());
        assertFalse(limiter.tryConsume("client-a", t1).allowed());
    }
}
