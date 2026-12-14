package com.chronoskv.coordinator.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.chronoskv.coordinator.model.VectorClock.Comparison;
import java.util.Map;
import org.junit.jupiter.api.Test;

class VectorClockTest {

    @Test
    void detectsCausalOrderAndConcurrency() {
        VectorClock a = new VectorClock(Map.of("node-1", 1L, "node-2", 2L));
        VectorClock b = new VectorClock(Map.of("node-1", 2L, "node-2", 2L));
        assertEquals(Comparison.BEFORE, a.compare(b));
        assertEquals(Comparison.AFTER, b.compare(a));

        VectorClock c = new VectorClock(Map.of("node-1", 1L, "node-2", 3L));
        assertEquals(Comparison.CONCURRENT, b.compare(c));

        b.merge(c);
        assertEquals(2L, b.toMap().get("node-1"));
        assertEquals(3L, b.toMap().get("node-2"));
        assertEquals(Comparison.AFTER, b.compare(c));
    }
}
