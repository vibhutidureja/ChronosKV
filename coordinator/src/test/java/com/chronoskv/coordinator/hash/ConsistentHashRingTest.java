package com.chronoskv.coordinator.hash;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {

    @Test
    void virtualNodesEnsureBalancedDistribution() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("node-1");
        ring.addNode("node-2");
        ring.addNode("node-3");

        assertEquals(300, ring.getTotalVirtualNodes());

        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < 3000; i++) {
            String primary = ring.getPrimaryNode("key:" + i);
            counts.merge(primary, 1, Integer::sum);
        }

        // With 100 vnodes per physical node, each node should receive a healthy share (~1000 +/- 350)
        for (String nodeId : List.of("node-1", "node-2", "node-3")) {
            int c = counts.getOrDefault(nodeId, 0);
            assertTrue(c > 600 && c < 1400, "Imbalanced partition count for " + nodeId + ": " + c);
        }
    }

    @Test
    void preferenceListReturnsDistinctNodesAndSkipsUnhealthy() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("node-1");
        ring.addNode("node-2");
        ring.addNode("node-3");

        List<String> allThree = ring.getPreferenceList("session:abc", 3, n -> true);
        assertEquals(3, allThree.size());
        assertEquals(3, Set.copyOf(allThree).size());

        String failedNode = allThree.get(0);
        List<String> failoverList = ring.getPreferenceList(
                "session:abc", 3, n -> !n.equals(failedNode));

        assertEquals(2, failoverList.size());
        assertFalse(failoverList.contains(failedNode));
    }

    @Test
    void addingOrRemovingNodeMinimizesKeyMovement() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("node-1");
        ring.addNode("node-2");
        ring.addNode("node-3");

        Map<String, String> before = new HashMap<>();
        for (int i = 0; i < 1000; i++) {
            String key = "item:" + i;
            before.put(key, ring.getPrimaryNode(key));
        }

        ring.addNode("node-4");
        int moved = 0;
        for (int i = 0; i < 1000; i++) {
            String key = "item:" + i;
            if (!before.get(key).equals(ring.getPrimaryNode(key))) {
                moved++;
            }
        }

        // Adding a 4th node should move roughly ~25% of keys (well under 40%)
        assertTrue(moved > 120 && moved < 400, "Unexpected key movement count: " + moved);
        assertNotEquals(300, ring.getTotalVirtualNodes());
    }
}
