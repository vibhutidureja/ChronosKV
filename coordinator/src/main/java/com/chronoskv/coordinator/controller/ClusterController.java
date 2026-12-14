package com.chronoskv.coordinator.controller;

import com.chronoskv.coordinator.model.ClusterStatusResponse;
import com.chronoskv.coordinator.model.StorageNode;
import com.chronoskv.coordinator.service.ClusterRegistryService;
import com.chronoskv.coordinator.service.HeartbeatMonitor;
import com.chronoskv.coordinator.service.NodeClient;
import com.chronoskv.coordinator.service.QuorumCoordinatorService;
import java.io.IOException;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/cluster")
public class ClusterController {

    private final QuorumCoordinatorService coordinatorService;
    private final ClusterRegistryService registry;
    private final NodeClient nodeClient;
    private final HeartbeatMonitor heartbeatMonitor;

    public ClusterController(
            QuorumCoordinatorService coordinatorService,
            ClusterRegistryService registry,
            NodeClient nodeClient,
            HeartbeatMonitor heartbeatMonitor) {
        this.coordinatorService = coordinatorService;
        this.registry = registry;
        this.nodeClient = nodeClient;
        this.heartbeatMonitor = heartbeatMonitor;
    }

    @GetMapping("/status")
    public ResponseEntity<ClusterStatusResponse> status() {
        return ResponseEntity.ok(coordinatorService.getClusterStatus());
    }

    @PostMapping("/nodes/{nodeId}/simulate-failure")
    public ResponseEntity<Map<String, Object>> simulateFailure(@PathVariable String nodeId)
            throws IOException, InterruptedException {
        StorageNode node = registry.getNode(nodeId);
        if (node == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "Unknown node: " + nodeId));
        }
        nodeClient.triggerChaosFail(node);
        heartbeatMonitor.pollSingleNode(node);
        return ResponseEntity.ok(Map.of(
                "nodeId", nodeId,
                "status", node.getStatus().name(),
                "action", "simulated_failure"));
    }

    @PostMapping("/nodes/{nodeId}/recover")
    public ResponseEntity<Map<String, Object>> recoverNode(@PathVariable String nodeId)
            throws IOException, InterruptedException {
        StorageNode node = registry.getNode(nodeId);
        if (node == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "Unknown node: " + nodeId));
        }
        nodeClient.triggerChaosRecover(node);
        heartbeatMonitor.pollSingleNode(node);
        return ResponseEntity.ok(Map.of(
                "nodeId", nodeId,
                "status", node.getStatus().name(),
                "action", "recovered"));
    }
}
