package com.chronoskv.coordinator.service;

import com.chronoskv.coordinator.model.StorageNode;
import com.chronoskv.coordinator.model.StorageNode.NodeMetricsSnapshot;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Background Heartbeat Health Monitor running every 2 seconds to detect failed
 * storage nodes and pull hot-key prediction telemetry.
 */
@Service
public class HeartbeatMonitor {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatMonitor.class);

    private final ClusterRegistryService registry;
    private final NodeClient nodeClient;

    public HeartbeatMonitor(ClusterRegistryService registry, NodeClient nodeClient) {
        this.registry = registry;
        this.nodeClient = nodeClient;
    }

    @PostConstruct
    public void initialProbe() {
        pollAllNodes();
    }

    @Scheduled(fixedDelayString = "${chronos.heartbeat-interval-ms:2000}")
    public void pollAllNodes() {
        for (StorageNode node : registry.getAllNodes()) {
            pollSingleNode(node);
        }
    }

    public void pollSingleNode(StorageNode node) {
        boolean wasAlive = node.isAlive();
        try {
            long rttMs = nodeClient.pingHealth(node);
            node.markAlive(rttMs);
            if (!wasAlive) {
                log.info("Storage node {} RECOVERED (rtt={}ms)", node.getId(), rttMs);
            }
            try {
                NodeMetricsSnapshot metrics = nodeClient.fetchMetrics(node);
                node.setMetrics(metrics);
            } catch (Exception metricsEx) {
                log.debug("Failed fetching metrics from {}: {}", node.getId(), metricsEx.getMessage());
            }
        } catch (Exception ex) {
            node.markDead();
            if (wasAlive) {
                log.warn("Storage node {} marked DEAD: {}", node.getId(), ex.getMessage());
            }
        }
    }
}
