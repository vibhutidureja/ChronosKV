package com.chronoskv.coordinator.service;

import com.chronoskv.coordinator.config.ClusterProperties;
import com.chronoskv.coordinator.config.ClusterProperties.NodeEndpoint;
import com.chronoskv.coordinator.hash.ConsistentHashRing;
import com.chronoskv.coordinator.model.StorageNode;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Service;

@Service
public class ClusterRegistryService {

    private final ConsistentHashRing ring;
    private final Map<String, StorageNode> nodes = new LinkedHashMap<>();

    public ClusterRegistryService(ClusterProperties properties) {
        this.ring = new ConsistentHashRing(properties.getVirtualNodes());
        for (NodeEndpoint endpoint : properties.getNodes()) {
            StorageNode node = new StorageNode(endpoint.getId(), endpoint.getUrl());
            nodes.put(endpoint.getId(), node);
            ring.addNode(endpoint.getId());
        }
    }

    public ConsistentHashRing getRing() {
        return ring;
    }

    public Collection<StorageNode> getAllNodes() {
        return nodes.values();
    }

    public StorageNode getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    public List<StorageNode> getHealthyNodes() {
        List<StorageNode> healthy = new ArrayList<>();
        for (StorageNode node : nodes.values()) {
            if (node.isAlive()) {
                healthy.add(node);
            }
        }
        return healthy;
    }

    public boolean isNodeAlive(String nodeId) {
        StorageNode node = nodes.get(nodeId);
        return node != null && node.isAlive();
    }

    public List<StorageNode> getPreferenceNodes(String key, int replicationFactor) {
        List<String> nodeIds = ring.getPreferenceList(key, replicationFactor, this::isNodeAlive);
        List<StorageNode> result = new ArrayList<>(nodeIds.size());
        for (String id : nodeIds) {
            StorageNode n = nodes.get(id);
            if (n != null) {
                result.add(n);
            }
        }
        return result;
    }

    public String getPrimaryNodeId(String key) {
        return ring.getPrimaryNode(key);
    }
}
