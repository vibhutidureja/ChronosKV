package com.chronoskv.coordinator.config;

import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "chronos")
public class ClusterProperties {

    private int virtualNodes = 100;
    private int replicationFactor = 3;
    private int writeQuorum = 2;
    private int readQuorum = 2;
    private long heartbeatIntervalMs = 2000;
    private long nodeTimeoutMs = 1500;
    private List<String> apiKeys = new ArrayList<>(List.of("chronos-dev-key-2026"));
    private RateLimit rateLimit = new RateLimit();
    private List<NodeEndpoint> nodes = new ArrayList<>();

    public int getVirtualNodes() {
        return virtualNodes;
    }

    public void setVirtualNodes(int virtualNodes) {
        this.virtualNodes = virtualNodes;
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }

    public void setReplicationFactor(int replicationFactor) {
        this.replicationFactor = replicationFactor;
    }

    public int getWriteQuorum() {
        return writeQuorum;
    }

    public void setWriteQuorum(int writeQuorum) {
        this.writeQuorum = writeQuorum;
    }

    public int getReadQuorum() {
        return readQuorum;
    }

    public void setReadQuorum(int readQuorum) {
        this.readQuorum = readQuorum;
    }

    public long getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(long heartbeatIntervalMs) {
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public long getNodeTimeoutMs() {
        return nodeTimeoutMs;
    }

    public void setNodeTimeoutMs(long nodeTimeoutMs) {
        this.nodeTimeoutMs = nodeTimeoutMs;
    }

    public List<String> getApiKeys() {
        return apiKeys;
    }

    public void setApiKeys(List<String> apiKeys) {
        this.apiKeys = apiKeys;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    public void setRateLimit(RateLimit rateLimit) {
        this.rateLimit = rateLimit;
    }

    public List<NodeEndpoint> getNodes() {
        return nodes;
    }

    public void setNodes(List<NodeEndpoint> nodes) {
        this.nodes = nodes;
    }

    public static class RateLimit {
        private long capacity = 5000;
        private long refillPerSecond = 2500;

        public long getCapacity() {
            return capacity;
        }

        public void setCapacity(long capacity) {
            this.capacity = capacity;
        }

        public long getRefillPerSecond() {
            return refillPerSecond;
        }

        public void setRefillPerSecond(long refillPerSecond) {
            this.refillPerSecond = refillPerSecond;
        }
    }

    public static class NodeEndpoint {
        private String id;
        private String url;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }
    }
}
