package com.chronoskv.coordinator.service;

import com.chronoskv.coordinator.config.ClusterProperties;
import com.chronoskv.coordinator.model.KvModels.InternalGetResponse;
import com.chronoskv.coordinator.model.KvModels.InternalPutPayload;
import com.chronoskv.coordinator.model.KvModels.InternalPutResponse;
import com.chronoskv.coordinator.model.KvModels.InternalQueryResponse;
import com.chronoskv.coordinator.model.StorageNode;
import com.chronoskv.coordinator.model.StorageNode.NodeMetricsSnapshot;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class NodeClient {

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final Duration requestTimeout;

    public NodeClient(HttpClient httpClient, ObjectMapper objectMapper, ClusterProperties properties) {
        this.httpClient = httpClient;
        this.objectMapper = objectMapper;
        this.requestTimeout = Duration.ofMillis(properties.getNodeTimeoutMs());
    }

    public InternalPutResponse put(StorageNode node, InternalPutPayload payload)
            throws IOException, InterruptedException {
        String body = objectMapper.writeValueAsString(payload);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/put"))
                .timeout(requestTimeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IOException("Node " + node.getId() + " PUT failed with HTTP " + resp.statusCode());
        }
        return objectMapper.readValue(resp.body(), InternalPutResponse.class);
    }

    public InternalGetResponse get(StorageNode node, String key)
            throws IOException, InterruptedException {
        String encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/get/" + encodedKey))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IOException("Node " + node.getId() + " GET failed with HTTP " + resp.statusCode());
        }
        return objectMapper.readValue(resp.body(), InternalGetResponse.class);
    }

    public InternalQueryResponse queryByTag(StorageNode node, String tag)
            throws IOException, InterruptedException {
        String encodedTag = URLEncoder.encode(tag, StandardCharsets.UTF_8);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/query?tag=" + encodedTag))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) {
            throw new IOException("Node " + node.getId() + " QUERY failed with HTTP " + resp.statusCode());
        }
        return objectMapper.readValue(resp.body(), InternalQueryResponse.class);
    }

    public long pingHealth(StorageNode node) throws IOException, InterruptedException {
        long startNs = System.nanoTime();
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/health"))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IOException("Node " + node.getId() + " health check returned HTTP " + resp.statusCode());
        }
        return Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
    }

    public NodeMetricsSnapshot fetchMetrics(StorageNode node) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/metrics"))
                .timeout(requestTimeout)
                .GET()
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IOException("Node " + node.getId() + " metrics returned HTTP " + resp.statusCode());
        }
        return objectMapper.readValue(resp.body(), NodeMetricsSnapshot.class);
    }

    public void triggerChaosFail(StorageNode node) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/chaos/fail"))
                .timeout(requestTimeout)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    public void triggerChaosRecover(StorageNode node) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(node.getUrl() + "/internal/chaos/recover"))
                .timeout(requestTimeout)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }
}
