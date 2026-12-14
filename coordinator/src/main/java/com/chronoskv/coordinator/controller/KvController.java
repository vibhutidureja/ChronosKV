package com.chronoskv.coordinator.controller;

import com.chronoskv.coordinator.model.KvModels.DeleteResponse;
import com.chronoskv.coordinator.model.KvModels.KvResponse;
import com.chronoskv.coordinator.model.KvModels.PutRequest;
import com.chronoskv.coordinator.model.KvModels.QueryResponse;
import com.chronoskv.coordinator.service.QuorumCoordinatorService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class KvController {

    private final QuorumCoordinatorService coordinatorService;

    public KvController(QuorumCoordinatorService coordinatorService) {
        this.coordinatorService = coordinatorService;
    }

    @PutMapping("/kv/{key}")
    public ResponseEntity<KvResponse> putKey(
            @PathVariable String key,
            @Valid @RequestBody PutRequest request) {
        return ResponseEntity.ok(coordinatorService.put(key, request));
    }

    @GetMapping("/kv/{key}")
    public ResponseEntity<KvResponse> getKey(@PathVariable String key) {
        return ResponseEntity.ok(coordinatorService.get(key));
    }

    @DeleteMapping("/kv/{key}")
    public ResponseEntity<DeleteResponse> deleteKey(@PathVariable String key) {
        return ResponseEntity.ok(coordinatorService.delete(key));
    }

    @GetMapping("/query")
    public ResponseEntity<QueryResponse> queryByTag(@RequestParam String tag) {
        return ResponseEntity.ok(coordinatorService.queryByTag(tag));
    }
}
