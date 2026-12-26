package com.minidynamo.api;

import com.minidynamo.coordinator.Coordinator;
import com.minidynamo.metrics.DynamoMetrics;
import com.minidynamo.replication.QuorumNotMetException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Client-facing key-value API (spec §5). Any node coordinates the request. 200 on success,
 * 404 on absent/tombstoned keys, 503 when a quorum cannot be met.
 */
@RestController
@RequestMapping("/kv")
public class KvController {

    private final Coordinator coordinator;
    private final DynamoMetrics metrics;

    public KvController(Coordinator coordinator) {
        this(coordinator, DynamoMetrics.noop());
    }

    @Autowired
    public KvController(Coordinator coordinator, DynamoMetrics metrics) {
        this.coordinator = coordinator;
        this.metrics = metrics;
    }

    @GetMapping("/{key}")
    public ResponseEntity<byte[]> get(@PathVariable String key) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            Optional<byte[]> value = coordinator.get(key);
            if (value.isPresent()) {
                outcome = "ok";
                return ResponseEntity.ok(value.get());
            }
            outcome = "not_found";
            return ResponseEntity.notFound().build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } finally {
            metrics.recordRequest("get", outcome, System.nanoTime() - start);
        }
    }

    @PutMapping("/{key}")
    public ResponseEntity<Void> put(@PathVariable String key, InputStream body) throws IOException {
        // Raw request stream so any Content-Type works (see application.yml formcontent note).
        long start = System.nanoTime();
        String outcome = "error";
        try {
            coordinator.put(key, body.readAllBytes());
            outcome = "ok";
            return ResponseEntity.ok().build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } finally {
            metrics.recordRequest("put", outcome, System.nanoTime() - start);
        }
    }

    @DeleteMapping("/{key}")
    public ResponseEntity<Void> delete(@PathVariable String key) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            coordinator.delete(key);
            outcome = "ok";
            return ResponseEntity.ok().build();
        } catch (QuorumNotMetException e) {
            outcome = "quorum_not_met";
            throw e;
        } finally {
            metrics.recordRequest("delete", outcome, System.nanoTime() - start);
        }
    }

    @ExceptionHandler(QuorumNotMetException.class)
    public ResponseEntity<Void> quorumNotMet() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
    }
}
