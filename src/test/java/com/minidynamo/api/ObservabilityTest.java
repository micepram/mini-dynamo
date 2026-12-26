package com.minidynamo.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@TestPropertySource(
        properties = {
            "minidynamo.node-id=node1",
            "minidynamo.seeds=",
            "minidynamo.n=1",
            "minidynamo.r=1",
            "minidynamo.w=1",
            "minidynamo.storage-engine=inmemory"
        })
class ObservabilityTest {

    @Autowired TestRestTemplate http;

    @Test
    @SuppressWarnings("unchecked")
    void adminStatusAndPrometheusExposeMetrics() {
        ResponseEntity<Void> put = http.exchange("/kv/obs-key", HttpMethod.PUT, new HttpEntity<>("hello"), Void.class);
        assertThat(put.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<String> get = http.getForEntity("/kv/obs-key", String.class);
        assertThat(get.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(get.getBody()).isEqualTo("hello");

        ResponseEntity<Map> status = http.getForEntity("/admin/status", Map.class);
        assertThat(status.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(status.getBody()).containsEntry("nodeId", "node1");
        assertThat(status.getBody()).containsEntry("storageEngine", "inmemory");
        assertThat(((Number) status.getBody().get("keyCount")).longValue()).isGreaterThanOrEqualTo(1L);

        ResponseEntity<Map> records = http.getForEntity("/admin/records?prefix=obs-", Map.class);
        assertThat(records.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(records.getBody()).containsKey("obs-key");

        ResponseEntity<String> prom = http.getForEntity("/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(prom.getBody()).contains("minidynamo_requests_seconds");
        assertThat(prom.getBody()).contains("minidynamo_hints_pending");
        assertThat(prom.getBody()).contains("minidynamo_gossip_alive_nodes");
    }
}
