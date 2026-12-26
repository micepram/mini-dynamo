package com.minidynamo.config;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.pool.PoolReusePolicy;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * Beans for coordinator fan-out, isolated background read-repair, and pooled internal HTTP
 * transport.
 *
 * <p>Optimized from the baseline fixed-16 platform thread pool + unpooled {@code HttpURLConnection}
 * (which saturated at >16 in-flight requests and exhausted ephemeral ports under concurrency >= 32)
 * to Java 21 virtual threads + Apache HttpClient 5 persistent connection pooling.
 */
@Configuration
public class CoordinationConfig {

    /** Unbounded Java 21 virtual-thread executor for foreground quorum fan-out. */
    @Bean(name = "coordinatorExecutor", destroyMethod = "close")
    public ExecutorService coordinatorExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Dedicated bounded executor for asynchronous read-repair so repair bursts never starve
     * foreground client quorum requests. Drops oldest/excess repairs gracefully under saturation
     * (anti-entropy remains the durability backstop).
     */
    @Bean(name = "readRepairExecutor", destroyMethod = "shutdown")
    public ExecutorService readRepairExecutor() {
        return new ThreadPoolExecutor(
                4,
                16,
                30L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(2048),
                Thread.ofVirtual().name("read-repair-", 0).factory(),
                new ThreadPoolExecutor.DiscardPolicy());
    }

    @Bean(destroyMethod = "close")
    public CloseableHttpClient internalHttpClient() {
        ConnectionConfig connConfig = ConnectionConfig.custom()
                .setConnectTimeout(Timeout.ofSeconds(1))
                .setSocketTimeout(Timeout.ofSeconds(2))
                .setTimeToLive(TimeValue.ofMinutes(5))
                .build();

        PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
                .setDefaultConnectionConfig(connConfig)
                .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.LAX)
                .setConnPoolPolicy(PoolReusePolicy.LIFO)
                .setMaxConnTotal(512)
                .setMaxConnPerRoute(128)
                .build();

        RequestConfig requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(Timeout.ofSeconds(1))
                .setResponseTimeout(Timeout.ofSeconds(2))
                .build();

        return HttpClients.custom()
                .setConnectionManager(cm)
                .setDefaultRequestConfig(requestConfig)
                .evictExpiredConnections()
                .evictIdleConnections(TimeValue.ofSeconds(30))
                .disableAutomaticRetries()
                .build();
    }

    /** Pooled keep-alive HTTP client with fail-fast timeouts for peer-to-peer RPCs. */
    @Bean
    public RestClient internalRestClient(CloseableHttpClient internalHttpClient) {
        HttpComponentsClientHttpRequestFactory factory =
                new HttpComponentsClientHttpRequestFactory(internalHttpClient);
        return RestClient.builder().requestFactory(factory).build();
    }
}
