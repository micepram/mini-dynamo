package com.minidynamo.failure;

import com.minidynamo.config.MiniDynamoProperties;
import com.minidynamo.ring.Node;
import java.io.IOException;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;

/**
 * Optional, opt-in network fault injector for automated chaos experiments (partitions, latency,
 * jitter). Strictly gated by {@code minidynamo.chaos-enabled=true}; when disabled it is a single
 * boolean guard with negligible overhead.
 */
@Component
public class ChaosFaultInjector {

    private final boolean enabled;
    private final Set<String> blockedPeers = ConcurrentHashMap.newKeySet();
    private volatile long latencyMs = 0;
    private volatile long jitterMs = 0;

    @Autowired
    public ChaosFaultInjector(MiniDynamoProperties props) {
        this.enabled = props.chaosEnabled();
    }

    public static ChaosFaultInjector disabled() {
        return new ChaosFaultInjector(false);
    }

    private ChaosFaultInjector(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setPartition(Collection<String> blocked, long latencyMs, long jitterMs) {
        if (!enabled) {
            throw new IllegalStateException("Chaos fault injection is disabled (set CHAOS_ENABLED=true)");
        }
        blockedPeers.clear();
        if (blocked != null) {
            blockedPeers.addAll(blocked);
        }
        this.latencyMs = Math.max(0, latencyMs);
        this.jitterMs = Math.max(0, jitterMs);
    }

    public void heal() {
        blockedPeers.clear();
        this.latencyMs = 0;
        this.jitterMs = 0;
    }

    public Set<String> blockedPeers() {
        return Set.copyOf(blockedPeers);
    }

    public long latencyMs() {
        return latencyMs;
    }

    public long jitterMs() {
        return jitterMs;
    }

    /** Called before every peer RPC (replication, gossip, anti-entropy) when chaos is enabled. */
    public void beforePeerRpc(Node peer) {
        if (!enabled) {
            return;
        }
        long base = this.latencyMs;
        long jit = this.jitterMs;
        if (base > 0 || jit > 0) {
            long delay = base + (jit > 0 ? ThreadLocalRandom.current().nextLong(jit + 1) : 0);
            if (delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        if (blockedPeers.contains(peer.address())) {
            throw new ResourceAccessException(
                    "chaos: network partition to " + peer.address(),
                    new IOException("Connection dropped by chaos partition"));
        }
    }
}
