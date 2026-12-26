package com.minidynamo.ring;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Consistent-hash ring with virtual nodes (spec §4). Immutable: a membership change builds a new
 * ring. Each physical {@link Node} owns {@code vnodes} positions, placed by hashing
 * {@code address#i} with SHA-256 (truncated to a long) for uniform distribution.
 *
 * <p>Backed by pre-sorted primitive arrays for zero-copy {@code O(log V + n)} clockwise preference
 * list lookups and a {@link ThreadLocal} SHA-256 digest instance to avoid JCA lookup contention.
 */
public final class HashRing {

    private static final ThreadLocal<MessageDigest> SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    });

    private final long[] hashes;
    private final Node[] nodes;
    private final int vnodes;
    private final int distinctNodes;

    public HashRing(Collection<Node> nodes, int vnodes) {
        this.vnodes = vnodes;
        TreeMap<Long, Node> sorted = new TreeMap<>();
        for (Node node : nodes) {
            for (int i = 0; i < vnodes; i++) {
                sorted.put(hash(node.address() + "#" + i), node);
            }
        }
        int size = sorted.size();
        this.hashes = new long[size];
        this.nodes = new Node[size];
        int idx = 0;
        for (Map.Entry<Long, Node> e : sorted.entrySet()) {
            this.hashes[idx] = e.getKey();
            this.nodes[idx] = e.getValue();
            idx++;
        }
        this.distinctNodes = (int) nodes.stream().distinct().count();
    }

    /**
     * Preference list for a key (spec §4): walk the ring clockwise from the key's position and
     * collect the first {@code n} distinct physical nodes. Returns fewer than {@code n} only if the
     * ring has fewer than {@code n} distinct nodes.
     */
    public List<Node> preferenceList(String key, int n) {
        int len = hashes.length;
        if (len == 0 || n <= 0) {
            return List.of();
        }
        int target = Math.min(n, distinctNodes);
        List<Node> result = new ArrayList<>(target);
        long startHash = hash(key);
        int pos = Arrays.binarySearch(hashes, startHash);
        int startIdx = pos >= 0 ? pos : -pos - 1;
        if (startIdx == len) {
            startIdx = 0;
        }
        for (int step = 0; step < len; step++) {
            Node candidate = nodes[(startIdx + step) % len];
            if (!result.contains(candidate)) {
                result.add(candidate);
                if (result.size() == target) {
                    break;
                }
            }
        }
        return result;
    }

    public int vnodes() {
        return vnodes;
    }

    public int distinctNodes() {
        return distinctNodes;
    }

    /** SHA-256 of the input, first 8 bytes folded into a long. Deterministic. Reused by anti-entropy bucketing. */
    public static long hash(String input) {
        MessageDigest md = SHA256.get();
        md.reset();
        byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
        long h = 0;
        for (int i = 0; i < 8; i++) {
            h = (h << 8) | (digest[i] & 0xffL);
        }
        return h;
    }
}
