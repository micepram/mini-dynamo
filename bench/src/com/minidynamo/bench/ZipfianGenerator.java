package com.minidynamo.bench;

import java.util.concurrent.ThreadLocalRandom;

/**
 * YCSB-compatible Scrambled Zipfian key generator (Gray et al., SIGMOD 1994).
 *
 * <p>Generates skewed popularity over {@code [0, itemCount)} with Zipf constant {@code theta}
 * (default 0.99) and scrambles the output via FNV-1a so hot keys are scattered uniformly across
 * the consistent-hash ring instead of clustering on consecutive key IDs.
 */
public final class ZipfianGenerator {

    private final long items;
    private final double theta;
    private final double alpha;
    private final double zetan;
    private final double eta;
    private final double zeta2theta;

    public ZipfianGenerator(long items, double theta) {
        this.items = items;
        this.theta = theta;
        this.zeta2theta = zeta(2, theta);
        this.zetan = zeta(items, theta);
        this.alpha = 1.0 / (1.0 - theta);
        this.eta = (1.0 - Math.pow(2.0 / items, 1.0 - theta)) / (1.0 - zeta2theta / zetan);
    }

    public long nextScrambled() {
        long raw = nextRaw();
        return Math.floorMod(fnvHash64(raw), items);
    }

    private long nextRaw() {
        double u = ThreadLocalRandom.current().nextDouble();
        double uz = u * zetan;
        if (uz < 1.0) {
            return 0L;
        }
        if (uz < 1.0 + Math.pow(0.5, theta)) {
            return 1L;
        }
        return (long) (items * Math.pow(eta * u - eta + 1.0, alpha));
    }

    private static double zeta(long n, double theta) {
        double sum = 0.0;
        for (long i = 1; i <= n; i++) {
            sum += 1.0 / Math.pow(i, theta);
        }
        return sum;
    }

    private static long fnvHash64(long val) {
        long hash = 0xCBF29CE484222325L;
        for (int i = 0; i < 8; i++) {
            long octet = val & 0xFFL;
            val >>>= 8;
            hash ^= octet;
            hash *= 0x100000001B3L;
        }
        return hash;
    }
}
