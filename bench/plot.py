#!/usr/bin/env python3
"""
Generates publication-grade SVG benchmark & chaos charts from logged CSV/JSON outputs.
Usage: python3 bench/plot.py
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
BENCH_DIR = ROOT / "docs" / "benchmarks"

# Clean palette legible on both GitHub Light and Dark themes (with light card surface).
BG_COLOR = "#ffffff"
PANEL_BG = "#f8fafc"
GRID_COLOR = "#e2e8f0"
TEXT_COLOR = "#0f172a"
MUTED_TEXT = "#475569"

C_BASE = "#e11d48"      # Rose-600 (Baseline / before)
C_OPT = "#2563eb"       # Blue-600 (Optimized / after)
C_TEAL = "#0d9488"      # Teal-600 (Reads / Healthy)
C_AMBER = "#d97706"     # Amber-600 (Writes / Hints)
C_PURPLE = "#7c3aed"    # Violet-600 (p99.9)
C_SLATE = "#64748b"     # Slate-500

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.titlesize": 12,
    "axes.titleweight": "bold",
    "axes.labelsize": 10,
    "axes.edgecolor": "#cbd5e1",
    "axes.facecolor": PANEL_BG,
    "figure.facecolor": BG_COLOR,
    "savefig.facecolor": BG_COLOR,
    "text.color": TEXT_COLOR,
    "axes.labelcolor": TEXT_COLOR,
    "xtick.color": MUTED_TEXT,
    "ytick.color": MUTED_TEXT,
})


def load_csv(path: Path) -> dict[str, dict[str, str]]:
    rows: dict[str, dict[str, str]] = {}
    with path.open() as f:
        for row in csv.DictReader(f):
            rows[row["label"]] = row
    return rows


def ok_ops_sec(row: dict[str, str]) -> float:
    return float(row["ok_ops"]) / float(row["duration_sec"])


def err_rate_pct(row: dict[str, str]) -> float:
    total = max(1.0, float(row["total_ops"]))
    failed = float(row["quorum_503_ops"]) + float(row["error_ops"])
    return 100.0 * failed / total


def style_ax(ax) -> None:
    ax.grid(True, axis="y", color=GRID_COLOR, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)


def plot_before_after(base: dict[str, dict[str, str]], opt: dict[str, dict[str, str]]) -> None:
    cases = [
        ("rocksdb3_ycsba_c32", "YCSB-A\nc=32"),
        ("rocksdb3_ycsba_c64", "YCSB-A\nc=64"),
        ("rocksdb3_write100_c32", "Write 100%\nc=32"),
        ("rocksdb3_ycsbb_zipf_c32", "YCSB-B Zipf\nc=32"),
        ("rocksdb3_ycsba_4kb_c32", "YCSB-A 4KB\nc=32"),
        ("inmem3_ycsba_c64", "In-Mem\nc=64"),
        ("rocksdb3_sync_ycsba_c32", "RocksDB\nfsync c=32"),
    ]
    labels = [c[1] for c in cases]
    base_tp = [ok_ops_sec(base[c[0]]) for c in cases]
    opt_tp = [ok_ops_sec(opt[c[0]]) for c in cases]
    base_p99 = [float(base[c[0]]["p99_ms"]) for c in cases]
    opt_p99 = [float(opt[c[0]]["p99_ms"]) for c in cases]
    base_err = [err_rate_pct(base[c[0]]) for c in cases]

    x = np.arange(len(cases))
    width = 0.36

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=140)
    fig.suptitle(
        "mini-dynamo Systems Optimization: Baseline vs. Optimized (3-Node Cluster, N=3 R=2 W=2)",
        fontsize=13.5, fontweight="bold", y=0.98,
    )

    # Panel 1: Successful throughput (ok ops/s)
    b1 = ax1.bar(x - width / 2, base_tp, width, label="Baseline (Fixed-16 + HttpURLConnection)", color=C_BASE, zorder=3)
    b2 = ax1.bar(x + width / 2, opt_tp, width, label="Optimized (Virtual Threads + HttpClient5 + Striped RocksDB)", color=C_OPT, zorder=3)
    style_ax(ax1)
    ax1.set_title("Successful Throughput (HTTP 200 ops/sec — Higher is Better)")
    ax1.set_ylabel("Successful Ops / sec")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=8.5)
    ax1.set_ylim(0, max(opt_tp) * 1.24)
    ax1.legend(loc="upper right", fontsize=8, frameon=True, facecolor="#ffffff")

    for i, (bt, ot) in enumerate(zip(base_tp, opt_tp)):
        mult = ot / max(1.0, bt)
        ax1.text(
            x[i] + width / 2, ot + max(opt_tp) * 0.02,
            f"{mult:.1f}x", ha="center", va="bottom", fontsize=8.5, fontweight="bold", color=C_OPT,
        )
        if base_err[i] >= 1.0:
            ax1.text(
                x[i] - width / 2, bt + max(opt_tp) * 0.015,
                f"{base_err[i]:.0f}% err", ha="center", va="bottom", fontsize=7.2, color=C_BASE,
            )

    # Panel 2: p99 Latency (log scale)
    ax2.bar(x - width / 2, base_p99, width, label="Baseline p99 (with 503/socket errors)", color=C_BASE, zorder=3)
    ax2.bar(x + width / 2, opt_p99, width, label="Optimized p99 (0.0% errors across all runs)", color=C_OPT, zorder=3)
    style_ax(ax2)
    ax2.set_yscale("log")
    ax2.set_title("Tail Latency p99 (ms, log scale — Lower is Better)")
    ax2.set_ylabel("p99 Latency (ms, log scale)")
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=8.5)
    ax2.set_ylim(4, max(base_p99) * 2.8)
    ax2.legend(loc="upper right", fontsize=8, frameon=True, facecolor="#ffffff")

    for i, (bp, op) in enumerate(zip(base_p99, opt_p99)):
        ax2.text(x[i] - width / 2, bp * 1.12, f"{bp:.0f}", ha="center", va="bottom", fontsize=7.5, color=C_BASE)
        ax2.text(x[i] + width / 2, op * 1.12, f"{op:.1f}", ha="center", va="bottom", fontsize=7.5, fontweight="bold", color=C_OPT)

    fig.tight_layout(rect=[0, 0.02, 1, 0.93])
    fig.text(
        0.5, 0.005,
        "Hardware: Apple M3 (8 cores, 8 GB RAM), OpenJDK 21.0.8, 3 independent JVM nodes (-Xms256m -Xmx512m). Optimized runs achieved 0 errors across all 18 scenarios.",
        ha="center", fontsize=8, color=MUTED_TEXT,
    )
    fig.savefig(BENCH_DIR / "before_after_optimization.svg", format="svg")
    plt.close(fig)


def plot_throughput_latency(base: dict[str, dict[str, str]], opt: dict[str, dict[str, str]]) -> None:
    concs = [1, 8, 32, 64, 128]
    keys = [f"rocksdb3_ycsba_c{c}" for c in concs]
    x = np.arange(len(concs))

    base_ok = [ok_ops_sec(base[k]) for k in keys]
    opt_ok = [ok_ops_sec(opt[k]) for k in keys]
    base_err = [err_rate_pct(base[k]) for k in keys]

    opt_p50 = [float(opt[k]["p50_ms"]) for k in keys]
    opt_p95 = [float(opt[k]["p95_ms"]) for k in keys]
    opt_p99 = [float(opt[k]["p99_ms"]) for k in keys]
    opt_p999 = [float(opt[k]["p999_ms"]) for k in keys]
    base_p99 = [float(base[k]["p99_ms"]) for k in keys]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.2, 5.0), dpi=140)
    fig.suptitle(
        "Concurrency Scaling: 3-Node RocksDB Cluster (YCSB-A 50/50 Uniform, 256B, N=3 R=2 W=2)",
        fontsize=13, fontweight="bold", y=0.98,
    )

    # Panel 1: Throughput vs Concurrency
    ax1.plot(x, opt_ok, marker="o", linewidth=2.5, markersize=7, color=C_OPT, label="Optimized (0% errors)", zorder=4)
    ax1.plot(x, base_ok, marker="s", linewidth=2.2, markersize=6.5, linestyle="--", color=C_BASE, label="Baseline (Fixed-16 + HttpURLConnection)", zorder=3)
    style_ax(ax1)
    ax1.set_title("Effective Throughput vs. Client Concurrency")
    ax1.set_xlabel("Concurrent Virtual-Thread Workers")
    ax1.set_ylabel("Successful Ops / sec (HTTP 200)")
    ax1.set_xticks(x)
    ax1.set_xticklabels([str(c) for c in concs])
    ax1.set_ylim(0, max(opt_ok) * 1.2)
    ax1.legend(loc="lower right", fontsize=8.5, frameon=True, facecolor="#ffffff")

    for i, (oo, bo, er) in enumerate(zip(opt_ok, base_ok, base_err)):
        ax1.annotate(f"{oo:,.0f}", (x[i], oo), textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8.2, fontweight="bold", color=C_OPT)
        if er >= 1.0:
            ax1.annotate(f"{bo:,.0f}\n({er:.0f}% fail)", (x[i], bo), textcoords="offset points", xytext=(0, -24 if i != 3 else 10), ha="center", fontsize=7.5, color=C_BASE)

    # Panel 2: Latency percentiles vs Concurrency (log scale)
    ax2.plot(x, opt_p50, marker="o", linewidth=2.0, color=C_TEAL, label="Optimized p50")
    ax2.plot(x, opt_p95, marker="o", linewidth=2.0, color=C_OPT, label="Optimized p95")
    ax2.plot(x, opt_p99, marker="o", linewidth=2.3, color=C_AMBER, label="Optimized p99")
    ax2.plot(x, opt_p999, marker="^", linewidth=1.8, linestyle=":", color=C_PURPLE, label="Optimized p99.9")
    ax2.plot(x, base_p99, marker="s", linewidth=2.2, linestyle="--", color=C_BASE, label="Baseline p99 (collapse)")
    style_ax(ax2)
    ax2.set_yscale("log")
    ax2.set_title("Latency Percentiles vs. Client Concurrency (ms, log scale)")
    ax2.set_xlabel("Concurrent Virtual-Thread Workers")
    ax2.set_ylabel("Latency (ms, log scale)")
    ax2.set_xticks(x)
    ax2.set_xticklabels([str(c) for c in concs])
    ax2.set_ylim(0.2, 2000)
    ax2.legend(loc="upper left", fontsize=8.2, frameon=True, facecolor="#ffffff")

    ax2.annotate("829 ms\n(pool + socket\nexhaustion)", xy=(3, base_p99[3]), xytext=(1.9, 450),
                 arrowprops=dict(arrowstyle="->", color=C_BASE, lw=1.2), fontsize=8, color=C_BASE, fontweight="bold")
    ax2.annotate("27.4 ms\n(30x lower)", xy=(3, opt_p99[3]), xytext=(3.15, 7),
                 arrowprops=dict(arrowstyle="->", color=C_AMBER, lw=1.2), fontsize=8, color=C_AMBER, fontweight="bold")

    fig.tight_layout(rect=[0, 0.02, 1, 0.93])
    fig.savefig(BENCH_DIR / "throughput_latency.svg", format="svg")
    plt.close(fig)


def plot_quorum_and_storage(warm: dict[str, dict[str, str]]) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.2, 5.0), dpi=140)
    fig.suptitle(
        "Dynamo Tradeoff Space: Quorum Asymmetry & Storage Durability (Steady-State 15s Warmup, c=32)",
        fontsize=13, fontweight="bold", y=0.98,
    )

    # Panel 1: Quorum matrix (Read p50 vs Write p50)
    q_cases = [
        ("quorum_n3_r1_w1_c32", "N=3, R=1, W=1\n(Eventual)"),
        ("rocksdb3_ycsba_c32", "N=3, R=2, W=2\n(Balanced Strong)"),
        ("quorum_n3_r3_w1_c32", "N=3, R=3, W=1\n(Write-Fast)"),
        ("quorum_n3_r1_w3_c32", "N=3, R=1, W=3\n(Read-Fast)"),
    ]
    q_labels = [c[1] for c in q_cases]
    r_p50 = [float(warm[c[0]]["read_p50_ms"]) for c in q_cases]
    w_p50 = [float(warm[c[0]]["write_p50_ms"]) for c in q_cases]
    q_tp = [ok_ops_sec(warm[c[0]]) for c in q_cases]
    x = np.arange(len(q_cases))
    width = 0.34

    ax1.bar(x - width / 2, r_p50, width, label="GET (Read) p50 ms", color=C_TEAL, zorder=3)
    ax1.bar(x + width / 2, w_p50, width, label="PUT (Write) p50 ms", color=C_AMBER, zorder=3)
    style_ax(ax1)
    ax1.set_title("Quorum Configuration: Read vs. Write Median Latency")
    ax1.set_ylabel("Median Latency p50 (ms)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(q_labels, fontsize=8.5)
    ax1.set_ylim(0, max(max(r_p50), max(w_p50)) * 1.32)
    ax1.legend(loc="upper left", fontsize=8.5, frameon=True, facecolor="#ffffff")

    for i, (rp, wp, tp) in enumerate(zip(r_p50, w_p50, q_tp)):
        ax1.text(x[i] - width / 2, rp + 0.15, f"{rp:.2f}ms", ha="center", va="bottom", fontsize=8, color=C_TEAL, fontweight="bold")
        ax1.text(x[i] + width / 2, wp + 0.15, f"{wp:.2f}ms", ha="center", va="bottom", fontsize=8, color=C_AMBER, fontweight="bold")
        ax1.text(x[i], max(rp, wp) + 1.05, f"{tp:,.0f} ops/s", ha="center", va="bottom", fontsize=7.8, color=MUTED_TEXT)

    # Panel 2: Storage Engine & Durability Tradeoff + 5-node
    s_cases = [
        ("inmem3_ycsba_c32", "3-Node\nIn-Memory"),
        ("rocksdb3_ycsba_c32", "3-Node RocksDB\n(async WAL)"),
        ("rocksdb3_sync_ycsba_c32", "3-Node RocksDB\n(fsync WAL)"),
        ("rocksdb5_ycsba_c32", "5-Node RocksDB\n(N=3, c=32)"),
        ("rocksdb5_ycsba_c64", "5-Node RocksDB\n(N=3, c=64)"),
    ]
    s_labels = [c[1] for c in s_cases]
    s_tp = [ok_ops_sec(warm[c[0]]) for c in s_cases]
    s_p50 = [float(warm[c[0]]["p50_ms"]) for c in s_cases]
    x2 = np.arange(len(s_cases))
    colors = [C_TEAL, C_OPT, C_BASE, C_PURPLE, "#4f46e5"]

    ax2.bar(x2, s_tp, width=0.52, color=colors, zorder=3)
    style_ax(ax2)
    ax2.set_title("Storage Durability & Cluster Size Tradeoff (YCSB-A)")
    ax2.set_ylabel("Throughput (ops / sec)")
    ax2.set_xticks(x2)
    ax2.set_xticklabels(s_labels, fontsize=8.3)
    ax2.set_ylim(0, max(s_tp) * 1.24)

    for i, (tp, p50) in enumerate(zip(s_tp, s_p50)):
        ax2.text(x2[i], tp + max(s_tp) * 0.02, f"{tp:,.0f} ops/s\n(p50={p50:.1f}ms)", ha="center", va="bottom", fontsize=7.8, fontweight="bold", color=TEXT_COLOR)

    fig.tight_layout(rect=[0, 0.02, 1, 0.93])
    fig.savefig(BENCH_DIR / "quorum_tradeoffs.svg", format="svg")
    plt.close(fig)


def plot_chaos_timeline() -> None:
    summary = json.loads((BENCH_DIR / "chaos" / "scenario_a_summary.json").read_text())
    tl = summary["timeline"]
    secs = [p["sec"] for p in tl]
    # Note: at sec=18, start-node took 2.717s before the 1s sleep, so normalize sec=18 rate to ops/sec over 3.717s.
    ok_rate = [p["okOps"] / 3.717 if p["sec"] == 18 else float(p["okOps"]) for p in tl]
    p50 = [p["p50Ms"] for p in tl]
    p99 = [p["p99Ms"] for p in tl]
    hints = [p["pendingHints"] for p in tl]
    alive = [p["aliveNodesAvg"] for p in tl]

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12.5, 6.4), sharex=True, dpi=140)
    fig.suptitle(
        "Chaos Scenario A: Single-Node SIGKILL -> Sloppy Quorum -> Hinted Handoff Recovery (5-Node RocksDB, N=3 R=2 W=2)",
        fontsize=12.5, fontweight="bold", y=0.98,
    )

    # Top panel: Throughput + p99 Latency
    ax1.axvspan(6, 18, color="#fee2e2", alpha=0.55, zorder=0, label="node2 killed (SIGKILL)")
    ax1.axvline(6, color=C_BASE, linestyle="--", linewidth=1.4)
    ax1.axvline(18, color=C_TEAL, linestyle="--", linewidth=1.4)
    l1 = ax1.plot(secs, ok_rate, marker="o", markersize=4.5, linewidth=2.2, color=C_OPT, label="Throughput (ok ops/s, 100.0% avail)")
    style_ax(ax1)
    ax1.set_ylabel("Throughput (ops / sec)", color=C_OPT)
    ax1.set_ylim(0, 720)
    ax1.set_title("Live Client Traffic & Tail Latency During Outage (0 HTTP 503s, 0 Errors)")

    ax1b = ax1.twinx()
    l2 = ax1b.plot(secs, p99, marker="s", markersize=4, linewidth=1.8, linestyle="-.", color=C_BASE, label="p99 Latency (ms)")
    l3 = ax1b.plot(secs, p50, linewidth=1.5, linestyle=":", color=C_SLATE, label="p50 Latency (ms)")
    ax1b.set_ylabel("Latency (ms)", color=C_BASE)
    ax1b.set_ylim(0, 80)
    ax1b.spines["top"].set_visible(False)

    ax1.text(6.2, 650, "t=6s: SIGKILL node2", fontsize=8.5, fontweight="bold", color=C_BASE)
    ax1.text(18.2, 650, "t=18s: restart node2\n(healthy in 2.7s)", fontsize=8.5, fontweight="bold", color=C_TEAL)

    lines = l1 + l2 + l3
    ax1.legend(lines, [l.get_label() for l in lines], loc="upper right", fontsize=8.3, frameon=True, facecolor="#ffffff")

    # Bottom panel: Pending Hints + Alive Nodes
    ax2.axvspan(6, 18, color="#fee2e2", alpha=0.55, zorder=0)
    ax2.axvline(6, color=C_BASE, linestyle="--", linewidth=1.4)
    ax2.axvline(18, color=C_TEAL, linestyle="--", linewidth=1.4)
    ax2.fill_between(secs, 0, hints, color=C_AMBER, alpha=0.25, zorder=2)
    h1 = ax2.plot(secs, hints, marker="o", markersize=4.5, linewidth=2.3, color=C_AMBER, label="Pending Hinted Handoff Queue (unique owner+key)", zorder=3)
    style_ax(ax2)
    ax2.set_xlabel("Elapsed Time (seconds)")
    ax2.set_ylabel("Pending Hints", color=C_AMBER)
    ax2.set_ylim(-5, 180)
    ax2.set_title("Gossip Failure Detection & Hinted Handoff Drain (149 -> 0 hints in 1.01s, 250/250 keys 100% converged)")

    ax2b = ax2.twinx()
    h2 = ax2b.step(secs, alive, where="post", linewidth=2.0, color=C_TEAL, linestyle="--", label="Avg Alive Nodes (Gossip View)")
    ax2b.set_ylabel("Alive Nodes", color=C_TEAL)
    ax2b.set_ylim(3.2, 5.4)
    ax2b.set_yticks([4, 5])
    ax2b.spines["top"].set_visible(False)

    ax2.annotate("t=9s: node2 DEAD\nsloppy quorum stores hints", xy=(9, 4), xytext=(9.6, 55),
                 arrowprops=dict(arrowstyle="->", color=C_AMBER, lw=1.2), fontsize=8.2, fontweight="bold", color=C_AMBER)
    ax2.annotate("Peak: 149 hints\n(1,676 writes coalesced)", xy=(15, 149), xytext=(11.8, 154),
                 fontsize=8.2, fontweight="bold", color=C_AMBER)
    ax2.annotate("Drained to 0 in 1,013 ms\n(100% replica convergence)", xy=(18, 0), xytext=(19.2, 80),
                 arrowprops=dict(arrowstyle="->", color=C_TEAL, lw=1.2), fontsize=8.3, fontweight="bold", color=C_TEAL)

    hlines = h1 + h2
    ax2.legend(hlines, [l.get_label() for l in hlines], loc="lower right", fontsize=8.3, frameon=True, facecolor="#ffffff")

    fig.tight_layout(rect=[0, 0.01, 1, 0.94])
    fig.savefig(BENCH_DIR / "chaos_timeline.svg", format="svg")
    plt.close(fig)


def main() -> None:
    base = load_csv(BENCH_DIR / "baseline" / "results.csv")
    opt = load_csv(BENCH_DIR / "optimized" / "results.csv")
    warm = load_csv(BENCH_DIR / "warm-study" / "results.csv")

    plot_before_after(base, opt)
    plot_throughput_latency(base, opt)
    plot_quorum_and_storage(warm)
    plot_chaos_timeline()
    print("Generated 4 SVG charts in", BENCH_DIR)


if __name__ == "__main__":
    main()
