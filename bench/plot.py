#!/usr/bin/env python3
"""Generates benchmark charts from bench/results/results.json.

Usage: python3 bench/plot.py
Writes PNGs to bench/charts/.
"""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "bench" / "results" / "results.json"
CHARTS = ROOT / "bench" / "charts"
KILL_TIME_S = 2.0

plt.rcParams.update({"figure.dpi": 110, "axes.grid": True, "grid.alpha": 0.3})


def save(fig, name):
    CHARTS.mkdir(parents=True, exist_ok=True)
    path = CHARTS / name
    fig.tight_layout()
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)
    print("wrote", path)


def plot_e1(res):
    rows = res["E1_baseline"]["rows"]
    x = [r["threads"] for r in rows]
    fig, ax1 = plt.subplots(figsize=(6.4, 3.6))
    ax1.plot(x, [r["throughput_ops_s"] for r in rows], "o-", color="#1f77b4", label="Throughput")
    ax1.set_xscale("log", base=2)
    ax1.set_xticks(x)
    ax1.set_xticklabels([str(v) for v in x])
    ax1.set_xlabel("Client threads")
    ax1.set_ylabel("Throughput (ops/s)", color="#1f77b4")
    ax1.tick_params(axis="y", labelcolor="#1f77b4")
    ax2 = ax1.twinx()
    ax2.plot(x, [r["p99_ms"] for r in rows], "s--", color="#d62728", label="p99 latency")
    ax2.set_ylabel("p99 latency (ms)", color="#d62728")
    ax2.tick_params(axis="y", labelcolor="#d62728")
    ax2.grid(False)
    ax1.set_title("E1: Throughput and p99 vs client threads (3 nodes, W=2, R=2)")
    save(fig, "e1_throughput_vs_threads.png")


def plot_e2(res):
    rows = res["E2_workloads"]["rows"]
    labels = [f"{r['workload']}\n{r['dist']}" for r in rows]
    xs = range(len(rows))
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.8))
    axes[0].bar(xs, [r["throughput_ops_s"] for r in rows], color="#2ca02c")
    axes[0].set_xticks(list(xs))
    axes[0].set_xticklabels(labels, fontsize=8)
    axes[0].set_ylabel("Throughput (ops/s)")
    axes[0].set_title("Throughput by workload")
    width = 0.27
    for i, (metric, color) in enumerate([("p50_ms", "#1f77b4"), ("p95_ms", "#ff7f0e"), ("p99_ms", "#d62728")]):
        axes[1].bar([p + (i - 1) * width for p in xs], [r[metric] for r in rows], width, label=metric, color=color)
    axes[1].set_xticks(list(xs))
    axes[1].set_xticklabels(labels, fontsize=8)
    axes[1].set_ylabel("Latency (ms)")
    axes[1].set_title("Latency percentiles")
    axes[1].legend(fontsize=8)
    fig.suptitle("E2: Workloads (16 threads, uniform vs Zipf keys)", fontsize=10)
    save(fig, "e2_workloads.png")


def plot_e3(res):
    rows = res["E3_quorums"]["rows"]
    labels = [f"W={r['W']}, R={r['R']}" for r in rows]
    xs = range(len(rows))
    fig, axes = plt.subplots(1, 2, figsize=(9.0, 3.6))
    axes[0].bar([p - 0.18 for p in xs], [r["healthy_throughput_ops_s"] for r in rows], 0.36, label="all nodes up", color="#1f77b4")
    axes[0].bar([p + 0.18 for p in xs], [r["degraded_throughput_ops_s"] for r in rows], 0.36, label="1 node down", color="#d62728")
    axes[0].set_xticks(list(xs))
    axes[0].set_xticklabels(labels)
    axes[0].set_ylabel("Throughput (ops/s)")
    axes[0].set_title("Throughput: healthy vs one node down")
    axes[0].legend(fontsize=8)
    axes[1].bar(xs, [r["degraded_error_rate"] * 100 for r in rows], color="#d62728")
    for p, r in zip(xs, rows):
        axes[1].text(p, r["degraded_error_rate"] * 100, f"{r['degraded_error_rate']:.1%}", ha="center", va="bottom", fontsize=8)
    axes[1].set_xticks(list(xs))
    axes[1].set_xticklabels(labels)
    axes[1].set_ylabel("Error rate with 1 node down (%)")
    axes[1].set_title("Availability under one node failure")
    fig.suptitle("E3: Consistency settings trade-off (16 threads, N=3)", fontsize=10)
    save(fig, "e3_quorums.png")


def plot_e4_e5(res):
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 3.6))
    if "E4_fsync" in res:
        rows = res["E4_fsync"]["rows"]
        labels = ["fsync every write" if r["fsync_policy"] == "each" else f"fsync every {r['interval_ms']} ms" for r in rows]
        xs = range(len(rows))
        axes[0].bar(xs, [r["write_throughput_ops_s"] for r in rows], color=["#1f77b4", "#ff7f0e"][: len(rows)])
        axes[0].set_xticks(list(xs))
        axes[0].set_xticklabels(labels, fontsize=8)
        axes[0].set_ylabel("Write throughput (ops/s)")
        for p, r in zip(xs, rows):
            axes[0].text(p, r["write_throughput_ops_s"], f"{r['write_throughput_ops_s']:.0f}", ha="center", va="bottom", fontsize=8)
        axes[0].set_title("E4: fsync policy (8 threads, 100% writes)")
    if "E5_scaling" in res:
        rows = res["E5_scaling"]["rows"]
        xs = range(len(rows))
        axes[1].bar(xs, [r["throughput_ops_s"] for r in rows], color="#2ca02c")
        axes[1].set_xticks(list(xs))
        axes[1].set_xticklabels([f"{r['nodes']} nodes" for r in rows])
        axes[1].set_ylabel("Throughput (ops/s)")
        for p, r in zip(xs, rows):
            axes[1].text(p, r["throughput_ops_s"], f"{r['throughput_ops_s']:.0f}", ha="center", va="bottom", fontsize=8)
        axes[1].set_title("E5: 3 vs 5 nodes (N=3, 16 threads, 50/50)")
    save(fig, "e4_e5_fsync_scaling.png")


def plot_e6(res):
    e6 = res["E6_failure"]
    w = e6["windows"]
    t = [x["t_s"] for x in w]
    fig, ax1 = plt.subplots(figsize=(7.0, 3.6))
    ax1.bar([v - 0.1 for v in t], [x["ops_ok"] for x in w], 0.2, label="ops ok", color="#2ca02c")
    ax1.bar([v + 0.1 for v in t], [x["ops_err"] for x in w], 0.2, label="ops err", color="#d62728")
    ax1.axvline(e6.get("kill_at_s", KILL_TIME_S), color="black", linestyle="--", linewidth=1, label="kill -9 node C")
    ax1.set_xlabel("Time (s)")
    ax1.set_ylabel("Operations per 500 ms window")
    ax2 = ax1.twinx()
    ax2.plot(t, [x["avg_ms"] for x in w], "o-", color="#1f77b4", label="avg latency")
    ax2.set_ylabel("Avg latency of ok ops (ms)", color="#1f77b4")
    ax2.grid(False)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, fontsize=7, loc="upper right")
    ax1.set_title("E6: One node killed under load (W=2, R=2)")
    save(fig, "e6_failure_timeline.png")


def plot_e7(res):
    rows = res["E7_balance"]["rows"]
    fig, ax = plt.subplots(figsize=(6.0, 3.4))
    xs = range(len(rows))
    vals = [r["stddev_share"] * 100 for r in rows]
    ax.bar(xs, vals, color="#9467bd")
    ax.set_xticks(list(xs))
    ax.set_xticklabels([f"{r['vnodes']} vnode(s)/node" for r in rows])
    ax.set_ylabel("Std. deviation of key share (%)")
    for p, v, r in zip(xs, vals, rows):
        ax.text(p, v, f"{v:.2f}%\n[{r['min_share']*100:.1f}–{r['max_share']*100:.1f}%]", ha="center", va="bottom", fontsize=8)
    ax.set_title("E7: Key balance across 5 nodes (100k keys)")
    save(fig, "e7_balance.png")


def main():
    if not RESULTS.exists():
        raise SystemExit(f"missing {RESULTS}; run bench/run_benchmarks.py first")
    res = json.loads(RESULTS.read_text())
    if "E1_baseline" in res:
        plot_e1(res)
    if "E2_workloads" in res:
        plot_e2(res)
    if "E3_quorums" in res:
        plot_e3(res)
    if "E4_fsync" in res or "E5_scaling" in res:
        plot_e4_e5(res)
    if "E6_failure" in res:
        plot_e6(res)
    if "E7_balance" in res:
        plot_e7(res)


if __name__ == "__main__":
    main()
