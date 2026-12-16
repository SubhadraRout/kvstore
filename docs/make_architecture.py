#!/usr/bin/env python3
"""Generates docs/architecture.png (KVStore architecture diagram)."""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parent / "architecture.png"

BLUE = "#dbe9f6"
GREEN = "#dff0e0"
ORANGE = "#fde8d0"
GREY = "#eeeeee"


def box(ax, x, y, w, h, text, fc, fs=8.5, weight="normal"):
    p = FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                       linewidth=1.1, edgecolor="#333333", facecolor=fc)
    ax.add_patch(p)
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, weight=weight)


def arrow(ax, a, b, text=None, style="-|>", color="#333333", ls="-"):
    arr = FancyArrowPatch(a, b, arrowstyle=style, mutation_scale=11, color=color,
                          linestyle=ls, linewidth=1.1)
    ax.add_patch(arr)
    if text:
        ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + 0.12, text, ha="center", va="bottom", fontsize=7.3, color="#333333")


def main():
    fig, ax = plt.subplots(figsize=(10.0, 6.2))
    ax.set_xlim(0, 10)
    ax.set_ylim(0, 6.2)
    ax.axis("off")

    # Client side
    box(ax, 0.25, 4.9, 1.75, 0.75, "Client\n(kv_cli / any app)", GREY)
    ax.text(1.12, 5.95, "Plain TCP, line protocol", ha="center", fontsize=8, style="italic")

    # Node boxes
    nodes = [
        ("Node A (coordinator)\nring, failure detector\nquorum + read repair\nstorage engine", 2.75, BLUE),
        ("Node B\ncoordinator + replica\nstorage engine", 5.75, GREEN),
        ("Node C\ncoordinator + replica\nstorage engine", 8.05, GREEN),
    ]
    positions = {}
    for i, (label, x, fc) in enumerate(nodes):
        w = 2.35 if i == 0 else 1.95
        box(ax, x, 4.15, w, 1.25, label, fc)
        positions[i] = (x, 4.15, w, 1.25)

    # Client to node A
    arrow(ax, (2.0, 5.275), (2.75, 5.275), "PUT / GET / DELETE\nSTATUS")
    ax.text(2.4, 4.95, "can send to\nany node", ha="center", fontsize=6.8, color="#555555")

    # Inter-node arrows
    arrow(ax, (5.1, 5.05), (5.75, 5.05), "REPLICA_PUT\nREPLICA_GET\nREPLICA_DELETE")
    arrow(ax, (7.7, 5.2), (8.05, 5.2))
    arrow(ax, (5.75, 4.55), (5.1, 4.55), "PING / PONG", ls="--")
    arrow(ax, (8.05, 4.45), (7.7, 4.45), style="<|-|>", ls="--")
    ax.text(7.87, 4.2, "ping", ha="center", fontsize=6.8, color="#555555")

    # Storage engine detail under Node A
    box(ax, 1.55, 1.55, 1.55, 0.9, "Storage engine\nin-memory map\n(shared_mutex)", BLUE)
    box(ax, 3.35, 2.05, 1.6, 0.85, "WAL (wal.log)\nCRC32 per record\nfsync: each | interval", ORANGE)
    box(ax, 3.35, 0.95, 1.6, 0.85, "Snapshot\n(snapshot.bin)\ntmp + fsync + rename", ORANGE)
    box(ax, 5.35, 1.45, 1.65, 1.0, "Hash ring\n64-bit MurmurHash3\nvnodes (default 150)\nN=3 replicas", GREEN)
    box(ax, 7.4, 2.05, 2.3, 0.85, "Failure detector\nPING every 1000 ms\n3 misses -> DOWN", GREEN)
    box(ax, 7.4, 0.95, 2.3, 0.85, "Fault injection\nfault_drop_percent\nfault_delay_percent", ORANGE)
    box(ax, 7.4, 3.25, 2.3, 0.6, "Client reply: OK ts | VALUE | NOT_FOUND | ERR", GREY, fs=7.6)

    arrow(ax, (3.1, 4.15), (2.45, 2.45), "apply / lookup", color="#555555")
    arrow(ax, (3.35, 2.47), (3.1, 2.2), "append", color="#555555")
    arrow(ax, (3.35, 1.37), (3.1, 1.8), "load at start", color="#555555")
    arrow(ax, (4.95, 1.95), (3.1, 2.55), "snapshot -> truncate WAL", color="#555555")
    arrow(ax, (5.35, 2.25), (4.95, 2.5), "replica set", color="#555555")
    arrow(ax, (7.0, 2.25), (7.4, 2.47), "peer state", color="#555555")
    arrow(ax, (6.2, 2.45), (6.2, 3.25), "quorum result", color="#555555")

    ax.text(5.0, 0.25,
            "Quorum rule: W + R > N (default N=3, W=2, R=2). Read repair fixes stale replicas; "
            "tombstones handle deletes (LWW by timestamp, node_id).",
            ha="center", fontsize=8, color="#333333")

    fig.tight_layout()
    fig.savefig(OUT, dpi=110, bbox_inches="tight")
    print("wrote", OUT)


if __name__ == "__main__":
    main()
