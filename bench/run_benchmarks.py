#!/usr/bin/env python3
"""Runs experiments E1..E7 against a real local cluster and writes results.

Outputs:
  bench/results/results.json   raw numbers for every experiment
  bench/results/results.md     tables in markdown
  bench/charts/*.png           charts (run bench/plot.py after this script)

All nodes run on one machine (see machine info in results.json). Numbers are
warm-cache, localhost measurements and are meant for relative comparison.

Usage: python3 bench/run_benchmarks.py [--build-dir build] [--quick]
"""
import argparse
import json
import os
import platform
import random
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BENCH_DIR = ROOT / "bench"
RESULTS_DIR = BENCH_DIR / "results"
WORK = Path(tempfile.mkdtemp(prefix="kvbench_"))


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def find_free_ports(n):
    """Return n distinct free TCP ports on 127.0.0.1 (chosen by the OS).

    Free ports are not assumed to be consecutive: busy sandbox/CI hosts can
    have most fixed port ranges occupied.
    """
    ports = []
    # Prefer the non-ephemeral range 20000-31000, then fall back to OS choice.
    candidates = list(range(20000, 31000))
    random.shuffle(candidates)
    for p in candidates + [0] * 2000:
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", p))
            port = s.getsockname()[1]
        except OSError:
            continue
        finally:
            s.close()
        if port not in ports:
            ports.append(port)
            if len(ports) == n:
                return ports
    raise RuntimeError("no free TCP ports found")


def request(port, line, timeout=2.0):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
            s.settimeout(timeout)
            s.sendall((line + "\n").encode())
            data = b""
            while not data.endswith(b"\n"):
                chunk = s.recv(65536)
                if not chunk:
                    break
                data += chunk
            return data.decode("utf-8", errors="replace").rstrip("\r\n") or None
    except OSError:
        return None


class BenchCluster:
    def __init__(self, build_dir, name, n=3, node_overrides=None, **opts):
        self.build_dir = Path(build_dir)
        self.n = n
        self.name = name
        self.dir = WORK / name
        self.dir.mkdir(parents=True, exist_ok=True)
        self.ids = [chr(ord("A") + i) for i in range(n)]
        ports = find_free_ports(n)
        self.ports = {nid: ports[i] for i, nid in enumerate(self.ids)}
        self.cfg = {
            "listen_host": "127.0.0.1",
            "num_replicas": 3,
            "write_quorum": 2,
            "read_quorum": 2,
            "vnodes": 150,
            "ping_interval_ms": 250,
            "ping_failures": 3,
            # Benchmarks use interval fsync so that the (slow) local disk's
            # per-write fsync latency does not dominate. E4 measures fsync=each
            # separately. The shipped sample configs default to fsync=each.
            "request_timeout_ms": 3000,
            "fsync_policy": "interval",
            "fsync_interval_ms": 2,
            "snapshot_wal_bytes": 64 * 1024 * 1024,
            "tombstone_retention_ms": 600000,
            "threads": 48,
        }
        self.cfg.update(opts)
        self.node_overrides = node_overrides or {}
        self.procs = {}
        self.logs = {}

    def write_config(self, nid):
        cfg = dict(self.cfg)
        cfg.update(self.node_overrides.get(nid, {}))
        lines = [
            f"node_id {nid}",
            f"listen_port {self.ports[nid]}",
            f"data_dir {self.dir / ('data_' + nid)}",
        ]
        lines += [f"{k} {v}" for k, v in cfg.items()]
        lines += [f"node {o} 127.0.0.1 {self.ports[o]}" for o in self.ids]
        conf = self.dir / f"node_{nid}.conf"
        conf.write_text("\n".join(lines) + "\n")
        return conf

    def start_node(self, nid):
        conf = self.write_config(nid)
        log = open(self.dir / f"{nid}.log", "ab")
        self.logs[nid] = log
        self.procs[nid] = subprocess.Popen(
            [str(self.build_dir / "kvnode"), "--config", str(conf)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    def wait_ready(self, nid, timeout=10.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            proc = self.procs.get(nid)
            if proc is not None and proc.poll() is not None:
                log = self.dir / f"{nid}.log"
                tail = log.read_text(errors="replace")[-1500:] if log.exists() else ""
                raise RuntimeError(f"node {nid} exited early:\n{tail}")
            resp = request(self.ports[nid], "STATUS", timeout=0.5)
            if resp and resp.startswith("STATUS"):
                return
            time.sleep(0.05)
        raise RuntimeError(f"node {nid} not ready")

    def start(self, settle=True):
        for nid in self.ids:
            self.start_node(nid)
        for nid in self.ids:
            self.wait_ready(nid)
        if settle:
            # Let the failure detector do a few ping rounds so all peers are up.
            time.sleep(self.cfg["ping_interval_ms"] * 3 / 1000.0 + 0.2)

    def kill(self, nid):
        proc = self.procs.get(nid)
        if proc is not None and proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
            proc.wait(timeout=5)
        self.procs[nid] = None

    def restart(self, nid):
        self.start_node(nid)
        self.wait_ready(nid)

    def port(self, nid):
        return self.ports[nid]

    def stop(self):
        for nid, proc in self.procs.items():
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        for f in self.logs.values():
            try:
                f.close()
            except OSError:
                pass


def run_load(port, **kw):
    cmd = [str(BUILD / "load_gen"), "--host", "127.0.0.1", "--port", str(port)]
    for k, v in kw.items():
        cmd += ["--" + k.replace("_", "-"), str(v)]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    if res.returncode != 0:
        raise RuntimeError(f"load_gen failed ({res.returncode}): {res.stderr[-500:]}")
    return json.loads(res.stdout)


def run_preload(port, count, value_size=100, threads=16):
    cmd = [
        str(BUILD / "load_gen"),
        "--host", "127.0.0.1",
        "--port",
        str(port),
        "--mode",
        "preload",
        "--count",
        str(count),
        "--value-size",
        str(value_size),
        "--threads",
        str(threads),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    if res.returncode != 0:
        raise RuntimeError(f"preload failed: {res.stdout} {res.stderr}")
    return res.stdout.strip()


def md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Experiments
# ---------------------------------------------------------------------------

def exp_e1(results, quick):
    threads_list = [1, 2, 4, 8, 16, 32]
    if quick:
        threads_list = [1, 4, 16]
    duration = 1.5 if quick else 3.0
    keys = 5000 if quick else 10000
    c = BenchCluster(BUILD, "e1")
    c.start()
    try:
        run_preload(c.port("A"), count=keys, value_size=100, threads=16)
        run_load(c.port("A"), threads=4, duration=0.5, read_ratio=0.5, keys=keys, value_size=100)
        rows = []
        for t in threads_list:
            r = run_load(
                c.port("A"),
                threads=t,
                duration=duration,
                read_ratio=0.5,
                keys=keys,
                value_size=100,
            )
            rows.append(
                {
                    "threads": t,
                    "throughput_ops_s": round(r["throughput_ops_s"], 1),
                    "p50_ms": round(r["p50_ms"], 3),
                    "p95_ms": round(r["p95_ms"], 3),
                    "p99_ms": round(r["p99_ms"], 3),
                    "ops_ok": r["ops_ok"],
                    "ops_err": r["ops_err"],
                }
            )
            print(f"  E1 threads={t:2d}: {rows[-1]['throughput_ops_s']:.0f} ops/s, p99={rows[-1]['p99_ms']:.2f} ms")
        results["E1_baseline"] = {
            "config": "3 nodes, N=3, W=2, R=2, 50/50 read/write, uniform keys, 100B values, fsync=interval (2 ms)",
            "keys": keys,
            "rows": rows,
        }
    finally:
        c.stop()


def exp_e2(results, quick):
    duration = 1.5 if quick else 3.0
    keys = 5000 if quick else 10000
    c = BenchCluster(BUILD, "e2")
    c.start()
    try:
        run_preload(c.port("A"), count=keys, value_size=100, threads=16)
        run_load(c.port("A"), threads=8, duration=0.5, read_ratio=0.5, keys=keys, value_size=100)
        rows = []
        for label, ratio in [("100% writes", 0.0), ("50/50", 0.5), ("95% reads", 0.95)]:
            for dist in ["uniform", "zipf"]:
                r = run_load(
                    c.port("A"),
                    threads=16,
                    duration=duration,
                    read_ratio=ratio,
                    keys=keys,
                    value_size=100,
                    dist=dist,
                )
                rows.append(
                    {
                        "workload": label,
                        "read_ratio": ratio,
                        "dist": dist,
                        "throughput_ops_s": round(r["throughput_ops_s"], 1),
                        "p50_ms": round(r["p50_ms"], 3),
                        "p95_ms": round(r["p95_ms"], 3),
                        "p99_ms": round(r["p99_ms"], 3),
                        "ops_err": r["ops_err"],
                    }
                )
                print(
                    f"  E2 {label:11s} {dist:7s}: {rows[-1]['throughput_ops_s']:.0f} ops/s, "
                    f"p50={rows[-1]['p50_ms']:.2f} p99={rows[-1]['p99_ms']:.2f} ms"
                )
        results["E2_workloads"] = {
            "config": "3 nodes, N=3, W=2, R=2, 16 threads, 100B values, zipf s=1.01, fsync=interval (2 ms)",
            "rows": rows,
        }
    finally:
        c.stop()


def exp_e3(results, quick):
    duration = 1.5 if quick else 3.0
    keys = 3000 if quick else 5000
    rows = []
    for w, r in [(1, 1), (2, 2), (3, 3)]:
        c = BenchCluster(BUILD, f"e3_w{w}r{r}", write_quorum=w, read_quorum=r)
        c.start()
        try:
            run_preload(c.port("A"), count=keys, value_size=100, threads=16)
            run_load(c.port("A"), threads=8, duration=0.5, read_ratio=0.5, keys=keys, value_size=100)
            healthy = run_load(
                c.port("A"), threads=16, duration=duration, read_ratio=0.5, keys=keys, value_size=100
            )
            c.kill("C")
            # wait for failure detector to mark C down
            deadline = time.time() + 5
            while time.time() < deadline:
                st = request(c.port("A"), "STATUS") or ""
                if "C:down" in st:
                    break
                time.sleep(0.05)
            degraded = run_load(
                c.port("A"),
                threads=16,
                duration=duration,
                read_ratio=0.5,
                keys=keys,
                value_size=100,
                timeout=1000,
            )
            total = degraded["ops_ok"] + degraded["ops_err"]
            err_rate = degraded["ops_err"] / total if total else 1.0
            rows.append(
                {
                    "W": w,
                    "R": r,
                    "healthy_throughput_ops_s": round(healthy["throughput_ops_s"], 1),
                    "healthy_p50_ms": round(healthy["p50_ms"], 3),
                    "healthy_p95_ms": round(healthy["p95_ms"], 3),
                    "healthy_p99_ms": round(healthy["p99_ms"], 3),
                    "degraded_throughput_ops_s": round(degraded["throughput_ops_s"], 1),
                    "degraded_p50_ms": round(degraded["p50_ms"], 3),
                    "degraded_p99_ms": round(degraded["p99_ms"], 3),
                    "degraded_error_rate": round(err_rate, 4),
                    "degraded_ops_ok": degraded["ops_ok"],
                    "degraded_ops_err": degraded["ops_err"],
                }
            )
            print(
                f"  E3 W={w} R={r}: healthy {rows[-1]['healthy_throughput_ops_s']:.0f} ops/s "
                f"p99={rows[-1]['healthy_p99_ms']:.2f} ms | 1 node down: "
                f"{rows[-1]['degraded_throughput_ops_s']:.0f} ops/s, "
                f"error rate={rows[-1]['degraded_error_rate']:.1%}"
            )
        finally:
            c.stop()
    results["E3_quorums"] = {
        "config": "3 nodes, N=3, 16 threads, 50/50, fsync=interval (2 ms), 1 node killed (C) for degraded runs",
        "rows": rows,
    }


def exp_e4(results, quick):
    duration = 1.5 if quick else 3.0
    keys = 5000 if quick else 10000
    rows = []
    for policy, interval in [("each", 0), ("interval", 10)]:
        c = BenchCluster(
            BUILD,
            f"e4_{policy}",
            fsync_policy=policy,
            fsync_interval_ms=interval if interval else 10,
            request_timeout_ms=5000,
        )
        c.start()
        try:
            run_preload(c.port("A"), count=keys, value_size=100, threads=8)
            r = run_load(
                c.port("A"),
                threads=8,
                duration=duration,
                read_ratio=0.0,
                keys=keys,
                value_size=100,
            )
            rows.append(
                {
                    "fsync_policy": policy,
                    "interval_ms": interval,
                    "write_throughput_ops_s": round(r["throughput_ops_s"], 1),
                    "p50_ms": round(r["p50_ms"], 3),
                    "p99_ms": round(r["p99_ms"], 3),
                    "ops_err": r["ops_err"],
                }
            )
            print(
                f"  E4 fsync={policy}: {rows[-1]['write_throughput_ops_s']:.0f} writes/s, "
                f"p99={rows[-1]['p99_ms']:.2f} ms"
            )
        finally:
            c.stop()
    results["E4_fsync"] = {
        "config": "3 nodes, W=2, R=2, 8 threads, 100% writes, 100B values, request timeout 5 s",
        "rows": rows,
    }


def exp_e5(results, quick):
    duration = 1.5 if quick else 3.0
    keys = 5000 if quick else 10000
    rows = []
    for n in [3, 5]:
        c = BenchCluster(BUILD, f"e5_n{n}", n=n)
        c.start()
        try:
            run_preload(c.port("A"), count=keys, value_size=100, threads=16)
            run_load(c.port("A"), threads=8, duration=0.5, read_ratio=0.5, keys=keys, value_size=100)
            r = run_load(
                c.port("A"),
                threads=16,
                duration=duration,
                read_ratio=0.5,
                keys=keys,
                value_size=100,
            )
            rows.append(
                {
                    "nodes": n,
                    "throughput_ops_s": round(r["throughput_ops_s"], 1),
                    "p50_ms": round(r["p50_ms"], 3),
                    "p95_ms": round(r["p95_ms"], 3),
                    "p99_ms": round(r["p99_ms"], 3),
                    "ops_err": r["ops_err"],
                }
            )
            print(f"  E5 nodes={n}: {rows[-1]['throughput_ops_s']:.0f} ops/s, p99={rows[-1]['p99_ms']:.2f} ms")
        finally:
            c.stop()
    results["E5_scaling"] = {
        "config": "N=3, W=2, R=2, 16 threads, 50/50, uniform keys, fsync=interval (2 ms) (all nodes on one machine)",
        "rows": rows,
    }


def exp_e6(results, quick):
    duration = 6.0 if quick else 9.0
    keys = 2000 if quick else 4000
    preload_keys = 1000 if quick else 2000
    c = BenchCluster(BUILD, "e6", ping_interval_ms=250, ping_failures=3, request_timeout_ms=3000)
    c.start()
    try:
        run_preload(c.port("A"), count=preload_keys, value_size=100, threads=16)
        out_path = c.dir / "load_e6.json"
        cmd = [
            str(BUILD / "load_gen"),
            "--host",
            "127.0.0.1",
            "--port",
            str(c.port("A")),
            "--threads",
            "8",
            "--duration",
            str(duration),
            "--read-ratio",
            "0.5",
            "--keys",
            str(keys),
            "--value-size",
            "100",
            "--window-ms",
            "500",
            "--out",
            str(out_path),
        ]
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        time.sleep(2.0)
        kill_at = time.time()
        c.kill("C")
        proc.wait(timeout=duration + 20)
        load = json.loads(out_path.read_text())
        total = load["ops_ok"] + load["ops_err"]
        err_rate = load["ops_err"] / total if total else 0.0
        windows = load["windows"]

        # Restart C and check durability: every preloaded key must still exist.
        c.restart("C")
        deadline = time.time() + 5
        while time.time() < deadline:
            st = request(c.port("A"), "STATUS") or ""
            if "C:up" in st:
                break
            time.sleep(0.05)
        # Reading through C repairs its stale local replica.
        missing = []
        for i in range(preload_keys):
            resp = request(c.port("C"), f"GET k{i}", timeout=3.0)
            if not (resp and resp.startswith("VALUE ")):
                missing.append(i)
        # After repair, all three replicas must hold every preloaded key.
        converged_missing = []
        for i in range(0, preload_keys, 13):
            key = f"k{i}"
            lines = [request(c.port(nid), f"REPLICA_GET {key}") or "" for nid in c.ids]
            if not all(line.startswith("VALUE ") for line in lines):
                converged_missing.append(i)
            versions = {tuple(line.rsplit(" ", 2)[1:]) for line in lines if line.startswith("VALUE ")}
            if len(versions) > 1:
                converged_missing.append(i)
        results["E6_failure"] = {
            "config": "3 nodes, N=3, W=2, R=2, 8 threads, 50/50, fsync=interval (2 ms), node C killed with SIGKILL ~2s into the run",
            "kill_at_s": 2.0,
            "duration_s": round(load["duration_s"], 2),
            "ops_ok": load["ops_ok"],
            "ops_err": load["ops_err"],
            "error_rate": round(err_rate, 5),
            "p50_ms": round(load["p50_ms"], 3),
            "p99_ms": round(load["p99_ms"], 3),
            "windows": windows,
            "preloaded_keys": preload_keys,
            "missing_preloaded_keys_after_restart": len(missing),
            "replicas_diverged_or_missing_after_repair": len(converged_missing),
            "recovered_with_zero_acked_write_loss": len(missing) == 0,
        }
        print(
            f"  E6: {load['ops_ok']} ok / {load['ops_err']} err over {load['duration_s']:.1f}s, "
            f"p99={load['p99_ms']:.2f} ms, missing keys after restart={len(missing)}, "
            f"diverged after repair={len(converged_missing)}"
        )
    finally:
        c.stop()


def exp_e7(results, quick):
    # Standalone 5-node config for ring_stats.
    ports = find_free_ports(5)
    ids = ["A", "B", "C", "D", "E"]
    conf_lines = [f"node_id A", f"listen_port {ports[0]}", f"data_dir {WORK / 'e7_data'}", "vnodes 150"]
    conf_lines += [f"node {nid} 127.0.0.1 {ports[i]}" for i, nid in enumerate(ids)]
    conf = WORK / "ring_e7.conf"
    conf.write_text("\n".join(conf_lines) + "\n")
    rows = []
    for vnodes in [1, 5, 150]:
        res = subprocess.run(
            [str(BUILD / "ring_stats"), "--config", str(conf), "--keys", "100000", "--vnodes", str(vnodes)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        if res.returncode != 0:
            raise RuntimeError(f"ring_stats failed: {res.stderr}")
        data = json.loads(res.stdout)
        rows.append(
            {
                "vnodes": vnodes,
                "stddev_share": round(data["stddev_share"], 4),
                "min_share": round(data["min_share"], 4),
                "max_share": round(data["max_share"], 4),
                "nodes": data["nodes"],
            }
        )
        print(
            f"  E7 vnodes={vnodes:3d}: stddev of share={rows[-1]['stddev_share']:.4f}, "
            f"range=[{rows[-1]['min_share']:.3f}, {rows[-1]['max_share']:.3f}]"
        )
    results["E7_balance"] = {
        "config": "5 physical nodes, 100000 keys, primary assignment from the hash ring",
        "rows": rows,
    }


def machine_info():
    mem_kb = 0
    try:
        for line in open("/proc/meminfo"):
            if line.startswith("MemTotal:"):
                mem_kb = int(line.split()[1])
                break
    except OSError:
        pass
    lines = {
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "mem_total_gib": round(mem_kb / 1024 / 1024, 2),
        "topology": "all nodes run as separate processes on the same machine, clients on localhost",
    }
    try:
        gxx = subprocess.run(["g++", "--version"], capture_output=True, text=True, timeout=5)
        lines["compiler"] = gxx.stdout.splitlines()[0]
    except Exception:  # noqa: BLE001
        pass
    return lines


BLOCK_KEYS = {
    "E1": "E1_baseline",
    "E2": "E2_workloads",
    "E3": "E3_quorums",
    "E4": "E4_fsync",
    "E5": "E5_scaling",
    "E6": "E6_failure",
    "E7": "E7_balance",
}


def machine_note(section):
    """Markdown line for a section's own machine, if it records one."""
    m = section.get("machine")
    if not m:
        return []
    return [f"Machine: {m.get('cpu_count')} vCPU, {m.get('mem_total_gib')} GiB RAM, "
            f"{m.get('compiler', '')} ({m.get('platform', '')})", ""]


def write_markdown(results):
    md = ["# Benchmark results", ""]
    md.append(f"Machine (latest run): {results['machine']['cpu_count']} vCPU, "
              f"{results['machine']['mem_total_gib']} GiB RAM, "
              f"{results['machine'].get('compiler', '')}")
    md.append("")
    md.append("All nodes run as local processes on one machine; clients talk over localhost. "
              "Cache is warm (a warm-up run precedes each measurement). "
              "Sections with their own Machine line were run on a different machine.")
    md.append("")
    if "E1_baseline" in results:
        md += ["## E1 Baseline (3 nodes, W=2, R=2, 50/50)", ""]
        md += machine_note(results["E1_baseline"])
        md.append(md_table(
            ["Threads", "Throughput (ops/s)", "p50 (ms)", "p95 (ms)", "p99 (ms)"],
            [[r["threads"], r["throughput_ops_s"], r["p50_ms"], r["p95_ms"], r["p99_ms"]]
             for r in results["E1_baseline"]["rows"]],
        ))
        md.append("")
    if "E2_workloads" in results:
        md += ["## E2 Workloads (16 threads)", ""]
        md += machine_note(results["E2_workloads"])
        md.append(md_table(
            ["Workload", "Key dist", "Throughput (ops/s)", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Errors"],
            [[r["workload"], r["dist"], r["throughput_ops_s"], r["p50_ms"], r["p95_ms"], r["p99_ms"], r["ops_err"]]
             for r in results["E2_workloads"]["rows"]],
        ))
        md.append("")
    if "E3_quorums" in results:
        md += ["## E3 Quorum settings (16 threads, 50/50)", ""]
        md += machine_note(results["E3_quorums"])
        md.append(md_table(
            ["W", "R", "Healthy ops/s", "Healthy p99 (ms)", "1 node down ops/s", "1 node down error rate"],
            [[r["W"], r["R"], r["healthy_throughput_ops_s"], r["healthy_p99_ms"],
              r["degraded_throughput_ops_s"], f"{r['degraded_error_rate']:.1%}"]
             for r in results["E3_quorums"]["rows"]],
        ))
        md.append("")
    if "E4_fsync" in results:
        md += ["## E4 Fsync policy (8 threads, 100% writes)", ""]
        md += machine_note(results["E4_fsync"])
        md.append(md_table(
            ["Policy", "Interval (ms)", "Write throughput (ops/s)", "p50 (ms)", "p99 (ms)"],
            [[r["fsync_policy"], r["interval_ms"] or "-", r["write_throughput_ops_s"], r["p50_ms"], r["p99_ms"]]
             for r in results["E4_fsync"]["rows"]],
        ))
        md.append("")
    if "E5_scaling" in results:
        md += ["## E5 Scaling: 3 vs 5 nodes", ""]
        md += machine_note(results["E5_scaling"])
        md.append(md_table(
            ["Nodes", "Throughput (ops/s)", "p50 (ms)", "p95 (ms)", "p99 (ms)"],
            [[r["nodes"], r["throughput_ops_s"], r["p50_ms"], r["p95_ms"], r["p99_ms"]]
             for r in results["E5_scaling"]["rows"]],
        ))
        md.append("")
    if "E6_failure" in results:
        e6 = results["E6_failure"]
        md += ["## E6 Failure: kill -9 one node under load", ""]
        md += machine_note(e6)
        md.append(md_table(
            ["Metric", "Value"],
            [
                ["Total ops ok / err", f"{e6['ops_ok']} / {e6['ops_err']}"],
                ["Error rate", f"{e6['error_rate']:.3%}"],
                ["p50 / p99 over successful ops (ms)", f"{e6['p50_ms']} / {e6['p99_ms']}"],
                ["Preloaded keys missing after restart", e6["missing_preloaded_keys_after_restart"]],
                ["Replicas diverged/missing after read repair", e6["replicas_diverged_or_missing_after_repair"]],
            ],
        ))
        md.append("")
        md.append(md_table(
            ["Window start (s)", "Ops ok", "Ops err", "Avg latency (ms)"],
            [[w["t_s"], w["ops_ok"], w["ops_err"], w["avg_ms"]] for w in e6["windows"]],
        ))
        md.append("")
    if "E7_balance" in results:
        md += ["## E7 Key balance with and without virtual nodes (5 nodes, 100k keys)", ""]
        md += machine_note(results["E7_balance"])
        md.append(md_table(
            ["Vnodes per node", "Std dev of share", "Min share", "Max share"],
            [[r["vnodes"], r["stddev_share"], r["min_share"], r["max_share"]]
             for r in results["E7_balance"]["rows"]],
        ))
        md.append("")
    return "\n".join(md)


BUILD = ROOT / "build"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--only", default=None, help="comma-separated: E1,E2,...")
    args = parser.parse_args()

    global BUILD
    BUILD = Path(args.build_dir).resolve()
    if not (BUILD / "kvnode").exists():
        print(f"kvnode not found in {BUILD}; build first", file=sys.stderr)
        return 2

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    results = {"machine": machine_info(), "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    experiments = {
        "E1": exp_e1,
        "E2": exp_e2,
        "E3": exp_e3,
        "E4": exp_e4,
        "E5": exp_e5,
        "E6": exp_e6,
        "E7": exp_e7,
    }
    wanted = list(experiments) if not args.only else [x.strip() for x in args.only.split(",")]

    for key in wanted:
        print(f"[{key}]")
        t0 = time.time()
        experiments[key](results, args.quick)
        block = results.get(BLOCK_KEYS.get(key, ""))
        if isinstance(block, dict):
            block["machine"] = results["machine"]
        print(f"  done in {time.time() - t0:.1f}s")

    out_json = RESULTS_DIR / "results.json"
    if args.only and out_json.exists():
        # Merge partial runs into the previous results. Each experiment block
        # records the machine that produced it; the top-level machine is the
        # machine of the latest run.
        prev = json.loads(out_json.read_text())
        prev.update(results)
        results = prev
    out_json.write_text(json.dumps(results, indent=2))
    md = write_markdown(results)
    (RESULTS_DIR / "results.md").write_text(md)
    print(f"Wrote {out_json} and {RESULTS_DIR / 'results.md'}")


if __name__ == "__main__":
    sys.exit(main())
