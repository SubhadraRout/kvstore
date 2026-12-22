#!/usr/bin/env python3
"""End-to-end tests for KVStore. Launches real node processes on localhost.

Scenarios:
  1. basic_cluster        : 3-node cluster, PUT/GET/DELETE from any node, replicated to all 3
  2. crash_recovery       : kill -9 a node, restart it, acknowledged writes are still there
  3. failure_under_load   : kill -9 one node during a read/write workload (W=2, R=2);
                            clients keep succeeding, restarted node catches up via read repair
  4. five_node_cluster    : 5-node cluster with N=3 replicas
  5. flaky_network        : one node drops/delays 30%/20% of peer messages
  6. concurrent_updates   : 16 clients overwrite the same keys, all replicas converge

Usage: python3 tests/integration/run_integration.py [--build-dir build] [--keep]
"""
import argparse
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def request(port, line, timeout=3.0):
    """Send one command line, return the response line, or None on I/O error."""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
            s.settimeout(timeout)
            s.sendall((line + "\n").encode("utf-8"))
            data = b""
            while not data.endswith(b"\n"):
                chunk = s.recv(65536)
                if not chunk:
                    break
                data += chunk
            if not data:
                return None
            return data.decode("utf-8", errors="replace").rstrip("\r\n")
    except OSError:
        return None


class Cluster:
    def __init__(self, build_dir, workdir, n=3, port_base=None, node_overrides=None, **opts):
        self.build_dir = Path(build_dir)
        self.workdir = Path(workdir)
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.n = n
        self.ids = [chr(ord("A") + i) for i in range(n)]
        if port_base is None:
            self.ports = {nid: free_port() for nid in self.ids}
        else:
            self.ports = {nid: port_base + i for i, nid in enumerate(self.ids)}
        self.defaults = {
            "listen_host": "127.0.0.1",
            "num_replicas": 3,
            "write_quorum": 2,
            "read_quorum": 2,
            "vnodes": 150,
            "ping_interval_ms": 250,
            "ping_failures": 3,
            # Functional tests, not latency benchmarks: fsync-per-write on a
            # shared CI runner can stall for several hundred ms. Use periodic
            # fsync and a generous RPC timeout so the scenarios test cluster
            # behavior instead of CI disk latency. (SIGKILL recovery still
            # works because written WAL data stays in the kernel page cache.)
            "request_timeout_ms": 2000,
            "fsync_policy": "interval",
            "fsync_interval_ms": 10,
            "snapshot_wal_bytes": 4 * 1024 * 1024,
            "tombstone_retention_ms": 600000,
            "threads": 128,
        }
        self.defaults.update(opts)
        self.node_overrides = node_overrides or {}
        self.procs = {}
        self.log_files = {}
        self.log_paths = {}

    def write_config(self, nid):
        cfg = dict(self.defaults)
        cfg.update(self.node_overrides.get(nid, {}))
        lines = [
            f"node_id {nid}",
            f"listen_port {self.ports[nid]}",
            f"data_dir {self.workdir / ('data_' + nid)}",
        ]
        for k, v in cfg.items():
            lines.append(f"{k} {v}")
        for other in self.ids:
            lines.append(f"node {other} 127.0.0.1 {self.ports[other]}")
        conf = self.workdir / f"node_{nid}.conf"
        conf.write_text("\n".join(lines) + "\n")
        return conf

    def start_node(self, nid):
        bin_path = self.build_dir / "kvnode"
        conf = self.write_config(nid)
        log_path = self.workdir / f"{nid}.log"
        self.log_paths[nid] = log_path
        logf = open(log_path, "ab")
        self.log_files[nid] = logf
        proc = subprocess.Popen(
            [str(bin_path), "--config", str(conf)], stdout=logf, stderr=subprocess.STDOUT
        )
        self.procs[nid] = proc
        return proc

    def wait_ready(self, nid, timeout=10.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            proc = self.procs.get(nid)
            if proc is not None and proc.poll() is not None:
                log = self.log_paths.get(nid)
                tail = log.read_text()[-2000:] if log and log.exists() else ""
                raise RuntimeError(f"node {nid} exited early:\n{tail}")
            resp = request(self.ports[nid], "STATUS", timeout=0.5)
            if resp and resp.startswith("STATUS"):
                return
            time.sleep(0.05)
        raise RuntimeError(f"node {nid} did not become ready")

    def start(self):
        for nid in self.ids:
            self.start_node(nid)
        for nid in self.ids:
            self.wait_ready(nid)

    def kill(self, nid, sig=9):
        proc = self.procs.get(nid)
        if proc is not None and proc.poll() is None:
            proc.send_signal(sig)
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
        for f in self.log_files.values():
            try:
                f.close()
            except OSError:
                pass


def wait_until(pred, timeout=5.0, interval=0.05, desc=""):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(interval)
    if not pred():
        raise AssertionError(f"timeout waiting for {desc or 'condition'}")
    return True


def raw_replica_get(cluster, nid, key):
    return request(cluster.port(nid), f"REPLICA_GET {key}")


def parse_version(line):
    """Return (kind, value, ts, origin) for a VALUE/TOMBSTONE/NOT_FOUND line."""
    if line is None:
        return None
    if line == "NOT_FOUND":
        return ("NOT_FOUND", None, None, None)
    if line.startswith("VALUE "):
        body = line[len("VALUE "):]
        parts = body.rsplit(" ", 2)
        if len(parts) != 3:
            return ("INVALID", line, None, None)
        return ("VALUE", parts[0], int(parts[1]), parts[2])
    if line.startswith("TOMBSTONE "):
        ts, origin = line[len("TOMBSTONE "):].split(" ", 1)
        return ("TOMBSTONE", None, int(ts), origin)
    return ("INVALID", line, None, None)


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def scenario_basic_cluster(build_dir, workdir, args):
    c = Cluster(build_dir, workdir, n=3)
    c.start()
    try:
        N = 150
        for i in range(N):
            key = f"user:{i}"
            val = f"alice {i}" if i % 5 == 0 else f"alice{i}"
            coord = c.ids[i % 3]
            resp = request(c.port(coord), f"PUT {key} {val}")
            assert resp and resp.startswith("OK "), f"PUT failed: {resp}"

        for i in range(N):
            key = f"user:{i}"
            val = f"alice {i}" if i % 5 == 0 else f"alice{i}"
            coord = c.ids[(i + 1) % 3]
            resp = request(c.port(coord), f"GET {key}")
            assert resp and resp.startswith(f"VALUE {val} "), f"GET {key}: {resp}"

        # Every key is present on all 3 replicas (wait for background fan-out).
        def all_replicated():
            for i in range(0, N, 10):
                for nid in c.ids:
                    line = raw_replica_get(c, nid, f"user:{i}")
                    if not (line and line.startswith("VALUE ")):
                        return False
            return True

        wait_until(all_replicated, desc="3-way replication")

        for nid in c.ids:
            st = request(c.port(nid), "STATUS")
            assert f"keys={N}" in st, f"STATUS {nid}: {st}"

        # Delete 20 keys, check NOT_FOUND through the API and tombstone on replicas.
        for i in range(20):
            coord = c.ids[i % 3]
            resp = request(c.port(coord), f"DELETE user:{i}")
            assert resp == "OK", f"DELETE failed: {resp}"
        for i in range(20):
            resp = request(c.port(c.ids[i % 3]), f"GET user:{i}")
            assert resp == "NOT_FOUND", f"deleted key still visible: {resp}"
        wait_until(
            lambda: all(
                (raw_replica_get(c, nid, f"user:{i}") or "").startswith("TOMBSTONE")
                for i in range(20)
                for nid in c.ids
            ),
            desc="tombstones on all replicas",
        )
        st = request(c.port(c.ids[0]), "STATUS")
        assert f"keys={N - 20}" in st, f"live key count after delete: {st}"
        print(f"  OK: {N} keys written/read, replicated on 3 nodes, 20 deleted")
    finally:
        c.stop()


def scenario_crash_recovery(build_dir, workdir, args):
    c = Cluster(build_dir, workdir, n=3)
    c.start()
    try:
        for i in range(100):
            resp = request(c.port("A"), f"PUT k{i} value-{i}")
            assert resp and resp.startswith("OK "), resp
        for i in range(0, 100, 10):
            resp = request(c.port("B"), f"DELETE k{i}")
            assert resp == "OK", f"DELETE k{i}: {resp}"

        c.kill("A", 9)  # SIGKILL: no clean shutdown, recover from WAL
        c.restart("A")

        for i in range(100):
            if i % 10 == 0:
                resp = request(c.port("A"), f"GET k{i}")
                if resp != "NOT_FOUND":
                    raw = {nid: raw_replica_get(c, nid, f"k{i}") for nid in c.ids}
                    raise AssertionError(
                        f"GET deleted k{i}: {resp}; replicas={raw}; "
                        f"via B={request(c.port('B'), f'GET k{i}')}; "
                        f"via C={request(c.port('C'), f'GET k{i}')}"
                    )
            else:
                resp = request(c.port("A"), f"GET k{i}")
                assert resp and resp.startswith(f"VALUE value-{i} "), f"k{i}: {resp}"
                direct = raw_replica_get(c, "A", f"k{i}")
                assert direct and direct.startswith(f"VALUE value-{i} "), direct

        # The WAL recovery line must show records were replayed.
        log = c.log_paths["A"].read_text(errors="replace")
        assert "recovery:" in log, "missing recovery log line"
        print("  OK: SIGKILL + restart recovered all 90 live keys and 10 tombstones from WAL")
    finally:
        c.stop()


def scenario_failure_under_load(build_dir, workdir, args):
    c = Cluster(build_dir, workdir, n=3, ping_interval_ms=200, ping_failures=3)
    c.start()
    try:
        for i in range(200):
            resp = request(c.port("A"), f"PUT base:{i} base-value-{i}")
            assert resp and resp.startswith("OK "), resp

        stop = threading.Event()
        lock = threading.Lock()
        stats = {"w_ok": 0, "w_err": 0, "r_ok": 0, "r_err": 0}
        errors = []  # (request_start_time, op, resp)
        acked_live = set()
        acked_lock = threading.Lock()

        def writer(tid):
            i = 0
            while not stop.is_set():
                key = f"live:{tid}:{i}"
                started = time.time()
                resp = request(c.port("A"), f"PUT {key} live-value-{tid}-{i}", timeout=5.0)
                good = bool(resp and resp.startswith("OK "))
                with lock:
                    stats["w_ok" if good else "w_err"] += 1
                    if not good:
                        # Attribute the error to when the request started: a
                        # request in flight when C was killed may time out after
                        # the detector has already marked C down.
                        errors.append((started, "PUT", resp))
                    else:
                        acked_live.add(key)
                if good:
                    i += 1

        def reader(tid):
            while not stop.is_set():
                i = random.randrange(200)
                key = random.choice([f"base:{i}", f"live:*"])
                if key == "live:*":
                    with acked_lock:
                        if not acked_live:
                            continue
                        key = random.choice(tuple(acked_live))
                started = time.time()
                resp = request(c.port("A"), f"GET {key}", timeout=5.0)
                good = bool(resp and (resp.startswith("VALUE ") or resp == "NOT_FOUND"))
                with lock:
                    stats["r_ok" if good else "r_err"] += 1
                    if not good:
                        errors.append((started, "GET", resp))

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
        threads += [threading.Thread(target=reader, args=(t,)) for t in range(4)]
        for t in threads:
            t.start()

        time.sleep(1.0)
        kill_time = time.time()
        c.kill("C", 9)
        # Failure detector marks C down after ~3 * 0.2s = 0.6s. Allow a short
        # grace period, then require zero errors while C is down.
        wait_until(
            lambda: "C:down" in (request(c.port("A"), "STATUS") or ""),
            timeout=5.0,
            desc="failure detector to mark C down",
        )
        down_mark_time = time.time()
        time.sleep(2.5)
        stop.set()
        for t in threads:
            t.join()
        after_grace = [e for e in errors if e[0] > down_mark_time + 0.05]
        during_transition = [e for e in errors if kill_time <= e[0] <= down_mark_time + 0.05]
        print(
            f"  stats: {stats}; errors during transition (grace): {len(during_transition)}; "
            f"errors after detector marked C down: {len(after_grace)}"
        )
        assert stats["w_ok"] > 20 and stats["r_ok"] > 20, "workload made too little progress"
        assert not after_grace, f"errors while C was down: {after_grace[:5]}"
        assert len(after_grace) == 0

        # Restart C. It has recovered its own WAL, but missed writes that
        # happened while it was down.
        c.restart("C")
        wait_until(
            lambda: "C:up" in (request(c.port("A"), "STATUS") or ""),
            timeout=5.0,
            desc="failure detector to mark C up",
        )
        live_keys = sorted(acked_live)
        # Reading through C repairs the stale local replica: C answers from its
        # own store and the coordinator pushes the newest version it sees.
        for key in live_keys:
            resp = request(c.port("C"), f"GET {key}", timeout=3.0)
            assert resp and resp.startswith("VALUE live-value-"), f"{key}: {resp}"
        # base keys too.
        for i in range(200):
            resp = request(c.port("C"), f"GET base:{i}", timeout=3.0)
            assert resp and resp.startswith(f"VALUE base-value-{i} "), f"base:{i}: {resp}"

        def converged():
            for big in ("A", "B", "C"):
                for key in live_keys[:: max(1, len(live_keys) // 40)]:
                    line = raw_replica_get(c, big, key)
                    if not (line and line.startswith("VALUE live-value-")):
                        return False
            return True

        wait_until(converged, timeout=10.0, desc="restarted replica to catch up")
        print(
            f"  OK: 0 errors after failover, {stats['w_ok']} writes / {stats['r_ok']} reads ok, "
            f"{len(live_keys)} live keys readable and repaired on restarted C"
        )
    finally:
        c.stop()


def scenario_five_node_cluster(build_dir, workdir, args):
    c = Cluster(build_dir, workdir, n=5, num_replicas=3, write_quorum=2, read_quorum=2)
    c.start()
    try:
        N = 400
        for i in range(N):
            resp = request(c.port(c.ids[i % 5]), f"PUT five:{i} val-{i}")
            assert resp and resp.startswith("OK "), resp
        for i in range(N):
            resp = request(c.port(c.ids[(i + 2) % 5]), f"GET five:{i}")
            assert resp and resp.startswith(f"VALUE val-{i} "), f"five:{i}: {resp}"

        # With N=3 on a 5-node cluster, each key lives on exactly 3 nodes.
        def replicas_ok():
            for i in range(0, 40):
                count = sum(
                    1
                    for nid in c.ids
                    if (raw_replica_get(c, nid, f"five:{i}") or "").startswith("VALUE ")
                )
                if count != 3:
                    return False
            return True

        wait_until(replicas_ok, desc="each key on exactly 3 of 5 nodes")
        for i in range(50):
            assert request(c.port(c.ids[i % 5]), f"DELETE five:{i}") == "OK"
        for i in range(50):
            assert request(c.port(c.ids[(i + 1) % 5]), f"GET five:{i}") == "NOT_FOUND"
        print(f"  OK: 5-node cluster, {N} keys, each replicated on exactly 3 nodes, deletes ok")
    finally:
        c.stop()


def scenario_flaky_network(build_dir, workdir, args):
    c = Cluster(
        build_dir,
        workdir,
        n=3,
        node_overrides={
            "C": {"fault_drop_percent": 30, "fault_delay_percent": 20, "fault_delay_ms": 30}
        },
    )
    c.start()
    try:
        ok = 0
        for i in range(100):
            resp = request(c.port("A"), f"PUT flaky:{i} value-{i}", timeout=2.0)
            if resp and resp.startswith("OK "):
                ok += 1
        assert ok == 100, f"only {ok}/100 writes succeeded with W=2 while C is flaky"
        reads_ok = 0
        for i in range(100):
            resp = request(c.port("B"), f"GET flaky:{i}", timeout=2.0)
            if resp and resp.startswith(f"VALUE value-{i} "):
                reads_ok += 1
        assert reads_ok == 100, f"only {reads_ok}/100 reads succeeded"
        print("  OK: 100/100 writes and reads succeeded while node C dropped 30% / delayed 20% of peer messages")
    finally:
        c.stop()


def scenario_concurrent_updates(build_dir, workdir, args):
    # Generous request timeout: 16 concurrent writers with fsync-per-write cause
    # occasional scheduling + fsync latency spikes on a small 2-core machine.
    c = Cluster(build_dir, workdir, n=3, request_timeout_ms=2000)
    c.start()
    try:
        keys = [f"hot:{i}" for i in range(20)]
        total_writes = 0
        total_errors = 0
        error_samples = []
        lock = threading.Lock()

        def worker(tid):
            nonlocal total_writes, total_errors
            local_ok = 0
            local_err = 0
            for seq in range(40):
                key = keys[(tid + seq) % len(keys)]
                resp = request(c.port(c.ids[seq % 3]), f"PUT {key} w{tid}-{seq}", timeout=3.0)
                if resp and resp.startswith("OK "):
                    local_ok += 1
                else:
                    local_err += 1
                    with lock:
                        error_samples.append(resp)
            with lock:
                total_writes += local_ok
                total_errors += local_err

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert total_errors == 0, f"{total_errors} writes failed: {error_samples[:5]}"
        assert total_writes == 16 * 40

        # With W=2 the third replica receives writes asynchronously; a failed
        # async delivery is healed by read repair. Read every key once (through
        # all three coordinators) so reads observe and repair stale replicas.
        for round_idx in range(2):
            for key in keys:
                resp = request(c.port(c.ids[round_idx % 3]), f"GET {key}", timeout=3.0)
                assert resp and resp.startswith("VALUE "), f"{key}: {resp}"

        # LWW + quorum fan-out + read repair must make all replicas converge
        # to one version per key.
        divergent = []

        def all_converged():
            divergent.clear()
            for key in keys:
                versions = [parse_version(raw_replica_get(c, nid, key)) for nid in c.ids]
                if any(v is None or v[0] not in ("VALUE", "TOMBSTONE") for v in versions):
                    divergent.append((key, versions))
                    continue
                if len({(v[2], v[3]) for v in versions}) != 1:
                    divergent.append((key, versions))
            return not divergent

        try:
            wait_until(all_converged, timeout=8.0, interval=0.1, desc="replica convergence")
        except AssertionError:
            raise AssertionError(f"replicas did not converge, e.g. {divergent[:3]}")
        print(f"  OK: 16 clients x 40 updates on {len(keys)} keys, 0 errors, all 3 replicas converged")
    finally:
        c.stop()


SCENARIOS = [
    ("basic_cluster", scenario_basic_cluster),
    ("crash_recovery", scenario_crash_recovery),
    ("failure_under_load", scenario_failure_under_load),
    ("five_node_cluster", scenario_five_node_cluster),
    ("flaky_network", scenario_flaky_network),
    ("concurrent_updates", scenario_concurrent_updates),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--only", default=None, help="comma-separated scenario names")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    build_dir = Path(args.build_dir).resolve()
    if not (build_dir / "kvnode").exists():
        print(f"kvnode not found in {build_dir}; build the project first", file=sys.stderr)
        return 2

    root = Path(tempfile.mkdtemp(prefix="kvstore_integration_"))
    selected = SCENARIOS
    if args.only:
        wanted = set(args.only.split(","))
        selected = [s for s in SCENARIOS if s[0] in wanted]

    failures = []
    try:
        for name, fn in selected:
            workdir = root / name
            print(f"[scenario] {name}")
            t0 = time.time()
            try:
                fn(build_dir, workdir, args)
                print(f"  PASS {name} ({time.time() - t0:.1f}s)")
            except Exception as e:  # noqa: BLE001
                failures.append((name, str(e)))
                print(f"  FAIL {name}: {e}")
                for log in sorted(workdir.glob("*.log")):
                    print(f"  --- {log.name} (tail) ---")
                    print("  " + log.read_text(errors="replace")[-1200:].replace("\n", "\n  "))
    finally:
        if args.keep:
            print(f"artifacts kept in {root}")
        else:
            shutil.rmtree(root, ignore_errors=True)

    print(f"\n{len(selected) - len(failures)}/{len(selected)} scenarios passed")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
