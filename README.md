# KVStore

A small distributed key-value store written in C++17. It has no dependencies
outside the C++ standard library and POSIX sockets.

Keys are spread over a consistent-hash ring (with virtual nodes). Each key is
replicated to `N` nodes (default 3). Clients talk to any node with a plain
TCP line protocol. Writes and reads go through quorums (`W`, `R`). Each node
keeps an in-memory map plus a write-ahead log (WAL) and periodic snapshots on
disk.

![Architecture](docs/architecture.png)

Full design, on-disk formats, protocol and trade-offs: [`docs/design.md`](docs/design.md).

## Features

- **Partitioning:** 64-bit MurmurHash3 ring with virtual nodes (default 150
  points per physical node).
- **Replication:** `N = 3` replicas per key, picked as the first `N` distinct
  physical nodes walking the ring clockwise.
- **Tunable quorums:** default `N = 3, W = 2, R = 2` so `W + R > N`.
  `W = R = 1` is also valid (faster, weaker consistency).
- **Durability:** per-node WAL with a CRC32 on each record, torn-tail
  truncation on recovery, and snapshots (`tmp` file, `fsync`, atomic rename,
  then WAL truncation). `fsync_policy each` (default) or `interval`.
- **Conflicts:** last-writer-wins by `(timestamp, node_id)`. Deletes write
  tombstones with a retention time.
- **Repair:** read repair (synchronous for early replies, a detached
  background task for late replies) and bounded in-memory write hints that are
  replayed when a failed node returns.
- **Failure detection:** periodic `PING`s; a peer becomes `DOWN` after
  `ping_failures` misses and `UP` on the first success.
- **Fault injection:** drop or delay a percentage of peer (`REPLICA_*`)
  requests, for testing.
- **Extras:** CLI client (`kv_cli`), load generator (`load_gen`), ring
  simulator (`ring_stats`), Dockerfile / docker-compose, GitHub Actions CI
  (plain, ASan+UBSan, TSan, integration).

## Build and run (about 5 commands)

Requirements: a C++17 compiler, CMake 3.16+, Python 3 (for the client scripts
and integration tests). GoogleTest is downloaded by CMake on the first
configure.

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure        # 3 unit test binaries
scripts/start_cluster.sh 3 build                  # starts nodes A, B, C on ports 7001-7003
./build/kv_cli --port 7001 PUT user:42 alice      # write (coordinator = node A)
./build/kv_cli --port 7002 GET user:42            # read from another node
scripts/stop_cluster.sh                           # stops the cluster
```

Use `scripts/start_cluster.sh 5 build` to start all five local configs
(`config/node_a.conf` ... `config/node_e.conf`, ports 7001-7005). Node logs
and PID files go to `logs/`, data to `data/<node>`.

The shipped configs use `fsync_policy each` (fsync on every write). For faster
runs on a slow disk, change it to `fsync_policy interval` with
`fsync_interval_ms 2`; see the benchmark note below.

### Docker

```bash
docker compose up --build
```

This starts three containers (`node-a`, `node-b`, `node-c`, configs in
`config/docker/`) exposing ports 7001-7003 on the host.

### Integration tests

```bash
python3 tests/integration/run_integration.py --build-dir build
```

Six scenarios: basic cluster and routing, crash recovery (SIGKILL + restart),
failure under load, 5-node cluster, flaky network (fault injection), and
concurrent updates (LWW convergence across all replicas).

## Client protocol

One request per line, one reply per line. Each node accepts client commands
and acts as the coordinator for the key.

| Command | Reply | Notes |
|---|---|---|
| `PUT key value...` | `OK ts` or `ERR ...` | Value is the rest of the line; spaces are allowed, newlines are not. |
| `DELETE key` | `OK ts` or `ERR ...` | Writes a tombstone. |
| `GET key` | `VALUE value ts node_id`, `NOT_FOUND`, or `ERR ...` | A tombstone reads as `NOT_FOUND`. |
| `STATUS` | `STATUS node=<id> keys=<n> peers=<id>:<up\|down>,...` | Local view. Down peers may still show `up` for up to `ping_failures * ping_interval_ms` after a crash. |

Internal commands between nodes (these are the commands fault injection
affects):

| Command | Reply |
|---|---|
| `REPLICA_PUT key value... ts node_id` | `OK ts node_id` |
| `REPLICA_DELETE key ts node_id` | `OK ts node_id` |
| `REPLICA_GET key` | `VALUE value ts node_id`, `TOMBSTONE ts node_id`, or `NOT_FOUND` |
| `PING` | `PONG node_id` |

Example session:

```
$ ./build/kv_cli --port 7001 PUT user:42 alice
OK 1797412345678
$ ./build/kv_cli --port 7002 GET user:42
VALUE alice 1797412345678 A
$ ./build/kv_cli --port 7003 STATUS
STATUS node=C keys=0 peers=A:up,B:up
```

The replica that holds the key stores it; `GET` on another node fetches it
from the replicas. In the example above, the key maps to other replicas, so
node C shows `keys=0` locally while still returning the value for `GET`.

## Configuration

Config file keys (see `config/node_a.conf`):

| Key | Default | Meaning |
|---|---|---|
| `node_id`, `listen_host`, `listen_port`, `data_dir` | - | Identity, bind address, data directory |
| `num_replicas`, `write_quorum`, `read_quorum` | 3, 2, 2 | Replication factor and quorums |
| `vnodes` | 150 | Virtual nodes per physical node on the ring |
| `ping_interval_ms`, `ping_failures`, `request_timeout_ms` | 1000, 3, 500 | Failure detector and RPC timeouts |
| `fsync_policy`, `fsync_interval_ms` | `each`, 10 | `each` = fsync every write; `interval` = fsync at most every N ms and on shutdown |
| `snapshot_wal_bytes` | 4194304 | WAL size that triggers a snapshot |
| `tombstone_retention_ms` | 600000 | Time before a tombstone can be purged |
| `threads` | 32 | Worker threads per node |
| `fault_drop_percent`, `fault_delay_percent`, `fault_delay_ms` | 0 | Fault injection on peer requests |
| `node <id> <host> <port>` | - | Static cluster membership (repeat per node) |

## Tests

- **Unit tests** (GoogleTest, 3 binaries): hash ring and replica sets, storage
  WAL/snapshot/recovery/corruption, coordinator logic with a mock transport
  (LWW, quorum failures, read repair, stale repair, tombstones, idempotent
  re-apply). Result on the build sandbox: `ctest` 3/3 passed.
- **Integration tests:** all 6 scenarios passed on the build sandbox.
- **Sanitizers:** ASan+UBSan and TSan unit-test runs are defined in
  `.github/workflows/ci.yml`. They were **not** run locally during
  development; only the plain unit tests and the integration suite were run.

## Benchmarks

Run with a release build:

```bash
python3 bench/run_benchmarks.py --build-dir build            # E1-E7, 3s load windows
python3 bench/run_benchmarks.py --build-dir build --only E4  # one experiment
python3 bench/plot.py                                       # charts -> bench/charts/
```

Results are merged into `bench/results/results.json` and `bench/results/results.md`.

### Measured results

Machine: 2 vCPU, 4.0 GiB RAM, Linux sandbox (g++ 13.3.0, `-O2` release build).
All nodes run as separate processes on the same machine; the load generator
talks to them over localhost. Results are from `bench/results/results.json`
(timestamp `2026-12-16T09:49:16Z`).

**E4: WAL fsync policy** (3 nodes, W=2, R=2, 8 threads, 100% writes, 100 B
values, request timeout 5 s):

| Policy | Interval | Write throughput (ops/s) | p50 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|
| `each` | - | 512.2 | 12.196 | 27.473 | 0 |
| `interval` | 10 ms | 944.8 | 6.073 | 35.666 | 0 |

Fsync per write costs about half the throughput on this disk. `interval`
raises p99 here because a write may wait for the next flush window.

**E5: 3 vs 5 nodes** (N=3, W=2, R=2, 16 threads, 50/50, uniform keys, fsync
`interval` 2 ms):

| Nodes | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|
| 3 | 937.5 | 15.878 | 27.586 | 37.506 | 0 |
| 5 | 753.5 | 19.534 | 39.670 | 49.017 | 0 |

5 nodes were **slower**, not faster: all processes share the same 2 vCPUs and
every request costs more inter-node work. This run does not show horizontal
scaling; it only shows that the 5-node cluster works.

**E2: Workloads** (3 nodes, N=3, W=2, R=2, 16 threads, 100 B values, Zipf
s=1.01, fsync `interval` 2 ms):

| Workload | Key distribution | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|---|
| 100% writes | uniform | 873.2 | 14.859 | 40.195 | 65.581 | 0 |
| 100% writes | zipf | 836.9 | 17.154 | 32.544 | 46.916 | 0 |
| 50/50 | uniform | 829.1 | 16.232 | 40.522 | 53.149 | 0 |
| 50/50 | zipf | 974.5 | 14.948 | 27.011 | 34.819 | 0 |
| 95% reads | uniform | 906.2 | 13.799 | 39.234 | 45.538 | 0 |
| 95% reads | zipf | 799.8 | 14.573 | 44.640 | 61.521 | 0 |

Read-heavy workloads are not much faster than write-heavy ones in this
setup, and there is no clear Zipf advantage. The likely limits are the shared
2 vCPUs and the per-request cost in the coordinator (a detached thread per
remote replica call, a fresh TCP connection per call). The numbers are a
correctness and rough-cost sanity check, not a peak-throughput result.

**E7: Key balance on the ring** (5 nodes, 100,000 keys simulated with
`ring_stats`):

| Vnodes per node | Std dev of key share | Min share | Max share |
|---|---|---|---|
| 1 | 0.2202 | 0.0151 | 0.6148 |
| 5 | 0.1118 | 0.1231 | 0.4204 |
| 150 | 0.0153 | 0.1871 | 0.2271 |

Virtual nodes clearly improve balance: with 1 vnode per node one node held 61%
of the keys; with 150 vnodes every node held 18.7-22.7%.

### Charts

![E2 workloads](bench/charts/e2_workloads.png)

![E4 fsync and E5 scaling](bench/charts/e4_e5_fsync_scaling.png)

![E7 key balance](bench/charts/e7_balance.png)

### Experiments not completed

`E1_baseline` (threads 1..32), `E3_quorums` (W/R settings, healthy vs one node
down) and `E6_failure` (node killed under load) are **not** in `results.json`.
The cloud sandbox used for the build stopped E1/E6 at its resource limit, and
E3 failed during preload with `ERR ... UNAVAILABLE` replies under `W=1, R=1`
on that loaded host. The commands to run them on a normal machine are:

```bash
python3 bench/run_benchmarks.py --build-dir build --only E1
python3 bench/run_benchmarks.py --build-dir build --only E3
python3 bench/run_benchmarks.py --build-dir build --only E6
python3 bench/plot.py      # adds e1_*, e3_*, e6_* charts
```

The benchmark harness uses `fsync_policy interval` (2 ms) and
`threads 48` for its clusters because fsync-per-write on the sandbox disk
made 10,000-key preloads time out. This differs from the shipped sample
configs (`fsync_policy each`). Ports are taken from free ports in
20000-31000, chosen one by one (the sandbox had most fixed port ranges busy,
so consecutive ports were not available).

## Limitations and future work

- **Partial writes:** a write that times out can still be stored on some
  replicas and may win LWW later. There is no rollback.
- **Clock skew:** LWW compares wall clocks. Large skew can make a newer write
  lose to an older one. Hybrid logical clocks would fix this.
- **Static membership:** adding or removing a node needs a config change and
  a restart; there is no rebalancing protocol.
- **In-memory hints:** hints are bounded and lost on coordinator restart.
- **No background anti-entropy:** keys never read after a node recovers can
  stay stale on that node.
- **Tombstone grace period:** a replica down longer than
  `tombstone_retention_ms` could resurrect a deleted key when it returns.
- **Thread per remote replica call:** simple, but a worker pool or async I/O
  would scale better.
- **Protocol:** plain text, no TLS or authentication; keys and values cannot
  contain newlines.

## Source layout

| Path | Role |
|---|---|
| `src/` | `kvcore` library and `kvnode` server (hash ring, storage, coordinator, failure detector, protocol, server) |
| `client/kv_cli.cpp` | Command-line client |
| `bench/load_gen.cpp`, `bench/ring_stats.cpp` | Load generator and ring-distribution simulator |
| `bench/run_benchmarks.py`, `bench/plot.py` | Benchmark runner and chart generator |
| `tests/` | GoogleTest unit tests and `tests/integration/run_integration.py` |
| `config/`, `scripts/`, `Dockerfile`, `docker-compose.yml` | Cluster configs, start/stop scripts, container setup |
| `docs/` | Design document and architecture diagram |
| `.github/workflows/ci.yml` | CI: unit tests (plain, ASan+UBSan, TSan) and integration suite |
