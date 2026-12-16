# KVStore — Design Document

KVStore is a small, self-contained distributed key-value store written in C++17.
It stores string keys and string values, replicates every key to several nodes,
and answers reads and writes through quorums. This document describes the
architecture, the on-disk formats, the consistency rules and the trade-offs.

## 1. Goals and non-goals

**Goals**

- A single binary (`kvnode`) with no external dependencies beyond the C++17
  standard library and POSIX sockets.
- Horizontal partitioning (consistent hashing with virtual nodes) and
  replication (N = 3 by default).
- Tunable quorums (W, R) so the same code supports fast, weakly consistent
  operation (W = R = 1) and stronger, majority-based operation (W = R = 2).
- Durability across crashes: a write log (WAL) and periodic snapshots per node.
- Failure detection, hinted handoff on reads (read repair), and configurable
  fault injection for testing.
- Easy to build, test and run a cluster locally.

**Non-goals (deliberate limits)**

- No dynamic membership changes (the cluster is static, defined in the config).
- No transactions, no multi-key operations, no secondary indexes.
- No automatic anti-entropy / Merkle-tree repair. A node that misses writes
  while it is down receives them through **read repair** or **hinted handoff on
  the next successful write** to that key, but unrelated keys are not repaired
  in the background.
- No security layer (TLS, authentication). The protocol is plain text and
  assumes a trusted network.
- No range scans or ordered iteration.
- Keys and values are byte strings without embedded newlines; the line-based
  protocol does not escape them.

## 2. Architecture

See `docs/architecture.png` for the diagram.

```
          client (kv_cli, any node)                    HTTP-less, plain TCP text protocol
                    |
                    v
   +----------------+--------------------+   periodic PING    +--------------------+
   |  Node A (coordinator for the key)   |<------------------>|  Node B            |
   |  - hash ring (vnodes, replicas)     |  REPLICA_PUT/GET   |  - storage engine  |
   |  - failure detector                 |------------------->|  - WAL + snapshot  |
   |  - quorum coordinator / read repair |                    |  - fsync policy    |
   |  - storage engine (local replica)   |  REPLICA_*         |                    |
   +-------------------------------------+<------------------>|  Node C            |
                                                             +--------------------+
```

A node plays two roles at the same time:

1. **Any node is a coordinator.** When a client sends `PUT`, `GET` or
   `DELETE`, the node computes the replica set for the key from its hash ring
   and talks to the replica nodes (itself included) over the same protocol it
   uses for clients, but with the internal `REPLICA_*` commands.
2. **Any node is a replica.** It stores keys that the hash ring assigns to it.

There is no master and no leader election. Any node can serve any request; the
ring decides which nodes hold the data. This is a Dynamo-style design.

### 2.1 Source layout

| File | Role |
|---|---|
| `src/hash.cpp` | Embedded MurmurHash3_x64_128 (public-domain algorithm) |
| `src/crc32.cpp` | Table-driven CRC32 (IEEE) for WAL and snapshot records |
| `src/config.cpp` | Config file parser and validation |
| `src/hash_ring.cpp` | Consistent hash ring with virtual nodes |
| `src/protocol.cpp` | Request/response parsing and formatting |
| `src/storage.cpp` | In-memory map + WAL + snapshots |
| `src/failure_detector.cpp` | Periodic PINGs, failure marking, recovery |
| `src/coordinator.cpp` | Quorum reads/writes, read repair, hinted handoff |
| `src/node_server.cpp` | TCP server, thread pool, command dispatch |
| `src/main.cpp` | Startup, signal handling, wiring |
| `client/kv_cli.cpp` | Command-line client |
| `bench/load_gen.cpp` | Load generator (reads, writes, mixed) |
| `bench/ring_stats.cpp` | Simulates the ring and reports key distribution |
| `tests/` | GoogleTest unit tests and the Python cluster integration suite |

## 3. Data placement: consistent hashing

Keys and nodes are placed on a 64-bit ring using the top 64 bits of
MurmurHash3_x64_128. Each physical node is given `vnodes` virtual points
(default 150) so that load spreads evenly and removing a node moves only about
`1/N` of the keys.

The replicas of a key are the first `num_replicas` **distinct physical nodes**
walked clockwise from the key's position. Only nodes in the `up` state are
preferred when walking the ring, but the full replica list (including nodes
currently marked down) is used to decide which nodes are the "owners" of the
key. If fewer than `num_replicas` nodes are alive, the coordinator contacts
all live owners and requires `min(quorum, expected)` acknowledgements; when it
cannot reach enough replicas it returns `UNAVAILABLE` rather than silently
weakening the quorum rule.

`bench/ring_stats` reports the simulated min/max/mean share of keys per node
for a given ring configuration.

## 4. Data model, versions and conflicts

Each stored entry has:

- `value` (string) or a tombstone flag,
- `timestamp` (`uint64`, milliseconds since the Unix epoch, from the
  coordinator's wall clock),
- `node_id` of the coordinator that produced the timestamp.

Every write and delete receives a new timestamp at the coordinator. Two writes
are ordered by **(timestamp, node_id)** — last-writer-wins (LWW) with a
deterministic tie-break. `node_id` is stored next to the timestamp so the same
order is reproduced after a restart or on another replica. Clock skew between
coordinators can reorder concurrent writes; this is the known cost of LWW and
is listed under limitations.

Deletes write a **tombstone** with a fresh timestamp instead of erasing the
entry. The tombstone wins over older values during reconciliation and is
physically removed only after `tombstone_retention_ms` (default 10 minutes)
have passed, so that a slow or recovered replica cannot resurrect a deleted
key. Tombstones still count as entries for reads (`NOT_FOUND` once resolved).

## 5. Storage engine (per node)

Each node keeps an in-memory `std::map<std::string, Entry>` protected by a
shared mutex, plus two files in `data_dir`:

- `wal.log` — append-only write log. Each record is
  `[crc32 u32][len u32][payload]`, where the payload is a compact binary
  encoding of `(op, key, value, timestamp, node_id)`. Every record is
  checksummed; a torn or corrupt tail record stops replay and is discarded
  (the rest of the log is truncated at the last valid record).
- `snapshot.bin` — a full image of the map, written to `snapshot.bin.tmp`,
  `fsync`ed, and atomically renamed over `snapshot.bin`. After the rename the
  WAL is truncated (also with fsync), because the snapshot now covers it.

On startup the node loads `snapshot.bin` (if present), then replays `wal.log`.
Recovery therefore reconstructs the latest state, including tombstones and
timestamps.

**Durability policy.** `fsync_policy each` (default) calls `fsync` on the WAL
for every mutating write before acknowledging it. `fsync_policy interval`
calls `fsync` at most every `fsync_interval_ms` and on shutdown, which is much
faster but can lose the last few milliseconds of acknowledged writes on a
power loss (process crashes are still safe because the data is already in the
kernel page cache).

**Snapshots.** When the WAL exceeds `snapshot_wal_bytes` (default 4 MiB), the
node takes a snapshot. Snapshot writes are serialized with the write lock so
the snapshot is a consistent point-in-time image.

**Apply rule.** Applying a replica mutation compares `(timestamp, node_id)`
with the stored entry; the newer one wins. This is what makes replays,
retries and out-of-order replica messages safe (idempotent, commutative).

## 6. Protocol

A line-based request/response protocol over TCP (UTF-8/byte strings, fields
separated by single spaces, terminated by `\n`):

Client commands (accepted by any node):

| Command | Reply |
|---|---|
| `PUT key value...` | `OK ts` or `ERR ...` (for example `ERR UNAVAILABLE ...`) |
| `GET key` | `VALUE value ts node_id`, `NOT_FOUND`, or `ERR ...` |
| `DELETE key` | `OK ts` (or `ERR ...`) |
| `STATUS` | `STATUS node=<id> keys=<n> peers=<id>:<up\|down>,...` |

Internal replica commands (used between nodes; optionally fault-injected):

| Command | Reply |
|---|---|
| `REPLICA_PUT key value... ts node_id` | `OK ts node_id` |
| `REPLICA_DELETE key ts node_id` | `OK ts node_id` |
| `REPLICA_GET key` | `VALUE value ts node_id`, `TOMBSTONE ts node_id`, `NOT_FOUND` |
| `PING` | `PONG node_id` |

`REPLICA_PUT` carries the coordinator's timestamp and node id, so all replicas
store the identical version. `REPLICA_GET` also returns tombstone metadata so
the coordinator can compare versions even when the entry is deleted. A value
is the rest of the line after the key, so values may contain spaces but not
newlines; keys must not contain spaces or newlines.

## 7. Write path

1. Client sends `PUT key value` to any node (the coordinator).
2. Coordinator picks timestamp `ts = max(now_ms, last_ts+1)` (monotonic per
   process), builds the replica list from the ring and determines the live
   replicas.
3. The local replica (if the coordinator owns the key) is applied inline; the
   other replicas are contacted in parallel with `REPLICA_PUT ... ts node_id`.
4. The write succeeds when `write_quorum` acknowledgements arrive (the local
   one counts) — with `W = 2`, one remote replica is enough. If the remaining
   replica replies late (after the client already got `OK`), the coordinator
   still applies its ack bookkeeping. If a replica is marked down or does not
   answer, the write still succeeds if the quorum is met; the missed replica
   is repaired by **hinted handoff**: the coordinator remembers recent writes
   in a bounded per-key hint buffer and replays them when the failure detector
   marks the node as up again (and also on the next write/read that touches the
   key). Hints are in memory only; a coordinator restart loses them.
5. If fewer than `write_quorum` acks arrive before `request_timeout_ms`, the
   client gets an `ERR ... UNAVAILABLE` reply. Some replicas may already have applied the write
   — a partial write. That version may later win LWW if it is the newest, so
   clients must treat a failed write as "possibly applied".

`DELETE` follows the same path with a tombstone (`REPLICA_DELETE`).

## 8. Read path and read repair

1. Client sends `GET key` to the coordinator.
2. Coordinator sends `REPLICA_GET key` to the live replicas in parallel (local
   read inline).
3. Replies are collected until `read_quorum` arrive or the timeout expires.
   Among the replies the coordinator picks the entry with the highest
   `(timestamp, node_id)`; a tombstone resolves to `NOT_FOUND`.
4. **Read repair:** if a replica replied with an older version (or
   `NOT_FOUND`), the coordinator sends it the winning version synchronously
   before answering (if it is still connected). Replicas that were slow and
   replied only after the quorum was reached are repaired by a detached
   background task. It captures copies of the needed data and shared pointers
   to the transport and ring — never the coordinator or storage `this` — so it
   is safe if the coordinator object is destroyed while the repair is in
   flight. Repair writes use `REPLICA_PUT`/`REPLICA_DELETE` with the winning
   timestamp and node id, so they cannot overwrite a newer version.
5. If fewer than `read_quorum` replies arrive, the client gets an `ERR ... UNAVAILABLE` reply.

With `R + W > N` (default 2 + 2 > 3), the read quorum and the last successful
write quorum overlap in at least one node, so a read that sees a full quorum
always observes the newest acknowledged write.

## 9. Failure detection and recovery

Every node sends a `PING` to every peer every `ping_interval_ms` (default
1000 ms). A peer is marked `DOWN` after `ping_failures` (default 3) consecutive
failures and `UP` again on the first success. The peer state is reported by
`STATUS`.

- Peer calls to a node marked `DOWN` are skipped (fast fail) while the failure
  detector checks it.
- When a node transitions to `UP`, the node attempts to deliver any hints it
  holds for that node (best effort, bounded number of keys per transition),
  and its periodic pings resume.
- A node that restarts reloads its snapshot and WAL, so it keeps previously
  acknowledged writes. Writes missed while it was down are repaired lazily by
  reading them (read repair) or by the hint replay above.
- The detector is advisory: a running but slow node is marked down after ~3 s,
  and still gets repaired when it answers again.

## 10. Fault injection

For testing, each node can drop or delay a percentage of peer requests
(`REPLICA_*` commands only; client commands are never dropped):

```
fault_drop_percent 0     # drop this % of peer requests (simulated packet loss)
fault_delay_percent 0    # delay this % of peer requests by fault_delay_ms
fault_delay_ms 0
```

Dropped requests are answered with an error/closed connection; delayed
requests sleep in the handler thread before replying, which affects timeouts
and quorum timing but is visible only to peers. The integration suite uses
this to test flaky networks and concurrent updates.

## 11. Concurrency model

- `NodeServer` has a fixed pool of worker threads (`threads`, default 32). An
  acceptor thread accepts connections and hands each file descriptor to an
  idle worker over a queue, so slow clients do not block accept; each
  connection is handled by one worker until the client closes it.
- The storage engine uses a `std::shared_mutex` (shared reads, exclusive
  writes). Snapshot creation takes the exclusive lock.
- The coordinator sends parallel replica requests on detached threads and
  waits on a condition variable with a deadline.
- The failure detector runs on its own thread.
- Hints and peer state are guarded by mutexes.

## 12. Testing

- **Unit tests** (GoogleTest): MurmurHash ring distribution, virtual nodes,
  replica sets; storage WAL/snapshot/recovery, corruption and torn tail;
  coordinator logic with a mock transport (LWW, quorum failures, read repair,
  stale repair, tombstone handling, idempotent re-apply). Run with `ctest`;
  CI runs them three times: plain, AddressSanitizer + UBSan, and
  ThreadSanitizer.
- **Integration tests** (`tests/integration/run_integration.py`, plain Python
  standard library): starts real `kvnode` processes and runs six scenarios:
  basic cluster and routing, crash recovery (SIGKILL a node and restart),
  failure under load, a 5-node cluster, flaky network (fault injection), and
  concurrent updates (LWW convergence across all replicas).

## 13. Benchmarks

`bench/run_benchmarks.py` starts real clusters and runs E1–E7:

| ID | Experiment |
|---|---|
| E1 | Throughput and p99 latency vs client threads (1..32) |
| E2 | Workloads: 100% writes, 50/50, 95% reads on uniform and Zipf keys |
| E3 | Quorum settings (W=1,R=1 / W=2,R=2 / W=3,R=3) with all nodes up and with one node killed |
| E4 | Durability: `fsync_policy each` vs `interval` |
| E5 | 3 vs 5 nodes at fixed N=3, W=2, R=2 |
| E6 | One node killed under load: availability and recovery timeline |
| E7 | Key balance on the ring with 1, 5 and 150 virtual nodes per node |

Results are written to `bench/results/results.json` and `results.md`, and plotted
to `bench/charts/`. The README lists the measured results. E2, E4, E5 and E7
were measured on a 2 vCPU cloud sandbox; E1, E3 and E6 were measured later on
an 8 vCPU WSL2 Ubuntu machine. Each experiment block records its own machine.

## 14. Limitations and future work

- **Partial writes on failure.** A write that times out can still be stored on
  some replicas and later become the winning version. There is no two-phase
  commit or rollback.
- **Clock skew.** LWW compares coordinator wall clocks. Large clock skew can
  make a newer write lose to an older one. Vector clocks or Hybrid Logical
  Clocks would avoid this.
- **Static membership.** Adding or removing a node requires a config change
  and a restart; there is no data rebalancing protocol.
- **In-memory hint buffer.** Hints are bounded and lost on coordinator
  restart; a node that stays down longer than the hint buffer allows may need
  read repair to catch up.
- **No background anti-entropy.** Keys never read after a node recovers may
  remain stale on that node.
- **GC grace period.** Tombstones are purged after `tombstone_retention_ms`;
  a replica that has been down longer than that and returns later could
  resurrect a deleted key if it still holds an old value. Production systems
  set the grace period above the maximum expected downtime.
- **Thread-per-in-flight-remote-request.** Each remote replica call uses a
  short-lived detached thread. This is simple and fine for the benchmarked
  load, but a fixed internal pool or async I/O would scale better at very
  high request rates.
- **Protocol.** Plain text, no authentication or TLS; keys/values cannot
  contain newlines.
