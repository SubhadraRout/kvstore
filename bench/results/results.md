# Benchmark results

Machine: 2 vCPU, 4.0 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0

All nodes run as local processes on one machine; clients talk over localhost. Cache is warm (a warm-up run precedes each measurement).

## E2 Workloads (16 threads)

| Workload | Key dist | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|---|
| 100% writes | uniform | 873.2 | 14.859 | 40.195 | 65.581 | 0 |
| 100% writes | zipf | 836.9 | 17.154 | 32.544 | 46.916 | 0 |
| 50/50 | uniform | 829.1 | 16.232 | 40.522 | 53.149 | 0 |
| 50/50 | zipf | 974.5 | 14.948 | 27.011 | 34.819 | 0 |
| 95% reads | uniform | 906.2 | 13.799 | 39.234 | 45.538 | 0 |
| 95% reads | zipf | 799.8 | 14.573 | 44.64 | 61.521 | 0 |

## E4 Fsync policy (8 threads, 100% writes)

| Policy | Interval (ms) | Write throughput (ops/s) | p50 (ms) | p99 (ms) |
|---|---|---|---|---|
| each | - | 512.2 | 12.196 | 27.473 |
| interval | 10 | 944.8 | 6.073 | 35.666 |

## E5 Scaling: 3 vs 5 nodes

| Nodes | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|
| 3 | 937.5 | 15.878 | 27.586 | 37.506 |
| 5 | 753.5 | 19.534 | 39.67 | 49.017 |

## E7 Key balance with and without virtual nodes (5 nodes, 100k keys)

| Vnodes per node | Std dev of share | Min share | Max share |
|---|---|---|---|
| 1 | 0.2202 | 0.0151 | 0.6148 |
| 5 | 0.1118 | 0.1231 | 0.4204 |
| 150 | 0.0153 | 0.1871 | 0.2271 |
