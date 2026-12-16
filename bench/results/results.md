# Benchmark results

Machine (latest run): 8 vCPU, 3.72 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0

All nodes run as local processes on one machine; clients talk over localhost. Cache is warm (a warm-up run precedes each measurement). Sections with their own Machine line were run on a different machine.

## E1 Baseline (3 nodes, W=2, R=2, 50/50)

Machine: 8 vCPU, 3.72 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.39)

| Threads | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|
| 1 | 741.9 | 0.492 | 5.357 | 6.456 |
| 2 | 1226.9 | 0.56 | 5.802 | 8.299 |
| 4 | 1636.8 | 1.065 | 7.815 | 10.933 |
| 8 | 1882.1 | 3.127 | 11.015 | 16.954 |
| 16 | 2075.2 | 6.649 | 18.877 | 27.828 |
| 32 | 1955.2 | 14.428 | 38.343 | 55.646 |

## E2 Workloads (16 threads)

Machine: 2 vCPU, 4.0 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-4.19.0-gvisor-x86_64-with-glibc2.39)

| Workload | Key dist | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) | Errors |
|---|---|---|---|---|---|---|
| 100% writes | uniform | 873.2 | 14.859 | 40.195 | 65.581 | 0 |
| 100% writes | zipf | 836.9 | 17.154 | 32.544 | 46.916 | 0 |
| 50/50 | uniform | 829.1 | 16.232 | 40.522 | 53.149 | 0 |
| 50/50 | zipf | 974.5 | 14.948 | 27.011 | 34.819 | 0 |
| 95% reads | uniform | 906.2 | 13.799 | 39.234 | 45.538 | 0 |
| 95% reads | zipf | 799.8 | 14.573 | 44.64 | 61.521 | 0 |

## E3 Quorum settings (16 threads, 50/50)

Machine: 8 vCPU, 3.72 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.39)

| W | R | Healthy ops/s | Healthy p99 (ms) | 1 node down ops/s | 1 node down error rate |
|---|---|---|---|---|---|
| 1 | 1 | 1980.7 | 41.887 | 3422.7 | 0.0% |
| 2 | 2 | 1702.9 | 43.072 | 2820.4 | 0.0% |
| 3 | 3 | 1252.7 | 57.561 | 0.0 | 100.0% |

## E4 Fsync policy (8 threads, 100% writes)

Machine: 2 vCPU, 4.0 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-4.19.0-gvisor-x86_64-with-glibc2.39)

| Policy | Interval (ms) | Write throughput (ops/s) | p50 (ms) | p99 (ms) |
|---|---|---|---|---|
| each | - | 512.2 | 12.196 | 27.473 |
| interval | 10 | 944.8 | 6.073 | 35.666 |

## E5 Scaling: 3 vs 5 nodes

Machine: 2 vCPU, 4.0 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-4.19.0-gvisor-x86_64-with-glibc2.39)

| Nodes | Throughput (ops/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|
| 3 | 937.5 | 15.878 | 27.586 | 37.506 |
| 5 | 753.5 | 19.534 | 39.67 | 49.017 |

## E6 Failure: kill -9 one node under load

Machine: 8 vCPU, 3.72 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.39)

| Metric | Value |
|---|---|
| Total ops ok / err | 18708 / 0 |
| Error rate | 0.000% |
| p50 / p99 over successful ops (ms) | 2.308 / 17.075 |
| Preloaded keys missing after restart | 0 |
| Replicas diverged/missing after read repair | 0 |

| Window start (s) | Ops ok | Ops err | Avg latency (ms) |
|---|---|---|---|
| 0.0 | 754 | 0 | 5.3399 |
| 0.5 | 797 | 0 | 5.0131 |
| 1.0 | 990 | 0 | 4.0329 |
| 1.5 | 813 | 0 | 4.9418 |
| 2.0 | 755 | 0 | 5.2972 |
| 2.5 | 855 | 0 | 4.6354 |
| 3.0 | 1030 | 0 | 3.8806 |
| 3.5 | 1604 | 0 | 2.4907 |
| 4.0 | 1464 | 0 | 2.739 |
| 4.5 | 904 | 0 | 4.408 |
| 5.0 | 1005 | 0 | 4.018 |
| 5.5 | 849 | 0 | 4.6728 |
| 6.0 | 1104 | 0 | 3.6162 |
| 6.5 | 767 | 0 | 5.1891 |
| 7.0 | 1457 | 0 | 2.76 |
| 7.5 | 990 | 0 | 4.0323 |
| 8.0 | 1200 | 0 | 3.3141 |
| 8.5 | 1370 | 0 | 2.9859 |

## E7 Key balance with and without virtual nodes (5 nodes, 100k keys)

Machine: 2 vCPU, 4.0 GiB RAM, g++ (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0 (Linux-4.19.0-gvisor-x86_64-with-glibc2.39)

| Vnodes per node | Std dev of share | Min share | Max share |
|---|---|---|---|
| 1 | 0.2202 | 0.0151 | 0.6148 |
| 5 | 0.1118 | 0.1231 | 0.4204 |
| 150 | 0.0153 | 0.1871 | 0.2271 |
