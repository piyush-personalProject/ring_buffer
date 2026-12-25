# Language Comparison Benchmark Summary

Median across 3 trials of 1000000 messages each (warmup 100000 messages). C++ uses `ring_buffer_bench` (Release, `-O3`) and the unpadded build; Java and Python run on the same host without CPU pinning.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 (µs) | p99 (µs) | p99.9 (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 3 | 65.00 | 87.00 | 236.64 | 640.99 |
| cpp | ring_padded | 3 | 54.94 | 0.57 | 189.41 | 567.46 |
| java | ring_padded | 3 | 26.53 | 65.23 | 355.12 | 2183.17 |
| java | mutex | 3 | 5.82 | 83.98 | 439.12 | 620.38 |
| cpp | mutex_spin | 3 | 4.18 | 87.09 | 1138.44 | 2777.18 |
| cpp | mutex_blocking | 3 | 4.16 | 138.01 | 688.88 | 1553.97 |
| python | mutex | 3 | 0.10 | 3416.97 | 7490.95 | 11635.51 |
