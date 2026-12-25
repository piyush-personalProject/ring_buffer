# C++ Ring Buffer Benchmark Summary

Median across 7 interleaved trials of 5000000 messages each (fresh process per trial, warmup 500000 messages).

| Language | Implementation | Trials | Throughput (M msg/s) | p50 (µs) | p99 (µs) | p99.9 (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 7 | 52.78 | 85.84 | 261.51 | 853.76 |
| cpp | ring_padded | 7 | 44.71 | 0.85 | 188.21 | 652.21 |
| cpp | mutex_spin | 7 | 4.66 | 84.83 | 610.91 | 1594.02 |
| cpp | mutex_blocking | 7 | 3.85 | 139.31 | 692.62 | 1132.32 |
