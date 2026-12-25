# Language Comparison Benchmark Summary

Median across 3 trials of 1000000 messages each (warmup 100000 messages). C++ uses `ring_buffer_bench` (Release, `-O3`) and the unpadded build; Java and Python run on the same host without CPU pinning.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 queue-residence (µs) | p99 queue-residence (µs) | p99.9 queue-residence (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 3 | 65.00 | 87.00 | 236.64 | 640.99 |
| cpp | ring_padded | 3 | 54.94 | 0.57 | 189.41 | 567.46 |
| java | ring_padded | 3 | 26.53 | 65.23 | 355.12 | 2183.17 |
| java | mutex | 3 | 5.82 | 83.98 | 439.12 | 620.38 |
| cpp | mutex_spin | 3 | 4.18 | 87.09 | 1138.44 | 2777.18 |
| cpp | mutex_blocking | 3 | 4.16 | 138.01 | 688.88 | 1553.97 |
| python | mutex | 3 | 0.10 | 3416.97 | 7490.95 | 11635.51 |

## How to read these numbers

- **Throughput and latency are separate runs** combined into one row per trial; the throughput column and the latency percentiles in a row do not come from the same execution and are not directly comparable as if they did.
- **Latency here is end-to-end queue-residence time, not per-operation push/pop latency.** The producer stamps `produced_ns` before its `tryPush` retry loop and the consumer stamps after popping, with capacity 1024 and an unthrottled producer. A message's recorded latency therefore includes spin-waiting while the ring is full, queueing behind up to 1,023 earlier messages, and OS scheduling/preemption.
- That definition explains the apparently odd combinations in the table: e.g. unpadded p50 residence of ~87 µs vs padded ~0.6–0.9 µs means the median unpadded message sat in a deep backlog while the padded consumer usually kept up — not that one unpadded operation takes ~87 µs. Likewise p99 residence around 189 µs is backlog plus scheduling on an unpinned host, not a ~189 µs operation.
- It also explains unpadded throughput exceeding padded throughput in these sweeps: a saturated pipeline can complete many messages per second while each message waits a long time, and the two quantities were measured in different runs without CPU pinning, so scheduler placement, frequency scaling, cache state, and background load all vary. The supported claim is that padding sharply reduced median queue residence under saturation on this host; a throughput advantage from padding is **not** established by these numbers.
- All figures are host-specific (unpinned laptop-class CPU, normal desktop session). Rerun on a pinned, isolated host — ideally also with a rate-limited or ping-pong protocol — for per-operation latency or publication-grade absolute numbers.
