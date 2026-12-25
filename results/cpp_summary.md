# C++ Ring Buffer Benchmark Summary

Median across 7 interleaved trials of 5000000 messages each (fresh process per trial, warmup 500000 messages).

| Language | Implementation | Trials | Throughput (M msg/s) | p50 queue-residence (µs) | p99 queue-residence (µs) | p99.9 queue-residence (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 7 | 52.78 | 85.84 | 261.51 | 853.76 |
| cpp | ring_padded | 7 | 44.71 | 0.85 | 188.21 | 652.21 |
| cpp | mutex_spin | 7 | 4.66 | 84.83 | 610.91 | 1594.02 |
| cpp | mutex_blocking | 7 | 3.85 | 139.31 | 692.62 | 1132.32 |

## How to read these numbers

- **Throughput and latency are separate runs** combined into one row per trial; the throughput column and the latency percentiles in a row do not come from the same execution and are not directly comparable as if they did.
- **Latency here is end-to-end queue-residence time, not per-operation push/pop latency.** The producer stamps `produced_ns` before its `tryPush` retry loop and the consumer stamps after popping, with capacity 1024 and an unthrottled producer. A message's recorded latency therefore includes spin-waiting while the ring is full, queueing behind up to 1,023 earlier messages, and OS scheduling/preemption.
- That definition explains the apparently odd combinations in the table: e.g. unpadded p50 residence of ~87 µs vs padded ~0.6–0.9 µs means the median unpadded message sat in a deep backlog while the padded consumer usually kept up — not that one unpadded operation takes ~87 µs. Likewise p99 residence around 189 µs is backlog plus scheduling on an unpinned host, not a ~189 µs operation.
- It also explains unpadded throughput exceeding padded throughput in these sweeps: a saturated pipeline can complete many messages per second while each message waits a long time, and the two quantities were measured in different runs without CPU pinning, so scheduler placement, frequency scaling, cache state, and background load all vary. The supported claim is that padding sharply reduced median queue residence under saturation on this host; a throughput advantage from padding is **not** established by these numbers.
- All figures are host-specific (unpinned laptop-class CPU, normal desktop session). Rerun on a pinned, isolated host — ideally also with a rate-limited or ping-pong protocol — for per-operation latency or publication-grade absolute numbers.
