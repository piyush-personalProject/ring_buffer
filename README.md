# RingBuffer

A compact C++20 project built around a fixed-capacity, lock-free single-producer/single-consumer (SPSC) FIFO ring buffer, with a market-data/Portfolio PnL consumer example, a cache-line false-sharing experiment, and a Java/Python comparison harness.

## What is in this repository

- **Header-only SPSC ring buffer** (`include/RingBuffer.h`) using monotonic counters, acquire/release atomics, and cache-line-separated producer/consumer cursors.
- **False-sharing switch**: `head_` and `tail_` are `alignas(64)` by default; compile with `-DRING_BUFFER_CACHE_LINE_BYTES=0` to deliberately put them on the same cache line and compare.
- **Portfolio PnL consumer** (`include/Portfolio.h`, `include/Position.h`, `include/PortfolioPnlConsumer.h`): market ticks flow through the ring buffer to a consumer that turns them into mark-to-market value and unrealised PnL snapshots.
- **Tests** (`tests/`): GoogleTest coverage for FIFO ordering, full/empty behavior, wrapping, non-trivial/move-only types, a 10-million-tick SPSC stress test, and the PnL consumer (24 tests total).
- **Benchmarks** (`benchmarks/`, `scripts/`): throughput and p50/p99/p99.9/max **end-to-end queue-residence latency** (see the methodology caveats under [Benchmarks](#benchmarks) — this is not per-operation push/pop latency) for the padded ring, unpadded ring, blocking mutex queue, and spin-wait mutex queue.
- **Cross-language harness** (`harness/java/`, `harness/python/`, `scripts/compare_languages.py`): the same producer/consumer protocol in C++, Java, and Python.

## Repository map

```text
.
├── CMakeLists.txt
├── include/
│   ├── RingBuffer.h                 # lock-free SPSC ring buffer
│   ├── Position.h                   # Position: market value / unrealised PnL
│   ├── Portfolio.h                  # mark-to-market portfolio
│   └── PortfolioPnlConsumer.h       # tick queue -> PnL snapshots
├── examples/
│   └── portfolio_pnl_demo.cpp       # threaded tick producer + PnL consumer demo
├── benchmarks/
│   └── benchmark_main.cpp           # C++ benchmark source (built twice)
├── tests/
│   ├── test_ring_buffer.cpp
│   └── test_portfolio.cpp
├── harness/
│   ├── java/RingBufferBench.java    # VarHandle SPSC ring + mutex queue
│   └── python/ring_buffer_bench.py  # stdlib queue.Queue comparison
├── scripts/
│   ├── bench_utils.py
│   ├── run_cpp_benchmarks.py
│   └── compare_languages.py
└── results/                         # generated CSV + Markdown summaries
```

## Design

```mermaid
flowchart LR
    P["Producer thread"] -->|"push(tick)"| RB
    subgraph RB["RingBuffer&lt;T, Capacity&gt;"]
        direction TB
        D["data_[Capacity]"]
        H["head_ (consumer-owned)<br/>cache line H"]
        T["tail_ (producer-owned)<br/>cache line T"]
    end
    RB -->|"pop()"| C["Consumer thread<br/>PortfolioPnlConsumer"]
    C --> S["PnlSnapshot<br/>market_value, unrealised_pnl"]
```

`head_` and `tail_` are monotonically increasing counters rather than wrapped indices, so full (`tail - head == Capacity`) and empty (`head == tail`) are unambiguous while every slot is usable. The slot index is `counter % Capacity`.

- `push` (producer only): load `tail_` relaxed, load `head_` acquire to check for room, write the slot, then release-store `tail_`.
- `pop` (consumer only): load `head_` relaxed, load `tail_` acquire to check for data, move the slot out, then release-store `head_`.
- The release/acquire pairs make the data write visible to the consumer and the removal visible to the producer before a slot is reused.

### Cache-line padding and the false-sharing variant

```text
default (RING_BUFFER_CACHE_LINE_BYTES=64):
[ data_ ... ][ pad ][ head_ ........ 64 B line ........ ][ tail_ ........ 64 B line ........ ]

experiment (-DRING_BUFFER_CACHE_LINE_BYTES=0):
[ data_ ... ][ head_ | tail_ ]   <- both cursors share one 64-byte cache line
```

Two executables are built from the same benchmark source:

- `ring_buffer_bench`: default 64-byte alignment for both atomics.
- `ring_buffer_bench_unpadded`: same code with `RING_BUFFER_CACHE_LINE_BYTES=0`, which places the producer-owned `tail_` and consumer-owned `head_` side by side on one cache line.

The benchmark reports the variant in its `implementation` column as `ring_padded` or `ring_unpadded`.

## Portfolio PnL consumer

`MarketTick` values are pushed into `RingBuffer<MarketTick, 1024>` by a producer thread. `PortfolioPnlConsumer` drains them, records the newest price per symbol, and emits a `PnlSnapshot` with total market value and unrealised PnL. `Portfolio` and `Position` are self-contained versions of the earlier `cpp1` portfolio project, with `total_unrealised_pnl` added.

Run the demo:

```bash
./build/portfolio_pnl_demo
```

Expected output (TQQQ: 100 shares at 56.55; SOXL: -50 shares at 62.59; GLD has no position):

```text
seq=1  market_value=5372.00  unrealised_pnl=-283.00
seq=2  market_value=3369.50  unrealised_pnl=844.00
seq=3  market_value=3497.50  unrealised_pnl=972.00
seq=4  market_value=2000.00  unrealised_pnl=-525.50
seq=5  market_value=2000.00  unrealised_pnl=-525.50
```

## Build and test

Requirements: CMake >= 3.24, a C++20 compiler, and network access on the first configure (FetchContent downloads GoogleTest v1.15.2).

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/portfolio_pnl_demo
```

Or run the test binary directly:

```bash
./build/ring_buffer_tests
```

The test suite includes a 10,000,000-tick SPSC stress test that checks every value arrives in order, plus the Portfolio/PnL consumer tests.

## Benchmarks

### Environment

Results below were measured on this machine:

- **CPU**: Intel Core i3-1000NG4 @ 1.10 GHz (2 cores / 4 logical CPUs, x86_64)
- **OS**: macOS 15.8.5
- **C++**: Apple Clang 17.0.0, `-O3`, Release build
- **Java**: OpenJDK 17
- **Python**: CPython 3.9.6

Threads were **not CPU-pinned**, and the machine was a normal desktop session rather than an isolated benchmark host. Absolute numbers are indicative and vary with background load and CPU frequency; rerun the scripts on an idle/pinned machine for publication-grade absolute figures. The `errors` column in all recorded runs is `0`.

### Protocol

- Capacity is `1024`, with one producer thread and one consumer thread (2 threads total). The producer is **unthrottled** in both phases: it pushes as fast as it can and spin-retries while the queue is full, so the pipeline runs saturated and the producer can be up to a full queue (1,024 messages) ahead of the consumer.
- **Throughput and latency are measured in separate runs**, then combined into one row per trial. The throughput column and the latency percentiles in the same row therefore do **not** come from the same execution and are not directly comparable as if they did — e.g. you cannot divide one by the other, or expect the variant with the highest throughput in its throughput run to also show the lowest percentiles in its (different) latency run.
- **Throughput phase**: `N` messages with a plain `uint64_t` sequence-number payload and no timestamps; elapsed time is from the start gate until the consumer receives the last message.
- **Latency phase (queue-residence latency)**: `N` `TimedMessage`s. The producer stamps `produced_ns` **before** its `tryPush` retry loop, and the consumer stamps the time **after** popping, recording `consume_time - produced_ns` for every message. That interval is the message's whole end-to-end residence time: time spent spin-waiting in the producer while the ring is full, time queued behind up to 1,023 earlier messages, plus OS scheduling/preemption. It is **not** the latency of a single `push()`/`pop()` operation, which is orders of magnitude smaller and is not measured here. Percentiles use sorted samples (nearest-rank).

> **How to read the latency columns.** Because the producer is unthrottled and saturates a 1,024-slot queue, residence time is dominated by backlog, not by the cost of one atomic operation. A p50 of ~87 µs (unpadded) means the median message waited behind a deep backlog / coherence stalls for that long before being consumed; a p50 of ~0.6–0.9 µs (padded) means the consumer typically kept up and the queue stayed shallow. Likewise a p99 around 189 µs reflects queueing plus scheduling on an unpinned laptop, not a ~189 µs push/pop. To measure per-operation latency instead, the producer would need to be rate-limited (or use a ping-pong / empty-queue protocol) so each message is consumed before the next is produced; that is a different experiment from the saturated one reported here.
- A warmup runs before measured trials; each trial creates fresh threads and fresh storage.
- Ring buffer loop uses `pause`/`yield` spin backoff. `mutex_blocking` is `std::mutex` + two `std::condition_variable`s over fixed storage. `mutex_spin` uses the same fixed storage with `std::mutex::try_lock` + backoff, as a fairness control against the spinning ring.

### C++ results: ring vs mutex and padded vs unpadded

Median across 7 interleaved trials of 5,000,000 messages each (warmup 500,000 messages). Raw rows: `results/cpp_benchmarks.csv`.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 queue-residence (µs) | p99 queue-residence (µs) | p99.9 queue-residence (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 7 | 52.78 | 85.84 | 261.51 | 853.76 |
| cpp | ring_padded | 7 | 44.71 | 0.85 | 188.21 | 652.21 |
| cpp | mutex_spin | 7 | 4.66 | 84.83 | 610.91 | 1594.02 |
| cpp | mutex_blocking | 7 | 3.85 | 139.31 | 692.62 | 1132.32 |

Reproduce (results are written to `results/cpp_benchmarks.csv` and `results/cpp_summary.md`):

```bash
python3 scripts/run_cpp_benchmarks.py --build-dir build \
  --messages 5000000 --warmup 500000 --trials 7
```

The C++ script runs each trial in a fresh process and alternates the variant order (A/B/B/A) so the padded and unpadded builds are sampled close together.

**What the experiment shows on this host:**

- **Padding shows up in queue-residence p50, not as a guaranteed throughput win.** With padding, median queue-residence latency is **0.85 µs vs 85.84 µs** unpadded (~101× worse without padding), p99 residence is **188 µs vs 262 µs** (~1.4×), and p99.9 residence is **652 µs vs 854 µs** (~1.3×). Read that as: in the padded latency run the consumer usually kept up and messages did not sit in a deep backlog, whereas in the unpadded latency run the median message waited behind one. It does **not** mean a single padded `push`/`pop` takes 0.85 µs or an unpadded one 85.84 µs.
- **Why unpadded throughput can still be higher (52.78 vs 44.71 M msg/s, ~18%).** Throughput and latency come from separate runs (see Protocol), on an unpinned 2-core laptop where thread placement, frequency scaling, cache state, and background load vary between runs. A saturated pipeline can also sustain high aggregate throughput while individual messages queue for a long time — throughput counts completions per second, residence time measures how long each message waited — so the two columns can legitimately move in opposite directions. The honest claim from this data is therefore narrow: **padding dramatically reduced median queue residence under saturation on this host; it did not reliably increase saturated throughput here, and no throughput advantage should be inferred from these runs.** Characterising any throughput effect needs CPU pinning, an isolated host, and ideally a rate-limited (non-saturating) latency protocol as well.
- **Padded ring vs mutex queues.** The padded ring delivers **44.71 M msg/s** in its throughput run, about **9.6×** the spin mutex (4.66 M) and **11.6×** the blocking mutex (3.85 M). Median queue-residence latency in the separate latency run is **0.85 µs** vs **84.83 µs** (spin) and **139.31 µs** (blocking); p99 residence is **188 µs** vs **611 µs** and **693 µs**.
- **Tail caveat.** p99/p99.9 residence on this unpinned laptop is heavily influenced by backlog depth, OS preemption, and background load (as the high padded p99.9 shows), so treat the tail values as loaded end-to-end indicators, not an atomic-instruction floor. All numbers are host-specific.

### Cross-language comparison

Median across 3 trials of 1,000,000 messages each (warmup 100,000 messages). Raw rows: `results/language_comparison.csv`.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 queue-residence (µs) | p99 queue-residence (µs) | p99.9 queue-residence (µs) |
|---|---|---:|---:|---:|---:|---:|
| cpp | ring_unpadded | 3 | 65.00 | 87.00 | 236.64 | 640.99 |
| cpp | ring_padded | 3 | 54.94 | 0.57 | 189.41 | 567.46 |
| java | ring_padded | 3 | 26.53 | 65.23 | 355.12 | 2183.17 |
| java | mutex | 3 | 5.82 | 83.98 | 439.12 | 620.38 |
| cpp | mutex_spin | 3 | 4.18 | 87.09 | 1138.44 | 2777.18 |
| cpp | mutex_blocking | 3 | 4.16 | 138.01 | 688.88 | 1553.97 |
| python | mutex | 3 | 0.10 | 3416.97 | 7490.95 | 11635.51 |

Reproduce (results are written to `results/language_comparison.csv` and `results/language_comparison.md`):

```bash
python3 scripts/compare_languages.py --build-dir build \
  --messages 1000000 --warmup 100000 --trials 3
```

Protocol notes for the language harness:

- **C++**: padded ring, unpadded ring, blocking mutex queue, and spin mutex queue from the same binaries as above.
- **Java**: baseline `SpscRingBuffer` uses `VarHandle` acquire/release on counters padded 128 bytes apart in a counter arena. Improved variants added after the recorded sweep: `ring_contended_cached` uses `@Contended` head/tail sequence objects plus cached opposite index on each side; `ring_offheap_cached` stores payload slots in a direct off-heap `ByteBuffer`, also with `@Contended` sequences and cached opposite index. `MutexQueue` uses `ReentrantLock` + two `Condition`s. Each Java implementation runs in its own JVM so the JIT sees a monomorphic queue call site. The harness compiles/runs with `--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED` and `-XX:-RestrictContended` so `@Contended` padding is honoured. Rerun `scripts/compare_languages.py` on the benchmark host to refresh the table with the improved Java rows; do not compare improved-Java numbers from a different/shared host against the recorded laptop sweep. A JMH module is in `harness/java-jmh/` for per-operation Java microbenchmarks; keep JMH numbers separate from saturated queue-residence numbers.
- **Python**: pure CPython has no lock-free atomics and the GIL prevents two Python threads from executing bytecode simultaneously, so only the stdlib `queue.Queue` (mutex + condition variables) is benchmarked. The harness leaves CPython's default GIL switch interval unchanged; use `harness/python/ring_buffer_bench.py --switch-interval-ms` to experiment with tuning.

The Python row measures the language/runtime's lock-based queue path, not an implementation of the C++ lock-free ring; compare it as a language baseline rather than as a like-for-like lock-free port.

**What the comparison shows on this host:**

- **C++ padded ring vs Java ring:** 54.94 vs 26.53 M msg/s (~2.1×) in the throughput runs and median queue-residence p50 0.57 µs vs 65.23 µs in the separate latency runs; p99 residence is 189 µs vs 355 µs. The p50 gap mostly says the C++ consumer kept the queue shallow under saturation while the Java consumer let a backlog build — it is not a per-operation latency ratio.
- **Mutex paths:** C++ blocking 4.16 M msg/s (p50 residence 138 µs), C++ spin 4.18 M (p50 residence 87 µs), Java `ReentrantLock` 5.82 M (p50 residence 84 µs), and Python `queue.Queue` 0.10 M (p50 residence 3,417 µs).
- **Python is a language baseline, not a ring-buffer port:** pure Python has no lock-free primitive here and the GIL serializes bytecode, so Python's mutex queue is far behind the native implementations (p50 residence ~3.4 ms, p99 residence ~7.5 ms).
- **Unpadded C++ in this sweep:** again higher throughput (65.00 vs 54.94 M msg/s) while median queue residence was far worse (87 µs vs 0.57 µs), consistent with the interleaved C++ experiment above. As explained there, throughput and residence are measured in separate, unpinned runs of a saturated pipeline, so this is not a contradiction and not evidence that removing padding makes the ring "faster" in any per-operation sense.
- **Not a rigorous language shootout:** this is an unpinned laptop, throughput/latency are separate runs, each Java implementation ran in its own JVM with a short 100k-message warmup, and Python is GIL-bound. Numbers are host-specific; use the table for order-of-magnitude intuition, not exact ratios.

## API summary

```cpp
template <typename T, std::size_t Capacity>
class RingBuffer {
public:
    bool push(const T& value);   // producer only; false when full
    bool push(T&& value);        // producer only; false when full
    std::optional<T> pop();      // consumer only; nullopt when empty

    bool empty() const noexcept; // approximate during concurrent use
    bool full() const noexcept;
    std::size_t size() const noexcept;

    static constexpr std::size_t capacity() noexcept;
    static constexpr std::size_t cache_line_bytes() noexcept;

    void clear() noexcept;       // only when no producer/consumer is active
};
```

## Limitations and notes

- SPSC only: exactly one producer thread and one consumer thread may call `push`/`pop` concurrently. There is no multi-producer or multi-consumer support.
- Capacity is a compile-time constant. `T` must be default-constructible because storage is `std::array<T, Capacity>`; `pop()` moves values out.
- `clear()` is not synchronized with active producers/consumers and should only be called while the buffer is quiescent.
- `empty()`, `full()`, and `size()` are approximate snapshots while the other thread is active.
- The benchmarks are microbenchmarks on a laptop-class CPU without pinning or real-time scheduling. Throughput and queue-residence latency are measured in separate runs with an unthrottled, saturating producer, so latency percentiles include producer spin-waiting, backlog behind up to 1,024 queued messages, and OS preemption. Treat them as an end-to-end loaded-path indicator, not per-operation push/pop latency or a hardware limit. A rate-limited or ping-pong protocol on a pinned, isolated host would be needed for per-operation latency figures.
