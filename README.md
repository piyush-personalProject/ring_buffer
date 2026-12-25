# RingBuffer

A compact C++20 project built around a fixed-capacity, lock-free single-producer/single-consumer (SPSC) FIFO ring buffer, with a market-data/Portfolio PnL consumer example, a cache-line false-sharing experiment, and a Java/Python comparison harness.

## What is in this repository

- **Header-only SPSC ring buffer** (`include/RingBuffer.h`) using monotonic counters, acquire/release atomics, and cache-line-separated producer/consumer cursors.
- **False-sharing switch**: `head_` and `tail_` are `alignas(64)` by default; compile with `-DRING_BUFFER_CACHE_LINE_BYTES=0` to deliberately put them on the same cache line and compare.
- **Portfolio PnL consumer** (`include/Portfolio.h`, `include/Position.h`, `include/PortfolioPnlConsumer.h`): market ticks flow through the ring buffer to a consumer that turns them into mark-to-market value and unrealised PnL snapshots.
- **Tests** (`tests/`): GoogleTest coverage for FIFO ordering, full/empty behavior, wrapping, non-trivial/move-only types, a 10-million-tick SPSC stress test, and the PnL consumer (24 tests total).
- **Benchmarks** (`benchmarks/`, `scripts/`): throughput and p50/p99/p99.9/max latency for the padded ring, unpadded ring, blocking mutex queue, and spin-wait mutex queue.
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

- Capacity is `1024`, with one producer thread and one consumer thread (2 threads total).
- **Throughput phase**: `N` messages with a sequence-number payload and no timestamps; elapsed time is from the start gate until the consumer receives the last message.
- **Latency phase**: `N` messages with a producer timestamp; the consumer records `consume_time - produce_time` for every message. This includes queueing/backlog and OS scheduling time under continuous load. Percentiles use sorted samples (nearest-rank).
- A warmup runs before measured trials; each trial creates fresh threads and fresh storage.
- Ring buffer loop uses `pause`/`yield` spin backoff. `mutex_blocking` is `std::mutex` + two `std::condition_variable`s over fixed storage. `mutex_spin` uses the same fixed storage with `std::mutex::try_lock` + backoff, as a fairness control against the spinning ring.

### C++ results: ring vs mutex and padded vs unpadded

Median across 7 interleaved trials of 5,000,000 messages each (warmup 500,000 messages). Raw rows: `results/cpp_benchmarks.csv`.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 (µs) | p99 (µs) | p99.9 (µs) |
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

- **False sharing is a latency problem here, not just a throughput one.** With padding, median latency is **0.85 µs vs 85.84 µs** unpadded (~101× worse without padding), p99 is **188 µs vs 262 µs** (~1.4×), and p99.9 is **652 µs vs 854 µs** (~1.3×). Interestingly, aggregate throughput did **not** drop when padding was removed in this run (52.78 vs 44.71 M msg/s, ~18% higher for the unpadded build). A saturated SPSC pipeline can stay high-throughput while individual messages queue behind coherence stalls (the unpadded p50 exposes that backlog), so do not judge false sharing from throughput alone. Rerun pinned/isolated to characterize the throughput effect on server hardware.
- **Padded ring vs mutex queues.** The padded ring delivers **44.71 M msg/s**, about **9.6×** the spin mutex (4.66 M) and **11.6×** the blocking mutex (3.85 M). Median latency is **0.85 µs** vs **84.83 µs** (spin) and **139.31 µs** (blocking); p99 is **188 µs** vs **611 µs** and **693 µs**.
- **Tail caveat.** p99/p99.9 on this unpinned laptop are heavily influenced by OS preemption and background load (as the high padded p99.9 shows), so treat the tail values as loaded end-to-end indicators, not an atomic-instruction floor. The p50 ordering and the throughput gap were stable across the recorded run.

### Cross-language comparison

Median across 3 trials of 1,000,000 messages each (warmup 100,000 messages). Raw rows: `results/language_comparison.csv`.

| Language | Implementation | Trials | Throughput (M msg/s) | p50 (µs) | p99 (µs) | p99.9 (µs) |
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
- **Java**: `SpscRingBuffer` uses `VarHandle` acquire/release on counters padded 128 bytes apart in a counter arena; `MutexQueue` uses `ReentrantLock` + two `Condition`s. Each Java implementation runs in its own JVM so the JIT sees a monomorphic queue call site. The harness compiles with `javac` and runs on the host JDK.
- **Python**: pure CPython has no lock-free atomics and the GIL prevents two Python threads from executing bytecode simultaneously, so only the stdlib `queue.Queue` (mutex + condition variables) is benchmarked. The harness leaves CPython's default GIL switch interval unchanged; use `harness/python/ring_buffer_bench.py --switch-interval-ms` to experiment with tuning.

The Python row measures the language/runtime's lock-based queue path, not an implementation of the C++ lock-free ring; compare it as a language baseline rather than as a like-for-like lock-free port.

**What the comparison shows on this host:**

- **C++ padded ring vs Java ring:** 54.94 vs 26.53 M msg/s (~2.1×) and p50 0.57 µs vs 65.23 µs; p99 is 189 µs vs 355 µs.
- **Mutex paths:** C++ blocking 4.16 M msg/s (p50 138 µs), C++ spin 4.18 M (p50 87 µs), Java `ReentrantLock` 5.82 M (p50 84 µs), and Python `queue.Queue` 0.10 M (p50 3,417 µs).
- **Python is a language baseline, not a ring-buffer port:** pure Python has no lock-free primitive here and the GIL serializes bytecode, so Python's mutex queue is far behind the native implementations (p50 ~3.4 ms, p99 ~7.5 ms).
- **Unpadded C++ in this sweep:** again higher throughput (65.00 vs 54.94 M msg/s) while p50 was far worse (87 µs vs 0.57 µs), consistent with the interleaved C++ experiment above.
- **Not a rigorous language shootout:** this is an unpinned laptop, each Java implementation ran in its own JVM with a short 100k-message warmup, and Python is GIL-bound. Use the table for order-of-magnitude intuition, not exact ratios.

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
- The benchmarks are microbenchmarks on a laptop-class CPU without pinning or real-time scheduling. Tail percentiles include OS preemption; treat them as an end-to-end loaded-path indicator, not a hardware limit.
