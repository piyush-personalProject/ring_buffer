#!/usr/bin/env python3
"""Python comparison harness for the C++ SPSC ring buffer benchmark.

Pure CPython has no lock-free atomics and the GIL prevents two Python threads
from executing bytecode simultaneously, so this harness benchmarks only the
lock-based comparison queue: stdlib queue.Queue(maxsize=capacity), which is a
mutex + condition-variable queue implemented in Python's standard library.

The protocol mirrors benchmarks/benchmark_main.cpp and RingBufferBench.java:
  1. throughput phase: N messages, payload = sequence number, no timestamps
  2. latency phase:    N messages, payload = perf_counter_ns() timestamp
  3. warmup once, then --trials measured trials
"""

import argparse
import csv
import math
import queue
import sys
import threading
import time

CAPACITY = 1024
HEADER = (
    "language,implementation,messages,trial,throughput_mps,"
    "p50_ns,p99_ns,p999_ns,max_ns,errors"
)


def percentile(sorted_samples, p):
    if not sorted_samples:
        return 0
    index = math.ceil(p * len(sorted_samples)) - 1
    index = max(0, min(index, len(sorted_samples) - 1))
    return sorted_samples[index]


def start_gate():
    barrier = threading.Barrier(3)
    go = threading.Event()
    return barrier, go


def run_throughput(messages):
    q = queue.Queue(maxsize=CAPACITY)
    barrier, go = start_gate()
    finish_ns = [0]
    errors = [0]

    def producer():
        barrier.wait()
        go.wait()
        for i in range(messages):
            q.put(i)

    def consumer():
        barrier.wait()
        go.wait()
        expected = 0
        local_errors = 0
        for _ in range(messages):
            value = q.get()
            if value != expected:
                local_errors += 1
            expected += 1
        errors[0] = local_errors
        finish_ns[0] = time.perf_counter_ns()

    producer_thread = threading.Thread(target=producer, name="py-producer")
    consumer_thread = threading.Thread(target=consumer, name="py-consumer")
    producer_thread.start()
    consumer_thread.start()
    barrier.wait()
    start_ns = time.perf_counter_ns()
    go.set()
    producer_thread.join()
    consumer_thread.join()

    elapsed_s = (finish_ns[0] - start_ns) / 1_000_000_000.0
    throughput_mps = messages / elapsed_s / 1_000_000.0
    return throughput_mps, errors[0]


def run_latency(messages):
    q = queue.Queue(maxsize=CAPACITY)
    barrier, go = start_gate()
    samples = [0] * messages

    def producer():
        barrier.wait()
        go.wait()
        for _ in range(messages):
            q.put(time.perf_counter_ns())

    def consumer():
        barrier.wait()
        go.wait()
        for i in range(messages):
            produced_ns = q.get()
            done_ns = time.perf_counter_ns()
            samples[i] = max(0, done_ns - produced_ns)

    producer_thread = threading.Thread(target=producer, name="py-latency-producer")
    consumer_thread = threading.Thread(target=consumer, name="py-latency-consumer")
    producer_thread.start()
    consumer_thread.start()
    barrier.wait()
    go.set()
    producer_thread.join()
    consumer_thread.join()

    samples.sort()
    return (
        percentile(samples, 0.50),
        percentile(samples, 0.99),
        percentile(samples, 0.999),
        samples[-1] if samples else 0,
    )


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--messages", type=int, default=1_000_000)
    parser.add_argument("--warmup", type=int, default=100_000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--impl", default="mutex", choices=["all", "mutex"])
    parser.add_argument(
        "--switch-interval-ms",
        type=float,
        default=None,
        help="Override sys.setswitchinterval (default: CPython's stock value)",
    )
    args = parser.parse_args()
    if args.messages <= 0 or args.warmup <= 0 or args.trials <= 0:
        parser.error("--messages, --warmup and --trials must be positive")
    if args.switch_interval_ms is not None and args.switch_interval_ms <= 0:
        parser.error("--switch-interval-ms must be positive")
    return args


def main():
    args = parse_args()
    if args.switch_interval_ms is not None:
        sys.setswitchinterval(args.switch_interval_ms / 1000.0)

    print(HEADER)
    if args.warmup > 0:
        run_latency(args.warmup)

    writer = csv.writer(sys.stdout, lineterminator="\n")
    for trial in range(1, args.trials + 1):
        throughput_mps, throughput_errors = run_throughput(args.messages)
        p50, p99, p999, max_ns = run_latency(args.messages)
        writer.writerow(
            [
                "python",
                "mutex",
                args.messages,
                trial,
                f"{throughput_mps:.3f}",
                p50,
                p99,
                p999,
                max_ns,
                throughput_errors,
            ]
        )
        sys.stdout.flush()


if __name__ == "__main__":
    main()
