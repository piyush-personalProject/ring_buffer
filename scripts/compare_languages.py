#!/usr/bin/env python3
"""Cross-language comparison harness: C++ vs Java vs Python.

Runs the same protocol in each language:
  - N messages, capacity 1024, separate producer/consumer threads
  - throughput phase (sequence payload) + latency phase (timestamp payload)
  - warmup then --trials measured trials

C++ uses the padded lock-free SPSC ring plus blocking/spinning mutex controls.
Java uses a VarHandle-based padded SPSC ring, improved @Contended/cached-index and off-heap/cached-index rings, plus ReentrantLock/Condition mutex queue. Pure Python has no lock-free primitives, so it benchmarks the
stdlib queue.Queue (mutex + condition variables) only.

Each Java implementation runs in its own JVM so the JIT sees a monomorphic
queue call site. Results are written to results/language_comparison.csv and
results/language_comparison.md.
"""

import argparse
import sys
from pathlib import Path

from bench_utils import (
    aggregate,
    assert_no_errors,
    markdown_table,
    parse_rows,
    repo_root,
    run_command,
    write_rows_csv,
    write_summary_markdown,
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--messages", type=int, default=1_000_000)
    parser.add_argument("--warmup", type=int, default=100_000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--results-dir", default="results")
    parser.add_argument("--javac", default="javac")
    parser.add_argument("--java", default="java")
    parser.add_argument("--python", default=sys.executable)
    args = parser.parse_args()
    if args.messages <= 0 or args.warmup <= 0 or args.trials <= 0:
        parser.error("--messages, --warmup and --trials must be positive")
    return args


def run_common(command_prefix, args):
    return run_command(
        list(command_prefix)
        + [
            "--messages",
            args.messages,
            "--warmup",
            args.warmup,
            "--trials",
            args.trials,
        ]
    )


def main():
    args = parse_args()
    root = repo_root()
    build_dir = Path(args.build_dir)
    if not build_dir.is_absolute():
        build_dir = root / build_dir

    cpp_padded = build_dir / "ring_buffer_bench"
    cpp_unpadded = build_dir / "ring_buffer_bench_unpadded"
    for binary in (cpp_padded, cpp_unpadded):
        if not binary.is_file():
            raise SystemExit(
                "Missing {}; build with CMake (Release) first.".format(binary)
            )

    # C++: one process for the padded ring + mutex controls, one for unpadded.
    rows = []
    rows.extend(parse_rows(run_common([cpp_padded, "--impl", "all"], args)))
    rows.extend(
        parse_rows(run_common([cpp_unpadded, "--impl", "ring"], args))
    )

    # Java: compile once, then isolate each implementation in its own JVM.
    java_classes = build_dir / "harness" / "java"
    java_classes.mkdir(parents=True, exist_ok=True)
    run_command(
        [
            args.javac,
            "--add-exports",
            "java.base/jdk.internal.vm.annotation=ALL-UNNAMED",
            "-d",
            java_classes,
            root / "harness" / "java" / "RingBufferBench.java",
        ],
        cwd=root,
    )
    for implementation in ("ring", "ring_contended_cached", "ring_offheap_cached", "mutex"):
        stdout = run_common(
            [args.java, "-XX:-RestrictContended", "--add-exports", "java.base/jdk.internal.vm.annotation=ALL-UNNAMED", "-cp", java_classes, "RingBufferBench", "--impl", implementation],
            args,
        )
        rows.extend(parse_rows(stdout))

    # Python: mutex queue only (GIL prevents a lock-free pure-Python SPSC ring).
    stdout = run_common(
        [args.python, root / "harness" / "python" / "ring_buffer_bench.py"], args
    )
    rows.extend(parse_rows(stdout))

    summary = aggregate(rows)
    assert_no_errors(summary)

    results_dir = Path(args.results_dir)
    if not results_dir.is_absolute():
        results_dir = root / results_dir
    write_rows_csv(results_dir / "language_comparison.csv", rows)
    note = (
        "Median across {} trials of {} messages each (warmup {} messages). "
        "C++ uses `ring_buffer_bench` (Release, `-O3`) and the unpadded build; "
        "Java and Python run on the same host without CPU pinning.".format(
            args.trials, args.messages, args.warmup
        )
    )
    write_summary_markdown(
        results_dir / "language_comparison.md",
        "Language Comparison Benchmark Summary",
        summary,
        note,
    )
    print(markdown_table(summary))


if __name__ == "__main__":
    main()
