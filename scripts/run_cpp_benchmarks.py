#!/usr/bin/env python3
"""Run C++ ring-buffer benchmarks with interleaved A/B/B/A ordering.

Each trial is a fresh process (warmup + one measured trial) so the padded and
unpadded builds, and the mutex variants, are sampled alternately rather than in
one long block. This reduces drift from CPU frequency, thermal state and macOS
scheduling. Results are written to results/cpp_benchmarks.csv and
results/cpp_summary.md.
"""

import argparse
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
    parser.add_argument("--messages", type=int, default=5_000_000)
    parser.add_argument("--warmup", type=int, default=500_000)
    parser.add_argument("--trials", type=int, default=7)
    parser.add_argument("--results-dir", default="results")
    args = parser.parse_args()
    if args.messages <= 0 or args.warmup <= 0 or args.trials <= 0:
        parser.error("--messages, --warmup and --trials must be positive")
    return args


def main():
    args = parse_args()
    root = repo_root()
    build_dir = Path(args.build_dir)
    if not build_dir.is_absolute():
        build_dir = root / build_dir

    variants = [
        ("ring_padded", build_dir / "ring_buffer_bench", "ring"),
        ("ring_unpadded", build_dir / "ring_buffer_bench_unpadded", "ring"),
        ("mutex_blocking", build_dir / "ring_buffer_bench", "mutex_blocking"),
        ("mutex_spin", build_dir / "ring_buffer_bench", "mutex_spin"),
    ]
    for label, binary, _ in variants:
        if not binary.is_file():
            raise SystemExit("Missing benchmark binary: {}".format(binary))

    rows = []
    for round_index in range(args.trials):
        order = list(variants if round_index % 2 == 0 else reversed(variants))
        for label, binary, implementation in order:
            stdout = run_command(
                [
                    binary,
                    "--messages",
                    args.messages,
                    "--warmup",
                    args.warmup,
                    "--trials",
                    "1",
                    "--impl",
                    implementation,
                ]
            )
            parsed = parse_rows(stdout)
            if len(parsed) != 1:
                raise SystemExit(
                    "Expected one CSV row from {} --impl {}, got {}".format(
                        binary, implementation, len(parsed)
                    )
                )
            row = parsed[0]
            if row["implementation"] != label:
                raise SystemExit(
                    "Build label mismatch: expected {}, got {}".format(
                        label, row["implementation"]
                    )
                )
            row["trial"] = round_index + 1
            rows.append(row)

    summary = aggregate(rows)
    assert_no_errors(summary)

    results_dir = Path(args.results_dir)
    if not results_dir.is_absolute():
        results_dir = root / results_dir
    write_rows_csv(results_dir / "cpp_benchmarks.csv", rows)
    note = (
        "Median across {} interleaved trials of {} messages each "
        "(fresh process per trial, warmup {} messages).".format(
            args.trials, args.messages, args.warmup
        )
    )
    write_summary_markdown(
        results_dir / "cpp_summary.md", "C++ Ring Buffer Benchmark Summary", summary, note
    )
    print(markdown_table(summary))


if __name__ == "__main__":
    main()
